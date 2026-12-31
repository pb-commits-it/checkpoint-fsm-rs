use crate::canonical::{compensation_idempotency_key, validate_safe_u64};
use crate::error::{KernelError as KE, TransitionError as TE};
use crate::journal::{Journal, require_schema_v2};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

type KRes<T> = Result<T, KE>;
const Q_SEL_CLAIM: &str = "SELECT compensation_key,run_id,claimed_by_branch,status FROM compensation_claims WHERE origin_effect_key=?1";
const Q_INS_CLAIM: &str = "INSERT INTO compensation_claims(compensation_key,origin_effect_key,run_id,claimed_by_branch,claimed_at_seq,status,updated_at_ms) VALUES(?1,?2,?3,?4,?5,'claimed',?6)";
const Q_TOUCH_CLAIM: &str =
    "UPDATE compensation_claims SET updated_at_ms=?1 WHERE compensation_key=?2";
const Q_DONE_CLAIM: &str =
    "UPDATE compensation_claims SET status='completed',updated_at_ms=?1 WHERE compensation_key=?2";

dto! {
    pub struct RollbackOrigin { pub origin_effect_key: String, pub source_branch: String, pub source_seq: u64, pub source_effect_index: u64, pub effect_json: String }
    pub struct RollbackInspection { pub completed_origins: Vec<RollbackOrigin>, pub ambiguous_origins: Vec<RollbackOrigin>, pub cancelled_pending_count: usize }
    pub struct FailedCompensation { pub origin_effect_key: String, pub compensation_key: String, pub attempts: u32, pub reason: String }
    pub struct SagaAction<C> { pub origin_effect_key: String, pub compensation_key: String, pub payload: C, pub attempts: u32, pub max_attempts: u32 }
    pub struct SagaRollbackState<C> { pub pending_lifo: Vec<SagaAction<C>>, pub completed_keys: Vec<String>, pub uncertain_origins: Vec<String>, pub failed_action: Option<FailedCompensation> }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SagaStepDecision<C> {
    EmitCompensation(SagaAction<C>),
    AllCompensated,
    NeedsReconciliation { reason: String },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SagaRollbackEvent {
    Started,
    CompensationSucceeded {
        compensation_key: String,
    },
    CompensationFailed {
        compensation_key: String,
        reason: String,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SiblingClaimPolicy {
    #[default]
    FailClosed,
    AcceptSiblingCompleted,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompensationOutcome {
    Executed {
        compensation_key: String,
        detail: String,
    },
    AlreadyCompletedSameBranch {
        compensation_key: String,
    },
    AlreadyCompensatedBySibling {
        claimed_by_branch: String,
        compensation_key: String,
    },
}

fn inv(m: impl Into<String>) -> KE {
    KE::InvalidInput(m.into())
}
fn rej(m: impl Into<String>) -> TE {
    TE::Rejected {
        phase: "Compensating".into(),
        reason: m.into(),
    }
}

pub fn build_saga_rollback_state<C: Serialize>(
    insp: &RollbackInspection,
    max_attempts: u32,
    mut map_origin: impl FnMut(&RollbackOrigin) -> KRes<Option<C>>,
) -> KRes<SagaRollbackState<C>> {
    if max_attempts == 0 {
        return Err(inv("max_attempts >= 1"));
    }
    let unc: Vec<_> = insp
        .ambiguous_origins
        .iter()
        .map(|o| o.origin_effect_key.clone())
        .collect();
    let mut pending_lifo = Vec::new();
    for o in &insp.completed_origins {
        if let Some(payload) = map_origin(o)? {
            let ck = compensation_idempotency_key(&o.origin_effect_key, &payload)?;
            pending_lifo.push(mk! { SagaAction { origin_effect_key: o.origin_effect_key.clone(), compensation_key: ck, payload, attempts: 0, max_attempts } });
        }
    }
    Ok(
        mk! { SagaRollbackState { pending_lifo, completed_keys: vec![], uncertain_origins: unc, failed_action: None } },
    )
}

fn check_head<'a, C>(xs: &'a mut [SagaAction<C>], ck: &str) -> Result<&'a mut SagaAction<C>, TE> {
    let h = xs.first_mut().ok_or_else(|| rej("no pending"))?;
    if h.compensation_key != ck {
        return Err(rej(format!(
            "LIFO mismatch: want '{}', got '{ck}'",
            h.compensation_key
        )));
    }
    Ok(h)
}
pub fn step_saga_rollback<C: Clone>(
    st: &mut SagaRollbackState<C>,
    ev: &SagaRollbackEvent,
) -> Result<SagaStepDecision<C>, TE> {
    if !st.uncertain_origins.is_empty() {
        let reason = format!(
            "in-doubt forward effects: {}",
            st.uncertain_origins.join(", ")
        );
        return Ok(SagaStepDecision::NeedsReconciliation { reason });
    }
    let head = |xs: &[SagaAction<C>]| match xs.first() {
        Some(a) => SagaStepDecision::EmitCompensation(a.clone()),
        None => SagaStepDecision::AllCompensated,
    };
    match ev {
        SagaRollbackEvent::Started => Ok(head(&st.pending_lifo)),
        SagaRollbackEvent::CompensationSucceeded {
            compensation_key: ck,
        } => {
            check_head(&mut st.pending_lifo, ck)?;
            st.pending_lifo.remove(0);
            st.completed_keys.push(ck.clone());
            Ok(head(&st.pending_lifo))
        }
        SagaRollbackEvent::CompensationFailed {
            compensation_key: ck,
            reason,
        } => {
            let h = check_head(&mut st.pending_lifo, ck)?;
            h.attempts = h.attempts.saturating_add(1);
            if h.attempts < h.max_attempts {
                return Ok(SagaStepDecision::EmitCompensation(h.clone()));
            }
            let (ok, att, max) = (h.origin_effect_key.clone(), h.attempts, h.max_attempts);
            let fc = mk! { FailedCompensation { origin_effect_key: ok, compensation_key: ck.clone(), attempts: att, reason: reason.clone() } };
            st.failed_action = Some(fc);
            let msg = format!("compensation '{ck}' exhausted {max} attempts: {reason}");
            Ok(SagaStepDecision::NeedsReconciliation { reason: msg })
        }
    }
}

fn proves_comp_succeeded(ev_j: &str, ck: &str) -> bool {
    let Ok(v) = serde_json::from_str::<Value>(ev_j) else {
        return false;
    };
    let k = |o: &Value| o.get("compensation_key").and_then(Value::as_str) == Some(ck);
    let t = v.get("type").and_then(Value::as_str) == Some("CompensationSucceeded") && k(&v);
    t || v.get("CompensationSucceeded").is_some_and(k)
}

enum ClaimAct {
    Proceed,
    SameDone,
    SibDone(String),
}
fn claim_in_tx(
    c: &Connection,
    (r, b, ok, ck): (&str, &str, &str, &str),
    (sq, tm): (i64, i64),
    pol: SiblingClaimPolicy,
) -> KRes<ClaimAct> {
    require_schema_v2(c)?;
    let row: Option<(String, String, String, String)> = c
        .query_row(Q_SEL_CLAIM, [ok], |x| {
            Ok((x.get(0)?, x.get(1)?, x.get(2)?, x.get(3)?))
        })
        .optional()?;
    match row {
        None => {
            c.execute(Q_INS_CLAIM, params![ck, ok, r, b, sq, tm])?;
            Ok(ClaimAct::Proceed)
        }
        Some((ek, er, eb, st)) if er == r && eb == b => {
            if ek != ck {
                return Err(inv("compensation_key mismatch"));
            }
            if st == "completed" {
                return Ok(ClaimAct::SameDone);
            }
            c.execute(Q_TOUCH_CLAIM, params![tm, ck])?;
            Ok(ClaimAct::Proceed)
        }
        Some((ek, er, eb, st)) => {
            if ek != ck || er != r {
                return Err(inv(format!("origin '{ok}' claimed by '{er}:{eb}'")));
            }
            if st != "completed" {
                return Err(inv(format!(
                    "origin_effect_key '{ok}' claimed in-flight by '{eb}'"
                )));
            }
            match pol {
                SiblingClaimPolicy::FailClosed => {
                    let m = format!("origin_effect_key '{ok}' already compensated by '{eb}'");
                    Err(inv(m))
                }
                SiblingClaimPolicy::AcceptSiblingCompleted => Ok(ClaimAct::SibDone(eb)),
            }
        }
    }
}

pub trait CompensationProvider<C> {
    fn compensate(&mut self, action: &C, compensation_key: &str) -> Result<String, String>;
}
pub struct IdempotentCompensationExecutor<'a, P> {
    journal: &'a Journal,
    provider: &'a mut P,
    sibling_policy: SiblingClaimPolicy,
}
impl<'a, P> IdempotentCompensationExecutor<'a, P> {
    pub fn new(journal: &'a Journal, provider: &'a mut P) -> Self {
        let sibling_policy = SiblingClaimPolicy::FailClosed;
        Self {
            journal,
            provider,
            sibling_policy,
        }
    }
    pub fn with_sibling_policy(mut self, policy: SiblingClaimPolicy) -> Self {
        self.sibling_policy = policy;
        self
    }
    pub fn execute_compensation<C: Serialize>(
        &mut self,
        r: &str,
        b: &str,
        at_seq: u64,
        ok: &str,
        act: &C,
        now: u64,
    ) -> Result<CompensationOutcome, String>
    where
        P: CompensationProvider<C>,
    {
        validate_safe_u64(at_seq).map_err(|e| e.to_string())?;
        validate_safe_u64(now).map_err(|e| e.to_string())?;
        let ck = compensation_idempotency_key(ok, act).map_err(|e| e.to_string())?;
        let (sq, tm, pol) = (at_seq as i64, now as i64, self.sibling_policy);
        let dec = self
            .journal
            .with_immediate_tx(|c| claim_in_tx(c, (r, b, ok, &ck), (sq, tm), pol));
        match dec.map_err(|e| e.to_string())? {
            ClaimAct::SameDone => Ok(CompensationOutcome::AlreadyCompletedSameBranch {
                compensation_key: ck,
            }),
            ClaimAct::SibDone(sib) => {
                let hist = self.journal.resolve_history(r, &sib, None);
                let hist = hist.map_err(|e| format!("sibling journal check failed: {e}"))?;
                if !hist
                    .iter()
                    .any(|e| proves_comp_succeeded(&e.event_json, &ck))
                {
                    return Err(format!(
                        "sibling '{sib}' claim '{ck}' lacks verified journal proof"
                    ));
                }
                Ok(CompensationOutcome::AlreadyCompensatedBySibling {
                    claimed_by_branch: sib,
                    compensation_key: ck,
                })
            }
            ClaimAct::Proceed => {
                let detail = self.provider.compensate(act, &ck)?;
                let done = self.journal.with_immediate_tx(|c| {
                    c.execute(Q_DONE_CLAIM, params![tm, &ck])?;
                    Ok(())
                });
                done.map_err(|e| e.to_string())?;
                Ok(CompensationOutcome::Executed {
                    compensation_key: ck,
                    detail,
                })
            }
        }
    }
}

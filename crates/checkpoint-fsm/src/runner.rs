use crate::budget::{BudgetSpent, BudgetUsage, BudgetViolation};
use crate::canonical::{MAX_SAFE_INT, canonical_json_string, validate_safe_u64};
use crate::error::KernelError;
use crate::fsm::Workflow;
use crate::journal::{
    BranchStatus, EffectRecord, EffectStatus, Journal, append_step_in_tx, cancel_pending_on,
    load_snapshot_tail_on, query_branch, query_run, row_effect,
};
use crate::replay::fold_entries;
use rusqlite::{OptionalExtension, Params, params};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const Q_NEXT: &str = "SELECT * FROM effect_ledger WHERE run_id=?1 AND branch_id=?2 AND applied_seq IS NULL AND status IN ('pending','dispatched','completed') ORDER BY seq,effect_index LIMIT 1";
const Q_KEY: &str = "SELECT * FROM effect_ledger WHERE idempotency_key=?1";
const Q_DISP: &str = "UPDATE effect_ledger SET status='dispatched', attempts=attempts+1, updated_at_ms=?1 WHERE idempotency_key=?2 AND status=?3 AND applied_seq IS NULL";
const Q_DONE: &str = "UPDATE effect_ledger SET status='completed', outcome_event_json=?1, usage_json=?2, updated_at_ms=?3 WHERE idempotency_key=?4 AND status='dispatched' AND applied_seq IS NULL";
const Q_END: &str = "UPDATE effect_ledger SET status=?1, error_text=?2, cancelled_at_seq=?3, updated_at_ms=?4 WHERE idempotency_key=?5 AND applied_seq IS NULL";
const Q_HALT: &str =
    "UPDATE branches SET status=?1, halt_reason=?2 WHERE run_id=?3 AND branch_id=?4";

pub trait Clock {
    fn now_ms(&self) -> u64;
}
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        let d = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        (d.as_millis() as u64).min(MAX_SAFE_INT)
    }
}
#[derive(Debug)]
pub struct VirtualClock(AtomicU64);
impl VirtualClock {
    pub fn new(start_ms: u64) -> Self {
        Self(AtomicU64::new(start_ms.min(MAX_SAFE_INT)))
    }
    pub fn advance(&self, d: u64) -> u64 {
        let prev = self.0.fetch_add(d, Ordering::SeqCst);
        prev.saturating_add(d).min(MAX_SAFE_INT)
    }
}
impl Clock for VirtualClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectRecoveryPolicy {
    #[default]
    RetryWithIdempotencyKey,
    FailOnAmbiguousDispatch,
}
#[derive(Debug, Clone)]
pub struct EffectOutcome<Ev> {
    pub event: Ev,
    pub usage: BudgetUsage,
}
pub trait EffectExecutor<W: Workflow> {
    fn execute(&mut self, eff: &W::Effect, key: &str) -> Result<EffectOutcome<W::Event>, String>;
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    MidUncommittedTx1,
    PostTx1PreDispatch,
    PostTx2PreEffect,
    PostTx3PreFold,
    PostTx4,
}
pub trait CrashHook {
    fn on_point(&mut self, _point: CrashPoint) -> bool {
        false
    }
}
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopHook;
impl CrashHook for NoopHook {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary<S> {
    pub run_id: String,
    pub branch_id: String,
    pub status: BranchStatus,
    pub tip_seq: u64,
    pub final_state: S,
    pub budget_spent: BudgetSpent,
    pub effects_executed: u64,
    pub effects_folded: u64,
    pub budget_violation: Option<BudgetViolation>,
    pub halt_reason: Option<String>,
}

pub struct Runner<'a, W: Workflow, E: EffectExecutor<W>, C: Clock> {
    j: &'a Journal,
    wf: &'a W,
    ex: &'a mut E,
    clk: &'a C,
    policy: EffectRecoveryPolicy,
    hook: Option<&'a mut dyn CrashHook>,
}

type KRes<T> = Result<T, KernelError>;
fn decode<T: serde::de::DeserializeOwned>(s: &str) -> KRes<T> {
    serde_json::from_str(s).map_err(|e| KernelError::TamperDetected(e.to_string()))
}
fn is_reducer_err(e: &KernelError) -> bool {
    matches!(
        e,
        KernelError::Transition(_)
            | KernelError::IllegalTransition { .. }
            | KernelError::InvariantViolation(_)
    )
}

impl<'a, W: Workflow, E: EffectExecutor<W>, C: Clock> Runner<'a, W, E, C> {
    pub fn new(j: &'a Journal, wf: &'a W, ex: &'a mut E, clk: &'a C) -> Self {
        let policy = EffectRecoveryPolicy::RetryWithIdempotencyKey;
        Self {
            j,
            wf,
            ex,
            clk,
            policy,
            hook: None,
        }
    }
    pub fn with_recovery_policy(mut self, policy: EffectRecoveryPolicy) -> Self {
        self.policy = policy;
        self
    }
    pub fn with_hook(mut self, hook: &'a mut dyn CrashHook) -> Self {
        self.hook = Some(hook);
        self
    }
    fn now(&self) -> KRes<u64> {
        Ok(validate_safe_u64(self.clk.now_ms())?)
    }
    fn hit(&mut self, p: CrashPoint) -> bool {
        self.hook.as_mut().is_some_and(|h| h.on_point(p))
    }
    fn cas(&self, sql: &str, p: impl Params) -> KRes<()> {
        self.j.with_immediate_tx(|c| {
            if c.execute(sql, p)? != 1 {
                return Err(KernelError::InvalidInput("CAS failed".into()));
            }
            Ok(())
        })
    }

    pub fn start_with_event(
        &mut self,
        run: &str,
        br: &str,
        ev: &W::Event,
        u: BudgetUsage,
    ) -> Result<RunSummary<W::State>, KernelError> {
        let (now, wf, hs, mut aborted) = (self.now()?, self.wf, &mut self.hook, false);
        let res = self.j.with_immediate_tx(|c| {
            append_step_in_tx((c, run, br), wf, ev, u, now, None)?;
            if hs
                .as_mut()
                .is_some_and(|h| h.on_point(CrashPoint::MidUncommittedTx1))
            {
                aborted = true;
                return Err(KernelError::InvalidInput("aborted Tx1".into()));
            }
            Ok(())
        });
        if aborted {
            return self.summarize(run, br, (0, 0, None));
        }
        res?;
        if self.hit(CrashPoint::PostTx1PreDispatch) {
            return self.summarize(run, br, (0, 0, None));
        }
        self.drive_branch(run, br)
    }

    pub fn drive_branch(&mut self, run: &str, br: &str) -> KRes<RunSummary<W::State>> {
        let (mut execs, mut folds, mut viol) = (0u64, 0u64, None);
        while self.j.get_branch(run, br)?.status == BranchStatus::Active {
            let c = self.j.conn();
            let row = c.query_row(Q_NEXT, params![run, br], |r| Ok(row_effect(r)));
            let Some(eff) = row.optional()?.transpose()? else {
                break;
            };
            let key = eff.idempotency_key.clone();
            if eff.status == EffectStatus::Completed {
                viol = self.fold_completed(run, br, &eff)?;
                folds += 1;
                if self.hit(CrashPoint::PostTx4) {
                    break;
                }
                continue;
            }
            let retry = eff.status == EffectStatus::Dispatched;
            let (_, snap_st, tail) = load_snapshot_tail_on((c, run, br), self.wf, None)?;
            let (tip, _) = fold_entries(self.wf, snap_st, &tail)?;
            let loc = (run, br, tip.seq);
            if retry && self.policy == EffectRecoveryPolicy::FailOnAmbiguousDispatch {
                self.halt(loc, ("halted_ambiguous", &key), None)?;
                break;
            }
            let typed: W::Effect = decode(&eff.effect_json)?;
            let lim = query_run(c, run)?.budget_limit;
            let est = self.wf.estimate_effect(&typed);
            if let Err(v) = lim.check_pre_dispatch(&tip.budget_spent, &est) {
                let rj = canonical_json_string(&v)?;
                self.halt(loc, ("halted_budget", &rj), Some((&key, "cancelled")))?;
                viol = Some(v);
                break;
            }
            let exp = if retry { "dispatched" } else { "pending" };
            self.cas(Q_DISP, params![self.now()? as i64, &key, exp])?;
            if !retry && self.hit(CrashPoint::PostTx2PreEffect) {
                break;
            }
            let t0 = self.clk.now_ms();
            let encoded = self.ex.execute(&typed, &key).and_then(|mut out| {
                if out.usage.wall_clock_ms == 0 {
                    out.usage.wall_clock_ms = self.clk.now_ms().saturating_sub(t0);
                }
                out.usage
                    .validate()
                    .and_then(|()| {
                        Ok((
                            canonical_json_string(&out.event)?,
                            canonical_json_string(&out.usage)?,
                        ))
                    })
                    .map_err(|e| e.to_string())
            });
            let (ev_j, u_j) = match encoded {
                Ok(pair) => pair,
                Err(msg) => {
                    self.halt(loc, ("halted_error", &msg), Some((&key, "failed")))?;
                    break;
                }
            };
            self.cas(Q_DONE, params![&ev_j, &u_j, self.now()? as i64, &key])?;
            execs += 1;
            if self.hit(CrashPoint::PostTx3PreFold) {
                break;
            }
            let done = self
                .j
                .conn()
                .query_row(Q_KEY, [&key], |r| Ok(row_effect(r)))??;
            viol = self.fold_completed(run, br, &done)?;
            folds += 1;
            if self.hit(CrashPoint::PostTx4) {
                break;
            }
        }
        self.summarize(run, br, (execs, folds, viol))
    }

    fn fold_completed(
        &self,
        run: &str,
        br: &str,
        eff: &EffectRecord,
    ) -> KRes<Option<BudgetViolation>> {
        let ev_j = eff
            .outcome_event_json
            .as_deref()
            .ok_or_else(|| KernelError::TamperDetected("missing outcome".into()))?;
        let ev: W::Event = decode(ev_j)?;
        let (u, now, key) = (
            eff.usage.unwrap_or(BudgetUsage::ZERO),
            self.now()?,
            eff.idempotency_key.as_str(),
        );
        let res = self.j.with_immediate_tx(|c| {
            append_step_in_tx((c, run, br), self.wf, &ev, u, now, Some(key))
        });
        match res {
            Ok(out) => Ok(out.budget_violation),
            Err(e) if is_reducer_err(&e) => {
                let (_, _, tail) = load_snapshot_tail_on((self.j.conn(), run, br), self.wf, None)?;
                let msg = e.to_string();
                let loc = (run, br, tail.last().map_or(0, |t| t.seq));
                self.halt(loc, ("halted_error", &msg), Some((key, "failed")))?;
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn halt(
        &self,
        (run, br, tip): (&str, &str, u64),
        (st, reason): (&str, &str),
        eff: Option<(&str, &str)>,
    ) -> KRes<()> {
        let (now, c_at) = (self.now()?, validate_safe_u64(tip.saturating_add(1))?);
        self.j.with_immediate_tx(|c| {
            if let Some((k, est)) = eff {
                let err_t = (est == "failed").then_some(reason);
                let cseq = (est == "cancelled").then_some(c_at as i64);
                c.execute(Q_END, params![est, err_t, cseq, now as i64, k])?;
            }
            cancel_pending_on((c, run, br), c_at, now)?;
            c.execute(Q_HALT, params![st, reason, run, br])?;
            Ok(())
        })
    }

    fn summarize(
        &self,
        run: &str,
        br: &str,
        (ex, fo, viol): (u64, u64, Option<BudgetViolation>),
    ) -> KRes<RunSummary<W::State>> {
        let b = (self.j.conn(), run, br);
        let rec = query_branch(b)?;
        let (_, snap_st, tail) = load_snapshot_tail_on(b, self.wf, None)?;
        let (tip, final_state) = fold_entries(self.wf, snap_st, &tail)?;
        Ok(RunSummary {
            run_id: run.into(),
            branch_id: br.into(),
            status: rec.status,
            tip_seq: tip.seq,
            final_state,
            budget_spent: tip.budget_spent,
            effects_executed: ex,
            effects_folded: fo,
            budget_violation: viol,
            halt_reason: rec.halt_reason,
        })
    }
}

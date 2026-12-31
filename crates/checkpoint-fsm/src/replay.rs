use crate::budget::{BudgetSpent, BudgetUsage};
use crate::canonical::{hash_effects, hash_state, hash_state_raw_json, hash_upcast_state};
use crate::error::KernelError;
use crate::fsm::{PhaseEnum, Workflow, execute_pure_step};
use crate::journal::{
    BranchStatus, Journal, JournalEntry, check_workflow_match, load_raw_snapshot_tail_on,
    load_snapshot_tail_on, resolve_segments_on,
};
use crate::migration::{UpcastReplayReport, UpcasterRegistry};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const Q_ALL_SNAPS: &str = "SELECT seq,state_json,state_hash FROM snapshots WHERE run_id=?1 AND branch_id=?2 AND seq>=?3 AND seq<=?4";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayMode {
    FullAudit,
    FromLatestSnapshot,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayReport<S> {
    pub run_id: String,
    pub branch_id: String,
    pub tip_seq: u64,
    pub steps_replayed: u64,
    pub snapshot_seq_used: Option<u64>,
    pub final_phase: String,
    pub final_state: S,
    pub final_budget_spent: BudgetSpent,
    pub tip_hash: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateDiffItem {
    pub path: String,
    pub left: Option<Value>,
    pub right: Option<Value>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetDelta {
    pub cost_micro_usd: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub wall_clock_ms: i64,
    pub steps: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchDiffReport {
    pub run_id: String,
    pub branch_a: String,
    pub branch_b: String,
    pub lca_branch: String,
    pub lca_seq: u64,
    pub lca_hash: String,
    pub first_divergence_seq: Option<u64>,
    pub tip_seq_a: u64,
    pub tip_seq_b: u64,
    pub phase_a: String,
    pub phase_b: String,
    pub divergence_state_diffs: Vec<StateDiffItem>,
    pub tip_state_diffs: Vec<StateDiffItem>,
    pub effects_only_in_a: Vec<(u64, Value)>,
    pub effects_only_in_b: Vec<(u64, Value)>,
    pub budget_delta_b_minus_a: BudgetDelta,
}

type KRes<T> = Result<T, KernelError>;
fn tamper(e: impl std::fmt::Display) -> KernelError {
    KernelError::TamperDetected(e.to_string())
}

pub(crate) fn fold_entries<W: Workflow>(
    wf: &W,
    mut state: W::State,
    es: &[JournalEntry],
) -> KRes<(JournalEntry, W::State)> {
    for e in es.iter().skip(1) {
        let ev: W::Event = serde_json::from_str(&e.event_json).map_err(tamper)?;
        let out = execute_pure_step(wf, &state, &ev)?;
        let ok = hash_state(&out.state)? == e.state_hash
            && hash_effects(&out.effects)? == e.effects_hash
            && W::phase(&out.state).as_str() == e.phase;
        if !ok {
            return Err(KernelError::ReplayDivergence {
                seq: e.seq,
                detail: "drift".into(),
            });
        }
        state = out.state;
    }
    let tip = es.last().ok_or_else(|| tamper("empty history"))?.clone();
    Ok((tip, state))
}

pub fn replay_branch<W: Workflow>(
    j: &Journal,
    wf: &W,
    run_id: &str,
    br: &str,
    up_to: Option<u64>,
    mode: ReplayMode,
) -> KRes<ReplayReport<W::State>> {
    let run = j.get_run(run_id)?;
    check_workflow_match(&run, wf)?;
    let b = (j.conn(), run_id, br);
    let (snap, entries, init) = match mode {
        ReplayMode::FromLatestSnapshot => {
            let (s, st, es) = load_snapshot_tail_on(b, wf, up_to)?;
            (Some(s), es, st)
        }
        ReplayMode::FullAudit => {
            let es = j.resolve_history(run_id, br, up_to)?;
            if hash_state_raw_json(&run.initial_state_json).map_err(tamper)? != es[0].state_hash {
                return Err(tamper("initial_state_json hash mismatch"));
            }
            let st: W::State = serde_json::from_str(&run.initial_state_json).map_err(tamper)?;
            wf.check_invariants(&st)
                .map_err(KernelError::InvariantViolation)?;
            for (seg_br, lo, hi_opt) in &resolve_segments_on(b, up_to)? {
                let Some(hi) = hi_opt else { continue };
                let p = params![run_id, &seg_br.branch_id, *lo as i64, *hi as i64];
                let mut stmt = j.conn().prepare(Q_ALL_SNAPS)?;
                let mut rows = stmt.query(p)?;
                while let Some(r) = rows.next()? {
                    let (seq, sj, sh): (i64, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
                    let idx = usize::try_from(seq).map_err(|_| tamper("negative snap seq"))?;
                    let e = es.get(idx).ok_or_else(|| tamper("orphan snap"))?;
                    let ch = hash_state_raw_json(&sj).map_err(tamper)?;
                    if ch != sh || ch != e.state_hash {
                        return Err(tamper(format!("snapshot tamper at seq {seq}")));
                    }
                }
            }
            for (i, e) in es.iter().enumerate() {
                if e.budget_spent.steps != e.seq {
                    return Err(tamper(format!("step mismatch at seq {}", e.seq)));
                }
                if i > 0 {
                    let (p, c) = (&es[i - 1].budget_spent, &e.budget_spent);
                    let ok = c.cost_micro_usd >= p.cost_micro_usd
                        && c.input_tokens >= p.input_tokens
                        && c.output_tokens >= p.output_tokens
                        && c.wall_clock_ms >= p.wall_clock_ms
                        && run
                            .budget_limit
                            .check_pre_dispatch(p, &BudgetUsage::ZERO)
                            .is_ok();
                    if !ok {
                        return Err(tamper(format!("budget audit failed at seq {}", e.seq)));
                    }
                }
            }
            (None, es, st)
        }
    };
    let steps_replayed = entries.len().saturating_sub(1) as u64;
    let (tip, final_state) = fold_entries(wf, init, &entries)?;
    if mode == ReplayMode::FullAudit && up_to.is_none() {
        let st = j.get_branch(run_id, br)?.status;
        let breached = run.budget_limit.check_post_step(&tip.budget_spent).is_err();
        let term = W::is_terminal(W::phase(&final_state));
        let bad = (breached && st != BranchStatus::HaltedBudget)
            || (!breached && term && st != BranchStatus::Completed)
            || (!term && st == BranchStatus::Completed);
        if bad {
            return Err(tamper(format!("bad branch status '{}'", st.as_str())));
        }
    }
    let final_phase = W::phase(&final_state).as_str().into();
    Ok(ReplayReport {
        run_id: run_id.into(),
        branch_id: br.into(),
        tip_seq: tip.seq,
        steps_replayed,
        snapshot_seq_used: snap,
        final_phase,
        final_state,
        final_budget_spent: tip.budget_spent,
        tip_hash: tip.entry_hash,
    })
}

pub fn replay_branch_upcast<W: Workflow>(
    j: &Journal,
    wf: &W,
    registry: &UpcasterRegistry,
    run_id: &str,
    br: &str,
    up_to: Option<u64>,
    mode: ReplayMode,
) -> KRes<UpcastReplayReport<W::State>> {
    let run = j.get_run(run_id)?;
    if run.workflow_name != wf.name() {
        return Err(KernelError::InvalidInput("workflow mismatch".into()));
    }
    let from_ver = run.state_schema_version;
    let to_ver = W::STATE_SCHEMA_VERSION;
    if from_ver > to_ver {
        return Err(KernelError::InvalidInput(format!(
            "cannot downgrade run state_schema_version {from_ver} to workflow {to_ver}"
        )));
    }
    if from_ver == to_ver {
        let rep = replay_branch(j, wf, run_id, br, up_to, mode)?;
        let upcast_state_hash = hash_upcast_state(&rep.final_state)?;
        return Ok(UpcastReplayReport {
            report: rep,
            source_state_schema_version: from_ver,
            target_state_schema_version: to_ver,
            upcast_state_hash,
            snapshots_checked: 0,
        });
    }
    if !registry.can_upcast(from_ver, to_ver) {
        return Err(KernelError::InvalidInput(format!(
            "missing upcaster path from v{from_ver} to v{to_ver}"
        )));
    }
    let b = (j.conn(), run_id, br);
    let mut snap_by_seq: BTreeMap<u64, String> = BTreeMap::new();
    let (snap_used, entries, start_raw) = match mode {
        ReplayMode::FromLatestSnapshot => {
            let (s, raw_j, es) = load_raw_snapshot_tail_on(b, up_to)?;
            snap_by_seq.insert(s, raw_j.clone());
            (Some(s), es, raw_j)
        }
        ReplayMode::FullAudit => {
            let es = j.resolve_history(run_id, br, up_to)?;
            if hash_state_raw_json(&run.initial_state_json).map_err(tamper)? != es[0].state_hash {
                return Err(tamper("initial_state_json hash mismatch"));
            }
            for (seg_br, lo, hi_opt) in &resolve_segments_on(b, up_to)? {
                let Some(hi) = hi_opt else { continue };
                let p = params![run_id, &seg_br.branch_id, *lo as i64, *hi as i64];
                let mut stmt = j.conn().prepare(Q_ALL_SNAPS)?;
                let mut rows = stmt.query(p)?;
                while let Some(r) = rows.next()? {
                    let (seq, sj, sh): (i64, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
                    let idx = usize::try_from(seq).map_err(|_| tamper("negative snap seq"))?;
                    let e = es.get(idx).ok_or_else(|| tamper("orphan snap"))?;
                    let ch = hash_state_raw_json(&sj).map_err(tamper)?;
                    if ch != sh || ch != e.state_hash {
                        return Err(tamper(format!("snapshot tamper at seq {seq}")));
                    }
                    snap_by_seq.insert(seq as u64, sj);
                }
            }
            for (i, e) in es.iter().enumerate() {
                if e.budget_spent.steps != e.seq {
                    return Err(tamper(format!("step mismatch at seq {}", e.seq)));
                }
                if i > 0 {
                    let (p, c) = (&es[i - 1].budget_spent, &e.budget_spent);
                    let ok = c.cost_micro_usd >= p.cost_micro_usd
                        && c.input_tokens >= p.input_tokens
                        && c.output_tokens >= p.output_tokens
                        && c.wall_clock_ms >= p.wall_clock_ms
                        && run
                            .budget_limit
                            .check_pre_dispatch(p, &BudgetUsage::ZERO)
                            .is_ok();
                    if !ok {
                        return Err(tamper(format!("budget audit failed at seq {}", e.seq)));
                    }
                }
            }
            (None, es, run.initial_state_json.clone())
        }
    };
    let (start_up_json, _) = registry.upcast_state_raw_json(&start_raw, from_ver, to_ver)?;
    let mut state: W::State =
        serde_json::from_str(&start_up_json).map_err(|e| KernelError::ReplayDivergence {
            seq: entries[0].seq,
            detail: format!("failed to decode upcasted start state: {e}"),
        })?;
    wf.check_invariants(&state)
        .map_err(KernelError::InvariantViolation)?;
    if W::phase(&state).as_str() != entries[0].phase {
        return Err(KernelError::ReplayDivergence {
            seq: entries[0].seq,
            detail: "upcasted start phase mismatch".into(),
        });
    }
    let mut snapshots_checked = 0usize;
    if let Some(raw_s0) = snap_by_seq.get(&entries[0].seq) {
        let (up_s0, _) = registry.upcast_state_raw_json(raw_s0, from_ver, to_ver)?;
        if hash_state(&state)? != hash_state_raw_json(&up_s0)? {
            return Err(KernelError::ReplayDivergence {
                seq: entries[0].seq,
                detail: "upcaster commutativity drift at start snapshot".into(),
            });
        }
        snapshots_checked += 1;
    }
    for e in entries.iter().skip(1) {
        let up_ev_json = registry.upcast_event_raw_json(&e.event_json, from_ver, to_ver)?;
        let ev: W::Event =
            serde_json::from_str(&up_ev_json).map_err(|err| KernelError::ReplayDivergence {
                seq: e.seq,
                detail: format!("failed to decode upcasted event: {err}"),
            })?;
        let out = execute_pure_step(wf, &state, &ev)?;
        if W::phase(&out.state).as_str() != e.phase {
            return Err(KernelError::ReplayDivergence {
                seq: e.seq,
                detail: "upcasted phase mismatch".into(),
            });
        }
        if let Some(raw_snap) = snap_by_seq.get(&e.seq) {
            let (up_snap, _) = registry.upcast_state_raw_json(raw_snap, from_ver, to_ver)?;
            if hash_state(&out.state)? != hash_state_raw_json(&up_snap)? {
                return Err(KernelError::ReplayDivergence {
                    seq: e.seq,
                    detail: format!("upcaster commutativity drift at snapshot seq {}", e.seq),
                });
            }
            snapshots_checked += 1;
        }
        state = out.state;
    }
    let tip = entries
        .last()
        .ok_or_else(|| tamper("empty history"))?
        .clone();
    if mode == ReplayMode::FullAudit && up_to.is_none() {
        let st = j.get_branch(run_id, br)?.status;
        let breached = run.budget_limit.check_post_step(&tip.budget_spent).is_err();
        let term = W::is_terminal(W::phase(&state));
        let bad = (breached && st != BranchStatus::HaltedBudget)
            || (!breached && term && st != BranchStatus::Completed)
            || (!term && st == BranchStatus::Completed);
        if bad {
            return Err(tamper(format!("bad branch status '{}'", st.as_str())));
        }
    }
    let steps_replayed = entries.len().saturating_sub(1) as u64;
    let final_phase = W::phase(&state).as_str().into();
    let upcast_state_hash = hash_upcast_state(&state)?;
    Ok(UpcastReplayReport {
        report: ReplayReport {
            run_id: run_id.into(),
            branch_id: br.into(),
            tip_seq: tip.seq,
            steps_replayed,
            snapshot_seq_used: snap_used,
            final_phase,
            final_state: state,
            final_budget_spent: tip.budget_spent,
            tip_hash: tip.entry_hash,
        },
        source_state_schema_version: from_ver,
        target_state_schema_version: to_ver,
        upcast_state_hash,
        snapshots_checked,
    })
}

fn jval<T: Serialize>(v: &T) -> Value {
    serde_json::to_value(v).unwrap_or(Value::Null)
}

pub fn diff_branches<W: Workflow>(
    j: &Journal,
    wf: &W,
    run_id: &str,
    br_a: &str,
    br_b: &str,
) -> KRes<BranchDiffReport> {
    let ha = j.resolve_history(run_id, br_a, None)?;
    let hb = j.resolve_history(run_id, br_b, None)?;
    let common = ha
        .iter()
        .zip(&hb)
        .take_while(|(a, b)| a.entry_hash == b.entry_hash)
        .count();
    let lca = &ha[common.saturating_sub(1)];
    let first_div = (common < ha.len() || common < hb.len()).then_some(common as u64);
    let ra = replay_branch(j, wf, run_id, br_a, None, ReplayMode::FullAudit)?;
    let rb = replay_branch(j, wf, run_id, br_b, None, ReplayMode::FullAudit)?;
    let div_diffs = match first_div {
        Some(d) if d <= ra.tip_seq && d <= rb.tip_seq => {
            let m = ReplayMode::FromLatestSnapshot;
            let da = replay_branch(j, wf, run_id, br_a, Some(d), m)?;
            let db = replay_branch(j, wf, run_id, br_b, Some(d), m)?;
            diff_json_states(&jval(&da.final_state), &jval(&db.final_state))
        }
        _ => vec![],
    };
    let (sa, sb) = (ra.final_budget_spent, rb.final_budget_spent);
    let delta = BudgetDelta {
        cost_micro_usd: sb.cost_micro_usd as i64 - sa.cost_micro_usd as i64,
        input_tokens: sb.input_tokens as i64 - sa.input_tokens as i64,
        output_tokens: sb.output_tokens as i64 - sa.output_tokens as i64,
        wall_clock_ms: sb.wall_clock_ms as i64 - sa.wall_clock_ms as i64,
        steps: sb.steps as i64 - sa.steps as i64,
    };
    let tip_state_diffs = diff_json_states(&jval(&ra.final_state), &jval(&rb.final_state));
    Ok(BranchDiffReport {
        run_id: run_id.into(),
        branch_a: br_a.into(),
        branch_b: br_b.into(),
        lca_branch: lca.branch_id.clone(),
        lca_seq: lca.seq,
        lca_hash: lca.entry_hash.clone(),
        first_divergence_seq: first_div,
        tip_seq_a: ra.tip_seq,
        tip_seq_b: rb.tip_seq,
        phase_a: ra.final_phase,
        phase_b: rb.final_phase,
        divergence_state_diffs: div_diffs,
        tip_state_diffs,
        effects_only_in_a: collect_fx(&ha, lca.seq)?,
        effects_only_in_b: collect_fx(&hb, lca.seq)?,
        budget_delta_b_minus_a: delta,
    })
}

fn collect_fx(hist: &[JournalEntry], after: u64) -> KRes<Vec<(u64, Value)>> {
    let mut out = Vec::new();
    for e in hist.iter().filter(|e| e.seq > after) {
        let arr: Vec<Value> = serde_json::from_str(&e.effects_json).map_err(tamper)?;
        out.extend(arr.into_iter().map(|eff| (e.seq, eff)));
    }
    Ok(out)
}

pub fn diff_json_states(left: &Value, right: &Value) -> Vec<StateDiffItem> {
    let mut out = Vec::new();
    diff_rec("$", left, right, &mut out);
    out
}

fn diff_opt(path: String, a: Option<&Value>, b: Option<&Value>, out: &mut Vec<StateDiffItem>) {
    match (a, b) {
        (Some(lv), Some(rv)) => diff_rec(&path, lv, rv, out),
        _ => out.push(StateDiffItem {
            path,
            left: a.cloned(),
            right: b.cloned(),
        }),
    }
}

fn diff_rec(path: &str, l: &Value, r: &Value, out: &mut Vec<StateDiffItem>) {
    if l == r {
        return;
    }
    match (l, r) {
        (Value::Object(lo), Value::Object(ro)) => {
            for k in lo.keys().chain(ro.keys()).collect::<BTreeSet<_>>() {
                diff_opt(format!("{path}.{k}"), lo.get(k), ro.get(k), out);
            }
        }
        (Value::Array(la), Value::Array(ra)) => {
            for i in 0..la.len().max(ra.len()) {
                diff_opt(format!("{path}[{i}]"), la.get(i), ra.get(i), out);
            }
        }
        _ => out.push(StateDiffItem {
            path: path.into(),
            left: Some(l.clone()),
            right: Some(r.clone()),
        }),
    }
}

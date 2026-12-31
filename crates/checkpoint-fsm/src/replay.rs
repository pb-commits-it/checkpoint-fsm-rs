use crate::budget::{BudgetSpent, BudgetUsage};
use crate::canonical::{hash_effects, hash_state, hash_state_raw_json, hash_upcast_state};
use crate::error::KernelError as KE;
use crate::fsm::{PhaseEnum, Workflow, execute_pure_step};
use crate::journal::*;
use crate::migration::{UpcastReplayReport, UpcasterRegistry};
use rusqlite::{Row, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

type KRes<T> = Result<T, KE>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayMode {
    FullAudit,
    FromLatestSnapshot,
}

dto! {
    pub struct ReplayReport<S> { pub run_id: String, pub branch_id: String, pub tip_seq: u64, pub steps_replayed: u64, pub snapshot_seq_used: Option<u64>, pub final_phase: String, pub final_state: S, pub final_budget_spent: BudgetSpent, pub tip_hash: String }
    pub struct StateDiffItem { pub path: String, pub left: Option<Value>, pub right: Option<Value> }
    #[derive(Copy)]
    pub struct BudgetDelta { pub cost_micro_usd: i64, pub input_tokens: i64, pub output_tokens: i64, pub wall_clock_ms: i64, pub steps: i64 }
    pub struct BranchDiffReport { pub run_id: String, pub branch_a: String, pub branch_b: String, pub lca_branch: String, pub lca_seq: u64, pub lca_hash: String, pub first_divergence_seq: Option<u64>, pub tip_seq_a: u64, pub tip_seq_b: u64, pub phase_a: String, pub phase_b: String, pub divergence_state_diffs: Vec<StateDiffItem>, pub tip_state_diffs: Vec<StateDiffItem>, pub effects_only_in_a: Vec<(u64, Value)>, pub effects_only_in_b: Vec<(u64, Value)>, pub budget_delta_b_minus_a: BudgetDelta }
}

fn tamper(e: impl std::fmt::Display) -> KE {
    KE::TamperDetected(e.to_string())
}
fn div(seq: u64, d: impl Into<String>) -> KE {
    mk! { KE::ReplayDivergence { seq, detail: d.into() } }
}
fn inv(m: impl Into<String>) -> KE {
    KE::InvalidInput(m.into())
}

pub(crate) fn audit_full_raw(
    j: &Journal,
    run: &RunRecord,
    br: &str,
    up: Option<u64>,
) -> KRes<(Vec<JournalEntry>, BTreeMap<u64, String>)> {
    let (c, rid) = (j.conn(), run.run_id.as_str());
    let es = j.resolve_history(rid, br, up)?;
    let e0 = es.first().ok_or_else(|| tamper("empty history"))?;
    let ih = hash_state_raw_json(&run.initial_state_json).map_err(tamper)?;
    if ih != e0.state_hash {
        return Err(tamper("initial_state_json hash mismatch"));
    }
    let segs: Vec<Segment> = resolve_segments_on((c, rid, br), up)?;
    let (mut snaps, has_d) = (BTreeMap::new(), table_exists(c, "snapshot_deltas")?);
    let rs = |r: &Row<'_>| Ok((u64_col(r, 0)?, txt_col(r, 1)?, txt_col(r, 2)?));
    for (sb, lo, hi_opt) in &segs {
        let Some(hi) = hi_opt else { continue };
        let (bid, li, hi_i) = (sb.branch_id.as_str(), *lo as i64, *hi as i64);
        let p = params![rid, bid, li, hi_i];
        for (seq, sj, sh) in query_all(c, Q_ALL_SNAPS, p, rs)? {
            let e = es.get(seq as usize).ok_or_else(|| tamper("orphan snap"))?;
            let ch = hash_state_raw_json(&sj).map_err(tamper)?;
            if ch != sh || ch != e.state_hash {
                return Err(tamper(format!("snapshot tamper at seq {seq}")));
            }
            snaps.insert(seq, sj);
        }
        if has_d {
            let p2 = params![rid, bid, li, hi_i];
            for ((seq, bb, bs), (dj, dh, dsh)) in query_all(c, Q_ALL_DELTAS, p2, row_delta)? {
                let e = es.get(seq as usize).ok_or_else(|| tamper("orphan delta"))?;
                let rec = reconstruct_verified_delta_on((c, rid, &bb), bs, (&dj, &dh, &dsh))?;
                if dsh != e.state_hash {
                    return Err(tamper(format!("delta hash mismatch at seq {seq}")));
                }
                snaps.entry(seq).or_insert(rec);
            }
        }
    }
    for (i, e) in es.iter().enumerate() {
        if e.budget_spent.steps != e.seq {
            return Err(tamper(format!("step mismatch at seq {}", e.seq)));
        }
        if i > 0 {
            let (p, cur) = (&es[i - 1].budget_spent, &e.budget_spent);
            let pre = run
                .budget_limit
                .check_pre_dispatch(p, &BudgetUsage::ZERO)
                .is_ok();
            let mono = cur.cost_micro_usd >= p.cost_micro_usd
                && cur.input_tokens >= p.input_tokens
                && cur.output_tokens >= p.output_tokens
                && cur.wall_clock_ms >= p.wall_clock_ms;
            if !(pre && mono) {
                return Err(tamper(format!("budget audit failed at seq {}", e.seq)));
            }
        }
    }
    Ok((es, snaps))
}

fn finish_rep<W: Workflow>(
    (j, run, br): (&Journal, &RunRecord, &str),
    (mode, up, snap, steps): (ReplayMode, Option<u64>, Option<u64>, u64),
    (tip, st): (JournalEntry, W::State),
) -> KRes<ReplayReport<W::State>> {
    if mode == ReplayMode::FullAudit && up.is_none() {
        let status = j.get_branch(&run.run_id, br)?.status;
        let brch = run.budget_limit.check_post_step(&tip.budget_spent).is_err();
        let term = W::is_terminal(W::phase(&st));
        let bad = (brch && status != BranchStatus::HaltedBudget)
            || (!brch && term && status != BranchStatus::Completed)
            || (!term && status == BranchStatus::Completed);
        if bad {
            return Err(tamper(format!("bad branch status '{}'", status.as_str())));
        }
    }
    let final_phase = W::phase(&st).as_str().into();
    ok_mk! { ReplayReport { run_id: run.run_id.clone(), branch_id: br.into(), tip_seq: tip.seq, steps_replayed: steps, snapshot_seq_used: snap, final_phase, final_state: st, final_budget_spent: tip.budget_spent, tip_hash: tip.entry_hash } }
}

pub(crate) fn fold_entries<W: Workflow>(
    wf: &W,
    mut st: W::State,
    es: &[JournalEntry],
) -> KRes<(JournalEntry, W::State)> {
    for e in es.iter().skip(1) {
        let ev: W::Event = serde_json::from_str(&e.event_json).map_err(tamper)?;
        let out = execute_pure_step(wf, &st, &ev)?;
        let ok = hash_state(&out.state)? == e.state_hash
            && hash_effects(&out.effects)? == e.effects_hash
            && W::phase(&out.state).as_str() == e.phase;
        if !ok {
            return Err(div(e.seq, "drift"));
        }
        st = out.state;
    }
    let tip = es.last().ok_or_else(|| tamper("empty history"))?.clone();
    Ok((tip, st))
}

pub fn replay_branch<W: Workflow>(
    j: &Journal,
    wf: &W,
    r: &str,
    b: &str,
    up: Option<u64>,
    m: ReplayMode,
) -> KRes<ReplayReport<W::State>> {
    let run = j.get_run(r)?;
    check_workflow_match(&run, wf)?;
    let (snap, es, init) = match m {
        ReplayMode::FromLatestSnapshot => {
            let (s, st, es) = load_snapshot_tail_on((j.conn(), r, b), wf, up)?;
            (Some(s), es, st)
        }
        ReplayMode::FullAudit => {
            let (es, _) = audit_full_raw(j, &run, b, up)?;
            let st: W::State = serde_json::from_str(&run.initial_state_json).map_err(tamper)?;
            wf.check_invariants(&st).map_err(KE::InvariantViolation)?;
            (None, es, st)
        }
    };
    let (steps, res) = (
        es.len().saturating_sub(1) as u64,
        fold_entries(wf, init, &es)?,
    );
    finish_rep::<W>((j, &run, b), (m, up, snap, steps), res)
}

pub fn replay_branch_upcast<W: Workflow>(
    j: &Journal,
    wf: &W,
    reg: &UpcasterRegistry,
    r: &str,
    b: &str,
    up: Option<u64>,
    m: ReplayMode,
) -> KRes<UpcastReplayReport<W::State>> {
    let run = j.get_run(r)?;
    if run.workflow_name != wf.name() {
        return Err(inv("workflow mismatch"));
    }
    let (fv, tv) = (run.state_schema_version, W::STATE_SCHEMA_VERSION);
    if fv > tv {
        return Err(inv(format!("cannot downgrade v{fv} to v{tv}")));
    }
    if fv == tv {
        let report = replay_branch(j, wf, r, b, up, m)?;
        let uh = hash_upcast_state(&report.final_state)?;
        return ok_mk! { UpcastReplayReport { report, source_state_schema_version: fv, target_state_schema_version: tv, upcast_state_hash: uh, snapshots_checked: 0 } };
    }
    if !reg.can_upcast(fv, tv) {
        return Err(inv(format!("missing upcaster v{fv} -> v{tv}")));
    }
    let (su, es, raw0, snaps) = match m {
        ReplayMode::FromLatestSnapshot => {
            let (s, rj, es) = load_raw_snapshot_tail_on((j.conn(), r, b), up)?;
            (Some(s), es, rj.clone(), BTreeMap::from([(s, rj)]))
        }
        ReplayMode::FullAudit => {
            let (es, mp) = audit_full_raw(j, &run, b, up)?;
            (None, es, run.initial_state_json.clone(), mp)
        }
    };
    let e0 = es.first().ok_or_else(|| tamper("empty history"))?;
    let (s_up, _) = reg.upcast_state_raw_json(&raw0, fv, tv)?;
    let mut st: W::State = serde_json::from_str(&s_up).map_err(|e| div(e0.seq, e.to_string()))?;
    wf.check_invariants(&st).map_err(KE::InvariantViolation)?;
    if W::phase(&st).as_str() != e0.phase {
        return Err(div(e0.seq, "start phase mismatch"));
    }
    let mut checked = 0usize;
    let mut comm = |seq: u64, x: &W::State| -> KRes<()> {
        if let Some(raw) = snaps.get(&seq) {
            let (u, _) = reg.upcast_state_raw_json(raw, fv, tv)?;
            if hash_state(x)? != hash_state_raw_json(&u)? {
                return Err(div(seq, format!("commutativity drift at {seq}")));
            }
            checked += 1;
        }
        Ok(())
    };
    comm(e0.seq, &st)?;
    for e in es.iter().skip(1) {
        let ue = reg.upcast_event_raw_json(&e.event_json, fv, tv)?;
        let ev: W::Event = serde_json::from_str(&ue).map_err(|er| div(e.seq, er.to_string()))?;
        let out = execute_pure_step(wf, &st, &ev)?;
        if W::phase(&out.state).as_str() != e.phase {
            return Err(div(e.seq, "upcasted phase mismatch"));
        }
        comm(e.seq, &out.state)?;
        st = out.state;
    }
    let tip = es.last().ok_or_else(|| tamper("empty history"))?.clone();
    let (uh, steps) = (hash_upcast_state(&st)?, es.len().saturating_sub(1) as u64);
    let report = finish_rep::<W>((j, &run, b), (m, up, su, steps), (tip, st))?;
    ok_mk! { UpcastReplayReport { report, source_state_schema_version: fv, target_state_schema_version: tv, upcast_state_hash: uh, snapshots_checked: checked } }
}

fn jval<T: Serialize>(v: &T) -> Value {
    serde_json::to_value(v).unwrap_or(Value::Null)
}

pub fn diff_branches<W: Workflow>(
    j: &Journal,
    wf: &W,
    r: &str,
    ba: &str,
    bb: &str,
) -> KRes<BranchDiffReport> {
    let ha = j.resolve_history(r, ba, None)?;
    let hb = j.resolve_history(r, bb, None)?;
    let common = ha
        .iter()
        .zip(&hb)
        .take_while(|(a, b)| a.entry_hash == b.entry_hash)
        .count();
    let lca = common
        .checked_sub(1)
        .and_then(|i| ha.get(i))
        .ok_or_else(|| tamper("no lca"))?;
    let first_div = (common < ha.len() || common < hb.len()).then_some(common as u64);
    let ra = replay_branch(j, wf, r, ba, None, ReplayMode::FullAudit)?;
    let rb = replay_branch(j, wf, r, bb, None, ReplayMode::FullAudit)?;
    let div_diffs = match first_div {
        Some(d) if d <= ra.tip_seq && d <= rb.tip_seq => {
            let da = replay_branch(j, wf, r, ba, Some(d), ReplayMode::FromLatestSnapshot)?;
            let db = replay_branch(j, wf, r, bb, Some(d), ReplayMode::FromLatestSnapshot)?;
            diff_json_states(&jval(&da.final_state), &jval(&db.final_state))
        }
        _ => vec![],
    };
    let (sa, sb) = (ra.final_budget_spent, rb.final_budget_spent);
    let delta = mk! { BudgetDelta { cost_micro_usd: sb.cost_micro_usd as i64 - sa.cost_micro_usd as i64, input_tokens: sb.input_tokens as i64 - sa.input_tokens as i64, output_tokens: sb.output_tokens as i64 - sa.output_tokens as i64, wall_clock_ms: sb.wall_clock_ms as i64 - sa.wall_clock_ms as i64, steps: sb.steps as i64 - sa.steps as i64 } };
    let tip_state_diffs = diff_json_states(&jval(&ra.final_state), &jval(&rb.final_state));
    ok_mk! { BranchDiffReport { run_id: r.into(), branch_a: ba.into(), branch_b: bb.into(), lca_branch: lca.branch_id.clone(), lca_seq: lca.seq, lca_hash: lca.entry_hash.clone(), first_divergence_seq: first_div, tip_seq_a: ra.tip_seq, tip_seq_b: rb.tip_seq, phase_a: ra.final_phase, phase_b: rb.final_phase, divergence_state_diffs: div_diffs, tip_state_diffs, effects_only_in_a: collect_fx(&ha, lca.seq)?, effects_only_in_b: collect_fx(&hb, lca.seq)?, budget_delta_b_minus_a: delta } }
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
        _ => out.push(mk! { StateDiffItem { path, left: a.cloned(), right: b.cloned() } }),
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
        _ => out.push(mk! { StateDiffItem { path: path.into(), left: Some(l.clone()), right: Some(r.clone()) } }),
    }
}

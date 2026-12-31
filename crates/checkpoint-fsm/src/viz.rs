use crate::budget::BudgetSpent;
use crate::error::KernelError as KE;
use crate::fsm::{PhaseEnum, Workflow};
use crate::journal::{BranchStatus, Journal, JournalEntry};
use crate::replay::{BudgetDelta, StateDiffItem, diff_branches};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

type KRes<T> = Result<T, KE>;
type NM = (String, bool, &'static str);
type GraphIn<K> = (BTreeMap<K, NM>, BTreeSet<(K, K, Option<String>)>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VizFormat {
    Dot,
    Mermaid,
    Json,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceDiffKind {
    SharedPrefix,
    Diverged,
    OnlyInA,
    OnlyInB,
}
dto! {
    pub struct TransitionStep { pub seq: u64, pub branch_id: String, pub phase: String, pub prev_phase: Option<String>, pub event_json: String, pub effects_count: usize, pub state_hash: String, pub entry_hash: String, pub step_budget_delta: BudgetDelta, pub total_budget_spent: BudgetSpent }
    pub struct TraceDiffRow { pub seq: u64, pub kind: TraceDiffKind, pub step_a: Option<TransitionStep>, pub step_b: Option<TransitionStep> }
    pub struct TransitionTraceDiff { pub run_id: String, pub branch_a: String, pub branch_b: String, pub lca_branch: String, pub lca_seq: u64, pub lca_hash: String, pub first_divergence_seq: Option<u64>, pub rows: Vec<TraceDiffRow>, pub divergence_state_diffs: Vec<StateDiffItem>, pub tip_state_diffs: Vec<StateDiffItem>, pub budget_delta_b_minus_a: BudgetDelta }
}

fn tamper(e: impl std::fmt::Display) -> KE {
    KE::TamperDetected(e.to_string())
}
fn to_json<T: Serialize>(v: &T) -> KRes<String> {
    serde_json::to_string_pretty(v).map_err(|e| KE::InvalidInput(e.to_string()))
}

pub fn strip_controls_and_bidi(input: &str) -> String {
    let (mut out, mut it) = (String::with_capacity(input.len()), input.chars().peekable());
    while let Some(c) = it.next() {
        let u = c as u32;
        let drop_c = u < 0x20
            || matches!(u, 0x7F..=0x9F | 0x202A..=0x202E | 0x2066..=0x2069 | 0x200E | 0x200F | 0x061C);
        if c == '\r' {
            let _ = it.next_if_eq(&'\n');
            out.push(' ');
        } else if c == '\n' || c == '\t' {
            out.push(' ');
        } else if !drop_c {
            out.push(c);
        }
    }
    out
}
fn is_safe_label_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '.' | ':' | '/' | '(' | ')' | '+' | '-')
}
pub fn escape_dot_label(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for c in strip_controls_and_bidi(input).chars() {
        if is_safe_label_char(c) || matches!(c, '@' | ',') {
            out.push(c);
        } else {
            let _ = write!(out, "&#{};", c as u32);
        }
    }
    out
}
pub fn escape_mermaid_label(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for c in strip_controls_and_bidi(input).chars() {
        if is_safe_label_char(c) {
            out.push(c);
        } else {
            let _ = write!(out, "#{};", c as u32);
        }
    }
    out
}

fn render_viz<K: Ord>(
    kind: &str,
    title: &str,
    (nm, es): GraphIn<K>,
    fmt: VizFormat,
) -> KRes<String> {
    let (mut ids, mut nodes) = (BTreeMap::new(), Vec::with_capacity(nm.len()));
    for (idx, (k, (lbl, term, nk))) in nm.into_iter().enumerate() {
        let id = format!("n{idx}");
        ids.insert(k, id.clone());
        nodes.push((id, strip_controls_and_bidi(&lbl), term, nk));
    }
    let mut edges = Vec::with_capacity(es.len());
    for (f, t, l) in es {
        if let (Some(fi), Some(ti)) = (ids.get(&f), ids.get(&t)) {
            let cl = l.map(|x| strip_controls_and_bidi(&x));
            edges.push((fi.clone(), ti.clone(), cl));
        }
    }
    let title = strip_controls_and_bidi(title);
    if fmt == VizFormat::Json {
        let mut ns = Vec::with_capacity(nodes.len());
        for (i, l, t, k) in &nodes {
            ns.push(json!({"id": i, "label": l, "terminal": t, "kind": k}));
        }
        let mut ej = Vec::with_capacity(edges.len());
        for (f, t, l) in &edges {
            ej.push(json!({"from": f, "to": t, "label": l}));
        }
        return to_json(&json!({"kind": kind, "title": title, "nodes": ns, "edges": ej}));
    }
    let dot = fmt == VizFormat::Dot;
    let tl = escape_dot_label(&title);
    let mut s = if dot {
        format!("digraph G {{\n  rankdir=LR;\n  label=\"{tl}\";\n")
    } else {
        "flowchart LR\n".into()
    };
    for (id, lbl, term, _) in &nodes {
        let sh = if *term { "doublecircle" } else { "box" };
        let el = if dot {
            escape_dot_label(lbl)
        } else {
            escape_mermaid_label(lbl)
        };
        if dot {
            let _ = writeln!(s, "  {id} [label=\"{el}\", shape={sh}];");
        } else {
            let _ = writeln!(s, "  {id}[\"{el}\"]");
        }
    }
    for (f, t, lbl) in &edges {
        let el = lbl.as_deref().map(|l| {
            if dot {
                escape_dot_label(l)
            } else {
                escape_mermaid_label(l)
            }
        });
        let _ = match (dot, el) {
            (true, Some(e)) => writeln!(s, "  {f} -> {t} [label=\"{e}\"];"),
            (true, None) => writeln!(s, "  {f} -> {t};"),
            (false, Some(e)) => writeln!(s, "  {f} -->|\"{e}\"| {t}"),
            (false, None) => writeln!(s, "  {f} --> {t}"),
        };
    }
    if dot {
        s.push_str("}\n");
    }
    Ok(s)
}

fn to_steps(hist: &[JournalEntry]) -> KRes<Vec<TransitionStep>> {
    let (z, mut out) = (BudgetSpent::ZERO, Vec::with_capacity(hist.len()));
    for (i, e) in hist.iter().enumerate() {
        let fx: Vec<Value> = serde_json::from_str(&e.effects_json).map_err(tamper)?;
        let prev = i.checked_sub(1).and_then(|p| hist.get(p));
        let (p, c) = (prev.map_or(&z, |x| &x.budget_spent), &e.budget_spent);
        let d = mk! { BudgetDelta { cost_micro_usd: c.cost_micro_usd as i64 - p.cost_micro_usd as i64, input_tokens: c.input_tokens as i64 - p.input_tokens as i64, output_tokens: c.output_tokens as i64 - p.output_tokens as i64, wall_clock_ms: c.wall_clock_ms as i64 - p.wall_clock_ms as i64, steps: c.steps as i64 - p.steps as i64 } };
        out.push(mk! { TransitionStep { seq: e.seq, branch_id: e.branch_id.clone(), phase: e.phase.clone(), prev_phase: prev.map(|x| x.phase.clone()), event_json: e.event_json.clone(), effects_count: fx.len(), state_hash: e.state_hash.clone(), entry_hash: e.entry_hash.clone(), step_budget_delta: d, total_budget_spent: e.budget_spent } });
    }
    Ok(out)
}

fn ev_label(raw: &str) -> String {
    if let Ok(v) = serde_json::from_str::<Value>(raw) {
        if let Some(t) = v.get("type").and_then(Value::as_str) {
            return t.into();
        }
        if let Some(o) = v.as_object()
            && o.len() == 1
            && let Some(k) = o.keys().next()
        {
            return k.clone();
        }
        if let Some(s) = v.as_str() {
            return s.into();
        }
    }
    strip_controls_and_bidi(raw).chars().take(48).collect()
}

pub fn diff_transition_traces<W: Workflow>(
    j: &Journal,
    wf: &W,
    r: &str,
    ba: &str,
    bb: &str,
) -> KRes<TransitionTraceDiff> {
    let bd = diff_branches(j, wf, r, ba, bb)?;
    let sa = to_steps(&j.resolve_history(r, ba, None)?)?;
    let sb = to_steps(&j.resolve_history(r, bb, None)?)?;
    let len = sa.len().max(sb.len());
    let mut rows = Vec::with_capacity(len);
    for seq in 0..len {
        let (a, b) = (sa.get(seq).cloned(), sb.get(seq).cloned());
        let kind = match (&a, &b) {
            (Some(x), Some(y)) if (seq as u64) <= bd.lca_seq && x.entry_hash == y.entry_hash => {
                TraceDiffKind::SharedPrefix
            }
            (Some(_), Some(_)) => TraceDiffKind::Diverged,
            (Some(_), None) => TraceDiffKind::OnlyInA,
            (None, Some(_)) => TraceDiffKind::OnlyInB,
            (None, None) => continue,
        };
        rows.push(mk! { TraceDiffRow { seq: seq as u64, kind, step_a: a, step_b: b } });
    }
    let out = mk! { TransitionTraceDiff { run_id: bd.run_id, branch_a: bd.branch_a, branch_b: bd.branch_b, lca_branch: bd.lca_branch, lca_seq: bd.lca_seq, lca_hash: bd.lca_hash, first_divergence_seq: bd.first_divergence_seq, rows, divergence_state_diffs: bd.divergence_state_diffs, tip_state_diffs: bd.tip_state_diffs, budget_delta_b_minus_a: bd.budget_delta_b_minus_a } };
    Ok(out)
}

pub fn render_trace_diff(diff: &TransitionTraceDiff, fmt: VizFormat) -> KRes<String> {
    if fmt == VizFormat::Json {
        return to_json(diff);
    }
    let (mut nm, mut es, mut pa, mut pb) = (BTreeMap::new(), BTreeSet::new(), None, None);
    let mut add = |ln: u8, tag: &str, knd: &'static str, s: &TransitionStep, pr| {
        let k = (ln, s.seq);
        nm.insert(k, (format!("{tag}@{}: {}", s.seq, s.phase), false, knd));
        if let Some(p) = pr {
            es.insert((p, k, Some(ev_label(&s.event_json))));
        }
        k
    };
    for row in &diff.rows {
        if row.kind == TraceDiffKind::SharedPrefix {
            if let Some(s) = &row.step_a {
                let k = add(0, "shared", "shared", s, pa);
                (pa, pb) = (Some(k), Some(k));
            }
        } else {
            if let Some(s) = &row.step_a {
                pa = Some(add(1, &diff.branch_a, "branch_a", s, pa));
            }
            if let Some(s) = &row.step_b {
                pb = Some(add(2, &diff.branch_b, "branch_b", s, pb));
            }
        }
    }
    let (r, a, b) = (&diff.run_id, &diff.branch_a, &diff.branch_b);
    render_viz(
        "trace_diff",
        &format!("trace-diff {r} ({a} vs {b})"),
        (nm, es),
        fmt,
    )
}

pub fn export_workflow_graph<W: Workflow>(wf: &W, fmt: VizFormat) -> KRes<String> {
    let init = W::phase(&wf.initial_state()).as_str();
    let (mut nm, mut es) = (BTreeMap::new(), BTreeSet::new());
    let mut add = |p: W::Phase| {
        let (n, tm) = (p.as_str(), W::is_terminal(p));
        let lbl = if n == init {
            format!("{n} (initial)")
        } else if tm {
            format!("{n} (terminal)")
        } else {
            n.into()
        };
        nm.entry(n).or_insert((lbl, tm, "phase"));
    };
    for &p in W::Phase::ALL {
        add(p);
    }
    for &(f, t) in W::allowed_transitions() {
        add(f);
        add(t);
        es.insert((f.as_str(), t.as_str(), None));
    }
    let (wn, sv) = (wf.name(), W::STATE_SCHEMA_VERSION);
    render_viz(
        "workflow_graph",
        &format!("workflow {wn} (schema v{sv})"),
        (nm, es),
        fmt,
    )
}

pub fn export_run_dag(j: &Journal, run_id: &str, fmt: VizFormat) -> KRes<String> {
    let run = j.get_run(run_id)?;
    let mut brs = j.list_branches(run_id)?;
    brs.sort_by(|a, b| a.branch_id.cmp(&b.branch_id));
    if brs.is_empty() {
        return Err(tamper("run has no branches"));
    }
    let (mut nm, mut es) = (BTreeMap::new(), BTreeSet::new());
    for br in &brs {
        let hist = j.resolve_history(run_id, &br.branch_id, None)?;
        let done = br.status == BranchStatus::Completed;
        for (i, e) in hist.iter().enumerate() {
            let key = (0u8, e.branch_id.clone(), e.seq);
            let sh = e.entry_hash.get(..8).unwrap_or(&e.entry_hash);
            let tm = i + 1 == hist.len() && e.branch_id == br.branch_id && done;
            let lbl = format!("{}@{}: {} ({sh})", e.branch_id, e.seq, e.phase);
            nm.entry(key.clone())
                .and_modify(|x: &mut NM| x.1 |= tm)
                .or_insert((lbl, tm, "entry"));
            if let Some(prev) = i.checked_sub(1).and_then(|p| hist.get(p)) {
                let pk = (0u8, prev.branch_id.clone(), prev.seq);
                es.insert((pk, key, Some(ev_label(&e.event_json))));
            }
        }
        if let Some(last) = hist.last()
            && last.branch_id != br.branch_id
        {
            let bk = (1u8, br.branch_id.clone(), br.fork_seq);
            let pk = (0u8, last.branch_id.clone(), last.seq);
            let (bid, fs, st) = (&br.branch_id, br.fork_seq, br.status.as_str());
            nm.insert(
                bk.clone(),
                (format!("{bid} (fork@{fs}, {st})"), done, "fork_head"),
            );
            es.insert((pk, bk, Some("fork".into())));
        }
    }
    let t = format!("run {} ({})", run.run_id, run.workflow_name);
    render_viz("run_dag", &t, (nm, es), fmt)
}

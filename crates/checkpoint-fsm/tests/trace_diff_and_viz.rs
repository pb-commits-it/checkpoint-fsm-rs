use checkpoint_fsm::{
    BudgetLimit, BudgetUsage, ForkMode, Journal, KernelError, PhaseEnum, StepOutput, TraceDiffKind,
    TransitionError, VizFormat, Workflow, diff_branches, diff_transition_traces, escape_dot_label,
    escape_mermaid_label, export_run_dag, export_workflow_graph, render_trace_diff,
    strip_controls_and_bidi,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use tempfile::TempDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum TPhase {
    Init,
    Working,
    Review,
    Done,
}
impl PhaseEnum for TPhase {
    const ALL: &'static [Self] = &[Self::Init, Self::Working, Self::Review, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::Working => "Working",
            Self::Review => "Review",
            Self::Done => "Done",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TState {
    phase: TPhase,
    tag: String,
    count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum TEvent {
    Start { label: String },
    Advance { delta: u64, note: String },
    ToReview { note: String },
    Finish,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TEffect {
    op: String,
}

struct TraceWf;
impl Workflow for TraceWf {
    type Phase = TPhase;
    type State = TState;
    type Event = TEvent;
    type Effect = TEffect;
    fn name(&self) -> &'static str {
        "trace-wf"
    }
    fn phase(s: &Self::State) -> Self::Phase {
        s.phase
    }
    fn initial_state(&self) -> Self::State {
        TState {
            phase: TPhase::Init,
            tag: "seed".into(),
            count: 0,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        &[
            (TPhase::Init, TPhase::Working),
            (TPhase::Working, TPhase::Working),
            (TPhase::Working, TPhase::Review),
            (TPhase::Review, TPhase::Done),
            (TPhase::Working, TPhase::Done),
        ]
    }
    fn is_terminal(p: Self::Phase) -> bool {
        p == TPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut n = s.clone();
        match (s.phase, e) {
            (TPhase::Init, TEvent::Start { label }) => {
                n.phase = TPhase::Working;
                n.tag = label.clone();
                Ok(StepOutput::new(n, vec![TEffect { op: label.clone() }]))
            }
            (TPhase::Working, TEvent::Advance { delta, note }) => {
                n.count += *delta;
                n.tag = note.clone();
                Ok(StepOutput::new(n, vec![TEffect { op: note.clone() }]))
            }
            (TPhase::Working, TEvent::ToReview { note }) => {
                n.phase = TPhase::Review;
                n.tag = note.clone();
                Ok(StepOutput::new(n, vec![]))
            }
            (TPhase::Working | TPhase::Review, TEvent::Finish) => {
                n.phase = TPhase::Done;
                Ok(StepOutput::new(n, vec![]))
            }
            _ => Err(TransitionError::Rejected {
                phase: s.phase.as_str().into(),
                reason: "bad event".into(),
            }),
        }
    }
    fn check_invariants(&self, _s: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum EvilPhase {
    Inject,
    UnicodeEnd,
}
impl PhaseEnum for EvilPhase {
    const ALL: &'static [Self] = &[Self::Inject, Self::UnicodeEnd];
    fn as_str(self) -> &'static str {
        match self {
            Self::Inject => {
                "Init\" [shape=record]; x -> y <script>\u{202E}-->\r\n\t\x00\x07\x7F\u{0085}|&#;[]{}'\\"
            }
            Self::UnicodeEnd => "Done\u{2066}阶段🔥\"label=<<b>pwn</b>>",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct EvilState {
    phase: EvilPhase,
}

struct EvilWf;
impl Workflow for EvilWf {
    type Phase = EvilPhase;
    type State = EvilState;
    type Event = String;
    type Effect = String;
    fn name(&self) -> &'static str {
        "evil\"wf\n<script>\u{202E}-->"
    }
    fn phase(s: &Self::State) -> Self::Phase {
        s.phase
    }
    fn initial_state(&self) -> Self::State {
        EvilState {
            phase: EvilPhase::Inject,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        &[(EvilPhase::Inject, EvilPhase::UnicodeEnd)]
    }
    fn is_terminal(p: Self::Phase) -> bool {
        p == EvilPhase::UnicodeEnd
    }
    fn step(
        &self,
        s: &Self::State,
        _e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        if s.phase == EvilPhase::Inject {
            Ok(StepOutput::new(
                EvilState {
                    phase: EvilPhase::UnicodeEnd,
                },
                vec![],
            ))
        } else {
            Err(TransitionError::Rejected {
                phase: s.phase.as_str().into(),
                reason: "done".into(),
            })
        }
    }
    fn check_invariants(&self, _s: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

fn contains_forbidden_ctrl_or_bidi(s: &str) -> bool {
    s.chars().any(|c| {
        let u = c as u32;
        u < 0x20
            || matches!(u, 0x7F..=0x9F)
            || matches!(
                c,
                '\u{202A}'..='\u{202E}'
                    | '\u{2066}'..='\u{2069}'
                    | '\u{200E}'
                    | '\u{200F}'
                    | '\u{061C}'
            )
    })
}

fn is_seq_node_id(s: &str) -> Option<usize> {
    let rest = s.strip_prefix('n')?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DotTok {
    Ident(String),
    Quoted(String),
    Arrow,
    LBrace,
    RBrace,
    LBracket,
    RBracket,
    Eq,
    Comma,
    Semi,
}

/// Whole-file lexer following the official Graphviz DOT specification:
/// inside `"..."`, ONLY `\"` escapes a double quote (`\\` remains two literal backslashes,
/// so `\\"` is a literal `\` followed by an escaped `\"` and does NOT close the string).
fn lex_dot_spec(dot: &str) -> Vec<DotTok> {
    let bytes = dot.as_bytes();
    let mut cur = 0usize;
    let mut toks = Vec::new();
    while cur < bytes.len() {
        let b = bytes[cur];
        if b.is_ascii_whitespace() {
            cur += 1;
            continue;
        }
        if b == b'"' {
            cur += 1;
            let mut raw = String::new();
            let mut closed = false;
            while cur < bytes.len() {
                let c = bytes[cur];
                if c == b'\\' && bytes.get(cur + 1) == Some(&b'"') {
                    // Per DOT spec, ONLY `\"` is an escape sequence inside quoted strings.
                    raw.push('\\');
                    raw.push('"');
                    cur += 2;
                } else if c == b'"' {
                    closed = true;
                    cur += 1;
                    break;
                } else {
                    let ch = dot[cur..].chars().next().unwrap();
                    raw.push(ch);
                    cur += ch.len_utf8();
                }
            }
            assert!(closed, "unclosed DOT quoted string in:\n{dot}");
            toks.push(DotTok::Quoted(raw));
        } else if b == b'-' && bytes.get(cur + 1) == Some(&b'>') {
            toks.push(DotTok::Arrow);
            cur += 2;
        } else if b == b'{' {
            toks.push(DotTok::LBrace);
            cur += 1;
        } else if b == b'}' {
            toks.push(DotTok::RBrace);
            cur += 1;
        } else if b == b'[' {
            toks.push(DotTok::LBracket);
            cur += 1;
        } else if b == b']' {
            toks.push(DotTok::RBracket);
            cur += 1;
        } else if b == b'=' {
            toks.push(DotTok::Eq);
            cur += 1;
        } else if b == b',' {
            toks.push(DotTok::Comma);
            cur += 1;
        } else if b == b';' {
            toks.push(DotTok::Semi);
            cur += 1;
        } else if b.is_ascii_alphabetic() || b == b'_' {
            let start = cur;
            while cur < bytes.len() && (bytes[cur].is_ascii_alphanumeric() || bytes[cur] == b'_') {
                cur += 1;
            }
            toks.push(DotTok::Ident(dot[start..cur].to_string()));
        } else {
            panic!(
                "disallowed structural DOT byte 0x{b:02x} ({}) at offset {cur} in:\n{dot}",
                b as char
            );
        }
    }
    toks
}

fn check_dot_label_allowlist(lbl: &str) {
    assert!(
        !lbl.contains('\\'),
        "raw backslash leaked into DOT label: {lbl:?}"
    );
    assert!(
        !lbl.contains('"'),
        "raw double quote leaked into DOT label: {lbl:?}"
    );
    assert!(
        !lbl.contains('\n') && !lbl.contains('\r'),
        "raw newline inside DOT label: {lbl:?}"
    );
    assert!(
        !contains_forbidden_ctrl_or_bidi(lbl),
        "control/bidi leaked into DOT label: {lbl:?}"
    );
    let bytes = lbl.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'&' {
            assert_eq!(
                bytes.get(i + 1),
                Some(&b'#'),
                "bare & not starting &#digits; entity at {i} in {lbl:?}"
            );
            let start = i + 2;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            assert!(
                end > start && bytes.get(end) == Some(&b';'),
                "invalid DOT numeric entity at {i} in {lbl:?}"
            );
            let code: u32 = lbl[start..end].parse().expect("valid entity codepoint");
            assert!(
                char::from_u32(code).is_some(),
                "invalid unicode scalar {code}"
            );
            i = end + 1;
        } else {
            let ok = b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b' ' | b'_' | b'.' | b':' | b'/' | b'(' | b')' | b'+' | b'-' | b'@' | b','
                );
            assert!(
                ok,
                "disallowed raw byte 0x{b:02x} ({}) in DOT label: {lbl:?}",
                b as char
            );
            i += 1;
        }
    }
}

/// Strict whole-file DOT-specification lexer + grammar validator.
fn validate_dot(dot: &str) -> (Vec<String>, Vec<String>) {
    assert!(dot.starts_with("digraph G {\n"), "bad DOT header: {dot}");
    assert!(dot.ends_with("}\n"), "bad DOT footer: {dot}");
    assert!(
        !dot.contains('\\'),
        "DOT output must not contain backslashes:\n{dot}"
    );

    let toks = lex_dot_spec(dot);
    let mut i = 0usize;
    assert_eq!(toks.get(i), Some(&DotTok::Ident("digraph".into())));
    i += 1;
    assert_eq!(toks.get(i), Some(&DotTok::Ident("G".into())));
    i += 1;
    assert_eq!(toks.get(i), Some(&DotTok::LBrace));
    i += 1;

    let mut labels = Vec::new();
    let mut node_ids = Vec::new();
    let mut declared = BTreeSet::new();

    while i < toks.len() && toks[i] != DotTok::RBrace {
        match toks.get(i) {
            Some(DotTok::Ident(k)) if k == "rankdir" => {
                assert_eq!(toks.get(i + 1), Some(&DotTok::Eq));
                assert_eq!(toks.get(i + 2), Some(&DotTok::Ident("LR".into())));
                assert_eq!(toks.get(i + 3), Some(&DotTok::Semi));
                i += 4;
            }
            Some(DotTok::Ident(k)) if k == "label" => {
                assert_eq!(toks.get(i + 1), Some(&DotTok::Eq));
                let Some(DotTok::Quoted(lbl)) = toks.get(i + 2) else {
                    panic!("expected quoted graph label at token {i}");
                };
                check_dot_label_allowlist(lbl);
                labels.push(lbl.clone());
                assert_eq!(toks.get(i + 3), Some(&DotTok::Semi));
                i += 4;
            }
            Some(DotTok::Ident(id)) => {
                assert!(is_seq_node_id(id).is_some(), "bad DOT node id: {id}");
                match toks.get(i + 1) {
                    Some(DotTok::Arrow) => {
                        let Some(DotTok::Ident(dst)) = toks.get(i + 2) else {
                            panic!("expected edge target after -> at token {i}");
                        };
                        assert!(is_seq_node_id(dst).is_some(), "bad DOT edge dst: {dst}");
                        assert!(declared.contains(id), "edge src {id} undeclared");
                        assert!(declared.contains(dst), "edge dst {dst} undeclared");
                        if toks.get(i + 3) == Some(&DotTok::Semi) {
                            i += 4;
                        } else {
                            assert_eq!(toks.get(i + 3), Some(&DotTok::LBracket));
                            assert_eq!(toks.get(i + 4), Some(&DotTok::Ident("label".into())));
                            assert_eq!(toks.get(i + 5), Some(&DotTok::Eq));
                            let Some(DotTok::Quoted(lbl)) = toks.get(i + 6) else {
                                panic!("expected quoted edge label at token {i}");
                            };
                            check_dot_label_allowlist(lbl);
                            labels.push(lbl.clone());
                            assert_eq!(toks.get(i + 7), Some(&DotTok::RBracket));
                            assert_eq!(toks.get(i + 8), Some(&DotTok::Semi));
                            i += 9;
                        }
                    }
                    Some(DotTok::LBracket) => {
                        assert_eq!(toks.get(i + 2), Some(&DotTok::Ident("label".into())));
                        assert_eq!(toks.get(i + 3), Some(&DotTok::Eq));
                        let Some(DotTok::Quoted(lbl)) = toks.get(i + 4) else {
                            panic!("expected quoted node label at token {i}");
                        };
                        check_dot_label_allowlist(lbl);
                        labels.push(lbl.clone());
                        assert_eq!(toks.get(i + 5), Some(&DotTok::Comma));
                        assert_eq!(toks.get(i + 6), Some(&DotTok::Ident("shape".into())));
                        assert_eq!(toks.get(i + 7), Some(&DotTok::Eq));
                        let Some(DotTok::Ident(sh)) = toks.get(i + 8) else {
                            panic!("expected shape ident at token {i}");
                        };
                        assert!(
                            sh == "box" || sh == "doublecircle",
                            "disallowed DOT node shape: {sh}"
                        );
                        assert_eq!(toks.get(i + 9), Some(&DotTok::RBracket));
                        assert_eq!(toks.get(i + 10), Some(&DotTok::Semi));
                        assert!(declared.insert(id.clone()), "duplicate DOT node id {id}");
                        node_ids.push(id.clone());
                        i += 11;
                    }
                    other => panic!("unexpected token after node id {id}: {other:?}"),
                }
            }
            other => panic!("unexpected top-level DOT token: {other:?}"),
        }
    }
    assert_eq!(toks.get(i), Some(&DotTok::RBrace));
    assert_eq!(i + 1, toks.len(), "trailing tokens after closing DOT brace");

    for (expected_idx, id) in node_ids.iter().enumerate() {
        assert_eq!(
            id,
            &format!("n{expected_idx}"),
            "node IDs must be sequential"
        );
    }
    (node_ids, labels)
}

/// Strict Mermaid allowlist validator: every label char is in [A-Za-z0-9 _.:/()+-] or #<digits>;
fn validate_mermaid(mmd: &str) -> (Vec<String>, Vec<String>) {
    let lines: Vec<&str> = mmd.lines().collect();
    assert_eq!(lines.first().copied(), Some("flowchart LR"));
    let mut node_ids = Vec::new();
    let mut declared = BTreeSet::new();
    let mut labels = Vec::new();

    let check_label = |lbl: &str| {
        assert!(!lbl.contains("<script>"), "raw <script> in Mermaid label");
        assert!(!lbl.contains("-->"), "raw --> in Mermaid label");
        assert!(
            !contains_forbidden_ctrl_or_bidi(lbl),
            "control/bidi in Mermaid label: {lbl:?}"
        );
        let bytes = lbl.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'#' {
                let start = i + 1;
                let mut end = start;
                while end < bytes.len() && bytes[end].is_ascii_digit() {
                    end += 1;
                }
                assert!(
                    end > start && bytes.get(end) == Some(&b';'),
                    "invalid Mermaid entity at {i} in {lbl:?}"
                );
                let code: u32 = lbl[start..end].parse().expect("valid entity codepoint");
                assert!(
                    char::from_u32(code).is_some(),
                    "invalid unicode scalar {code}"
                );
                i = end + 1;
            } else {
                let ok = b.is_ascii_alphanumeric()
                    || matches!(
                        b,
                        b' ' | b'_' | b'.' | b':' | b'/' | b'(' | b')' | b'+' | b'-'
                    );
                assert!(
                    ok,
                    "disallowed raw byte 0x{b:02x} ({}) in Mermaid label: {lbl:?}",
                    b as char
                );
                i += 1;
            }
        }
    };

    for &line in &lines[1..] {
        let t = line.trim();
        if let Some((lhs, rhs)) = t.split_once(" -->|\"") {
            assert!(declared.contains(lhs), "undeclared Mermaid src {lhs}");
            let (lbl, dst) = rhs.split_once("\"| ").expect("valid Mermaid edge label");
            assert!(declared.contains(dst), "undeclared Mermaid dst {dst}");
            check_label(lbl);
            labels.push(lbl.to_string());
        } else if let Some((lhs, dst)) = t.split_once(" --> ") {
            assert!(declared.contains(lhs), "undeclared Mermaid src {lhs}");
            assert!(declared.contains(dst), "undeclared Mermaid dst {dst}");
        } else if let Some((id, rest)) = t.split_once("[\"") {
            let lbl = rest.strip_suffix("\"]").expect("Mermaid node closing \"]");
            assert!(is_seq_node_id(id).is_some(), "bad Mermaid node id: {id}");
            check_label(lbl);
            assert!(declared.insert(id.to_string()), "duplicate Mermaid id {id}");
            node_ids.push(id.to_string());
            labels.push(lbl.to_string());
        } else {
            panic!("unexpected Mermaid line: {t}");
        }
    }

    for (expected_idx, id) in node_ids.iter().enumerate() {
        assert_eq!(
            id,
            &format!("n{expected_idx}"),
            "Mermaid IDs must be sequential"
        );
    }
    (node_ids, labels)
}

#[test]
fn transition_trace_diff_identical_prefix_multilevel_and_symmetry() {
    let dir = TempDir::new().unwrap();
    let j = Journal::open(dir.path().join("trace.sqlite")).unwrap();
    let wf = TraceWf;
    let u = |cost: u64, tok: u64| BudgetUsage {
        cost_micro_usd: cost,
        input_tokens: tok,
        output_tokens: tok / 2,
        wall_clock_ms: 10,
    };

    j.create_run(&wf, "r1", BudgetLimit::UNLIMITED, 2, 1000)
        .unwrap();
    j.append_step(
        &wf,
        "r1",
        "main",
        &TEvent::Start { label: "go".into() },
        u(100, 20),
        1001,
    )
    .unwrap();
    j.append_step(
        &wf,
        "r1",
        "main",
        &TEvent::Advance {
            delta: 5,
            note: "m2".into(),
        },
        u(200, 40),
        1002,
    )
    .unwrap();
    j.append_step(
        &wf,
        "r1",
        "main",
        &TEvent::ToReview { note: "rev".into() },
        u(50, 10),
        1003,
    )
    .unwrap();
    j.append_step(&wf, "r1", "main", &TEvent::Finish, u(10, 2), 1004)
        .unwrap();

    // Empty prefix fork at seq 1.
    j.fork_branch(
        "r1",
        "main",
        1,
        "empty-fork",
        ForkMode::CleanEventFork,
        1005,
    )
    .unwrap();
    // Multilevel fork: alt from main@1 -> alt-child from alt@2.
    j.fork_branch("r1", "main", 1, "alt", ForkMode::CleanEventFork, 1006)
        .unwrap();
    j.append_step(
        &wf,
        "r1",
        "alt",
        &TEvent::Advance {
            delta: 9,
            note: "a2".into(),
        },
        u(300, 60),
        1007,
    )
    .unwrap();
    j.fork_branch("r1", "alt", 2, "alt-child", ForkMode::CleanEventFork, 1008)
        .unwrap();
    j.append_step(
        &wf,
        "r1",
        "alt-child",
        &TEvent::Advance {
            delta: 1,
            note: "c3".into(),
        },
        u(40, 8),
        1009,
    )
    .unwrap();
    j.append_step(
        &wf,
        "r1",
        "alt-child",
        &TEvent::ToReview { note: "c4".into() },
        u(20, 4),
        1010,
    )
    .unwrap();
    j.append_step(&wf, "r1", "alt-child", &TEvent::Finish, u(5, 2), 1011)
        .unwrap();

    // 1) Identical branch diff.
    let same = diff_transition_traces(&j, &wf, "r1", "main", "main").unwrap();
    assert_eq!(same.lca_seq, 4);
    assert_eq!(same.first_divergence_seq, None);
    assert_eq!(same.rows.len(), 5);
    assert!(
        same.rows
            .iter()
            .all(|r| r.kind == TraceDiffKind::SharedPrefix)
    );
    assert_eq!(same.budget_delta_b_minus_a.cost_micro_usd, 0);
    assert!(same.tip_state_diffs.is_empty());

    // 2) Prefix branch diff + reverse symmetry.
    let pref = diff_transition_traces(&j, &wf, "r1", "main", "empty-fork").unwrap();
    let pref_rev = diff_transition_traces(&j, &wf, "r1", "empty-fork", "main").unwrap();
    assert_eq!(pref.lca_seq, 1);
    assert_eq!(pref.first_divergence_seq, Some(2));
    assert_eq!(pref.rows[0].kind, TraceDiffKind::SharedPrefix);
    assert_eq!(pref.rows[1].kind, TraceDiffKind::SharedPrefix);
    assert_eq!(pref.rows[2].kind, TraceDiffKind::OnlyInA);
    assert_eq!(pref_rev.rows[2].kind, TraceDiffKind::OnlyInB);
    assert_eq!(
        pref.budget_delta_b_minus_a.cost_micro_usd,
        -pref_rev.budget_delta_b_minus_a.cost_micro_usd
    );

    // 3) Multilevel fork diff matches diff_branches() 100% and is deterministic & symmetric.
    let bd = diff_branches(&j, &wf, "r1", "main", "alt-child").unwrap();
    let td1 = diff_transition_traces(&j, &wf, "r1", "main", "alt-child").unwrap();
    let td2 = diff_transition_traces(&j, &wf, "r1", "main", "alt-child").unwrap();
    assert_eq!(td1, td2);
    assert_eq!(td1.lca_branch, bd.lca_branch);
    assert_eq!(td1.lca_seq, bd.lca_seq);
    assert_eq!(td1.lca_hash, bd.lca_hash);
    assert_eq!(td1.first_divergence_seq, bd.first_divergence_seq);
    assert_eq!(td1.budget_delta_b_minus_a, bd.budget_delta_b_minus_a);
    assert_eq!(td1.divergence_state_diffs, bd.divergence_state_diffs);
    assert_eq!(td1.tip_state_diffs, bd.tip_state_diffs);
    assert_eq!(td1.rows.len(), 6);
    assert_eq!(td1.rows[1].kind, TraceDiffKind::SharedPrefix);
    assert_eq!(td1.rows[2].kind, TraceDiffKind::Diverged);
    assert_eq!(td1.rows[5].kind, TraceDiffKind::OnlyInB);

    // Per-step deltas sum to total spent.
    let sum_cost_b: i64 = td1
        .rows
        .iter()
        .filter_map(|r| r.step_b.as_ref())
        .map(|s| s.step_budget_delta.cost_micro_usd)
        .sum();
    let tip_cost_b = td1.rows[5]
        .step_b
        .as_ref()
        .unwrap()
        .total_budget_spent
        .cost_micro_usd as i64;
    assert_eq!(sum_cost_b, tip_cost_b);

    let rev = diff_transition_traces(&j, &wf, "r1", "alt-child", "main").unwrap();
    assert_eq!(
        td1.budget_delta_b_minus_a.cost_micro_usd,
        -rev.budget_delta_b_minus_a.cost_micro_usd
    );
    assert_eq!(rev.rows[5].kind, TraceDiffKind::OnlyInA);

    // Render trace-diff in DOT, Mermaid, JSON and validate strictly.
    let td_dot = render_trace_diff(&td1, VizFormat::Dot).unwrap();
    let td_mmd = render_trace_diff(&td1, VizFormat::Mermaid).unwrap();
    let td_json = render_trace_diff(&td1, VizFormat::Json).unwrap();
    validate_dot(&td_dot);
    validate_mermaid(&td_mmd);
    let parsed: Value = serde_json::from_str(&td_json).unwrap();
    assert_eq!(parsed["lca_seq"], Value::from(1));
}

#[test]
fn dot_tokenizer_mermaid_allowlist_and_adversarial_escaping() {
    // Direct helper checks.
    assert_eq!(
        strip_controls_and_bidi("a\r\nb\tc\x00\x1F\x7F\u{0085}\u{202E}\u{2066}\u{200F}\u{061C}d"),
        "a b cd"
    );
    assert_eq!(escape_dot_label("a\"b\\c\nd"), "a&#34;b&#92;c d");
    assert_eq!(escape_dot_label("x\\"), "x&#92;");
    assert_eq!(escape_dot_label("x\\\\"), "x&#92;&#92;");
    assert!(!escape_dot_label("x\\\"").contains('\\'));
    assert!(!escape_dot_label("x\\\"").contains('"'));
    assert_eq!(
        escape_mermaid_label("ok_1.2:a/b(c)+- \"<script>-->#34;\u{202E}"),
        "ok_1.2:a/b(c)+- #34;#60;script#62;--#62;#35;34#59;"
    );

    // 1) Adversarial workflow graph export across all 3 formats.
    let wf_dot_1 = export_workflow_graph(&EvilWf, VizFormat::Dot).unwrap();
    let wf_dot_2 = export_workflow_graph(&EvilWf, VizFormat::Dot).unwrap();
    assert_eq!(wf_dot_1, wf_dot_2);
    let (dot_ids, _) = validate_dot(&wf_dot_1);
    assert_eq!(dot_ids, vec!["n0", "n1"]);

    let wf_mmd_1 = export_workflow_graph(&EvilWf, VizFormat::Mermaid).unwrap();
    let wf_mmd_2 = export_workflow_graph(&EvilWf, VizFormat::Mermaid).unwrap();
    assert_eq!(wf_mmd_1, wf_mmd_2);
    let (mmd_ids, _) = validate_mermaid(&wf_mmd_1);
    assert_eq!(mmd_ids, vec!["n0", "n1"]);

    let wf_json = export_workflow_graph(&EvilWf, VizFormat::Json).unwrap();
    let wf_doc: Value = serde_json::from_str(&wf_json).unwrap();
    assert_eq!(wf_doc["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(wf_doc["edges"].as_array().unwrap().len(), 1);

    // 2) Adversarial run DAG export (hostile run_id, branch_ids, event payload, empty fork).
    let dir = TempDir::new().unwrap();
    let j = Journal::open(dir.path().join("evil.sqlite")).unwrap();
    let hostile_run = "run\"]; n0 -> n99; <script>\u{202E}-->\r\n";
    j.create_run(&EvilWf, hostile_run, BudgetLimit::UNLIMITED, 2, 100)
        .unwrap();
    j.append_step(
        &EvilWf,
        hostile_run,
        "main",
        &"ev\"<script>\u{202E}-->\n|&#;[]{}".to_string(),
        BudgetUsage::ZERO,
        101,
    )
    .unwrap();
    let hostile_br = "br\"]; x->y <script>alert(1)</script>\u{202E}-->\t\x07\u{0085}|[a]{b}#34;";
    j.fork_branch(
        hostile_run,
        "main",
        0,
        hostile_br,
        ForkMode::CleanEventFork,
        102,
    )
    .unwrap();
    let hostile_br2 = "br_empty\u{2066}<img src=x onerror=alert(1)>-->";
    j.fork_branch(
        hostile_run,
        "main",
        0,
        hostile_br2,
        ForkMode::CleanEventFork,
        103,
    )
    .unwrap();
    j.append_step(
        &EvilWf,
        hostile_run,
        hostile_br,
        &"step2\"\\-->".to_string(),
        BudgetUsage::ZERO,
        104,
    )
    .unwrap();

    let dag_dot_1 = export_run_dag(&j, hostile_run, VizFormat::Dot).unwrap();
    let dag_dot_2 = export_run_dag(&j, hostile_run, VizFormat::Dot).unwrap();
    assert_eq!(dag_dot_1, dag_dot_2);
    let (dag_dot_ids, _) = validate_dot(&dag_dot_1);
    assert_eq!(dag_dot_ids.len(), 4);

    let dag_mmd_1 = export_run_dag(&j, hostile_run, VizFormat::Mermaid).unwrap();
    let dag_mmd_2 = export_run_dag(&j, hostile_run, VizFormat::Mermaid).unwrap();
    assert_eq!(dag_mmd_1, dag_mmd_2);
    let (dag_mmd_ids, _) = validate_mermaid(&dag_mmd_1);
    assert_eq!(dag_mmd_ids.len(), 4);

    let dag_json = export_run_dag(&j, hostile_run, VizFormat::Json).unwrap();
    let dag_doc: Value = serde_json::from_str(&dag_json).unwrap();
    assert_eq!(dag_doc["nodes"].as_array().unwrap().len(), 4);
    assert_eq!(dag_doc["edges"].as_array().unwrap().len(), 3);
}

#[test]
fn export_run_dag_and_trace_diff_fail_closed_on_tamper() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("tamper.sqlite");
    let j = Journal::open(&db).unwrap();
    let wf = TraceWf;
    j.create_run(&wf, "r1", BudgetLimit::UNLIMITED, 2, 100)
        .unwrap();
    j.append_step(
        &wf,
        "r1",
        "main",
        &TEvent::Start { label: "ok".into() },
        BudgetUsage::ZERO,
        101,
    )
    .unwrap();
    j.fork_branch("r1", "main", 1, "alt", ForkMode::CleanEventFork, 102)
        .unwrap();
    j.append_step(&wf, "r1", "alt", &TEvent::Finish, BudgetUsage::ZERO, 103)
        .unwrap();
    assert!(export_run_dag(&j, "r1", VizFormat::Dot).is_ok());

    let raw = Connection::open(&db).unwrap();
    raw.execute(
        "UPDATE journal_entries SET phase='Tampered' WHERE run_id='r1' AND branch_id='alt' AND seq=2",
        [],
    )
    .unwrap();
    assert!(matches!(
        export_run_dag(&j, "r1", VizFormat::Dot),
        Err(KernelError::TamperDetected(_))
    ));
    assert!(matches!(
        diff_transition_traces(&j, &wf, "r1", "main", "alt"),
        Err(KernelError::TamperDetected(_))
    ));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum BackslashPhase {
    Start,
    MidSlash,
    EndSlash,
}
impl PhaseEnum for BackslashPhase {
    const ALL: &'static [Self] = &[Self::Start, Self::MidSlash, Self::EndSlash];
    fn as_str(self) -> &'static str {
        match self {
            Self::Start => "Start",
            Self::MidSlash => "Mid\\",
            Self::EndSlash => "End\\",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BackslashState {
    phase: BackslashPhase,
}

struct BackslashWf;
impl Workflow for BackslashWf {
    type Phase = BackslashPhase;
    type State = BackslashState;
    type Event = String;
    type Effect = String;
    fn name(&self) -> &'static str {
        "backslash-wf\\"
    }
    fn phase(s: &Self::State) -> Self::Phase {
        s.phase
    }
    fn initial_state(&self) -> Self::State {
        BackslashState {
            phase: BackslashPhase::Start,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        &[
            (BackslashPhase::Start, BackslashPhase::MidSlash),
            (BackslashPhase::MidSlash, BackslashPhase::EndSlash),
        ]
    }
    fn is_terminal(p: Self::Phase) -> bool {
        p == BackslashPhase::EndSlash
    }
    fn step(
        &self,
        s: &Self::State,
        _e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let next = match s.phase {
            BackslashPhase::Start => BackslashPhase::MidSlash,
            BackslashPhase::MidSlash => BackslashPhase::EndSlash,
            BackslashPhase::EndSlash => {
                return Err(TransitionError::Rejected {
                    phase: s.phase.as_str().into(),
                    reason: "terminal".into(),
                });
            }
        };
        Ok(StepOutput::new(BackslashState { phase: next }, vec![]))
    }
    fn check_invariants(&self, _s: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn dot_trailing_backslash_and_javascript_url_injection_blocked() {
    // Self-check: our DOT-specification lexer MUST reject the classic `\\"` injection vector!
    let injected_dot = concat!(
        "digraph G {\n",
        "  rankdir=LR;\n",
        "  label=\"poc\";\n",
        "  n0 [label=\"a\", shape=box];\n",
        "  n1 [label=\"b\", shape=box];\n",
        "  n2 [label=\"c\", shape=doublecircle];\n",
        "  n0 -> n1 [label=\"x\\\\\"];\n",
        "  n1 -> n2 [label=\"]; pwn [URL=<javascript:alert(1)>, label=<PWNED>]; //\"];\n",
        "}\n",
    );
    assert!(
        std::panic::catch_unwind(|| lex_dot_spec(injected_dot)).is_err(),
        "DOT-spec lexer must reject trailing-backslash quote escape injection"
    );
    assert!(
        std::panic::catch_unwind(|| validate_dot(injected_dot)).is_err(),
        "validate_dot must reject trailing-backslash quote escape injection"
    );

    // 1) Workflow graph with non-initial, non-terminal phase name ending in `\`.
    let wf_dot = export_workflow_graph(&BackslashWf, VizFormat::Dot).unwrap();
    let (wf_ids, wf_labels) = validate_dot(&wf_dot);
    assert_eq!(wf_ids, vec!["n0", "n1", "n2"]);
    assert!(wf_labels.iter().any(|l| l == "Mid&#92;"));
    assert!(!wf_dot.contains('\\'));
    validate_mermaid(&export_workflow_graph(&BackslashWf, VizFormat::Mermaid).unwrap());

    // 2) Run DAG & trace diff with trailing `\` and `\\` events + javascript: URL payload!
    let j = Journal::open_in_memory().unwrap();
    j.create_run(&BackslashWf, "run-bs\\", BudgetLimit::UNLIMITED, 2, 1_000)
        .unwrap();
    let ev1 = "x\\".to_string();
    let ev2 = "]; pwn [URL=<javascript:alert(1)>, label=<PWNED>]; //".to_string();
    j.append_step(
        &BackslashWf,
        "run-bs\\",
        "main",
        &ev1,
        BudgetUsage::ZERO,
        1_001,
    )
    .unwrap();
    j.append_step(
        &BackslashWf,
        "run-bs\\",
        "main",
        &ev2,
        BudgetUsage::ZERO,
        1_002,
    )
    .unwrap();

    j.fork_branch(
        "run-bs\\",
        "main",
        1,
        "alt\\",
        ForkMode::CleanEventFork,
        1_003,
    )
    .unwrap();
    let ev_alt = "y\\\\\"".to_string();
    j.append_step(
        &BackslashWf,
        "run-bs\\",
        "alt\\",
        &ev_alt,
        BudgetUsage::ZERO,
        1_004,
    )
    .unwrap();

    let dag_dot = export_run_dag(&j, "run-bs\\", VizFormat::Dot).unwrap();
    let (dag_ids, _) = validate_dot(&dag_dot);
    assert_eq!(
        dag_ids.len(),
        4,
        "must contain only the 4 real nodes (no injected node)"
    );
    assert!(!dag_dot.contains('\\'));
    assert!(!dag_dot.contains("URL="));
    assert!(!dag_dot.contains("<javascript:"));
    assert!(!dag_dot.contains("pwn ["));
    validate_mermaid(&export_run_dag(&j, "run-bs\\", VizFormat::Mermaid).unwrap());
    let dag_json: Value =
        serde_json::from_str(&export_run_dag(&j, "run-bs\\", VizFormat::Json).unwrap()).unwrap();
    assert_eq!(dag_json["nodes"].as_array().unwrap().len(), 4);

    let td = diff_transition_traces(&j, &BackslashWf, "run-bs\\", "main", "alt\\").unwrap();
    let td_dot = render_trace_diff(&td, VizFormat::Dot).unwrap();
    let (td_ids, _) = validate_dot(&td_dot);
    assert_eq!(td_ids.len(), 4);
    assert!(!td_dot.contains('\\'));
    assert!(!td_dot.contains("URL="));
    assert!(!td_dot.contains("<javascript:"));
    validate_mermaid(&render_trace_diff(&td, VizFormat::Mermaid).unwrap());
}

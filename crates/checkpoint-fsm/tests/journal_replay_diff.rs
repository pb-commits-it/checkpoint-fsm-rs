use checkpoint_fsm::{
    BranchStatus, BudgetLimit, BudgetUsage, EffectStatus, ForkMode, Journal, KernelError,
    PhaseEnum, ReplayMode, StepOutput, TransitionError, Workflow, declare_edges, diff_branches,
    replay_branch,
};
use proptest::prelude::*;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum CounterPhase {
    Init,
    Active,
    Done,
}

impl PhaseEnum for CounterPhase {
    const ALL: &'static [Self] = &[Self::Init, Self::Active, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::Active => "Active",
            Self::Done => "Done",
        }
    }
}

struct CounterFsm;
struct CInit;
struct CActive;
struct CDone;

declare_edges! {
    fsm: CounterFsm,
    phase_enum: CounterPhase,
    edges: [
        (CInit, CounterPhase::Init) -> (CActive, CounterPhase::Active),
        (CActive, CounterPhase::Active) -> (CActive, CounterPhase::Active),
        (CActive, CounterPhase::Active) -> (CDone, CounterPhase::Done),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CounterState {
    phase: CounterPhase,
    total: i64,
    notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum CounterEvent {
    Begin,
    Add { delta: i64, label: String },
    Finish,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum CounterEffect {
    EmitMetric { total: i64, label: String },
}

struct CounterWorkflow {
    /// Toggle to simulate a nondeterministic reducer bug during replay tests.
    skew_state: AtomicBool,
    skew_effect: AtomicBool,
}

impl CounterWorkflow {
    fn new() -> Self {
        Self {
            skew_state: AtomicBool::new(false),
            skew_effect: AtomicBool::new(false),
        }
    }
}

impl Workflow for CounterWorkflow {
    type Phase = CounterPhase;
    type State = CounterState;
    type Event = CounterEvent;
    type Effect = CounterEffect;

    fn name(&self) -> &'static str {
        "counter-workflow"
    }

    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }

    fn initial_state(&self) -> Self::State {
        CounterState {
            phase: CounterPhase::Init,
            total: 0,
            notes: vec![],
        }
    }

    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        CounterFsm::ALLOWED_EDGES
    }

    fn is_terminal(phase: Self::Phase) -> bool {
        phase == CounterPhase::Done
    }

    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (state.phase, event) {
            (CounterPhase::Init, CounterEvent::Begin) => Ok(StepOutput::new(
                CounterState {
                    phase: CounterPhase::Active,
                    ..state.clone()
                },
                vec![CounterEffect::EmitMetric {
                    total: 0,
                    label: "begin".to_string(),
                }],
            )),
            (CounterPhase::Active, CounterEvent::Add { delta, label }) => {
                let extra = if self.skew_state.load(Ordering::SeqCst) {
                    1
                } else {
                    0
                };
                let next_total = state.total + delta + extra;
                let mut notes = state.notes.clone();
                notes.push(label.clone());
                let eff_label = if self.skew_effect.load(Ordering::SeqCst) {
                    format!("{label}-drifted")
                } else {
                    label.clone()
                };
                Ok(StepOutput::new(
                    CounterState {
                        phase: CounterPhase::Active,
                        total: next_total,
                        notes,
                    },
                    vec![CounterEffect::EmitMetric {
                        total: next_total,
                        label: eff_label,
                    }],
                ))
            }
            (CounterPhase::Active, CounterEvent::Finish) => Ok(StepOutput::new(
                CounterState {
                    phase: CounterPhase::Done,
                    ..state.clone()
                },
                vec![],
            )),
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().to_string(),
                reason: format!("unexpected event {ev:?} in {phase:?}"),
            }),
        }
    }

    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.total < -1_000_000 {
            return Err("total below lower bound".to_string());
        }
        Ok(())
    }
}

fn usage(cost: u64, tok: u64, ms: u64) -> BudgetUsage {
    BudgetUsage {
        cost_micro_usd: cost,
        input_tokens: tok,
        output_tokens: tok / 2,
        wall_clock_ms: ms,
    }
}

#[test]
fn multilevel_branching_empty_branch_deep_fork_and_lca_diff() {
    let wf = CounterWorkflow::new();
    let journal = Journal::open_in_memory().unwrap();
    journal.verify_integrity().unwrap();

    journal
        .create_run(&wf, "run-1", BudgetLimit::UNLIMITED, 4, 1_000)
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-1",
            "main",
            &CounterEvent::Begin,
            usage(100, 10, 5),
            1_005,
        )
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-1",
            "main",
            &CounterEvent::Add {
                delta: 10,
                label: "s2".into(),
            },
            usage(200, 20, 10),
            1_015,
        )
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-1",
            "main",
            &CounterEvent::Add {
                delta: 5,
                label: "s3-main".into(),
            },
            usage(300, 30, 15),
            1_030,
        )
        .unwrap();

    // Fork exp-a at seq 2 with RequeueUnapplied; verify unapplied effects are copied with new branch scope.
    journal
        .fork_branch(
            "run-1",
            "main",
            2,
            "exp-a",
            ForkMode::RequeueUnapplied,
            1_040,
        )
        .unwrap();
    let exp_a_effects = journal.list_effects("run-1", "exp-a").unwrap();
    assert_eq!(
        exp_a_effects.len(),
        2,
        "seq 1 and seq 2 unapplied effects requeued"
    );
    assert!(
        exp_a_effects
            .iter()
            .all(|e| e.status == EffectStatus::Pending)
    );

    // Empty branch (0 local entries) must replay, diff, and support nested fork cleanly!
    let empty_rep =
        replay_branch(&journal, &wf, "run-1", "exp-a", None, ReplayMode::FullAudit).unwrap();
    assert_eq!(empty_rep.tip_seq, 2);
    assert_eq!(empty_rep.final_state.total, 10);

    // Fork exp-a at seq 1 (BEFORE exp-a.fork_seq = 2!) -> resolves through ancestry segment cleanly!
    journal
        .fork_branch(
            "run-1",
            "exp-a",
            1,
            "exp-deep",
            ForkMode::CleanEventFork,
            1_045,
        )
        .unwrap();
    assert!(
        journal
            .list_effects("run-1", "exp-deep")
            .unwrap()
            .is_empty()
    );

    // Advance exp-a and create second-level child exp-a2 + sibling exp-a3.
    journal
        .append_step(
            &wf,
            "run-1",
            "exp-a",
            &CounterEvent::Add {
                delta: 50,
                label: "s3-a".into(),
            },
            usage(500, 40, 20),
            1_060,
        )
        .unwrap();
    journal
        .fork_branch(
            "run-1",
            "exp-a",
            3,
            "exp-a2",
            ForkMode::CleanEventFork,
            1_070,
        )
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-1",
            "exp-a2",
            &CounterEvent::Add {
                delta: 7,
                label: "s4-a2".into(),
            },
            usage(100, 10, 5),
            1_075,
        )
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-1",
            "exp-a2",
            &CounterEvent::Finish,
            usage(50, 4, 2),
            1_080,
        )
        .unwrap();

    // Diff main vs nested grandchild exp-a2: LCA must be seq 2!
    let diff = diff_branches(&journal, &wf, "run-1", "main", "exp-a2").unwrap();
    assert_eq!(diff.lca_seq, 2);
    assert_eq!(diff.first_divergence_seq, Some(3));
    assert_eq!(diff.tip_seq_a, 3);
    assert_eq!(diff.tip_seq_b, 5);
    assert!(!diff.tip_state_diffs.is_empty());
    assert!(
        diff.tip_state_diffs.iter().any(|d| d.path == "$.total"),
        "expected $.total diff"
    );
    assert_eq!(
        diff.budget_delta_b_minus_a.cost_micro_usd,
        (500 + 100 + 50) - 300
    );
    assert_eq!(diff.budget_delta_b_minus_a.steps, 2);
    assert!(!diff.effects_only_in_a.is_empty());
    assert!(!diff.effects_only_in_b.is_empty());
}

#[test]
fn snapshot_accelerated_replay_matches_full_audit_across_100_steps() {
    let wf = CounterWorkflow::new();
    let journal = Journal::open_in_memory().unwrap();
    journal
        .create_run(&wf, "run-100", BudgetLimit::UNLIMITED, 16, 100)
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-100",
            "main",
            &CounterEvent::Begin,
            usage(10, 2, 1),
            101,
        )
        .unwrap();
    for i in 1..=98i64 {
        journal
            .append_step(
                &wf,
                "run-100",
                "main",
                &CounterEvent::Add {
                    delta: i,
                    label: format!("n{i}"),
                },
                usage(10, 2, 1),
                101 + i as u64,
            )
            .unwrap();
    }
    journal
        .append_step(
            &wf,
            "run-100",
            "main",
            &CounterEvent::Finish,
            usage(10, 2, 1),
            300,
        )
        .unwrap();

    let full = replay_branch(
        &journal,
        &wf,
        "run-100",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap();
    let snap = replay_branch(
        &journal,
        &wf,
        "run-100",
        "main",
        None,
        ReplayMode::FromLatestSnapshot,
    )
    .unwrap();
    assert_eq!(full.tip_seq, 100);
    assert_eq!(full.final_state, snap.final_state);
    assert_eq!(full.final_budget_spent, snap.final_budget_spent);
    assert_eq!(full.tip_hash, snap.tip_hash);
    assert!(snap.snapshot_seq_used.unwrap() >= 96);
    assert!(snap.steps_replayed <= 16);
}

#[test]
fn post_effect_budget_halt_preserves_pure_effects_hash_for_deterministic_replay() {
    let wf = CounterWorkflow::new();
    let journal = Journal::open_in_memory().unwrap();
    let limit = BudgetLimit {
        max_cost_micro_usd: Some(250),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    journal.create_run(&wf, "run-b", limit, 16, 10).unwrap();
    journal
        .append_step(
            &wf,
            "run-b",
            "main",
            &CounterEvent::Begin,
            usage(100, 10, 5),
            20,
        )
        .unwrap();
    let outcome = journal
        .append_step(
            &wf,
            "run-b",
            "main",
            &CounterEvent::Add {
                delta: 5,
                label: "over".into(),
            },
            usage(200, 10, 5), // total 300 > 250
            30,
        )
        .unwrap();
    assert!(outcome.budget_violation.is_some());

    let br = journal.get_branch("run-b", "main").unwrap();
    assert_eq!(br.status, BranchStatus::HaltedBudget);

    // Every pending/new effect on the halted branch must be cancelled!
    let effs = journal.list_effects("run-b", "main").unwrap();
    assert_eq!(effs.len(), 2);
    assert!(effs.iter().all(|e| e.status == EffectStatus::Cancelled));

    // Full audit replay MUST still pass because pure effects_hash was preserved unmodified!
    let rep = replay_branch(&journal, &wf, "run-b", "main", None, ReplayMode::FullAudit).unwrap();
    assert_eq!(rep.tip_seq, 2);
    assert_eq!(rep.final_budget_spent.cost_micro_usd, 300);

    // Further appends on halted branch must be rejected.
    let err = journal
        .append_step(
            &wf,
            "run-b",
            "main",
            &CounterEvent::Finish,
            usage(0, 0, 0),
            40,
        )
        .unwrap_err();
    assert!(matches!(err, KernelError::BranchHalted { .. }));
}

#[test]
fn detects_nondeterministic_reducer_state_and_effect_drift() {
    let wf = CounterWorkflow::new();
    let journal = Journal::open_in_memory().unwrap();
    journal
        .create_run(&wf, "run-nd", BudgetLimit::UNLIMITED, 16, 1)
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-nd",
            "main",
            &CounterEvent::Begin,
            usage(1, 1, 1),
            2,
        )
        .unwrap();
    journal
        .append_step(
            &wf,
            "run-nd",
            "main",
            &CounterEvent::Add {
                delta: 3,
                label: "x".into(),
            },
            usage(1, 1, 1),
            3,
        )
        .unwrap();

    wf.skew_state.store(true, Ordering::SeqCst);
    let err =
        replay_branch(&journal, &wf, "run-nd", "main", None, ReplayMode::FullAudit).unwrap_err();
    assert!(matches!(err, KernelError::ReplayDivergence { seq: 2, .. }));

    wf.skew_state.store(false, Ordering::SeqCst);
    wf.skew_effect.store(true, Ordering::SeqCst);
    let err =
        replay_branch(&journal, &wf, "run-nd", "main", None, ReplayMode::FullAudit).unwrap_err();
    assert!(matches!(err, KernelError::ReplayDivergence { seq: 2, .. }));
}

#[test]
fn detects_single_byte_tampering_across_all_ten_journal_fields() {
    let wf = CounterWorkflow::new();
    let mutations: &[(&str, &str)] = &[
        (
            "runs.initial_state_json",
            "UPDATE runs SET initial_state_json = '{\"notes\":[],\"phase\":\"Init\",\"total\":99}' WHERE run_id = 'r1'",
        ),
        (
            "journal_entries.event_json",
            "UPDATE journal_entries SET event_json = '{\"Add\":{\"delta\":99,\"label\":\"x\"}}' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "journal_entries.state_hash",
            "UPDATE journal_entries SET state_hash = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "journal_entries.effects_json",
            "UPDATE journal_entries SET effects_json = '[]' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "journal_entries.effects_hash",
            "UPDATE journal_entries SET effects_hash = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "journal_entries.prev_hash",
            "UPDATE journal_entries SET prev_hash = 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "journal_entries.entry_hash",
            "UPDATE journal_entries SET entry_hash = 'dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "journal_entries.budget_spent_json",
            "UPDATE journal_entries SET budget_spent_json = '{\"cost_micro_usd\":0,\"input_tokens\":0,\"output_tokens\":0,\"steps\":2,\"wall_clock_ms\":0}' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
        (
            "branches.fork_hash",
            "UPDATE branches SET fork_hash = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' WHERE run_id = 'r1' AND branch_id = 'alt'",
        ),
        (
            "snapshots.state_json",
            "UPDATE snapshots SET state_json = '{\"notes\":[],\"phase\":\"Active\",\"total\":777}' WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
        ),
    ];

    for &(label, sql) in mutations {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("tamper.sqlite");
        let j = Journal::open(&db_path).unwrap();
        j.create_run(&wf, "r1", BudgetLimit::UNLIMITED, 2, 10)
            .unwrap();
        j.append_step(&wf, "r1", "main", &CounterEvent::Begin, usage(10, 5, 1), 11)
            .unwrap();
        j.append_step(
            &wf,
            "r1",
            "main",
            &CounterEvent::Add {
                delta: 4,
                label: "x".into(),
            },
            usage(20, 5, 2),
            12,
        )
        .unwrap();
        j.fork_branch("r1", "main", 2, "alt", ForkMode::CleanEventFork, 13)
            .unwrap();
        j.append_step(&wf, "r1", "alt", &CounterEvent::Finish, usage(5, 1, 1), 14)
            .unwrap();
        drop(j);

        // Apply raw SQL tamper directly against SQLite file.
        let raw = Connection::open(&db_path).unwrap();
        raw.execute(sql, []).unwrap();
        drop(raw);

        let j2 = Journal::open(&db_path).unwrap();
        let res_full = replay_branch(&j2, &wf, "r1", "alt", None, ReplayMode::FullAudit);
        assert!(
            matches!(res_full, Err(KernelError::TamperDetected(_))),
            "tamper on {label} must fail FullAudit with TamperDetected, got: {res_full:?}"
        );

        // For snapshots.state_json and journal_entries.budget_spent_json, FromLatestSnapshot must ALSO reject!
        if label == "snapshots.state_json" || label == "journal_entries.budget_spent_json" {
            let res_snap =
                replay_branch(&j2, &wf, "r1", "main", None, ReplayMode::FromLatestSnapshot);
            assert!(
                matches!(res_snap, Err(KernelError::TamperDetected(_))),
                "tamper on {label} must fail FromLatestSnapshot with TamperDetected, got: {res_snap:?}"
            );
        }
    }
}

proptest! {
    #[test]
    fn prop_random_branch_tree_replay_and_diff_symmetry(
        deltas_a in prop::collection::vec(-100i64..100i64, 1..8),
        deltas_b in prop::collection::vec(-100i64..100i64, 1..8),
        fork_at_raw in 1u64..8u64,
    ) {
        let wf = CounterWorkflow::new();
        let j = Journal::open_in_memory().unwrap();
        j.create_run(&wf, "p1", BudgetLimit::UNLIMITED, 3, 1).unwrap();
        j.append_step(&wf, "p1", "main", &CounterEvent::Begin, usage(10, 2, 1), 2).unwrap();
        for (i, d) in deltas_a.iter().enumerate() {
            j.append_step(
                &wf,
                "p1",
                "main",
                &CounterEvent::Add { delta: *d, label: format!("a{i}") },
                usage(10, 2, 1),
                3 + i as u64,
            ).unwrap();
        }
        let max_seq = 1 + deltas_a.len() as u64;
        let fork_at = fork_at_raw.min(max_seq);
        j.fork_branch("p1", "main", fork_at, "b", ForkMode::CleanEventFork, 100).unwrap();
        for (i, d) in deltas_b.iter().enumerate() {
            j.append_step(
                &wf,
                "p1",
                "b",
                &CounterEvent::Add { delta: *d, label: format!("b{i}") },
                usage(15, 3, 2),
                101 + i as u64,
            ).unwrap();
        }

        let ra = replay_branch(&j, &wf, "p1", "main", None, ReplayMode::FullAudit).unwrap();
        let rb = replay_branch(&j, &wf, "p1", "b", None, ReplayMode::FullAudit).unwrap();
        let dab = diff_branches(&j, &wf, "p1", "main", "b").unwrap();
        let dba = diff_branches(&j, &wf, "p1", "b", "main").unwrap();

        prop_assert_eq!(dab.lca_seq, fork_at);
        prop_assert_eq!(dab.lca_seq, dba.lca_seq);
        prop_assert_eq!(dab.budget_delta_b_minus_a.cost_micro_usd, -dba.budget_delta_b_minus_a.cost_micro_usd);
        prop_assert_eq!(dab.budget_delta_b_minus_a.steps, rb.tip_seq as i64 - ra.tip_seq as i64);
    }
}

#[test]
fn audit_regressions_m1_m2_m3_l1_l2_l4() {
    let wf = CounterWorkflow::new();
    let dir = TempDir::new().unwrap();

    // M1: Forking BEFORE a later budget halt must requeue effects cancelled AFTER at_seq!
    let db_m1 = dir.path().join("m1.sqlite");
    let jm1 = Journal::open(&db_m1).unwrap();
    let lim = BudgetLimit {
        max_cost_micro_usd: Some(150),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    jm1.create_run(&wf, "rm1", lim, 16, 10).unwrap();
    jm1.append_step(
        &wf,
        "rm1",
        "main",
        &CounterEvent::Begin,
        usage(100, 10, 5),
        11,
    )
    .unwrap();
    // Step 2 breaches budget (100 + 200 > 150) -> cancels seq 1's pending effect at cancelled_at_seq = 2!
    let out2 = jm1
        .append_step(
            &wf,
            "rm1",
            "main",
            &CounterEvent::Add {
                delta: 1,
                label: "over".into(),
            },
            usage(200, 10, 5),
            12,
        )
        .unwrap();
    assert!(out2.budget_violation.is_some());
    assert_eq!(
        jm1.list_effects("rm1", "main").unwrap()[0].cancelled_at_seq,
        Some(2)
    );
    // Forking at seq 1 (BEFORE halt at seq 2) MUST requeue seq 1's effect!
    jm1.fork_branch(
        "rm1",
        "main",
        1,
        "retry-from-1",
        ForkMode::RequeueUnapplied,
        13,
    )
    .unwrap();
    let rq1 = jm1.list_effects("rm1", "retry-from-1").unwrap();
    assert_eq!(
        rq1.len(),
        1,
        "M1: effect cancelled at seq 2 must be requeued when forking at seq 1"
    );
    assert_eq!(rq1[0].status, EffectStatus::Pending);
    // Forking at seq 2 (AT/AFTER halt) must NOT requeue effects cancelled at seq 2!
    jm1.fork_branch("rm1", "main", 2, "at-halt", ForkMode::RequeueUnapplied, 14)
        .unwrap();
    assert!(jm1.list_effects("rm1", "at-halt").unwrap().is_empty());

    // M3a: Tampering with runs.budget_limit_json or branches.status MUST fail FullAudit!
    drop(jm1);
    let raw = Connection::open(&db_m1).unwrap();
    raw.execute(
        "UPDATE runs SET budget_limit_json = '{\"max_cost_micro_usd\":null,\"max_steps\":null,\"max_tokens\":null,\"max_wall_clock_ms\":null}' WHERE run_id = 'rm1'",
        [],
    )
    .unwrap();
    drop(raw);
    let jm1_re = Journal::open(&db_m1).unwrap();
    assert!(
        matches!(
            replay_branch(&jm1_re, &wf, "rm1", "main", None, ReplayMode::FullAudit),
            Err(KernelError::TamperDetected(_))
        ),
        "M3: tampering with runs.budget_limit_json must break run header hash"
    );

    // M3b: Tampering with an empty child branch's fork_hash MUST fail immediately on append!
    let db_m3 = dir.path().join("m3.sqlite");
    let jm3 = Journal::open(&db_m3).unwrap();
    jm3.create_run(&wf, "rm3", BudgetLimit::UNLIMITED, 2, 10)
        .unwrap();
    jm3.append_step(
        &wf,
        "rm3",
        "main",
        &CounterEvent::Begin,
        usage(10, 1, 1),
        11,
    )
    .unwrap();
    jm3.append_step(
        &wf,
        "rm3",
        "main",
        &CounterEvent::Add {
            delta: 1,
            label: "a".into(),
        },
        usage(10, 1, 1),
        12,
    )
    .unwrap();
    jm3.fork_branch("rm3", "main", 2, "child", ForkMode::CleanEventFork, 13)
        .unwrap();
    drop(jm3);
    let raw3 = Connection::open(&db_m3).unwrap();
    raw3.execute(
        "UPDATE branches SET fork_hash = 'deadbeef' WHERE run_id = 'rm3' AND branch_id = 'child'",
        [],
    )
    .unwrap();
    drop(raw3);
    let jm3_re = Journal::open(&db_m3).unwrap();
    assert!(
        matches!(
            jm3_re.append_step(
                &wf,
                "rm3",
                "child",
                &CounterEvent::Finish,
                usage(1, 1, 1),
                14
            ),
            Err(KernelError::TamperDetected(_))
        ),
        "M3: empty child branch with tampered fork_hash must reject append"
    );

    // M2 + L2 + L1: checkpoint_interval=0 and negative fork_seq rejected as TamperDetected (no panic, no stuck tx)!
    let db_m2 = dir.path().join("m2.sqlite");
    let jm2 = Journal::open(&db_m2).unwrap();
    jm2.create_run(&wf, "rm2", BudgetLimit::UNLIMITED, 2, 10)
        .unwrap();
    drop(jm2);
    let raw2 = Connection::open(&db_m2).unwrap();
    raw2.execute(
        "UPDATE runs SET checkpoint_interval = 0 WHERE run_id = 'rm2'",
        [],
    )
    .unwrap();
    drop(raw2);
    let jm2_re = Journal::open(&db_m2).unwrap();
    assert!(matches!(
        jm2_re.get_run("rm2"),
        Err(KernelError::TamperDetected(_))
    ));
    // Confirm connection is NOT stuck in an open transaction after error!
    assert!(
        jm2_re
            .create_run(&wf, "rm2-ok", BudgetLimit::UNLIMITED, 2, 20)
            .is_ok()
    );
    let raw2b = Connection::open(&db_m2).unwrap();
    raw2b
        .execute(
            "UPDATE branches SET fork_seq = -1 WHERE run_id = 'rm2-ok' AND branch_id = 'main'",
            [],
        )
        .unwrap();
    drop(raw2b);
    assert!(matches!(
        jm2_re.get_branch("rm2-ok", "main"),
        Err(KernelError::TamperDetected(_))
    ));

    // L-2: Tampered child branch whose fork_seq exceeds parent's tip MUST NOT validate against grandparent!
    let db_l2 = dir.path().join("l2_gp.sqlite");
    let jl2 = Journal::open(&db_l2).unwrap();
    jl2.create_run(&wf, "rl2", BudgetLimit::UNLIMITED, 4, 10)
        .unwrap();
    jl2.append_step(&wf, "rl2", "main", &CounterEvent::Begin, usage(1, 1, 1), 11)
        .unwrap();
    for i in 0..3u64 {
        jl2.append_step(
            &wf,
            "rl2",
            "main",
            &CounterEvent::Add {
                delta: 1,
                label: format!("m{i}"),
            },
            usage(1, 1, 1),
            12 + i,
        )
        .unwrap();
    }
    let main_hist = jl2.resolve_history("rl2", "main", None).unwrap();
    let main_seq4_hash = main_hist[4].entry_hash.clone();
    jl2.fork_branch("rl2", "main", 2, "parent", ForkMode::CleanEventFork, 20)
        .unwrap();
    jl2.append_step(
        &wf,
        "rl2",
        "parent",
        &CounterEvent::Add {
            delta: 9,
            label: "p3".into(),
        },
        usage(1, 1, 1),
        21,
    )
    .unwrap();
    jl2.fork_branch("rl2", "parent", 3, "child", ForkMode::CleanEventFork, 22)
        .unwrap();
    drop(jl2);
    let raw_l2 = Connection::open(&db_l2).unwrap();
    raw_l2
        .execute(
            "UPDATE branches SET fork_seq = 4, fork_hash = ?1 WHERE run_id = 'rl2' AND branch_id = 'child'",
            [&main_seq4_hash],
        )
        .unwrap();
    drop(raw_l2);
    let jl2_re = Journal::open(&db_l2).unwrap();
    assert!(
        matches!(
            jl2_re.resolve_history("rl2", "child", None),
            Err(KernelError::TamperDetected(_))
        ),
        "L-2: child fork_seq=4 must not fall through missing parent entry to grandparent main[4]"
    );
}

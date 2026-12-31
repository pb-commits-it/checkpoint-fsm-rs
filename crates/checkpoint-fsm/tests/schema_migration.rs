use checkpoint_fsm::{
    BudgetLimit, BudgetUsage, EffectExecutor, EffectOutcome, ForkMode, GraphError, Journal,
    KernelError, PayloadUpcaster, PhaseEnum, ReplayMode, Runner, StepOutput, TransitionError,
    UpcasterRegistry, VirtualClock, Workflow, canonical_json_string, declare_edges,
    hash_migration_digest, replay_branch, replay_branch_upcast, validate_graph,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::TempDir;

const V1_SCHEMA_SQL: &str = "
CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE runs (run_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, initial_state_json TEXT NOT NULL, budget_limit_json TEXT NOT NULL, checkpoint_interval INTEGER NOT NULL, created_at_ms INTEGER NOT NULL);
CREATE TABLE branches (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, parent_branch_id TEXT, fork_seq INTEGER NOT NULL, fork_hash TEXT NOT NULL, status TEXT NOT NULL, halt_reason TEXT, created_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id), FOREIGN KEY (run_id) REFERENCES runs(run_id));
CREATE TABLE journal_entries (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, prev_hash TEXT NOT NULL, entry_hash TEXT NOT NULL, phase TEXT NOT NULL, event_json TEXT NOT NULL, state_hash TEXT NOT NULL, effects_json TEXT NOT NULL, effects_hash TEXT NOT NULL, budget_spent_json TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE TABLE snapshots (run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, state_json TEXT NOT NULL, state_hash TEXT NOT NULL, PRIMARY KEY (run_id, branch_id, seq), FOREIGN KEY (run_id, branch_id, seq) REFERENCES journal_entries(run_id, branch_id, seq));
CREATE TABLE effect_ledger (idempotency_key TEXT PRIMARY KEY, run_id TEXT NOT NULL, branch_id TEXT NOT NULL, seq INTEGER NOT NULL, effect_index INTEGER NOT NULL, effect_json TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, outcome_event_json TEXT, usage_json TEXT, error_text TEXT, applied_seq INTEGER, cancelled_at_seq INTEGER, updated_at_ms INTEGER NOT NULL, UNIQUE (run_id, branch_id, seq, effect_index), FOREIGN KEY (run_id, branch_id) REFERENCES branches(run_id, branch_id));
CREATE INDEX idx_effect_ledger_branch_queue ON effect_ledger(run_id, branch_id, applied_seq, seq, effect_index);";

fn create_empty_v1_db(path: &std::path::Path) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(V1_SCHEMA_SQL).unwrap();
    conn.execute(
        "INSERT INTO schema_meta(key, value) VALUES('schema_version', '1')",
        [],
    )
    .unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum EvolPhase {
    Init,
    Active,
    Done,
}

impl PhaseEnum for EvolPhase {
    const ALL: &'static [Self] = &[Self::Init, Self::Active, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::Active => "Active",
            Self::Done => "Done",
        }
    }
}

struct EvolFsm;
struct EInit;
struct EActive;
struct EDone;

declare_edges! {
    fsm: EvolFsm,
    phase_enum: EvolPhase,
    edges: [
        (EInit, EvolPhase::Init) -> (EActive, EvolPhase::Active),
        (EActive, EvolPhase::Active) -> (EActive, EvolPhase::Active),
        (EActive, EvolPhase::Active) -> (EDone, EvolPhase::Done),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StateV1 {
    phase: EvolPhase,
    count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum EventV1 {
    Start,
    Bump { delta: i64 },
    Finish,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum EvolEffect {
    Notify { count: i64 },
}

struct WorkflowV1;
impl Workflow for WorkflowV1 {
    type Phase = EvolPhase;
    type State = StateV1;
    type Event = EventV1;
    type Effect = EvolEffect;
    fn name(&self) -> &'static str {
        "evol-counter"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        StateV1 {
            phase: EvolPhase::Init,
            count: 0,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        EvolFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == EvolPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (s.phase, e) {
            (EvolPhase::Init, EventV1::Start) => Ok(StepOutput::new(
                StateV1 {
                    phase: EvolPhase::Active,
                    count: 1,
                },
                vec![EvolEffect::Notify { count: 1 }],
            )),
            (EvolPhase::Active, EventV1::Bump { delta }) => Ok(StepOutput::new(
                StateV1 {
                    phase: EvolPhase::Active,
                    count: s.count + delta,
                },
                vec![],
            )),
            (EvolPhase::Active, EventV1::Finish) => Ok(StepOutput::new(
                StateV1 {
                    phase: EvolPhase::Done,
                    count: s.count,
                },
                vec![],
            )),
            (p, ev) => Err(TransitionError::Rejected {
                phase: p.as_str().into(),
                reason: format!("bad {ev:?}"),
            }),
        }
    }
    fn check_invariants(&self, s: &Self::State) -> Result<(), String> {
        if s.count < 0 {
            return Err("negative count".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StateV2 {
    phase: EvolPhase,
    count: i64,
    #[serde(default)]
    tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum EventV2 {
    Start,
    Bump { delta: i64, tag: String },
    Finish,
}

struct WorkflowV2;
impl Workflow for WorkflowV2 {
    type Phase = EvolPhase;
    type State = StateV2;
    type Event = EventV2;
    type Effect = EvolEffect;
    const STATE_SCHEMA_VERSION: u32 = 2;
    fn name(&self) -> &'static str {
        "evol-counter"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        StateV2 {
            phase: EvolPhase::Init,
            count: 0,
            tag: "v2".into(),
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        EvolFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == EvolPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (s.phase, e) {
            (EvolPhase::Init, EventV2::Start) => Ok(StepOutput::new(
                StateV2 {
                    phase: EvolPhase::Active,
                    count: 1,
                    tag: "v2".into(),
                },
                vec![EvolEffect::Notify { count: 1 }],
            )),
            (EvolPhase::Active, EventV2::Bump { delta, tag }) => Ok(StepOutput::new(
                StateV2 {
                    phase: EvolPhase::Active,
                    count: s.count + delta,
                    tag: tag.clone(),
                },
                vec![],
            )),
            (EvolPhase::Active, EventV2::Finish) => Ok(StepOutput::new(
                StateV2 {
                    phase: EvolPhase::Done,
                    count: s.count,
                    tag: s.tag.clone(),
                },
                vec![],
            )),
            (p, ev) => Err(TransitionError::Rejected {
                phase: p.as_str().into(),
                reason: format!("bad {ev:?}"),
            }),
        }
    }
    fn check_invariants(&self, s: &Self::State) -> Result<(), String> {
        if s.count < 0 {
            return Err("negative count".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StateV3 {
    phase: EvolPhase,
    count: i64,
    tag: String,
    doubled: i64,
}

struct WorkflowV3;
impl Workflow for WorkflowV3 {
    type Phase = EvolPhase;
    type State = StateV3;
    type Event = EventV2;
    type Effect = EvolEffect;
    const STATE_SCHEMA_VERSION: u32 = 3;
    fn name(&self) -> &'static str {
        "evol-counter"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        StateV3 {
            phase: EvolPhase::Init,
            count: 0,
            tag: "v2".into(),
            doubled: 0,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        EvolFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == EvolPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (s.phase, e) {
            (EvolPhase::Init, EventV2::Start) => Ok(StepOutput::new(
                StateV3 {
                    phase: EvolPhase::Active,
                    count: 1,
                    tag: "v2".into(),
                    doubled: 2,
                },
                vec![EvolEffect::Notify { count: 1 }],
            )),
            (EvolPhase::Active, EventV2::Bump { delta, tag }) => {
                let c = s.count + delta;
                Ok(StepOutput::new(
                    StateV3 {
                        phase: EvolPhase::Active,
                        count: c,
                        tag: tag.clone(),
                        doubled: c * 2,
                    },
                    vec![],
                ))
            }
            (EvolPhase::Active, EventV2::Finish) => Ok(StepOutput::new(
                StateV3 {
                    phase: EvolPhase::Done,
                    count: s.count,
                    tag: s.tag.clone(),
                    doubled: s.doubled,
                },
                vec![],
            )),
            (p, ev) => Err(TransitionError::Rejected {
                phase: p.as_str().into(),
                reason: format!("bad {ev:?}"),
            }),
        }
    }
    fn check_invariants(&self, s: &Self::State) -> Result<(), String> {
        if s.doubled != s.count * 2 {
            return Err("doubled invariant failed".into());
        }
        Ok(())
    }
}

struct ZeroVersionWorkflow;
impl Workflow for ZeroVersionWorkflow {
    type Phase = EvolPhase;
    type State = StateV1;
    type Event = EventV1;
    type Effect = EvolEffect;
    const STATE_SCHEMA_VERSION: u32 = 0;
    fn name(&self) -> &'static str {
        "zero-ver"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        WorkflowV1.initial_state()
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        EvolFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == EvolPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        WorkflowV1.step(s, e)
    }
    fn check_invariants(&self, s: &Self::State) -> Result<(), String> {
        WorkflowV1.check_invariants(s)
    }
}

struct Upcast1To2;
impl PayloadUpcaster for Upcast1To2 {
    fn from_version(&self) -> u32 {
        1
    }
    fn to_version(&self) -> u32 {
        2
    }
    fn upcast_state(&self, mut state: Value) -> Result<Value, KernelError> {
        if let Some(obj) = state.as_object_mut() {
            obj.insert("tag".into(), json!("v2"));
        }
        Ok(state)
    }
    fn upcast_event(&self, mut event: Value) -> Result<Value, KernelError> {
        if let Some(obj) = event.as_object_mut()
            && obj.get("type").and_then(Value::as_str) == Some("Bump")
        {
            obj.insert("tag".into(), json!("v2"));
        }
        Ok(event)
    }
}

struct Upcast2To3 {
    corrupt_doubled: bool,
}
impl PayloadUpcaster for Upcast2To3 {
    fn from_version(&self) -> u32 {
        2
    }
    fn to_version(&self) -> u32 {
        3
    }
    fn upcast_state(&self, mut state: Value) -> Result<Value, KernelError> {
        let c = state["count"].as_i64().unwrap_or(0);
        if let Some(obj) = state.as_object_mut() {
            let d = if self.corrupt_doubled && c > 0 {
                c * 2 + 1
            } else {
                c * 2
            };
            obj.insert("doubled".into(), json!(d));
        }
        Ok(state)
    }
    fn upcast_event(&self, event: Value) -> Result<Value, KernelError> {
        Ok(event)
    }
}

struct PanickingV2Exec;
impl EffectExecutor<WorkflowV2> for PanickingV2Exec {
    fn execute(&mut self, _eff: &EvolEffect, _key: &str) -> Result<EffectOutcome<EventV2>, String> {
        panic!("executor must never be invoked on schema version mismatch");
    }
}

#[test]
fn legacy_v1_opens_non_mutatingly_rejects_tamper_and_migrates_atomically() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("legacy_v1.sqlite");
    create_empty_v1_db(&db);

    // Opening a v1 database MUST be non-mutating (zero DDL, stays v1).
    let j_reader = Journal::open(&db).unwrap();
    assert_eq!(j_reader.schema_version().unwrap(), "1");
    assert!(j_reader.list_schema_migrations().unwrap().is_empty());

    // Creating a v1 workflow run works on v1 DB; v2 workflow run MUST fail closed!
    j_reader
        .create_run(&WorkflowV1, "\u{E000}-run", BudgetLimit::UNLIMITED, 2, 100)
        .unwrap();
    j_reader
        .append_step(
            &WorkflowV1,
            "\u{E000}-run",
            "main",
            &EventV1::Start,
            BudgetUsage::ZERO,
            101,
        )
        .unwrap();
    j_reader
        .create_run(&WorkflowV1, "\u{1F680}-run", BudgetLimit::UNLIMITED, 2, 102)
        .unwrap();
    j_reader
        .append_step(
            &WorkflowV1,
            "\u{1F680}-run",
            "main",
            &EventV1::Start,
            BudgetUsage::ZERO,
            103,
        )
        .unwrap();

    let v2_err = j_reader
        .create_run(&WorkflowV2, "r-v2", BudgetLimit::UNLIMITED, 2, 104)
        .unwrap_err();
    assert!(
        matches!(&v2_err, KernelError::InvalidInput(m) if m.contains("schema v1")),
        "expected v1 schema guard error, got {v2_err:?}"
    );

    // Verify no schema_migrations table was created on v1 open.
    {
        let raw = Connection::open(&db).unwrap();
        let has_mig: i64 = raw
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(has_mig, 0, "v1 open must not run DDL");
    }

    // Tamper with a copy (copying -wal too so committed runs are present) -> migrate_to_latest MUST fail closed!
    let tampered_db = dir.path().join("tampered_v1.sqlite");
    std::fs::copy(&db, &tampered_db).unwrap();
    let wal_src = std::path::PathBuf::from(format!("{}-wal", db.display()));
    if wal_src.exists() {
        let wal_dst = std::path::PathBuf::from(format!("{}-wal", tampered_db.display()));
        std::fs::copy(&wal_src, &wal_dst).unwrap();
    }
    {
        let raw = Connection::open(&tampered_db).unwrap();
        let updated = raw
            .execute(
                "UPDATE journal_entries SET phase = 'Done' WHERE run_id = '\u{E000}-run' AND seq = 1",
                [],
            )
            .unwrap();
        assert_eq!(updated, 1);
    }
    let jt = Journal::open(&tampered_db).unwrap();
    let terr = jt.migrate_to_latest(500).unwrap_err();
    assert!(
        matches!(terr, KernelError::TamperDetected(_)),
        "expected TamperDetected, got {terr:?}"
    );
    assert_eq!(jt.schema_version().unwrap(), "1");

    // Migrate the clean v1 DB via a second connection while j_reader stays open!
    let j_migrator = Journal::open(&db).unwrap();
    let expected_tips: Vec<(String, String, u64, String)> = vec![
        (
            "\u{E000}-run".into(),
            "main".into(),
            1,
            j_migrator
                .resolve_history("\u{E000}-run", "main", None)
                .unwrap()
                .last()
                .unwrap()
                .entry_hash
                .clone(),
        ),
        (
            "\u{1F680}-run".into(),
            "main".into(),
            1,
            j_migrator
                .resolve_history("\u{1F680}-run", "main", None)
                .unwrap()
                .last()
                .unwrap()
                .entry_hash
                .clone(),
        ),
    ];
    let expected_digest = hash_migration_digest(&expected_tips).unwrap();

    let report = j_migrator.migrate_to_latest(1_000).unwrap();
    assert!(report.migrated);
    assert_eq!(report.from_version, "1");
    assert_eq!(report.to_version, "2");
    assert_eq!(report.branches_verified, 2);
    assert_eq!(report.pre_digest, expected_digest);
    assert_eq!(report.post_digest, expected_digest);

    // Second migration call is idempotent.
    let again = j_migrator.migrate_to_latest(1_001).unwrap();
    assert!(!again.migrated);
    assert_eq!(again.from_version, "2");
    assert_eq!(again.to_version, "2");
    assert_eq!(again.pre_digest, expected_digest);
    assert_eq!(j_migrator.list_schema_migrations().unwrap().len(), 1);

    // Dynamic schema detection: j_reader (opened while DB was v1!) now sees v2 and can create v2 runs!
    assert_eq!(j_reader.schema_version().unwrap(), "2");
    j_reader
        .create_run(&WorkflowV2, "r-v2-now", BudgetLimit::UNLIMITED, 2, 1_005)
        .unwrap();
    assert_eq!(
        j_reader.get_run("r-v2-now").unwrap().state_schema_version,
        2
    );
    assert_eq!(
        j_reader
            .get_run("\u{E000}-run")
            .unwrap()
            .state_schema_version,
        1
    );
}

#[test]
fn workflow_state_schema_version_enforced_fail_closed_everywhere() {
    assert!(matches!(
        validate_graph(&ZeroVersionWorkflow),
        Err(GraphError::InvalidSchemaVersion(0))
    ));

    let j = Journal::open_in_memory().unwrap();
    j.create_run(&WorkflowV1, "run-v1", BudgetLimit::UNLIMITED, 2, 100)
        .unwrap();
    j.append_step(
        &WorkflowV1,
        "run-v1",
        "main",
        &EventV1::Start,
        BudgetUsage::ZERO,
        101,
    )
    .unwrap();

    // WorkflowV2 (STATE_SCHEMA_VERSION = 2) MUST NOT append, exact-replay, or drive a v1 run!
    let app_err = j
        .append_step(
            &WorkflowV2,
            "run-v1",
            "main",
            &EventV2::Bump {
                delta: 1,
                tag: "v2".into(),
            },
            BudgetUsage::ZERO,
            102,
        )
        .unwrap_err();
    assert!(
        matches!(&app_err, KernelError::InvalidInput(m) if m.contains("state_schema_version mismatch")),
        "expected version mismatch on append_step, got {app_err:?}"
    );

    for mode in [ReplayMode::FullAudit, ReplayMode::FromLatestSnapshot] {
        let rep_err = replay_branch(&j, &WorkflowV2, "run-v1", "main", None, mode).unwrap_err();
        assert!(
            matches!(&rep_err, KernelError::InvalidInput(m) if m.contains("state_schema_version mismatch")),
            "expected version mismatch on replay_branch({mode:?}), got {rep_err:?}"
        );
    }

    let clock = VirtualClock::new(200);
    let mut exec = PanickingV2Exec;
    let mut runner = Runner::new(&j, &WorkflowV2, &mut exec, &clock);
    let drv_err = runner.drive_branch("run-v1", "main").unwrap_err();
    assert!(
        matches!(&drv_err, KernelError::InvalidInput(m) if m.contains("state_schema_version mismatch")),
        "expected version mismatch on Runner::drive_branch, got {drv_err:?}"
    );
    let start_err = runner
        .start_with_event("run-v1", "main", &EventV2::Finish, BudgetUsage::ZERO)
        .unwrap_err();
    assert!(
        matches!(&start_err, KernelError::InvalidInput(m) if m.contains("state_schema_version mismatch")),
        "expected version mismatch on Runner::start_with_event, got {start_err:?}"
    );
}

#[test]
fn multi_hop_read_only_upcast_verifies_raw_tamper_and_commutativity() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("upcast.sqlite");
    let j = Journal::open(&db).unwrap();
    j.create_run(&WorkflowV1, "r1", BudgetLimit::UNLIMITED, 2, 100)
        .unwrap();
    j.append_step(
        &WorkflowV1,
        "r1",
        "main",
        &EventV1::Start,
        BudgetUsage::ZERO,
        101,
    )
    .unwrap();
    j.append_step(
        &WorkflowV1,
        "r1",
        "main",
        &EventV1::Bump { delta: 4 },
        BudgetUsage::ZERO,
        102,
    )
    .unwrap();
    j.append_step(
        &WorkflowV1,
        "r1",
        "main",
        &EventV1::Bump { delta: 5 },
        BudgetUsage::ZERO,
        103,
    )
    .unwrap();
    j.append_step(
        &WorkflowV1,
        "r1",
        "main",
        &EventV1::Finish,
        BudgetUsage::ZERO,
        104,
    )
    .unwrap();

    let hist_before = j.resolve_history("r1", "main", None).unwrap();

    let mut reg = UpcasterRegistry::new();
    reg.register(Box::new(Upcast1To2)).unwrap();
    reg.register(Box::new(Upcast2To3 {
        corrupt_doubled: false,
    }))
    .unwrap();

    // Duplicate registration & non-contiguous version hops rejected.
    assert!(reg.register(Box::new(Upcast1To2)).is_err());

    let full = replay_branch_upcast(
        &j,
        &WorkflowV3,
        &reg,
        "r1",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap();
    let snap = replay_branch_upcast(
        &j,
        &WorkflowV3,
        &reg,
        "r1",
        "main",
        None,
        ReplayMode::FromLatestSnapshot,
    )
    .unwrap();
    assert_eq!(full.source_state_schema_version, 1);
    assert_eq!(full.target_state_schema_version, 3);
    assert_eq!(full.report.final_state.count, 10);
    assert_eq!(full.report.final_state.doubled, 20);
    assert_eq!(full.report.final_state.tag, "v2");
    assert_eq!(full.report.final_state, snap.report.final_state);
    assert_eq!(full.upcast_state_hash, snap.upcast_state_hash);
    assert_eq!(full.report.tip_hash, snap.report.tip_hash);
    assert!(full.snapshots_checked >= 2);

    // Source v1 history remains 100% immutable!
    assert_eq!(j.resolve_history("r1", "main", None).unwrap(), hist_before);
    assert_eq!(j.get_run("r1").unwrap().state_schema_version, 1);

    // Downgrade rejected!
    j.create_run(&WorkflowV3, "r3", BudgetLimit::UNLIMITED, 2, 200)
        .unwrap();
    let down_err = replay_branch_upcast(
        &j,
        &WorkflowV2,
        &reg,
        "r3",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap_err();
    assert!(matches!(down_err, KernelError::InvalidInput(_)));

    // Non-commutative upcaster MUST fail with ReplayDivergence at persisted snapshot!
    let mut bad_reg = UpcasterRegistry::new();
    bad_reg.register(Box::new(Upcast1To2)).unwrap();
    bad_reg
        .register(Box::new(Upcast2To3 {
            corrupt_doubled: true,
        }))
        .unwrap();
    let div_err = replay_branch_upcast(
        &j,
        &WorkflowV3,
        &bad_reg,
        "r1",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap_err();
    assert!(
        matches!(div_err, KernelError::ReplayDivergence { .. }),
        "expected ReplayDivergence on non-commutative upcaster, got {div_err:?}"
    );

    // Tampered raw snapshot MUST fail with TamperDetected BEFORE upcasting!
    {
        let raw = Connection::open(&db).unwrap();
        let forged = canonical_json_string(&StateV1 {
            phase: EvolPhase::Active,
            count: 999,
        })
        .unwrap();
        raw.execute(
            "UPDATE snapshots SET state_json = ?1 WHERE run_id = 'r1' AND branch_id = 'main' AND seq = 2",
            [&forged],
        )
        .unwrap();
    }
    let tamp_err = replay_branch_upcast(
        &j,
        &WorkflowV3,
        &reg,
        "r1",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap_err();
    assert!(
        matches!(tamp_err, KernelError::TamperDetected(_)),
        "expected TamperDetected before upcast, got {tamp_err:?}"
    );
}

#[test]
fn interrupted_v1_init_recovery_ddl_guard_and_concurrent_first_open() {
    let dir = TempDir::new().unwrap();

    // 1. Interrupted v0.1 init: empty 6-column runs + kernel tables without schema_version row -> repaired cleanly to v2!
    let interrupted = dir.path().join("interrupted_v1.sqlite");
    {
        let raw = Connection::open(&interrupted).unwrap();
        raw.execute_batch(V1_SCHEMA_SQL).unwrap();
    }
    let j = Journal::open(&interrupted).unwrap();
    assert_eq!(j.schema_version().unwrap(), "2");
    j.create_run(&WorkflowV2, "after-repair", BudgetLimit::UNLIMITED, 4, 10)
        .unwrap();
    j.fork_branch(
        "after-repair",
        "main",
        0,
        "alt",
        ForkMode::CleanEventFork,
        11,
    )
    .unwrap();
    assert_eq!(j.get_run("after-repair").unwrap().state_schema_version, 2);

    // 2. Non-empty DB with missing schema_version -> fail closed with TamperDetected!
    let corrupt = dir.path().join("corrupt_missing_meta.sqlite");
    create_empty_v1_db(&corrupt);
    {
        let jtmp = Journal::open(&corrupt).unwrap();
        jtmp.create_run(&WorkflowV1, "nonempty", BudgetLimit::UNLIMITED, 4, 10)
            .unwrap();
    }
    {
        let raw = Connection::open(&corrupt).unwrap();
        raw.execute("DELETE FROM schema_meta WHERE key = 'schema_version'", [])
            .unwrap();
    }
    assert!(matches!(
        Journal::open(&corrupt),
        Err(KernelError::TamperDetected(_))
    ));

    // 3. Unrelated SQLite DB with empty non-matching `runs` table -> MUST fail closed without altering schema!
    let foreign = dir.path().join("foreign_app.sqlite");
    {
        let raw = Connection::open(&foreign).unwrap();
        raw.execute_batch("CREATE TABLE runs (id INTEGER PRIMARY KEY, label TEXT);")
            .unwrap();
    }
    assert!(matches!(
        Journal::open(&foreign),
        Err(KernelError::InvalidInput(_))
    ));
    {
        let raw = Connection::open(&foreign).unwrap();
        let cols: Vec<String> = raw
            .prepare("PRAGMA table_info(runs)")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            cols,
            vec!["id".to_string(), "label".to_string()],
            "foreign DB schema must remain untouched"
        );
    }

    // 4. Unrelated SQLite DB with extra non-kernel table -> MUST fail closed!
    let foreign2 = dir.path().join("foreign_extra.sqlite");
    {
        let raw = Connection::open(&foreign2).unwrap();
        raw.execute_batch("CREATE TABLE users (id INTEGER PRIMARY KEY);")
            .unwrap();
    }
    assert!(matches!(
        Journal::open(&foreign2),
        Err(KernelError::InvalidInput(_))
    ));

    // 5. Concurrent first-open race: 8 threads opening the exact same fresh DB path simultaneously!
    let race_db = Arc::new(dir.path().join("concurrent_first_open.sqlite"));
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let p = race_db.clone();
        let b = barrier.clone();
        handles.push(thread::spawn(move || {
            b.wait();
            let opened = Journal::open(p.as_path()).expect("concurrent first open must succeed");
            assert_eq!(opened.schema_version().unwrap(), "2");
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

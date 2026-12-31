use checkpoint_fsm::{
    BudgetLimit, BudgetUsage, CompactionCrashPoint, CompactionPolicy, DeltaOp, DeltaSegment,
    ForkMode, Journal, KernelError, MAX_JSON_DEPTH, PayloadUpcaster, PhaseEnum, ReplayMode,
    StepOutput, TransitionError, UpcasterRegistry, Workflow, apply_state_delta,
    compute_state_delta, declare_edges, replay_branch, replay_branch_upcast,
};
use proptest::prelude::*;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use tempfile::TempDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum BigPhase {
    Init,
    Running,
    Done,
}
impl PhaseEnum for BigPhase {
    const ALL: &'static [Self] = &[Self::Init, Self::Running, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::Running => "Running",
            Self::Done => "Done",
        }
    }
}
struct BigFsm;
struct BInit;
struct BRun;
struct BDone;
declare_edges! {
    fsm: BigFsm,
    phase_enum: BigPhase,
    edges: [
        (BInit, BigPhase::Init) -> (BRun, BigPhase::Running),
        (BRun, BigPhase::Running) -> (BRun, BigPhase::Running),
        (BRun, BigPhase::Running) -> (BDone, BigPhase::Done),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BigState {
    phase: BigPhase,
    step: u64,
    blob: String,
    items: Vec<String>,
    tags: Vec<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum BigEvent {
    Start,
    Tick { n: u64, note: String },
    Stop,
}
struct BigWorkflow {
    blob_bytes: usize,
}
impl Workflow for BigWorkflow {
    type Phase = BigPhase;
    type State = BigState;
    type Event = BigEvent;
    type Effect = ();
    fn name(&self) -> &'static str {
        "big-state-wf"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        BigState {
            phase: BigPhase::Init,
            step: 0,
            blob: "X".repeat(self.blob_bytes),
            items: (0..16).map(|i| format!("slot-{i}")).collect(),
            tags: vec![0; 12],
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        BigFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == BigPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut next = s.clone();
        match (s.phase, e) {
            (BigPhase::Init, BigEvent::Start) => {
                next.phase = BigPhase::Running;
                next.step = 1;
                Ok(StepOutput::new(next, vec![]))
            }
            (BigPhase::Running, BigEvent::Tick { n, note }) => {
                next.step += 1;
                let idx = (*n as usize) % next.items.len();
                next.items[idx] = format!("{note}-{n}");
                let tidx = (*n as usize) % next.tags.len();
                next.tags[tidx] = *n;
                Ok(StepOutput::new(next, vec![]))
            }
            (BigPhase::Running, BigEvent::Stop) => {
                next.phase = BigPhase::Done;
                next.step += 1;
                Ok(StepOutput::new(next, vec![]))
            }
            (p, ev) => Err(TransitionError::Rejected {
                phase: p.as_str().into(),
                reason: format!("bad {ev:?}"),
            }),
        }
    }
    fn check_invariants(&self, _state: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BigStateV2 {
    phase: BigPhase,
    step: u64,
    blob: String,
    items: Vec<String>,
    tags: Vec<u64>,
    version_tag: String,
}
struct BigWorkflowV2 {
    blob_bytes: usize,
}
impl Workflow for BigWorkflowV2 {
    type Phase = BigPhase;
    type State = BigStateV2;
    type Event = BigEvent;
    type Effect = ();
    const STATE_SCHEMA_VERSION: u32 = 2;
    fn name(&self) -> &'static str {
        "big-state-wf"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        let base = BigWorkflow {
            blob_bytes: self.blob_bytes,
        }
        .initial_state();
        BigStateV2 {
            phase: base.phase,
            step: base.step,
            blob: base.blob,
            items: base.items,
            tags: base.tags,
            version_tag: "v2".into(),
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        BigFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == BigPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let v1 = BigState {
            phase: s.phase,
            step: s.step,
            blob: s.blob.clone(),
            items: s.items.clone(),
            tags: s.tags.clone(),
        };
        let out = BigWorkflow {
            blob_bytes: self.blob_bytes,
        }
        .step(&v1, e)?;
        Ok(StepOutput::new(
            BigStateV2 {
                phase: out.state.phase,
                step: out.state.step,
                blob: out.state.blob,
                items: out.state.items,
                tags: out.state.tags,
                version_tag: s.version_tag.clone(),
            },
            vec![],
        ))
    }
    fn check_invariants(&self, _state: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

struct BigUpcaster;
impl PayloadUpcaster for BigUpcaster {
    fn from_version(&self) -> u32 {
        1
    }
    fn to_version(&self) -> u32 {
        2
    }
    fn upcast_state(&self, mut state: Value) -> Result<Value, KernelError> {
        if let Some(m) = state.as_object_mut() {
            m.insert("version_tag".into(), json!("v2"));
        }
        Ok(state)
    }
    fn upcast_event(&self, event: Value) -> Result<Value, KernelError> {
        Ok(event)
    }
}

fn arb_json(depth: u32) -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        (-100_000i64..100_000i64).prop_map(|n| json!(n)),
        "[a-zA-Z0-9_./\u{E000}\u{1F680}]{0,8}".prop_map(Value::String),
    ];
    leaf.prop_recursive(depth, 48, 24, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..=24).prop_map(Value::Array),
            prop::collection::btree_map("[a-z0-9./_\u{E000}\u{1F680}]{1,6}", inner, 0..=8)
                .prop_map(|m| Value::Object(m.into_iter().collect::<Map<_, _>>())),
        ]
    })
}

proptest! {
    #[test]
    fn prop_delta_round_trip_nested_maps_unicode_nulls_and_long_arrays(
        base in arb_json(3),
        target in arb_json(3),
    ) {
        let ops = compute_state_delta(&base, &target).unwrap();
        let recon = apply_state_delta(&base, &ops).unwrap();
        prop_assert_eq!(recon, target);
    }
}

#[test]
fn delta_codec_numeric_array_ordering_and_adversarial_rejection() {
    // Explicit > 10 element array growth verifies numeric ordering (Index(2) < Index(10)).
    let base = json!({"arr": [0, 1]});
    let target = json!({"arr": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]});
    let ops = compute_state_delta(&base, &target).unwrap();
    assert_eq!(apply_state_delta(&base, &ops).unwrap(), target);
    let idx_positions: Vec<usize> = ops
        .iter()
        .filter_map(|op| match op {
            DeltaOp::Set { path, .. } => match path.last() {
                Some(DeltaSegment::Index(i)) => Some(*i),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(idx_positions, vec![2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);

    // Adversarial rejections -> all MUST return KernelError::TamperDetected!
    let bad_ops = vec![
        // Sparse array padding (index > arr.len())
        DeltaOp::Set {
            path: vec![DeltaSegment::Key("arr".into()), DeltaSegment::Index(99)],
            value: json!(1),
        },
        // Truncate beyond current len
        DeltaOp::TruncateArray {
            path: vec![DeltaSegment::Key("arr".into())],
            len: 50,
        },
        // Key segment on array
        DeltaOp::Set {
            path: vec![
                DeltaSegment::Key("arr".into()),
                DeltaSegment::Key("bad".into()),
            ],
            value: json!(1),
        },
        // Index segment on object
        DeltaOp::Set {
            path: vec![DeltaSegment::Index(0)],
            value: json!(1),
        },
        // Remove missing key
        DeltaOp::Remove {
            path: vec![DeltaSegment::Key("missing".into())],
        },
        // Remove root
        DeltaOp::Remove { path: vec![] },
        // Path depth > MAX_JSON_DEPTH
        DeltaOp::Set {
            path: (0..=MAX_JSON_DEPTH)
                .map(|i| DeltaSegment::Key(format!("k{i}")))
                .collect(),
            value: json!(1),
        },
    ];
    for op in bad_ops {
        let err = apply_state_delta(&base, &[op]).unwrap_err();
        assert!(
            matches!(err, KernelError::TamperDetected(_)),
            "expected TamperDetected, got {err:?}"
        );
    }

    // Value exceeding MAX_JSON_DEPTH rejected in both compute and apply!
    let mut deep = json!(1);
    for _ in 0..=MAX_JSON_DEPTH {
        deep = json!([deep]);
    }
    assert!(compute_state_delta(&json!({}), &deep).is_err());
    let deep_apply = apply_state_delta(
        &json!({}),
        &[DeltaOp::Set {
            path: vec![DeltaSegment::Key("d".into())],
            value: deep,
        }],
    )
    .unwrap_err();
    assert!(matches!(deep_apply, KernelError::TamperDetected(_)));
}

#[test]
fn bounded_compaction_transitive_fork_anchors_delta_tamper_and_upcast_interop() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("compact.sqlite");
    let wf = BigWorkflow { blob_bytes: 8192 };
    let j = Journal::open(&db).unwrap();
    j.create_run(&wf, "r1", BudgetLimit::UNLIMITED, 4, 1_000)
        .unwrap();
    j.append_step(
        &wf,
        "r1",
        "main",
        &BigEvent::Start,
        BudgetUsage::ZERO,
        1_001,
    )
    .unwrap();
    for i in 1..=118u64 {
        j.append_step_with_delta(
            &wf,
            "r1",
            "main",
            &BigEvent::Tick {
                n: i,
                note: "s".into(),
            },
            BudgetUsage::ZERO,
            1_001 + i,
            2,
        )
        .unwrap();
    }
    j.append_step(&wf, "r1", "main", &BigEvent::Stop, BudgetUsage::ZERO, 2_000)
        .unwrap();

    // Direct child at seq 40, and grandchild forked off child at seq 28 (transitive anchor on main!).
    j.fork_branch("r1", "main", 40, "child", ForkMode::CleanEventFork, 2_010)
        .unwrap();
    j.append_step(
        &wf,
        "r1",
        "child",
        &BigEvent::Tick {
            n: 999,
            note: "c".into(),
        },
        BudgetUsage::ZERO,
        2_011,
    )
    .unwrap();
    j.fork_branch(
        "r1",
        "child",
        28,
        "grandchild",
        ForkMode::CleanEventFork,
        2_012,
    )
    .unwrap();
    j.append_step(
        &wf,
        "r1",
        "grandchild",
        &BigEvent::Tick {
            n: 777,
            note: "g".into(),
        },
        BudgetUsage::ZERO,
        2_013,
    )
    .unwrap();

    let pre_main = replay_branch(&j, &wf, "r1", "main", None, ReplayMode::FullAudit).unwrap();
    let pre_child = replay_branch(&j, &wf, "r1", "child", None, ReplayMode::FullAudit).unwrap();
    let pre_grand =
        replay_branch(&j, &wf, "r1", "grandchild", None, ReplayMode::FullAudit).unwrap();

    let policy = CompactionPolicy {
        max_full_snapshots: 4,
        preserve_fork_anchors: true,
        convert_pruned_to_delta: true,
    };
    let report = j.compact_snapshots("r1", "main", policy, 3_000).unwrap();
    assert!(report.pruned_snapshots >= 20);
    assert_eq!(report.deltas_created, report.pruned_snapshots);
    assert!(
        report.retained_full_snapshots <= policy.max_full_snapshots + 2,
        "retained {} exceeded bound",
        report.retained_full_snapshots
    );
    assert!(
        report.bytes_after * 2 < report.bytes_before,
        "expected >50% byte reduction, got {} -> {}",
        report.bytes_before,
        report.bytes_after
    );

    // Transitive fork anchors at seq 28 and 40 MUST still exist as full snapshots on main!
    {
        let raw = Connection::open(&db).unwrap();
        for anchor in [0i64, 28, 40, 120] {
            let cnt: i64 = raw
                .query_row(
                    "SELECT COUNT(*) FROM snapshots WHERE run_id='r1' AND branch_id='main' AND seq=?1",
                    [anchor],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(cnt, 1, "expected retained anchor snapshot at seq {anchor}");
        }
    }

    // Both FullAudit and FromLatestSnapshot match uncompacted tip_hash byte-for-byte!
    for (br, expected_hash) in [
        ("main", &pre_main.tip_hash),
        ("child", &pre_child.tip_hash),
        ("grandchild", &pre_grand.tip_hash),
    ] {
        let f = replay_branch(&j, &wf, "r1", br, None, ReplayMode::FullAudit).unwrap();
        let s = replay_branch(&j, &wf, "r1", br, None, ReplayMode::FromLatestSnapshot).unwrap();
        assert_eq!(&f.tip_hash, expected_hash);
        assert_eq!(&s.tip_hash, expected_hash);
    }

    // Upcast replay works seamlessly over delta-reconstructed states!
    let mut reg = UpcasterRegistry::new();
    reg.register(Box::new(BigUpcaster)).unwrap();
    let wf2 = BigWorkflowV2 { blob_bytes: 8192 };
    let up_full = replay_branch_upcast(
        &j,
        &wf2,
        &reg,
        "r1",
        "main",
        Some(102),
        ReplayMode::FullAudit,
    )
    .unwrap();
    let up_snap = replay_branch_upcast(
        &j,
        &wf2,
        &reg,
        "r1",
        "main",
        Some(102),
        ReplayMode::FromLatestSnapshot,
    )
    .unwrap();
    assert_eq!(up_full.report.final_state, up_snap.report.final_state);
    assert_eq!(up_full.upcast_state_hash, up_snap.upcast_state_hash);

    // Single-byte tamper in snapshot_deltas.{delta_json, delta_hash, state_hash} caught by BOTH modes!
    let delta_seq: i64 = {
        let raw = Connection::open(&db).unwrap();
        raw.query_row(
            "SELECT seq FROM snapshot_deltas WHERE run_id='r1' AND branch_id='main' ORDER BY seq DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    for col in ["delta_json", "delta_hash", "state_hash"] {
        let copy = dir.path().join(format!("tamper_{col}.sqlite"));
        std::fs::copy(&db, &copy).unwrap();
        let wal = Path::new(&format!("{}-wal", db.display())).to_path_buf();
        if wal.exists() {
            std::fs::copy(&wal, format!("{}-wal", copy.display())).unwrap();
        }
        {
            let raw = Connection::open(&copy).unwrap();
            let val: String = raw
                .query_row(
                    &format!("SELECT {col} FROM snapshot_deltas WHERE run_id='r1' AND branch_id='main' AND seq=?1"),
                    [delta_seq],
                    |r| r.get(0),
                )
                .unwrap();
            let mut bytes = val.into_bytes();
            bytes[0] = if bytes[0] == b'0' { b'1' } else { b'0' };
            let bad = String::from_utf8(bytes).unwrap();
            raw.execute(
                &format!("UPDATE snapshot_deltas SET {col}=?1 WHERE run_id='r1' AND branch_id='main' AND seq=?2"),
                rusqlite::params![bad, delta_seq],
            )
            .unwrap();
        }
        let jt = Journal::open(&copy).unwrap();
        assert!(matches!(
            replay_branch(&jt, &wf, "r1", "main", None, ReplayMode::FullAudit),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(matches!(
            replay_branch(
                &jt,
                &wf,
                "r1",
                "main",
                Some(delta_seq as u64),
                ReplayMode::FromLatestSnapshot
            ),
            Err(KernelError::TamperDetected(_))
        ));
    }
}

fn wal_len(db: &Path) -> u64 {
    let wal = Path::new(&format!("{}-wal", db.display())).to_path_buf();
    std::fs::metadata(wal).map(|m| m.len()).unwrap_or(0)
}

fn build_multi_kib_db(db: &Path) -> usize {
    let wf = BigWorkflow { blob_bytes: 8192 };
    let j = Journal::open(db).unwrap();
    j.create_run(&wf, "sig", BudgetLimit::UNLIMITED, 1, 100)
        .unwrap();
    j.append_step(&wf, "sig", "main", &BigEvent::Start, BudgetUsage::ZERO, 101)
        .unwrap();
    for i in 1..=40u64 {
        j.append_step(
            &wf,
            "sig",
            "main",
            &BigEvent::Tick {
                n: i,
                note: "payload".into(),
            },
            BudgetUsage::ZERO,
            101 + i,
        )
        .unwrap();
    }
    drop(j);
    // Checkpoint cleanly so WAL starts at 0 bytes before worker runs compaction!
    let raw = Connection::open(db).unwrap();
    raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    let count: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM snapshots WHERE run_id='sig' AND branch_id='main'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    count as usize
}

#[test]
fn sigkill_compaction_worker_entry() {
    let Ok(db_str) = std::env::var("CFSM_COMPACT_DB") else {
        return;
    };
    let cutpoint = std::env::var("CFSM_COMPACT_CUTPOINT").unwrap();
    let target = match cutpoint.as_str() {
        "after_delta_insert" => CompactionCrashPoint::AfterDeltaInsertBeforeDelete,
        "after_delete_before_commit" => CompactionCrashPoint::AfterDeleteBeforeCommit,
        "post_commit" => CompactionCrashPoint::PostCommit,
        other => panic!("unknown cutpoint {other}"),
    };
    let db = Path::new(&db_str);
    let j = Journal::open(db).unwrap();
    j.set_cache_size_pages(1).unwrap();
    j.set_wal_autocheckpoint(0).unwrap();
    let wal_before = wal_len(db);
    let policy = CompactionPolicy {
        max_full_snapshots: 2,
        preserve_fork_anchors: true,
        convert_pruned_to_delta: true,
    };
    let mut hook = |pt: CompactionCrashPoint| {
        if pt == target {
            let wal_after = wal_len(db);
            assert!(
                wal_after > wal_before && wal_after.saturating_sub(wal_before) >= 4096,
                "expected real WAL spill >= 4096 bytes before READY at {cutpoint}: before={wal_before} after={wal_after}"
            );
            println!("READY {wal_before} {wal_after}");
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
            }
        }
        Ok(())
    };
    let _ = j.compact_snapshots_with_hook("sig", "main", policy, 9_000, &mut hook);
}

#[test]
fn real_os_sigkill_compaction_recovery_across_all_three_cutpoints() {
    let wf = BigWorkflow { blob_bytes: 8192 };
    let exe = std::env::current_exe().unwrap();

    for (cutpoint, expect_committed) in [
        ("after_delta_insert", false),
        ("after_delete_before_commit", false),
        ("post_commit", true),
    ] {
        let dir = TempDir::new().unwrap();
        let db = dir.path().join(format!("kill_{cutpoint}.sqlite"));
        let orig_snaps = build_multi_kib_db(&db);
        assert!(orig_snaps >= 40);

        let mut child = Command::new(&exe)
            .args(["--exact", "sigkill_compaction_worker_entry", "--nocapture"])
            .env("CFSM_COMPACT_DB", &db)
            .env("CFSM_COMPACT_CUTPOINT", cutpoint)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn sigkill compaction worker");

        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut saw_ready = false;
        while reader.read_line(&mut line).unwrap() > 0 {
            if line.starts_with("READY ") {
                saw_ready = true;
                break;
            }
            line.clear();
        }
        assert!(
            saw_ready,
            "worker never printed READY for {cutpoint}; stderr={}",
            String::from_utf8_lossy(&child.wait_with_output().unwrap().stderr)
        );

        child.kill().expect("send SIGKILL");
        let status = child.wait().expect("reap killed worker");
        assert_eq!(
            status.signal(),
            Some(9),
            "expected SIGKILL (9) for {cutpoint}, got {status:?}"
        );

        // Reopen database and verify atomic rollback vs durable commit + integrity + foreign keys!
        let j = Journal::open(&db).unwrap();
        j.verify_integrity().unwrap();
        let full = replay_branch(&j, &wf, "sig", "main", None, ReplayMode::FullAudit).unwrap();
        let snap =
            replay_branch(&j, &wf, "sig", "main", None, ReplayMode::FromLatestSnapshot).unwrap();
        assert_eq!(full.tip_hash, snap.tip_hash);
        drop(j);

        let raw = Connection::open(&db).unwrap();
        let fk_violations: usize = raw
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query_map([], |_| Ok(()))
            .unwrap()
            .count();
        assert_eq!(fk_violations, 0, "foreign_key_check failed for {cutpoint}");

        let snap_cnt: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM snapshots WHERE run_id='sig' AND branch_id='main'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let delta_cnt: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM snapshot_deltas WHERE run_id='sig' AND branch_id='main'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        drop(raw);

        if expect_committed {
            assert_eq!(
                snap_cnt, 2,
                "post_commit must keep compacted snapshot count"
            );
            assert_eq!(
                delta_cnt as usize,
                orig_snaps - 2,
                "post_commit must preserve all compacted deltas durably"
            );
        } else {
            assert_eq!(
                snap_cnt as usize, orig_snaps,
                "{cutpoint} must roll back all original snapshots atomically"
            );
            assert_eq!(delta_cnt, 0, "{cutpoint} must leave 0 half-applied deltas");
            // Re-compaction MUST succeed cleanly after crash rollback!
            let j2 = Journal::open(&db).unwrap();
            let rep = j2
                .compact_snapshots(
                    "sig",
                    "main",
                    CompactionPolicy {
                        max_full_snapshots: 2,
                        preserve_fork_anchors: true,
                        convert_pruned_to_delta: true,
                    },
                    9_500,
                )
                .unwrap();
            assert_eq!(rep.retained_full_snapshots, 2);
            assert_eq!(rep.deltas_created, orig_snaps - 2);
        }
    }
}

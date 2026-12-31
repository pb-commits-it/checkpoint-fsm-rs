use checkpoint_fsm::{
    BudgetLimit, BudgetUsage, DEFAULT_MAX_INSPECT_COPY_BYTES, DeltaOp, DeltaSegment, ForkMode,
    Journal, KernelError, MAX_ANCESTRY_DEPTH, MAX_JSON_DEPTH, PhaseEnum, ReplayMode, StepOutput,
    TransitionError, Workflow, apply_state_delta, canonicalize_raw_json, compute_state_delta,
    replay_branch,
};
use proptest::prelude::*;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tempfile::TempDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum FPhase {
    Open,
    Done,
}
impl PhaseEnum for FPhase {
    const ALL: &'static [Self] = &[Self::Open, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Open => "Open",
            Self::Done => "Done",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct FState {
    phase: FPhase,
    n: u64,
    blob: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum FEvent {
    Inc(String),
    Finish,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct FEffect {
    tag: String,
}

struct FuzzWf;
impl Workflow for FuzzWf {
    type Phase = FPhase;
    type State = FState;
    type Event = FEvent;
    type Effect = FEffect;
    fn name(&self) -> &'static str {
        "fuzz-wf"
    }
    fn phase(s: &Self::State) -> Self::Phase {
        s.phase
    }
    fn initial_state(&self) -> Self::State {
        FState {
            phase: FPhase::Open,
            n: 0,
            blob: "init".into(),
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        &[(FPhase::Open, FPhase::Open), (FPhase::Open, FPhase::Done)]
    }
    fn is_terminal(p: Self::Phase) -> bool {
        p == FPhase::Done
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut next = s.clone();
        match (s.phase, e) {
            (FPhase::Open, FEvent::Inc(t)) => {
                next.n += 1;
                next.blob = t.clone();
                Ok(StepOutput::new(next, vec![FEffect { tag: t.clone() }]))
            }
            (FPhase::Open, FEvent::Finish) => {
                next.phase = FPhase::Done;
                Ok(StepOutput::new(next, vec![]))
            }
            _ => Err(TransitionError::Rejected {
                phase: s.phase.as_str().into(),
                reason: "bad".into(),
            }),
        }
    }
    fn check_invariants(&self, _s: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

fn sha256_file(p: &Path) -> String {
    let bytes = fs::read(p).expect("read file for sha256");
    let mut h = Sha256::new();
    h.update(&bytes);
    format!("{:x}", h.finalize())
}

fn wal_path(p: &Path) -> std::path::PathBuf {
    let mut os = p.as_os_str().to_os_string();
    os.push("-wal");
    os.into()
}

fn shm_path(p: &Path) -> std::path::PathBuf {
    let mut os = p.as_os_str().to_os_string();
    os.push("-shm");
    os.into()
}

fn make_wal_snapshot(dir: &Path, steps: u64) -> (std::path::PathBuf, HashSet<String>) {
    let live_db = dir.join("live.sqlite");
    let j = Journal::open(&live_db).unwrap();
    j.set_wal_autocheckpoint(0).unwrap();
    let wf = FuzzWf;
    let mut valid_tips = HashSet::new();
    let g = j
        .create_run(&wf, "r1", BudgetLimit::UNLIMITED, 4, 1000)
        .unwrap();
    valid_tips.insert(g.entry_hash);
    for i in 1..=steps {
        let out = j
            .append_step(
                &wf,
                "r1",
                "main",
                &FEvent::Inc(format!("payload-{i:04}-{}", "x".repeat(120))),
                BudgetUsage::ZERO,
                1000 + i,
            )
            .unwrap();
        valid_tips.insert(out.entry.entry_hash);
    }
    // Copy .sqlite + .sqlite-wal while writer is still open (no checkpoint, no -shm copied).
    let frozen = dir.join("frozen.sqlite");
    fs::copy(&live_db, &frozen).unwrap();
    fs::copy(wal_path(&live_db), wal_path(&frozen)).unwrap();
    assert!(
        fs::metadata(wal_path(&frozen)).unwrap().len() >= 32 + 4096,
        "expected non-trivial WAL with multiple frames"
    );
    assert!(!shm_path(&frozen).exists());
    drop(j);
    (frozen, valid_tips)
}

#[test]
fn test_verify_journal_and_health_check_never_mutate_or_create_db_wal_shm() {
    let dir = TempDir::new().unwrap();
    let (db, _) = make_wal_snapshot(dir.path(), 30);
    let wal = wal_path(&db);
    let shm = shm_path(&db);

    let db_sha_before = sha256_file(&db);
    let wal_sha_before = sha256_file(&wal);
    assert!(!shm.exists());

    // 1) Healthy DB with non-empty WAL and no -shm: zero mutation, zero -shm creation.
    let health = Journal::inspect_storage_health(&db);
    assert!(health.is_healthy(), "health failed: {health:?}");
    assert!(health.sqlite_header_valid);
    assert!(health.integrity_ok);
    assert!(health.foreign_keys_ok);
    assert!(health.wal_present && health.wal_bytes >= 32 + 4096 && health.wal_header_valid);
    assert_eq!(health.schema_version.as_deref(), Some("2"));
    assert_eq!(health.branches_checked, 1);
    assert_eq!(sha256_file(&db), db_sha_before);
    assert_eq!(sha256_file(&wal), wal_sha_before);
    assert!(!shm.exists(), "inspect_storage_health must NOT create -shm");

    // 2) open_snapshot_copy reads WAL data, refuses writes (SQLITE_OPEN_READ_ONLY), leaves originals untouched.
    {
        let copy = Journal::open_snapshot_copy(&db, DEFAULT_MAX_INSPECT_COPY_BYTES).unwrap();
        let hist = copy.resolve_history("r1", "main", None).unwrap();
        assert_eq!(hist.len(), 31);
        let write_attempt = copy.append_step(
            &FuzzWf,
            "r1",
            "main",
            &FEvent::Finish,
            BudgetUsage::ZERO,
            9999,
        );
        assert!(
            write_attempt.is_err(),
            "SnapshotCopyJournal must open read-only and reject writes"
        );
    }
    assert_eq!(sha256_file(&db), db_sha_before);
    assert_eq!(sha256_file(&wal), wal_sha_before);
    assert!(!shm.exists());

    // 3) Symlink canonicalization: symlink in separate directory still locates target's -wal!
    #[cfg(unix)]
    {
        let link_dir = TempDir::new().unwrap();
        let link = link_dir.path().join("alias.sqlite");
        std::os::unix::fs::symlink(&db, &link).unwrap();
        let lh = Journal::inspect_storage_health(&link);
        assert!(lh.is_healthy(), "symlink health failed: {lh:?}");
        assert!(lh.wal_present && lh.wal_bytes >= 32 + 4096);
        let lcopy = Journal::open_snapshot_copy(&link, DEFAULT_MAX_INSPECT_COPY_BYTES).unwrap();
        assert_eq!(lcopy.resolve_history("r1", "main", None).unwrap().len(), 31);
        assert!(!shm.exists());
        assert!(!shm_path(&link).exists());

        // 4) Read-only 0444 source DB + WAL succeeds without DDL errors.
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&db, fs::Permissions::from_mode(0o444)).unwrap();
        fs::set_permissions(&wal, fs::Permissions::from_mode(0o444)).unwrap();
        let ro_h = Journal::inspect_storage_health(&db);
        assert!(ro_h.is_healthy(), "0444 read-only source failed: {ro_h:?}");
        let ro_copy = Journal::open_snapshot_copy(&db, DEFAULT_MAX_INSPECT_COPY_BYTES).unwrap();
        assert_eq!(
            ro_copy.resolve_history("r1", "main", None).unwrap().len(),
            31
        );
        fs::set_permissions(&db, fs::Permissions::from_mode(0o644)).unwrap();
        fs::set_permissions(&wal, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(sha256_file(&db), db_sha_before);
        assert_eq!(sha256_file(&wal), wal_sha_before);
        assert!(!shm.exists());

        // 5) Non-regular file (directory) rejected immediately without blocking.
        let dir_err = Journal::open_snapshot_copy(dir.path(), DEFAULT_MAX_INSPECT_COPY_BYTES);
        assert!(matches!(dir_err, Err(KernelError::InvalidInput(_))));
    }

    // 6) Anti-DoS max_copy_bytes cap enforcement.
    let cap_h = Journal::inspect_storage_health_with_limit(&db, 1024);
    assert!(!cap_h.is_healthy());
    assert!(
        cap_h.failures.iter().any(|f| f.contains("max_copy_bytes")),
        "expected max_copy_bytes failure: {cap_h:?}"
    );
    assert!(matches!(
        Journal::open_snapshot_copy(&db, 1024),
        Err(KernelError::InvalidInput(_))
    ));
    assert_eq!(sha256_file(&db), db_sha_before);
    assert_eq!(sha256_file(&wal), wal_sha_before);
    assert!(!shm.exists());

    // 7) Damaged 0-byte main file paired with intact non-empty -wal (no -shm):
    //    MUST report failure from raw bytes AND preserve -wal byte-for-byte across
    //    inspect_storage_health, open_snapshot_copy, AND Journal::open!
    let dmg_dir = TempDir::new().unwrap();
    let dmg_db = dmg_dir.path().join("damaged.sqlite");
    let dmg_wal = wal_path(&dmg_db);
    let dmg_shm = shm_path(&dmg_db);
    fs::write(&dmg_db, b"").unwrap();
    fs::copy(&wal, &dmg_wal).unwrap();
    let dmg_wal_sha = sha256_file(&dmg_wal);

    let dh = Journal::inspect_storage_health(&dmg_db);
    assert!(!dh.is_healthy());
    assert!(!dh.sqlite_header_valid);
    assert!(dh.wal_present && dh.wal_bytes >= 32 + 4096 && dh.wal_header_valid);
    assert!(dmg_wal.exists(), "WAL MUST NOT be deleted!");
    assert_eq!(sha256_file(&dmg_wal), dmg_wal_sha);
    assert_eq!(fs::metadata(&dmg_db).unwrap().len(), 0);
    assert!(!dmg_shm.exists());

    assert!(matches!(
        Journal::open_snapshot_copy(&dmg_db, DEFAULT_MAX_INSPECT_COPY_BYTES),
        Err(KernelError::TamperDetected(_))
    ));
    assert!(dmg_wal.exists() && sha256_file(&dmg_wal) == dmg_wal_sha);
    assert!(!dmg_shm.exists());

    // Journal::open guard protects every other CLI command from deleting the WAL too!
    assert!(matches!(
        Journal::open(&dmg_db),
        Err(KernelError::TamperDetected(_))
    ));
    assert!(dmg_wal.exists() && sha256_file(&dmg_wal) == dmg_wal_sha);
    assert!(!dmg_shm.exists());
}

#[test]
fn torn_copy_under_concurrent_checkpoints_never_reports_tamper() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("live_race.sqlite");
    {
        let j = Journal::open(&db).unwrap();
        j.create_run(&FuzzWf, "r1", BudgetLimit::UNLIMITED, 4, 1000)
            .unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false));
    let stop_w = Arc::clone(&stop);
    let db_w = db.clone();
    let writer = std::thread::spawn(move || {
        let j = Journal::open(&db_w).unwrap();
        let raw = Connection::open(&db_w).unwrap();
        let _ = raw.execute_batch("PRAGMA busy_timeout=5000;");
        let mut seq = 1u64;
        while !stop_w.load(Ordering::Relaxed) && seq < 120 {
            let _ = j.append_step(
                &FuzzWf,
                "r1",
                "main",
                &FEvent::Inc(format!("live-{seq}")),
                BudgetUsage::ZERO,
                1000 + seq,
            );
            if seq.rem_euclid(5) == 0 {
                let _ = raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
            }
            seq += 1;
        }
    });

    for _ in 0..35 {
        match Journal::open_snapshot_copy(&db, DEFAULT_MAX_INSPECT_COPY_BYTES) {
            Ok(snap) => {
                // Any non-torn copy must pass integrity_check & hash-chain audit cleanly.
                snap.verify_integrity().unwrap();
                let hist = snap.resolve_history("r1", "main", None).unwrap();
                assert!(!hist.is_empty());
            }
            Err(KernelError::InvalidInput(msg)) => {
                assert!(
                    msg.contains("changed during copy"),
                    "unexpected InvalidInput during live copy: {msg}"
                );
            }
            Err(other) => {
                panic!("live healthy DB copy must never report tamper/corruption: {other:?}")
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
}

#[test]
fn fuzz_corrupt_wal_header_frames_and_truncation() {
    let dir = TempDir::new().unwrap();
    let (base_db, valid_tips) = make_wal_snapshot(dir.path(), 25);
    let base_wal_bytes = fs::read(wal_path(&base_db)).unwrap();
    let wlen = base_wal_bytes.len();
    assert!(wlen >= 32 + 4096);

    // 48 deterministic mutations covering WAL header, salts, checksums, frames, and truncations.
    let mut mutations: Vec<(String, Vec<u8>)> = Vec::with_capacity(48);
    // 1..=16: truncation cutpoints
    for &cut in &[
        0usize,
        1,
        4,
        16,
        31,
        32,
        33,
        56,
        100,
        512,
        2048,
        32 + 24,
        32 + 4096,
        32 + 4120,
        wlen / 2,
        wlen - 1,
    ] {
        mutations.push((
            format!("trunc-{cut}"),
            base_wal_bytes[..cut.min(wlen)].to_vec(),
        ));
    }
    // 17..=32: targeted header/salt/frame-header byte flips
    for (idx, &pos) in [
        0usize, 1, 3, 4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 48, 52, 56,
    ]
    .iter()
    .enumerate()
    {
        let mut b = base_wal_bytes.clone();
        b[pos % wlen] ^= 0xFF;
        mutations.push((format!("hdr-flip-{idx}-{pos}"), b));
    }
    // 33..=48: seeded deterministic bitflips across WAL frames
    let mut seed: u64 = 0x5EED_CAFE_1234_5678;
    for idx in 0..16 {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let pos = (seed as usize) % wlen;
        let bit = 1u8 << ((seed >> 8) & 7);
        let mut b = base_wal_bytes.clone();
        b[pos] ^= bit;
        mutations.push((format!("bitflip-{idx}-{pos}"), b));
    }
    assert_eq!(mutations.len(), 48);

    for (name, mutated_wal) in mutations {
        let sub = TempDir::new().unwrap();
        let db = sub.path().join("f.sqlite");
        let wal = wal_path(&db);
        let shm = shm_path(&db);
        fs::copy(&base_db, &db).unwrap();
        fs::write(&wal, &mutated_wal).unwrap();

        let db_sha = sha256_file(&db);
        let wal_sha = sha256_file(&wal);

        let _health = Journal::inspect_storage_health(&db);
        match Journal::open_snapshot_copy(&db, DEFAULT_MAX_INSPECT_COPY_BYTES) {
            Ok(snap) => {
                match replay_branch(
                    snap.journal(),
                    &FuzzWf,
                    "r1",
                    "main",
                    None,
                    ReplayMode::FullAudit,
                ) {
                    Ok(rep) => {
                        assert!(
                            valid_tips.contains(&rep.tip_hash),
                            "mutation {name} produced unknown tip_hash {}",
                            rep.tip_hash
                        );
                    }
                    Err(
                        KernelError::TamperDetected(_)
                        | KernelError::Sqlite(_)
                        | KernelError::NotFound(_),
                    ) => {}
                    Err(other) => panic!("mutation {name} unexpected replay error: {other:?}"),
                }
            }
            Err(KernelError::TamperDetected(_) | KernelError::Sqlite(_)) => {}
            Err(other) => panic!("mutation {name} unexpected open error: {other:?}"),
        }
        assert_eq!(sha256_file(&db), db_sha, "{name} mutated db");
        assert_eq!(sha256_file(&wal), wal_sha, "{name} mutated wal");
        assert!(!shm.exists(), "{name} created -shm");
    }
}

#[test]
fn fuzz_truncated_and_bitflipped_sqlite_db_files() {
    let dir = TempDir::new().unwrap();
    let src = dir.path().join("clean.sqlite");
    let mut valid_tips = HashSet::new();
    {
        let j = Journal::open(&src).unwrap();
        let g = j
            .create_run(&FuzzWf, "r1", BudgetLimit::UNLIMITED, 4, 1000)
            .unwrap();
        valid_tips.insert(g.entry_hash);
        for i in 1..=12u64 {
            let o = j
                .append_step(
                    &FuzzWf,
                    "r1",
                    "main",
                    &FEvent::Inc(format!("s-{i}")),
                    BudgetUsage::ZERO,
                    1000 + i,
                )
                .unwrap();
            valid_tips.insert(o.entry.entry_hash);
        }
        let raw = Connection::open(&src).unwrap();
        raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }
    let clean_bytes = fs::read(&src).unwrap();
    let len = clean_bytes.len();
    assert!(len >= 4096);

    // 32 deterministic truncation cutpoints.
    for i in 0..32usize {
        let cut = if i < 12 {
            [0, 1, 8, 15, 16, 32, 64, 99, 100, 101, 512, 4095][i]
        } else {
            ((i - 11) * len / 21).min(len - 1)
        };
        let sub = TempDir::new().unwrap();
        let p = sub.path().join("t.sqlite");
        fs::write(&p, &clean_bytes[..cut]).unwrap();
        let sha = sha256_file(&p);
        let h = Journal::inspect_storage_health(&p);
        if cut < 100 {
            assert!(!h.sqlite_header_valid);
        }
        if let Ok(snap) = Journal::open_snapshot_copy(&p, DEFAULT_MAX_INSPECT_COPY_BYTES)
            && let Ok(rep) = replay_branch(
                snap.journal(),
                &FuzzWf,
                "r1",
                "main",
                None,
                ReplayMode::FullAudit,
            )
        {
            assert!(valid_tips.contains(&rep.tip_hash));
        }
        assert_eq!(sha256_file(&p), sha);
    }

    // 64 seeded byte flips across header and pages.
    let mut seed: u64 = 0xDEAD_BEEF_9988_7766;
    for _ in 0..64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let pos = (seed as usize) % len;
        let mut mutated = clean_bytes.clone();
        mutated[pos] ^= (1u8 << ((seed >> 16) & 7)).max(1);
        let sub = TempDir::new().unwrap();
        let p = sub.path().join("f.sqlite");
        fs::write(&p, &mutated).unwrap();
        let sha = sha256_file(&p);
        let _h = Journal::inspect_storage_health(&p);
        if let Ok(snap) = Journal::open_snapshot_copy(&p, DEFAULT_MAX_INSPECT_COPY_BYTES)
            && let Ok(rep) = replay_branch(
                snap.journal(),
                &FuzzWf,
                "r1",
                "main",
                None,
                ReplayMode::FullAudit,
            )
        {
            assert!(valid_tips.contains(&rep.tip_hash));
        }
        assert_eq!(sha256_file(&p), sha);
    }
}

#[test]
fn fuzz_corrupt_snapshots_deltas_orphans_and_type_confusion() {
    let setup = |dir: &Path| {
        let p = dir.join("c.sqlite");
        let j = Journal::open(&p).unwrap();
        j.create_run(&FuzzWf, "r1", BudgetLimit::UNLIMITED, 4, 1000)
            .unwrap();
        for i in 1..=6u64 {
            j.append_step_with_delta(
                &FuzzWf,
                "r1",
                "main",
                &FEvent::Inc(format!("v-{i}")),
                BudgetUsage::ZERO,
                1000 + i,
                2,
            )
            .unwrap();
        }
        p
    };

    // 1) Corrupt snapshot JSON payloads (truncated, float, >MAX_SAFE_INT, depth-100).
    let deep100 = format!("{}{}{}", "[".repeat(100), "0", "]".repeat(100));
    for bad in [
        "{truncated",
        "{\"n\":1.5}",
        "{\"n\":9007199254740992}",
        deep100.as_str(),
    ] {
        let d = TempDir::new().unwrap();
        let p = setup(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute(
            "UPDATE snapshots SET state_json=?1 WHERE run_id='r1' AND branch_id='main' AND seq=4",
            [bad],
        )
        .unwrap();
        let j = Journal::open(&p).unwrap();
        assert!(matches!(
            replay_branch(&j, &FuzzWf, "r1", "main", None, ReplayMode::FullAudit),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(matches!(
            replay_branch(
                &j,
                &FuzzWf,
                "r1",
                "main",
                None,
                ReplayMode::FromLatestSnapshot
            ),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(!Journal::inspect_storage_health(&p).is_healthy());
    }

    // 2) SQLite BLOB and INTEGER type confusion on NOT NULL snapshot & delta columns:
    //    BOTH FullAudit AND FromLatestSnapshot MUST fail closed with TamperDetected (no silent .ok() skip!).
    for sql in [
        "UPDATE snapshots SET state_json=X'DEADBEEF' WHERE run_id='r1' AND branch_id='main' AND seq=4",
        "UPDATE snapshots SET state_json=42 WHERE run_id='r1' AND branch_id='main' AND seq=4",
        "UPDATE snapshot_deltas SET delta_json=X'CAFEBABE' WHERE run_id='r1' AND branch_id='main' AND seq=6",
        "UPDATE snapshot_deltas SET delta_json=12345 WHERE run_id='r1' AND branch_id='main' AND seq=6",
    ] {
        let d = TempDir::new().unwrap();
        let p = setup(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute(sql, []).unwrap();
        let j = Journal::open(&p).unwrap();
        assert!(
            matches!(
                replay_branch(&j, &FuzzWf, "r1", "main", None, ReplayMode::FullAudit),
                Err(KernelError::TamperDetected(_))
            ),
            "FullAudit failed to detect type confusion: {sql}"
        );
        assert!(
            matches!(
                replay_branch(
                    &j,
                    &FuzzWf,
                    "r1",
                    "main",
                    None,
                    ReplayMode::FromLatestSnapshot
                ),
                Err(KernelError::TamperDetected(_))
            ),
            "FromLatestSnapshot silently skipped type confusion: {sql}"
        );
        assert!(!Journal::inspect_storage_health(&p).is_healthy());
    }

    // 3) Oversized cell (> 16 MiB MAX_PAYLOAD_BYTES) rejected in SQL before Rust allocates it!
    {
        let d = TempDir::new().unwrap();
        let p = setup(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute(
            "UPDATE snapshots SET state_json=CAST(zeroblob(16777217) AS TEXT) WHERE run_id='r1' AND branch_id='main' AND seq=4",
            [],
        )
        .unwrap();
        let j = Journal::open(&p).unwrap();
        assert!(matches!(
            replay_branch(
                &j,
                &FuzzWf,
                "r1",
                "main",
                None,
                ReplayMode::FromLatestSnapshot
            ),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(!Journal::inspect_storage_health(&p).is_healthy());
    }

    // 4) NULL injection on nullable effect_ledger.outcome_event_json when status='completed'.
    {
        let d = TempDir::new().unwrap();
        let p = setup(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute(
            "UPDATE effect_ledger SET status='completed', outcome_event_json=NULL WHERE run_id='r1' AND seq=1",
            [],
        )
        .unwrap();
        let j = Journal::open(&p).unwrap();
        assert!(matches!(
            j.list_effects("r1", "main"),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(!Journal::inspect_storage_health(&p).is_healthy());
    }

    // 5) Orphaned snapshot_deltas row created with PRAGMA foreign_keys = OFF:
    //    caught by FullAudit, FromLatestSnapshot, AND inspect_storage_health PRAGMA foreign_key_check!
    {
        let d = TempDir::new().unwrap();
        let p = setup(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute_batch(
            "PRAGMA foreign_keys=OFF; DELETE FROM snapshots WHERE run_id='r1' AND branch_id='main' AND seq=4;",
        )
        .unwrap();
        let j = Journal::open(&p).unwrap();
        assert!(matches!(
            replay_branch(&j, &FuzzWf, "r1", "main", None, ReplayMode::FullAudit),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(matches!(
            replay_branch(
                &j,
                &FuzzWf,
                "r1",
                "main",
                None,
                ReplayMode::FromLatestSnapshot
            ),
            Err(KernelError::TamperDetected(_))
        ));
        let h = Journal::inspect_storage_health(&p);
        assert!(!h.is_healthy());
        assert!(
            !h.foreign_keys_ok,
            "PRAGMA foreign_key_check must catch orphaned snapshot_deltas: {h:?}"
        );
    }
}

#[test]
fn fuzz_corrupt_branch_ancestry_cycles_and_negative_ints() {
    let base_db = |dir: &Path| {
        let p = dir.join("anc.sqlite");
        let j = Journal::open(&p).unwrap();
        j.create_run(&FuzzWf, "r1", BudgetLimit::UNLIMITED, 4, 1000)
            .unwrap();
        j.append_step(
            &FuzzWf,
            "r1",
            "main",
            &FEvent::Inc("a".into()),
            BudgetUsage::ZERO,
            1001,
        )
        .unwrap();
        j.fork_branch("r1", "main", 1, "b1", ForkMode::CleanEventFork, 1002)
            .unwrap();
        j.fork_branch("r1", "b1", 1, "b2", ForkMode::CleanEventFork, 1003)
            .unwrap();
        j.fork_branch("r1", "b2", 1, "b3", ForkMode::CleanEventFork, 1004)
            .unwrap();
        p
    };

    // Self-loop, 2-node cycle, 3-node cycle.
    for sql in [
        "UPDATE branches SET parent_branch_id='b1' WHERE branch_id='b1'",
        "UPDATE branches SET parent_branch_id='b2' WHERE branch_id='b1'",
        "UPDATE branches SET parent_branch_id='b3' WHERE branch_id='b1'",
    ] {
        let d = TempDir::new().unwrap();
        let p = base_db(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute(sql, []).unwrap();
        let j = Journal::open(&p).unwrap();
        assert!(matches!(
            j.resolve_history("r1", "b1", None),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(!Journal::inspect_storage_health(&p).is_healthy());
    }

    // Over-deep ancestry chain (depth 260 > MAX_ANCESTRY_DEPTH = 256).
    {
        let d = TempDir::new().unwrap();
        let p = base_db(d.path());
        let raw = Connection::open(&p).unwrap();
        let fh: String = raw
            .query_row(
                "SELECT entry_hash FROM journal_entries WHERE run_id='r1' AND branch_id='main' AND seq=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut parent = "main".to_string();
        for i in 0..=(MAX_ANCESTRY_DEPTH + 4) {
            let name = format!("deep-{i}");
            raw.execute(
                "INSERT INTO branches VALUES('r1',?1,?2,1,?3,'active',NULL,2000)",
                rusqlite::params![&name, &parent, &fh],
            )
            .unwrap();
            parent = name;
        }
        let j = Journal::open(&p).unwrap();
        assert!(matches!(
            j.resolve_history("r1", &parent, None),
            Err(KernelError::TamperDetected(_))
        ));
        assert!(!Journal::inspect_storage_health(&p).is_healthy());
    }

    // Negative ints and corrupt schema_migrations / runs.state_schema_version / compensation_claims.
    for sql in [
        "UPDATE runs SET checkpoint_interval=0 WHERE run_id='r1'",
        "UPDATE runs SET state_schema_version=0 WHERE run_id='r1'",
        "UPDATE runs SET state_schema_version=-1 WHERE run_id='r1'",
        "UPDATE branches SET fork_seq=-5 WHERE branch_id='b1'",
        "INSERT INTO schema_migrations(from_version,to_version,pre_digest,post_digest,branches_verified,migrated_at_ms) VALUES('1','2','a','b',-3,100)",
        "INSERT INTO compensation_claims VALUES('ck1','ok1','r1','main',1,'bogus_status',100)",
        "INSERT INTO compensation_claims VALUES('ck2','ok2','r1','main',-1,'claimed',100)",
    ] {
        let d = TempDir::new().unwrap();
        let p = base_db(d.path());
        let raw = Connection::open(&p).unwrap();
        raw.execute(sql, []).unwrap();
        let h = Journal::inspect_storage_health(&p);
        assert!(!h.is_healthy(), "expected unhealthy report for: {sql}");
    }
}

fn bounded_json(depth: u32) -> BoxedStrategy<Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        (-100_000i64..=100_000i64).prop_map(Value::from),
        "[a-zA-Z0-9 _:-]{0,12}".prop_map(Value::String),
    ];
    if depth == 0 {
        leaf.boxed()
    } else {
        let child = bounded_json(depth - 1);
        prop_oneof![
            leaf,
            prop::collection::vec(child.clone(), 0..4).prop_map(Value::Array),
            prop::collection::btree_map("[a-z]{1,4}", child, 0..4).prop_map(|m| {
                let mut obj = Map::new();
                for (k, v) in m {
                    obj.insert(k, v);
                }
                Value::Object(obj)
            }),
        ]
        .boxed()
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_adversarial_canonical_and_delta_bounded_depth(
        a in bounded_json(4),
        b in bounded_json(4),
    ) {
        let ca = canonicalize_raw_json(&a.to_string()).unwrap();
        let cb = canonicalize_raw_json(&b.to_string()).unwrap();
        let va: Value = serde_json::from_str(&ca).unwrap();
        let vb: Value = serde_json::from_str(&cb).unwrap();
        let ops = compute_state_delta(&va, &vb).unwrap();
        let applied = apply_state_delta(&va, &ops).unwrap();
        prop_assert_eq!(applied, vb);
    }
}

#[test]
fn explicit_depth_65_stack_safe_rejection() {
    let mut deep = json!(0);
    for _ in 0..=(MAX_JSON_DEPTH + 1) {
        deep = json!({"a": deep});
    }
    let raw = format!(
        "{}{}{}",
        "{\"a\":".repeat(MAX_JSON_DEPTH + 2),
        "0",
        "}".repeat(MAX_JSON_DEPTH + 2)
    );
    assert!(canonicalize_raw_json(&raw).is_err());
    assert!(compute_state_delta(&json!({}), &deep).is_err());
    assert!(compute_state_delta(&deep, &json!({})).is_err());
    assert!(apply_state_delta(&deep, &[]).is_err());
    let deep_op = DeltaOp::Set {
        path: (0..=(MAX_JSON_DEPTH + 1))
            .map(|i| DeltaSegment::Key(format!("k{i}")))
            .collect(),
        value: json!(1),
    };
    assert!(apply_state_delta(&json!({}), &[deep_op]).is_err());
}

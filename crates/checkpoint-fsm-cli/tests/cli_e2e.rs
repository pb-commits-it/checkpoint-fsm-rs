use serde_json::Value;
use std::process::Command;
use tempfile::TempDir;

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_checkpoint-fsm")
}

#[test]
fn cli_kill9_drill_proves_all_seven_real_sigkill_scenarios() {
    let dir = TempDir::new().unwrap();
    let out = Command::new(cli_bin())
        .args([
            "kill9-drill",
            "--dir",
            dir.path().to_str().unwrap(),
            "--format",
            "json",
        ])
        .output()
        .expect("spawn checkpoint-fsm kill9-drill");
    assert!(
        out.status.success(),
        "kill9-drill failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).expect("valid json report");
    let scenarios = report["scenarios"].as_array().expect("scenarios array");
    assert_eq!(
        scenarios.len(),
        7,
        "expected all 7 SIGKILL cutpoint scenarios"
    );
    for sc in scenarios {
        assert_eq!(sc["passed"], Value::Bool(true), "scenario failed: {sc}");
        assert_eq!(
            sc["killed_with_signal"],
            Value::from(9),
            "must assert real SIGKILL (9): {sc}"
        );
        assert_eq!(
            sc["duplicate_side_effects"],
            Value::from(0),
            "zero duplicate side effects: {sc}"
        );
        assert_eq!(
            sc["journal_verified"],
            Value::Bool(true),
            "hash chain must verify: {sc}"
        );
    }
}

#[test]
fn cli_demo_inspect_replay_branch_diff_and_verify_journal_e2e() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("demo.sqlite");
    let db_s = db.to_str().unwrap();

    let run = |args: &[&str]| {
        let o = Command::new(cli_bin()).args(args).output().unwrap();
        assert!(
            o.status.success(),
            "cmd {:?} failed: stdout={} stderr={}",
            args,
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8(o.stdout).unwrap()
    };

    let demo_out = run(&[
        "demo",
        "--db",
        db_s,
        "--workflow",
        "agent-fix",
        "--format",
        "json",
    ]);
    let demo_json: Value = serde_json::from_str(&demo_out).unwrap();
    let run_id = demo_json["run_id"].as_str().unwrap();

    let verify_out = run(&[
        "verify-journal",
        "--db",
        db_s,
        "--run",
        run_id,
        "--format",
        "json",
    ]);
    let verify_json: Value = serde_json::from_str(&verify_out).unwrap();
    assert_eq!(verify_json["integrity"], Value::String("ok".into()));
    assert_eq!(verify_json["all_branches_verified"], Value::Bool(true));

    let diff_out = run(&[
        "diff", "--db", db_s, "--run", run_id, "main", "alt-plan", "--format", "json",
    ]);
    let diff_json: Value = serde_json::from_str(&diff_out).unwrap();
    assert!(diff_json["lca_seq"].as_u64().unwrap() >= 1);
    assert!(diff_json["first_divergence_seq"].as_u64().is_some());

    // CLI trace-diff across text, json, dot, mermaid + viz workflow-graph & run DAG.
    let td_json_s = run(&[
        "trace-diff",
        "--db",
        db_s,
        "--run",
        run_id,
        "main",
        "alt-plan",
        "--format",
        "json",
    ]);
    let td_json: Value = serde_json::from_str(&td_json_s).unwrap();
    assert_eq!(td_json["lca_seq"], diff_json["lca_seq"]);
    assert!(!td_json["rows"].as_array().unwrap().is_empty());
    let td_dot = run(&[
        "trace-diff",
        "--db",
        db_s,
        "--run",
        run_id,
        "main",
        "alt-plan",
        "--format",
        "dot",
    ]);
    assert!(td_dot.starts_with("digraph G {"));
    let td_mmd = run(&[
        "trace-diff",
        "--db",
        db_s,
        "--run",
        run_id,
        "main",
        "alt-plan",
        "--format",
        "mermaid",
    ]);
    assert!(td_mmd.starts_with("flowchart LR"));

    let viz_wf = run(&[
        "viz",
        "--workflow-graph",
        "agent-fix",
        "--format",
        "mermaid",
    ]);
    assert!(viz_wf.starts_with("flowchart LR"));
    assert!(viz_wf.contains("n0[\""));
    let viz_dag_dot = run(&["viz", "--db", db_s, "--run", run_id, "--format", "dot"]);
    assert!(viz_dag_dot.starts_with("digraph G {"));
    let viz_dag_json_s = run(&["viz", "--db", db_s, "--run", run_id, "--format", "json"]);
    let viz_dag_json: Value = serde_json::from_str(&viz_dag_json_s).unwrap();
    assert!(viz_dag_json["nodes"].as_array().unwrap().len() >= 2);

    let insp = run(&[
        "inspect", "--db", db_s, "--run", run_id, "--branch", "main", "--format", "json",
    ]);
    let insp_json: Value = serde_json::from_str(&insp).unwrap();
    assert_eq!(
        insp_json["branch"]["status"],
        Value::String("completed".into())
    );

    let rep = run(&[
        "replay", "--db", db_s, "--run", run_id, "--branch", "alt-plan", "--mode", "full",
        "--format", "json",
    ]);
    let rep_json: Value = serde_json::from_str(&rep).unwrap();
    assert_eq!(rep_json["final_phase"], Value::String("Completed".into()));

    // CLI migrate on already-v2 DB is idempotent and exits 0.
    let mig_out = run(&["migrate", "--db", db_s, "--format", "json"]);
    let mig_json: Value = serde_json::from_str(&mig_out).unwrap();
    assert_eq!(mig_json["from_version"], Value::String("2".into()));
    assert_eq!(mig_json["to_version"], Value::String("2".into()));
    assert_eq!(mig_json["migrated"], Value::Bool(false));
    assert_eq!(mig_json["branches_verified"], Value::from(2));

    // CLI compact with --as-deltas preserves full journal verification and replay parity.
    let cmp_out = run(&[
        "compact",
        "--db",
        db_s,
        "--run",
        run_id,
        "--branch",
        "main",
        "--keep-full",
        "2",
        "--as-deltas",
        "--format",
        "json",
    ]);
    let cmp_json: Value = serde_json::from_str(&cmp_out).unwrap();
    assert!(cmp_json["retained_full_snapshots"].as_u64().unwrap() >= 2);
    let verify_after = run(&[
        "verify-journal",
        "--db",
        db_s,
        "--run",
        run_id,
        "--format",
        "json",
    ]);
    let verify_after_json: Value = serde_json::from_str(&verify_after).unwrap();
    assert_eq!(verify_after_json["integrity"], Value::String("ok".into()));

    // CLI travel-saga demo + dry-run + compensate + payment-saga/completed refusals.
    let travel_db = dir.path().join("travel.sqlite");
    let travel_s = travel_db.to_str().unwrap();
    let t_demo = run(&[
        "demo",
        "--db",
        travel_s,
        "--workflow",
        "travel-saga",
        "--format",
        "json",
    ]);
    let t_json: Value = serde_json::from_str(&t_demo).unwrap();
    let t_run = t_json["run_id"].as_str().unwrap();
    let dry = run(&[
        "compensate",
        "--db",
        travel_s,
        "--run",
        t_run,
        "--dry-run",
        "--format",
        "json",
    ]);
    let dry_json: Value = serde_json::from_str(&dry).unwrap();
    assert_eq!(dry_json["dry_run"], Value::Bool(true));
    assert_eq!(
        dry_json["plan"]["pending_lifo"].as_array().unwrap().len(),
        2
    );

    let comp = run(&[
        "compensate",
        "--db",
        travel_s,
        "--run",
        t_run,
        "--format",
        "json",
    ]);
    let comp_json: Value = serde_json::from_str(&comp).unwrap();
    assert_eq!(
        comp_json["final_phase"],
        Value::String("Compensated".into())
    );
    let v_travel = run(&[
        "verify-journal",
        "--db",
        travel_s,
        "--run",
        t_run,
        "--format",
        "json",
    ]);
    let vt_json: Value = serde_json::from_str(&v_travel).unwrap();
    assert_eq!(vt_json["integrity"], Value::String("ok".into()));
    assert_eq!(vt_json["all_branches_verified"], Value::Bool(true));

    // Compensating an already-completed rollback branch MUST fail closed!
    let bad_comp = Command::new(cli_bin())
        .args([
            "compensate",
            "--db",
            travel_s,
            "--run",
            t_run,
            "--branch",
            "main-rollback",
        ])
        .output()
        .unwrap();
    assert!(!bad_comp.status.success());

    // Compensating payment-saga MUST fail closed to prevent double refunds!
    let pay_db = dir.path().join("pay.sqlite");
    let pay_s = pay_db.to_str().unwrap();
    let p_demo = run(&[
        "demo",
        "--db",
        pay_s,
        "--workflow",
        "payment-saga",
        "--format",
        "json",
    ]);
    let p_json: Value = serde_json::from_str(&p_demo).unwrap();
    let bad_pay = Command::new(cli_bin())
        .args([
            "compensate",
            "--db",
            pay_s,
            "--run",
            p_json["run_id"].as_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!bad_pay.status.success());

    // CLI verify-journal --deep & --max-copy-bytes + 0-byte-main/non-empty-WAL preservation!
    let deep_out = run(&[
        "verify-journal",
        "--db",
        db_s,
        "--run",
        run_id,
        "--deep",
        "--format",
        "json",
    ]);
    let deep_json: Value = serde_json::from_str(&deep_out).unwrap();
    assert_eq!(deep_json["integrity"], Value::String("ok".into()));
    assert_eq!(deep_json["deep"], Value::Bool(true));
    assert_eq!(deep_json["health"]["integrity_ok"], Value::Bool(true));
    assert_eq!(deep_json["health"]["foreign_keys_ok"], Value::Bool(true));

    // --max-copy-bytes cap enforced cleanly on CLI.
    let cap_fail = Command::new(cli_bin())
        .args([
            "verify-journal",
            "--db",
            db_s,
            "--run",
            run_id,
            "--max-copy-bytes",
            "512",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(!cap_fail.status.success());

    // Zero-mutation check on CLI verify-journal [--deep] for 0-byte main + intact non-empty WAL.
    let dmg_db = dir.path().join("cli_damaged.sqlite");
    let dmg_wal = dir.path().join("cli_damaged.sqlite-wal");
    let dmg_shm = dir.path().join("cli_damaged.sqlite-shm");
    std::fs::write(&dmg_db, b"").unwrap();
    let wal_bytes = [0x37u8, 0x7f, 0x06, 0x82, 0, 0, 0, 1].repeat(600);
    std::fs::write(&dmg_wal, &wal_bytes).unwrap();
    let dmg_out = Command::new(cli_bin())
        .args([
            "verify-journal",
            "--db",
            dmg_db.to_str().unwrap(),
            "--deep",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(!dmg_out.status.success());
    assert_eq!(std::fs::read(&dmg_db).unwrap().len(), 0);
    assert_eq!(std::fs::read(&dmg_wal).unwrap(), wal_bytes);
    assert!(!dmg_shm.exists());
}

#[test]
fn cli_bench_produces_structured_measured_cpu_metrics() {
    let out = Command::new(cli_bin())
        .args([
            "bench",
            "--steps",
            "200",
            "--append-iters",
            "40",
            "--format",
            "json",
        ])
        .output()
        .expect("spawn checkpoint-fsm bench");
    assert!(
        out.status.success(),
        "bench failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_slice(&out.stdout).expect("valid bench json");
    assert!(
        doc.get("host_load_1m").is_none(),
        "bench JSON must not emit host_load_1m"
    );
    let platform = doc["platform"]
        .as_str()
        .expect("bench JSON must emit platform string");
    assert!(!platform.is_empty(), "platform string must be non-empty");
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    assert_eq!(platform, "Linux x86_64");
    assert_eq!(doc["gpu_measured"], Value::String("not measured".into()));
    assert!(doc["append_full_commits_per_sec"].as_f64().unwrap() > 0.0);
    assert!(doc["append_normal_commits_per_sec"].as_f64().unwrap() > 0.0);
    assert!(doc["pure_replay_steps_per_sec"].as_f64().unwrap() > 0.0);
    assert!(doc["snapshot_resume_ms"].as_f64().unwrap() >= 0.0);
    assert!(doc["full_replay_ms"].as_f64().unwrap() >= 0.0);
    assert!(doc["branch_fork_ms"].as_f64().unwrap() >= 0.0);
    assert!(doc["branch_diff_ms"].as_f64().unwrap() >= 0.0);
    for key in [
        "delta_snapshot_resume_ms",
        "snapshot_compaction_ms",
        "snapshot_bytes_saved_pct",
        "schema_upcast_ms",
        "saga_rollback_ms",
    ] {
        let v = doc[key]
            .as_f64()
            .unwrap_or_else(|| panic!("missing numeric v0.2 bench metric {key}"));
        assert!(
            v.is_finite() && v >= 0.0,
            "bench metric {key} must be finite and >= 0.0, got {v}"
        );
    }
    assert!(
        doc["snapshot_bytes_saved_pct"].as_f64().unwrap() > 0.0,
        "compaction should achieve positive byte savings"
    );
}

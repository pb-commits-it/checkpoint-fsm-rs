use crate::workflows::{PaymentEffect, PaymentEvent, PaymentSagaWorkflow};
use checkpoint_fsm::{
    BranchStatus, BudgetLimit, BudgetUsage, CrashHook, CrashPoint, EffectExecutor, EffectOutcome,
    EffectRecoveryPolicy, Journal, ReplayMode, Runner, VirtualClock, hash_state, replay_branch,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LedgerEntry {
    invocations: u64,
    side_effects_committed: u64,
    dedupe_hits: u64,
    cached_event: PaymentEvent,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ExternalLedger {
    entries: BTreeMap<String, LedgerEntry>,
}

impl ExternalLedger {
    fn load(path: &Path) -> Result<Self, String> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(path).map_err(|e| e.to_string())?;
        serde_json::from_str(&raw).map_err(|e| e.to_string())
    }

    fn save_atomic(&self, path: &Path) -> Result<(), String> {
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(self).map_err(|e| e.to_string())?;
        {
            let mut f = fs::File::create(&tmp).map_err(|e| e.to_string())?;
            f.write_all(&bytes).map_err(|e| e.to_string())?;
            f.sync_all().map_err(|e| e.to_string())?;
        }
        fs::rename(&tmp, path).map_err(|e| e.to_string())
    }
}

struct PipeKillHook {
    target: Option<CrashPoint>,
    fired: bool,
}

impl CrashHook for PipeKillHook {
    fn on_point(&mut self, point: CrashPoint) -> bool {
        if !self.fired && self.target == Some(point) {
            self.fired = true;
            signal_ready_and_wait_for_sigkill();
        }
        false
    }
}

fn signal_ready_and_wait_for_sigkill() -> ! {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "READY");
    let _ = out.flush();
    loop {
        thread::sleep(Duration::from_secs(60));
    }
}

struct DrillPaymentExecutor {
    ledger_path: std::path::PathBuf,
    kill_after_side_effect: bool,
    killed_once: bool,
}

impl EffectExecutor<PaymentSagaWorkflow> for DrillPaymentExecutor {
    fn execute(
        &mut self,
        effect: &PaymentEffect,
        idempotency_key: &str,
    ) -> Result<EffectOutcome<PaymentEvent>, String> {
        let mut ledger = ExternalLedger::load(&self.ledger_path)?;
        let usage = BudgetUsage {
            cost_micro_usd: 250,
            input_tokens: 40,
            output_tokens: 20,
            wall_clock_ms: 10,
        };
        if let Some(entry) = ledger.entries.get_mut(idempotency_key) {
            entry.invocations += 1;
            entry.dedupe_hits += 1;
            let cached = entry.cached_event.clone();
            ledger.save_atomic(&self.ledger_path)?;
            return Ok(EffectOutcome {
                event: cached,
                usage,
            });
        }
        let ev = match effect {
            PaymentEffect::ChargeCard {
                order_id,
                amount_cents,
            } => PaymentEvent::ChargeResult {
                ok: true,
                receipt: Some(format!("chg-{order_id}-{amount_cents}")),
            },
            PaymentEffect::DispatchShipment { order_id, sku } => PaymentEvent::ShipResult {
                ok: true,
                tracking_id: Some(format!("trk-{order_id}-{sku}")),
            },
            PaymentEffect::RefundCard { .. } => PaymentEvent::RefundCompleted,
            PaymentEffect::ReleaseInventory { .. } => PaymentEvent::InventoryReleased,
        };
        ledger.entries.insert(
            idempotency_key.to_string(),
            LedgerEntry {
                invocations: 1,
                side_effects_committed: 1,
                dedupe_hits: 0,
                cached_event: ev.clone(),
            },
        );
        ledger.save_atomic(&self.ledger_path)?;

        if self.kill_after_side_effect && !self.killed_once {
            self.killed_once = true;
            signal_ready_and_wait_for_sigkill();
        }
        Ok(EffectOutcome { event: ev, usage })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub name: String,
    pub cutpoint: String,
    pub killed_with_signal: Option<i32>,
    pub final_status: String,
    pub final_phase: String,
    pub final_state_hash: String,
    pub matches_reference: bool,
    pub unique_side_effects: usize,
    pub total_invocations: u64,
    pub dedupe_hits: u64,
    pub duplicate_side_effects: u64,
    pub journal_verified: bool,
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrillReport {
    pub reference_state_hash: String,
    pub reference_side_effects: usize,
    pub scenarios: Vec<ScenarioResult>,
    pub all_passed: bool,
}

fn trigger_event() -> PaymentEvent {
    PaymentEvent::PlaceOrder {
        order_id: "ord-2026-001".into(),
        sku: "gpu-rack-kit".into(),
        amount_cents: 129_900,
    }
}

pub fn run_drill_worker(args: &[String]) -> Result<(), String> {
    let (mut db, mut ledger, mut cutpoint, mut policy_s, mut start_flag) = (
        String::new(),
        String::new(),
        String::from("none"),
        String::from("retry"),
        false,
    );
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--db" => {
                i += 1;
                db = args.get(i).cloned().unwrap_or_default();
            }
            "--ledger" => {
                i += 1;
                ledger = args.get(i).cloned().unwrap_or_default();
            }
            "--cutpoint" => {
                i += 1;
                cutpoint = args.get(i).cloned().unwrap_or_default();
            }
            "--policy" => {
                i += 1;
                policy_s = args.get(i).cloned().unwrap_or_default();
            }
            "--start" => start_flag = true,
            other => return Err(format!("unknown worker flag: {other}")),
        }
        i += 1;
    }

    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let wf = PaymentSagaWorkflow;
    let clock = VirtualClock::new(1_700_000_000_000);
    let mut exec = DrillPaymentExecutor {
        ledger_path: Path::new(&ledger).to_path_buf(),
        kill_after_side_effect: cutpoint == "3b",
        killed_once: false,
    };
    let target = match cutpoint.as_str() {
        "1" => Some(CrashPoint::MidUncommittedTx1),
        "2" => Some(CrashPoint::PostTx1PreDispatch),
        "3a" | "3c" => Some(CrashPoint::PostTx2PreEffect),
        "4" => Some(CrashPoint::PostTx3PreFold),
        "5" => Some(CrashPoint::PostTx4),
        _ => None,
    };
    let mut hook = PipeKillHook {
        target,
        fired: false,
    };
    let policy = if policy_s == "fail-closed" {
        EffectRecoveryPolicy::FailOnAmbiguousDispatch
    } else {
        EffectRecoveryPolicy::RetryWithIdempotencyKey
    };

    let mut runner = Runner::new(&j, &wf, &mut exec, &clock)
        .with_recovery_policy(policy)
        .with_hook(&mut hook);

    let history_len = j
        .resolve_history("drill-run", "main", None)
        .map(|h| h.len())
        .unwrap_or(0);
    let summary = if start_flag && history_len <= 1 {
        runner
            .start_with_event("drill-run", "main", &trigger_event(), BudgetUsage::ZERO)
            .map_err(|e| e.to_string())?
    } else {
        runner
            .drive_branch("drill-run", "main")
            .map_err(|e| e.to_string())?
    };
    println!(
        "{}",
        serde_json::to_string(&summary).map_err(|e| e.to_string())?
    );
    Ok(())
}

pub fn run_kill9_drill(work_dir: &Path) -> Result<DrillReport, String> {
    fs::create_dir_all(work_dir).map_err(|e| e.to_string())?;
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;

    let ref_db = work_dir.join("reference.sqlite");
    let ref_ledger = work_dir.join("reference_ledger.json");
    let wf = PaymentSagaWorkflow;
    {
        let j = Journal::open(&ref_db).map_err(|e| e.to_string())?;
        j.create_run(
            &wf,
            "drill-run",
            BudgetLimit::UNLIMITED,
            4,
            1_700_000_000_000,
        )
        .map_err(|e| e.to_string())?;
    }
    spawn_worker_to_exit(&exe, &ref_db, &ref_ledger, "none", "retry", true)?;
    let ref_j = Journal::open(&ref_db).map_err(|e| e.to_string())?;
    let ref_rep = replay_branch(
        &ref_j,
        &wf,
        "drill-run",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .map_err(|e| e.to_string())?;
    let reference_state_hash = hash_state(&ref_rep.final_state).map_err(|e| e.to_string())?;
    let ref_ext = ExternalLedger::load(&ref_ledger)?;
    let ref_side_effects = ref_ext.entries.len();

    let specs: &[(&str, &str, &str, BranchStatus)] = &[
        (
            "cutpoint-1-mid-uncommitted-tx1",
            "1",
            "retry",
            BranchStatus::Completed,
        ),
        (
            "cutpoint-2-post-tx1-pre-dispatch",
            "2",
            "retry",
            BranchStatus::Completed,
        ),
        (
            "cutpoint-3a-post-tx2-before-effect",
            "3a",
            "retry",
            BranchStatus::Completed,
        ),
        (
            "cutpoint-3b-post-side-effect-pre-tx3",
            "3b",
            "retry",
            BranchStatus::Completed,
        ),
        (
            "cutpoint-3c-ambiguous-fail-closed",
            "3c",
            "fail-closed",
            BranchStatus::HaltedAmbiguous,
        ),
        (
            "cutpoint-4-post-tx3-pre-fold",
            "4",
            "retry",
            BranchStatus::Completed,
        ),
        ("cutpoint-5-post-tx4", "5", "retry", BranchStatus::Completed),
    ];

    let mut scenarios = Vec::with_capacity(specs.len());
    for &(name, cut, recover_policy, expected_status) in specs {
        let db = work_dir.join(format!("{name}.sqlite"));
        let ledger_path = work_dir.join(format!("{name}_ledger.json"));
        {
            let j = Journal::open(&db).map_err(|e| e.to_string())?;
            j.create_run(
                &wf,
                "drill-run",
                BudgetLimit::UNLIMITED,
                4,
                1_700_000_000_000,
            )
            .map_err(|e| e.to_string())?;
        }

        let mut child = Command::new(&exe)
            .args([
                "_drill-worker",
                "--db",
                db.to_str().unwrap(),
                "--ledger",
                ledger_path.to_str().unwrap(),
                "--cutpoint",
                cut,
                "--policy",
                "retry",
                "--start",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("spawn armed worker failed: {e}"))?;

        let stdout = child.stdout.take().ok_or("missing child stdout")?;
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .map_err(|e| format!("read READY failed for {name}: {e}"))?;
        if line.trim() != "READY" {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!("expected READY from {name}, got {:?}", line));
        }
        child.kill().map_err(|e| format!("SIGKILL failed: {e}"))?;
        let status = child.wait().map_err(|e| format!("wait failed: {e}"))?;
        #[cfg(unix)]
        let sig = status.signal();
        #[cfg(not(unix))]
        let sig = Some(9);

        spawn_worker_to_exit(&exe, &db, &ledger_path, "none", recover_policy, cut == "1")?;

        let j = Journal::open(&db).map_err(|e| e.to_string())?;
        let journal_verified = j.verify_integrity().is_ok()
            && replay_branch(&j, &wf, "drill-run", "main", None, ReplayMode::FullAudit).is_ok();
        let br = j
            .get_branch("drill-run", "main")
            .map_err(|e| e.to_string())?;
        let rep = replay_branch(&j, &wf, "drill-run", "main", None, ReplayMode::FullAudit)
            .map_err(|e| e.to_string())?;
        let final_state_hash = hash_state(&rep.final_state).map_err(|e| e.to_string())?;
        let ext = ExternalLedger::load(&ledger_path)?;

        let unique_side_effects = ext.entries.len();
        let total_invocations: u64 = ext.entries.values().map(|e| e.invocations).sum();
        let dedupe_hits: u64 = ext.entries.values().map(|e| e.dedupe_hits).sum();
        let duplicate_side_effects: u64 = ext
            .entries
            .values()
            .map(|e| e.side_effects_committed.saturating_sub(1))
            .sum();

        let matches_reference = if expected_status == BranchStatus::Completed {
            final_state_hash == reference_state_hash && unique_side_effects == ref_side_effects
        } else {
            unique_side_effects == 0 && total_invocations == 0
        };

        let effects = j
            .list_effects("drill-run", "main")
            .map_err(|e| e.to_string())?;
        let counts_ok = match cut {
            "3b" => {
                total_invocations == ref_side_effects as u64 + 1
                    && dedupe_hits == 1
                    && effects.len() == ref_side_effects
                    && effects[0].attempts == 2
                    && effects[1..].iter().all(|e| e.attempts == 1)
            }
            "3c" => total_invocations == 0 && dedupe_hits == 0,
            "3a" => {
                total_invocations == ref_side_effects as u64
                    && dedupe_hits == 0
                    && effects.len() == ref_side_effects
                    && effects[0].attempts == 2
                    && effects[1..].iter().all(|e| e.attempts == 1)
            }
            _ => {
                total_invocations == ref_side_effects as u64
                    && dedupe_hits == 0
                    && effects.len() == ref_side_effects
                    && effects.iter().all(|e| e.attempts == 1)
            }
        };

        let passed = sig == Some(9)
            && br.status == expected_status
            && duplicate_side_effects == 0
            && journal_verified
            && matches_reference
            && counts_ok;

        scenarios.push(ScenarioResult {
            name: name.into(),
            cutpoint: cut.into(),
            killed_with_signal: sig,
            final_status: br.status.as_str().into(),
            final_phase: rep.final_phase,
            final_state_hash,
            matches_reference,
            unique_side_effects,
            total_invocations,
            dedupe_hits,
            duplicate_side_effects,
            journal_verified,
            passed,
        });
    }

    let all_passed = scenarios.iter().all(|s| s.passed);
    Ok(DrillReport {
        reference_state_hash,
        reference_side_effects: ref_side_effects,
        scenarios,
        all_passed,
    })
}

fn spawn_worker_to_exit(
    exe: &Path,
    db: &Path,
    ledger: &Path,
    cutpoint: &str,
    policy: &str,
    start: bool,
) -> Result<(), String> {
    let mut cmd = Command::new(exe);
    cmd.args([
        "_drill-worker",
        "--db",
        db.to_str().unwrap(),
        "--ledger",
        ledger.to_str().unwrap(),
        "--cutpoint",
        cutpoint,
        "--policy",
        policy,
    ]);
    if start {
        cmd.arg("--start");
    }
    let out = cmd.output().map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(format!(
            "worker exited {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(())
}

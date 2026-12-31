mod bench;
mod drill;
mod workflows;

use checkpoint_fsm::{
    BranchStatus, BudgetLimit, BudgetUsage, Clock, CompactionPolicy,
    DEFAULT_MAX_INSPECT_COPY_BYTES, ForkMode, Journal, ReplayMode, Runner, SystemClock,
    VirtualClock, VizFormat, diff_branches, diff_transition_traces, export_run_dag,
    export_workflow_graph, render_trace_diff, replay_branch,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::ExitCode;
use workflows::{
    AgentEvent, AgentFixWorkflow, DemoAgentExecutor, DemoTravelExecutor, PaymentEvent,
    PaymentSagaWorkflow, TravelBookingSagaWorkflow, TravelEvent, build_travel_rollback_plan,
};

fn usage() -> &'static str {
    concat!(
        "checkpoint-fsm ",
        env!("CARGO_PKG_VERSION"),
        " — zero-bloat typed event-sourced workflow kernel CLI\n\n\
USAGE:\n  \
  checkpoint-fsm demo --db <path> [--workflow agent-fix|payment-saga|travel-saga] [--format text|json]\n  \
  checkpoint-fsm inspect --db <path> --run <id> [--branch main] [--at <seq>] [--format text|json]\n  \
  checkpoint-fsm replay --db <path> --run <id> [--branch main] [--mode full|snapshot] [--format text|json]\n  \
  checkpoint-fsm branch --db <path> --run <id> --from <br> --at <seq> --name <new> [--mode requeue|clean] [--inject <json>]\n  \
  checkpoint-fsm diff --db <path> --run <id> <branch_a> <branch_b> [--format text|json]\n  \
  checkpoint-fsm trace-diff --db <path> --run <id> <branch_a> <branch_b> [--format text|json|dot|mermaid]\n  \
  checkpoint-fsm viz --db <path> --run <id> [--format dot|mermaid|json]\n  \
  checkpoint-fsm viz --workflow-graph agent-fix|payment-saga|travel-saga [--format dot|mermaid|json]\n  \
  checkpoint-fsm verify-journal --db <path> [--run <id>] [--deep] [--max-copy-bytes <N>] [--format text|json]\n  \
  checkpoint-fsm migrate --db <path> [--format text|json]\n  \
  checkpoint-fsm compact --db <path> --run <id> [--branch main] [--keep-full <N>] [--as-deltas] [--format text|json]\n  \
  checkpoint-fsm compensate --db <path> --run <id> [--branch main] [--rollback-branch <name>] [--max-attempts 3] [--include-ancestry] [--dry-run] [--format text|json]\n  \
  checkpoint-fsm kill9-drill [--dir <path>] [--format text|json]\n  \
  checkpoint-fsm bench [--steps 10000] [--append-iters 300] [--checkpoint-interval 16] [--dir <path>] [--format text|json]\n"
    )
}

fn flag_val(args: &[String], name: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help" | "help") {
        print!("{}", usage());
        return ExitCode::SUCCESS;
    }
    if matches!(args[0].as_str(), "-V" | "--version") {
        println!("checkpoint-fsm {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let sub = args[0].as_str();
    let rest = &args[1..];
    let res = match sub {
        "demo" => cmd_demo(rest),
        "inspect" => cmd_inspect(rest),
        "replay" => cmd_replay(rest),
        "branch" => cmd_branch(rest),
        "diff" => cmd_diff(rest),
        "trace-diff" => cmd_trace_diff(rest),
        "viz" => cmd_viz(rest),
        "verify-journal" => cmd_verify(rest),
        "migrate" => cmd_migrate(rest),
        "compact" => cmd_compact(rest),
        "compensate" => cmd_compensate(rest),
        "kill9-drill" => cmd_kill9_drill(rest),
        "bench" => cmd_bench(rest),
        "_drill-worker" => drill::run_drill_worker(rest),
        other => Err(format!("unknown subcommand '{other}'\n\n{}", usage())),
    };
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn cmd_demo(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db <path>")?;
    let wf_name = flag_val(args, "--workflow").unwrap_or_else(|| "agent-fix".into());
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let run_id = format!("demo-{wf_name}-1");

    if wf_name == "travel-saga" {
        let wf = TravelBookingSagaWorkflow;
        j.create_run(&wf, &run_id, BudgetLimit::UNLIMITED, 4, 1_700_000_000_000)
            .map_err(|e| e.to_string())?;
        let clock = VirtualClock::new(1_700_000_000_100);
        let mut exec = DemoTravelExecutor {
            journal: &j,
            run_id: run_id.clone(),
            branch_id: "main".into(),
            fail_car: true,
            now_ms: 1_700_000_000_200,
        };
        let mut runner = Runner::new(&j, &wf, &mut exec, &clock);
        let summary = runner
            .start_with_event(
                &run_id,
                "main",
                &TravelEvent::StartBooking {
                    trip_id: "trip-42".into(),
                    flight_ref: "UA-890".into(),
                    hotel_ref: "HTL-301".into(),
                    car_ref: "CAR-77".into(),
                },
                BudgetUsage::ZERO,
            )
            .map_err(|e| e.to_string())?;
        if fmt == "json" {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "run_id": run_id,
                    "workflow": wf_name,
                    "branch": "main",
                    "status": summary.status,
                    "tip_seq": summary.tip_seq,
                    "phase": summary.final_state.phase,
                }))
                .map_err(|e| e.to_string())?
            );
        } else {
            println!(
                "Demo run '{run_id}' ({wf_name}) written to {db}: main halted at seq {} ({:?}); run 'checkpoint-fsm compensate --db {db} --run {run_id}'",
                summary.tip_seq, summary.final_state.phase
            );
        }
        return Ok(());
    }

    if wf_name == "payment-saga" {
        let wf = PaymentSagaWorkflow;
        j.create_run(&wf, &run_id, BudgetLimit::UNLIMITED, 4, 1_700_000_000_000)
            .map_err(|e| e.to_string())?;
        j.append_step(
            &wf,
            &run_id,
            "main",
            &PaymentEvent::PlaceOrder {
                order_id: "ord-100".into(),
                sku: "nvme-kit".into(),
                amount_cents: 89_900,
            },
            BudgetUsage::ZERO,
            1_700_000_000_010,
        )
        .map_err(|e| e.to_string())?;
        j.append_step(
            &wf,
            &run_id,
            "main",
            &PaymentEvent::ChargeResult {
                ok: true,
                receipt: Some("chg-100".into()),
            },
            BudgetUsage {
                cost_micro_usd: 200,
                input_tokens: 0,
                output_tokens: 0,
                wall_clock_ms: 8,
            },
            1_700_000_000_020,
        )
        .map_err(|e| e.to_string())?;
        j.append_step(
            &wf,
            &run_id,
            "main",
            &PaymentEvent::ShipResult {
                ok: true,
                tracking_id: Some("trk-100".into()),
            },
            BudgetUsage {
                cost_micro_usd: 150,
                input_tokens: 0,
                output_tokens: 0,
                wall_clock_ms: 6,
            },
            1_700_000_000_030,
        )
        .map_err(|e| e.to_string())?;
        j.fork_branch(
            &run_id,
            "main",
            2,
            "alt-compensate",
            ForkMode::CleanEventFork,
            1_700_000_000_040,
        )
        .map_err(|e| e.to_string())?;
        j.append_step(
            &wf,
            &run_id,
            "alt-compensate",
            &PaymentEvent::ShipResult {
                ok: false,
                tracking_id: None,
            },
            BudgetUsage {
                cost_micro_usd: 150,
                input_tokens: 0,
                output_tokens: 0,
                wall_clock_ms: 6,
            },
            1_700_000_000_050,
        )
        .map_err(|e| e.to_string())?;
        j.append_step(
            &wf,
            &run_id,
            "alt-compensate",
            &PaymentEvent::RefundCompleted,
            BudgetUsage {
                cost_micro_usd: 100,
                input_tokens: 0,
                output_tokens: 0,
                wall_clock_ms: 5,
            },
            1_700_000_000_060,
        )
        .map_err(|e| e.to_string())?;
        j.append_step(
            &wf,
            &run_id,
            "alt-compensate",
            &PaymentEvent::InventoryReleased,
            BudgetUsage {
                cost_micro_usd: 50,
                input_tokens: 0,
                output_tokens: 0,
                wall_clock_ms: 3,
            },
            1_700_000_000_070,
        )
        .map_err(|e| e.to_string())?;
        let diff =
            diff_branches(&j, &wf, &run_id, "main", "alt-compensate").map_err(|e| e.to_string())?;
        if fmt == "json" {
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"run_id": run_id, "workflow": wf_name, "diff": diff})
                )
                .map_err(|e| e.to_string())?
            );
        } else {
            println!(
                "Demo run '{run_id}' ({wf_name}) written to {db}: main={} vs alt-compensate={} (LCA seq {})",
                diff.phase_a, diff.phase_b, diff.lca_seq
            );
        }
        return Ok(());
    }

    // Default: AgentFixWorkflow with retry on main vs clean alternate plan branched at seq 1!
    let wf = AgentFixWorkflow;
    let limit = BudgetLimit {
        max_cost_micro_usd: Some(500_000),
        max_tokens: Some(50_000),
        max_wall_clock_ms: Some(60_000),
        max_steps: Some(32),
    };
    j.create_run(&wf, &run_id, limit, 4, 1_700_000_000_000)
        .map_err(|e| e.to_string())?;
    let clock = VirtualClock::new(1_700_000_000_100);
    let mut exec_main = DemoAgentExecutor {
        fail_first_verify: true,
        strategy_tag: "retry-main".into(),
    };
    let mut runner = Runner::new(&j, &wf, &mut exec_main, &clock);
    runner
        .start_with_event(
            &run_id,
            "main",
            &AgentEvent::SubmitTask {
                task: "fix retry backoff bug".into(),
            },
            BudgetUsage::ZERO,
        )
        .map_err(|e| e.to_string())?;

    // Time-travel fork at seq 1 (right after Intake -> Planning) with a sharper plan that passes first try!
    j.fork_branch(
        &run_id,
        "main",
        1,
        "alt-plan",
        ForkMode::RequeueUnapplied,
        1_700_000_001_000,
    )
    .map_err(|e| e.to_string())?;
    let mut exec_alt = DemoAgentExecutor {
        fail_first_verify: false,
        strategy_tag: "direct-alt".into(),
    };
    let mut runner_alt = Runner::new(&j, &wf, &mut exec_alt, &clock);
    runner_alt
        .drive_branch(&run_id, "alt-plan")
        .map_err(|e| e.to_string())?;

    let diff = diff_branches(&j, &wf, &run_id, "main", "alt-plan").map_err(|e| e.to_string())?;
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(
                &json!({"run_id": run_id, "workflow": wf_name, "diff": diff})
            )
            .map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Demo run '{run_id}' ({wf_name}) written to {db}\n  main: seq {} ({}) | alt-plan: seq {} ({}) | LCA seq {} | cost delta {} micro-USD",
            diff.tip_seq_a,
            diff.phase_a,
            diff.tip_seq_b,
            diff.phase_b,
            diff.lca_seq,
            diff.budget_delta_b_minus_a.cost_micro_usd
        );
    }
    Ok(())
}

fn cmd_inspect(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run")?;
    let br_id = flag_val(args, "--branch").unwrap_or_else(|| "main".into());
    let at_seq = flag_val(args, "--at")
        .map(|s| s.parse::<u64>())
        .transpose()
        .map_err(|e| format!("bad --at: {e}"))?;
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());

    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let run = j.get_run(&run_id).map_err(|e| e.to_string())?;
    let branch = j.get_branch(&run_id, &br_id).map_err(|e| e.to_string())?;
    let history = j
        .resolve_history(&run_id, &br_id, at_seq)
        .map_err(|e| e.to_string())?;
    let effects = j.list_effects(&run_id, &br_id).map_err(|e| e.to_string())?;

    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "run": run, "branch": branch, "entries": history, "effects": effects
            }))
            .map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Run: {} ({}) | Branch: {} [{}]",
            run.run_id,
            run.workflow_name,
            branch.branch_id,
            branch.status.as_str()
        );
        for e in &history {
            let short = e.entry_hash.get(..12).unwrap_or(&e.entry_hash);
            println!(
                "  seq {:>3} | {:<18} | cost {:>7} uUSD | hash {short}..",
                e.seq, e.phase, e.budget_spent.cost_micro_usd
            );
        }
    }
    Ok(())
}

fn cmd_replay(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run")?;
    let br_id = flag_val(args, "--branch").unwrap_or_else(|| "main".into());
    let mode = match flag_val(args, "--mode").as_deref() {
        Some("snapshot") => ReplayMode::FromLatestSnapshot,
        _ => ReplayMode::FullAudit,
    };
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());

    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let run = j.get_run(&run_id).map_err(|e| e.to_string())?;
    let val: Value = match run.workflow_name.as_str() {
        "agent-fix" => serde_json::to_value(
            replay_branch(&j, &AgentFixWorkflow, &run_id, &br_id, None, mode)
                .map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?,
        "payment-saga" => serde_json::to_value(
            replay_branch(&j, &PaymentSagaWorkflow, &run_id, &br_id, None, mode)
                .map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?,
        "travel-saga" => serde_json::to_value(
            replay_branch(&j, &TravelBookingSagaWorkflow, &run_id, &br_id, None, mode)
                .map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?,
        other => {
            return Err(format!(
                "unsupported built-in workflow '{other}' for CLI replay"
            ));
        }
    };
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&val).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Replay OK: {}:{} tip={} phase={} steps_replayed={} tip_hash={}",
            run_id,
            br_id,
            val["tip_seq"],
            val["final_phase"],
            val["steps_replayed"],
            val["tip_hash"]
        );
    }
    Ok(())
}

fn cmd_branch(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run")?;
    let from = flag_val(args, "--from").unwrap_or_else(|| "main".into());
    let at_seq: u64 = flag_val(args, "--at")
        .ok_or("missing --at")?
        .parse()
        .map_err(|e| format!("bad --at: {e}"))?;
    let name = flag_val(args, "--name").ok_or("missing --name")?;
    let mode = match flag_val(args, "--mode").as_deref() {
        Some("requeue") => ForkMode::RequeueUnapplied,
        _ => ForkMode::CleanEventFork,
    };
    let inject = flag_val(args, "--inject");
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let now = SystemClock.now_ms();
    let br = j
        .fork_branch(&run_id, &from, at_seq, &name, mode, now)
        .map_err(|e| e.to_string())?;
    if let Some(ev_raw) = inject {
        let run = j.get_run(&run_id).map_err(|e| e.to_string())?;
        match run.workflow_name.as_str() {
            "agent-fix" => {
                let ev: AgentEvent = serde_json::from_str(&ev_raw).map_err(|e| e.to_string())?;
                j.append_step(
                    &AgentFixWorkflow,
                    &run_id,
                    &name,
                    &ev,
                    BudgetUsage::ZERO,
                    now + 1,
                )
                .map_err(|e| e.to_string())?;
            }
            "payment-saga" => {
                let ev: PaymentEvent = serde_json::from_str(&ev_raw).map_err(|e| e.to_string())?;
                j.append_step(
                    &PaymentSagaWorkflow,
                    &run_id,
                    &name,
                    &ev,
                    BudgetUsage::ZERO,
                    now + 1,
                )
                .map_err(|e| e.to_string())?;
            }
            "travel-saga" => {
                let ev: TravelEvent = serde_json::from_str(&ev_raw).map_err(|e| e.to_string())?;
                j.append_step(
                    &TravelBookingSagaWorkflow,
                    &run_id,
                    &name,
                    &ev,
                    BudgetUsage::ZERO,
                    now + 1,
                )
                .map_err(|e| e.to_string())?;
            }
            other => return Err(format!("unsupported workflow '{other}'")),
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&br).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn cmd_diff(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run")?;
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let mut pos = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i].starts_with("--") {
            i += 2;
        } else {
            pos.push(args[i].as_str());
            i += 1;
        }
    }
    if pos.len() < 2 {
        return Err("diff requires <branch_a> <branch_b>".into());
    }
    let (br_a, br_b) = (pos[0], pos[1]);
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let run = j.get_run(&run_id).map_err(|e| e.to_string())?;
    let report = match run.workflow_name.as_str() {
        "agent-fix" => {
            diff_branches(&j, &AgentFixWorkflow, &run_id, br_a, br_b).map_err(|e| e.to_string())?
        }
        "payment-saga" => diff_branches(&j, &PaymentSagaWorkflow, &run_id, br_a, br_b)
            .map_err(|e| e.to_string())?,
        "travel-saga" => diff_branches(&j, &TravelBookingSagaWorkflow, &run_id, br_a, br_b)
            .map_err(|e| e.to_string())?,
        other => return Err(format!("unsupported workflow '{other}'")),
    };
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Diff {br_a} vs {br_b} (run {run_id}): LCA={}@{} first_div={:?} delta_cost={}uUSD delta_steps={}",
            report.lca_branch,
            report.lca_seq,
            report.first_divergence_seq,
            report.budget_delta_b_minus_a.cost_micro_usd,
            report.budget_delta_b_minus_a.steps
        );
        for d in &report.tip_state_diffs {
            println!("  {} : {:?} -> {:?}", d.path, d.left, d.right);
        }
    }
    Ok(())
}

fn parse_viz_format(raw: &str) -> Result<VizFormat, String> {
    match raw {
        "dot" => Ok(VizFormat::Dot),
        "mermaid" => Ok(VizFormat::Mermaid),
        "json" => Ok(VizFormat::Json),
        other => Err(format!(
            "unsupported viz format '{other}' (expected dot|mermaid|json)"
        )),
    }
}

fn cmd_trace_diff(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run")?;
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let mut pos = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i].starts_with("--") {
            i += 2;
        } else {
            pos.push(args[i].as_str());
            i += 1;
        }
    }
    if pos.len() < 2 {
        return Err("trace-diff requires <branch_a> <branch_b>".into());
    }
    let (br_a, br_b) = (pos[0], pos[1]);
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let run = j.get_run(&run_id).map_err(|e| e.to_string())?;
    let diff = match run.workflow_name.as_str() {
        "agent-fix" => diff_transition_traces(&j, &AgentFixWorkflow, &run_id, br_a, br_b)
            .map_err(|e| e.to_string())?,
        "payment-saga" => diff_transition_traces(&j, &PaymentSagaWorkflow, &run_id, br_a, br_b)
            .map_err(|e| e.to_string())?,
        "travel-saga" => {
            diff_transition_traces(&j, &TravelBookingSagaWorkflow, &run_id, br_a, br_b)
                .map_err(|e| e.to_string())?
        }
        other => return Err(format!("unsupported workflow '{other}'")),
    };
    match fmt.as_str() {
        "text" => {
            println!(
                "Trace diff {br_a} vs {br_b} (run {run_id}): LCA={}@{} first_div={:?} rows={} delta_cost={}uUSD delta_steps={}",
                diff.lca_branch,
                diff.lca_seq,
                diff.first_divergence_seq,
                diff.rows.len(),
                diff.budget_delta_b_minus_a.cost_micro_usd,
                diff.budget_delta_b_minus_a.steps
            );
            for row in &diff.rows {
                let pa = row.step_a.as_ref().map_or("-", |s| s.phase.as_str());
                let pb = row.step_b.as_ref().map_or("-", |s| s.phase.as_str());
                println!("  seq {:>3} | {:?} | {} | {}", row.seq, row.kind, pa, pb);
            }
        }
        "json" => {
            println!(
                "{}",
                render_trace_diff(&diff, VizFormat::Json).map_err(|e| e.to_string())?
            );
        }
        "dot" => {
            print!(
                "{}",
                render_trace_diff(&diff, VizFormat::Dot).map_err(|e| e.to_string())?
            );
        }
        "mermaid" => {
            print!(
                "{}",
                render_trace_diff(&diff, VizFormat::Mermaid).map_err(|e| e.to_string())?
            );
        }
        other => {
            return Err(format!(
                "unsupported format '{other}' (expected text|json|dot|mermaid)"
            ));
        }
    }
    Ok(())
}

fn cmd_viz(args: &[String]) -> Result<(), String> {
    let fmt = parse_viz_format(&flag_val(args, "--format").unwrap_or_else(|| "dot".into()))?;
    if let Some(wf_name) = flag_val(args, "--workflow-graph") {
        let out = match wf_name.as_str() {
            "agent-fix" => export_workflow_graph(&AgentFixWorkflow, fmt),
            "payment-saga" => export_workflow_graph(&PaymentSagaWorkflow, fmt),
            "travel-saga" => export_workflow_graph(&TravelBookingSagaWorkflow, fmt),
            other => return Err(format!("unsupported workflow graph '{other}'")),
        }
        .map_err(|e| e.to_string())?;
        print!("{out}");
        if fmt == VizFormat::Json {
            println!();
        }
        return Ok(());
    }
    let db = flag_val(args, "--db").ok_or("missing --db <path> (or pass --workflow-graph)")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run <id>")?;
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let out = export_run_dag(&j, &run_id, fmt).map_err(|e| e.to_string())?;
    print!("{out}");
    if fmt == VizFormat::Json {
        println!();
    }
    Ok(())
}

fn verify_run_branches(j: &Journal, run_id: &str) -> Result<(&'static str, Vec<Value>), String> {
    let run = j.get_run(run_id).map_err(|e| e.to_string())?;
    let branches = j.list_branches(run_id).map_err(|e| e.to_string())?;
    let mut verified = Vec::new();
    let mode = match run.workflow_name.as_str() {
        "agent-fix" | "payment-saga" | "travel-saga" => "full_replay",
        _ => "chain_only",
    };
    for b in &branches {
        let (tip_seq, tip_hash) = match run.workflow_name.as_str() {
            "agent-fix" => {
                let r = replay_branch(
                    j,
                    &AgentFixWorkflow,
                    run_id,
                    &b.branch_id,
                    None,
                    ReplayMode::FullAudit,
                )
                .map_err(|e| e.to_string())?;
                (r.tip_seq, r.tip_hash)
            }
            "payment-saga" => {
                let r = replay_branch(
                    j,
                    &PaymentSagaWorkflow,
                    run_id,
                    &b.branch_id,
                    None,
                    ReplayMode::FullAudit,
                )
                .map_err(|e| e.to_string())?;
                (r.tip_seq, r.tip_hash)
            }
            "travel-saga" => {
                let r = replay_branch(
                    j,
                    &TravelBookingSagaWorkflow,
                    run_id,
                    &b.branch_id,
                    None,
                    ReplayMode::FullAudit,
                )
                .map_err(|e| e.to_string())?;
                (r.tip_seq, r.tip_hash)
            }
            _ => {
                let h = j
                    .resolve_history(run_id, &b.branch_id, None)
                    .map_err(|e| e.to_string())?;
                let tip = h.last().ok_or("empty branch history")?;
                (tip.seq, tip.entry_hash.clone())
            }
        };
        verified.push(json!({"branch": b.branch_id, "tip_seq": tip_seq, "tip_hash": tip_hash}));
    }
    Ok((mode, verified))
}

fn cmd_verify(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db")?;
    let run_opt = flag_val(args, "--run");
    let deep = args.iter().any(|a| a == "--deep");
    let max_copy_bytes: u64 = flag_val(args, "--max-copy-bytes")
        .map(|s| s.parse())
        .transpose()
        .map_err(|e| format!("bad --max-copy-bytes: {e}"))?
        .unwrap_or(DEFAULT_MAX_INSPECT_COPY_BYTES);
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());

    let health = Journal::inspect_storage_health_with_limit(&db, max_copy_bytes);
    if !health.is_healthy() {
        if fmt == "json" {
            let out = json!({
                "run_id": run_opt,
                "integrity": "failed",
                "deep": deep,
                "all_branches_verified": false,
                "health": health,
            });
            println!(
                "{}",
                serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
            );
        }
        return Err(format!(
            "storage health check failed: {}",
            health.failures.join("; ")
        ));
    }

    let snap = Journal::open_snapshot_copy(&db, max_copy_bytes).map_err(|e| e.to_string())?;
    let j = snap.journal();
    let (run_id_out, verification_mode, all_verified, verified) = if let Some(run_id) = run_opt {
        let (mode, brs) = verify_run_branches(j, &run_id)?;
        if deep {
            for r in j.list_runs().map_err(|e| e.to_string())? {
                if r.run_id != run_id {
                    let _ = verify_run_branches(j, &r.run_id)?;
                }
            }
        }
        (run_id, mode, mode == "full_replay", brs)
    } else {
        let mut all_brs = Vec::new();
        let mut all_full = true;
        for r in j.list_runs().map_err(|e| e.to_string())? {
            let (m, brs) = verify_run_branches(j, &r.run_id)?;
            all_full &= m == "full_replay";
            all_brs.extend(brs);
        }
        let m = if all_full {
            "full_replay"
        } else {
            "chain_only"
        };
        ("*".into(), m, all_full, all_brs)
    };

    let out = json!({
        "run_id": run_id_out,
        "integrity": "ok",
        "deep": deep,
        "verification_mode": verification_mode,
        "all_branches_verified": all_verified,
        "branches": verified,
        "health": health,
    });
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "verify-journal OK: {} ({} branches verified, deep={}, PRAGMA integrity_check=ok, foreign_key_check=ok)",
            run_id_out,
            verified.len(),
            deep
        );
    }
    Ok(())
}

fn cmd_migrate(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db <path>")?;
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let report = j
        .migrate_to_latest(SystemClock.now_ms())
        .map_err(|e| e.to_string())?;
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "migrate {}: v{} -> v{} (migrated={}, branches_verified={}, digest={})",
            db,
            report.from_version,
            report.to_version,
            report.migrated,
            report.branches_verified,
            report.post_digest
        );
    }
    Ok(())
}

fn cmd_compact(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db <path>")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run <id>")?;
    let branch = flag_val(args, "--branch").unwrap_or_else(|| "main".into());
    let keep_full: usize = flag_val(args, "--keep-full")
        .map(|s| s.parse())
        .transpose()
        .map_err(|e| format!("bad --keep-full: {e}"))?
        .unwrap_or(4);
    let as_deltas = args.iter().any(|a| a == "--as-deltas");
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let policy = CompactionPolicy {
        max_full_snapshots: keep_full,
        preserve_fork_anchors: true,
        convert_pruned_to_delta: as_deltas,
    };
    let report = j
        .compact_snapshots(&run_id, &branch, policy, SystemClock.now_ms())
        .map_err(|e| e.to_string())?;
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "compact {}:{} pruned={} deltas_created={} retained={} bytes={}->{}",
            report.run_id,
            report.branch_id,
            report.pruned_snapshots,
            report.deltas_created,
            report.retained_full_snapshots,
            report.bytes_before,
            report.bytes_after
        );
    }
    Ok(())
}

fn cmd_compensate(args: &[String]) -> Result<(), String> {
    let db = flag_val(args, "--db").ok_or("missing --db <path>")?;
    let run_id = flag_val(args, "--run").ok_or("missing --run <id>")?;
    let branch = flag_val(args, "--branch").unwrap_or_else(|| "main".into());
    let rb_branch_opt = flag_val(args, "--rollback-branch");
    let max_attempts: u32 = flag_val(args, "--max-attempts")
        .map(|s| s.parse())
        .transpose()
        .map_err(|e| format!("bad --max-attempts: {e}"))?
        .unwrap_or(3);
    let include_ancestry = args.iter().any(|a| a == "--include-ancestry");
    let dry_run = args.iter().any(|a| a == "--dry-run");
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());

    let j = Journal::open(&db).map_err(|e| e.to_string())?;
    let run = j.get_run(&run_id).map_err(|e| e.to_string())?;
    if run.workflow_name == "payment-saga" {
        return Err("payment-saga performs reducer compensation directly; refusing external compensate to prevent double refunds".into());
    }
    if run.workflow_name != "travel-saga" {
        return Err(format!(
            "unsupported workflow '{}' for CLI compensate (supported: travel-saga)",
            run.workflow_name
        ));
    }
    let br_rec = j.get_branch(&run_id, &branch).map_err(|e| e.to_string())?;
    if br_rec.status == BranchStatus::Completed {
        return Err(format!("cannot roll back completed branch '{branch}'"));
    }
    let insp = j
        .inspect_rollback_origins(&run_id, &branch, include_ancestry)
        .map_err(|e| e.to_string())?;
    if dry_run {
        let plan = build_travel_rollback_plan(&insp, max_attempts).map_err(|e| e.to_string())?;
        if fmt == "json" {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "run_id": run_id,
                    "branch": branch,
                    "dry_run": true,
                    "plan": plan,
                }))
                .map_err(|e| e.to_string())?
            );
        } else {
            println!(
                "compensate dry-run {run_id}:{branch} planned={} uncertain={}",
                plan.pending_lifo.len(),
                plan.uncertain_origins.len()
            );
        }
        return Ok(());
    }

    let wf = TravelBookingSagaWorkflow;
    let now = SystemClock.now_ms();
    let target_branch = if br_rec.status == BranchStatus::Active {
        j.begin_saga_rollback(&wf, &run_id, &branch, include_ancestry, now, |i| {
            Ok(TravelEvent::BeginRollback {
                plan: build_travel_rollback_plan(i, max_attempts)?,
            })
        })
        .map_err(|e| e.to_string())?;
        branch.clone()
    } else {
        let rb_name = rb_branch_opt.unwrap_or_else(|| format!("{branch}-rollback"));
        j.fork_for_rollback(
            &wf,
            &run_id,
            &branch,
            &rb_name,
            include_ancestry,
            now,
            |i| {
                Ok(TravelEvent::BeginRollback {
                    plan: build_travel_rollback_plan(i, max_attempts)?,
                })
            },
        )
        .map_err(|e| e.to_string())?;
        rb_name
    };

    let clock = VirtualClock::new(now.saturating_add(10));
    let mut exec = DemoTravelExecutor {
        journal: &j,
        run_id: run_id.clone(),
        branch_id: target_branch.clone(),
        fail_car: false,
        now_ms: now.saturating_add(20),
    };
    let mut runner = Runner::new(&j, &wf, &mut exec, &clock);
    let summary = runner
        .drive_branch(&run_id, &target_branch)
        .map_err(|e| e.to_string())?;
    let rep = replay_branch(
        &j,
        &wf,
        &run_id,
        &target_branch,
        None,
        ReplayMode::FullAudit,
    )
    .map_err(|e| e.to_string())?;
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "run_id": run_id,
                "source_branch": branch,
                "rollback_branch": target_branch,
                "status": summary.status,
                "final_phase": rep.final_phase,
                "tip_seq": rep.tip_seq,
                "tip_hash": rep.tip_hash,
                "completed_keys": summary.final_state.rollback.as_ref().map(|r| &r.completed_keys),
                "reconciliation_reason": summary.final_state.reconciliation_reason,
            }))
            .map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "compensate {run_id}:{target_branch} phase={} status={} tip_seq={}",
            rep.final_phase,
            summary.status.as_str(),
            rep.tip_seq
        );
    }
    Ok(())
}

fn cmd_kill9_drill(args: &[String]) -> Result<(), String> {
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let (dir, cleanup_dir) = match flag_val(args, "--dir") {
        Some(d) => (PathBuf::from(d), false),
        None => {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let p = std::env::temp_dir().join(format!(
                "checkpoint-fsm-kill9-{}-{nanos}",
                std::process::id()
            ));
            std::fs::create_dir(&p).map_err(|e| e.to_string())?;
            (p, true)
        }
    };
    let res = drill::run_kill9_drill(&dir);
    if cleanup_dir {
        let _ = std::fs::remove_dir_all(&dir);
    }
    let report = res?;
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        let short = report
            .reference_state_hash
            .get(..16)
            .unwrap_or(&report.reference_state_hash);
        println!("Kill-9 Recovery Drill (ref state_hash={short}..)");
        for s in &report.scenarios {
            println!(
                "  [{}] {:<38} sig={:?} status={:<16} dup_fx={} verified={}",
                if s.passed { "PASS" } else { "FAIL" },
                s.name,
                s.killed_with_signal,
                s.final_status,
                s.duplicate_side_effects,
                s.journal_verified
            );
        }
    }
    if !report.all_passed {
        return Err("one or more kill-9 scenarios failed".into());
    }
    Ok(())
}

fn cmd_bench(args: &[String]) -> Result<(), String> {
    let steps: u64 = flag_val(args, "--steps")
        .map(|s| s.parse())
        .transpose()
        .map_err(|e| format!("bad --steps: {e}"))?
        .unwrap_or(10_000);
    let append_iters: u64 = flag_val(args, "--append-iters")
        .map(|s| s.parse())
        .transpose()
        .map_err(|e| format!("bad --append-iters: {e}"))?
        .unwrap_or(300);
    let interval: u64 = flag_val(args, "--checkpoint-interval")
        .map(|s| s.parse())
        .transpose()
        .map_err(|e| format!("bad --checkpoint-interval: {e}"))?
        .unwrap_or(16);
    let dir = flag_val(args, "--dir").map(PathBuf::from);
    let fmt = flag_val(args, "--format").unwrap_or_else(|| "text".into());
    let report = bench::run_bench(steps, append_iters, interval, dir.as_deref())?;
    if fmt == "json" {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "checkpoint-fsm bench (steps={}, platform={}, GPU={})\n  WAL append (FULL):   {:.1} commits/s (med {:.3} ms, p95 {:.3} ms)\n  WAL append (NORMAL): {:.1} commits/s (med {:.3} ms, p95 {:.3} ms)\n  100-step run:        {:.2} ms (FULL) | {:.2} ms (NORMAL)\n  Full audit replay:   {:.2} ms ({:.0} steps/s)\n  Snapshot resume:     {:.3} ms ({} tail steps)\n  Delta snap resume:   {:.3} ms | Compaction: {:.2} ms ({:.1}% bytes saved)\n  Schema upcast (v1->v2): {:.2} ms | Saga LIFO rollback: {:.3} ms\n  O(1) branch fork:    {:.3} ms | LCA branch diff: {:.3} ms\n  Binary size:         {} bytes | Peak RSS: {:?} KiB",
            report.steps,
            report.platform,
            report.gpu_measured,
            report.append_full_commits_per_sec,
            report.append_full_median_ms,
            report.append_full_p95_ms,
            report.append_normal_commits_per_sec,
            report.append_normal_median_ms,
            report.append_normal_p95_ms,
            report.hundred_step_full_ms,
            report.hundred_step_normal_ms,
            report.full_replay_ms,
            report.pure_replay_steps_per_sec,
            report.snapshot_resume_ms,
            report.snapshot_steps_replayed,
            report.delta_snapshot_resume_ms,
            report.snapshot_compaction_ms,
            report.snapshot_bytes_saved_pct,
            report.schema_upcast_ms,
            report.saga_rollback_ms,
            report.branch_fork_ms,
            report.branch_diff_ms,
            report.binary_size_bytes,
            report.peak_rss_kib
        );
    }
    Ok(())
}

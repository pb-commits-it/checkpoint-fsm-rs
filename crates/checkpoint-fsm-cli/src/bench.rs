use checkpoint_fsm::{
    BudgetLimit, BudgetUsage, ForkMode, Journal, PhaseEnum, ReplayMode, StepOutput,
    TransitionError, Workflow, declare_edges, diff_branches, replay_branch,
};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum BenchPhase {
    Init,
    Running,
    Done,
}

impl PhaseEnum for BenchPhase {
    const ALL: &'static [Self] = &[Self::Init, Self::Running, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::Running => "Running",
            Self::Done => "Done",
        }
    }
}

#[allow(dead_code)]
struct BenchFsm;
#[allow(dead_code)]
struct BInit;
#[allow(dead_code)]
struct BRunning;
#[allow(dead_code)]
struct BDone;

declare_edges! {
    fsm: BenchFsm,
    phase_enum: BenchPhase,
    edges: [
        (BInit, BenchPhase::Init) -> (BRunning, BenchPhase::Running),
        (BRunning, BenchPhase::Running) -> (BRunning, BenchPhase::Running),
        (BRunning, BenchPhase::Running) -> (BDone, BenchPhase::Done),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BenchState {
    phase: BenchPhase,
    step_count: u64,
    checksum: u64,
    tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum BenchEvent {
    Start,
    Tick { n: u64, tag: String },
    Stop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum BenchEffect {
    Log { n: u64 },
}

struct BenchWorkflow;

impl Workflow for BenchWorkflow {
    type Phase = BenchPhase;
    type State = BenchState;
    type Event = BenchEvent;
    type Effect = BenchEffect;

    fn name(&self) -> &'static str {
        "bench-counter"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        BenchState {
            phase: BenchPhase::Init,
            step_count: 0,
            checksum: 0,
            tag: "init".into(),
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        BenchFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == BenchPhase::Done
    }
    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (state.phase, event) {
            (BenchPhase::Init, BenchEvent::Start) => Ok(StepOutput::new(
                BenchState {
                    phase: BenchPhase::Running,
                    step_count: 1,
                    checksum: 1,
                    tag: "start".into(),
                },
                vec![],
            )),
            (BenchPhase::Running, BenchEvent::Tick { n, tag }) => Ok(StepOutput::new(
                BenchState {
                    phase: BenchPhase::Running,
                    step_count: state.step_count + 1,
                    checksum: state.checksum.wrapping_add(*n),
                    tag: tag.clone(),
                },
                if *n % 4 == 0 {
                    vec![BenchEffect::Log { n: *n }]
                } else {
                    vec![]
                },
            )),
            (BenchPhase::Running, BenchEvent::Stop) => Ok(StepOutput::new(
                BenchState {
                    phase: BenchPhase::Done,
                    step_count: state.step_count + 1,
                    checksum: state.checksum,
                    tag: "done".into(),
                },
                vec![],
            )),
            (p, e) => Err(TransitionError::Rejected {
                phase: p.as_str().into(),
                reason: format!("invalid {e:?}"),
            }),
        }
    }
    fn check_invariants(&self, _state: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub steps: u64,
    pub append_full_iters: u64,
    pub append_normal_iters: u64,
    pub checkpoint_interval: u64,
    pub append_full_commits_per_sec: f64,
    pub append_full_median_ms: f64,
    pub append_full_p95_ms: f64,
    pub append_normal_commits_per_sec: f64,
    pub append_normal_median_ms: f64,
    pub append_normal_p95_ms: f64,
    pub hundred_step_full_ms: f64,
    pub hundred_step_normal_ms: f64,
    pub full_replay_ms: f64,
    pub pure_replay_steps_per_sec: f64,
    pub snapshot_resume_ms: f64,
    pub snapshot_steps_replayed: u64,
    pub branch_fork_ms: f64,
    pub branch_diff_ms: f64,
    pub binary_size_bytes: u64,
    pub peak_rss_kib: Option<u64>,
    pub platform: String,
    pub gpu_measured: String,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn current_platform() -> String {
    let os = match std::env::consts::OS {
        "linux" => "Linux",
        "macos" => "macOS",
        "windows" => "Windows",
        other => other,
    };
    format!("{os} {}", std::env::consts::ARCH)
}

fn read_peak_rss_kib() -> Option<u64> {
    let raw = fs::read_to_string("/proc/self/status").ok()?;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            return rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    None
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

pub fn run_bench(
    steps: u64,
    append_iters: u64,
    checkpoint_interval: u64,
    base_dir: Option<&std::path::Path>,
) -> Result<BenchReport, String> {
    let steps = steps.max(32);
    let append_full_iters = append_iters.max(20);
    let append_normal_iters = (append_iters * 4).max(100);
    let root = base_dir
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let tmp_dir: PathBuf = root.join(format!(
        "checkpoint-fsm-bench-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    fs::create_dir_all(&tmp_dir).map_err(|e| e.to_string())?;
    let res = run_bench_in_dir(
        &tmp_dir,
        steps,
        append_full_iters,
        append_normal_iters,
        checkpoint_interval,
    );
    let _ = fs::remove_dir_all(&tmp_dir);
    res
}

fn measure_appends(
    db_path: &std::path::Path,
    iters: u64,
    sync_normal: bool,
    checkpoint_interval: u64,
) -> Result<(f64, f64, f64), String> {
    let wf = BenchWorkflow;
    let j = Journal::open(db_path).map_err(|e| e.to_string())?;
    if sync_normal {
        j.set_synchronous_normal().map_err(|e| e.to_string())?;
    }
    j.create_run(
        &wf,
        "b-app",
        BudgetLimit::UNLIMITED,
        checkpoint_interval,
        1_000,
    )
    .map_err(|e| e.to_string())?;
    j.append_step(
        &wf,
        "b-app",
        "main",
        &BenchEvent::Start,
        BudgetUsage::ZERO,
        1_001,
    )
    .map_err(|e| e.to_string())?;

    let mut lats = Vec::with_capacity(iters as usize);
    let t_total = Instant::now();
    for i in 1..=iters {
        let ev = BenchEvent::Tick {
            n: i,
            tag: "m".into(),
        };
        let u = BudgetUsage {
            cost_micro_usd: 10,
            input_tokens: 5,
            output_tokens: 3,
            wall_clock_ms: 1,
        };
        let t0 = Instant::now();
        j.append_step(&wf, "b-app", "main", &ev, u, 1_001 + i)
            .map_err(|e| e.to_string())?;
        lats.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    let total_s = t_total.elapsed().as_secs_f64().max(1e-9);
    lats.sort_by(|a, b| a.total_cmp(b));
    Ok((
        round2(iters as f64 / total_s),
        round3(percentile(&lats, 0.50)),
        round3(percentile(&lats, 0.95)),
    ))
}

fn measure_100_step_run(db_path: &std::path::Path, sync_normal: bool) -> Result<f64, String> {
    let wf = BenchWorkflow;
    let t0 = Instant::now();
    let j = Journal::open(db_path).map_err(|e| e.to_string())?;
    if sync_normal {
        j.set_synchronous_normal().map_err(|e| e.to_string())?;
    }
    j.create_run(&wf, "b-100", BudgetLimit::UNLIMITED, 16, 1_000)
        .map_err(|e| e.to_string())?;
    j.append_step(
        &wf,
        "b-100",
        "main",
        &BenchEvent::Start,
        BudgetUsage::ZERO,
        1_001,
    )
    .map_err(|e| e.to_string())?;
    for i in 1..=98u64 {
        j.append_step(
            &wf,
            "b-100",
            "main",
            &BenchEvent::Tick {
                n: i,
                tag: "step".into(),
            },
            BudgetUsage {
                cost_micro_usd: 50,
                input_tokens: 20,
                output_tokens: 10,
                wall_clock_ms: 1,
            },
            1_001 + i,
        )
        .map_err(|e| e.to_string())?;
    }
    j.append_step(
        &wf,
        "b-100",
        "main",
        &BenchEvent::Stop,
        BudgetUsage::ZERO,
        1_100,
    )
    .map_err(|e| e.to_string())?;
    Ok(round2(t0.elapsed().as_secs_f64() * 1000.0))
}

fn run_bench_in_dir(
    dir: &std::path::Path,
    steps: u64,
    append_full_iters: u64,
    append_normal_iters: u64,
    checkpoint_interval: u64,
) -> Result<BenchReport, String> {
    let (full_cps, full_med, full_p95) = measure_appends(
        &dir.join("append_full.sqlite"),
        append_full_iters,
        false,
        checkpoint_interval,
    )?;
    let (norm_cps, norm_med, norm_p95) = measure_appends(
        &dir.join("append_norm.sqlite"),
        append_normal_iters,
        true,
        checkpoint_interval,
    )?;
    let hundred_full = measure_100_step_run(&dir.join("h100_full.sqlite"), false)?;
    let hundred_norm = measure_100_step_run(&dir.join("h100_norm.sqlite"), true)?;

    // Build N-step workflow journal for replay, snapshot resume, O(1) fork, and LCA diff.
    let long_db = dir.join("long.sqlite");
    let wf = BenchWorkflow;
    let j = Journal::open(&long_db).map_err(|e| e.to_string())?;
    j.set_synchronous_normal().map_err(|e| e.to_string())?;
    j.create_run(
        &wf,
        "long",
        BudgetLimit::UNLIMITED,
        checkpoint_interval,
        1_000,
    )
    .map_err(|e| e.to_string())?;
    j.append_step(
        &wf,
        "long",
        "main",
        &BenchEvent::Start,
        BudgetUsage::ZERO,
        1_001,
    )
    .map_err(|e| e.to_string())?;
    for i in 1..=(steps - 2) {
        j.append_step(
            &wf,
            "long",
            "main",
            &BenchEvent::Tick {
                n: i,
                tag: "t".into(),
            },
            BudgetUsage {
                cost_micro_usd: 10,
                input_tokens: 4,
                output_tokens: 2,
                wall_clock_ms: 1,
            },
            1_001 + i,
        )
        .map_err(|e| e.to_string())?;
    }
    j.append_step(
        &wf,
        "long",
        "main",
        &BenchEvent::Stop,
        BudgetUsage::ZERO,
        1_000 + steps,
    )
    .map_err(|e| e.to_string())?;

    // Full audit replay (median of 3 runs).
    let mut full_times = Vec::with_capacity(3);
    for _ in 0..3 {
        let t0 = Instant::now();
        let rep = replay_branch(&j, &wf, "long", "main", None, ReplayMode::FullAudit)
            .map_err(|e| e.to_string())?;
        assert_eq!(rep.tip_seq, steps);
        full_times.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    full_times.sort_by(|a, b| a.total_cmp(b));
    let full_replay_ms = percentile(&full_times, 0.50);
    let pure_replay_steps_per_sec = round2(steps as f64 / (full_replay_ms / 1000.0).max(1e-9));

    // Snapshot-accelerated resume at (steps - 1) so tail exercises real snapshot + delta fold!
    let target_seq = steps.saturating_sub(1);
    let mut snap_times = Vec::with_capacity(15);
    let mut snap_replayed = 0u64;
    for _ in 0..15 {
        let t0 = Instant::now();
        let rep = replay_branch(
            &j,
            &wf,
            "long",
            "main",
            Some(target_seq),
            ReplayMode::FromLatestSnapshot,
        )
        .map_err(|e| e.to_string())?;
        snap_replayed = rep.steps_replayed;
        snap_times.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    snap_times.sort_by(|a, b| a.total_cmp(b));
    let snapshot_resume_ms = round3(percentile(&snap_times, 0.50));

    // O(1) Branch fork at seq = steps / 2 (median of 10 forks).
    let fork_seq = steps / 2;
    let mut fork_times = Vec::with_capacity(10);
    for k in 0..10u64 {
        let br_name = format!("fork-{k}");
        let t0 = Instant::now();
        j.fork_branch(
            "long",
            "main",
            fork_seq,
            &br_name,
            ForkMode::CleanEventFork,
            2_000_000 + k,
        )
        .map_err(|e| e.to_string())?;
        fork_times.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    fork_times.sort_by(|a, b| a.total_cmp(b));
    let branch_fork_ms = round3(percentile(&fork_times, 0.50));

    // Measure LCA branch diff on a realistic 200-step branching workflow.
    let diff_db = dir.join("diff.sqlite");
    let jd = Journal::open(&diff_db).map_err(|e| e.to_string())?;
    jd.set_synchronous_normal().map_err(|e| e.to_string())?;
    jd.create_run(&wf, "d1", BudgetLimit::UNLIMITED, 16, 1_000)
        .map_err(|e| e.to_string())?;
    jd.append_step(
        &wf,
        "d1",
        "main",
        &BenchEvent::Start,
        BudgetUsage::ZERO,
        1_001,
    )
    .map_err(|e| e.to_string())?;
    for i in 1..=99u64 {
        jd.append_step(
            &wf,
            "d1",
            "main",
            &BenchEvent::Tick {
                n: i,
                tag: "m".into(),
            },
            BudgetUsage {
                cost_micro_usd: 20,
                input_tokens: 8,
                output_tokens: 4,
                wall_clock_ms: 1,
            },
            1_001 + i,
        )
        .map_err(|e| e.to_string())?;
    }
    jd.fork_branch("d1", "main", 50, "alt", ForkMode::CleanEventFork, 2_000)
        .map_err(|e| e.to_string())?;
    for i in 1..=50u64 {
        jd.append_step(
            &wf,
            "d1",
            "alt",
            &BenchEvent::Tick {
                n: i * 2,
                tag: "a".into(),
            },
            BudgetUsage {
                cost_micro_usd: 15,
                input_tokens: 6,
                output_tokens: 3,
                wall_clock_ms: 1,
            },
            2_001 + i,
        )
        .map_err(|e| e.to_string())?;
    }
    let mut diff_times = Vec::with_capacity(5);
    for _ in 0..5 {
        let t0 = Instant::now();
        let d = diff_branches(&jd, &wf, "d1", "main", "alt").map_err(|e| e.to_string())?;
        assert_eq!(d.lca_seq, 50);
        diff_times.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    diff_times.sort_by(|a, b| a.total_cmp(b));
    let branch_diff_ms = round3(percentile(&diff_times, 0.50));

    let binary_size_bytes = std::env::current_exe()
        .ok()
        .and_then(|p| fs::metadata(p).ok())
        .map(|m| m.len())
        .unwrap_or(0);

    Ok(BenchReport {
        steps,
        append_full_iters,
        append_normal_iters,
        checkpoint_interval,
        append_full_commits_per_sec: full_cps,
        append_full_median_ms: full_med,
        append_full_p95_ms: full_p95,
        append_normal_commits_per_sec: norm_cps,
        append_normal_median_ms: norm_med,
        append_normal_p95_ms: norm_p95,
        hundred_step_full_ms: hundred_full,
        hundred_step_normal_ms: hundred_norm,
        full_replay_ms: round2(full_replay_ms),
        pure_replay_steps_per_sec,
        snapshot_resume_ms,
        snapshot_steps_replayed: snap_replayed,
        branch_fork_ms,
        branch_diff_ms,
        binary_size_bytes,
        peak_rss_kib: read_peak_rss_kib(),
        platform: current_platform(),
        gpu_measured: "not measured".into(),
    })
}

use checkpoint_fsm::{
    BranchStatus, BudgetDimension, BudgetLimit, BudgetUsage, CrashHook, CrashPoint, EffectExecutor,
    EffectOutcome, EffectRecoveryPolicy, EffectStatus, Journal, PhaseEnum, ReplayMode, Runner,
    StepOutput, TransitionError, VirtualClock, Workflow, declare_edges, replay_branch,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum SagaPhase {
    Created,
    Reserved,
    Charged,
    Shipped,
    Failed,
}

impl PhaseEnum for SagaPhase {
    const ALL: &'static [Self] = &[
        Self::Created,
        Self::Reserved,
        Self::Charged,
        Self::Shipped,
        Self::Failed,
    ];
    fn as_str(self) -> &'static str {
        match self {
            Self::Created => "Created",
            Self::Reserved => "Reserved",
            Self::Charged => "Charged",
            Self::Shipped => "Shipped",
            Self::Failed => "Failed",
        }
    }
}

struct SagaFsm;
struct SCreated;
struct SReserved;
struct SCharged;
struct SShipped;
struct SFailed;

declare_edges! {
    fsm: SagaFsm,
    phase_enum: SagaPhase,
    edges: [
        (SCreated, SagaPhase::Created) -> (SReserved, SagaPhase::Reserved),
        (SReserved, SagaPhase::Reserved) -> (SReserved, SagaPhase::Reserved),
        (SReserved, SagaPhase::Reserved) -> (SCharged, SagaPhase::Charged),
        (SReserved, SagaPhase::Reserved) -> (SFailed, SagaPhase::Failed),
        (SCharged, SagaPhase::Charged) -> (SShipped, SagaPhase::Shipped),
        (SCharged, SagaPhase::Charged) -> (SFailed, SagaPhase::Failed),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SagaState {
    phase: SagaPhase,
    order_id: String,
    reserved: bool,
    charged: bool,
    receipt: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum SagaEvent {
    StartOrder,
    InventoryOk,
    CardCharged(String),
    ShippedOk,
    BadOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum SagaEffect {
    Reserve { order_id: String },
    Charge { order_id: String, cents: u64 },
    Ship { order_id: String },
}

struct SagaWorkflow;

impl Workflow for SagaWorkflow {
    type Phase = SagaPhase;
    type State = SagaState;
    type Event = SagaEvent;
    type Effect = SagaEffect;

    fn name(&self) -> &'static str {
        "saga-test"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        SagaState {
            phase: SagaPhase::Created,
            order_id: "ord-42".into(),
            reserved: false,
            charged: false,
            receipt: None,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        SagaFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        matches!(phase, SagaPhase::Shipped | SagaPhase::Failed)
    }
    fn estimate_effect(&self, eff: &Self::Effect) -> BudgetUsage {
        match eff {
            SagaEffect::Reserve { .. } => BudgetUsage {
                cost_micro_usd: 100,
                input_tokens: 10,
                output_tokens: 5,
                wall_clock_ms: 5,
            },
            SagaEffect::Charge { .. } => BudgetUsage {
                cost_micro_usd: 500,
                input_tokens: 20,
                output_tokens: 10,
                wall_clock_ms: 10,
            },
            SagaEffect::Ship { .. } => BudgetUsage {
                cost_micro_usd: 200,
                input_tokens: 10,
                output_tokens: 5,
                wall_clock_ms: 5,
            },
        }
    }
    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (state.phase, event) {
            (SagaPhase::Created, SagaEvent::StartOrder) => Ok(StepOutput::new(
                SagaState {
                    phase: SagaPhase::Reserved,
                    reserved: true,
                    ..state.clone()
                },
                vec![
                    SagaEffect::Reserve {
                        order_id: state.order_id.clone(),
                    },
                    SagaEffect::Charge {
                        order_id: state.order_id.clone(),
                        cents: 4999,
                    },
                ],
            )),
            (SagaPhase::Reserved, SagaEvent::InventoryOk) => Ok(StepOutput::new(
                SagaState {
                    phase: SagaPhase::Reserved,
                    reserved: true,
                    ..state.clone()
                },
                vec![],
            )),
            (SagaPhase::Reserved, SagaEvent::CardCharged(rcpt)) => Ok(StepOutput::new(
                SagaState {
                    phase: SagaPhase::Charged,
                    charged: true,
                    receipt: Some(rcpt.clone()),
                    ..state.clone()
                },
                vec![SagaEffect::Ship {
                    order_id: state.order_id.clone(),
                }],
            )),
            (SagaPhase::Charged, SagaEvent::ShippedOk) => Ok(StepOutput::new(
                SagaState {
                    phase: SagaPhase::Shipped,
                    ..state.clone()
                },
                vec![],
            )),
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().into(),
                reason: format!("invalid {ev:?} in {phase:?}"),
            }),
        }
    }
    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.charged && !state.reserved {
            return Err("charged without inventory reservation".into());
        }
        Ok(())
    }
}

struct IdempotentExec {
    ledger: Arc<Mutex<HashMap<String, (u64, SagaEvent)>>>,
    force_bad_outcome: bool,
}

impl EffectExecutor<SagaWorkflow> for IdempotentExec {
    fn execute(
        &mut self,
        effect: &SagaEffect,
        idempotency_key: &str,
    ) -> Result<EffectOutcome<SagaEvent>, String> {
        let mut map = self.ledger.lock().unwrap();
        if let Some((_cnt, cached)) = map.get(idempotency_key) {
            return Ok(EffectOutcome {
                event: cached.clone(),
                usage: BudgetUsage {
                    cost_micro_usd: 100,
                    input_tokens: 10,
                    output_tokens: 5,
                    wall_clock_ms: 5,
                },
            });
        }
        let ev = if self.force_bad_outcome {
            SagaEvent::BadOutcome
        } else {
            match effect {
                SagaEffect::Reserve { .. } => SagaEvent::InventoryOk,
                SagaEffect::Charge { order_id, cents } => {
                    SagaEvent::CardCharged(format!("rcpt-{order_id}-{cents}"))
                }
                SagaEffect::Ship { .. } => SagaEvent::ShippedOk,
            }
        };
        map.insert(idempotency_key.to_string(), (1, ev.clone()));
        Ok(EffectOutcome {
            event: ev,
            usage: BudgetUsage {
                cost_micro_usd: 100,
                input_tokens: 10,
                output_tokens: 5,
                wall_clock_ms: 5,
            },
        })
    }
}

struct AbortAtHook {
    target: CrashPoint,
    fired: bool,
}

impl CrashHook for AbortAtHook {
    fn on_point(&mut self, point: CrashPoint) -> bool {
        if !self.fired && point == self.target {
            self.fired = true;
            return true;
        }
        false
    }
}

#[test]
fn runner_enforces_pre_dispatch_budget_and_halted_error_without_crash_loop() {
    // 1. Pre-dispatch budget admission rejects Charge (est 500 > limit 300) before calling executor.
    let j = Journal::open_in_memory().unwrap();
    let lim = BudgetLimit {
        max_cost_micro_usd: Some(300),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    j.create_run(&SagaWorkflow, "r-bud", lim, 16, 1_000)
        .unwrap();
    let ledger = Arc::new(Mutex::new(HashMap::new()));
    let mut exec = IdempotentExec {
        ledger: ledger.clone(),
        force_bad_outcome: false,
    };
    let clock = VirtualClock::new(1_000);
    let mut runner = Runner::new(&j, &SagaWorkflow, &mut exec, &clock);
    let summary = runner
        .start_with_event("r-bud", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO)
        .unwrap();
    assert_eq!(summary.status, BranchStatus::HaltedBudget);
    assert_eq!(
        summary.budget_violation.unwrap().dimension,
        BudgetDimension::CostMicroUsd
    );
    // Reserve executed once (cost 100), Charge was blocked pre-dispatch (0 executions of Charge!).
    assert_eq!(ledger.lock().unwrap().len(), 1);
    let effs = j.list_effects("r-bud", "main").unwrap();
    assert_eq!(effs[1].status, EffectStatus::Cancelled);

    // 2. Deterministic Tx 4 reducer error halts branch cleanly as HaltedError (no infinite retry loop).
    let j2 = Journal::open_in_memory().unwrap();
    j2.create_run(&SagaWorkflow, "r-err", BudgetLimit::UNLIMITED, 16, 1_000)
        .unwrap();
    let l2 = Arc::new(Mutex::new(HashMap::new()));
    let mut bad_exec = IdempotentExec {
        ledger: l2.clone(),
        force_bad_outcome: true,
    };
    let mut r2 = Runner::new(&j2, &SagaWorkflow, &mut bad_exec, &clock);
    let s2 = r2
        .start_with_event("r-err", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO)
        .unwrap();
    assert_eq!(s2.status, BranchStatus::HaltedError);
    let e2 = j2.list_effects("r-err", "main").unwrap();
    assert_eq!(e2[0].status, EffectStatus::Failed);
    assert_eq!(e2[1].status, EffectStatus::Cancelled);
}

#[test]
fn runner_fail_on_ambiguous_dispatch_halts_cleanly_after_cutpoint_3() {
    let j = Journal::open_in_memory().unwrap();
    j.create_run(&SagaWorkflow, "r-amb", BudgetLimit::UNLIMITED, 16, 1_000)
        .unwrap();
    let ledger = Arc::new(Mutex::new(HashMap::new()));
    let clock = VirtualClock::new(1_000);
    {
        let mut exec = IdempotentExec {
            ledger: ledger.clone(),
            force_bad_outcome: false,
        };
        let mut hook = AbortAtHook {
            target: CrashPoint::PostTx2PreEffect,
            fired: false,
        };
        let mut runner = Runner::new(&j, &SagaWorkflow, &mut exec, &clock).with_hook(&mut hook);
        let _ = runner.start_with_event("r-amb", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO);
    }
    // Restart with FailOnAmbiguousDispatch: must halt with HaltedAmbiguous and cancel remaining pending!
    let mut exec2 = IdempotentExec {
        ledger: ledger.clone(),
        force_bad_outcome: false,
    };
    let mut runner2 = Runner::new(&j, &SagaWorkflow, &mut exec2, &clock)
        .with_recovery_policy(EffectRecoveryPolicy::FailOnAmbiguousDispatch);
    let s = runner2.drive_branch("r-amb", "main").unwrap();
    assert_eq!(s.status, BranchStatus::HaltedAmbiguous);
    assert!(ledger.lock().unwrap().is_empty());
    let effs = j.list_effects("r-amb", "main").unwrap();
    assert_eq!(effs[0].status, EffectStatus::Dispatched);
    assert_eq!(effs[1].status, EffectStatus::Cancelled);
    let rep = replay_branch(
        &j,
        &SagaWorkflow,
        "r-amb",
        "main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap();
    assert_eq!(rep.tip_seq, 1);
}

struct OverflowUsageExec;
impl EffectExecutor<SagaWorkflow> for OverflowUsageExec {
    fn execute(
        &mut self,
        _effect: &SagaEffect,
        _idempotency_key: &str,
    ) -> Result<EffectOutcome<SagaEvent>, String> {
        Ok(EffectOutcome {
            event: SagaEvent::InventoryOk,
            usage: BudgetUsage {
                cost_micro_usd: checkpoint_fsm::MAX_SAFE_INT + 1,
                ..BudgetUsage::ZERO
            },
        })
    }
}

struct PanicWorkflow;
impl Workflow for PanicWorkflow {
    type Phase = SagaPhase;
    type State = SagaState;
    type Event = SagaEvent;
    type Effect = SagaEffect;
    fn name(&self) -> &'static str {
        "saga-panic"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        SagaWorkflow.initial_state()
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        SagaFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        SagaWorkflow::is_terminal(phase)
    }
    fn step(
        &self,
        _state: &Self::State,
        _event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        panic!("simulated user reducer panic inside transaction")
    }
    fn check_invariants(&self, _state: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn runner_audit_regressions_m1_two_effect_requeue_m2_panic_rollback_l6_overflow_halt() {
    let clock = VirtualClock::new(2_000);

    // M1: Step 1 emits [Reserve, Charge]. Folding Reserve breaches post-step budget (100 > 50)
    // and cancels Charge at seq 2. Forking at seq 1 with RequeueUnapplied MUST requeue BOTH effects!
    let j = Journal::open_in_memory().unwrap();
    let lim = BudgetLimit {
        max_cost_micro_usd: Some(50),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    j.create_run(&SagaWorkflow, "m1-runner", lim, 16, 2_000)
        .unwrap();
    j.append_step(
        &SagaWorkflow,
        "m1-runner",
        "main",
        &SagaEvent::StartOrder,
        BudgetUsage::ZERO,
        2_001,
    )
    .unwrap();
    // Apply Reserve directly via a step that exceeds budget (cost 100 > 50) -> cancels pending effects at seq 2!
    let out = j
        .append_step(
            &SagaWorkflow,
            "m1-runner",
            "main",
            &SagaEvent::InventoryOk,
            BudgetUsage {
                cost_micro_usd: 100,
                ..BudgetUsage::ZERO
            },
            2_002,
        )
        .unwrap();
    assert!(out.budget_violation.is_some());
    j.fork_branch(
        "m1-runner",
        "main",
        1,
        "alt-seq1",
        checkpoint_fsm::ForkMode::RequeueUnapplied,
        2_003,
    )
    .unwrap();
    let alt_fx = j.list_effects("m1-runner", "alt-seq1").unwrap();
    assert_eq!(
        alt_fx.len(),
        2,
        "M1: both Reserve and Charge must be requeued when forking at seq 1"
    );

    // M2: Panic inside user step() rolls back via RAII TxGuard so Journal remains usable!
    let jp = Journal::open_in_memory().unwrap();
    jp.create_run(&PanicWorkflow, "p-run", BudgetLimit::UNLIMITED, 16, 2_000)
        .unwrap();
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = jp.append_step(
            &PanicWorkflow,
            "p-run",
            "main",
            &SagaEvent::StartOrder,
            BudgetUsage::ZERO,
            2_001,
        );
    }));
    assert!(caught.is_err(), "expected panic from PanicWorkflow");
    // Connection MUST NOT be stuck in an open transaction!
    assert!(
        jp.create_run(
            &SagaWorkflow,
            "after-panic",
            BudgetLimit::UNLIMITED,
            16,
            2_002
        )
        .is_ok()
    );

    // L6: Invalid executor usage (> MAX_SAFE_INT) halts cleanly as HaltedError with Failed effect (no infinite re-execute)!
    let j6 = Journal::open_in_memory().unwrap();
    j6.create_run(&SagaWorkflow, "l6-run", BudgetLimit::UNLIMITED, 16, 2_000)
        .unwrap();
    let mut bad = OverflowUsageExec;
    let mut runner = Runner::new(&j6, &SagaWorkflow, &mut bad, &clock);
    let s = runner
        .start_with_event("l6-run", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO)
        .unwrap();
    assert_eq!(s.status, BranchStatus::HaltedError);
    let fx6 = j6.list_effects("l6-run", "main").unwrap();
    assert_eq!(fx6[0].status, EffectStatus::Failed);
    assert_eq!(fx6[1].status, EffectStatus::Cancelled);
    assert_eq!(fx6[1].cancelled_at_seq, Some(2));
}

struct FailExec;
impl EffectExecutor<SagaWorkflow> for FailExec {
    fn execute(
        &mut self,
        _effect: &SagaEffect,
        _idempotency_key: &str,
    ) -> Result<EffectOutcome<SagaEvent>, String> {
        Err("simulated external failure".into())
    }
}

#[test]
fn runner_halt_fork_at_tip_requeues_all_unapplied_effects_for_error_ambiguous_and_pre_dispatch_budget()
 {
    let clock = VirtualClock::new(3_000);

    // 1. halted_error at tip 1 -> fork at tip 1 MUST requeue both Reserve and Charge and complete!
    let j1 = Journal::open_in_memory().unwrap();
    j1.create_run(&SagaWorkflow, "m1-err", BudgetLimit::UNLIMITED, 16, 3_000)
        .unwrap();
    let mut fail_ex = FailExec;
    let s1 = Runner::new(&j1, &SagaWorkflow, &mut fail_ex, &clock)
        .start_with_event("m1-err", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO)
        .unwrap();
    assert_eq!(s1.status, BranchStatus::HaltedError);
    assert_eq!(s1.tip_seq, 1);
    j1.fork_branch(
        "m1-err",
        "main",
        1,
        "retry-err",
        checkpoint_fsm::ForkMode::RequeueUnapplied,
        3_001,
    )
    .unwrap();
    assert_eq!(j1.list_effects("m1-err", "retry-err").unwrap().len(), 2);
    let mut ok1 = IdempotentExec {
        ledger: Arc::new(Mutex::new(HashMap::new())),
        force_bad_outcome: false,
    };
    let r1 = Runner::new(&j1, &SagaWorkflow, &mut ok1, &clock)
        .drive_branch("m1-err", "retry-err")
        .unwrap();
    assert_eq!(r1.status, BranchStatus::Completed);
    assert_eq!(r1.final_state.phase, SagaPhase::Shipped);

    // 2. halted_ambiguous at tip 1 -> fork at tip 1 MUST requeue both Reserve and Charge and complete!
    let j2 = Journal::open_in_memory().unwrap();
    j2.create_run(&SagaWorkflow, "m1-amb", BudgetLimit::UNLIMITED, 16, 3_000)
        .unwrap();
    let l2 = Arc::new(Mutex::new(HashMap::new()));
    {
        let mut ex = IdempotentExec {
            ledger: l2.clone(),
            force_bad_outcome: false,
        };
        let mut hook = AbortAtHook {
            target: CrashPoint::PostTx2PreEffect,
            fired: false,
        };
        let _ = Runner::new(&j2, &SagaWorkflow, &mut ex, &clock)
            .with_hook(&mut hook)
            .start_with_event("m1-amb", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO);
    }
    let mut ex2 = IdempotentExec {
        ledger: l2.clone(),
        force_bad_outcome: false,
    };
    let s2 = Runner::new(&j2, &SagaWorkflow, &mut ex2, &clock)
        .with_recovery_policy(EffectRecoveryPolicy::FailOnAmbiguousDispatch)
        .drive_branch("m1-amb", "main")
        .unwrap();
    assert_eq!(s2.status, BranchStatus::HaltedAmbiguous);
    assert_eq!(s2.tip_seq, 1);
    j2.fork_branch(
        "m1-amb",
        "main",
        1,
        "retry-amb",
        checkpoint_fsm::ForkMode::RequeueUnapplied,
        3_002,
    )
    .unwrap();
    assert_eq!(j2.list_effects("m1-amb", "retry-amb").unwrap().len(), 2);
    let r2 = Runner::new(&j2, &SagaWorkflow, &mut ex2, &clock)
        .drive_branch("m1-amb", "retry-amb")
        .unwrap();
    assert_eq!(r2.status, BranchStatus::Completed);
    assert_eq!(r2.final_state.phase, SagaPhase::Shipped);

    // 3. pre-dispatch halted_budget at tip 2 -> fork at tip 2 MUST requeue unapplied Charge (1 effect, not applied Reserve)!
    let j3 = Journal::open_in_memory().unwrap();
    let lim = BudgetLimit {
        max_cost_micro_usd: Some(300),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    j3.create_run(&SagaWorkflow, "m1-pre", lim, 16, 3_000)
        .unwrap();
    let mut ex3 = IdempotentExec {
        ledger: Arc::new(Mutex::new(HashMap::new())),
        force_bad_outcome: false,
    };
    let s3 = Runner::new(&j3, &SagaWorkflow, &mut ex3, &clock)
        .start_with_event("m1-pre", "main", &SagaEvent::StartOrder, BudgetUsage::ZERO)
        .unwrap();
    assert_eq!(s3.status, BranchStatus::HaltedBudget);
    assert_eq!(s3.tip_seq, 2);
    j3.fork_branch(
        "m1-pre",
        "main",
        2,
        "retry-pre",
        checkpoint_fsm::ForkMode::RequeueUnapplied,
        3_003,
    )
    .unwrap();
    let fx3 = j3.list_effects("m1-pre", "retry-pre").unwrap();
    assert_eq!(
        fx3.len(),
        1,
        "Charge cancelled at seq 3 must be requeued when forking at tip 2"
    );
    assert_eq!(fx3[0].effect_index, 1);
    assert_eq!(fx3[0].status, EffectStatus::Pending);
}

use checkpoint_fsm::{
    BranchStatus, BudgetLimit, BudgetUsage, CompensationOutcome, CompensationProvider, CrashHook,
    CrashPoint, EffectExecutor, EffectOutcome, EffectRecoveryPolicy, EffectStatus, ForkMode,
    IdempotentCompensationExecutor, Journal, KernelError, PhaseEnum, ReplayMode,
    RollbackInspection, Runner, SagaRollbackEvent, SagaRollbackState, SagaStepDecision,
    SiblingClaimPolicy, StepOutput, TransitionError, VirtualClock, Workflow,
    build_saga_rollback_state, compensation_idempotency_key, declare_edges, replay_branch,
    step_saga_rollback, validate_graph,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum TripPhase {
    Init,
    BookingFlight,
    FlightBooked,
    HotelBooked,
    Confirmed,
    Compensating,
    Compensated,
    NeedsReconciliation,
}
impl PhaseEnum for TripPhase {
    const ALL: &'static [Self] = &[
        Self::Init,
        Self::BookingFlight,
        Self::FlightBooked,
        Self::HotelBooked,
        Self::Confirmed,
        Self::Compensating,
        Self::Compensated,
        Self::NeedsReconciliation,
    ];
    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::BookingFlight => "BookingFlight",
            Self::FlightBooked => "FlightBooked",
            Self::HotelBooked => "HotelBooked",
            Self::Confirmed => "Confirmed",
            Self::Compensating => "Compensating",
            Self::Compensated => "Compensated",
            Self::NeedsReconciliation => "NeedsReconciliation",
        }
    }
}

struct TripFsm;
struct TInit;
struct TBookingFlight;
struct TFlightBooked;
struct THotelBooked;
struct TConfirmed;
struct TCompensating;
struct TCompensated;
struct TNeedsReconciliation;

declare_edges! {
    fsm: TripFsm,
    phase_enum: TripPhase,
    edges: [
        (TInit, TripPhase::Init) -> (TBookingFlight, TripPhase::BookingFlight),
        (TBookingFlight, TripPhase::BookingFlight) -> (TFlightBooked, TripPhase::FlightBooked),
        (TBookingFlight, TripPhase::BookingFlight) -> (TCompensating, TripPhase::Compensating),
        (TBookingFlight, TripPhase::BookingFlight) -> (TCompensated, TripPhase::Compensated),
        (TBookingFlight, TripPhase::BookingFlight) -> (TNeedsReconciliation, TripPhase::NeedsReconciliation),
        (TFlightBooked, TripPhase::FlightBooked) -> (THotelBooked, TripPhase::HotelBooked),
        (TFlightBooked, TripPhase::FlightBooked) -> (TCompensating, TripPhase::Compensating),
        (TFlightBooked, TripPhase::FlightBooked) -> (TCompensated, TripPhase::Compensated),
        (TFlightBooked, TripPhase::FlightBooked) -> (TNeedsReconciliation, TripPhase::NeedsReconciliation),
        (THotelBooked, TripPhase::HotelBooked) -> (TConfirmed, TripPhase::Confirmed),
        (THotelBooked, TripPhase::HotelBooked) -> (TCompensating, TripPhase::Compensating),
        (THotelBooked, TripPhase::HotelBooked) -> (TCompensated, TripPhase::Compensated),
        (THotelBooked, TripPhase::HotelBooked) -> (TNeedsReconciliation, TripPhase::NeedsReconciliation),
        (TCompensating, TripPhase::Compensating) -> (TCompensating, TripPhase::Compensating),
        (TCompensating, TripPhase::Compensating) -> (TCompensated, TripPhase::Compensated),
        (TCompensating, TripPhase::Compensating) -> (TNeedsReconciliation, TripPhase::NeedsReconciliation),
    ]
}

#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum TripComp {
    CancelFlight { trip_id: String },
    CancelHotel { trip_id: String },
    CancelCar { trip_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TripState {
    phase: TripPhase,
    trip_id: String,
    flight_booked: bool,
    hotel_booked: bool,
    car_reserved: bool,
    rollback: Option<SagaRollbackState<TripComp>>,
    reconciliation_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum TripEvent {
    Start {
        trip_id: String,
    },
    FlightOk,
    HotelOk,
    CarOk,
    BeginRollback {
        plan: SagaRollbackState<TripComp>,
    },
    CompensationSucceeded {
        compensation_key: String,
    },
    CompensationFailed {
        compensation_key: String,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum TripEffect {
    BookFlight {
        trip_id: String,
    },
    BookHotel {
        trip_id: String,
    },
    ReserveCar {
        trip_id: String,
    },
    Compensate {
        origin_effect_key: String,
        compensation_key: String,
        action: TripComp,
    },
}

struct TripWorkflow;

fn make_trip_plan(
    insp: &RollbackInspection,
    max_attempts: u32,
) -> Result<SagaRollbackState<TripComp>, KernelError> {
    build_saga_rollback_state(insp, max_attempts, |origin| {
        let eff: TripEffect = serde_json::from_str(&origin.effect_json)
            .map_err(|e| KernelError::TamperDetected(e.to_string()))?;
        let c = match eff {
            TripEffect::BookFlight { trip_id } => Some(TripComp::CancelFlight { trip_id }),
            TripEffect::BookHotel { trip_id } => Some(TripComp::CancelHotel { trip_id }),
            TripEffect::ReserveCar { trip_id } => Some(TripComp::CancelCar { trip_id }),
            TripEffect::Compensate { .. } => None,
        };
        Ok(c)
    })
}

fn apply_dec(
    mut next: TripState,
    dec: SagaStepDecision<TripComp>,
) -> Result<StepOutput<TripState, TripEffect>, TransitionError> {
    match dec {
        SagaStepDecision::EmitCompensation(act) => {
            next.phase = TripPhase::Compensating;
            Ok(StepOutput::new(
                next,
                vec![TripEffect::Compensate {
                    origin_effect_key: act.origin_effect_key,
                    compensation_key: act.compensation_key,
                    action: act.payload,
                }],
            ))
        }
        SagaStepDecision::AllCompensated => {
            next.phase = TripPhase::Compensated;
            Ok(StepOutput::new(next, vec![]))
        }
        SagaStepDecision::NeedsReconciliation { reason } => {
            next.phase = TripPhase::NeedsReconciliation;
            next.reconciliation_reason = Some(reason);
            Ok(StepOutput::new(next, vec![]))
        }
    }
}

impl Workflow for TripWorkflow {
    type Phase = TripPhase;
    type State = TripState;
    type Event = TripEvent;
    type Effect = TripEffect;

    fn name(&self) -> &'static str {
        "trip-saga-test"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        TripState {
            phase: TripPhase::Init,
            trip_id: String::new(),
            flight_booked: false,
            hotel_booked: false,
            car_reserved: false,
            rollback: None,
            reconciliation_reason: None,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        TripFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        matches!(
            phase,
            TripPhase::Confirmed | TripPhase::Compensated | TripPhase::NeedsReconciliation
        )
    }
    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut next = state.clone();
        match (state.phase, event) {
            (TripPhase::Init, TripEvent::Start { trip_id }) => {
                next.phase = TripPhase::BookingFlight;
                next.trip_id = trip_id.clone();
                Ok(StepOutput::new(
                    next,
                    vec![TripEffect::BookFlight {
                        trip_id: trip_id.clone(),
                    }],
                ))
            }
            (TripPhase::BookingFlight, TripEvent::FlightOk) => {
                next.phase = TripPhase::FlightBooked;
                next.flight_booked = true;
                let tid = next.trip_id.clone();
                Ok(StepOutput::new(
                    next,
                    vec![TripEffect::BookHotel { trip_id: tid }],
                ))
            }
            (TripPhase::FlightBooked, TripEvent::HotelOk) => {
                next.phase = TripPhase::HotelBooked;
                next.hotel_booked = true;
                let tid = next.trip_id.clone();
                Ok(StepOutput::new(
                    next,
                    vec![TripEffect::ReserveCar { trip_id: tid }],
                ))
            }
            (TripPhase::HotelBooked, TripEvent::CarOk) => {
                next.phase = TripPhase::Confirmed;
                next.car_reserved = true;
                Ok(StepOutput::new(next, vec![]))
            }
            (
                TripPhase::BookingFlight | TripPhase::FlightBooked | TripPhase::HotelBooked,
                TripEvent::BeginRollback { plan },
            ) => {
                let mut rb = plan.clone();
                let dec = step_saga_rollback(&mut rb, &SagaRollbackEvent::Started)?;
                next.rollback = Some(rb);
                apply_dec(next, dec)
            }
            (TripPhase::Compensating, TripEvent::CompensationSucceeded { compensation_key }) => {
                let Some(mut rb) = next.rollback.take() else {
                    return Err(TransitionError::Rejected {
                        phase: "Compensating".into(),
                        reason: "missing rollback".into(),
                    });
                };
                let head_payload = rb
                    .pending_lifo
                    .first()
                    .filter(|h| h.compensation_key == *compensation_key)
                    .map(|h| h.payload.clone());
                let dec = step_saga_rollback(
                    &mut rb,
                    &SagaRollbackEvent::CompensationSucceeded {
                        compensation_key: compensation_key.clone(),
                    },
                )?;
                if let Some(p) = head_payload {
                    match p {
                        TripComp::CancelFlight { .. } => next.flight_booked = false,
                        TripComp::CancelHotel { .. } => next.hotel_booked = false,
                        TripComp::CancelCar { .. } => next.car_reserved = false,
                    }
                }
                next.rollback = Some(rb);
                apply_dec(next, dec)
            }
            (
                TripPhase::Compensating,
                TripEvent::CompensationFailed {
                    compensation_key,
                    reason,
                },
            ) => {
                let Some(mut rb) = next.rollback.take() else {
                    return Err(TransitionError::Rejected {
                        phase: "Compensating".into(),
                        reason: "missing rollback".into(),
                    });
                };
                let dec = step_saga_rollback(
                    &mut rb,
                    &SagaRollbackEvent::CompensationFailed {
                        compensation_key: compensation_key.clone(),
                        reason: reason.clone(),
                    },
                )?;
                next.rollback = Some(rb);
                apply_dec(next, dec)
            }
            (
                TripPhase::Compensating,
                TripEvent::FlightOk | TripEvent::HotelOk | TripEvent::CarOk,
            ) => Ok(StepOutput::new(next, vec![])),
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().into(),
                reason: format!("invalid {ev:?} in {phase:?}"),
            }),
        }
    }
    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.phase == TripPhase::Confirmed
            && !(state.flight_booked && state.hotel_booked && state.car_reserved)
        {
            return Err("Confirmed requires all 3 bookings".into());
        }
        if state.phase == TripPhase::Compensated
            && (state.flight_booked || state.hotel_booked || state.car_reserved)
        {
            return Err("Compensated must unwind all bookings".into());
        }
        Ok(())
    }
}

#[derive(Default)]
struct ExternalLedger {
    /// Records every external compensation call in order: (action_name, compensation_key).
    calls: Vec<(String, String)>,
    /// Deduplicated keys executed externally (simulating provider idempotency store).
    provider_dedup: HashSet<String>,
    /// Count of duplicate external executions for the same compensation_key if provider didn't dedupe.
    raw_call_counts: HashMap<String, usize>,
    /// Remaining transient failures per action name ("CancelHotel", "CancelFlight", ...).
    fail_budget: HashMap<String, usize>,
}

struct MockProvider {
    ledger: Arc<Mutex<ExternalLedger>>,
}
impl CompensationProvider<TripComp> for MockProvider {
    fn compensate(&mut self, action: &TripComp, key: &str) -> Result<String, String> {
        let label = match action {
            TripComp::CancelFlight { .. } => "CancelFlight",
            TripComp::CancelHotel { .. } => "CancelHotel",
            TripComp::CancelCar { .. } => "CancelCar",
        };
        let mut guard = self.ledger.lock().unwrap();
        if let Some(rem) = guard.fail_budget.get_mut(label)
            && *rem > 0
        {
            *rem -= 1;
            return Err(format!("provider error cancelling {label}"));
        }
        guard.calls.push((label.to_string(), key.to_string()));
        *guard.raw_call_counts.entry(key.to_string()).or_insert(0) += 1;
        guard.provider_dedup.insert(key.to_string());
        Ok(format!("cancelled {label}"))
    }
}

struct TripExec<'a> {
    j: &'a Journal,
    run_id: String,
    branch_id: String,
    fail_car: bool,
    sibling_policy: SiblingClaimPolicy,
    ledger: Arc<Mutex<ExternalLedger>>,
    now_ms: u64,
}
impl EffectExecutor<TripWorkflow> for TripExec<'_> {
    fn execute(
        &mut self,
        eff: &TripEffect,
        _key: &str,
    ) -> Result<EffectOutcome<TripEvent>, String> {
        let u = BudgetUsage {
            cost_micro_usd: 10,
            input_tokens: 1,
            output_tokens: 1,
            wall_clock_ms: 2,
        };
        match eff {
            TripEffect::BookFlight { .. } => Ok(EffectOutcome {
                event: TripEvent::FlightOk,
                usage: u,
            }),
            TripEffect::BookHotel { .. } => Ok(EffectOutcome {
                event: TripEvent::HotelOk,
                usage: u,
            }),
            TripEffect::ReserveCar { .. } => {
                if self.fail_car {
                    Err("car provider rejected".into())
                } else {
                    Ok(EffectOutcome {
                        event: TripEvent::CarOk,
                        usage: u,
                    })
                }
            }
            TripEffect::Compensate {
                origin_effect_key,
                compensation_key,
                action,
            } => {
                let mut prov = MockProvider {
                    ledger: self.ledger.clone(),
                };
                let mut exec = IdempotentCompensationExecutor::new(self.j, &mut prov)
                    .with_sibling_policy(self.sibling_policy);
                let tip = self
                    .j
                    .resolve_history(&self.run_id, &self.branch_id, None)
                    .ok()
                    .and_then(|h| h.last().map(|e| e.seq))
                    .unwrap_or(0);
                let res = exec.execute_compensation(
                    &self.run_id,
                    &self.branch_id,
                    tip,
                    origin_effect_key,
                    action,
                    self.now_ms,
                );
                let ev = match res {
                    Ok(
                        CompensationOutcome::Executed { .. }
                        | CompensationOutcome::AlreadyCompletedSameBranch { .. }
                        | CompensationOutcome::AlreadyCompensatedBySibling { .. },
                    ) => TripEvent::CompensationSucceeded {
                        compensation_key: compensation_key.clone(),
                    },
                    Err(reason) => TripEvent::CompensationFailed {
                        compensation_key: compensation_key.clone(),
                        reason,
                    },
                };
                Ok(EffectOutcome {
                    event: ev,
                    usage: u,
                })
            }
        }
    }
}

struct OnceCrashHook {
    target: CrashPoint,
    fired: bool,
}
impl CrashHook for OnceCrashHook {
    fn on_point(&mut self, pt: CrashPoint) -> bool {
        if !self.fired && pt == self.target {
            self.fired = true;
            return true;
        }
        false
    }
}

#[test]
fn lifo_saga_rollback_freezes_active_completed_unapplied_and_verifies_hash_chain() {
    assert!(validate_graph(&TripWorkflow).is_ok());

    let dir = TempDir::new().unwrap();
    let db = dir.path().join("saga.sqlite");
    let j = Journal::open(&db).unwrap();
    let clock = VirtualClock::new(1_000);
    let ledger = Arc::new(Mutex::new(ExternalLedger::default()));

    // 1. Run forward until ReserveCar fails -> branch main halts with BookFlight & BookHotel completed.
    j.create_run(&TripWorkflow, "trip-1", BudgetLimit::UNLIMITED, 4, 1_000)
        .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "trip-1".into(),
            branch_id: "main".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_010,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock);
        let s = runner
            .start_with_event(
                "trip-1",
                "main",
                &TripEvent::Start {
                    trip_id: "T1".into(),
                },
                BudgetUsage::ZERO,
            )
            .unwrap();
        assert_eq!(s.status, BranchStatus::HaltedError);
        assert_eq!(s.final_state.phase, TripPhase::HotelBooked);
    }

    // 2. fork_for_rollback leaves halted main immutable and drives rollback strictly LIFO!
    let (_rb_br, insp, _) = j
        .fork_for_rollback(
            &TripWorkflow,
            "trip-1",
            "main",
            "rb-main",
            false,
            2_000,
            |i| {
                Ok(TripEvent::BeginRollback {
                    plan: make_trip_plan(i, 3)?,
                })
            },
        )
        .unwrap();
    assert_eq!(insp.completed_origins.len(), 2);
    assert!(insp.ambiguous_origins.is_empty());

    // Attempting a second BeginRollback while in Compensating MUST be rejected!
    let dup_rb = j.append_step(
        &TripWorkflow,
        "trip-1",
        "rb-main",
        &TripEvent::BeginRollback {
            plan: make_trip_plan(&insp, 3).unwrap(),
        },
        BudgetUsage::ZERO,
        2_001,
    );
    assert!(matches!(dup_rb, Err(KernelError::Transition(_))));

    {
        let mut exec = TripExec {
            j: &j,
            run_id: "trip-1".into(),
            branch_id: "rb-main".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 2_010,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock);
        let summary = runner.drive_branch("trip-1", "rb-main").unwrap();
        assert_eq!(summary.status, BranchStatus::Completed);
        assert_eq!(summary.final_state.phase, TripPhase::Compensated);
        assert!(!summary.final_state.flight_booked);
        assert!(!summary.final_state.hotel_booked);
    }

    // Verify strict LIFO order: CancelHotel MUST precede CancelFlight!
    {
        let guard = ledger.lock().unwrap();
        let labels: Vec<&str> = guard.calls.iter().map(|(l, _)| l.as_str()).collect();
        assert_eq!(labels, vec!["CancelHotel", "CancelFlight"]);
    }

    // Both FullAudit and FromLatestSnapshot pass with matching tip_hash!
    let full = replay_branch(
        &j,
        &TripWorkflow,
        "trip-1",
        "rb-main",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap();
    let snap = replay_branch(
        &j,
        &TripWorkflow,
        "trip-1",
        "rb-main",
        None,
        ReplayMode::FromLatestSnapshot,
    )
    .unwrap();
    assert_eq!(full.final_phase, "Compensated");
    assert_eq!(full.tip_hash, snap.tip_hash);

    // Completed branch MUST refuse further rollback!
    let comp_err = j.begin_saga_rollback(&TripWorkflow, "trip-1", "rb-main", false, 3_000, |i| {
        Ok(TripEvent::BeginRollback {
            plan: make_trip_plan(i, 3)?,
        })
    });
    assert!(matches!(comp_err, Err(KernelError::InvalidInput(_))));

    // Tampering ANY compensation journal entry fails FullAudit with TamperDetected!
    drop(j);
    {
        let raw = Connection::open(&db).unwrap();
        raw.execute(
            "UPDATE journal_entries SET phase = 'Confirmed' WHERE run_id = 'trip-1' AND branch_id = 'rb-main' AND seq = (SELECT MAX(seq) FROM journal_entries WHERE run_id='trip-1' AND branch_id='rb-main')",
            [],
        )
        .unwrap();
    }
    let j_tamp = Journal::open(&db).unwrap();
    assert!(matches!(
        replay_branch(
            &j_tamp,
            &TripWorkflow,
            "trip-1",
            "rb-main",
            None,
            ReplayMode::FullAudit
        ),
        Err(KernelError::TamperDetected(_))
    ));

    // 3. Active branch rollback: cancels pending forward effect AND marks completed-but-unapplied applied!
    let j2 = Journal::open_in_memory().unwrap();
    j2.create_run(
        &TripWorkflow,
        "trip-active",
        BudgetLimit::UNLIMITED,
        4,
        1_000,
    )
    .unwrap();
    let ledger2 = Arc::new(Mutex::new(ExternalLedger::default()));
    {
        let mut exec = TripExec {
            j: &j2,
            run_id: "trip-active".into(),
            branch_id: "main".into(),
            fail_car: false,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger2.clone(),
            now_ms: 1_010,
        };
        let mut hook = OnceCrashHook {
            target: CrashPoint::PostTx3PreFold,
            fired: false,
        };
        let mut runner = Runner::new(&j2, &TripWorkflow, &mut exec, &clock).with_hook(&mut hook);
        let s = runner
            .start_with_event(
                "trip-active",
                "main",
                &TripEvent::Start {
                    trip_id: "T-ACT".into(),
                },
                BudgetUsage::ZERO,
            )
            .unwrap();
        assert_eq!(s.status, BranchStatus::Active);
        assert_eq!(s.tip_seq, 1);
    }
    // Effect 0 (BookFlight) is now status='completed', applied_seq=NULL!
    let fx_before = j2.list_effects("trip-active", "main").unwrap();
    assert_eq!(fx_before[0].status, EffectStatus::Completed);
    assert!(fx_before[0].applied_seq.is_none());

    let (insp2, _) = j2
        .begin_saga_rollback(&TripWorkflow, "trip-active", "main", false, 1_500, |i| {
            Ok(TripEvent::BeginRollback {
                plan: make_trip_plan(i, 3)?,
            })
        })
        .unwrap();
    assert_eq!(insp2.completed_origins.len(), 1);
    // BookFlight MUST now have applied_seq = Some(2) so Runner never re-folds FlightOk!
    let fx_after = j2.list_effects("trip-active", "main").unwrap();
    assert_eq!(fx_after[0].applied_seq, Some(2));

    let mut exec2 = TripExec {
        j: &j2,
        run_id: "trip-active".into(),
        branch_id: "main".into(),
        fail_car: false,
        sibling_policy: SiblingClaimPolicy::FailClosed,
        ledger: ledger2.clone(),
        now_ms: 1_510,
    };
    let mut runner2 = Runner::new(&j2, &TripWorkflow, &mut exec2, &clock);
    let fin = runner2.drive_branch("trip-active", "main").unwrap();
    assert_eq!(fin.status, BranchStatus::Completed);
    assert_eq!(fin.final_state.phase, TripPhase::Compensated);
    assert_eq!(ledger2.lock().unwrap().calls.len(), 1);
    assert_eq!(ledger2.lock().unwrap().calls[0].0, "CancelFlight");
}

#[test]
fn global_fork_deduplication_sibling_journal_proof_and_ancestor_boundary_qualification() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("fork_dedupe.sqlite");
    let j = Journal::open(&db).unwrap();
    let clock = VirtualClock::new(1_000);
    let ledger = Arc::new(Mutex::new(ExternalLedger::default()));

    // Build parent branch main: BookFlight applied at seq 2, BookHotel applied at seq 3, ReserveCar fails.
    j.create_run(&TripWorkflow, "r-fork", BudgetLimit::UNLIMITED, 4, 1_000)
        .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-fork".into(),
            branch_id: "main".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_010,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock);
        let s = runner
            .start_with_event(
                "r-fork",
                "main",
                &TripEvent::Start {
                    trip_id: "TF".into(),
                },
                BudgetUsage::ZERO,
            )
            .unwrap();
        assert_eq!(s.status, BranchStatus::HaltedError);
    }

    // Fork fork-a and fork-b at seq 2 (right after BookFlight applied at seq 2, BEFORE BookHotel applied at seq 3!).
    j.fork_branch(
        "r-fork",
        "main",
        2,
        "fork-a",
        ForkMode::CleanEventFork,
        2_000,
    )
    .unwrap();
    j.fork_branch(
        "r-fork",
        "main",
        2,
        "fork-b",
        ForkMode::CleanEventFork,
        2_001,
    )
    .unwrap();
    j.fork_branch(
        "r-fork",
        "main",
        2,
        "fork-c",
        ForkMode::CleanEventFork,
        2_002,
    )
    .unwrap();

    // Ancestor boundary qualification: BookHotel (applied_seq = 3 > fork_seq = 2) MUST BE EXCLUDED!
    let insp_a = j
        .inspect_rollback_origins("r-fork", "fork-a", true)
        .unwrap();
    let insp_b = j
        .inspect_rollback_origins("r-fork", "fork-b", true)
        .unwrap();
    assert_eq!(
        insp_a.completed_origins.len(),
        1,
        "only BookFlight (applied_seq <= 2) may be included"
    );
    assert_eq!(
        insp_a.completed_origins[0].origin_effect_key,
        insp_b.completed_origins[0].origin_effect_key
    );

    // Branch-independent compensation_idempotency_key MUST be byte-identical across sibling forks!
    let plan_a = make_trip_plan(&insp_a, 1).unwrap();
    let plan_b = make_trip_plan(&insp_b, 1).unwrap();
    assert_eq!(
        plan_a.pending_lifo[0].compensation_key,
        plan_b.pending_lifo[0].compensation_key
    );
    let expected_key = compensation_idempotency_key(
        &insp_a.completed_origins[0].origin_effect_key,
        &TripComp::CancelFlight {
            trip_id: "TF".into(),
        },
    )
    .unwrap();
    assert_eq!(plan_a.pending_lifo[0].compensation_key, expected_key);

    // fork-a rolls back and compensates BookFlight cleanly (1 external call).
    j.begin_saga_rollback(&TripWorkflow, "r-fork", "fork-a", true, 2_100, |i| {
        Ok(TripEvent::BeginRollback {
            plan: make_trip_plan(i, 1)?,
        })
    })
    .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-fork".into(),
            branch_id: "fork-a".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 2_110,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock);
        let s = runner.drive_branch("r-fork", "fork-a").unwrap();
        assert_eq!(s.final_state.phase, TripPhase::Compensated);
    }
    assert_eq!(ledger.lock().unwrap().calls.len(), 1);

    // fork-b attempts rollback under default FailClosed: MUST NOT re-call provider, ends in NeedsReconciliation!
    j.begin_saga_rollback(&TripWorkflow, "r-fork", "fork-b", true, 2_200, |i| {
        Ok(TripEvent::BeginRollback {
            plan: make_trip_plan(i, 1)?,
        })
    })
    .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-fork".into(),
            branch_id: "fork-b".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 2_210,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock);
        let s = runner.drive_branch("r-fork", "fork-b").unwrap();
        assert_eq!(s.final_state.phase, TripPhase::NeedsReconciliation);
    }
    assert_eq!(
        ledger.lock().unwrap().calls.len(),
        1,
        "zero duplicate cancellations allowed"
    );

    // fork-c under opt-in AcceptSiblingCompleted: confirms fork-a's verified journal and advances with 0 duplicate calls!
    j.begin_saga_rollback(&TripWorkflow, "r-fork", "fork-c", true, 2_300, |i| {
        Ok(TripEvent::BeginRollback {
            plan: make_trip_plan(i, 1)?,
        })
    })
    .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-fork".into(),
            branch_id: "fork-c".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::AcceptSiblingCompleted,
            ledger: ledger.clone(),
            now_ms: 2_310,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock);
        let s = runner.drive_branch("r-fork", "fork-c").unwrap();
        assert_eq!(s.final_state.phase, TripPhase::Compensated);
    }
    assert_eq!(
        ledger.lock().unwrap().calls.len(),
        1,
        "AcceptSiblingCompleted must NOT invoke provider a second time"
    );

    // Forged compensation_claims row pointing to a sibling whose journal lacks CompensationSucceeded MUST fail closed!
    j.fork_branch(
        "r-fork",
        "main",
        2,
        "fork-forged",
        ForkMode::CleanEventFork,
        2_400,
    )
    .unwrap();
    {
        let raw = Connection::open(&db).unwrap();
        // Point claim at 'fork-b' which failed (never journaled CompensationSucceeded)!
        raw.execute(
            "UPDATE compensation_claims SET claimed_by_branch = 'fork-b', status = 'completed' WHERE compensation_key = ?1",
            [&expected_key],
        )
        .unwrap();
    }
    let mut prov = MockProvider {
        ledger: ledger.clone(),
    };
    let mut direct = IdempotentCompensationExecutor::new(&j, &mut prov)
        .with_sibling_policy(SiblingClaimPolicy::AcceptSiblingCompleted);
    let err = direct
        .execute_compensation(
            "r-fork",
            "fork-forged",
            3,
            &insp_a.completed_origins[0].origin_effect_key,
            &TripComp::CancelFlight {
                trip_id: "TF".into(),
            },
            2_410,
        )
        .unwrap_err();
    assert!(
        err.contains("lacks verified journal proof"),
        "expected unverified sibling claim rejection, got: {err}"
    );
    assert_eq!(ledger.lock().unwrap().calls.len(), 1);
}

#[test]
fn in_doubt_dispatched_halts_to_needs_reconciliation_and_halted_budget_refused() {
    let j = Journal::open_in_memory().unwrap();
    let clock = VirtualClock::new(1_000);
    let ledger = Arc::new(Mutex::new(ExternalLedger::default()));

    // 1. Crash right after Tx2 (BookFlight marked Dispatched, unknown outcome!), then halt ambiguous!
    j.create_run(&TripWorkflow, "r-amb", BudgetLimit::UNLIMITED, 4, 1_000)
        .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-amb".into(),
            branch_id: "main".into(),
            fail_car: false,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_010,
        };
        let mut hook = OnceCrashHook {
            target: CrashPoint::PostTx2PreEffect,
            fired: false,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock).with_hook(&mut hook);
        let _ = runner.start_with_event(
            "r-amb",
            "main",
            &TripEvent::Start {
                trip_id: "AMB".into(),
            },
            BudgetUsage::ZERO,
        );
    }
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-amb".into(),
            branch_id: "main".into(),
            fail_car: false,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_020,
        };
        let mut runner = Runner::new(&j, &TripWorkflow, &mut exec, &clock)
            .with_recovery_policy(EffectRecoveryPolicy::FailOnAmbiguousDispatch);
        let s = runner.drive_branch("r-amb", "main").unwrap();
        assert_eq!(s.status, BranchStatus::HaltedAmbiguous);
    }

    // fork_for_rollback MUST transition IMMEDIATELY to NeedsReconciliation with 0 blind compensations!
    let (_br, insp, out) = j
        .fork_for_rollback(
            &TripWorkflow,
            "r-amb",
            "main",
            "rb-amb",
            false,
            1_100,
            |i| {
                Ok(TripEvent::BeginRollback {
                    plan: make_trip_plan(i, 3)?,
                })
            },
        )
        .unwrap();
    assert_eq!(insp.ambiguous_origins.len(), 1);
    assert_eq!(out.state.phase, TripPhase::NeedsReconciliation);
    assert!(out.effects.is_empty());
    assert_eq!(
        j.get_branch("r-amb", "main").unwrap().status,
        BranchStatus::HaltedAmbiguous
    );
    assert_eq!(ledger.lock().unwrap().calls.len(), 0);
    let rep = replay_branch(
        &j,
        &TripWorkflow,
        "r-amb",
        "rb-amb",
        None,
        ReplayMode::FullAudit,
    )
    .unwrap();
    assert_eq!(rep.final_phase, "NeedsReconciliation");

    // 2. HaltedBudget branch MUST be refused cleanly by fork_for_rollback!
    let tight = BudgetLimit {
        max_cost_micro_usd: Some(5),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    j.create_run(&TripWorkflow, "r-bud", tight, 4, 2_000)
        .unwrap();
    j.append_step(
        &TripWorkflow,
        "r-bud",
        "main",
        &TripEvent::Start {
            trip_id: "BUD".into(),
        },
        BudgetUsage {
            cost_micro_usd: 10,
            ..BudgetUsage::ZERO
        },
        2_001,
    )
    .unwrap();
    assert_eq!(
        j.get_branch("r-bud", "main").unwrap().status,
        BranchStatus::HaltedBudget
    );
    let bud_err = j.fork_for_rollback(
        &TripWorkflow,
        "r-bud",
        "main",
        "rb-bud",
        false,
        2_100,
        |i| {
            Ok(TripEvent::BeginRollback {
                plan: make_trip_plan(i, 3)?,
            })
        },
    );
    assert!(matches!(bud_err, Err(KernelError::InvalidInput(_))));
}

#[test]
fn bounded_retries_strict_lifo_halt_and_runner_crash_recovery_during_compensation() {
    let clock = VirtualClock::new(1_000);

    // 1. Persistently failing CancelHotel exhausts max_attempts=3 and NEVER advances to CancelFlight!
    {
        let j = Journal::open_in_memory().unwrap();
        let ledger = Arc::new(Mutex::new(ExternalLedger::default()));
        ledger
            .lock()
            .unwrap()
            .fail_budget
            .insert("CancelHotel".into(), 10);

        j.create_run(&TripWorkflow, "r-fail", BudgetLimit::UNLIMITED, 4, 1_000)
            .unwrap();
        let mut exec = TripExec {
            j: &j,
            run_id: "r-fail".into(),
            branch_id: "main".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_010,
        };
        Runner::new(&j, &TripWorkflow, &mut exec, &clock)
            .start_with_event(
                "r-fail",
                "main",
                &TripEvent::Start {
                    trip_id: "FAIL".into(),
                },
                BudgetUsage::ZERO,
            )
            .unwrap();
        j.fork_for_rollback(&TripWorkflow, "r-fail", "main", "rb", false, 1_100, |i| {
            Ok(TripEvent::BeginRollback {
                plan: make_trip_plan(i, 3)?,
            })
        })
        .unwrap();
        let mut exec_rb = TripExec {
            j: &j,
            run_id: "r-fail".into(),
            branch_id: "rb".into(),
            fail_car: true,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_110,
        };
        let summary = Runner::new(&j, &TripWorkflow, &mut exec_rb, &clock)
            .drive_branch("r-fail", "rb")
            .unwrap();
        assert_eq!(summary.final_state.phase, TripPhase::NeedsReconciliation);
        let fa = summary.final_state.rollback.unwrap().failed_action.unwrap();
        assert_eq!(fa.attempts, 3);
        // CancelFlight MUST NEVER have been called while CancelHotel remained unresolved!
        assert!(ledger.lock().unwrap().calls.is_empty());
        // Verified via FullAudit!
        let rep = replay_branch(
            &j,
            &TripWorkflow,
            "r-fail",
            "rb",
            None,
            ReplayMode::FullAudit,
        )
        .unwrap();
        assert_eq!(rep.final_phase, "NeedsReconciliation");
    }

    // 2. Crash recovery across ALL Runner cutpoints during compensation -> 0 duplicate external cancellations!
    for cut in [
        CrashPoint::PostTx1PreDispatch,
        CrashPoint::PostTx2PreEffect,
        CrashPoint::PostTx3PreFold,
        CrashPoint::PostTx4,
    ] {
        let j = Journal::open_in_memory().unwrap();
        let ledger = Arc::new(Mutex::new(ExternalLedger::default()));
        j.create_run(&TripWorkflow, "r-crash", BudgetLimit::UNLIMITED, 4, 1_000)
            .unwrap();
        {
            let mut exec = TripExec {
                j: &j,
                run_id: "r-crash".into(),
                branch_id: "main".into(),
                fail_car: true,
                sibling_policy: SiblingClaimPolicy::FailClosed,
                ledger: ledger.clone(),
                now_ms: 1_010,
            };
            Runner::new(&j, &TripWorkflow, &mut exec, &clock)
                .start_with_event(
                    "r-crash",
                    "main",
                    &TripEvent::Start {
                        trip_id: "CR".into(),
                    },
                    BudgetUsage::ZERO,
                )
                .unwrap();
        }
        j.fork_for_rollback(&TripWorkflow, "r-crash", "main", "rb", false, 1_100, |i| {
            Ok(TripEvent::BeginRollback {
                plan: make_trip_plan(i, 3)?,
            })
        })
        .unwrap();

        // First drive crashes at cutpoint; second drive resumes cleanly.
        {
            let mut exec = TripExec {
                j: &j,
                run_id: "r-crash".into(),
                branch_id: "rb".into(),
                fail_car: true,
                sibling_policy: SiblingClaimPolicy::FailClosed,
                ledger: ledger.clone(),
                now_ms: 1_110,
            };
            let mut hook = OnceCrashHook {
                target: cut,
                fired: false,
            };
            let _ = Runner::new(&j, &TripWorkflow, &mut exec, &clock)
                .with_hook(&mut hook)
                .drive_branch("r-crash", "rb")
                .unwrap();
        }
        {
            let mut exec = TripExec {
                j: &j,
                run_id: "r-crash".into(),
                branch_id: "rb".into(),
                fail_car: true,
                sibling_policy: SiblingClaimPolicy::FailClosed,
                ledger: ledger.clone(),
                now_ms: 1_120,
            };
            let s = Runner::new(&j, &TripWorkflow, &mut exec, &clock)
                .drive_branch("r-crash", "rb")
                .unwrap();
            assert_eq!(s.status, BranchStatus::Completed);
            assert_eq!(s.final_state.phase, TripPhase::Compensated);
        }
        // Assert EVERY compensation key was executed AT MOST ONCE externally (0 duplicate cancellations)!
        let guard = ledger.lock().unwrap();
        assert_eq!(guard.provider_dedup.len(), 2, "cutpoint {cut:?}");
        for (ck, cnt) in &guard.raw_call_counts {
            assert_eq!(
                *cnt, 1,
                "duplicate external call for {ck} at cutpoint {cut:?}"
            );
        }
        let rep = replay_branch(
            &j,
            &TripWorkflow,
            "r-crash",
            "rb",
            None,
            ReplayMode::FullAudit,
        )
        .unwrap();
        assert_eq!(rep.final_phase, "Compensated");
    }
}

#[test]
fn fork_for_rollback_refuses_active_branch_until_frozen() {
    let j = Journal::open_in_memory().unwrap();
    let clock = VirtualClock::new(1_000);
    let ledger = Arc::new(Mutex::new(ExternalLedger::default()));

    j.create_run(
        &TripWorkflow,
        "r-active-guard",
        BudgetLimit::UNLIMITED,
        4,
        1_000,
    )
    .unwrap();
    // Drive BookFlight to completion and leave BookHotel pending on Active main branch.
    j.append_step(
        &TripWorkflow,
        "r-active-guard",
        "main",
        &TripEvent::Start {
            trip_id: "T-GUARD".into(),
        },
        BudgetUsage::ZERO,
        1_001,
    )
    .unwrap();
    {
        let mut exec = TripExec {
            j: &j,
            run_id: "r-active-guard".into(),
            branch_id: "main".into(),
            fail_car: false,
            sibling_policy: SiblingClaimPolicy::FailClosed,
            ledger: ledger.clone(),
            now_ms: 1_010,
        };
        let mut hook = OnceCrashHook {
            target: CrashPoint::PostTx4,
            fired: false,
        };
        let s = Runner::new(&j, &TripWorkflow, &mut exec, &clock)
            .with_hook(&mut hook)
            .drive_branch("r-active-guard", "main")
            .unwrap();
        assert_eq!(s.status, BranchStatus::Active);
        assert_eq!(s.tip_seq, 2);
    }

    let fx_before = j.list_effects("r-active-guard", "main").unwrap();
    assert_eq!(fx_before.len(), 2);
    assert_eq!(fx_before[0].status, EffectStatus::Completed);
    assert_eq!(fx_before[1].status, EffectStatus::Pending);

    // fork_for_rollback MUST refuse an Active branch so forward work cannot race rollback.
    let err = j
        .fork_for_rollback(
            &TripWorkflow,
            "r-active-guard",
            "main",
            "rb-unfrozen",
            false,
            1_200,
            |i| {
                Ok(TripEvent::BeginRollback {
                    plan: make_trip_plan(i, 3)?,
                })
            },
        )
        .unwrap_err();
    match &err {
        KernelError::InvalidInput(msg) => {
            assert!(
                msg.contains("active") && msg.contains("begin_saga_rollback"),
                "unexpected error message: {msg}"
            );
        }
        other => panic!("expected InvalidInput for active fork_for_rollback, got {other:?}"),
    }
    // No rollback branch created and source branch + pending effect remain untouched.
    let branches = j.list_branches("r-active-guard").unwrap();
    assert_eq!(branches.len(), 1);
    assert_eq!(branches[0].branch_id, "main");
    assert_eq!(branches[0].status, BranchStatus::Active);
    let fx_still = j.list_effects("r-active-guard", "main").unwrap();
    assert_eq!(fx_still[1].status, EffectStatus::Pending);

    // begin_saga_rollback atomically freezes the Active branch, cancels pending BookHotel,
    // and unwinds BookFlight cleanly.
    let (insp, _) = j
        .begin_saga_rollback(&TripWorkflow, "r-active-guard", "main", false, 1_300, |i| {
            Ok(TripEvent::BeginRollback {
                plan: make_trip_plan(i, 3)?,
            })
        })
        .unwrap();
    assert_eq!(insp.cancelled_pending_count, 1);
    assert_eq!(insp.completed_origins.len(), 1);
    let fx_frozen = j.list_effects("r-active-guard", "main").unwrap();
    assert_eq!(fx_frozen[1].status, EffectStatus::Cancelled);

    let mut exec2 = TripExec {
        j: &j,
        run_id: "r-active-guard".into(),
        branch_id: "main".into(),
        fail_car: false,
        sibling_policy: SiblingClaimPolicy::FailClosed,
        ledger: ledger.clone(),
        now_ms: 1_310,
    };
    let fin = Runner::new(&j, &TripWorkflow, &mut exec2, &clock)
        .drive_branch("r-active-guard", "main")
        .unwrap();
    assert_eq!(fin.status, BranchStatus::Completed);
    assert_eq!(fin.final_state.phase, TripPhase::Compensated);
    let calls: Vec<_> = ledger
        .lock()
        .unwrap()
        .calls
        .iter()
        .map(|(op, _)| op.clone())
        .collect();
    assert_eq!(calls, vec!["CancelFlight"]);
}

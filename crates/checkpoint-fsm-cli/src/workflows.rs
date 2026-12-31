use checkpoint_fsm::{
    BudgetUsage, CompensationProvider, EffectExecutor, EffectOutcome,
    IdempotentCompensationExecutor, Journal, KernelError, PhaseEnum, RollbackInspection,
    SagaRollbackEvent, SagaRollbackState, SagaStepDecision, SiblingClaimPolicy, StepOutput,
    TransitionError, Workflow, build_saga_rollback_state, declare_edges, step_saga_rollback,
};
use serde::{Deserialize, Serialize};

// ============================================================================
// Workflow 1: Agent Code-Fix & Verify Workflow (7 typed phases)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AgentPhase {
    Intake,
    Planning,
    ToolRunning,
    Verifying,
    AwaitingApproval,
    Completed,
    Failed,
}

impl PhaseEnum for AgentPhase {
    const ALL: &'static [Self] = &[
        Self::Intake,
        Self::Planning,
        Self::ToolRunning,
        Self::Verifying,
        Self::AwaitingApproval,
        Self::Completed,
        Self::Failed,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Intake => "Intake",
            Self::Planning => "Planning",
            Self::ToolRunning => "ToolRunning",
            Self::Verifying => "Verifying",
            Self::AwaitingApproval => "AwaitingApproval",
            Self::Completed => "Completed",
            Self::Failed => "Failed",
        }
    }
}

pub struct AgentFsm;
pub struct AIntake;
pub struct APlanning;
pub struct AToolRunning;
pub struct AVerifying;
pub struct AAwaitingApproval;
pub struct ACompleted;
pub struct AFailed;

declare_edges! {
    fsm: AgentFsm,
    phase_enum: AgentPhase,
    edges: [
        (AIntake, AgentPhase::Intake) -> (APlanning, AgentPhase::Planning),
        (APlanning, AgentPhase::Planning) -> (AToolRunning, AgentPhase::ToolRunning),
        (APlanning, AgentPhase::Planning) -> (AFailed, AgentPhase::Failed),
        (AToolRunning, AgentPhase::ToolRunning) -> (AVerifying, AgentPhase::Verifying),
        (AToolRunning, AgentPhase::ToolRunning) -> (APlanning, AgentPhase::Planning),
        (AToolRunning, AgentPhase::ToolRunning) -> (AFailed, AgentPhase::Failed),
        (AVerifying, AgentPhase::Verifying) -> (AAwaitingApproval, AgentPhase::AwaitingApproval),
        (AVerifying, AgentPhase::Verifying) -> (APlanning, AgentPhase::Planning),
        (AVerifying, AgentPhase::Verifying) -> (AFailed, AgentPhase::Failed),
        (AAwaitingApproval, AgentPhase::AwaitingApproval) -> (ACompleted, AgentPhase::Completed),
        (AAwaitingApproval, AgentPhase::AwaitingApproval) -> (APlanning, AgentPhase::Planning),
        (AAwaitingApproval, AgentPhase::AwaitingApproval) -> (AFailed, AgentPhase::Failed),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentState {
    pub phase: AgentPhase,
    pub task: String,
    pub attempts: u64,
    pub max_attempts: u64,
    pub active_plan: Option<String>,
    pub patch_id: Option<String>,
    pub verified: bool,
    pub approved: bool,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum AgentEvent {
    SubmitTask {
        task: String,
    },
    PlanReady {
        plan: String,
        command: String,
    },
    ToolCompleted {
        patch_id: String,
        ok: bool,
        detail: String,
    },
    VerifyResult {
        passed: bool,
        summary: String,
    },
    ApprovalDecision {
        approved: bool,
        reviewer_note: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum AgentEffect {
    LlmPlan { task: String, attempt: u64 },
    RunTool { command: String, attempt: u64 },
    VerifySuite { patch_id: String },
    RequestApproval { patch_id: String },
}

pub struct AgentFixWorkflow;

impl Workflow for AgentFixWorkflow {
    type Phase = AgentPhase;
    type State = AgentState;
    type Event = AgentEvent;
    type Effect = AgentEffect;

    fn name(&self) -> &'static str {
        "agent-fix"
    }

    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }

    fn initial_state(&self) -> Self::State {
        AgentState {
            phase: AgentPhase::Intake,
            task: String::new(),
            attempts: 0,
            max_attempts: 3,
            active_plan: None,
            patch_id: None,
            verified: false,
            approved: false,
            notes: vec![],
        }
    }

    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        AgentFsm::ALLOWED_EDGES
    }

    fn is_terminal(phase: Self::Phase) -> bool {
        matches!(phase, AgentPhase::Completed | AgentPhase::Failed)
    }

    fn estimate_effect(&self, eff: &Self::Effect) -> BudgetUsage {
        match eff {
            AgentEffect::LlmPlan { .. } => BudgetUsage {
                cost_micro_usd: 8_000,
                input_tokens: 1_500,
                output_tokens: 500,
                wall_clock_ms: 40,
            },
            AgentEffect::RunTool { .. } => BudgetUsage {
                cost_micro_usd: 1_000,
                input_tokens: 150,
                output_tokens: 50,
                wall_clock_ms: 15,
            },
            AgentEffect::VerifySuite { .. } => BudgetUsage {
                cost_micro_usd: 500,
                input_tokens: 80,
                output_tokens: 20,
                wall_clock_ms: 25,
            },
            AgentEffect::RequestApproval { .. } => BudgetUsage::ZERO,
        }
    }

    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut next = state.clone();
        match (state.phase, event) {
            (AgentPhase::Intake, AgentEvent::SubmitTask { task }) => {
                next.phase = AgentPhase::Planning;
                next.task = task.clone();
                next.attempts = 1;
                Ok(StepOutput::new(
                    next,
                    vec![AgentEffect::LlmPlan {
                        task: task.clone(),
                        attempt: 1,
                    }],
                ))
            }
            (AgentPhase::Planning, AgentEvent::PlanReady { plan, command }) => {
                next.phase = AgentPhase::ToolRunning;
                next.active_plan = Some(plan.clone());
                next.notes.push(format!("plan: {plan}"));
                let attempt = next.attempts;
                Ok(StepOutput::new(
                    next,
                    vec![AgentEffect::RunTool {
                        command: command.clone(),
                        attempt,
                    }],
                ))
            }
            (
                AgentPhase::ToolRunning,
                AgentEvent::ToolCompleted {
                    patch_id,
                    ok,
                    detail,
                },
            ) => {
                next.notes.push(detail.clone());
                if *ok {
                    next.phase = AgentPhase::Verifying;
                    next.patch_id = Some(patch_id.clone());
                    Ok(StepOutput::new(
                        next,
                        vec![AgentEffect::VerifySuite {
                            patch_id: patch_id.clone(),
                        }],
                    ))
                } else if next.attempts >= next.max_attempts {
                    next.phase = AgentPhase::Failed;
                    Ok(StepOutput::new(next, vec![]))
                } else {
                    next.attempts += 1;
                    next.phase = AgentPhase::Planning;
                    let (task, attempt) = (next.task.clone(), next.attempts);
                    Ok(StepOutput::new(
                        next,
                        vec![AgentEffect::LlmPlan { task, attempt }],
                    ))
                }
            }
            (AgentPhase::Verifying, AgentEvent::VerifyResult { passed, summary }) => {
                next.notes.push(summary.clone());
                if *passed {
                    next.verified = true;
                    next.phase = AgentPhase::AwaitingApproval;
                    let pid = next.patch_id.clone().unwrap_or_default();
                    Ok(StepOutput::new(
                        next,
                        vec![AgentEffect::RequestApproval { patch_id: pid }],
                    ))
                } else if next.attempts >= next.max_attempts {
                    next.phase = AgentPhase::Failed;
                    Ok(StepOutput::new(next, vec![]))
                } else {
                    next.attempts += 1;
                    next.verified = false;
                    next.phase = AgentPhase::Planning;
                    let (task, attempt) = (next.task.clone(), next.attempts);
                    Ok(StepOutput::new(
                        next,
                        vec![AgentEffect::LlmPlan { task, attempt }],
                    ))
                }
            }
            (
                AgentPhase::AwaitingApproval,
                AgentEvent::ApprovalDecision {
                    approved,
                    reviewer_note,
                },
            ) => {
                next.notes.push(reviewer_note.clone());
                if *approved {
                    next.approved = true;
                    next.phase = AgentPhase::Completed;
                    Ok(StepOutput::new(next, vec![]))
                } else if next.attempts >= next.max_attempts {
                    next.phase = AgentPhase::Failed;
                    Ok(StepOutput::new(next, vec![]))
                } else {
                    next.attempts += 1;
                    next.verified = false;
                    next.phase = AgentPhase::Planning;
                    let (task, attempt) = (next.task.clone(), next.attempts);
                    Ok(StepOutput::new(
                        next,
                        vec![AgentEffect::LlmPlan { task, attempt }],
                    ))
                }
            }
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().into(),
                reason: format!("invalid event {ev:?} in phase {phase:?}"),
            }),
        }
    }

    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.attempts > state.max_attempts {
            return Err(format!(
                "attempts {} > max_attempts {}",
                state.attempts, state.max_attempts
            ));
        }
        if state.phase == AgentPhase::AwaitingApproval && !state.verified {
            return Err("AwaitingApproval requires verified == true".into());
        }
        if state.phase == AgentPhase::Completed && !(state.verified && state.approved) {
            return Err("Completed requires verified && approved".into());
        }
        Ok(())
    }
}

pub struct DemoAgentExecutor {
    pub fail_first_verify: bool,
    pub strategy_tag: String,
}

impl EffectExecutor<AgentFixWorkflow> for DemoAgentExecutor {
    fn execute(
        &mut self,
        effect: &AgentEffect,
        _idempotency_key: &str,
    ) -> Result<EffectOutcome<AgentEvent>, String> {
        match effect {
            AgentEffect::LlmPlan { attempt, .. } => Ok(EffectOutcome {
                event: AgentEvent::PlanReady {
                    plan: format!("{}-plan-v{attempt}", self.strategy_tag),
                    command: format!("apply-patch-{}-{attempt}", self.strategy_tag),
                },
                usage: BudgetUsage {
                    cost_micro_usd: 7_200,
                    input_tokens: 1_200,
                    output_tokens: 420,
                    wall_clock_ms: 35,
                },
            }),
            AgentEffect::RunTool { command, attempt } => Ok(EffectOutcome {
                event: AgentEvent::ToolCompleted {
                    patch_id: format!("patch-{}-{attempt}", self.strategy_tag),
                    ok: true,
                    detail: format!("applied {command}"),
                },
                usage: BudgetUsage {
                    cost_micro_usd: 900,
                    input_tokens: 120,
                    output_tokens: 45,
                    wall_clock_ms: 12,
                },
            }),
            AgentEffect::VerifySuite { patch_id } => {
                let passed = !(self.fail_first_verify && patch_id.ends_with("-1"));
                Ok(EffectOutcome {
                    event: AgentEvent::VerifyResult {
                        passed,
                        summary: if passed {
                            format!("{patch_id}: 42/42 tests green")
                        } else {
                            format!("{patch_id}: 1 regression in retry path")
                        },
                    },
                    usage: BudgetUsage {
                        cost_micro_usd: 450,
                        input_tokens: 60,
                        output_tokens: 20,
                        wall_clock_ms: 20,
                    },
                })
            }
            AgentEffect::RequestApproval { patch_id } => Ok(EffectOutcome {
                event: AgentEvent::ApprovalDecision {
                    approved: true,
                    reviewer_note: format!("approved {patch_id}"),
                },
                usage: BudgetUsage {
                    cost_micro_usd: 0,
                    input_tokens: 0,
                    output_tokens: 0,
                    wall_clock_ms: 5,
                },
            }),
        }
    }
}

// ============================================================================
// Workflow 2: Distributed Order-Payment Saga (6 typed phases, compensation)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PaymentPhase {
    Created,
    InventoryReserved,
    PaymentCharged,
    Shipped,
    Compensating,
    Compensated,
}

impl PhaseEnum for PaymentPhase {
    const ALL: &'static [Self] = &[
        Self::Created,
        Self::InventoryReserved,
        Self::PaymentCharged,
        Self::Shipped,
        Self::Compensating,
        Self::Compensated,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Created => "Created",
            Self::InventoryReserved => "InventoryReserved",
            Self::PaymentCharged => "PaymentCharged",
            Self::Shipped => "Shipped",
            Self::Compensating => "Compensating",
            Self::Compensated => "Compensated",
        }
    }
}

pub struct PaymentFsm;
pub struct PCreated;
pub struct PInventoryReserved;
pub struct PPaymentCharged;
pub struct PShipped;
pub struct PCompensating;
pub struct PCompensated;

declare_edges! {
    fsm: PaymentFsm,
    phase_enum: PaymentPhase,
    edges: [
        (PCreated, PaymentPhase::Created) -> (PInventoryReserved, PaymentPhase::InventoryReserved),
        (PInventoryReserved, PaymentPhase::InventoryReserved) -> (PPaymentCharged, PaymentPhase::PaymentCharged),
        (PInventoryReserved, PaymentPhase::InventoryReserved) -> (PCompensating, PaymentPhase::Compensating),
        (PPaymentCharged, PaymentPhase::PaymentCharged) -> (PShipped, PaymentPhase::Shipped),
        (PPaymentCharged, PaymentPhase::PaymentCharged) -> (PCompensating, PaymentPhase::Compensating),
        (PCompensating, PaymentPhase::Compensating) -> (PCompensating, PaymentPhase::Compensating),
        (PCompensating, PaymentPhase::Compensating) -> (PCompensated, PaymentPhase::Compensated),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentState {
    pub phase: PaymentPhase,
    pub order_id: String,
    pub sku: String,
    pub amount_cents: u64,
    pub inventory_reserved: bool,
    pub charged: bool,
    pub charge_receipt: Option<String>,
    pub tracking_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum PaymentEvent {
    PlaceOrder {
        order_id: String,
        sku: String,
        amount_cents: u64,
    },
    ChargeResult {
        ok: bool,
        receipt: Option<String>,
    },
    ShipResult {
        ok: bool,
        tracking_id: Option<String>,
    },
    RefundCompleted,
    InventoryReleased,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum PaymentEffect {
    ChargeCard { order_id: String, amount_cents: u64 },
    DispatchShipment { order_id: String, sku: String },
    RefundCard { order_id: String, amount_cents: u64 },
    ReleaseInventory { order_id: String, sku: String },
}

pub struct PaymentSagaWorkflow;

impl Workflow for PaymentSagaWorkflow {
    type Phase = PaymentPhase;
    type State = PaymentState;
    type Event = PaymentEvent;
    type Effect = PaymentEffect;

    fn name(&self) -> &'static str {
        "payment-saga"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        PaymentState {
            phase: PaymentPhase::Created,
            order_id: String::new(),
            sku: String::new(),
            amount_cents: 0,
            inventory_reserved: false,
            charged: false,
            charge_receipt: None,
            tracking_id: None,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        PaymentFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        matches!(phase, PaymentPhase::Shipped | PaymentPhase::Compensated)
    }

    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut next = state.clone();
        match (state.phase, event) {
            (
                PaymentPhase::Created,
                PaymentEvent::PlaceOrder {
                    order_id,
                    sku,
                    amount_cents,
                },
            ) => {
                next.phase = PaymentPhase::InventoryReserved;
                next.order_id = order_id.clone();
                next.sku = sku.clone();
                next.amount_cents = *amount_cents;
                next.inventory_reserved = true;
                Ok(StepOutput::new(
                    next,
                    vec![PaymentEffect::ChargeCard {
                        order_id: order_id.clone(),
                        amount_cents: *amount_cents,
                    }],
                ))
            }
            (PaymentPhase::InventoryReserved, PaymentEvent::ChargeResult { ok, receipt }) => {
                if *ok {
                    next.phase = PaymentPhase::PaymentCharged;
                    next.charged = true;
                    next.charge_receipt = receipt.clone();
                    let (oid, sku) = (next.order_id.clone(), next.sku.clone());
                    Ok(StepOutput::new(
                        next,
                        vec![PaymentEffect::DispatchShipment { order_id: oid, sku }],
                    ))
                } else {
                    next.phase = PaymentPhase::Compensating;
                    let (oid, sku) = (next.order_id.clone(), next.sku.clone());
                    Ok(StepOutput::new(
                        next,
                        vec![PaymentEffect::ReleaseInventory { order_id: oid, sku }],
                    ))
                }
            }
            (PaymentPhase::PaymentCharged, PaymentEvent::ShipResult { ok, tracking_id }) => {
                if *ok {
                    next.phase = PaymentPhase::Shipped;
                    next.tracking_id = tracking_id.clone();
                    Ok(StepOutput::new(next, vec![]))
                } else {
                    next.phase = PaymentPhase::Compensating;
                    let (oid, amt) = (next.order_id.clone(), next.amount_cents);
                    Ok(StepOutput::new(
                        next,
                        vec![PaymentEffect::RefundCard {
                            order_id: oid,
                            amount_cents: amt,
                        }],
                    ))
                }
            }
            (PaymentPhase::Compensating, PaymentEvent::RefundCompleted) => {
                next.charged = false;
                let (oid, sku) = (next.order_id.clone(), next.sku.clone());
                Ok(StepOutput::new(
                    next,
                    vec![PaymentEffect::ReleaseInventory { order_id: oid, sku }],
                ))
            }
            (PaymentPhase::Compensating, PaymentEvent::InventoryReleased) => {
                next.inventory_reserved = false;
                next.phase = PaymentPhase::Compensated;
                Ok(StepOutput::new(next, vec![]))
            }
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().into(),
                reason: format!("invalid {ev:?} in {phase:?}"),
            }),
        }
    }

    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.charged && !state.inventory_reserved {
            return Err("charged without reserved inventory".into());
        }
        if state.phase == PaymentPhase::Shipped && (!state.charged || state.tracking_id.is_none()) {
            return Err("Shipped requires charged && tracking_id".into());
        }
        if state.phase == PaymentPhase::Compensated && (state.charged || state.inventory_reserved) {
            return Err("Compensated must release charge and inventory".into());
        }
        Ok(())
    }
}

// ============================================================================
// Workflow 3: Multi-Step Travel Booking Saga (forward effects + kernel LIFO rollback)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TravelPhase {
    Init,
    BookingFlight,
    FlightBooked,
    HotelBooked,
    Confirmed,
    Compensating,
    Compensated,
    NeedsReconciliation,
}

impl PhaseEnum for TravelPhase {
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

pub struct TravelFsm;
pub struct TInit;
pub struct TBookingFlight;
pub struct TFlightBooked;
pub struct THotelBooked;
pub struct TConfirmed;
pub struct TCompensating;
pub struct TCompensated;
pub struct TNeedsReconciliation;

declare_edges! {
    fsm: TravelFsm,
    phase_enum: TravelPhase,
    edges: [
        (TInit, TravelPhase::Init) -> (TBookingFlight, TravelPhase::BookingFlight),
        (TBookingFlight, TravelPhase::BookingFlight) -> (TFlightBooked, TravelPhase::FlightBooked),
        (TBookingFlight, TravelPhase::BookingFlight) -> (TCompensating, TravelPhase::Compensating),
        (TBookingFlight, TravelPhase::BookingFlight) -> (TCompensated, TravelPhase::Compensated),
        (TBookingFlight, TravelPhase::BookingFlight) -> (TNeedsReconciliation, TravelPhase::NeedsReconciliation),
        (TFlightBooked, TravelPhase::FlightBooked) -> (THotelBooked, TravelPhase::HotelBooked),
        (TFlightBooked, TravelPhase::FlightBooked) -> (TCompensating, TravelPhase::Compensating),
        (TFlightBooked, TravelPhase::FlightBooked) -> (TCompensated, TravelPhase::Compensated),
        (TFlightBooked, TravelPhase::FlightBooked) -> (TNeedsReconciliation, TravelPhase::NeedsReconciliation),
        (THotelBooked, TravelPhase::HotelBooked) -> (TConfirmed, TravelPhase::Confirmed),
        (THotelBooked, TravelPhase::HotelBooked) -> (TCompensating, TravelPhase::Compensating),
        (THotelBooked, TravelPhase::HotelBooked) -> (TCompensated, TravelPhase::Compensated),
        (THotelBooked, TravelPhase::HotelBooked) -> (TNeedsReconciliation, TravelPhase::NeedsReconciliation),
        (TCompensating, TravelPhase::Compensating) -> (TCompensating, TravelPhase::Compensating),
        (TCompensating, TravelPhase::Compensating) -> (TCompensated, TravelPhase::Compensated),
        (TCompensating, TravelPhase::Compensating) -> (TNeedsReconciliation, TravelPhase::NeedsReconciliation),
    ]
}

#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TravelCompensation {
    CancelFlight { trip_id: String, flight_ref: String },
    CancelHotel { trip_id: String, hotel_ref: String },
    CancelCar { trip_id: String, car_ref: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TravelState {
    pub phase: TravelPhase,
    pub trip_id: String,
    pub flight_ref: String,
    pub hotel_ref: String,
    pub car_ref: String,
    pub flight_booked: bool,
    pub hotel_booked: bool,
    pub car_reserved: bool,
    pub rollback: Option<SagaRollbackState<TravelCompensation>>,
    pub reconciliation_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TravelEvent {
    StartBooking {
        trip_id: String,
        flight_ref: String,
        hotel_ref: String,
        car_ref: String,
    },
    FlightBooked {
        confirmation: String,
    },
    HotelBooked {
        confirmation: String,
    },
    CarReserved {
        confirmation: String,
    },
    BeginRollback {
        plan: SagaRollbackState<TravelCompensation>,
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
pub enum TravelEffect {
    BookFlight {
        trip_id: String,
        flight_ref: String,
    },
    BookHotel {
        trip_id: String,
        hotel_ref: String,
    },
    ReserveCar {
        trip_id: String,
        car_ref: String,
    },
    Compensate {
        origin_effect_key: String,
        compensation_key: String,
        action: TravelCompensation,
    },
}

pub struct TravelBookingSagaWorkflow;

pub fn build_travel_rollback_plan(
    insp: &RollbackInspection,
    max_attempts: u32,
) -> Result<SagaRollbackState<TravelCompensation>, KernelError> {
    build_saga_rollback_state(insp, max_attempts, |origin| {
        let eff: TravelEffect = serde_json::from_str(&origin.effect_json)
            .map_err(|e| KernelError::TamperDetected(e.to_string()))?;
        let comp = match eff {
            TravelEffect::BookFlight {
                trip_id,
                flight_ref,
            } => Some(TravelCompensation::CancelFlight {
                trip_id,
                flight_ref,
            }),
            TravelEffect::BookHotel { trip_id, hotel_ref } => {
                Some(TravelCompensation::CancelHotel { trip_id, hotel_ref })
            }
            TravelEffect::ReserveCar { trip_id, car_ref } => {
                Some(TravelCompensation::CancelCar { trip_id, car_ref })
            }
            TravelEffect::Compensate { .. } => None,
        };
        Ok(comp)
    })
}

impl Workflow for TravelBookingSagaWorkflow {
    type Phase = TravelPhase;
    type State = TravelState;
    type Event = TravelEvent;
    type Effect = TravelEffect;

    fn name(&self) -> &'static str {
        "travel-saga"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }
    fn initial_state(&self) -> Self::State {
        TravelState {
            phase: TravelPhase::Init,
            trip_id: String::new(),
            flight_ref: String::new(),
            hotel_ref: String::new(),
            car_ref: String::new(),
            flight_booked: false,
            hotel_booked: false,
            car_reserved: false,
            rollback: None,
            reconciliation_reason: None,
        }
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        TravelFsm::ALLOWED_EDGES
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        matches!(
            phase,
            TravelPhase::Confirmed | TravelPhase::Compensated | TravelPhase::NeedsReconciliation
        )
    }

    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        let mut next = state.clone();
        match (state.phase, event) {
            (
                TravelPhase::Init,
                TravelEvent::StartBooking {
                    trip_id,
                    flight_ref,
                    hotel_ref,
                    car_ref,
                },
            ) => {
                next.phase = TravelPhase::BookingFlight;
                next.trip_id = trip_id.clone();
                next.flight_ref = flight_ref.clone();
                next.hotel_ref = hotel_ref.clone();
                next.car_ref = car_ref.clone();
                Ok(StepOutput::new(
                    next,
                    vec![TravelEffect::BookFlight {
                        trip_id: trip_id.clone(),
                        flight_ref: flight_ref.clone(),
                    }],
                ))
            }
            (TravelPhase::BookingFlight, TravelEvent::FlightBooked { .. }) => {
                next.phase = TravelPhase::FlightBooked;
                next.flight_booked = true;
                let (tid, href) = (next.trip_id.clone(), next.hotel_ref.clone());
                Ok(StepOutput::new(
                    next,
                    vec![TravelEffect::BookHotel {
                        trip_id: tid,
                        hotel_ref: href,
                    }],
                ))
            }
            (TravelPhase::FlightBooked, TravelEvent::HotelBooked { .. }) => {
                next.phase = TravelPhase::HotelBooked;
                next.hotel_booked = true;
                let (tid, cref) = (next.trip_id.clone(), next.car_ref.clone());
                Ok(StepOutput::new(
                    next,
                    vec![TravelEffect::ReserveCar {
                        trip_id: tid,
                        car_ref: cref,
                    }],
                ))
            }
            (TravelPhase::HotelBooked, TravelEvent::CarReserved { .. }) => {
                next.phase = TravelPhase::Confirmed;
                next.car_reserved = true;
                Ok(StepOutput::new(next, vec![]))
            }
            (
                TravelPhase::BookingFlight | TravelPhase::FlightBooked | TravelPhase::HotelBooked,
                TravelEvent::BeginRollback { plan },
            ) => {
                let mut rb = plan.clone();
                let dec = step_saga_rollback(&mut rb, &SagaRollbackEvent::Started)?;
                next.rollback = Some(rb);
                apply_travel_decision(next, dec)
            }
            (
                TravelPhase::Compensating,
                TravelEvent::CompensationSucceeded { compensation_key },
            ) => {
                let Some(mut rb) = next.rollback.take() else {
                    return Err(TransitionError::Rejected {
                        phase: "Compensating".into(),
                        reason: "missing rollback state".into(),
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
                if let Some(payload) = head_payload {
                    match payload {
                        TravelCompensation::CancelFlight { .. } => next.flight_booked = false,
                        TravelCompensation::CancelHotel { .. } => next.hotel_booked = false,
                        TravelCompensation::CancelCar { .. } => next.car_reserved = false,
                    }
                }
                next.rollback = Some(rb);
                apply_travel_decision(next, dec)
            }
            (
                TravelPhase::Compensating,
                TravelEvent::CompensationFailed {
                    compensation_key,
                    reason,
                },
            ) => {
                let Some(mut rb) = next.rollback.take() else {
                    return Err(TransitionError::Rejected {
                        phase: "Compensating".into(),
                        reason: "missing rollback state".into(),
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
                apply_travel_decision(next, dec)
            }
            (
                TravelPhase::Compensating,
                TravelEvent::FlightBooked { .. }
                | TravelEvent::HotelBooked { .. }
                | TravelEvent::CarReserved { .. },
            ) => Ok(StepOutput::new(next, vec![])),
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().into(),
                reason: format!("invalid {ev:?} in {phase:?}"),
            }),
        }
    }

    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.phase == TravelPhase::Confirmed
            && !(state.flight_booked && state.hotel_booked && state.car_reserved)
        {
            return Err("Confirmed requires flight, hotel, and car booked".into());
        }
        if state.phase == TravelPhase::Compensated
            && (state.flight_booked || state.hotel_booked || state.car_reserved)
        {
            return Err("Compensated must unwind all booked reservations".into());
        }
        if state.phase == TravelPhase::NeedsReconciliation && state.reconciliation_reason.is_none()
        {
            return Err("NeedsReconciliation requires reason".into());
        }
        Ok(())
    }
}

fn apply_travel_decision(
    mut next: TravelState,
    dec: SagaStepDecision<TravelCompensation>,
) -> Result<StepOutput<TravelState, TravelEffect>, TransitionError> {
    match dec {
        SagaStepDecision::EmitCompensation(act) => {
            next.phase = TravelPhase::Compensating;
            Ok(StepOutput::new(
                next,
                vec![TravelEffect::Compensate {
                    origin_effect_key: act.origin_effect_key,
                    compensation_key: act.compensation_key,
                    action: act.payload,
                }],
            ))
        }
        SagaStepDecision::AllCompensated => {
            next.phase = TravelPhase::Compensated;
            Ok(StepOutput::new(next, vec![]))
        }
        SagaStepDecision::NeedsReconciliation { reason } => {
            next.phase = TravelPhase::NeedsReconciliation;
            next.reconciliation_reason = Some(reason);
            Ok(StepOutput::new(next, vec![]))
        }
    }
}

pub struct DemoTravelProvider;
impl CompensationProvider<TravelCompensation> for DemoTravelProvider {
    fn compensate(&mut self, action: &TravelCompensation, key: &str) -> Result<String, String> {
        Ok(format!("cancelled {action:?} ({key})"))
    }
}

pub struct DemoTravelExecutor<'a> {
    pub journal: &'a Journal,
    pub run_id: String,
    pub branch_id: String,
    pub fail_car: bool,
    pub now_ms: u64,
}

impl EffectExecutor<TravelBookingSagaWorkflow> for DemoTravelExecutor<'_> {
    fn execute(
        &mut self,
        effect: &TravelEffect,
        _idempotency_key: &str,
    ) -> Result<EffectOutcome<TravelEvent>, String> {
        match effect {
            TravelEffect::BookFlight { flight_ref, .. } => Ok(EffectOutcome {
                event: TravelEvent::FlightBooked {
                    confirmation: format!("conf-{flight_ref}"),
                },
                usage: BudgetUsage {
                    cost_micro_usd: 300,
                    input_tokens: 0,
                    output_tokens: 0,
                    wall_clock_ms: 8,
                },
            }),
            TravelEffect::BookHotel { hotel_ref, .. } => Ok(EffectOutcome {
                event: TravelEvent::HotelBooked {
                    confirmation: format!("conf-{hotel_ref}"),
                },
                usage: BudgetUsage {
                    cost_micro_usd: 250,
                    input_tokens: 0,
                    output_tokens: 0,
                    wall_clock_ms: 7,
                },
            }),
            TravelEffect::ReserveCar { car_ref, .. } => {
                if self.fail_car {
                    Err(format!("car inventory unavailable for {car_ref}"))
                } else {
                    Ok(EffectOutcome {
                        event: TravelEvent::CarReserved {
                            confirmation: format!("conf-{car_ref}"),
                        },
                        usage: BudgetUsage {
                            cost_micro_usd: 150,
                            input_tokens: 0,
                            output_tokens: 0,
                            wall_clock_ms: 5,
                        },
                    })
                }
            }
            TravelEffect::Compensate {
                origin_effect_key,
                compensation_key,
                action,
            } => {
                let mut prov = DemoTravelProvider;
                let mut exec = IdempotentCompensationExecutor::new(self.journal, &mut prov)
                    .with_sibling_policy(SiblingClaimPolicy::FailClosed);
                let tip_seq = self
                    .journal
                    .resolve_history(&self.run_id, &self.branch_id, None)
                    .ok()
                    .and_then(|h| h.last().map(|e| e.seq))
                    .unwrap_or(0);
                let res = exec.execute_compensation(
                    &self.run_id,
                    &self.branch_id,
                    tip_seq,
                    origin_effect_key,
                    action,
                    self.now_ms,
                );
                let ev = match res {
                    Ok(_) => TravelEvent::CompensationSucceeded {
                        compensation_key: compensation_key.clone(),
                    },
                    Err(reason) => TravelEvent::CompensationFailed {
                        compensation_key: compensation_key.clone(),
                        reason,
                    },
                };
                Ok(EffectOutcome {
                    event: ev,
                    usage: BudgetUsage {
                        cost_micro_usd: 50,
                        input_tokens: 0,
                        output_tokens: 0,
                        wall_clock_ms: 4,
                    },
                })
            }
        }
    }
}

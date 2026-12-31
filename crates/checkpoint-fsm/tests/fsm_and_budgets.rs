use checkpoint_fsm::{
    BudgetDimension, BudgetLimit, BudgetSpent, BudgetUsage, CanonicalError, EntryHashInput,
    GENESIS_PREV_HASH, GraphError, KernelError, MAX_JSON_DEPTH, MAX_SAFE_INT, PhaseEnum,
    StepOutput, TransitionError, TypedMachine, Workflow, canonical_json_string,
    canonical_json_value, declare_edges, effect_idempotency_key, execute_pure_step, hash_effects,
    hash_entry, hash_state, validate_graph,
};
use proptest::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum MiniPhase {
    Init,
    Working,
    Done,
    Failed,
}

impl PhaseEnum for MiniPhase {
    const ALL: &'static [Self] = &[Self::Init, Self::Working, Self::Done, Self::Failed];

    fn as_str(self) -> &'static str {
        match self {
            Self::Init => "Init",
            Self::Working => "Working",
            Self::Done => "Done",
            Self::Failed => "Failed",
        }
    }
}

struct MiniFsm;
struct PInit;
struct PWorking;
struct PDone;
struct PFailed;

declare_edges! {
    fsm: MiniFsm,
    phase_enum: MiniPhase,
    edges: [
        (PInit, MiniPhase::Init) -> (PWorking, MiniPhase::Working),
        (PWorking, MiniPhase::Working) -> (PWorking, MiniPhase::Working),
        (PWorking, MiniPhase::Working) -> (PDone, MiniPhase::Done),
        (PWorking, MiniPhase::Working) -> (PFailed, MiniPhase::Failed),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct MiniState {
    phase: MiniPhase,
    attempts: u64,
    max_attempts: u64,
    output: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum MiniEvent {
    Start,
    ToolOk(String),
    ToolErr,
    IllegalJump,
    CorruptInvariant,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum MiniEffect {
    CallTool { attempt: u64 },
}

struct MiniWorkflow;

impl Workflow for MiniWorkflow {
    type Phase = MiniPhase;
    type State = MiniState;
    type Event = MiniEvent;
    type Effect = MiniEffect;

    fn name(&self) -> &'static str {
        "mini-workflow"
    }

    fn phase(state: &Self::State) -> Self::Phase {
        state.phase
    }

    fn initial_state(&self) -> Self::State {
        MiniState {
            phase: MiniPhase::Init,
            attempts: 0,
            max_attempts: 2,
            output: None,
        }
    }

    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        MiniFsm::ALLOWED_EDGES
    }

    fn is_terminal(phase: Self::Phase) -> bool {
        matches!(phase, MiniPhase::Done | MiniPhase::Failed)
    }

    fn estimate_effect(&self, _effect: &Self::Effect) -> BudgetUsage {
        BudgetUsage {
            cost_micro_usd: 1_500,
            input_tokens: 100,
            output_tokens: 50,
            wall_clock_ms: 20,
        }
    }

    fn step(
        &self,
        state: &Self::State,
        event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        match (state.phase, event) {
            (MiniPhase::Init, MiniEvent::Start) => Ok(StepOutput::new(
                MiniState {
                    phase: MiniPhase::Working,
                    attempts: 1,
                    ..state.clone()
                },
                vec![MiniEffect::CallTool { attempt: 1 }],
            )),
            (MiniPhase::Init, MiniEvent::IllegalJump) => Ok(StepOutput::new(
                MiniState {
                    phase: MiniPhase::Done,
                    ..state.clone()
                },
                vec![],
            )),
            (MiniPhase::Working, MiniEvent::ToolOk(out)) => Ok(StepOutput::new(
                MiniState {
                    phase: MiniPhase::Done,
                    output: Some(out.clone()),
                    ..state.clone()
                },
                vec![],
            )),
            (MiniPhase::Working, MiniEvent::ToolErr) => {
                if state.attempts >= state.max_attempts {
                    Ok(StepOutput::new(
                        MiniState {
                            phase: MiniPhase::Failed,
                            ..state.clone()
                        },
                        vec![],
                    ))
                } else {
                    let next_attempt = state.attempts + 1;
                    Ok(StepOutput::new(
                        MiniState {
                            phase: MiniPhase::Working,
                            attempts: next_attempt,
                            ..state.clone()
                        },
                        vec![MiniEffect::CallTool {
                            attempt: next_attempt,
                        }],
                    ))
                }
            }
            (MiniPhase::Working, MiniEvent::CorruptInvariant) => Ok(StepOutput::new(
                MiniState {
                    phase: MiniPhase::Working,
                    attempts: state.max_attempts + 10,
                    ..state.clone()
                },
                vec![],
            )),
            (phase, ev) => Err(TransitionError::Rejected {
                phase: phase.as_str().to_string(),
                reason: format!("event {ev:?} not valid in phase {phase:?}"),
            }),
        }
    }

    fn check_invariants(&self, state: &Self::State) -> Result<(), String> {
        if state.attempts > state.max_attempts {
            return Err(format!(
                "attempts {} exceeded max_attempts {}",
                state.attempts, state.max_attempts
            ));
        }
        if state.phase == MiniPhase::Done && state.output.is_none() {
            return Err("Done phase requires non-empty output".to_string());
        }
        Ok(())
    }
}

#[test]
fn canonical_json_sorts_by_utf16_code_units_and_escapes_controls() {
    // RFC 8785: U+1F680 (surrogate 0xD83D 0xDE80) MUST sort before U+E000 (0xE000),
    // even though UTF-8 byte order puts U+E000 before U+1F680!
    let mut obj = Map::new();
    obj.insert("\u{E000}".to_string(), json!(2));
    obj.insert("\u{1F680}".to_string(), json!(1));
    obj.insert("b".to_string(), json!("line\n\t\x00\x1f\"\\"));
    obj.insert(
        "a".to_string(),
        json!([MAX_SAFE_INT, -(MAX_SAFE_INT as i64), 0]),
    );

    let canon = canonical_json_value(&Value::Object(obj)).expect("valid canonical value");
    assert_eq!(
        canon,
        "{\"a\":[9007199254740991,-9007199254740991,0],\"b\":\"line\\n\\t\\u0000\\u001f\\\"\\\\\",\"\u{1F680}\":1,\"\u{E000}\":2}"
    );
}

#[test]
fn canonical_json_rejects_floats_unsafe_ints_and_deep_nesting() {
    let frac = canonical_json_value(&json!({"x": 1.25}));
    assert!(matches!(frac, Err(CanonicalError::UnsupportedFloat(_))));

    let unsafe_int = canonical_json_value(&json!({"x": MAX_SAFE_INT + 1}));
    assert!(matches!(
        unsafe_int,
        Err(CanonicalError::IntegerOutOfRange(_))
    ));

    // Normalizing -0.0 or whole float 42.0 within safe range is accepted as integer.
    let neg_zero = canonical_json_value(&json!({"z": -0.0})).expect("-0.0 normalizes to 0");
    assert_eq!(neg_zero, "{\"z\":0}");

    // Depth > MAX_JSON_DEPTH rejected cleanly without stack overflow.
    let mut nested = json!(1);
    for _ in 0..=MAX_JSON_DEPTH {
        nested = json!([nested]);
    }
    assert!(matches!(
        canonical_json_value(&nested),
        Err(CanonicalError::MaxDepthExceeded(_))
    ));

    // L3: Raw JSON fractional or scientific number literals rejected before float rounding!
    for bad in [
        "4503599627370496.5",
        "1.00000000000000011102230246251565404236316680908203125",
        "-1e-400",
        "9007199254740990.9999999999",
        "{\"x\": 1.0}",
        "{\"x\": 1e2}",
    ] {
        assert!(
            matches!(
                checkpoint_fsm::canonicalize_raw_json(bad),
                Err(CanonicalError::UnsupportedFloat(_))
            ),
            "expected UnsupportedFloat for raw JSON {bad}"
        );
    }
    // Quoted strings containing floats/exponents remain valid!
    assert_eq!(
        checkpoint_fsm::canonicalize_raw_json("{\"s\":\"1.5e-2 \\\"2.0\\\"\",\"n\":-0}").unwrap(),
        "{\"n\":0,\"s\":\"1.5e-2 \\\"2.0\\\"\"}"
    );
}

#[test]
fn domain_separated_hashing_and_idempotency_keys() {
    let empty_vec: Vec<MiniEffect> = vec![];
    let h_state = hash_state(&empty_vec).unwrap();
    let h_effects = hash_effects(&empty_vec).unwrap();
    assert_ne!(
        h_state, h_effects,
        "state and effects domains must separate"
    );
    assert_eq!(h_state.len(), 64);

    let key1 = effect_idempotency_key("run-1", "main", 1, 0, &MiniEffect::CallTool { attempt: 1 })
        .unwrap();
    let key2 = effect_idempotency_key("run-1", "main", 1, 1, &MiniEffect::CallTool { attempt: 1 })
        .unwrap();
    let key3 =
        effect_idempotency_key("run-1", "exp", 1, 0, &MiniEffect::CallTool { attempt: 1 }).unwrap();
    assert_ne!(key1, key2);
    assert_ne!(key1, key3);

    let spent = BudgetSpent::ZERO;
    let e1 = hash_entry(&EntryHashInput {
        run_id: "run-1",
        branch_id: "main",
        seq: 0,
        prev_hash: GENESIS_PREV_HASH,
        phase: "Init",
        event_json: "null",
        state_hash: &h_state,
        effects_hash: &h_effects,
        budget_spent: &spent,
    })
    .unwrap();
    assert_eq!(e1.len(), 64);
}

#[test]
fn budget_edge_inequalities_zero_cap_and_step_terminal_landing() {
    // max_cost_micro_usd = Some(0) allows $0 effects, blocks 1 micro-USD estimate or spend.
    let zero_cost = BudgetLimit {
        max_cost_micro_usd: Some(0),
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: Some(2),
    };
    let mut spent = BudgetSpent::ZERO;
    assert!(
        zero_cost
            .check_pre_dispatch(&spent, &BudgetUsage::ZERO)
            .is_ok()
    );
    let err = zero_cost
        .check_pre_dispatch(
            &spent,
            &BudgetUsage {
                cost_micro_usd: 1,
                ..BudgetUsage::ZERO
            },
        )
        .unwrap_err();
    assert_eq!(err.dimension, BudgetDimension::CostMicroUsd);

    // Steps = 2 at terminal landing passes post-step, but blocks further pre-dispatch.
    spent = spent.apply_step(&BudgetUsage::ZERO).unwrap();
    spent = spent.apply_step(&BudgetUsage::ZERO).unwrap();
    assert_eq!(spent.steps, 2);
    assert!(zero_cost.check_post_step(&spent).is_ok());
    let step_err = zero_cost
        .check_pre_dispatch(&spent, &BudgetUsage::ZERO)
        .unwrap_err();
    assert_eq!(step_err.dimension, BudgetDimension::Steps);

    // Positive limit: once spent == limit, even a 0-cost estimate is blocked pre-dispatch.
    let token_cap = BudgetLimit {
        max_cost_micro_usd: None,
        max_tokens: Some(100),
        max_wall_clock_ms: None,
        max_steps: None,
    };
    let spent_exact = BudgetSpent {
        input_tokens: 60,
        output_tokens: 40,
        ..BudgetSpent::ZERO
    };
    assert!(token_cap.check_post_step(&spent_exact).is_ok());
    let tok_err = token_cap
        .check_pre_dispatch(&spent_exact, &BudgetUsage::ZERO)
        .unwrap_err();
    assert_eq!(tok_err.dimension, BudgetDimension::Tokens);
}

#[test]
fn typestate_machine_and_graph_validation_including_sink_cycles() {
    // Compile-time typestate transition witness works for declared edges.
    let m0 = TypedMachine::<MiniFsm, PInit, MiniState>::new(MiniWorkflow.initial_state());
    let m1 = m0.transition::<PWorking>(MiniState {
        phase: MiniPhase::Working,
        attempts: 1,
        max_attempts: 2,
        output: None,
    });
    let m2 = m1.transition::<PDone>(MiniState {
        phase: MiniPhase::Done,
        attempts: 1,
        max_attempts: 2,
        output: Some("ok".to_string()),
    });
    assert_eq!(m2.into_inner().phase, MiniPhase::Done);
    let m_fail = TypedMachine::<MiniFsm, PInit, MiniState>::new(MiniWorkflow.initial_state())
        .transition::<PWorking>(MiniState {
            phase: MiniPhase::Working,
            attempts: 2,
            max_attempts: 2,
            output: None,
        })
        .transition::<PFailed>(MiniState {
            phase: MiniPhase::Failed,
            attempts: 2,
            max_attempts: 2,
            output: None,
        });
    assert_eq!(m_fail.state().phase, MiniPhase::Failed);

    // Valid workflow graph passes static validation.
    assert!(validate_graph(&MiniWorkflow).is_ok());

    // Pure step enforces declared allowed_transitions AND invariants.
    let s0 = MiniWorkflow.initial_state();
    let illegal = execute_pure_step(&MiniWorkflow, &s0, &MiniEvent::IllegalJump);
    assert!(matches!(
        illegal,
        Err(KernelError::IllegalTransition { .. })
    ));

    let out1 = execute_pure_step(&MiniWorkflow, &s0, &MiniEvent::Start).unwrap();
    let inv = execute_pure_step(&MiniWorkflow, &out1.state, &MiniEvent::CorruptInvariant);
    assert!(matches!(inv, Err(KernelError::InvariantViolation(_))));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum SinkPhase {
    Start,
    TrapA,
    TrapB,
    Done,
}

impl PhaseEnum for SinkPhase {
    const ALL: &'static [Self] = &[Self::Start, Self::TrapA, Self::TrapB, Self::Done];
    fn as_str(self) -> &'static str {
        match self {
            Self::Start => "Start",
            Self::TrapA => "TrapA",
            Self::TrapB => "TrapB",
            Self::Done => "Done",
        }
    }
}

struct SinkWorkflow;
impl Workflow for SinkWorkflow {
    type Phase = SinkPhase;
    type State = SinkPhase;
    type Event = ();
    type Effect = ();
    fn name(&self) -> &'static str {
        "sink-cycle"
    }
    fn phase(state: &Self::State) -> Self::Phase {
        *state
    }
    fn initial_state(&self) -> Self::State {
        SinkPhase::Start
    }
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)] {
        &[
            (SinkPhase::Start, SinkPhase::Done),
            (SinkPhase::Start, SinkPhase::TrapA),
            (SinkPhase::TrapA, SinkPhase::TrapB),
            (SinkPhase::TrapB, SinkPhase::TrapA),
        ]
    }
    fn is_terminal(phase: Self::Phase) -> bool {
        phase == SinkPhase::Done
    }
    fn step(
        &self,
        state: &Self::State,
        _event: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError> {
        Ok(StepOutput::new(*state, vec![]))
    }
    fn check_invariants(&self, _state: &Self::State) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn graph_validation_rejects_non_terminal_sink_cycles() {
    let err = validate_graph(&SinkWorkflow).unwrap_err();
    assert!(matches!(err, GraphError::CannotReachTerminal(_)));
}

#[test]
fn rust_matches_shared_golden_canonical_and_hash_vectors() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../vectors/canonical_hash_vectors.json");
    let raw = std::fs::read_to_string(&path).expect("read shared golden vectors");
    let doc: Value = serde_json::from_str(&raw).expect("parse vectors json");
    for case in doc["canonical_cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        assert_eq!(
            canonical_json_value(&case["input"]).unwrap(),
            case["expected_canonical"].as_str().unwrap(),
            "canonical mismatch on {name}"
        );
        assert_eq!(
            hash_state(&case["input"]).unwrap(),
            case["expected_state_hash"].as_str().unwrap(),
            "state_hash mismatch on {name}"
        );
    }
    let ev = &doc["entry_vector"];
    let fx: Vec<Value> = serde_json::from_value(ev["effects"].clone()).unwrap();
    let fx_hash = hash_effects(&fx).unwrap();
    assert_eq!(fx_hash, ev["expected_effects_hash"].as_str().unwrap());
    let spent: BudgetSpent = serde_json::from_value(ev["budget_spent"].clone()).unwrap();
    let ev_json = canonical_json_value(&ev["event"]).unwrap();
    let entry_hash = hash_entry(&EntryHashInput {
        run_id: ev["run_id"].as_str().unwrap(),
        branch_id: ev["branch_id"].as_str().unwrap(),
        seq: ev["seq"].as_u64().unwrap(),
        prev_hash: ev["prev_hash"].as_str().unwrap(),
        phase: ev["phase"].as_str().unwrap(),
        event_json: &ev_json,
        state_hash: ev["state_hash"].as_str().unwrap(),
        effects_hash: &fx_hash,
        budget_spent: &spent,
    })
    .unwrap();
    assert_eq!(entry_hash, ev["expected_entry_hash"].as_str().unwrap());
    let kv = &doc["idempotency_vector"];
    let key = checkpoint_fsm::effect_idempotency_key_value(
        kv["run_id"].as_str().unwrap(),
        kv["branch_id"].as_str().unwrap(),
        kv["seq"].as_u64().unwrap(),
        kv["effect_index"].as_u64().unwrap(),
        &kv["effect"],
    )
    .unwrap();
    assert_eq!(key, kv["expected_idempotency_digest"].as_str().unwrap());

    for k in ["run_header_v1_vector", "run_header_v2_vector"] {
        let rv = &doc[k];
        let lim: BudgetLimit = serde_json::from_value(rv["budget_limit"].clone()).unwrap();
        let rh = checkpoint_fsm::hash_run_header_versioned(
            rv["run_id"].as_str().unwrap(),
            rv["workflow_name"].as_str().unwrap(),
            &lim,
            rv["checkpoint_interval"].as_u64().unwrap(),
            rv["state_schema_version"].as_u64().unwrap() as u32,
        )
        .unwrap();
        assert_eq!(
            rh,
            rv["expected_run_header_hash"].as_str().unwrap(),
            "{k} mismatch"
        );
    }

    let mv = &doc["migration_digest_v2_vector"];
    let tips: Vec<(String, String, u64, String)> = mv["branch_tips"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let a = row.as_array().unwrap();
            (
                a[0].as_str().unwrap().to_string(),
                a[1].as_str().unwrap().to_string(),
                a[2].as_u64().unwrap(),
                a[3].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        checkpoint_fsm::hash_migration_digest(&tips).unwrap(),
        mv["expected_migration_digest"].as_str().unwrap(),
        "migration_digest_v2_vector mismatch"
    );

    let uv = &doc["upcast_v2_vector"];
    assert_eq!(
        checkpoint_fsm::hash_upcast_state(&uv["state"]).unwrap(),
        uv["expected_upcast_hash"].as_str().unwrap(),
        "upcast_v2_vector mismatch"
    );

    let dv = &doc["delta_v2_vector"];
    let ops: Vec<checkpoint_fsm::DeltaOp> =
        serde_json::from_value(dv["delta_ops"].clone()).unwrap();
    assert_eq!(
        checkpoint_fsm::hash_delta(&ops).unwrap(),
        dv["expected_delta_hash"].as_str().unwrap(),
        "delta_v2_vector mismatch"
    );

    let cv = &doc["compensation_v2_vector"];
    assert_eq!(
        checkpoint_fsm::compensation_idempotency_key_value(
            cv["origin_effect_key"].as_str().unwrap(),
            &cv["compensation"],
        )
        .unwrap(),
        cv["expected_compensation_key"].as_str().unwrap(),
        "compensation_v2_vector mismatch"
    );
}

proptest! {
    #[test]
    fn prop_canonical_json_key_insertion_order_invariant(
        pairs in prop::collection::vec(("[a-zA-Z0-9_\u{E000}\u{1F680}]{1,8}", -1_000_000i64..1_000_000i64), 1..12)
    ) {
        let mut forward = Map::new();
        for (k, v) in &pairs {
            forward.insert(k.clone(), json!(v));
        }
        let mut reverse = Map::new();
        for (k, v) in pairs.iter().rev() {
            reverse.insert(k.clone(), json!(v));
        }
        // Only compare when keys are deduplicated identically: build reverse from forward's unique entries.
        let mut entries: Vec<(String, Value)> = forward.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        entries.reverse();
        let mut rev_unique = Map::new();
        for (k, v) in entries {
            rev_unique.insert(k, v);
        }
        let c1 = canonical_json_string(&Value::Object(forward)).unwrap();
        let c2 = canonical_json_string(&Value::Object(rev_unique)).unwrap();
        prop_assert_eq!(c1, c2);
    }

    #[test]
    fn prop_budget_monotonicity_and_safe_int_bounds(
        c1 in 0u64..1_000_000_000u64,
        c2 in 0u64..1_000_000_000u64,
        t1 in 0u64..1_000_000u64,
        t2 in 0u64..1_000_000u64,
        w1 in 0u64..1_000_000u64,
        w2 in 0u64..1_000_000u64,
        cap in 0u64..2_000_000_000u64,
    ) {
        let u1 = BudgetUsage { cost_micro_usd: c1, input_tokens: t1, output_tokens: 0, wall_clock_ms: w1 };
        let u2 = BudgetUsage { cost_micro_usd: c2, input_tokens: 0, output_tokens: t2, wall_clock_ms: w2 };
        let s1 = BudgetSpent::ZERO.apply_step(&u1).unwrap();
        let s2 = s1.apply_step(&u2).unwrap();
        prop_assert!(s2.cost_micro_usd >= s1.cost_micro_usd);
        prop_assert_eq!(s2.total_tokens(), t1 + t2);
        prop_assert_eq!(s2.steps, 2);
        let lim = BudgetLimit {
            max_cost_micro_usd: Some(cap),
            max_tokens: None,
            max_wall_clock_ms: None,
            max_steps: None,
        };
        if s2.cost_micro_usd > cap {
            prop_assert!(lim.check_post_step(&s2).is_err());
        } else {
            prop_assert!(lim.check_post_step(&s2).is_ok());
        }
    }
}

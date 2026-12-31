use crate::budget::BudgetUsage;
use crate::error::{GraphError, KernelError, TransitionError};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::{fmt, hash::Hash, marker::PhantomData};

type Adj<P> = HashMap<P, Vec<P>>;

pub trait PhaseEnum:
    Copy + Eq + Hash + fmt::Debug + Serialize + DeserializeOwned + 'static
{
    const ALL: &'static [Self];
    fn as_str(self) -> &'static str;
}
pub trait AllowedEdge<From, To> {}

#[derive(Debug)]
pub struct TypedMachine<F, P, S> {
    state: S,
    _m: PhantomData<fn() -> (F, P)>,
}
impl<F, P, S> TypedMachine<F, P, S> {
    pub fn new(state: S) -> Self {
        Self {
            state,
            _m: PhantomData,
        }
    }
    pub fn state(&self) -> &S {
        &self.state
    }
    pub fn into_inner(self) -> S {
        self.state
    }
    #[must_use]
    pub fn transition<N>(self, state: S) -> TypedMachine<F, N, S>
    where
        F: AllowedEdge<P, N>,
    {
        TypedMachine {
            state,
            _m: PhantomData,
        }
    }
}

#[macro_export]
macro_rules! declare_edges {
    (fsm: $fsm:ty, phase_enum: $phase:ty, edges: [ $( ($ft:ty, $fv:expr) -> ($tt:ty, $tv:expr) ),* $(,)? ]) => {
        $( impl $crate::AllowedEdge<$ft, $tt> for $fsm {} )*
        impl $fsm { pub const ALLOWED_EDGES: &'static [($phase, $phase)] = &[ $( ($fv, $tv) ),* ]; }
    };
}

#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepOutput<S, E> {
    pub state: S,
    pub effects: Vec<E>,
}
impl<S, E> StepOutput<S, E> {
    pub fn new(state: S, effects: Vec<E>) -> Self {
        Self { state, effects }
    }
}

pub trait Workflow {
    type Phase: PhaseEnum;
    type State: Clone + fmt::Debug + Serialize + DeserializeOwned;
    type Event: Clone + fmt::Debug + Serialize + DeserializeOwned;
    type Effect: Clone + fmt::Debug + Serialize + DeserializeOwned;

    const STATE_SCHEMA_VERSION: u32 = 1;

    fn name(&self) -> &'static str;
    fn phase(state: &Self::State) -> Self::Phase;
    fn initial_state(&self) -> Self::State;
    fn allowed_transitions() -> &'static [(Self::Phase, Self::Phase)];
    fn is_terminal(phase: Self::Phase) -> bool;
    fn estimate_effect(&self, _effect: &Self::Effect) -> BudgetUsage {
        BudgetUsage::ZERO
    }
    fn step(
        &self,
        s: &Self::State,
        e: &Self::Event,
    ) -> Result<StepOutput<Self::State, Self::Effect>, TransitionError>;
    fn check_invariants(&self, state: &Self::State) -> Result<(), String>;
}

fn bfs<P: Copy + Eq + Hash>(seeds: &[P], adj: &Adj<P>) -> HashSet<P> {
    let mut seen: HashSet<P> = seeds.iter().copied().collect();
    let mut q: VecDeque<P> = seeds.iter().copied().collect();
    while let Some(cur) = q.pop_front() {
        for &n in adj.get(&cur).into_iter().flatten() {
            if seen.insert(n) {
                q.push_back(n);
            }
        }
    }
    seen
}

pub fn validate_graph<W: Workflow>(wf: &W) -> Result<(), GraphError> {
    if W::STATE_SCHEMA_VERSION < 1 {
        return Err(GraphError::InvalidSchemaVersion(W::STATE_SCHEMA_VERSION));
    }
    let all = W::Phase::ALL;
    if all.is_empty() {
        return Err(GraphError::NoPhases);
    }
    let terms: Vec<_> = all.iter().copied().filter(|&p| W::is_terminal(p)).collect();
    if terms.is_empty() {
        return Err(GraphError::NoTerminalPhases);
    }
    let (mut fwd, mut rev): (Adj<W::Phase>, Adj<W::Phase>) = (HashMap::new(), HashMap::new());
    for &(from, to) in W::allowed_transitions() {
        if W::is_terminal(from) {
            return Err(GraphError::TerminalHasOutgoingEdge(from.as_str().into()));
        }
        fwd.entry(from).or_default().push(to);
        rev.entry(to).or_default().push(from);
    }
    let sf = bfs(&[W::phase(&wf.initial_state())], &fwd);
    let sr = bfs(&terms, &rev);
    for &p in all {
        if !sf.contains(&p) {
            return Err(GraphError::UnreachablePhase(p.as_str().into()));
        }
        if !W::is_terminal(p) && !sr.contains(&p) {
            return Err(GraphError::CannotReachTerminal(p.as_str().into()));
        }
    }
    Ok(())
}

pub fn execute_pure_step<W: Workflow>(
    wf: &W,
    s: &W::State,
    ev: &W::Event,
) -> Result<StepOutput<W::State, W::Effect>, KernelError> {
    let (from, out) = (W::phase(s), wf.step(s, ev)?);
    let to = W::phase(&out.state);
    if !W::allowed_transitions().contains(&(from, to)) {
        let (f, t) = (from.as_str().into(), to.as_str().into());
        return Err(KernelError::IllegalTransition { from: f, to: t });
    }
    wf.check_invariants(&out.state)
        .map_err(KernelError::InvariantViolation)?;
    Ok(out)
}

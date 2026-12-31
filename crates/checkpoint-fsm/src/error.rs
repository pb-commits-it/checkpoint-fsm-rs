use crate::budget::{BudgetDimension, BudgetViolation};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CanonicalError {
    #[error("unsupported float in v1 canonical JSON: {0}")]
    UnsupportedFloat(String),
    #[error("integer out of safe range (-2^53+1..=2^53-1): {0}")]
    IntegerOutOfRange(String),
    #[error("JSON nesting depth exceeded ({0})")]
    MaxDepthExceeded(usize),
    #[error("JSON payload exceeded size cap ({0} bytes)")]
    PayloadTooLarge(usize),
    #[error("JSON serde error: {0}")]
    Serde(String),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TransitionError {
    #[error("transition rejected in '{phase}': {reason}")]
    Rejected { phase: String, reason: String },
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum GraphError {
    #[error("workflow declares no phases")]
    NoPhases,
    #[error("workflow declares no terminal phases")]
    NoTerminalPhases,
    #[error("terminal phase '{0}' has an outgoing transition")]
    TerminalHasOutgoingEdge(String),
    #[error("phase '{0}' is unreachable from initial phase")]
    UnreachablePhase(String),
    #[error("non-terminal phase '{0}' cannot reach any terminal phase")]
    CannotReachTerminal(String),
    #[error("workflow STATE_SCHEMA_VERSION must be >= 1, got {0}")]
    InvalidSchemaVersion(u32),
}

#[derive(Debug, Error)]
pub enum KernelError {
    #[error(transparent)]
    Canonical(#[from] CanonicalError),
    #[error(transparent)]
    Transition(#[from] TransitionError),
    #[error(transparent)]
    Graph(#[from] GraphError),
    #[error("illegal transition '{from}' -> '{to}'")]
    IllegalTransition { from: String, to: String },
    #[error("invariant violation: {0}")]
    InvariantViolation(String),
    #[error("budget exceeded ({dimension:?}): {observed} > {limit}")]
    BudgetExceeded {
        dimension: BudgetDimension,
        limit: u64,
        observed: u64,
    },
    #[error("journal tamper/corruption: {0}")]
    TamperDetected(String),
    #[error("replay divergence at seq {seq}: {detail}")]
    ReplayDivergence { seq: u64, detail: String },
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("branch '{branch_id}' halted ({status}): {reason}")]
    BranchHalted {
        branch_id: String,
        status: String,
        reason: String,
    },
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
}

impl From<BudgetViolation> for KernelError {
    fn from(v: BudgetViolation) -> Self {
        Self::BudgetExceeded {
            dimension: v.dimension,
            limit: v.limit,
            observed: v.observed,
        }
    }
}

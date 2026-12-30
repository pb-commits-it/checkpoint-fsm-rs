//! Zero-bloat typed finite-state and event-sourced workflow kernel.
//!
//! Undeclared transitions fail at compile time:
//! ```compile_fail
//! use checkpoint_fsm::{TypedMachine, declare_edges};
//! #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
//! enum P { A, B, C }
//! struct F; struct PA; struct PB; struct PC;
//! declare_edges! { fsm: F, phase_enum: P, edges: [(PA, P::A) -> (PB, P::B), (PB, P::B) -> (PC, P::C)] }
//! let _bad = TypedMachine::<F, PA, ()>::new(()).transition::<PC>(());
//! ```
//! Valid transitions compile with zero overhead:
//! ```
//! use checkpoint_fsm::{TypedMachine, declare_edges};
//! #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
//! enum P { A, B, C }
//! struct F; struct PA; struct PB; struct PC;
//! declare_edges! { fsm: F, phase_enum: P, edges: [(PA, P::A) -> (PB, P::B), (PB, P::B) -> (PC, P::C)] }
//! let m = TypedMachine::<F, PA, u32>::new(1).transition::<PB>(2).transition::<PC>(3);
//! assert_eq!(m.into_inner(), 3);
//! ```

pub mod budget;
pub mod canonical;
pub mod error;
pub mod fsm;
pub mod journal;
pub mod replay;
pub mod runner;

pub use budget::*;
pub use canonical::*;
pub use error::*;
pub use fsm::*;
pub use journal::*;
pub use replay::*;
pub use runner::*;

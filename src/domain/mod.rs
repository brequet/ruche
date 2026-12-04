//! Pure domain: types, invariants and state machines.
//!
//! Nothing here performs I/O or imports an adapter. The canonical vocabulary is
//! defined in `GLOSSARY.md`; keep identifiers aligned with it.

pub mod candidate;
pub mod decision;
pub mod ids;
pub mod run;

pub use candidate::{Candidate, Correlation};
pub use decision::{SkipReason, TriggerDecision, TriggerPolicy, TriggerPolicyError, decide};
pub use ids::{
    ResourceKey, ResourceKeyError, RunId, RunIdError, StateFingerprint, StateFingerprintError,
};
pub use run::{ActivePhase, FailurePhase, Run, RunError, RunSpec, RunState, StartPhase};

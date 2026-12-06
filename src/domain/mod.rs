//! Pure domain: types, invariants and state machines.
//!
//! Nothing here performs I/O or imports an adapter. The canonical vocabulary is
//! defined in `GLOSSARY.md`; keep identifiers aligned with it.

pub mod audit;
pub mod candidate;
pub mod config;
pub mod decision;
pub mod duration;
pub mod env;
pub mod ids;
pub mod playbook;
pub mod run;
pub mod template;

pub use audit::TriggerAudit;
pub use candidate::{Candidate, Correlation};
pub use config::{
    Config, ConfigParseError, Identity, Limits, RepoEntry, SourceConnection, Sources,
};
pub use decision::{SkipReason, TriggerDecision, TriggerPolicy, TriggerPolicyError, decide};
pub use duration::{DurationParseError, DurationSpec};
pub use env::{EnvError, EnvReference};
pub use ids::{
    FingerprintBuilder, ResourceKey, ResourceKeyError, RunId, RunIdError, StateFingerprint,
    StateFingerprintError,
};
pub use playbook::{
    GitlabMrCondition, GitlabMrState, HooksSpec, Playbook, PlaybookParseError, RunnerKind,
    TriggerSpec,
};
pub use run::{ActivePhase, FailurePhase, Run, RunError, RunSpec, RunState, StartPhase};
pub use template::{ALLOWED_PLACEHOLDERS, CandidateVars, TemplateError, TemplateVars, render};

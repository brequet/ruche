//! Application layer: use cases orchestrating the domain through ports.
//!
//! Ports are traits declared here or in [`crate::domain`]. Implementations live
//! in the outer adapters layer and are injected from `main.rs`.

pub mod hydration;
pub mod orchestrator;
pub mod ports;
pub mod preview;

pub use hydration::Hydration;
pub use orchestrator::{
    CycleOutcome, CycleRequest, OrchestratorError, PreparedRun, evaluate_and_run_playbook,
    execute_prepared_run, manual_candidate, prepare_manual_run, recover_on_startup,
    render_agent_prompt,
};
pub use ports::{
    CancellationToken, Clock, ExecutionError, ExecutionHandle, ExecutionOutcome, ExecutionPort,
    ExecutionRequest, ExecutionStatus, ShellCommand, ShellError, ShellOutcome, ShellPort,
    SourceError, SourcePort, StopReason, StoreError, StorePort, Workspace, WorkspaceError,
    WorkspacePort,
};
pub use preview::{CandidatePreview, preview_candidates};

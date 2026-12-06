//! Application layer: use cases orchestrating the domain through ports.
//!
//! Ports are traits declared here or in [`crate::domain`]. Implementations live
//! in the outer adapters layer and are injected from `main.rs`.

pub mod hydration;
pub mod orchestrator;
pub mod ports;

pub use hydration::Hydration;
pub use orchestrator::{
    CycleOutcome, CycleRequest, OrchestratorError, evaluate_and_run_playbook,
    evaluate_and_run_shell_playbook, recover_on_startup, render_agent_prompt,
};
pub use ports::{
    Clock, ExecutionError, ExecutionHandle, ExecutionOutcome, ExecutionPort, ExecutionRequest,
    ExecutionStatus, IdGenerator, ShellCommand, ShellError, ShellOutcome, ShellPort, SourceError,
    SourcePort, StoreError, StorePort, Workspace, WorkspaceError, WorkspacePort,
};

//! Ports the inner layers own and the adapters implement.
//!
//! A port is a small trait: the application decides when it needs the outside
//! world, and the adapter decides how to reach it. Nothing here performs I/O.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use thiserror::Error;

use crate::domain::{
    Candidate, Correlation, DurationSpec, HarnessConfig, Playbook, ResourceKey, Run, RunId,
    TriggerAudit, TriggerSpec,
};

/// Current time as the application sees it.
pub trait Clock {
    /// Seconds since the Unix epoch.
    fn now_secs(&self) -> u64;
}

/// Why the persistent store failed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StoreError {
    /// The backend refused the operation.
    #[error("the store failed: {0}")]
    Backend(String),
    /// A stored row could not be decoded into a domain value.
    #[error("a stored row is corrupt: {0}")]
    Corrupt(String),
}

impl StoreError {
    /// Wrap a backend message.
    pub fn backend(message: impl Into<String>) -> Self {
        Self::Backend(message.into())
    }

    /// Wrap a decoding failure.
    pub fn corrupt(message: impl Into<String>) -> Self {
        Self::Corrupt(message.into())
    }
}

/// Persistence of Runs, trigger audits and Correlations.
///
/// The Daemon is the only writer; the application layer owns the operations it
/// needs, and the adapter owns the storage format.
///
/// Listings are fail-stop: one undecodable Run row fails the whole query with
/// [`StoreError::Corrupt`] instead of being silently omitted, because a missing
/// successful Run could let a Playbook fire again. [`StorePort::get_run`] is
/// equally strict for the row it addresses.
pub trait StorePort {
    /// Mark every Run left `Active` by a previous process as `Interrupted`.
    ///
    /// Returns how many Runs were recovered.
    fn recover_interrupted_runs(&mut self, now: u64) -> Result<usize, StoreError>;

    /// Is any Run currently holding the single execution slot?
    fn has_active_run(&self) -> Result<bool, StoreError>;

    /// Every Run of one Playbook for one resource, in start order.
    fn list_runs_for_resource(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Vec<Run>, StoreError>;

    /// Runs matching the optional Playbook and resource filters, in start order.
    fn list_runs(
        &self,
        playbook: Option<&str>,
        key: Option<&ResourceKey>,
    ) -> Result<Vec<Run>, StoreError>;

    /// One Run by identity, when it exists.
    fn get_run(&self, id: &RunId) -> Result<Option<Run>, StoreError>;

    /// Create or replace one Run.
    fn save_run(&mut self, run: &Run) -> Result<(), StoreError>;

    /// Append one trigger evaluation.
    fn record_audit(&mut self, audit: &TriggerAudit) -> Result<(), StoreError>;

    /// Trigger evaluations, optionally narrowed to one Playbook, oldest first.
    fn list_audits(&self, playbook: Option<&str>) -> Result<Vec<TriggerAudit>, StoreError>;

    /// The most recent evaluation of one resource by one Playbook, if any.
    ///
    /// The orchestrator uses this to collapse consecutive identical skips: a
    /// poll that observes the same fingerprint and reaches the same decision
    /// again is already fully described by the previous audit row.
    fn latest_audit(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<TriggerAudit>, StoreError> {
        Ok(self
            .list_audits(Some(playbook))?
            .into_iter()
            .rfind(|audit| &audit.resource_key == key))
    }

    /// Record a durable Run-budget reset for one Playbook and ResourceKey.
    ///
    /// Only Runs started at or after the newest marker count toward
    /// `max_runs_per_resource` and the consecutive-interruption cap.
    fn record_budget_reset(
        &mut self,
        playbook: &str,
        key: &ResourceKey,
        reset_at: u64,
    ) -> Result<(), StoreError>;

    /// The newest durable Run-budget reset for one Playbook and ResourceKey.
    fn latest_budget_reset(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<u64>, StoreError>;

    /// Create or replace one Correlation.
    fn save_correlation(&mut self, correlation: &Correlation) -> Result<(), StoreError>;

    /// Every Correlation touching a resource, whichever side it is on.
    fn list_correlations(&self, key: &ResourceKey) -> Result<Vec<Correlation>, StoreError>;
}

/// Why a Source could not poll.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SourceError {
    /// The external system refused or failed the request.
    #[error("the source failed: {0}")]
    Backend(String),
    /// The response could not be turned into Candidates.
    #[error("the source returned an invalid response: {0}")]
    Invalid(String),
}

/// Read-only observation of an external system.
///
/// A Source is stateless and shared: the Playbook and the trigger it is
/// polling arrive with every call, so one instance serves every Playbook.
pub trait SourcePort: Send + Sync {
    /// The trigger namespace this Source owns, such as `cron` or `jira`.
    fn source(&self) -> &'static str;

    /// Observe one trigger of `playbook` and return what it currently surfaces.
    fn poll(
        &self,
        playbook: &Playbook,
        trigger: &TriggerSpec,
    ) -> Result<Vec<Candidate>, SourceError>;
}

/// Why a shell command could not be executed at all.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ShellError {
    /// The process could not be spawned or its output could not be collected.
    #[error("the shell command could not run: {0}")]
    Execution(String),
}

/// The isolated directory a Run's commands execute in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Workspace {
    path: PathBuf,
}

impl Workspace {
    /// The Workspace of `run`, directly under `root`.
    pub fn under(root: &Path, run: &RunId) -> Self {
        let path = root.join(run.as_str());
        debug_assert_eq!(
            path.parent(),
            Some(root),
            "a Workspace must stay directly under its runs root"
        );
        Self { path }
    }

    /// The directory commands run in.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl fmt::Display for Workspace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.path.to_string_lossy())
    }
}

/// Why a Workspace could not be prepared.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WorkspaceError {
    /// The directory could not be created or seeded.
    #[error("cannot prepare the workspace `{workspace}`: {reason}")]
    Prepare {
        /// The offending Workspace.
        workspace: PathBuf,
        /// Why preparation failed.
        reason: String,
    },
}

/// Preparation of the isolated directory a Run executes in.
///
/// One seam owns creation and optional template seeding, so the `shell` and
/// `opencode` lifecycles prepare the Workspace exactly once, before any hook.
pub trait WorkspacePort {
    /// The Workspace this Run's steps will use.
    fn workspace(&self, run: &RunId) -> Workspace;

    /// Create the Workspace and seed it from `template`, once, before hooks.
    ///
    /// The copy is recursive over regular files and directories. Symbolic
    /// links and other special entries are not copied, and a missing or
    /// unreadable template fails rather than running in a half-prepared
    /// Workspace.
    fn prepare(
        &mut self,
        workspace: &Workspace,
        template: Option<&str>,
    ) -> Result<(), WorkspaceError>;
}

/// One deterministic command to execute.
#[derive(Debug, Clone, Copy)]
pub struct ShellCommand<'a> {
    /// The Run this command belongs to.
    pub run: &'a RunId,
    /// The Workspace the command runs in.
    pub workspace: &'a Workspace,
    /// The interpreter invoked as `<interpreter> -c <script>`.
    pub interpreter: &'a str,
    /// The command string handed to the interpreter.
    pub script: &'a str,
    /// Trigger variables added to the curated child environment.
    pub env: &'a BTreeMap<String, String>,
    /// Daemon environment variables explicitly allowlisted for this step.
    pub env_passthrough: &'a [String],
    /// Wall-clock budget for the command.
    pub timeout: DurationSpec,
    /// The cycle's cancellation token; a human cancellation stops the command,
    /// while a Daemon shutdown lets shell steps finish or reach their timeout.
    pub cancel: &'a CancellationToken,
}

/// How a shell command ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellOutcome {
    /// The command exited with status 0.
    Success {
        /// Everything the command wrote to standard output.
        stdout: String,
    },
    /// The command exited with a non-zero status.
    Failed {
        /// The exit code, when the process exited normally.
        exit_code: Option<i32>,
        /// Everything the command wrote to standard error.
        stderr: String,
    },
    /// The command exceeded its timeout and was killed.
    TimedOut,
    /// A human cancelled the command and it was killed.
    Cancelled,
}

/// Deterministic execution of shell scripts and hooks.
pub trait ShellPort {
    /// Execute one command to completion, or until its timeout.
    fn run(&mut self, command: ShellCommand<'_>) -> Result<ShellOutcome, ShellError>;
}

/// Why in-flight work was asked to stop.
///
/// The distinction is durable: a `Shutdown` stop records an `Interrupted` Run
/// that may be retried, while a `HumanCancel` stop records a `Cancelled` Run
/// that is a human decision and is never retried for that StateFingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// The Daemon is shutting down.
    Shutdown,
    /// A human cancelled the Run.
    HumanCancel,
}

impl StopReason {
    fn code(self) -> u8 {
        match self {
            Self::Shutdown => 1,
            Self::HumanCancel => 2,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Shutdown),
            2 => Some(Self::HumanCancel),
            _ => None,
        }
    }
}

/// A one-way flag that asks in-flight work to stop, with the first reason kept.
///
/// The Daemon claims one token per cycle and stops it either on shutdown or
/// when a human cancels the Run. Clones share the same flag, so stopping any
/// clone stops every holder. The first stop reason wins: a shutdown that races
/// a human cancellation cannot rewrite the cause. This stays in the
/// application layer with `std` only: the inner layers never depend on an
/// async runtime.
#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    reason: Arc<AtomicU8>,
}

impl CancellationToken {
    /// A token that is not stopped yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask every holder to stop for `reason`. Idempotent; the first reason wins.
    pub fn stop(&self, reason: StopReason) {
        let _ = self
            .reason
            .compare_exchange(0, reason.code(), Ordering::SeqCst, Ordering::SeqCst);
    }

    /// Ask every holder to stop as on Daemon shutdown.
    ///
    /// This preserves the original meaning of the token for callers that do
    /// not distinguish a human cancellation.
    pub fn cancel(&self) {
        self.stop(StopReason::Shutdown);
    }

    /// Why the token was stopped, when it was stopped.
    pub fn stop_reason(&self) -> Option<StopReason> {
        StopReason::from_code(self.reason.load(Ordering::SeqCst))
    }

    /// Has anyone called [`Self::stop`] or [`Self::cancel`] on this token or a
    /// clone?
    pub fn is_cancelled(&self) -> bool {
        self.stop_reason().is_some()
    }
}

/// One agent execution to start.
#[derive(Debug, Clone, Copy)]
pub struct ExecutionRequest<'a> {
    /// The Run this execution belongs to.
    pub run: &'a RunId,
    /// The prepared Workspace the Harness works in.
    pub workspace: &'a Workspace,
    /// The fully rendered agent prompt.
    pub prompt: &'a str,
    /// Previous Harness session id to resume when the Playbook enables
    /// `session_reuse`; absent starts a fresh session.
    pub resume_session_id: Option<&'a str>,
    /// Trigger variables added to the curated child environment.
    pub env: &'a BTreeMap<String, String>,
    /// Daemon environment variables explicitly allowlisted for this execution.
    pub env_passthrough: &'a [String],
    /// Harness settings for the workspace-local `opencode.json`.
    pub harness: &'a HarnessConfig,
    /// Wall-clock budget for the execution.
    pub timeout: DurationSpec,
    /// The cycle's cancellation flag; the Harness stops when it is cancelled.
    pub cancel: &'a CancellationToken,
}

/// Reference to one execution a Harness has started.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutionHandle {
    run: RunId,
    harness_session_id: String,
}

impl ExecutionHandle {
    /// A handle for `run`, identified inside the Harness by its session id.
    ///
    /// # Errors
    ///
    /// Returns [`ExecutionError::InvalidSessionId`] when the session id is
    /// blank, since an empty handle could never be resumed.
    pub fn new(run: RunId, harness_session_id: impl Into<String>) -> Result<Self, ExecutionError> {
        let harness_session_id = harness_session_id.into();
        let trimmed = harness_session_id.trim();
        if trimmed.is_empty() {
            return Err(ExecutionError::InvalidSessionId);
        }
        Ok(Self {
            run,
            harness_session_id: trimmed.to_owned(),
        })
    }

    /// The Run this execution belongs to.
    pub fn run(&self) -> &RunId {
        &self.run
    }

    /// The session id inside the Harness.
    pub fn harness_session_id(&self) -> &str {
        &self.harness_session_id
    }
}

/// How a finished agent execution ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionStatus {
    /// The Harness completed its work.
    Succeeded,
    /// The Harness reported a failure.
    Failed(String),
    /// The execution exceeded its timeout and was stopped.
    TimedOut,
    /// The execution was cancelled before it finished.
    Cancelled,
}

/// What a finished agent execution reported.
///
/// Usage is carried whatever the status: a failed, timed-out or cancelled
/// execution has still consumed tokens and cost.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionOutcome {
    /// The session id inside the Harness.
    pub harness_session_id: String,
    /// How the execution ended.
    pub status: ExecutionStatus,
    /// Optional one-line outcome reported by the Harness.
    pub summary: Option<String>,
    /// Tokens the Harness measured, when it reports them.
    pub tokens: Option<u64>,
    /// Cost the Harness measured, when it reports it.
    pub cost: Option<f64>,
}

/// Why an agent execution could not be started or observed.
///
/// A completed execution that failed or timed out is not an error: it is an
/// [`ExecutionOutcome`] with the matching [`ExecutionStatus`], so its usage is
/// preserved. This type is reserved for transport and start failures.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ExecutionError {
    /// The Harness refused to start the execution.
    #[error("the harness could not start: {0}")]
    Start(String),
    /// The Harness process could not be observed after it started.
    #[error("the harness execution could not be observed: {0}")]
    Transport(String),
    /// The execution exceeded its timeout before a handle existed.
    #[error("the harness execution exceeded its timeout")]
    TimedOut,
    /// The execution was cancelled before it produced a handle.
    #[error("the harness execution was cancelled")]
    Cancelled,
    /// The Harness returned a blank session id.
    #[error("the harness returned an empty session id")]
    InvalidSessionId,
}

/// Execution of agent prompts through a Harness.
///
/// `start` registers one execution and returns its handle; `wait` blocks until
/// it ends, observing the [`CancellationToken`] carried by the start request;
/// `cancel` asks it to stop. The handle carries the Harness session id so the
/// caller can store it on the Run before waiting.
pub trait ExecutionPort {
    /// Start one execution and return its handle.
    ///
    /// The request carries the cycle's [`CancellationToken`]; the adapter keeps
    /// it and stops the execution when `wait` observes it cancelled. A token
    /// already cancelled before a handle exists returns
    /// [`ExecutionError::Cancelled`].
    fn start(&mut self, request: ExecutionRequest<'_>) -> Result<ExecutionHandle, ExecutionError>;

    /// Block until the execution ends.
    ///
    /// A failed, timed-out or cancelled execution is an `Ok` outcome with the
    /// corresponding [`ExecutionStatus`]. Only a transport failure, or a
    /// cancellation before a handle existed, is an error.
    fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError>;

    /// Ask the execution to stop; already finished executions are not an error.
    fn cancel(&mut self, handle: &ExecutionHandle) -> Result<(), ExecutionError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_stays_directly_under_the_runs_root() {
        let run = RunId::new("run-1").unwrap();
        let root = Path::new("/tmp/ruche/runs");
        let workspace = Workspace::under(root, &run);

        let expected = root.join(run.as_str());
        assert_eq!(workspace.path(), expected);
        assert_eq!(workspace.path().parent(), Some(root));
        assert_eq!(
            workspace.to_string(),
            expected.to_string_lossy().into_owned()
        );
    }

    #[test]
    fn store_errors_keep_their_message() {
        assert_eq!(
            StoreError::backend("disk full"),
            StoreError::Backend("disk full".to_owned())
        );
        assert_eq!(
            StoreError::corrupt("bad row"),
            StoreError::Corrupt("bad row".to_owned())
        );
    }

    #[test]
    fn cancelling_a_token_is_shared_between_clones_and_permanent() {
        let token = CancellationToken::new();
        let clone = token.clone();
        assert!(!token.is_cancelled());
        assert_eq!(token.stop_reason(), None);

        clone.cancel();

        assert!(token.is_cancelled());
        assert!(clone.is_cancelled());
        assert_eq!(token.stop_reason(), Some(StopReason::Shutdown));
        token.cancel();
        assert!(token.is_cancelled());
    }

    #[test]
    fn the_first_stop_reason_wins() {
        let human_first = CancellationToken::new();
        human_first.stop(StopReason::HumanCancel);
        human_first.stop(StopReason::Shutdown);
        human_first.cancel();
        assert_eq!(human_first.stop_reason(), Some(StopReason::HumanCancel));

        let shutdown_first = CancellationToken::new();
        shutdown_first.cancel();
        shutdown_first.stop(StopReason::HumanCancel);
        assert_eq!(shutdown_first.stop_reason(), Some(StopReason::Shutdown));
    }

    #[test]
    fn an_execution_handle_names_its_run_and_session() {
        let run = RunId::new("run-1").unwrap();
        let handle = ExecutionHandle::new(run.clone(), " session-1 ").unwrap();

        assert_eq!(handle.run(), &run);
        assert_eq!(handle.harness_session_id(), "session-1");
        assert_eq!(handle, ExecutionHandle::new(run, "session-1").unwrap());
        assert_eq!(
            ExecutionHandle::new(RunId::new("run-1").unwrap(), "  "),
            Err(ExecutionError::InvalidSessionId)
        );
    }
}

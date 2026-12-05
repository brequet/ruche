//! Ports the inner layers own and the adapters implement.
//!
//! A port is a small trait: the application decides when it needs the outside
//! world, and the adapter decides how to reach it. Nothing here performs I/O.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

use thiserror::Error;

use crate::domain::{
    Candidate, Correlation, DurationSpec, ResourceKey, Run, RunId, TriggerAudit, TriggerSpec,
};

/// Current time as the application sees it.
pub trait Clock {
    /// Seconds since the Unix epoch.
    fn now_secs(&self) -> u64;
}

/// Source of unique Run identifiers.
pub trait IdGenerator {
    /// Allocate the identifier of the next Run.
    fn next_run_id(&mut self) -> RunId;
}

/// Why the persistent store failed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StoreError {
    /// The backend refused the operation.
    #[error("the store failed: {0}")]
    Backend(String),
    /// A stored record could not be decoded into a domain value.
    #[error("a stored record is corrupt: {0}")]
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
/// The daemon is the only writer; the application layer owns the operations it
/// needs, and the adapter owns the storage format.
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
pub trait SourcePort {
    /// Observe one trigger and return what it currently surfaces.
    fn poll(&mut self, trigger: &TriggerSpec) -> Result<Vec<Candidate>, SourceError>;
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
    /// Variables added to the inherited environment.
    pub env: &'a BTreeMap<String, String>,
    /// Wall-clock budget for the command.
    pub timeout: DurationSpec,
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
}

/// Deterministic execution of shell scripts and hooks.
pub trait ShellPort {
    /// The Workspace this Run's commands will use.
    fn workspace(&self, run: &RunId) -> Workspace;

    /// Execute one command to completion, or until its timeout.
    fn run(&mut self, command: ShellCommand<'_>) -> Result<ShellOutcome, ShellError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_stays_directly_under_the_runs_root() {
        let run = RunId::new("run-1").unwrap();
        let root = Path::new("/tmp/ruche/runs");
        let workspace = Workspace::under(root, &run);

        assert_eq!(workspace.path(), root.join(run.as_str()));
        assert_eq!(workspace.path().parent(), Some(root));
        assert_eq!(workspace.to_string(), "/tmp/ruche/runs/run-1");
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
}

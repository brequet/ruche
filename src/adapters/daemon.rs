//! The `ruche serve` Daemon lifecycle.

use std::path::PathBuf;

use thiserror::Error;

use crate::adapters::api::DEFAULT_PORT;

/// Options for starting the Daemon (`ruche serve`).
#[derive(Debug, Clone)]
pub struct ServeOptions {
    /// Path to `config.yaml`.
    pub config_path: PathBuf,
    /// Directory containing `*.md` Playbooks.
    pub playbooks_dir: PathBuf,
    /// Path to the `.ruche/` state directory.
    pub state_dir: PathBuf,
    /// Loopback TCP port to bind (`127.0.0.1:<port>`).
    pub port: u16,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            config_path: PathBuf::from("config.yaml"),
            playbooks_dir: PathBuf::from("playbooks"),
            state_dir: PathBuf::from(".ruche"),
            port: DEFAULT_PORT,
        }
    }
}

/// Run the Daemon until `SIGINT` or `SIGTERM` arrives.
///
/// # Errors
///
/// Returns [`DaemonError`] if locking, SQLite initialization, configuration or
/// Playbook loading, or server binding fails.
pub fn serve(_options: ServeOptions) -> Result<(), DaemonError> {
    Ok(())
}

/// Why the Daemon could not start or stopped with an error.
#[derive(Debug, Error)]
pub enum DaemonError {
    /// Failed to acquire the `.ruche/` lock.
    #[error(transparent)]
    Lock(#[from] crate::adapters::lockfile::LockError),
    /// Failed to open or initialize SQLite.
    #[error(transparent)]
    Sqlite(#[from] crate::adapters::sqlite::SqliteStoreError),
    /// Store recovery or persistence failed.
    #[error(transparent)]
    Orchestrator(#[from] crate::app::OrchestratorError),
    /// Configuration or Playbook file I/O failed.
    #[error("cannot read `{path}`: {source}")]
    Io {
        /// Offending path.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// `config.yaml` failed parsing or environment resolution.
    #[error("invalid configuration `{path}`: {source}")]
    Config {
        /// Offending path.
        path: PathBuf,
        /// Underlying parse error.
        #[source]
        source: crate::domain::ConfigParseError,
    },
    /// A Playbook failed parsing or environment resolution.
    #[error("invalid Playbook `{path}`: {source}")]
    Playbook {
        /// Offending path.
        path: PathBuf,
        /// Underlying parse error.
        #[source]
        source: crate::domain::PlaybookParseError,
    },
    /// Two Playbooks declared the same `name`.
    #[error("duplicate Playbook name `{name}` in `{path}`")]
    DuplicatePlaybook {
        /// Duplicated Playbook name.
        name: String,
        /// Offending file path.
        path: PathBuf,
    },
    /// The HTTP listener or runtime failed.
    #[error("daemon runtime failed: {0}")]
    Runtime(String),
}

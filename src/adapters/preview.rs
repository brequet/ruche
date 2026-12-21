//! `ruche preview`: poll Sources once and print trigger decisions.
//!
//! The command is read-only by construction: it never starts a Run, never runs
//! a hook, never writes SQLite and never mutates the selected state directory.
//!
//! When `$RUCHE_URL` answers `GET /api/state` with the canonical selected
//! directory, historical Runs come from the live Daemon over HTTP. Otherwise
//! preview reads an offline snapshot: committed WAL data is copied to a private
//! temporary directory before SQLite opens it, and an absent database means
//! explicit empty history. A reachable Daemon that cannot prove which directory
//! it owns is an error, as is an existing database that cannot be read.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use thiserror::Error;

use crate::adapters::api_store::ApiStore;
use crate::adapters::http_client::{HttpClient, HttpClientError};
use crate::adapters::loader::{self, LoadError, SystemClock};
use crate::adapters::sources::{SourceRegistry, configured_registry};
use crate::adapters::sqlite::{DATABASE_FILE, SqliteStore, SqliteStoreError};
use crate::app::{Clock, SourceError, StoreError, StorePort, preview_candidates};
use crate::domain::{Config, Playbook, SkipReason, TriggerDecision};

/// Files to preview and how.
#[derive(Debug, Clone)]
pub struct PreviewOptions {
    /// Path to `config.yaml`.
    pub config_path: PathBuf,
    /// Playbook files or directories to preview.
    pub playbook_paths: Vec<PathBuf>,
    /// Path to the `.ruche/` state directory, read only when it exists.
    pub state_dir: PathBuf,
    /// Print the rendered prompt of every Candidate of an `opencode` Playbook.
    pub show_prompt: bool,
}

/// Poll every selected Playbook once and print what the Daemon would decide.
///
/// # Errors
///
/// Returns [`PreviewError`] when configuration or a Playbook cannot be loaded,
/// when a configured Source cannot be built, or when at least one Playbook
/// cannot be polled.
pub fn run(options: PreviewOptions) -> Result<(), PreviewError> {
    let config = loader::load_config(&options.config_path)?;
    let playbooks = loader::load_playbook_selection(&options.playbook_paths)?;
    if playbooks.is_empty() {
        return Err(PreviewError::NoPlaybooks);
    }

    let clock = Arc::new(SystemClock);
    let registry = configured_registry(&config, Arc::clone(&clock))?;
    let history = History::open(&options.state_dir)?;
    println!("history: {}", history.description);
    println!("scope: read-only; no Run, hook or SQLite write is performed");

    let mut failures = 0usize;
    for playbook in &playbooks {
        println!();
        println!(
            "playbook: {} ({})",
            playbook.name(),
            playbook.runner().as_str()
        );
        if let Err(error) = report_playbook(
            &registry,
            &config,
            history.store.as_ref(),
            clock.as_ref(),
            playbook,
            options.show_prompt,
        ) {
            println!("  error: {error}");
            failures += 1;
        }
    }

    if failures == 0 {
        Ok(())
    } else {
        Err(PreviewError::PollFailed {
            playbooks: failures,
        })
    }
}

/// Poll one Playbook and print every Candidate with its decision.
fn report_playbook(
    registry: &SourceRegistry,
    config: &Config,
    history: &dyn StorePort,
    clock: &SystemClock,
    playbook: &Playbook,
    show_prompt: bool,
) -> Result<(), PreviewError> {
    if !registry.supports(playbook) {
        return Err(PreviewError::UnsupportedSource {
            sources: registry.missing_sources(playbook).join(", "),
        });
    }

    let candidates = registry.poll(playbook)?;
    if candidates.is_empty() {
        println!("  no Candidates (every trigger was silent)");
        return Ok(());
    }

    let now = clock.now_secs();
    let previews = preview_candidates(history, clock, playbook, &candidates, config, show_prompt)?;
    for (candidate, preview) in candidates.iter().zip(previews) {
        println!("  candidate: {}", candidate.resource_key);
        let fingerprint = candidate.state_fingerprint.to_string();
        println!(
            "    fingerprint: {} ({} chars)",
            short_fingerprint(&fingerprint),
            fingerprint.chars().count()
        );
        println!("    reasons: {}", format_reasons(&candidate.reasons));
        println!("    decision: {}", format_decision(&preview.decision, now));

        if let Some(prompt) = preview.prompt {
            match prompt {
                Ok(prompt) => {
                    println!("    prompt: {} characters", prompt.chars().count());
                    for line in prompt.lines() {
                        println!("      {line}");
                    }
                }
                Err(error) => println!("    prompt error: {error}"),
            }
        }
    }
    Ok(())
}

/// Historical Runs, read from `.ruche/` without touching it.
///
/// An absent database is explicit empty history. An existing database that
/// cannot be read is an error: guessing with empty history could print `FIRE`
/// for a Run the Daemon already recorded.
struct History {
    /// Declared before `snapshot` so SQLite closes the copy before the
    /// private directory is removed.
    store: Box<dyn StorePort>,
    description: String,
    _snapshot: Option<Snapshot>,
}

impl History {
    /// Open history read-only, or fall back to empty history only when absent.
    fn open(state_dir: &Path) -> Result<Self, PreviewError> {
        let path = state_dir.join(DATABASE_FILE);
        if let Some((store, description)) = daemon_history(state_dir)? {
            return Ok(Self {
                store: Box::new(store),
                description,
                _snapshot: None,
            });
        }
        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                let is_file = if metadata.file_type().is_symlink() {
                    fs::metadata(&path)
                        .map(|target| target.is_file())
                        .map_err(|error| {
                            history_error(
                                &path,
                                format!("its symlink target cannot be read: {error}"),
                            )
                        })?
                } else {
                    metadata.is_file()
                };
                if !is_file {
                    return Err(history_error(
                        &path,
                        "it exists but is not a regular file".to_owned(),
                    ));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Self::empty(format!(
                    "empty (`{}` does not exist; preview created nothing)",
                    path.display()
                ));
            }
            Err(error) => {
                return Err(history_error(
                    &path,
                    format!("its metadata cannot be read: {error}"),
                ));
            }
        }

        if state_dir.join(format!("{DATABASE_FILE}-wal")).is_file() {
            return Self::open_wal_snapshot(state_dir, &path);
        }

        let store = SqliteStore::open_read_only(state_dir).map_err(|error| {
            history_error(&path, format!("it cannot be opened read-only: {error}"))
        })?;
        let runs = store
            .list_runs(None, None)
            .map_err(|error| history_error(&path, format!("it cannot be decoded: {error}")))?;
        Ok(Self {
            description: format!(
                "read-only `{}` ({} stored Run(s))",
                path.display(),
                runs.len()
            ),
            store: Box::new(store),
            _snapshot: None,
        })
    }

    /// Copy the database and its WAL sidecars, then read the private copy.
    ///
    /// Opening the selected directory directly would checkpoint it, so preview
    /// never does. The copy lives in a private temporary directory that is
    /// removed when the report ends.
    fn open_wal_snapshot(state_dir: &Path, path: &Path) -> Result<Self, PreviewError> {
        let snapshot = Snapshot::copy(state_dir)?;
        let database = snapshot.database();
        let store = SqliteStore::open_snapshot(&database).map_err(|error| {
            history_error(
                path,
                format!(
                    "its WAL snapshot `{}` cannot be opened read-only: {error}",
                    database.display()
                ),
            )
        })?;
        let runs = store.list_runs(None, None).map_err(|error| {
            history_error(
                path,
                format!(
                    "its WAL snapshot `{}` cannot be decoded: {error}",
                    database.display()
                ),
            )
        })?;
        Ok(Self {
            description: format!(
                "read-only WAL snapshot of `{}` ({} stored Run(s); uncheckpointed commits included)",
                path.display(),
                runs.len()
            ),
            store: Box::new(store),
            _snapshot: Some(snapshot),
        })
    }

    /// Empty history backed by an in-memory database: no file is touched.
    fn empty(description: String) -> Result<Self, PreviewError> {
        Ok(Self {
            store: Box::new(SqliteStore::in_memory()?),
            description,
            _snapshot: None,
        })
    }
}

/// A private copy of one database and its WAL sidecars.
struct Snapshot {
    directory: PathBuf,
}

impl Snapshot {
    /// Copy `ruche.sqlite3`, `-wal` and, when present, `-shm` into a fresh
    /// private directory under the system temporary directory.
    fn copy(state_dir: &Path) -> Result<Self, PreviewError> {
        let database = state_dir.join(DATABASE_FILE);
        let directory = create_private_directory().map_err(|error| {
            history_error(
                &database,
                format!("a private snapshot directory cannot be created: {error}"),
            )
        })?;
        let snapshot = Self { directory };

        snapshot.copy_file(&database, DATABASE_FILE)?;
        for suffix in ["-wal", "-shm"] {
            let name = format!("{DATABASE_FILE}{suffix}");
            let source = state_dir.join(&name);
            if source.is_file() {
                snapshot.copy_file(&source, &name)?;
            }
        }
        Ok(snapshot)
    }

    fn copy_file(&self, source: &Path, name: &str) -> Result<(), PreviewError> {
        let target = self.directory.join(name);
        fs::copy(source, &target).map_err(|error| {
            history_error(
                source,
                format!(
                    "it cannot be copied to the private snapshot `{}`: {error}",
                    target.display()
                ),
            )
        })?;
        Ok(())
    }

    fn database(&self) -> PathBuf {
        self.directory.join(DATABASE_FILE)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

/// Create a fresh directory only its owner can read, retrying on a name
/// collision.
fn create_private_directory() -> io::Result<PathBuf> {
    static NEXT: AtomicU64 = AtomicU64::new(0);

    let builder = private_directory_builder();

    for _ in 0..16 {
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("ruche-preview-{}-{sequence}", std::process::id()));
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "no unique preview snapshot directory is available",
    ))
}

#[cfg(unix)]
fn private_directory_builder() -> fs::DirBuilder {
    use std::os::unix::fs::DirBuilderExt;

    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder
}

#[cfg(not(unix))]
fn private_directory_builder() -> fs::DirBuilder {
    fs::DirBuilder::new()
}

/// Read history from a Daemon, but only when it owns the selected directory.
///
/// `Ok(None)` means the Daemon is unreachable or serves another state
/// directory: the caller then reads the selected directory offline. A
/// reachable Daemon that cannot prove which directory it owns is an error, not
/// a reason to guess from a possibly stale snapshot.
fn daemon_history(state_dir: &Path) -> Result<Option<(ApiStore, String)>, PreviewError> {
    let client = HttpClient::from_env().map_err(|error| PreviewError::DaemonState {
        url: crate::adapters::api::default_ruche_url(),
        reason: error.to_string(),
    })?;

    let state = match client.state() {
        Ok(state) => state,
        Err(HttpClientError::Unreachable { .. }) => return Ok(None),
        Err(error) => {
            return Err(PreviewError::DaemonState {
                url: client.base_url().to_owned(),
                reason: error.to_string(),
            });
        }
    };

    let reported = state.state_dir.trim();
    if reported.is_empty() || Path::new(reported).is_relative() {
        return Err(PreviewError::DaemonState {
            url: client.base_url().to_owned(),
            reason: format!(
                "it reported a non-canonical state directory `{}`",
                state.state_dir
            ),
        });
    }

    let selected = match fs::canonicalize(state_dir) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(PreviewError::DaemonState {
                url: client.base_url().to_owned(),
                reason: format!(
                    "cannot canonicalize the selected state directory `{}`: {error}",
                    state_dir.display()
                ),
            });
        }
    };

    if selected != Path::new(reported) {
        return Ok(None);
    }

    let description = format!("daemon `{}` (`{reported}`)", client.base_url());
    Ok(Some((ApiStore::new(client, state.active_run), description)))
}

fn history_error(path: &Path, reason: String) -> PreviewError {
    PreviewError::History {
        path: path.to_path_buf(),
        reason,
    }
}

/// The first few characters of a fingerprint are enough to tell Candidates
/// apart in a report; the full length is printed next to it.
fn short_fingerprint(fingerprint: &str) -> &str {
    fingerprint.get(..12).unwrap_or(fingerprint)
}

fn format_reasons(reasons: &[String]) -> String {
    if reasons.is_empty() {
        "-".to_owned()
    } else {
        reasons.join(", ")
    }
}

/// Render a decision as `FIRE (attempt N)` or `SKIP (<reason>)`.
fn format_decision(decision: &TriggerDecision, now: u64) -> String {
    match decision {
        TriggerDecision::Fire { attempt } => format!("FIRE (attempt {attempt})"),
        TriggerDecision::Skip(reason) => format!("SKIP ({})", skip_description(reason, now)),
    }
}

fn skip_description(reason: &SkipReason, now: u64) -> String {
    match reason {
        SkipReason::SlotBusy => "an active Run holds the execution slot".to_owned(),
        SkipReason::AlreadySucceeded => "this StateFingerprint already succeeded".to_owned(),
        SkipReason::Cancelled => "this StateFingerprint was cancelled".to_owned(),
        SkipReason::InterruptedLoop {
            interruptions,
            max_interruptions,
        } => format!(
            "{interruptions} consecutive interrupted runs on this StateFingerprint reached the cap of {max_interruptions}"
        ),
        SkipReason::AttemptsExhausted {
            attempts,
            max_attempts,
        } => format!("attempts exhausted ({attempts}/{max_attempts})"),
        SkipReason::ResourceBudgetExhausted {
            total_runs,
            max_runs_per_resource,
        } => format!("resource budget exhausted ({total_runs}/{max_runs_per_resource})"),
        SkipReason::InCooldown { until } => format!(
            "cooldown until {until} ({}s remaining)",
            until.saturating_sub(now)
        ),
    }
}

/// Why `ruche preview` could not finish.
#[derive(Debug, Error)]
pub enum PreviewError {
    /// Configuration or a Playbook could not be loaded.
    #[error(transparent)]
    Load(#[from] LoadError),
    /// The in-memory empty-history store could not be prepared.
    #[error(transparent)]
    Sqlite(#[from] SqliteStoreError),
    /// A Source could not be built.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// Historical Runs could not be read during the report.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// An existing state directory cannot provide trustworthy history.
    #[error("cannot read the history of `{path}`: {reason}")]
    History {
        /// Database that could not be read.
        path: PathBuf,
        /// Why it could not be read.
        reason: String,
    },
    /// A reachable Daemon did not prove which state directory it owns.
    #[error("cannot verify the daemon at `{url}`: {reason}")]
    DaemonState {
        /// Daemon base URL.
        url: String,
        /// Why its state could not be verified.
        reason: String,
    },
    /// The selection contained no Playbook.
    #[error("no Playbook found in the given paths")]
    NoPlaybooks,
    /// A Playbook trigger has no configured Source.
    #[error("no Source is configured for {sources}")]
    UnsupportedSource {
        /// Missing trigger namespaces.
        sources: String,
    },
    /// At least one Playbook could not be polled.
    #[error("{playbooks} Playbook(s) could not be polled")]
    PollFailed {
        /// How many Playbooks failed.
        playbooks: usize,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shortens_a_fingerprint_to_twelve_characters() {
        assert_eq!(short_fingerprint("0123456789abcdef"), "0123456789ab");
        assert_eq!(short_fingerprint("short"), "short");
    }

    #[test]
    fn formats_fire_and_skip_decisions() {
        assert_eq!(
            format_decision(&TriggerDecision::Fire { attempt: 2 }, 1_000),
            "FIRE (attempt 2)"
        );
        assert_eq!(
            format_decision(&TriggerDecision::Skip(SkipReason::AlreadySucceeded), 1_000),
            "SKIP (this StateFingerprint already succeeded)"
        );
        assert_eq!(
            format_decision(
                &TriggerDecision::Skip(SkipReason::AttemptsExhausted {
                    attempts: 3,
                    max_attempts: 3
                }),
                1_000
            ),
            "SKIP (attempts exhausted (3/3))"
        );
        assert_eq!(
            format_decision(
                &TriggerDecision::Skip(SkipReason::InCooldown { until: 1_060 }),
                1_000
            ),
            "SKIP (cooldown until 1060 (60s remaining))"
        );
        assert_eq!(
            format_decision(
                &TriggerDecision::Skip(SkipReason::InterruptedLoop {
                    interruptions: 3,
                    max_interruptions: 3
                }),
                1_000
            ),
            "SKIP (3 consecutive interrupted runs on this StateFingerprint reached the cap of 3)"
        );
    }

    #[test]
    fn joins_reasons_or_prints_a_dash() {
        assert_eq!(format_reasons(&[]), "-");
        assert_eq!(
            format_reasons(&["ci_failed".to_owned(), "assigned".to_owned()]),
            "ci_failed, assigned"
        );
    }
}

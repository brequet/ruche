//! `ruche preview`: poll Sources once and print trigger decisions.
//!
//! The command is read-only by construction: it never starts a Run, never runs
//! a hook, never writes SQLite and never requires the Daemon. Historical Runs
//! are read from an immutable snapshot of `.ruche/ruche.sqlite3`; when the file
//! is absent, decisions use empty history.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use thiserror::Error;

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
            &history.store,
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
    history: &SqliteStore,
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
/// The store is always present: an absent or unreadable database falls back to
/// an in-memory store holding empty history, so opening it creates nothing.
struct History {
    store: SqliteStore,
    description: String,
}

impl History {
    /// Open an immutable snapshot, or fall back to empty history with a reason.
    fn open(state_dir: &Path) -> Result<Self, PreviewError> {
        let path = state_dir.join(DATABASE_FILE);
        if !path.is_file() {
            return Self::empty(format!(
                "empty (`{}` does not exist; preview created nothing)",
                path.display()
            ));
        }

        let wal_pending = state_dir.join(format!("{DATABASE_FILE}-wal")).is_file();
        match SqliteStore::open_read_only(state_dir) {
            Ok(store) => match store.list_runs(None, None) {
                Ok(runs) => {
                    let mut description = format!(
                        "read-only `{}` ({} stored Run(s))",
                        path.display(),
                        runs.len()
                    );
                    if wal_pending {
                        description.push_str(
                            "; WAL sidecar ignored, so uncheckpointed Runs may be missing",
                        );
                    }
                    Ok(Self { store, description })
                }
                Err(error) => Self::unreadable(&path, error),
            },
            Err(error) => Self::unreadable(&path, error),
        }
    }

    /// Empty history backed by an in-memory database: no file is touched.
    fn empty(description: String) -> Result<Self, PreviewError> {
        Ok(Self {
            store: SqliteStore::in_memory()?,
            description,
        })
    }

    fn unreadable(path: &Path, error: impl std::fmt::Display) -> Result<Self, PreviewError> {
        Self::empty(format!(
            "empty (`{}` could not be read read-only: {error})",
            path.display()
        ))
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

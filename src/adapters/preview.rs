//! `ruche preview`: poll Sources once and print trigger decisions.
//!
//! The command is read-only by construction: it never starts a Run, never runs
//! a hook, never writes SQLite and never requires the Daemon. Historical Runs
//! are read from an immutable snapshot of `.ruche/ruche.sqlite3`; when the file
//! is absent, decisions use empty history.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

use crate::adapters::daemon::{self, DaemonError};
use crate::adapters::sources::{SourceRegistry, configured_registry};
use crate::adapters::sqlite::{DATABASE_FILE, SqliteStore};
use crate::app::{Clock, SourceError, StoreError, StorePort, render_agent_prompt};
use crate::domain::{
    Candidate, Config, Correlation, Playbook, Run, RunnerKind, SkipReason, TriggerDecision,
    TriggerPolicy, TriggerSpec, decide,
};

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
    let config = daemon::load_config(&options.config_path)?;
    let playbooks = load_selected(&options.playbook_paths)?;
    if playbooks.is_empty() {
        return Err(PreviewError::NoPlaybooks);
    }

    let clock = Arc::new(SystemClock);
    let registry = configured_registry(&config, Arc::clone(&clock))?;
    let history = History::open(&options.state_dir);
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
            &history,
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
    history: &History,
    clock: &SystemClock,
    playbook: &Playbook,
    show_prompt: bool,
) -> Result<(), PreviewError> {
    if !registry.supports(playbook) {
        let registered: BTreeSet<&str> = registry.namespaces().collect();
        let missing: BTreeSet<&str> = playbook
            .triggers()
            .iter()
            .map(TriggerSpec::source)
            .filter(|source| !registered.contains(*source))
            .collect();
        return Err(PreviewError::UnsupportedSource {
            sources: missing.into_iter().collect::<Vec<_>>().join(", "),
        });
    }

    let candidates = registry.poll(playbook)?;
    if candidates.is_empty() {
        println!("  no Candidates (every trigger was silent)");
        return Ok(());
    }

    let policy = TriggerPolicy::new(
        playbook.max_attempts(),
        config.limits().max_runs_per_resource(),
        playbook
            .cooldown()
            .map(|cooldown| cooldown.as_secs())
            .unwrap_or(0),
    )
    .map_err(|error| PreviewError::Policy(error.to_string()))?;

    let has_active_run = history.has_active_run();
    for candidate in &candidates {
        println!("  candidate: {}", candidate.resource_key);
        let fingerprint = candidate.state_fingerprint.to_string();
        println!(
            "    fingerprint: {} ({} chars)",
            short_fingerprint(&fingerprint),
            fingerprint.chars().count()
        );
        println!("    reasons: {}", format_reasons(&candidate.reasons));

        let runs = history.runs_for(playbook.name(), candidate)?;
        let now = clock.now_secs();
        let decision = decide(candidate, policy, now, has_active_run, &runs);
        println!("    decision: {}", format_decision(&decision, now));

        if show_prompt && playbook.runner() == RunnerKind::Opencode {
            // The decision is Playbook-scoped, but Hydration sees every Run of
            // the resource, whichever Playbook produced it.
            let prompt_runs = history.runs_for_resource(candidate)?;
            let correlations = history.correlations_for(candidate)?;
            match render_agent_prompt(playbook, candidate, config, &prompt_runs, &correlations) {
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

/// Load every selected Playbook file, or every `*.md` inside a selected
/// directory, and refuse duplicate names.
fn load_selected(paths: &[PathBuf]) -> Result<Vec<Playbook>, PreviewError> {
    let mut playbooks = Vec::new();
    let mut seen = BTreeSet::new();

    for path in paths {
        let metadata = fs::metadata(path).map_err(|source| PreviewError::Read {
            path: path.clone(),
            source,
        })?;
        let loaded = if metadata.is_dir() {
            daemon::load_playbooks(path)?
        } else if metadata.is_file() {
            vec![daemon::load_playbook(path)?]
        } else {
            return Err(PreviewError::UnsupportedPath { path: path.clone() });
        };

        for playbook in loaded {
            if !seen.insert(playbook.name().to_owned()) {
                return Err(PreviewError::DuplicatePlaybook {
                    name: playbook.name().to_owned(),
                    path: path.clone(),
                });
            }
            playbooks.push(playbook);
        }
    }

    Ok(playbooks)
}

/// Historical Runs, read from `.ruche/` without touching it.
struct History {
    store: Option<SqliteStore>,
    description: String,
}

impl History {
    /// Open an immutable snapshot, or fall back to empty history with a reason.
    fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(DATABASE_FILE);
        if !path.is_file() {
            return Self {
                store: None,
                description: format!(
                    "empty (`{}` does not exist; preview created nothing)",
                    path.display()
                ),
            };
        }

        let wal_pending = state_dir.join(format!("{DATABASE_FILE}-wal")).is_file();
        match SqliteStore::open_read_only(state_dir) {
            Ok(store) => match store.list_runs(None, None) {
                Ok(runs) => {
                    let mut description = format!(
                        "read-only `{}` ({} recorded Run(s))",
                        path.display(),
                        runs.len()
                    );
                    if wal_pending {
                        description.push_str(
                            "; WAL sidecar ignored, so uncheckpointed Runs may be missing",
                        );
                    }
                    Self {
                        store: Some(store),
                        description,
                    }
                }
                Err(error) => Self::unreadable(&path, error),
            },
            Err(error) => Self::unreadable(&path, error),
        }
    }

    fn unreadable(path: &Path, error: impl std::fmt::Display) -> Self {
        Self {
            store: None,
            description: format!(
                "empty (`{}` could not be read read-only: {error})",
                path.display()
            ),
        }
    }

    fn has_active_run(&self) -> bool {
        self.store
            .as_ref()
            .is_some_and(|store| store.has_active_run().unwrap_or(false))
    }

    fn runs_for(&self, playbook: &str, candidate: &Candidate) -> Result<Vec<Run>, StoreError> {
        match &self.store {
            Some(store) => store.list_runs_for_resource(playbook, &candidate.resource_key),
            None => Ok(Vec::new()),
        }
    }

    fn runs_for_resource(&self, candidate: &Candidate) -> Result<Vec<Run>, StoreError> {
        match &self.store {
            Some(store) => store.list_runs(None, Some(&candidate.resource_key)),
            None => Ok(Vec::new()),
        }
    }

    fn correlations_for(&self, candidate: &Candidate) -> Result<Vec<Correlation>, StoreError> {
        match &self.store {
            Some(store) => store.list_correlations(&candidate.resource_key),
            None => Ok(Vec::new()),
        }
    }
}

/// Wall-clock time as Unix seconds.
#[derive(Debug, Clone, Copy, Default)]
struct SystemClock;

impl Clock for SystemClock {
    fn now_secs(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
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
    Load(#[from] DaemonError),
    /// A Source could not be built.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// Historical Runs could not be read during the report.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// A selected path could not be read.
    #[error("cannot read `{path}`: {source}")]
    Read {
        /// The offending path.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: io::Error,
    },
    /// A selected path was neither a file nor a directory.
    #[error("`{path}` is neither a file nor a directory")]
    UnsupportedPath {
        /// The offending path.
        path: PathBuf,
    },
    /// The selection contained no Playbook.
    #[error("no Playbook found in the given paths")]
    NoPlaybooks,
    /// Two selected Playbooks declared the same name.
    #[error("duplicate Playbook name `{name}` selected from `{path}`")]
    DuplicatePlaybook {
        /// Duplicated Playbook name.
        name: String,
        /// Path that introduced the duplicate.
        path: PathBuf,
    },
    /// A Playbook trigger has no configured Source.
    #[error("no Source is configured for {sources}")]
    UnsupportedSource {
        /// Missing trigger namespaces.
        sources: String,
    },
    /// The Playbook's trigger policy is unusable.
    #[error("invalid trigger policy: {0}")]
    Policy(String),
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

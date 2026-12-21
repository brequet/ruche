//! The `ruche` command-line interface.
//!
//! `schema` and `validate` are offline. `serve` starts the Daemon; `link`,
//! `runs`, `run-summary`, `run`, `cancel`, `reset-budget` and `reload` are
//! short-lived CLI clients that call the Daemon HTTP API through `$RUCHE_URL`.

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;
use thiserror::Error;

use crate::adapters::LoadError;
use crate::adapters::api::{ReloadErrorResponse, RunDto, TranscriptDto};
use crate::adapters::daemon::{self, ServeOptions};
use crate::adapters::http_client::{HttpClient, HttpClientError};
use crate::adapters::loader;
use crate::adapters::preview::{self, PreviewOptions};
use crate::domain::{Config, Playbook, ResourceKey, RunId};

/// `ruche`: Playbook orchestrator for agentic engineering.
#[derive(Debug, Parser)]
#[command(name = "ruche", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print the JSON Schema of a Playbook frontmatter or of config.yaml.
    Schema {
        /// Which schema to print.
        #[arg(long, value_enum, default_value = "playbook")]
        target: SchemaTarget,
    },
    /// Check Playbook files and configuration files.
    Validate {
        /// Files or directories to check (Markdown Playbooks, config.yaml).
        #[arg(required = true, value_name = "PATH")]
        paths: Vec<PathBuf>,
    },
    /// Poll Sources once and print trigger decisions without starting Runs.
    Preview {
        /// Path to `config.yaml`.
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
        /// Playbook files or directories to preview.
        #[arg(required = true, value_name = "PLAYBOOK")]
        playbooks: Vec<PathBuf>,
        /// Path to the `.ruche/` state directory (read read-only when present).
        #[arg(long, default_value = ".ruche")]
        state_dir: PathBuf,
        /// Print the rendered prompt of every Candidate of an `opencode` Playbook.
        #[arg(long)]
        show_prompt: bool,
    },
    /// Start the Daemon that owns `.ruche/` and serves the HTTP API.
    Serve {
        /// Path to `config.yaml`.
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
        /// Directory containing `*.md` Playbooks.
        #[arg(long, default_value = "playbooks")]
        playbooks: PathBuf,
        /// Path to the `.ruche/` state directory.
        #[arg(long, default_value = ".ruche")]
        state_dir: PathBuf,
        /// Loopback TCP port to bind.
        #[arg(long, default_value_t = crate::adapters::api::DEFAULT_PORT)]
        port: u16,
    },
    /// Link two resources with a Correlation.
    ///
    /// With `--json`, prints the CorrelationDto as JSON.
    Link {
        /// Pointing resource key (defaults to `$RUCHE_RESOURCE_KEY` when omitted).
        #[arg(long)]
        from: Option<String>,
        /// `<FROM> <TO>`, or `<TO>` when `--from` or `$RUCHE_RESOURCE_KEY` is set.
        #[arg(required = true, num_args = 1..=2, value_name = "RESOURCE_KEY")]
        keys: Vec<String>,
        /// Print the Correlation as JSON instead of a text line.
        #[arg(long)]
        json: bool,
    },
    /// List Runs stored by the Daemon, one concise row each.
    ///
    /// With `--json`, prints a JSON array of RunDto.
    Runs {
        /// Only Runs for one ResourceKey.
        #[arg(long)]
        resource: Option<String>,
        /// Only Runs of one Playbook.
        #[arg(long)]
        playbook: Option<String>,
        /// Print the Runs as a JSON array instead of rows.
        #[arg(long)]
        json: bool,
    },
    /// Print one Run in detail, including its Harness session and usage.
    ///
    /// With `--json`, prints the RunDto as JSON. Combined with `--transcript`,
    /// it prints `{"run": RunDto, "transcript": TranscriptDto}`; without
    /// `--json`, `--transcript` appends a bounded tail of the Run transcript.
    RunSummary {
        /// Run identifier.
        run_id: String,
        /// Print JSON on standard output.
        #[arg(long)]
        json: bool,
        /// Fetch and include the Run transcript (a bounded tail in text mode).
        #[arg(long)]
        transcript: bool,
    },
    /// Manually start a Run of a Playbook against one ResourceKey.
    ///
    /// With `--json`, prints the started RunDto as JSON.
    Run {
        /// Playbook name.
        playbook: String,
        /// Canonical ResourceKey the Run works on.
        #[arg(long)]
        resource: String,
        /// Print JSON on standard output.
        #[arg(long)]
        json: bool,
    },
    /// Cancel an active Run.
    ///
    /// With `--json`, prints the updated RunDto as JSON.
    Cancel {
        /// Run identifier.
        run_id: String,
        /// Print JSON on standard output.
        #[arg(long)]
        json: bool,
    },
    /// Reset one resource's Run budget for a Playbook.
    ///
    /// With `--json`, prints the applied reset marker as JSON.
    ResetBudget {
        /// Playbook name.
        playbook: String,
        /// Canonical ResourceKey whose budget is reset.
        #[arg(long)]
        resource: String,
        /// Print JSON on standard output.
        #[arg(long)]
        json: bool,
    },
    /// Reload Playbooks from the Daemon's Playbooks directory.
    ///
    /// With `--json`, prints the active Playbook names as JSON.
    Reload {
        /// Print JSON on standard output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum SchemaTarget {
    /// JSON Schema of a Markdown Playbook's YAML frontmatter.
    Playbook,
    /// JSON Schema of config.yaml.
    Config,
}

/// Parse arguments and execute one subcommand.
///
/// # Errors
///
/// Returns [`CliError`] when a path cannot be read, when a file is not a
/// Playbook or a configuration, when validation fails, when the Daemon cannot
/// be reached, or when an argument is not a valid key.
pub fn run() -> Result<(), CliError> {
    let cli = Cli::parse();
    match cli.command {
        Command::Schema { target } => print_schema(target),
        Command::Validate { paths } => validate(&paths),
        Command::Preview {
            config,
            playbooks,
            state_dir,
            show_prompt,
        } => {
            preview::run(PreviewOptions {
                config_path: config,
                playbook_paths: playbooks,
                state_dir,
                show_prompt,
            })?;
            Ok(())
        }
        Command::Serve {
            config,
            playbooks,
            state_dir,
            port,
        } => {
            daemon::serve(ServeOptions {
                config_path: config,
                playbooks_dir: playbooks,
                state_dir,
                port,
            })?;
            Ok(())
        }
        Command::Link { from, keys, json } => link(from.as_deref(), &keys, json),
        Command::Runs {
            resource,
            playbook,
            json,
        } => runs(resource.as_deref(), playbook.as_deref(), json),
        Command::RunSummary {
            run_id,
            json,
            transcript,
        } => run_summary(&run_id, json, transcript),
        Command::Run {
            playbook,
            resource,
            json,
        } => trigger_run(&playbook, &resource, json),
        Command::Cancel { run_id, json } => cancel(&run_id, json),
        Command::ResetBudget {
            playbook,
            resource,
            json,
        } => reset_budget(&playbook, &resource, json),
        Command::Reload { json } => reload(json),
    }
}

fn print_schema(target: SchemaTarget) -> Result<(), CliError> {
    let schema = match target {
        SchemaTarget::Playbook => Playbook::json_schema(),
        SchemaTarget::Config => Config::json_schema(),
    };
    println!("{}", serde_json::to_string_pretty(&schema)?);
    Ok(())
}

fn validate(paths: &[PathBuf]) -> Result<(), CliError> {
    let outcomes = loader::check(paths)?;

    let mut failures = 0usize;
    for outcome in outcomes {
        match outcome.result {
            Ok(()) => println!("ok    {}", outcome.path.display()),
            Err(error) => {
                eprintln!("fail  {}: {error}", outcome.path.display());
                failures += 1;
            }
        }
    }

    if failures == 0 {
        Ok(())
    } else {
        Err(CliError::ValidationFailed { failures })
    }
}

fn link(from_flag: Option<&str>, keys: &[String], json: bool) -> Result<(), CliError> {
    let env_key = std::env::var(crate::adapters::api::RUCHE_RESOURCE_KEY_ENV).ok();
    let (from, to) = resolve_link_keys(from_flag, keys, env_key.as_deref())?;
    let dto = HttpClient::from_env()?.create_correlation(&from, &to)?;
    if json {
        print_json(&dto)
    } else {
        println!("linked {} -> {}", dto.from, dto.to);
        Ok(())
    }
}

/// Resolve the pointing and linked ResourceKeys of `ruche link`.
///
/// Accepts two positional keys, `--from` plus one positional key, or one
/// positional key plus `$RUCHE_RESOURCE_KEY`.
fn resolve_link_keys(
    from_flag: Option<&str>,
    keys: &[String],
    env_resource_key: Option<&str>,
) -> Result<(ResourceKey, ResourceKey), CliError> {
    let (from_raw, to_raw) = match (from_flag, keys) {
        (Some(_), [_, _]) => return Err(CliError::ConflictingLinkSource),
        (Some(from), [to]) => (from.to_owned(), to.clone()),
        (None, [from, to]) => (from.clone(), to.clone()),
        (None, [to]) => {
            let from = env_resource_key.ok_or(CliError::MissingLinkSource)?;
            (from.to_owned(), to.clone())
        }
        _ => return Err(CliError::MissingLinkTarget),
    };

    Ok((parse_resource_key(&from_raw)?, parse_resource_key(&to_raw)?))
}

fn runs(resource: Option<&str>, playbook: Option<&str>, json: bool) -> Result<(), CliError> {
    let resource_key = resource.map(parse_resource_key).transpose()?;
    let runs = HttpClient::from_env()?.list_runs(playbook, resource_key.as_ref())?;
    if json {
        print_json(&runs)
    } else {
        print!("{}", format_runs(&runs));
        Ok(())
    }
}

fn run_summary(run_id: &str, json: bool, with_transcript: bool) -> Result<(), CliError> {
    let id = RunId::new(run_id).map_err(|source| CliError::InvalidRunId {
        value: run_id.to_owned(),
        source,
    })?;
    let client = HttpClient::from_env()?;
    let run = client.get_run(&id)?;
    let transcript = if with_transcript {
        Some(client.transcript(&id)?)
    } else {
        None
    };
    if json {
        match &transcript {
            Some(transcript) => print_json(&RunSummaryJson {
                run: &run,
                transcript,
            }),
            None => print_json(&run),
        }
    } else {
        print!("{}", format_run_summary(&run));
        if let Some(transcript) = &transcript {
            print!("{}", format_transcript_tail(transcript));
        }
        Ok(())
    }
}

fn trigger_run(playbook: &str, resource: &str, json: bool) -> Result<(), CliError> {
    let resource_key = parse_resource_key(resource)?;
    let run = HttpClient::from_env()?.trigger_run(playbook, &resource_key)?;
    if json {
        print_json(&run)
    } else {
        println!(
            "started {} for {} on {} (state: {})",
            run.id, run.playbook, run.resource_key, run.state
        );
        Ok(())
    }
}

fn cancel(run_id: &str, json: bool) -> Result<(), CliError> {
    let id = RunId::new(run_id).map_err(|source| CliError::InvalidRunId {
        value: run_id.to_owned(),
        source,
    })?;
    let run = HttpClient::from_env()?.cancel_run(&id)?;
    if json {
        print_json(&run)
    } else {
        if run.state == "cancelled" {
            println!("cancelled {}", run.id);
        } else {
            println!("cancel requested for {} (state: {})", run.id, run.state);
        }
        Ok(())
    }
}

fn reset_budget(playbook: &str, resource: &str, json: bool) -> Result<(), CliError> {
    let resource_key = parse_resource_key(resource)?;
    let reset = HttpClient::from_env()?.reset_budget(playbook, &resource_key)?;
    if json {
        print_json(&reset)
    } else {
        println!(
            "reset budget for Playbook `{}` on {} at {}",
            reset.playbook,
            reset.resource_key,
            reset
                .reset_at
                .map(|value| value.to_string())
                .unwrap_or_else(|| "-".to_owned())
        );
        Ok(())
    }
}

fn reload(json: bool) -> Result<(), CliError> {
    let client = HttpClient::from_env()?;
    match client.reload() {
        Ok(response) => {
            if json {
                print_json(&response)
            } else {
                println!(
                    "reloaded {} Playbook(s): {}",
                    response.playbooks.len(),
                    response.playbooks.join(", ")
                );
                Ok(())
            }
        }
        Err(HttpClientError::ReloadRejected {
            message, errors, ..
        }) => {
            let failures = errors.len();
            if json {
                print_json(&ReloadErrorResponse {
                    error: message,
                    errors,
                })?;
            } else {
                for error in &errors {
                    eprintln!("fail  {}: {}", error.path, error.error);
                }
            }
            Err(CliError::ReloadRejected { failures })
        }
        Err(error) => Err(CliError::Daemon(error)),
    }
}

fn print_json<T: Serialize>(value: &T) -> Result<(), CliError> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

/// JSON shape of `run-summary --json --transcript`.
#[derive(Debug, Serialize)]
struct RunSummaryJson<'a> {
    run: &'a RunDto,
    transcript: &'a TranscriptDto,
}

fn parse_resource_key(value: &str) -> Result<ResourceKey, CliError> {
    value
        .parse()
        .map_err(|source| CliError::InvalidResourceKey {
            value: value.to_owned(),
            source,
        })
}

/// Render Runs as one tab-separated line each, with optional details indented.
fn format_runs(runs: &[RunDto]) -> String {
    let mut output = String::new();
    for run in runs {
        output.push_str(&format!(
            "{}\t{}\t{}\t{}\n",
            run.id, run.playbook, run.resource_key, run.state
        ));
        if let Some(summary) = &run.summary {
            output.push_str(&format!("  summary: {summary}\n"));
        }
        if let Some(error) = &run.error {
            output.push_str(&format!("  error: {error}\n"));
        }
    }
    output
}

/// Render one Run as a readable multi-line summary.
fn format_run_summary(run: &RunDto) -> String {
    format!(
        "id: {}\nplaybook: {}\nrunner: {}\nharness_session: {}\nresource: {}\nfingerprint: {}\nstate: {}\nphase: {}\nstarted_at: {}\nended_at: {}\nsummary: {}\nerror: {}\ntokens: {}\ncost: {}\n",
        run.id,
        run.playbook,
        run.runner_kind,
        run.harness_session_id.as_deref().unwrap_or("-"),
        run.resource_key,
        run.state_fingerprint,
        run.state,
        run.phase.as_deref().unwrap_or("-"),
        run.started_at,
        run.ended_at
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_owned()),
        run.summary.as_deref().unwrap_or("-"),
        run.error.as_deref().unwrap_or("-"),
        run.tokens
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_owned()),
        run.cost
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_owned()),
    )
}

/// How many entries `run-summary --transcript` prints at most.
const TRANSCRIPT_TAIL_ENTRIES: usize = 20;

/// How many lines `run-summary --transcript` prints at most.
const TRANSCRIPT_TAIL_LINES: usize = 40;

/// Render a bounded tail of a Run transcript for `run-summary --transcript`.
fn format_transcript_tail(transcript: &TranscriptDto) -> String {
    if !transcript.exists || transcript.entries.is_empty() {
        return "transcript: none\n".to_owned();
    }

    let skipped_entries = transcript
        .entries
        .len()
        .saturating_sub(TRANSCRIPT_TAIL_ENTRIES);
    let mut lines: Vec<String> = Vec::new();
    for entry in transcript.entries.iter().skip(skipped_entries) {
        let label = if entry.truncated {
            format!("[{}/{}] (truncated)", entry.runner, entry.stream)
        } else {
            format!("[{}/{}]", entry.runner, entry.stream)
        };
        let mut parts = entry.text.lines();
        match parts.next() {
            Some(first) if !first.is_empty() => lines.push(format!("  {label} {first}")),
            _ => lines.push(format!("  {label}")),
        }
        for line in parts {
            lines.push(format!("    {line}"));
        }
    }
    let skipped_lines = lines.len().saturating_sub(TRANSCRIPT_TAIL_LINES);
    if skipped_lines > 0 {
        lines.drain(..skipped_lines);
    }

    let mut output = format!(
        "transcript: {} entries (truncated: {})\n",
        transcript.entries.len(),
        transcript.truncated
    );
    if skipped_entries > 0 || skipped_lines > 0 {
        output.push_str(&format!(
            "  ... omitted {skipped_entries} earlier entries and {skipped_lines} earlier lines\n"
        ));
    }
    for line in lines {
        output.push_str(&line);
        output.push('\n');
    }
    output
}

/// Why a CLI subcommand failed.
#[derive(Debug, Error)]
pub enum CliError {
    /// A path or input selected by an offline command could not be loaded.
    #[error(transparent)]
    Load(#[from] LoadError),
    /// At least one file failed validation.
    #[error("{failures} file(s) failed validation")]
    ValidationFailed {
        /// How many files failed.
        failures: usize,
    },
    /// JSON output could not be serialized.
    #[error("cannot serialize JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The Daemon could not start or stopped with an error.
    #[error(transparent)]
    Serve(#[from] daemon::DaemonError),
    /// `preview` could not load its inputs or poll a Playbook.
    #[error(transparent)]
    Preview(#[from] preview::PreviewError),
    /// A request to the Daemon failed.
    #[error(transparent)]
    Daemon(#[from] crate::adapters::http_client::HttpClientError),
    /// A resource key argument was not canonical.
    #[error("invalid resource key `{value}`: {source}")]
    InvalidResourceKey {
        /// The offending value.
        value: String,
        /// Why it is not a valid ResourceKey.
        #[source]
        source: crate::domain::ResourceKeyError,
    },
    /// A Run id argument was not valid.
    #[error("invalid run id `{value}`: {source}")]
    InvalidRunId {
        /// The offending value.
        value: String,
        /// Why it is not a valid RunId.
        #[source]
        source: crate::domain::RunIdError,
    },
    /// `link` had no pointing resource key.
    #[error("link needs a source resource key: pass `--from` or set `$RUCHE_RESOURCE_KEY`")]
    MissingLinkSource,
    /// `link` had no linked resource key.
    #[error("link needs a resource key to link to")]
    MissingLinkTarget,
    /// `link` received both `--from` and two positional keys.
    #[error("link takes either `--from` or two positional keys, not both")]
    ConflictingLinkSource,
    /// `reload` was rejected with at least one Playbook file error.
    #[error("reload rejected: {failures} Playbook file(s) have errors")]
    ReloadRejected {
        /// How many files failed.
        failures: usize,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_run() -> RunDto {
        RunDto {
            id: "run-1".to_owned(),
            playbook: "implement-ticket".to_owned(),
            runner_kind: "opencode".to_owned(),
            harness_session_id: Some("session-1".to_owned()),
            resource_key: "jira:SAM-123".to_owned(),
            state_fingerprint: "deadbeef".to_owned(),
            state: "succeeded".to_owned(),
            phase: None,
            started_at: 1_700_000_000,
            ended_at: Some(1_700_000_100),
            summary: Some("opened merge request".to_owned()),
            error: None,
            tokens: Some(1_200),
            cost: Some(0.03),
        }
    }

    fn sample_transcript() -> TranscriptDto {
        TranscriptDto {
            run_id: "run-1".to_owned(),
            exists: true,
            truncated: false,
            entries: vec![
                crate::adapters::api::TranscriptEntryDto {
                    runner: "shell".to_owned(),
                    stream: "stdout".to_owned(),
                    text: "before\n".to_owned(),
                    truncated: false,
                },
                crate::adapters::api::TranscriptEntryDto {
                    runner: "shell".to_owned(),
                    stream: "stdout".to_owned(),
                    text: "line one\nline two\n".to_owned(),
                    truncated: false,
                },
                crate::adapters::api::TranscriptEntryDto {
                    runner: "shell".to_owned(),
                    stream: "status".to_owned(),
                    text: "succeeded".to_owned(),
                    truncated: true,
                },
            ],
        }
    }

    #[test]
    fn preview_requires_at_least_one_playbook() {
        assert!(Cli::try_parse_from(["ruche", "preview"]).is_err());
    }

    #[test]
    fn parses_link_with_two_positionals() {
        let cli = Cli::try_parse_from([
            "ruche",
            "link",
            "jira:SAM-123",
            "gitlab:mr:group/project!42",
        ])
        .expect("parse link");
        match cli.command {
            Command::Link { from, keys, json } => {
                assert_eq!(from, None);
                assert_eq!(keys, ["jira:SAM-123", "gitlab:mr:group/project!42"]);
                assert!(!json);
            }
            other => panic!("expected Link, got {other:?}"),
        }
    }

    #[test]
    fn parses_link_with_from_flag() {
        let cli = Cli::try_parse_from([
            "ruche",
            "link",
            "--from",
            "jira:SAM-123",
            "gitlab:mr:group/project!42",
        ])
        .expect("parse link");
        match cli.command {
            Command::Link { from, keys, json } => {
                assert_eq!(from.as_deref(), Some("jira:SAM-123"));
                assert_eq!(keys, ["gitlab:mr:group/project!42"]);
                assert!(!json);
            }
            other => panic!("expected Link, got {other:?}"),
        }
    }

    #[test]
    fn parses_link_with_one_positional() {
        let cli = Cli::try_parse_from(["ruche", "link", "gitlab:mr:group/project!42"])
            .expect("parse link");
        match cli.command {
            Command::Link { from, keys, json } => {
                assert_eq!(from, None);
                assert_eq!(keys, ["gitlab:mr:group/project!42"]);
                assert!(!json);
            }
            other => panic!("expected Link, got {other:?}"),
        }
    }

    #[test]
    fn parses_link_with_json() {
        let cli = Cli::try_parse_from([
            "ruche",
            "link",
            "--json",
            "jira:SAM-123",
            "gitlab:mr:group/project!42",
        ])
        .expect("parse link");
        match cli.command {
            Command::Link { json, .. } => assert!(json),
            other => panic!("expected Link, got {other:?}"),
        }
    }

    #[test]
    fn parses_runs_without_filters() {
        let cli = Cli::try_parse_from(["ruche", "runs"]).expect("parse runs");
        match cli.command {
            Command::Runs {
                resource,
                playbook,
                json,
            } => {
                assert_eq!(resource, None);
                assert_eq!(playbook, None);
                assert!(!json);
            }
            other => panic!("expected Runs, got {other:?}"),
        }
    }

    #[test]
    fn parses_runs_with_filters() {
        let cli = Cli::try_parse_from([
            "ruche",
            "runs",
            "--resource",
            "jira:SAM-123",
            "--playbook",
            "implement-ticket",
        ])
        .expect("parse runs");
        match cli.command {
            Command::Runs {
                resource,
                playbook,
                json,
            } => {
                assert_eq!(resource.as_deref(), Some("jira:SAM-123"));
                assert_eq!(playbook.as_deref(), Some("implement-ticket"));
                assert!(!json);
            }
            other => panic!("expected Runs, got {other:?}"),
        }
    }

    #[test]
    fn parses_runs_with_json() {
        let cli = Cli::try_parse_from(["ruche", "runs", "--json"]).expect("parse runs");
        match cli.command {
            Command::Runs { json, .. } => assert!(json),
            other => panic!("expected Runs, got {other:?}"),
        }
    }

    #[test]
    fn parses_run_summary() {
        let cli =
            Cli::try_parse_from(["ruche", "run-summary", "run-1"]).expect("parse run-summary");
        match cli.command {
            Command::RunSummary {
                run_id,
                json,
                transcript,
            } => {
                assert_eq!(run_id, "run-1");
                assert!(!json);
                assert!(!transcript);
            }
            other => panic!("expected RunSummary, got {other:?}"),
        }
    }

    #[test]
    fn parses_run_summary_with_json_and_transcript() {
        let cli = Cli::try_parse_from(["ruche", "run-summary", "run-1", "--json", "--transcript"])
            .expect("parse run-summary");
        match cli.command {
            Command::RunSummary {
                run_id,
                json,
                transcript,
            } => {
                assert_eq!(run_id, "run-1");
                assert!(json);
                assert!(transcript);
            }
            other => panic!("expected RunSummary, got {other:?}"),
        }
    }

    #[test]
    fn parses_run_with_resource_and_json() {
        let cli = Cli::try_parse_from([
            "ruche",
            "run",
            "implement-ticket",
            "--resource",
            "jira:SAM-123",
            "--json",
        ])
        .expect("parse run");
        match cli.command {
            Command::Run {
                playbook,
                resource,
                json,
            } => {
                assert_eq!(playbook, "implement-ticket");
                assert_eq!(resource, "jira:SAM-123");
                assert!(json);
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn parses_cancel_with_json() {
        let cli =
            Cli::try_parse_from(["ruche", "cancel", "run-1", "--json"]).expect("parse cancel");
        match cli.command {
            Command::Cancel { run_id, json } => {
                assert_eq!(run_id, "run-1");
                assert!(json);
            }
            other => panic!("expected Cancel, got {other:?}"),
        }
    }

    #[test]
    fn parses_reset_budget_with_resource_and_json() {
        let cli = Cli::try_parse_from([
            "ruche",
            "reset-budget",
            "deploy",
            "--resource",
            "jira:SAM-123",
            "--json",
        ])
        .expect("parse reset-budget");
        match cli.command {
            Command::ResetBudget {
                playbook,
                resource,
                json,
            } => {
                assert_eq!(playbook, "deploy");
                assert_eq!(resource, "jira:SAM-123");
                assert!(json);
            }
            other => panic!("expected ResetBudget, got {other:?}"),
        }
        assert!(Cli::try_parse_from(["ruche", "reset-budget", "deploy"]).is_err());
    }

    #[test]
    fn parses_reload_with_json() {
        let cli = Cli::try_parse_from(["ruche", "reload", "--json"]).expect("parse reload");
        match cli.command {
            Command::Reload { json } => assert!(json),
            other => panic!("expected Reload, got {other:?}"),
        }
    }

    #[test]
    fn resolves_two_positional_keys() {
        let keys = [
            "jira:SAM-123".to_owned(),
            "gitlab:mr:group/project!42".to_owned(),
        ];
        let (from, to) = resolve_link_keys(None, &keys, None).expect("resolve keys");
        assert_eq!(from.to_string(), "jira:SAM-123");
        assert_eq!(to.to_string(), "gitlab:mr:group/project!42");
    }

    #[test]
    fn resolves_from_flag_and_one_key() {
        let keys = ["gitlab:mr:group/project!42".to_owned()];
        let (from, to) = resolve_link_keys(Some("jira:SAM-123"), &keys, Some("jira:OTHER-1"))
            .expect("resolve keys");
        assert_eq!(from.to_string(), "jira:SAM-123");
        assert_eq!(to.to_string(), "gitlab:mr:group/project!42");
    }

    #[test]
    fn resolves_environment_key_and_one_key() {
        let keys = ["gitlab:mr:group/project!42".to_owned()];
        let (from, to) =
            resolve_link_keys(None, &keys, Some("jira:SAM-123")).expect("resolve keys");
        assert_eq!(from.to_string(), "jira:SAM-123");
        assert_eq!(to.to_string(), "gitlab:mr:group/project!42");
    }

    #[test]
    fn rejects_a_missing_source_key() {
        let keys = ["gitlab:mr:group/project!42".to_owned()];
        assert!(matches!(
            resolve_link_keys(None, &keys, None),
            Err(CliError::MissingLinkSource)
        ));
    }

    #[test]
    fn rejects_from_flag_with_two_keys() {
        let keys = [
            "jira:SAM-123".to_owned(),
            "gitlab:mr:group/project!42".to_owned(),
        ];
        assert!(matches!(
            resolve_link_keys(Some("jira:OTHER-1"), &keys, None),
            Err(CliError::ConflictingLinkSource)
        ));
    }

    #[test]
    fn rejects_an_invalid_resource_key() {
        let keys = [
            "not-a-key".to_owned(),
            "gitlab:mr:group/project!42".to_owned(),
        ];
        assert!(matches!(
            resolve_link_keys(None, &keys, None),
            Err(CliError::InvalidResourceKey { .. })
        ));
    }

    #[test]
    fn formats_runs() {
        let mut failed = sample_run();
        failed.id = "run-2".to_owned();
        failed.state = "failed".to_owned();
        failed.summary = None;
        failed.error = Some("agent crashed".to_owned());

        let output = format_runs(&[sample_run(), failed]);
        assert_eq!(
            output,
            "run-1\timplement-ticket\tjira:SAM-123\tsucceeded\n  summary: opened merge request\nrun-2\timplement-ticket\tjira:SAM-123\tfailed\n  error: agent crashed\n"
        );
    }

    #[test]
    fn formats_an_empty_run_list() {
        assert_eq!(format_runs(&[]), "");
    }

    #[test]
    fn formats_a_run_summary() {
        assert_eq!(
            format_run_summary(&sample_run()),
            "id: run-1\nplaybook: implement-ticket\nrunner: opencode\nharness_session: session-1\nresource: jira:SAM-123\nfingerprint: deadbeef\nstate: succeeded\nphase: -\nstarted_at: 1700000000\nended_at: 1700000100\nsummary: opened merge request\nerror: -\ntokens: 1200\ncost: 0.03\n"
        );
    }

    #[test]
    fn formats_a_run_summary_with_optional_fields() {
        let mut run = sample_run();
        run.harness_session_id = None;
        run.state = "failed".to_owned();
        run.phase = Some("agent".to_owned());
        run.ended_at = None;
        run.summary = None;
        run.error = Some("boom".to_owned());
        run.tokens = None;
        run.cost = None;

        assert_eq!(
            format_run_summary(&run),
            "id: run-1\nplaybook: implement-ticket\nrunner: opencode\nharness_session: -\nresource: jira:SAM-123\nfingerprint: deadbeef\nstate: failed\nphase: agent\nstarted_at: 1700000000\nended_at: -\nsummary: -\nerror: boom\ntokens: -\ncost: -\n"
        );
    }

    #[test]
    fn formats_an_empty_transcript_tail() {
        let transcript = TranscriptDto {
            run_id: "run-1".to_owned(),
            exists: false,
            truncated: false,
            entries: Vec::new(),
        };

        assert_eq!(format_transcript_tail(&transcript), "transcript: none\n");
    }

    #[test]
    fn formats_a_transcript_tail_with_truncated_entries() {
        let transcript = sample_transcript();

        assert_eq!(
            format_transcript_tail(&transcript),
            "transcript: 3 entries (truncated: false)\n  [shell/stdout] before\n  [shell/stdout] line one\n    line two\n  [shell/status] (truncated) succeeded\n"
        );
    }

    #[test]
    fn a_transcript_tail_keeps_only_the_last_entries_and_lines() {
        let entries: Vec<_> = (0..25)
            .map(|index| crate::adapters::api::TranscriptEntryDto {
                runner: "shell".to_owned(),
                stream: "stdout".to_owned(),
                text: format!("entry-{index:02}\nline-{index:02}a\nline-{index:02}b"),
                truncated: false,
            })
            .collect();
        let transcript = TranscriptDto {
            run_id: "run-1".to_owned(),
            exists: true,
            truncated: false,
            entries,
        };

        let output = format_transcript_tail(&transcript);
        assert!(output.starts_with("transcript: 25 entries (truncated: false)\n"));
        assert!(output.contains("omitted 5 earlier entries and 20 earlier lines"));
        assert!(output.contains("entry-24"));
        assert!(output.contains("line-24b"));
        assert!(!output.contains("entry-04"));
        assert!(!output.contains("entry-10"));
        assert!(output.lines().count() <= TRANSCRIPT_TAIL_LINES + 2);
    }
}

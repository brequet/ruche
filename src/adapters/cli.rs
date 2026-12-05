//! The `ruche` command-line interface.
//!
//! `schema` and `validate` are offline. `serve` starts the Daemon; `link`,
//! `runs` and `run-summary` are short-lived clients that call the Daemon HTTP
//! API through `$RUCHE_URL`.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand, ValueEnum};
use thiserror::Error;

use crate::adapters::api::RunDto;
use crate::adapters::daemon::{self, ServeOptions};
use crate::adapters::http_client::HttpClient;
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
    /// Record a Correlation between two resources.
    Link {
        /// Pointing resource key (defaults to `$RUCHE_RESOURCE_KEY` when omitted).
        #[arg(long)]
        from: Option<String>,
        /// `<FROM> <TO>`, or `<TO>` when `--from` or `$RUCHE_RESOURCE_KEY` is set.
        #[arg(required = true, num_args = 1..=2, value_name = "RESOURCE_KEY")]
        keys: Vec<String>,
    },
    /// List Runs recorded by the Daemon.
    Runs {
        /// Only Runs for one ResourceKey.
        #[arg(long)]
        resource: Option<String>,
        /// Only Runs of one Playbook.
        #[arg(long)]
        playbook: Option<String>,
    },
    /// Print one Run in detail.
    RunSummary {
        /// Run identifier.
        run_id: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum SchemaTarget {
    /// JSON Schema of a Markdown Playbook's YAML frontmatter.
    Playbook,
    /// JSON Schema of config.yaml.
    Config,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Playbook,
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
        Command::Link { from, keys } => link(from.as_deref(), &keys),
        Command::Runs { resource, playbook } => runs(resource.as_deref(), playbook.as_deref()),
        Command::RunSummary { run_id } => run_summary(&run_id),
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
    let mut files = Vec::new();
    for path in paths {
        collect(path, &mut files)?;
    }
    files.sort();
    files.dedup();

    if files.is_empty() {
        return Err(CliError::NoFiles);
    }

    let mut failures = 0usize;
    for file in &files {
        match check(file) {
            Ok(()) => println!("ok    {}", file.display()),
            Err(message) => {
                eprintln!("fail  {}: {message}", file.display());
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

fn link(from_flag: Option<&str>, keys: &[String]) -> Result<(), CliError> {
    let env_key = std::env::var(crate::adapters::api::RUCHE_RESOURCE_KEY_ENV).ok();
    let (from, to) = resolve_link_keys(from_flag, keys, env_key.as_deref())?;
    let dto = HttpClient::from_env()?.create_correlation(&from, &to)?;
    println!("linked {} -> {}", dto.from, dto.to);
    Ok(())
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

fn runs(resource: Option<&str>, playbook: Option<&str>) -> Result<(), CliError> {
    let resource_key = resource.map(parse_resource_key).transpose()?;
    let runs = HttpClient::from_env()?.list_runs(playbook, resource_key.as_ref())?;
    print!("{}", format_runs(&runs));
    Ok(())
}

fn run_summary(run_id: &str) -> Result<(), CliError> {
    let id = RunId::new(run_id).map_err(|source| CliError::InvalidRunId {
        value: run_id.to_owned(),
        source,
    })?;
    let run = HttpClient::from_env()?.get_run(&id)?;
    print!("{}", format_run_summary(&run));
    Ok(())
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

fn collect(path: &Path, files: &mut Vec<PathBuf>) -> Result<(), CliError> {
    let metadata = fs::metadata(path).map_err(|source| CliError::Read {
        path: path.to_path_buf(),
        source,
    })?;

    if metadata.is_file() {
        files.push(path.to_path_buf());
        return Ok(());
    }

    if !metadata.is_dir() {
        return Err(CliError::UnsupportedPath {
            path: path.to_path_buf(),
        });
    }

    let entries = fs::read_dir(path).map_err(|source| CliError::Read {
        path: path.to_path_buf(),
        source,
    })?;

    for entry in entries {
        let entry = entry.map_err(|source| CliError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let child = entry.path();
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let file_type = entry.file_type().map_err(|source| CliError::Read {
            path: child.clone(),
            source,
        })?;
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            collect(&child, files)?;
        } else if kind_of(&child).is_some() {
            files.push(child);
        }
    }

    Ok(())
}

fn check(path: &Path) -> Result<(), String> {
    let Some(kind) = kind_of(path) else {
        return Err("expected a `.md` Playbook or a `config.yaml`".to_owned());
    };
    let content = fs::read_to_string(path).map_err(|error| error.to_string())?;
    match kind {
        Kind::Playbook => Playbook::parse(&content)
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Kind::Config => Config::parse(&content)
            .map(|_| ())
            .map_err(|error| error.to_string()),
    }
}

fn kind_of(path: &Path) -> Option<Kind> {
    let name = path.file_name()?.to_str()?;
    if name == "config.yaml" || name == "config.yml" {
        return Some(Kind::Config);
    }
    if path.extension().is_some_and(|extension| extension == "md") {
        return Some(Kind::Playbook);
    }
    None
}

/// Why a CLI subcommand failed.
#[derive(Debug, Error)]
pub enum CliError {
    /// A path could not be read.
    #[error("cannot read `{path}`: {source}")]
    Read {
        /// The offending path.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: io::Error,
    },
    /// A path was neither a file nor a directory.
    #[error("`{path}` is neither a file nor a directory")]
    UnsupportedPath {
        /// The offending path.
        path: PathBuf,
    },
    /// No checkable file was found.
    #[error("no `.md` Playbook or `config.yaml` found in the given paths")]
    NoFiles,
    /// At least one file failed validation.
    #[error("{failures} file(s) failed validation")]
    ValidationFailed {
        /// How many files failed.
        failures: usize,
    },
    /// The JSON Schema could not be serialized.
    #[error("cannot serialize the JSON Schema: {0}")]
    Schema(#[from] serde_json::Error),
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

    #[test]
    fn parses_serve_defaults() {
        let cli = Cli::try_parse_from(["ruche", "serve"]).expect("parse serve");
        match cli.command {
            Command::Serve {
                config,
                playbooks,
                state_dir,
                port,
            } => {
                assert_eq!(config, PathBuf::from("config.yaml"));
                assert_eq!(playbooks, PathBuf::from("playbooks"));
                assert_eq!(state_dir, PathBuf::from(".ruche"));
                assert_eq!(port, crate::adapters::api::DEFAULT_PORT);
            }
            other => panic!("expected Serve, got {other:?}"),
        }
    }

    #[test]
    fn parses_serve_overrides() {
        let cli = Cli::try_parse_from([
            "ruche",
            "serve",
            "--config",
            "etc/config.yaml",
            "--playbooks",
            "etc/playbooks",
            "--state-dir",
            "var/ruche",
            "--port",
            "9000",
        ])
        .expect("parse serve");
        match cli.command {
            Command::Serve {
                config,
                playbooks,
                state_dir,
                port,
            } => {
                assert_eq!(config, PathBuf::from("etc/config.yaml"));
                assert_eq!(playbooks, PathBuf::from("etc/playbooks"));
                assert_eq!(state_dir, PathBuf::from("var/ruche"));
                assert_eq!(port, 9000);
            }
            other => panic!("expected Serve, got {other:?}"),
        }
    }

    #[test]
    fn parses_preview_defaults() {
        let cli = Cli::try_parse_from(["ruche", "preview", "playbooks/deploy.md"])
            .expect("parse preview");
        match cli.command {
            Command::Preview {
                config,
                playbooks,
                state_dir,
                show_prompt,
            } => {
                assert_eq!(config, PathBuf::from("config.yaml"));
                assert_eq!(playbooks, [PathBuf::from("playbooks/deploy.md")]);
                assert_eq!(state_dir, PathBuf::from(".ruche"));
                assert!(!show_prompt);
            }
            other => panic!("expected Preview, got {other:?}"),
        }
    }

    #[test]
    fn parses_preview_overrides() {
        let cli = Cli::try_parse_from([
            "ruche",
            "preview",
            "--config",
            "etc/config.yaml",
            "--state-dir",
            "var/ruche",
            "--show-prompt",
            "playbooks",
            "extra.md",
        ])
        .expect("parse preview");
        match cli.command {
            Command::Preview {
                config,
                playbooks,
                state_dir,
                show_prompt,
            } => {
                assert_eq!(config, PathBuf::from("etc/config.yaml"));
                assert_eq!(
                    playbooks,
                    [PathBuf::from("playbooks"), PathBuf::from("extra.md")]
                );
                assert_eq!(state_dir, PathBuf::from("var/ruche"));
                assert!(show_prompt);
            }
            other => panic!("expected Preview, got {other:?}"),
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
            Command::Link { from, keys } => {
                assert_eq!(from, None);
                assert_eq!(keys, ["jira:SAM-123", "gitlab:mr:group/project!42"]);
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
            Command::Link { from, keys } => {
                assert_eq!(from.as_deref(), Some("jira:SAM-123"));
                assert_eq!(keys, ["gitlab:mr:group/project!42"]);
            }
            other => panic!("expected Link, got {other:?}"),
        }
    }

    #[test]
    fn parses_link_with_one_positional() {
        let cli = Cli::try_parse_from(["ruche", "link", "gitlab:mr:group/project!42"])
            .expect("parse link");
        match cli.command {
            Command::Link { from, keys } => {
                assert_eq!(from, None);
                assert_eq!(keys, ["gitlab:mr:group/project!42"]);
            }
            other => panic!("expected Link, got {other:?}"),
        }
    }

    #[test]
    fn parses_runs_without_filters() {
        let cli = Cli::try_parse_from(["ruche", "runs"]).expect("parse runs");
        match cli.command {
            Command::Runs { resource, playbook } => {
                assert_eq!(resource, None);
                assert_eq!(playbook, None);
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
            Command::Runs { resource, playbook } => {
                assert_eq!(resource.as_deref(), Some("jira:SAM-123"));
                assert_eq!(playbook.as_deref(), Some("implement-ticket"));
            }
            other => panic!("expected Runs, got {other:?}"),
        }
    }

    #[test]
    fn parses_run_summary() {
        let cli =
            Cli::try_parse_from(["ruche", "run-summary", "run-1"]).expect("parse run-summary");
        match cli.command {
            Command::RunSummary { run_id } => assert_eq!(run_id, "run-1"),
            other => panic!("expected RunSummary, got {other:?}"),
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
}

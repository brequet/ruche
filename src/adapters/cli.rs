//! The `ruche` command-line interface.
//!
//! Slice 1A is offline: `schema` prints JSON Schemas and `validate` checks
//! Playbook and configuration files without starting the daemon.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand, ValueEnum};
use thiserror::Error;

use crate::domain::{Config, Playbook};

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
/// Playbook or a configuration, or when validation fails.
pub fn run() -> Result<(), CliError> {
    let cli = Cli::parse();
    match cli.command {
        Command::Schema { target } => print_schema(target),
        Command::Validate { paths } => validate(&paths),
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
}

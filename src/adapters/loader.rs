//! Loading of `config.yaml` and Playbook files, shared by every adapter.
//!
//! The Daemon, `ruche preview` and `ruche validate` must agree on which files
//! make up a selection and how duplicate names are rejected, so discovery
//! lives here once: the direct children of a directory, sorted, with dotfiles
//! and symlinks ignored. The Daemon and `preview` resolve `$ENV_VAR`
//! references; `validate` stays offline and only parses.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

use crate::app::Clock;
use crate::domain::{Config, ConfigParseError, Playbook, PlaybookParseError};

/// Load, parse and resolve `config.yaml`.
///
/// `$ENV_VAR` references are resolved from the process environment.
///
/// # Errors
///
/// Returns [`LoadError::Read`] when the file cannot be read and
/// [`LoadError::Config`] when it is invalid or a reference cannot be resolved.
pub(crate) fn load_config(path: &Path) -> Result<Config, LoadError> {
    let yaml = read(path)?;
    let config = Config::parse(&yaml).map_err(|source| LoadError::Config {
        path: path.to_path_buf(),
        source,
    })?;
    config
        .resolve_env(|name| std::env::var(name).ok())
        .map_err(|source| LoadError::Config {
            path: path.to_path_buf(),
            source,
        })
}

/// Load, parse and resolve every `*.md` Playbook directly inside `directory`.
///
/// # Errors
///
/// Returns [`LoadError::Read`] when the directory or one of its files cannot be
/// read, [`LoadError::Playbook`] when one is invalid, and
/// [`LoadError::DuplicatePlaybook`] when two files declare the same `name`.
pub(crate) fn load_playbooks(directory: &Path) -> Result<Vec<Playbook>, LoadError> {
    let paths = playbook_paths(directory)?;
    deduplicate(load_playbook_files(&paths)?)
}

/// One Playbook file that failed while reloading a directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlaybookFileError {
    /// File (or directory) that failed.
    pub(crate) path: PathBuf,
    /// Why it failed.
    pub(crate) error: String,
}

/// Load every Playbook of a directory, reporting every invalid file.
///
/// Unlike [`load_playbooks`], which stops at the first error, this keeps
/// checking so a reload can report every bad file and every duplicate name.
/// On success the Playbooks are returned in sorted path order.
///
/// # Errors
///
/// Returns one [`PlaybookFileError`] per unreadable directory, invalid file or
/// duplicate Playbook name.
pub(crate) fn load_playbooks_reporting(
    directory: &Path,
) -> Result<Vec<Playbook>, Vec<PlaybookFileError>> {
    let paths = match playbook_paths(directory) {
        Ok(paths) => paths,
        Err(error) => {
            return Err(vec![PlaybookFileError {
                path: directory.to_path_buf(),
                error: error.to_string(),
            }]);
        }
    };

    let mut errors = Vec::new();
    let mut loaded = Vec::with_capacity(paths.len());
    let mut first_use: BTreeMap<String, PathBuf> = BTreeMap::new();
    for path in paths {
        match load_playbook(&path) {
            Ok(playbook) => {
                if let Some(first) = claim_name(&mut first_use, playbook.name(), &path) {
                    errors.push(PlaybookFileError {
                        path,
                        error: format!(
                            "duplicate Playbook name `{}` (already declared in `{}`)",
                            playbook.name(),
                            first.display()
                        ),
                    });
                } else {
                    loaded.push(playbook);
                }
            }
            Err(error) => errors.push(PlaybookFileError {
                path,
                error: error.to_string(),
            }),
        }
    }

    if errors.is_empty() {
        Ok(loaded)
    } else {
        Err(errors)
    }
}

/// Load every Playbook of a `ruche preview` selection.
///
/// A file is loaded as is; a directory contributes its direct `*.md` children.
/// Names must be unique across the whole selection.
///
/// # Errors
///
/// Returns [`LoadError::Read`] when a path or file cannot be read,
/// [`LoadError::UnsupportedPath`] when a path is neither a file nor a
/// directory, [`LoadError::Playbook`] when a Playbook is invalid, and
/// [`LoadError::DuplicatePlaybook`] when two selected Playbooks share a name.
pub(crate) fn load_playbook_selection(paths: &[PathBuf]) -> Result<Vec<Playbook>, LoadError> {
    let mut files = Vec::new();
    for path in paths {
        let metadata = fs::metadata(path).map_err(|source| LoadError::Read {
            path: path.clone(),
            source,
        })?;
        if metadata.is_file() {
            files.push(path.clone());
        } else if metadata.is_dir() {
            files.extend(playbook_paths(path)?);
        } else {
            return Err(LoadError::UnsupportedPath { path: path.clone() });
        }
    }
    // Selecting a file and its containing directory names the same Playbook
    // twice; that is one selection, not a duplicate declaration. The first
    // spelling is kept for the report, in selection order.
    let mut seen = BTreeSet::new();
    files.retain(|path| seen.insert(path_identity(path)));
    deduplicate(load_playbook_files(&files)?)
}

/// Check every selected file offline, without resolving `$ENV_VAR`.
///
/// Every file is reported even when another one is invalid, and duplicate
/// Playbook names are rejected across the whole selection. A directory is
/// walked recursively (dotfiles and symlinks ignored), contributing every
/// `*.md` Playbook and `config.yaml`/`config.yml`; `validate` must not miss a
/// broken nested Playbook.
///
/// # Errors
///
/// Returns [`LoadError`] only when the selection itself cannot be discovered:
/// a path cannot be read, is neither a file nor a directory, or contains no
/// checkable file.
pub(crate) fn check(paths: &[PathBuf]) -> Result<Vec<CheckOutcome>, LoadError> {
    let files = discover(paths)?;
    if files.is_empty() {
        return Err(LoadError::NoFiles);
    }

    let mut first_use: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut outcomes = Vec::with_capacity(files.len());
    for file in files {
        let result = match file.parse() {
            Ok(ParsedInput::Config) => Ok(()),
            Ok(ParsedInput::Playbook(playbook)) => {
                match claim_name(&mut first_use, playbook.name(), &file.path) {
                    Some(first) => Err(CheckError::DuplicatePlaybook {
                        name: playbook.name().to_owned(),
                        first,
                    }),
                    None => Ok(()),
                }
            }
            Err(error) => Err(error),
        };
        outcomes.push(CheckOutcome {
            path: file.path,
            result,
        });
    }
    Ok(outcomes)
}

/// Wall-clock time as Unix seconds, the adapter layer's only real clock.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now_secs(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
}

/// One file selected by `ruche validate`.
#[derive(Debug, Clone)]
struct SelectedFile {
    path: PathBuf,
}

impl SelectedFile {
    /// Read and parse the file, without resolving environment references.
    fn parse(&self) -> Result<ParsedInput, CheckError> {
        let Some(kind) = kind_of(&self.path) else {
            return Err(CheckError::UnsupportedFile);
        };
        let content = fs::read_to_string(&self.path)?;
        match kind {
            InputKind::Playbook => Ok(ParsedInput::Playbook(Box::new(Playbook::parse(&content)?))),
            InputKind::Config => {
                Config::parse(&content)?;
                Ok(ParsedInput::Config)
            }
        }
    }
}

/// A parsed file from an offline check.
enum ParsedInput {
    Playbook(Box<Playbook>),
    Config,
}

/// One file checked offline and, when invalid, why.
#[derive(Debug)]
pub(crate) struct CheckOutcome {
    /// The checked file.
    pub(crate) path: PathBuf,
    /// `Ok` when valid, otherwise the reason to print after the path.
    pub(crate) result: Result<(), CheckError>,
}

/// Why one file selected by `ruche validate` is not valid.
#[derive(Debug, Error)]
pub(crate) enum CheckError {
    /// The file could not be read.
    #[error(transparent)]
    Read(#[from] io::Error),
    /// The file is neither a Playbook nor a configuration.
    #[error("expected a `.md` Playbook or a `config.yaml`")]
    UnsupportedFile,
    /// `config.yaml` failed parsing.
    #[error(transparent)]
    Config(#[from] ConfigParseError),
    /// A Playbook failed parsing.
    #[error(transparent)]
    Playbook(#[from] PlaybookParseError),
    /// Two selected Playbooks declared the same `name`.
    #[error("duplicate Playbook name `{name}` (already declared in `{first}`)")]
    DuplicatePlaybook {
        /// Duplicated Playbook name.
        name: String,
        /// File that declared the name first.
        first: PathBuf,
    },
}

/// Why a `config.yaml` or Playbook selection could not be loaded.
#[derive(Debug, Error)]
pub enum LoadError {
    /// A file or directory could not be read.
    #[error("cannot read `{path}`: {source}")]
    Read {
        /// Offending path.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: io::Error,
    },
    /// `config.yaml` failed parsing or environment resolution.
    #[error("invalid configuration `{path}`: {source}")]
    Config {
        /// Offending path.
        path: PathBuf,
        /// Underlying parse error.
        #[source]
        source: ConfigParseError,
    },
    /// A Playbook failed parsing or environment resolution.
    #[error("invalid Playbook `{path}`: {source}")]
    Playbook {
        /// Offending path.
        path: PathBuf,
        /// Underlying parse error.
        #[source]
        source: PlaybookParseError,
    },
    /// Two selected Playbooks declared the same `name`.
    #[error("duplicate Playbook name `{name}` in `{path}` (already declared in `{first}`)")]
    DuplicatePlaybook {
        /// Duplicated Playbook name.
        name: String,
        /// File that introduced the duplicate.
        path: PathBuf,
        /// File that declared the name first.
        first: PathBuf,
    },
    /// A selected path was neither a file nor a directory.
    #[error("`{path}` is neither a file nor a directory")]
    UnsupportedPath {
        /// The offending path.
        path: PathBuf,
    },
    /// No checkable file was found.
    #[error("no `.md` Playbook or `config.yaml` found in the given paths")]
    NoFiles,
}

/// The schema a selected file is checked against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputKind {
    Playbook,
    Config,
}

/// One child of a directory, with its already-resolved file type.
struct Child {
    path: PathBuf,
    file_type: fs::FileType,
}

/// Discover every checkable file of a `ruche validate` selection.
fn discover(paths: &[PathBuf]) -> Result<Vec<SelectedFile>, LoadError> {
    let mut files = Vec::new();
    for path in paths {
        let metadata = fs::metadata(path).map_err(|source| LoadError::Read {
            path: path.clone(),
            source,
        })?;
        if metadata.is_file() {
            files.push(SelectedFile { path: path.clone() });
            continue;
        }
        if !metadata.is_dir() {
            return Err(LoadError::UnsupportedPath { path: path.clone() });
        }
        collect_checkable(path, &mut files)?;
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    let mut seen = BTreeSet::new();
    files.retain(|file| seen.insert(path_identity(&file.path)));
    Ok(files)
}

/// The identity of a selected path for deduplication.
///
/// Canonicalizing resolves `./`, relative-versus-absolute and symlink aliases,
/// so selecting one file twice cannot look like two declarations. The original
/// path stays in the report and in error messages.
fn path_identity(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Walk `directory` recursively, collecting its checkable files.
fn collect_checkable(directory: &Path, files: &mut Vec<SelectedFile>) -> Result<(), LoadError> {
    for child in visible_children(directory)? {
        if child.file_type.is_dir() {
            collect_checkable(&child.path, files)?;
        } else if child.file_type.is_file() && kind_of(&child.path).is_some() {
            files.push(SelectedFile { path: child.path });
        }
    }
    Ok(())
}

/// Load every Playbook file, keeping the path each one came from.
fn load_playbook_files(paths: &[PathBuf]) -> Result<Vec<(PathBuf, Playbook)>, LoadError> {
    paths
        .iter()
        .map(|path| load_playbook(path).map(|playbook| (path.clone(), playbook)))
        .collect()
}

/// Reject two Playbooks that declare the same `name`.
fn deduplicate(loaded: Vec<(PathBuf, Playbook)>) -> Result<Vec<Playbook>, LoadError> {
    let mut first_use: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut playbooks = Vec::with_capacity(loaded.len());
    for (path, playbook) in loaded {
        if let Some(first) = claim_name(&mut first_use, playbook.name(), &path) {
            return Err(LoadError::DuplicatePlaybook {
                name: playbook.name().to_owned(),
                path,
                first,
            });
        }
        playbooks.push(playbook);
    }
    Ok(playbooks)
}

/// Claim `name` for `path`, returning the first file that already used it.
fn claim_name(
    first_use: &mut BTreeMap<String, PathBuf>,
    name: &str,
    path: &Path,
) -> Option<PathBuf> {
    if let Some(first) = first_use.get(name) {
        return Some(first.clone());
    }
    first_use.insert(name.to_owned(), path.to_path_buf());
    None
}

/// The `*.md` Playbooks directly inside `directory`, sorted by path.
fn playbook_paths(directory: &Path) -> Result<Vec<PathBuf>, LoadError> {
    Ok(visible_children(directory)?
        .into_iter()
        .filter(|child| {
            child.file_type.is_file() && kind_of(&child.path) == Some(InputKind::Playbook)
        })
        .map(|child| child.path)
        .collect())
}

/// The visible children of `directory`: dotfiles and symlinks are ignored.
fn visible_children(directory: &Path) -> Result<Vec<Child>, LoadError> {
    let entries = fs::read_dir(directory).map_err(|source| LoadError::Read {
        path: directory.to_path_buf(),
        source,
    })?;

    let mut children = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| LoadError::Read {
            path: directory.to_path_buf(),
            source,
        })?;
        if entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        let file_type = entry.file_type().map_err(|source| LoadError::Read {
            path: entry.path(),
            source,
        })?;
        // Symlinks are deliberately ignored so the selected set depends only
        // on the directory the operator passed.
        if file_type.is_symlink() {
            continue;
        }
        children.push(Child {
            path: entry.path(),
            file_type,
        });
    }
    children.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(children)
}

fn kind_of(path: &Path) -> Option<InputKind> {
    let name = path.file_name()?.to_str()?;
    if name == "config.yaml" || name == "config.yml" {
        return Some(InputKind::Config);
    }
    if path.extension().is_some_and(|extension| extension == "md") {
        return Some(InputKind::Playbook);
    }
    None
}

/// Load, parse and resolve one Playbook file.
fn load_playbook(path: &Path) -> Result<Playbook, LoadError> {
    let markdown = read(path)?;
    let playbook = Playbook::parse(&markdown).map_err(|source| LoadError::Playbook {
        path: path.to_path_buf(),
        source,
    })?;
    playbook
        .resolve_env(|name| std::env::var(name).ok())
        .map_err(|source| LoadError::Playbook {
            path: path.to_path_buf(),
            source,
        })
}

fn read(path: &Path) -> Result<String, LoadError> {
    fs::read_to_string(path).map_err(|source| LoadError::Read {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-loader-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn write(&self, name: &str, content: &str) -> PathBuf {
            let path = self.path.join(name);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(&path, content).unwrap();
            path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn playbook(name: &str) -> String {
        format!(
            "---\nname: {name}\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho {name}\n"
        )
    }

    #[test]
    fn loads_config_and_resolves_environment_fallbacks() {
        let directory = TempDir::new();
        let path = directory.write(
            "config.yaml",
            "identity:\n  persona: ${PERSONA:-ruche-bot}\n",
        );

        let config = load_config(&path).unwrap();

        assert_eq!(config.identity().persona(), "ruche-bot");
    }

    #[test]
    fn reports_a_configuration_that_is_invalid_yaml() {
        let directory = TempDir::new();
        let path = directory.write("config.yaml", "identity: [\n");

        let error = load_config(&path).unwrap_err();

        assert!(
            matches!(error, LoadError::Config { .. }),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn loads_sorted_direct_playbooks_and_ignores_hidden_and_nested_ones() {
        let directory = TempDir::new();
        directory.write("b.md", &playbook("b"));
        directory.write("a.md", &playbook("a"));
        directory.write(".hidden.md", &playbook("hidden"));
        directory.write("notes.txt", "not a Playbook");
        directory.write("nested/c.md", &playbook("c"));

        let playbooks = load_playbooks(&directory.path).unwrap();
        let names: Vec<&str> = playbooks.iter().map(Playbook::name).collect();

        assert_eq!(names, ["a", "b"]);
    }

    #[cfg(unix)]
    #[test]
    fn ignores_symlinked_playbooks() {
        let directory = TempDir::new();
        directory.write("a.md", &playbook("a"));
        std::os::unix::fs::symlink(directory.path.join("a.md"), directory.path.join("link.md"))
            .unwrap();

        let playbooks = load_playbooks(&directory.path).unwrap();

        assert_eq!(playbooks.len(), 1);
        assert_eq!(playbooks[0].name(), "a");
    }

    #[test]
    fn reporting_load_collects_every_invalid_file_and_duplicate_name() {
        let directory = TempDir::new();
        directory.write("a.md", "---\nname: a\nrunner: shell\non: [\n---\n");
        directory.write("b.md", &playbook("b"));
        directory.write("c.md", "---\nname: b\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho c\n");
        directory.write("d.md", &playbook("d"));

        let errors = load_playbooks_reporting(&directory.path).unwrap_err();

        assert_eq!(
            errors.len(),
            2,
            "both the parse error and the duplicate: {errors:?}"
        );
        assert_eq!(errors[0].path, directory.path.join("a.md"));
        assert!(
            errors[0].error.contains("invalid Playbook frontmatter"),
            "unexpected parse error: {}",
            errors[0].error
        );
        assert_eq!(errors[1].path, directory.path.join("c.md"));
        assert!(
            errors[1].error.contains("duplicate Playbook name `b`")
                && errors[1]
                    .error
                    .contains(&directory.path.join("b.md").display().to_string()),
            "unexpected duplicate error: {}",
            errors[1].error
        );
    }

    #[test]
    fn reporting_load_reports_a_missing_directory_as_one_error() {
        let directory = TempDir::new();
        let missing = directory.path.join("missing");

        let errors = load_playbooks_reporting(&missing).unwrap_err();

        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].path, missing);
        assert!(!errors[0].error.is_empty());
    }

    #[test]
    fn rejects_duplicate_names_inside_one_directory() {
        let directory = TempDir::new();
        let first = directory.write("a.md", &playbook("deploy"));
        let second = directory.write("b.md", &playbook("deploy"));

        let error = load_playbooks(&directory.path).unwrap_err();

        match error {
            LoadError::DuplicatePlaybook {
                name,
                path,
                first: previous,
            } => {
                assert_eq!(name, "deploy");
                assert_eq!(path, second);
                assert_eq!(previous, first);
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[test]
    fn rejects_duplicate_names_across_a_selection() {
        let directory = TempDir::new();
        let first = directory.write("one/deploy.md", &playbook("deploy"));
        let second = directory.write("two/deploy.md", &playbook("deploy"));

        let error =
            load_playbook_selection(&[directory.path.join("one"), directory.path.join("two")])
                .unwrap_err();

        match error {
            LoadError::DuplicatePlaybook {
                name,
                path,
                first: previous,
            } => {
                assert_eq!(name, "deploy");
                assert_eq!(path, second);
                assert_eq!(previous, first);
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[test]
    fn a_selection_keeps_explicit_files_and_directory_children_in_order() {
        let directory = TempDir::new();
        let explicit = directory.write("extra.md", &playbook("extra"));
        directory.write("playbooks/b.md", &playbook("b"));
        directory.write("playbooks/a.md", &playbook("a"));

        let playbooks =
            load_playbook_selection(&[explicit, directory.path.join("playbooks")]).unwrap();
        let names: Vec<&str> = playbooks.iter().map(Playbook::name).collect();

        assert_eq!(names, ["extra", "a", "b"]);
    }

    #[test]
    fn check_parses_without_resolving_environment_variables() {
        let directory = TempDir::new();
        let config = directory.write(
            "config.yaml",
            "identity:\n  persona: ruche-bot\nsources:\n  jira:\n    url: $JIRA_URL\n    token: $JIRA_TOKEN\n    poll_interval: 60s\n",
        );
        let playbook = directory.write(
            "deploy.md",
            "---\nname: deploy\nrunner: shell\non:\n  - source: jira\n    jql: $JQL\n---\necho tick\n",
        );

        let outcomes = check(&[config.clone(), playbook.clone()]).unwrap();

        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0].path, config);
        assert!(outcomes[0].result.is_ok());
        assert_eq!(outcomes[1].path, playbook);
        assert!(outcomes[1].result.is_ok());
    }

    #[test]
    fn check_names_the_unknown_trigger_field() {
        let directory = TempDir::new();
        let path = directory.write(
            "deploy.md",
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n    unknown_field: true\n---\necho tick\n",
        );

        let outcomes = check(&[path]).unwrap();
        let message = outcomes[0].result.as_ref().unwrap_err().to_string();

        assert!(
            message.contains("unknown_field"),
            "the message must name the field: {message}"
        );
    }

    #[test]
    fn check_reports_duplicate_names_across_the_selection() {
        let directory = TempDir::new();
        let first = directory.write("a.md", &playbook("deploy"));
        let second = directory.write("b.md", &playbook("deploy"));

        let outcomes = check(std::slice::from_ref(&directory.path)).unwrap();

        assert_eq!(outcomes.len(), 2);
        assert!(outcomes[0].result.is_ok());
        let error = outcomes[1].result.as_ref().unwrap_err().to_string();
        assert_eq!(outcomes[1].path, second);
        assert!(
            error.contains("duplicate Playbook name `deploy`")
                && error.contains(&first.display().to_string()),
            "unexpected message: {error}"
        );
    }

    #[test]
    fn a_file_selected_with_its_directory_is_not_a_duplicate() {
        let directory = TempDir::new();
        directory.write("a.md", &playbook("a"));
        let alias = directory.path.join(".").join("a.md");

        let playbooks = load_playbook_selection(&[alias, directory.path.clone()]).unwrap();

        let names: Vec<&str> = playbooks.iter().map(Playbook::name).collect();
        assert_eq!(names, ["a"]);
    }

    #[test]
    fn check_dedups_an_alias_of_a_selected_file() {
        let directory = TempDir::new();
        directory.write("a.md", &playbook("a"));
        let alias = directory.path.join(".").join("a.md");

        let outcomes = check(&[alias, directory.path.clone()]).unwrap();

        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].result.is_ok());
    }

    #[test]
    fn check_walks_nested_directories() {
        let directory = TempDir::new();
        directory.write("top.md", &playbook("top"));
        directory.write(
            "nested/broken.md",
            "---\nname: broken\nrunner: shell\non: [\n---\n",
        );

        let outcomes = check(std::slice::from_ref(&directory.path)).unwrap();

        assert_eq!(outcomes.len(), 2, "both the top and nested Playbooks");
        let nested = outcomes
            .iter()
            .find(|outcome| outcome.path.ends_with("nested/broken.md"))
            .expect("the nested Playbook was not checked");
        assert!(nested.result.is_err());
    }

    #[test]
    fn check_reports_every_file_even_after_an_invalid_one() {
        let directory = TempDir::new();
        directory.write("a.md", "---\nname: a\nrunner: shell\non: [\n---\n");
        directory.write("b.md", &playbook("b"));

        let outcomes = check(std::slice::from_ref(&directory.path)).unwrap();

        assert_eq!(outcomes.len(), 2);
        assert!(outcomes[0].result.is_err());
        assert!(outcomes[1].result.is_ok());
    }

    #[test]
    fn check_rejects_an_explicit_file_of_another_kind() {
        let directory = TempDir::new();
        let path = directory.write("notes.txt", "plain text");

        let outcomes = check(&[path]).unwrap();

        assert_eq!(
            outcomes[0].result.as_ref().unwrap_err().to_string(),
            "expected a `.md` Playbook or a `config.yaml`"
        );
    }

    #[test]
    fn check_without_a_checkable_file_is_an_error() {
        let directory = TempDir::new();

        let error = check(std::slice::from_ref(&directory.path)).unwrap_err();

        assert!(matches!(error, LoadError::NoFiles), "unexpected: {error}");
    }
}

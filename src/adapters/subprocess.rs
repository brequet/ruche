//! Child processes whose output is spooled to files and that stop as a group.
//!
//! Shell commands and Harnesses are both chatty: writing their output to a pipe
//! could deadlock the child once the pipe buffer fills while a timeout is being
//! enforced. Both adapters therefore spool standard output and error to files
//! inside the Workspace, poll the child, and kill the whole process group on
//! timeout or cancellation. The mechanics live here so both share one copy.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[cfg(windows)]
use process_wrap::std::JobObject;
#[cfg(unix)]
use process_wrap::std::ProcessGroup;
use process_wrap::std::{ChildWrapper, CommandWrap};

/// How often the child process is polled.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Fallback used when a configured timeout overflows an [`Instant`].
const FALLBACK_TIMEOUT: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// The instant `timeout` after `started`, or a far-future fallback.
///
/// An absurd configured timeout must mean "effectively no timeout", never an
/// already-expired deadline.
pub(crate) fn deadline_after(started: Instant, timeout: Duration) -> Instant {
    started
        .checked_add(timeout)
        .or_else(|| started.checked_add(FALLBACK_TIMEOUT))
        .unwrap_or(started)
}

/// Replace the inherited environment of `command` with a curated allowlist.
///
/// The child sees only:
/// 1. platform essentials copied from the current process when present,
/// 2. explicitly allowlisted daemon variables when present, and
/// 3. the trigger variables Ruche supplies for this step.
///
/// Everything else, including daemon source tokens, is cleared first and
/// never reaches the child. Trigger variables are applied last so they win a
/// name collision.
pub(crate) fn configure_child_env(
    command: &mut Command,
    env_passthrough: &[String],
    trigger: &BTreeMap<String, String>,
) {
    configure_child_env_from(command, std::env::vars_os(), env_passthrough, trigger);
}

fn configure_child_env_from(
    command: &mut Command,
    parent_env: impl IntoIterator<Item = (OsString, OsString)>,
    env_passthrough: &[String],
    trigger: &BTreeMap<String, String>,
) {
    command.env_clear();
    for (name, value) in parent_env {
        let Some(name_text) = name.to_str() else {
            continue;
        };
        if is_platform_essential(name_text) || is_passthrough(name_text, env_passthrough) {
            command.env(&name, &value);
        }
    }
    for (name, value) in trigger {
        command.env(name, value);
    }
}

fn is_passthrough(name: &str, env_passthrough: &[String]) -> bool {
    env_passthrough
        .iter()
        .any(|allowed| env_name_eq(allowed, name))
}

#[cfg(not(windows))]
fn is_platform_essential(name: &str) -> bool {
    matches!(name, "PATH" | "HOME" | "TMPDIR" | "TMP" | "TEMP" | "LANG") || name.starts_with("LC_")
}

#[cfg(windows)]
fn is_platform_essential(name: &str) -> bool {
    const ESSENTIALS: [&str; 17] = [
        "PATH",
        "PATHEXT",
        "SYSTEMROOT",
        "WINDIR",
        "COMSPEC",
        "SYSTEMDRIVE",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "APPDATA",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
        "PROGRAMFILES",
        "PROGRAMFILES(X86)",
        "PROGRAMDATA",
        "LANG",
    ];
    ESSENTIALS
        .iter()
        .any(|essential| name.eq_ignore_ascii_case(essential))
}

fn env_name_eq(allowed: &str, actual: &str) -> bool {
    #[cfg(windows)]
    {
        allowed.eq_ignore_ascii_case(actual)
    }
    #[cfg(not(windows))]
    {
        allowed == actual
    }
}

/// One started child process, with its output spooled inside the Workspace.
#[derive(Debug)]
pub(crate) struct Process {
    child: Box<dyn ChildWrapper>,
    stdout: PathBuf,
    stderr: PathBuf,
}

/// How waiting for a process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Completion {
    /// The process exited with this status.
    Exited(ExitStatus),
    /// The deadline passed and the process group was killed.
    TimedOut,
}

/// Why [`Process::wait_until_cancelled`] stopped polling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    /// The process exited with this status.
    Exited(ExitStatus),
    /// The deadline passed and the process group was killed.
    TimedOut,
    /// The caller asked to stop and the process group was killed.
    Cancelled,
}

impl Process {
    /// Spool the command's output into `workspace`, then start it at the head
    /// of its own process group.
    ///
    /// Output goes to `stdout` and `stderr` inside `workspace`; stdin is
    /// closed. The spool files are removed when starting fails.
    pub(crate) fn spawn(
        command: Command,
        workspace: &Path,
        stdout: &str,
        stderr: &str,
    ) -> io::Result<Self> {
        Self::spawn_with_stdin(command, workspace, stdout, stderr, Stdio::null())
    }

    /// Spool the command's output into `workspace`, then start it at the head
    /// of its own process group with `stdin` attached.
    ///
    /// The spool files are removed when starting fails.
    pub(crate) fn spawn_with_stdin(
        mut command: Command,
        workspace: &Path,
        stdout: &str,
        stderr: &str,
        stdin: Stdio,
    ) -> io::Result<Self> {
        let stdout = workspace.join(stdout);
        let stderr = workspace.join(stderr);
        let stdout_file = File::create(&stdout)?;
        let stderr_file = match File::create(&stderr) {
            Ok(file) => file,
            Err(error) => {
                let _ = fs::remove_file(&stdout);
                return Err(error);
            }
        };

        command
            .stdin(stdin)
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file));

        // A child may spawn helpers of its own; putting it at the head of a new
        // process group lets a stop take the whole tree.
        let mut wrapped = CommandWrap::from(command);
        #[cfg(unix)]
        wrapped.wrap(ProcessGroup::leader());
        #[cfg(windows)]
        wrapped.wrap(JobObject);

        match wrapped.spawn() {
            Ok(child) => Ok(Self {
                child,
                stdout,
                stderr,
            }),
            Err(error) => {
                let _ = fs::remove_file(&stdout);
                let _ = fs::remove_file(&stderr);
                Err(error)
            }
        }
    }

    /// Poll until the process exits, or kill its group once `deadline` passes.
    pub(crate) fn wait_until(&mut self, deadline: Instant) -> io::Result<Completion> {
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(Completion::Exited(status));
            }
            if Instant::now() >= deadline {
                self.stop();
                return Ok(Completion::TimedOut);
            }
            sleep(POLL_INTERVAL);
        }
    }

    /// Poll until the process exits, the deadline passes, or `cancelled` returns
    /// true; in the last two cases the whole process group is killed.
    ///
    /// The cancellation check runs between polls, so the caller's flag must be
    /// cheap to read. An already-exited process keeps its real status: a
    /// cancellation observed after it finished must not rewrite it.
    pub(crate) fn wait_until_cancelled(
        &mut self,
        deadline: Instant,
        cancelled: impl Fn() -> bool,
    ) -> io::Result<WaitOutcome> {
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(WaitOutcome::Exited(status));
            }
            if cancelled() {
                self.stop();
                return Ok(WaitOutcome::Cancelled);
            }
            if Instant::now() >= deadline {
                self.stop();
                return Ok(WaitOutcome::TimedOut);
            }
            sleep(POLL_INTERVAL);
        }
    }

    /// Report the exit status without blocking.
    pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    /// Kill the process and every process in its group, then reap them.
    pub(crate) fn stop(&mut self) {
        let _ = self.child.kill();
    }

    /// Stop the process and remove its spool files.
    pub(crate) fn shutdown(&mut self) {
        self.stop();
        self.remove_spools();
    }

    /// Everything the process has written to standard output so far.
    pub(crate) fn stdout(&self) -> String {
        read_text(&self.stdout)
    }

    /// Everything the process has written to standard error so far.
    pub(crate) fn stderr(&self) -> String {
        read_text(&self.stderr)
    }

    /// Append standard-output bytes written since `offset` to `buffer`.
    pub(crate) fn read_stdout_growth(
        &self,
        offset: &mut u64,
        buffer: &mut String,
    ) -> io::Result<()> {
        let mut file = File::open(&self.stdout)?;
        file.seek(SeekFrom::Start(*offset))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        *offset += bytes.len() as u64;
        buffer.push_str(&String::from_utf8_lossy(&bytes));
        Ok(())
    }

    /// Remove the standard output and error spools.
    pub(crate) fn remove_spools(&self) {
        let _ = fs::remove_file(&self.stdout);
        let _ = fs::remove_file(&self.stderr);
    }
}

fn read_text(path: &Path) -> String {
    match fs::read(path) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_overflowing_timeout_falls_back_to_a_far_future_deadline() {
        let started = Instant::now();
        let deadline = deadline_after(started, Duration::MAX);

        assert!(deadline > started);
        assert!(deadline >= started + FALLBACK_TIMEOUT);
    }

    #[test]
    fn curated_environment_clears_secrets_and_keeps_only_the_allowlist() {
        let mut command = Command::new("ignored");
        let parent = [
            (OsString::from("PATH"), OsString::from("/bin")),
            (OsString::from("HOME"), OsString::from("/home/bot")),
            (OsString::from("JIRA_API_TOKEN"), OsString::from("secret")),
            (
                OsString::from("RUCHE_TEST_ALLOWED"),
                OsString::from("visible"),
            ),
        ];
        let trigger = BTreeMap::from([("RUCHE_RUN_ID".to_owned(), "run-1".to_owned())]);
        configure_child_env_from(
            &mut command,
            parent,
            &["RUCHE_TEST_ALLOWED".to_owned()],
            &trigger,
        );

        let envs: BTreeMap<String, String> = command
            .get_envs()
            .filter_map(|(name, value)| {
                Some((name.to_str()?.to_owned(), value?.to_str()?.to_owned()))
            })
            .collect();
        assert_eq!(envs.get("PATH").map(String::as_str), Some("/bin"));
        assert_eq!(
            envs.get("HOME").map(String::as_str),
            if cfg!(windows) {
                None
            } else {
                Some("/home/bot")
            }
        );
        assert!(!envs.contains_key("JIRA_API_TOKEN"));
        assert_eq!(
            envs.get("RUCHE_TEST_ALLOWED").map(String::as_str),
            Some("visible")
        );
        assert_eq!(envs.get("RUCHE_RUN_ID").map(String::as_str), Some("run-1"));
    }

    #[test]
    fn trigger_variables_win_over_allowlisted_parent_variables() {
        let mut command = Command::new("ignored");
        let parent = [(
            OsString::from("RUCHE_RUN_ID"),
            OsString::from("parent-value"),
        )];
        let trigger = BTreeMap::from([("RUCHE_RUN_ID".to_owned(), "run-1".to_owned())]);
        configure_child_env_from(&mut command, parent, &["RUCHE_RUN_ID".to_owned()], &trigger);

        let envs: BTreeMap<String, String> = command
            .get_envs()
            .filter_map(|(name, value)| {
                Some((name.to_str()?.to_owned(), value?.to_str()?.to_owned()))
            })
            .collect();
        assert_eq!(envs.get("RUCHE_RUN_ID").map(String::as_str), Some("run-1"));
    }
}

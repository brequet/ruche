//! Deterministic shell execution: Playbook hooks and `runner: shell` bodies.
//!
//! Every command runs as `<interpreter> -c <script>` inside the Run's
//! Workspace, with the trigger environment added to a curated environment:
//! platform essentials plus explicitly allowlisted daemon variables only.
//! Output is spooled to files so a chatty command cannot deadlock on a full
//! pipe while its timeout is being enforced.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};
use std::time::{Duration, Instant};

use crate::app::{
    ShellCommand, ShellError, ShellOutcome, ShellPort, StopReason, Workspace, WorkspaceError,
    WorkspacePort,
};
use crate::domain::RunId;

use super::subprocess::{Process, WaitOutcome, configure_child_env, deadline_after};
use super::transcript::{self, RUNNER_SHELL};

/// Directory of per-Run Workspaces inside `.ruche/`.
pub const RUNS_DIR: &str = "runs";

/// Where a command's standard output is spooled inside its Workspace.
const STDOUT_FILE: &str = ".ruche.stdout";

/// Where a command's standard error is spooled inside its Workspace.
const STDERR_FILE: &str = ".ruche.stderr";

/// Executes shell commands in isolated per-Run Workspaces.
#[derive(Debug)]
pub struct ShellRunner {
    runs_root: PathBuf,
}

impl ShellRunner {
    /// A runner whose Workspaces live under `runs_root`.
    pub fn new(runs_root: impl Into<PathBuf>) -> Self {
        Self {
            runs_root: runs_root.into(),
        }
    }

    /// A runner rooted at `.ruche/runs/` for the given state directory.
    pub fn under(ruche_dir: &Path) -> Self {
        Self::new(ruche_dir.join(RUNS_DIR))
    }

    /// The directory that holds every Run Workspace.
    pub fn runs_root(&self) -> &Path {
        &self.runs_root
    }
}

impl WorkspacePort for ShellRunner {
    fn workspace(&self, run: &RunId) -> Workspace {
        Workspace::under(&self.runs_root, run)
    }

    fn prepare(
        &mut self,
        workspace: &Workspace,
        template: Option<&str>,
    ) -> Result<(), WorkspaceError> {
        super::workspace::prepare(workspace.path(), template).map_err(|error| {
            WorkspaceError::Prepare {
                workspace: workspace.path().to_path_buf(),
                reason: error.to_string(),
            }
        })
    }
}

impl ShellPort for ShellRunner {
    fn run(&mut self, command: ShellCommand<'_>) -> Result<ShellOutcome, ShellError> {
        let workspace = command.workspace.path();
        fs::create_dir_all(workspace)
            .map_err(|error| execution("cannot create the workspace", &error))?;

        let mut process = match Process::spawn(
            command_line(command, workspace),
            workspace,
            STDOUT_FILE,
            STDERR_FILE,
        ) {
            Ok(process) => process,
            Err(error) => {
                let message = format!("cannot start the interpreter: {error}");
                let _ = transcript::record_step(workspace, RUNNER_SHELL, "", "", &message);
                return Err(execution("cannot start the interpreter", &error));
            }
        };

        let timeout = Duration::from_secs(command.timeout.as_secs());
        let started = Instant::now();
        let deadline = deadline_after(started, timeout);
        // A human cancellation stops a running shell step; a Daemon shutdown
        // still lets the deterministic command finish or reach its timeout.
        match process.wait_until_cancelled(deadline, || {
            command.cancel.stop_reason() == Some(StopReason::HumanCancel)
        }) {
            Ok(WaitOutcome::Exited(status)) => {
                let stdout = process.stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let stderr = process.stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let status_text = exit_status_text(status);
                let _ = transcript::record_step(
                    workspace,
                    RUNNER_SHELL,
                    &stdout,
                    &stderr,
                    &status_text,
                );
                process.remove_spools();
                Ok(outcome(status, stdout, stderr))
            }
            Ok(WaitOutcome::TimedOut) => {
                let stdout = process.stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let stderr = process.stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let _ =
                    transcript::record_step(workspace, RUNNER_SHELL, &stdout, &stderr, "timed out");
                process.remove_spools();
                Ok(ShellOutcome::TimedOut)
            }
            Ok(WaitOutcome::Cancelled) => {
                let stdout = process.stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let stderr = process.stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let _ =
                    transcript::record_step(workspace, RUNNER_SHELL, &stdout, &stderr, "cancelled");
                process.remove_spools();
                Ok(ShellOutcome::Cancelled)
            }
            Err(error) => {
                process.stop();
                let stdout = process.stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let stderr = process.stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                let message = format!("cannot wait for the command: {error}");
                let _ =
                    transcript::record_step(workspace, RUNNER_SHELL, &stdout, &stderr, &message);
                process.shutdown();
                Err(execution("cannot wait for the command", &error))
            }
        }
    }
}

fn exit_status_text(status: ExitStatus) -> String {
    if status.success() {
        "succeeded".to_owned()
    } else {
        match status.code() {
            Some(code) => format!("failed: exited with code {code}"),
            None => "failed: terminated by a signal".to_owned(),
        }
    }
}

fn command_line(command: ShellCommand<'_>, workspace: &Path) -> Command {
    let mut process = Command::new(command.interpreter);
    process.arg("-c").arg(command.script).current_dir(workspace);
    configure_child_env(&mut process, command.env_passthrough, command.env);
    process
}

fn outcome(status: ExitStatus, stdout: String, stderr: String) -> ShellOutcome {
    if status.success() {
        ShellOutcome::Success { stdout }
    } else {
        ShellOutcome::Failed {
            exit_code: status.code(),
            stderr,
        }
    }
}

fn execution(context: &str, error: &io::Error) -> ShellError {
    ShellError::Execution(format!("{context}: {error}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::MutexGuard;
    use std::sync::atomic::{AtomicU32, Ordering};
    #[cfg(target_os = "linux")]
    use std::thread::sleep;

    use super::*;
    use crate::adapters::test_support::serialize_processes;
    use crate::app::CancellationToken;
    use crate::domain::DurationSpec;

    /// A test directory that also serializes tests starting child processes.
    struct TempDir {
        path: PathBuf,
        _processes: MutexGuard<'static, ()>,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let processes = serialize_processes();
            let unique = format!(
                "ruche-shell-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self {
                path,
                _processes: processes,
            }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn run_id() -> &'static RunId {
        static RUN: std::sync::OnceLock<RunId> = std::sync::OnceLock::new();
        RUN.get_or_init(|| RunId::new("run-1").unwrap())
    }

    fn cancel_token() -> &'static CancellationToken {
        static CANCEL: std::sync::OnceLock<CancellationToken> = std::sync::OnceLock::new();
        CANCEL.get_or_init(CancellationToken::new)
    }

    fn runner(temp: &TempDir) -> (ShellRunner, Workspace) {
        let runner = ShellRunner::under(&temp.path.join(".ruche"));
        let workspace = runner.workspace(run_id());
        (runner, workspace)
    }

    fn env() -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        env.insert("RUCHE_RUN_ID".to_owned(), "run-1".to_owned());
        env.insert("EVENT_KEY".to_owned(), "SAM-123".to_owned());
        env
    }

    #[cfg(unix)]
    fn command<'a>(
        workspace: &'a Workspace,
        env: &'a BTreeMap<String, String>,
        script: &'a str,
    ) -> ShellCommand<'a> {
        ShellCommand {
            run: run_id(),
            workspace,
            interpreter: "sh",
            script,
            env,
            env_passthrough: &[],
            timeout: DurationSpec::from_secs(10),
            cancel: cancel_token(),
        }
    }

    #[test]
    fn a_workspace_is_the_run_directory_under_the_runs_root() {
        let temp = TempDir::new();
        let runner = ShellRunner::under(&temp.path.join(".ruche"));
        let workspace = runner.workspace(run_id());

        assert_eq!(workspace.path(), runner.runs_root().join(run_id().as_str()));
        assert_eq!(workspace.path().parent(), Some(runner.runs_root()));
    }

    #[cfg(unix)]
    #[test]
    fn captures_standard_output() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        let outcome = runner
            .run(command(&workspace, &env, "printf 'hello'"))
            .unwrap();

        assert_eq!(
            outcome,
            ShellOutcome::Success {
                stdout: "hello".to_owned()
            }
        );
        assert!(workspace.path().is_dir());
    }

    #[cfg(unix)]
    #[test]
    fn captures_a_non_zero_exit_and_standard_error() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        let outcome = runner
            .run(command(&workspace, &env, "echo boom >&2; exit 3"))
            .unwrap();

        assert_eq!(
            outcome,
            ShellOutcome::Failed {
                exit_code: Some(3),
                stderr: "boom\n".to_owned()
            }
        );
        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.exists);
        assert!(reading.entries.iter().any(|entry| {
            entry.runner == transcript::RUNNER_SHELL
                && entry.stream == transcript::STREAM_STDERR
                && entry.text == "boom\n"
        }));
        assert!(reading.entries.iter().any(|entry| {
            entry.runner == transcript::RUNNER_SHELL
                && entry.stream == transcript::STREAM_STATUS
                && entry.text == "failed: exited with code 3"
        }));
    }

    #[cfg(unix)]
    #[test]
    fn keeps_every_step_and_truncates_a_long_stream_in_the_transcript() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        runner
            .run(command(&workspace, &env, "printf 'before\\n'"))
            .unwrap();
        runner
            .run(command(
                &workspace,
                &env,
                "printf 'body\\n'; printf 'warn\\n' >&2; exit 2",
            ))
            .unwrap();
        let long = format!("{}TAIL", "x".repeat(transcript::MAX_ENTRY_BYTES + 1_024));
        let script = format!("printf '%s' '{long}'");
        runner.run(command(&workspace, &env, &script)).unwrap();

        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.exists);
        assert!(reading.truncated);
        let stdout_entries: Vec<&transcript::TranscriptEntry> = reading
            .entries
            .iter()
            .filter(|entry| {
                entry.runner == transcript::RUNNER_SHELL
                    && entry.stream == transcript::STREAM_STDOUT
            })
            .collect();
        assert_eq!(stdout_entries.len(), 3);
        assert_eq!(stdout_entries[0].text, "before\n");
        assert_eq!(stdout_entries[1].text, "body\n");
        assert!(stdout_entries[2].truncated);
        assert_eq!(stdout_entries[2].text.len(), transcript::MAX_ENTRY_BYTES);
        assert!(stdout_entries[2].text.ends_with("TAIL"));
        assert!(reading.entries.iter().any(|entry| {
            entry.runner == transcript::RUNNER_SHELL
                && entry.stream == transcript::STREAM_STDERR
                && entry.text == "warn\n"
        }));
        assert_eq!(
            reading
                .entries
                .iter()
                .filter(|entry| entry.stream == transcript::STREAM_STATUS)
                .count(),
            3
        );
        assert!(reading.entries.iter().any(|entry| {
            entry.stream == transcript::STREAM_STATUS && entry.text == "failed: exited with code 2"
        }));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[cfg(unix)]
    #[test]
    fn injects_the_environment_and_runs_in_the_workspace() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        let outcome = runner
            .run(command(
                &workspace,
                &env,
                "printf '%s|%s\\n' \"$RUCHE_RUN_ID\" \"$EVENT_KEY\"; pwd",
            ))
            .unwrap();

        let ShellOutcome::Success { stdout } = outcome else {
            panic!("expected success, got {outcome:?}");
        };
        let mut lines = stdout.lines();
        assert_eq!(lines.next(), Some("run-1|SAM-123"));
        assert_eq!(lines.next(), Some(workspace.path().to_str().unwrap()));
    }

    #[cfg(unix)]
    #[test]
    fn creates_the_workspace_when_it_does_not_exist() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        assert!(!workspace.path().exists());
        let env = env();

        runner.run(command(&workspace, &env, "true")).unwrap();

        assert!(workspace.path().is_dir());
    }

    #[cfg(unix)]
    #[test]
    fn kills_a_command_that_exceeds_its_timeout() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        let outcome = runner
            .run(ShellCommand {
                run: run_id(),
                workspace: &workspace,
                interpreter: "sh",
                script: "sleep 5",
                env: &env,
                env_passthrough: &[],
                timeout: DurationSpec::from_secs(1),
                cancel: cancel_token(),
            })
            .unwrap();

        assert_eq!(outcome, ShellOutcome::TimedOut);
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.exists);
        assert!(reading.entries.iter().any(|entry| {
            entry.stream == transcript::STREAM_STATUS && entry.text == "timed out"
        }));
    }

    #[cfg(unix)]
    #[test]
    fn a_human_cancel_stops_a_running_shell_command() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();
        let cancel = CancellationToken::new();
        let canceller = cancel.clone();
        let cancelling = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            canceller.stop(StopReason::HumanCancel);
        });
        let started = Instant::now();

        let outcome = runner
            .run(ShellCommand {
                run: run_id(),
                workspace: &workspace,
                interpreter: "sh",
                script: "sleep 5",
                env: &env,
                env_passthrough: &[],
                timeout: DurationSpec::from_secs(10),
                cancel: &cancel,
            })
            .unwrap();
        cancelling.join().unwrap();

        assert_eq!(outcome, ShellOutcome::Cancelled);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "human cancellation waited {:?} for the shell",
            started.elapsed()
        );
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.entries.iter().any(|entry| {
            entry.stream == transcript::STREAM_STATUS && entry.text == "cancelled"
        }));
    }

    #[cfg(unix)]
    #[test]
    fn a_chatty_command_outcome_is_bounded_and_keeps_its_tail() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();
        let script = "i=0; while [ \"$i\" -lt 2000 ]; do \
            printf 'out-%04d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\\n' \"$i\"; \
            i=$((i + 1)); done; printf 'OUT-TAIL\\n'";

        let outcome = runner.run(command(&workspace, &env, script)).unwrap();

        let ShellOutcome::Success { stdout } = outcome else {
            panic!("expected success, got {outcome:?}");
        };
        assert!(
            stdout.len() <= transcript::MAX_SPOOL_TAIL_BYTES,
            "outcome grew to {} bytes",
            stdout.len()
        );
        assert!(stdout.ends_with("OUT-TAIL\n"), "{stdout:?}");
        let reading = transcript::read(workspace.path()).unwrap();
        let entry = reading
            .entries
            .iter()
            .find(|entry| entry.stream == transcript::STREAM_STDOUT)
            .expect("stdout entry");
        assert!(entry.truncated);
        assert_eq!(entry.text.len(), transcript::MAX_ENTRY_BYTES);
        assert!(entry.text.ends_with("OUT-TAIL\n"));
    }

    #[cfg(unix)]
    #[test]
    fn a_chatty_failing_command_bounds_stderr_and_keeps_its_tail() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();
        let script = "i=0; while [ \"$i\" -lt 2000 ]; do \
            printf 'err-%04d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\\n' \"$i\" >&2; \
            i=$((i + 1)); done; printf 'ERR-TAIL\\n' >&2; exit 3";

        let outcome = runner.run(command(&workspace, &env, script)).unwrap();

        let ShellOutcome::Failed { exit_code, stderr } = outcome else {
            panic!("expected failure, got {outcome:?}");
        };
        assert_eq!(exit_code, Some(3));
        assert!(
            stderr.len() <= transcript::MAX_SPOOL_TAIL_BYTES,
            "stderr grew to {} bytes",
            stderr.len()
        );
        assert!(stderr.ends_with("ERR-TAIL\n"), "{stderr:?}");
        let reading = transcript::read(workspace.path()).unwrap();
        let entry = reading
            .entries
            .iter()
            .find(|entry| entry.stream == transcript::STREAM_STDERR)
            .expect("stderr entry");
        assert!(entry.truncated);
        assert_eq!(entry.text.len(), transcript::MAX_ENTRY_BYTES);
        assert!(entry.text.ends_with("ERR-TAIL\n"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn kills_the_whole_process_group_on_timeout() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        let outcome = runner
            .run(ShellCommand {
                run: run_id(),
                workspace: &workspace,
                interpreter: "sh",
                script: "sleep 5 & echo $! > grandchild.pid; wait",
                env: &env,
                env_passthrough: &[],
                timeout: DurationSpec::from_secs(1),
                cancel: cancel_token(),
            })
            .unwrap();

        assert_eq!(outcome, ShellOutcome::TimedOut);

        let pid_file = workspace.path().join("grandchild.pid");
        let pid: i32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let proc_dir = PathBuf::from(format!("/proc/{pid}"));
        let deadline = Instant::now() + Duration::from_secs(2);
        while proc_dir.exists() {
            assert!(
                Instant::now() < deadline,
                "the grandchild process {pid} survived the timeout"
            );
            sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn reports_a_missing_interpreter_instead_of_panicking() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        let env = env();

        let error = runner
            .run(ShellCommand {
                run: run_id(),
                workspace: &workspace,
                interpreter: "ruche-interpreter-that-does-not-exist",
                script: "true",
                env: &env,
                env_passthrough: &[],
                timeout: DurationSpec::from_secs(10),
                cancel: cancel_token(),
            })
            .unwrap_err();

        assert!(matches!(error, ShellError::Execution(_)));
        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.exists);
        assert!(reading.entries.iter().any(|entry| {
            entry.stream == transcript::STREAM_STATUS
                && entry.text.contains("cannot start the interpreter")
        }));
    }

    /// The Windows interpreter is PowerShell: `-c` runs the script as a
    /// command, exactly like `sh -c`.
    #[cfg(windows)]
    mod windows {
        use super::*;

        fn command<'a>(
            workspace: &'a Workspace,
            env: &'a BTreeMap<String, String>,
            script: &'a str,
        ) -> ShellCommand<'a> {
            ShellCommand {
                run: run_id(),
                workspace,
                interpreter: "powershell.exe",
                script,
                env,
                env_passthrough: &[],
                timeout: DurationSpec::from_secs(10),
                cancel: cancel_token(),
            }
        }

        #[test]
        fn captures_standard_output() {
            let temp = TempDir::new();
            let (mut runner, workspace) = runner(&temp);
            let env = env();

            let outcome = runner
                .run(command(&workspace, &env, "[Console]::Out.Write('hello')"))
                .unwrap();

            assert_eq!(
                outcome,
                ShellOutcome::Success {
                    stdout: "hello".to_owned()
                }
            );
            assert!(workspace.path().is_dir());
        }

        #[test]
        fn captures_a_non_zero_exit_and_standard_error() {
            let temp = TempDir::new();
            let (mut runner, workspace) = runner(&temp);
            let env = env();

            let outcome = runner
                .run(command(
                    &workspace,
                    &env,
                    "[Console]::Error.WriteLine('boom'); exit 3",
                ))
                .unwrap();

            let ShellOutcome::Failed { exit_code, stderr } = outcome else {
                panic!("expected a failed outcome, got {outcome:?}");
            };
            assert_eq!(exit_code, Some(3));
            assert_eq!(stderr.trim(), "boom");
        }

        #[test]
        fn injects_the_environment_and_runs_in_the_workspace() {
            let temp = TempDir::new();
            let (mut runner, workspace) = runner(&temp);
            let env = env();

            let outcome = runner
                .run(command(
                    &workspace,
                    &env,
                    "Write-Output \"$env:RUCHE_RUN_ID|$env:EVENT_KEY\"; Write-Output (Get-Location).Path",
                ))
                .unwrap();

            let ShellOutcome::Success { stdout } = outcome else {
                panic!("expected success, got {outcome:?}");
            };
            let mut lines = stdout.lines();
            assert_eq!(lines.next(), Some("run-1|SAM-123"));
            assert_eq!(lines.next(), Some(workspace.path().to_str().unwrap()));
        }

        #[test]
        fn creates_the_workspace_when_it_does_not_exist() {
            let temp = TempDir::new();
            let (mut runner, workspace) = runner(&temp);
            assert!(!workspace.path().exists());
            let env = env();

            runner.run(command(&workspace, &env, "exit 0")).unwrap();

            assert!(workspace.path().is_dir());
        }

        #[test]
        fn kills_a_command_that_exceeds_its_timeout() {
            let temp = TempDir::new();
            let (mut runner, workspace) = runner(&temp);
            let env = env();

            let outcome = runner
                .run(ShellCommand {
                    run: run_id(),
                    workspace: &workspace,
                    interpreter: "powershell.exe",
                    script: "Start-Sleep -Seconds 5",
                    env: &env,
                    env_passthrough: &[],
                    timeout: DurationSpec::from_secs(1),
                    cancel: cancel_token(),
                })
                .unwrap();

            assert_eq!(outcome, ShellOutcome::TimedOut);
            assert!(!workspace.path().join(STDOUT_FILE).exists());
            assert!(!workspace.path().join(STDERR_FILE).exists());
        }
    }
}

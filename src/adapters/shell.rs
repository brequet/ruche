//! Deterministic shell execution: Playbook hooks and `runner: shell` bodies.
//!
//! Every command runs as `<interpreter> -c <script>` inside the Run's
//! Workspace, with the trigger environment added to the inherited one. Output
//! is spooled to files so a chatty command cannot deadlock on a full pipe while
//! its timeout is being enforced.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[cfg(windows)]
use process_wrap::std::JobObject;
#[cfg(unix)]
use process_wrap::std::ProcessGroup;
use process_wrap::std::{ChildWrapper, CommandWrap};

use crate::app::{
    ShellCommand, ShellError, ShellOutcome, ShellPort, Workspace, WorkspaceError, WorkspacePort,
};
use crate::domain::RunId;

/// Directory of per-Run Workspaces inside `.ruche/`.
pub const RUNS_DIR: &str = "runs";

/// Where a command's standard output is spooled inside its Workspace.
const STDOUT_FILE: &str = ".ruche.stdout";

/// Where a command's standard error is spooled inside its Workspace.
const STDERR_FILE: &str = ".ruche.stderr";

/// How often the child process is polled while a command runs.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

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

        let stdout_path = workspace.join(STDOUT_FILE);
        let stderr_path = workspace.join(STDERR_FILE);
        let stdout = File::create(&stdout_path)
            .map_err(|error| execution("cannot capture standard output", &error))?;
        let stderr = File::create(&stderr_path)
            .map_err(|error| execution("cannot capture standard error", &error))?;

        let mut child = match spawn(command, workspace, stdout, stderr) {
            Ok(child) => child,
            Err(error) => {
                remove_outputs(&stdout_path, &stderr_path);
                return Err(execution("cannot start the interpreter", &error));
            }
        };

        let timeout = Duration::from_secs(command.timeout.as_secs());
        let started = Instant::now();
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {}
                Err(error) => {
                    stop(&mut child);
                    remove_outputs(&stdout_path, &stderr_path);
                    return Err(execution("cannot wait for the command", &error));
                }
            }
            if started.elapsed() >= timeout {
                stop(&mut child);
                remove_outputs(&stdout_path, &stderr_path);
                return Ok(ShellOutcome::TimedOut);
            }
            sleep(POLL_INTERVAL);
        };

        let standard_output = read_output(&stdout_path);
        let standard_error = read_output(&stderr_path);
        remove_outputs(&stdout_path, &stderr_path);
        Ok(outcome(status, standard_output, standard_error))
    }
}

fn spawn(
    command: ShellCommand<'_>,
    workspace: &Path,
    stdout: File,
    stderr: File,
) -> io::Result<Box<dyn ChildWrapper>> {
    let mut process = Command::new(command.interpreter);
    process
        .arg("-c")
        .arg(command.script)
        .current_dir(workspace)
        .envs(command.env)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));

    // Put the command in its own process group so that stopping it also stops
    // anything it spawned; otherwise a timeout would orphan grandchildren.
    let mut wrapped = CommandWrap::from(process);
    #[cfg(unix)]
    wrapped.wrap(ProcessGroup::leader());
    #[cfg(windows)]
    wrapped.wrap(JobObject);

    wrapped.spawn()
}

fn stop(child: &mut Box<dyn ChildWrapper>) {
    // `kill` signals the whole process group and reaps every member.
    let _ = child.kill();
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

fn read_output(path: &Path) -> String {
    match fs::read(path) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => String::new(),
    }
}

fn remove_outputs(stdout: &Path, stderr: &Path) {
    let _ = fs::remove_file(stdout);
    let _ = fs::remove_file(stderr);
}

fn execution(context: &str, error: &io::Error) -> ShellError {
    ShellError::Execution(format!("{context}: {error}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::domain::DurationSpec;

    struct TempDir {
        path: PathBuf,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-shell-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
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
            timeout: DurationSpec::from_secs(10),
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

    #[test]
    fn creates_the_workspace_when_it_does_not_exist() {
        let temp = TempDir::new();
        let (mut runner, workspace) = runner(&temp);
        assert!(!workspace.path().exists());
        let env = env();

        runner.run(command(&workspace, &env, "true")).unwrap();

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
                interpreter: "sh",
                script: "sleep 5",
                env: &env,
                timeout: DurationSpec::from_secs(1),
            })
            .unwrap();

        assert_eq!(outcome, ShellOutcome::TimedOut);
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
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
                timeout: DurationSpec::from_secs(1),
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
                timeout: DurationSpec::from_secs(10),
            })
            .unwrap_err();

        assert!(matches!(error, ShellError::Execution(_)));
    }
}

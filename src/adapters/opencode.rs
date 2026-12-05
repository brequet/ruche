//! Harness execution through the `opencode` command-line runner.
//!
//! A Run's Harness is started as `opencode run --format json <prompt>` inside
//! its Workspace. The adapter spools standard output and error to files so the
//! Harness can be chatty without filling a pipe, waits for the first event that
//! names the Harness session, and parses the remaining NDJSON events once the
//! process exits. Standard output is deliberately kept away from the caller:
//! only the Run summary, token count and cost cross the port.

use std::collections::BTreeMap;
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
use serde_json::Value;

use crate::app::{
    ExecutionError, ExecutionHandle, ExecutionOutcome, ExecutionPort, ExecutionRequest, Workspace,
};
use crate::domain::RunId;

use super::shell::RUNS_DIR;

/// Where a Harness' standard output is spooled inside its Workspace.
const STDOUT_FILE: &str = ".ruche.opencode.stdout";

/// Where a Harness' standard error is spooled inside its Workspace.
const STDERR_FILE: &str = ".ruche.opencode.stderr";

/// How often the Harness process and its output are polled.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Longest summary kept from the last line of the last text event.
const SUMMARY_LIMIT: usize = 200;

/// How much of standard error is kept when describing a failure.
const STDERR_TAIL: usize = 400;

/// Executes agent prompts through the `opencode` Harness.
///
/// One adapter owns the running executions of a daemon lifetime. A Run can be
/// started, waited for and cancelled; an execution forgotten by `cancel` is
/// killed rather than leaked.
#[derive(Debug)]
pub struct OpenCodeAdapter {
    runs_root: PathBuf,
    binary: PathBuf,
    running: BTreeMap<RunId, Running>,
}

impl OpenCodeAdapter {
    /// An adapter whose Workspaces live under `runs_root`, using `binary`.
    pub fn new(runs_root: impl Into<PathBuf>, binary: impl Into<PathBuf>) -> Self {
        Self {
            runs_root: runs_root.into(),
            binary: binary.into(),
            running: BTreeMap::new(),
        }
    }

    /// An adapter rooted at `.ruche/runs/` that calls the `opencode` on `PATH`.
    pub fn under(ruche_dir: &Path) -> Self {
        Self::new(ruche_dir.join(RUNS_DIR), "opencode")
    }

    /// Use another executable as the Harness.
    pub fn with_binary(mut self, binary: impl Into<PathBuf>) -> Self {
        self.binary = binary.into();
        self
    }

    /// The directory that holds every Run Workspace.
    pub fn runs_root(&self) -> &Path {
        &self.runs_root
    }

    /// Record a started Harness and return its handle.
    fn register(
        &mut self,
        run: &RunId,
        session_id: String,
        child: Box<dyn ChildWrapper>,
        stdout: PathBuf,
        stderr: PathBuf,
        deadline: Instant,
    ) -> Result<ExecutionHandle, ExecutionError> {
        let handle = match ExecutionHandle::new(run.clone(), session_id) {
            Ok(handle) => handle,
            Err(error) => {
                let mut child = child;
                stop(&mut child);
                remove_spools(&stdout, &stderr);
                return Err(error);
            }
        };

        // A second start for the same Run replaces the first rather than
        // dropping a live child on the floor.
        if let Some(mut previous) = self.running.remove(run) {
            stop(&mut previous.child);
            remove_spools(&previous.stdout, &previous.stderr);
        }
        self.running.insert(
            run.clone(),
            Running {
                child,
                stdout,
                stderr,
                deadline,
            },
        );
        Ok(handle)
    }
}

impl ExecutionPort for OpenCodeAdapter {
    fn workspace(&self, run: &RunId) -> Workspace {
        Workspace::under(&self.runs_root, run)
    }

    fn start(&mut self, request: ExecutionRequest<'_>) -> Result<ExecutionHandle, ExecutionError> {
        let workspace = request.workspace.path();
        fs::create_dir_all(workspace)
            .map_err(|error| start_error("cannot create the workspace", &error))?;

        if let Some(template) = request.workspace_template {
            copy_contents(Path::new(template), workspace).map_err(|error| {
                ExecutionError::Start(format!(
                    "cannot seed the workspace from {template}: {error}"
                ))
            })?;
        }

        let stdout_path = workspace.join(STDOUT_FILE);
        let stderr_path = workspace.join(STDERR_FILE);
        let stdout = File::create(&stdout_path)
            .map_err(|error| start_error("cannot capture the harness output", &error))?;
        let stderr = match File::create(&stderr_path) {
            Ok(stderr) => stderr,
            Err(error) => {
                let _ = fs::remove_file(&stdout_path);
                return Err(start_error("cannot capture the harness errors", &error));
            }
        };

        let timeout = Duration::from_secs(request.timeout.as_secs());
        let started = Instant::now();
        let mut child = match spawn(&self.binary, request, workspace, stdout, stderr) {
            Ok(child) => child,
            Err(error) => {
                remove_spools(&stdout_path, &stderr_path);
                return Err(start_error("cannot start the harness", &error));
            }
        };
        let deadline = started.checked_add(timeout).unwrap_or(started);

        let mut buffer = String::new();
        let mut offset = 0;
        loop {
            if let Err(error) = read_growth(&stdout_path, &mut offset, &mut buffer) {
                stop(&mut child);
                remove_spools(&stdout_path, &stderr_path);
                return Err(start_error("cannot read the harness output", &error));
            }

            if let Some(session_id) = session_id_in_complete_lines(&buffer) {
                return self.register(
                    request.run,
                    session_id,
                    child,
                    stdout_path,
                    stderr_path,
                    deadline,
                );
            }

            match child.try_wait() {
                Ok(Some(status)) => {
                    // The child may have written its session id and exited
                    // between two polls; read everything before giving up.
                    let stdout_text = read_text(&stdout_path);
                    if let Some(session_id) = session_id_in_lines(&stdout_text) {
                        return self.register(
                            request.run,
                            session_id,
                            child,
                            stdout_path,
                            stderr_path,
                            deadline,
                        );
                    }
                    let stderr_text = read_text(&stderr_path);
                    remove_spools(&stdout_path, &stderr_path);
                    return Err(exit_without_session(status, &stdout_text, &stderr_text));
                }
                Ok(None) => {}
                Err(error) => {
                    stop(&mut child);
                    remove_spools(&stdout_path, &stderr_path);
                    return Err(start_error("cannot wait for the harness", &error));
                }
            }

            if Instant::now() >= deadline {
                stop(&mut child);
                remove_spools(&stdout_path, &stderr_path);
                return Err(ExecutionError::TimedOut);
            }
            sleep(POLL_INTERVAL);
        }
    }

    fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
        let Some(mut running) = self.running.remove(handle.run()) else {
            return Err(ExecutionError::Cancelled);
        };

        let status = loop {
            match running.child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {}
                Err(error) => {
                    stop(&mut running.child);
                    remove_spools(&running.stdout, &running.stderr);
                    return Err(ExecutionError::Failed(format!(
                        "cannot wait for the harness: {error}"
                    )));
                }
            }
            if Instant::now() >= running.deadline {
                stop(&mut running.child);
                remove_spools(&running.stdout, &running.stderr);
                return Err(ExecutionError::TimedOut);
            }
            sleep(POLL_INTERVAL);
        };

        let stdout = read_text(&running.stdout);
        let stderr = read_text(&running.stderr);
        remove_spools(&running.stdout, &running.stderr);

        let report = parse_report(&stdout);
        if status.success() {
            Ok(ExecutionOutcome {
                harness_session_id: report
                    .session_id
                    .unwrap_or_else(|| handle.harness_session_id().to_owned()),
                summary: report.summary,
                tokens: report.tokens,
                cost: report.cost,
            })
        } else {
            Err(ExecutionError::Failed(failure_message(
                status.code(),
                &stderr,
                report.error.as_deref(),
            )))
        }
    }

    fn cancel(&mut self, handle: &ExecutionHandle) -> Result<(), ExecutionError> {
        if let Some(mut running) = self.running.remove(handle.run()) {
            stop(&mut running.child);
            remove_spools(&running.stdout, &running.stderr);
        }
        Ok(())
    }
}

/// One Harness process still running, with everything `wait` needs after it.
#[derive(Debug)]
struct Running {
    child: Box<dyn ChildWrapper>,
    stdout: PathBuf,
    stderr: PathBuf,
    deadline: Instant,
}

/// What the Harness events described, independent of how the process ended.
#[derive(Debug, Default)]
struct Report {
    session_id: Option<String>,
    summary: Option<String>,
    tokens: Option<u64>,
    cost: Option<f64>,
    error: Option<String>,
}

fn spawn(
    binary: &Path,
    request: ExecutionRequest<'_>,
    workspace: &Path,
    stdout: File,
    stderr: File,
) -> io::Result<Box<dyn ChildWrapper>> {
    let mut process = Command::new(binary);
    process
        .arg("run")
        .arg("--format")
        .arg("json")
        .arg(request.prompt)
        .current_dir(workspace)
        .envs(request.env)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));

    // A Harness may spawn helpers of its own; putting it at the head of a new
    // process group lets a cancellation stop the whole tree.
    let mut wrapped = CommandWrap::from(process);
    #[cfg(unix)]
    wrapped.wrap(ProcessGroup::leader());
    #[cfg(windows)]
    wrapped.wrap(JobObject);

    wrapped.spawn()
}

/// Stop the Harness and every process in its group, then reap them.
fn stop(child: &mut Box<dyn ChildWrapper>) {
    let _ = child.kill();
}

/// Copy the contents of `source` into the existing directory `target`.
///
/// Only regular files and directories are copied; symbolic links and special
/// entries are skipped so a template cannot smuggle a path outside the
/// Workspace.
fn copy_contents(source: &Path, target: &Path) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let destination = target.join(entry.file_name());

        if file_type.is_file() {
            fs::copy(entry.path(), destination)?;
        } else if file_type.is_dir() {
            fs::create_dir_all(&destination)?;
            copy_contents(&entry.path(), &destination)?;
        }
    }
    Ok(())
}

/// Append bytes written since `offset` to `buffer`.
fn read_growth(path: &Path, offset: &mut u64, buffer: &mut String) -> io::Result<()> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(*offset))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    *offset += bytes.len() as u64;
    buffer.push_str(&String::from_utf8_lossy(&bytes));
    Ok(())
}

fn read_text(path: &Path) -> String {
    match fs::read(path) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => String::new(),
    }
}

fn remove_spools(stdout: &Path, stderr: &Path) {
    let _ = fs::remove_file(stdout);
    let _ = fs::remove_file(stderr);
}

/// The first session id among complete lines, ignoring a partially written one.
fn session_id_in_complete_lines(buffer: &str) -> Option<String> {
    let complete = match buffer.rfind('\n') {
        Some(index) => &buffer[..=index],
        None => return None,
    };
    session_id_in_lines(complete)
}

/// The first session id anywhere in an already finished output.
fn session_id_in_lines(text: &str) -> Option<String> {
    text.lines().find_map(session_id_of_line)
}

fn session_id_of_line(line: &str) -> Option<String> {
    let value: Value = serde_json::from_str(line.trim()).ok()?;
    session_id_of_value(&value)
}

fn session_id_of_value(value: &Value) -> Option<String> {
    let candidate = value
        .get("sessionID")
        .and_then(Value::as_str)
        .or_else(|| value.pointer("/part/sessionID").and_then(Value::as_str))?;
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// Turn the NDJSON events into the outcome fields the Run records.
fn parse_report(stdout: &str) -> Report {
    let mut report = Report::default();

    for line in stdout.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };

        if let Some(session_id) = session_id_of_value(&value) {
            report.session_id = Some(session_id);
        }

        match value.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(text) = value.pointer("/part/text").and_then(Value::as_str) {
                    let line = text
                        .lines()
                        .rev()
                        .map(str::trim)
                        .find(|line| !line.is_empty());
                    if let Some(line) = line {
                        report.summary = Some(line.chars().take(SUMMARY_LIMIT).collect());
                    }
                }
            }
            Some("step_finish") => {
                if let Some(tokens) = value.pointer("/part/tokens") {
                    let step = token_total(tokens);
                    report.tokens = Some(report.tokens.unwrap_or(0).saturating_add(step));
                }
                if let Some(cost) = value.pointer("/part/cost").and_then(Value::as_f64) {
                    report.cost = Some(report.cost.unwrap_or(0.0) + cost);
                }
            }
            Some("error") => {
                let message = value
                    .pointer("/error/data/message")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        value
                            .pointer("/part/error/data/message")
                            .and_then(Value::as_str)
                    });
                if let Some(message) = message {
                    let message = message.trim();
                    if !message.is_empty() {
                        report.error = Some(message.to_owned());
                    }
                }
            }
            _ => {}
        }
    }

    report
}

/// Tokens reported by one `step_finish`, preferring the aggregate `total`.
fn token_total(tokens: &Value) -> u64 {
    if let Some(total) = tokens.get("total").and_then(Value::as_u64) {
        return total;
    }

    let direct = ["input", "output", "reasoning"]
        .iter()
        .filter_map(|key| tokens.get(*key).and_then(Value::as_u64))
        .sum::<u64>();
    let cached = ["read", "write"]
        .iter()
        .filter_map(|key| {
            tokens
                .pointer("/cache")
                .and_then(|cache| cache.get(*key))
                .and_then(Value::as_u64)
        })
        .sum::<u64>();

    direct.saturating_add(cached)
}

fn exit_without_session(status: ExitStatus, stdout: &str, stderr: &str) -> ExecutionError {
    let report = parse_report(stdout);
    if status.success() {
        let stderr = stderr.trim();
        let message = if stderr.is_empty() {
            "the harness exited without a session id".to_owned()
        } else {
            format!(
                "the harness exited without a session id: {}",
                tail(stderr, STDERR_TAIL)
            )
        };
        ExecutionError::Start(message)
    } else {
        ExecutionError::Failed(failure_message(
            status.code(),
            stderr,
            report.error.as_deref(),
        ))
    }
}

/// Describe a non-zero exit in a form fit for the Run's error field.
fn failure_message(exit_code: Option<i32>, stderr: &str, event_error: Option<&str>) -> String {
    let mut message = match exit_code {
        Some(code) => format!("exited with code {code}"),
        None => "was terminated by a signal".to_owned(),
    };

    let stderr = stderr.trim();
    if !stderr.is_empty() {
        message.push_str(": ");
        message.push_str(&tail(stderr, STDERR_TAIL));
    }
    if let Some(event_error) = event_error {
        let event_error = event_error.trim();
        if !event_error.is_empty() {
            message.push_str(": harness error: ");
            message.push_str(event_error);
        }
    }

    message
}

/// The last `limit` characters of `text`.
fn tail(text: &str, limit: usize) -> String {
    let characters: Vec<char> = text.chars().collect();
    if characters.len() <= limit {
        return text.to_owned();
    }
    characters[characters.len() - limit..].iter().collect()
}

fn start_error(context: &str, error: &io::Error) -> ExecutionError {
    ExecutionError::Start(format!("{context}: {error}"))
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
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
                "ruche-opencode-{}-{}",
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

    fn adapter(temp: &TempDir, body: &str) -> OpenCodeAdapter {
        let binary = temp.path.join("fake-opencode");
        // Write to a staging file and rename it into place: exec'ing the same
        // inode that is still open for writing can fail with ETXTBSY when
        // sibling tests fork at the wrong moment.
        let staging = temp.path.join("fake-opencode.staging");
        fs::write(&staging, body).unwrap();
        let mut permissions = fs::metadata(&staging).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&staging, permissions).unwrap();
        fs::rename(&staging, &binary).unwrap();
        OpenCodeAdapter::new(temp.path.join("runs"), binary)
    }

    fn env() -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        env.insert("RUCHE_RUN_ID".to_owned(), "run-1".to_owned());
        env.insert("EVENT_KEY".to_owned(), "SAM-123".to_owned());
        env
    }

    fn request<'a>(
        workspace: &'a Workspace,
        prompt: &'a str,
        env: &'a BTreeMap<String, String>,
        template: Option<&'a str>,
        timeout_secs: u64,
    ) -> ExecutionRequest<'a> {
        ExecutionRequest {
            run: run_id(),
            workspace,
            workspace_template: template,
            prompt,
            env,
            timeout: DurationSpec::from_secs(timeout_secs),
        }
    }

    #[test]
    fn runs_the_harness_and_parses_its_events() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$@" > args.txt
printf '%s|%s\n' "${RUCHE_RUN_ID:-}" "${EVENT_KEY:-}" > env.txt
pwd > cwd.txt
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"first"}}'
echo '{"type":"text","part":{"text":"  final answer  "}}'
echo '{"type":"step_finish","part":{"tokens":{"input":10,"output":5,"reasoning":2,"cache":{"read":3,"write":1}},"cost":0.25}}'
echo '{"type":"step_finish","part":{"tokens":{"total":100},"cost":0.5}}'
"#,
        );
        let workspace = adapter.workspace(run_id());

        let template = temp.path.join("template");
        fs::create_dir_all(template.join("nested")).unwrap();
        fs::write(template.join("hello.txt"), "hello").unwrap();
        fs::write(template.join("nested").join("inner.txt"), "inner").unwrap();

        let env = env();
        let prompt = "implement SAM-123";
        let handle = adapter
            .start(request(
                &workspace,
                prompt,
                &env,
                Some(template.to_str().unwrap()),
                10,
            ))
            .unwrap();

        assert_eq!(handle.run(), run_id());
        assert_eq!(handle.harness_session_id(), "session-1");

        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.harness_session_id, "session-1");
        assert_eq!(outcome.summary.as_deref(), Some("final answer"));
        assert_eq!(outcome.tokens, Some(121));
        assert_eq!(outcome.cost, Some(0.75));

        // Template contents land directly in the workspace, not under a copy of
        // the template directory itself.
        assert_eq!(
            fs::read_to_string(workspace.path().join("hello.txt")).unwrap(),
            "hello"
        );
        assert_eq!(
            fs::read_to_string(workspace.path().join("nested").join("inner.txt")).unwrap(),
            "inner"
        );
        assert!(!workspace.path().join("template").exists());

        assert_eq!(
            fs::read_to_string(workspace.path().join("env.txt"))
                .unwrap()
                .trim(),
            "run-1|SAM-123"
        );
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["run", "--format", "json", prompt]
        );
        assert_eq!(
            fs::read_to_string(workspace.path().join("cwd.txt"))
                .unwrap()
                .trim(),
            workspace.path().to_str().unwrap()
        );

        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn reports_a_non_zero_exit_and_the_stderr_tail() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo 'boom' >&2
echo '{"type":"error","error":{"data":{"message":"model exploded"}}}'
exit 3
"#,
        );
        let workspace = adapter.workspace(run_id());
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, None, 10))
            .unwrap();
        let error = adapter.wait(&handle).unwrap_err();

        let message = error.to_string();
        assert!(matches!(error, ExecutionError::Failed(_)), "{message}");
        assert!(message.contains('3'), "{message}");
        assert!(message.contains("boom"), "{message}");
        assert!(message.contains("model exploded"), "{message}");
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn times_out_when_the_harness_never_emits_a_session_id() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, "#!/bin/sh\nsleep 5\n");
        let workspace = adapter.workspace(run_id());
        let env = env();

        let error = adapter
            .start(request(&workspace, "do it", &env, None, 1))
            .unwrap_err();

        assert_eq!(error, ExecutionError::TimedOut);
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn times_out_after_the_session_started_and_kills_the_harness() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            "#!/bin/sh\necho '{\"type\":\"step_start\",\"sessionID\":\"session-1\"}'\nsleep 5\n",
        );
        let workspace = adapter.workspace(run_id());
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, None, 1))
            .unwrap();
        let error = adapter.wait(&handle).unwrap_err();

        assert_eq!(error, ExecutionError::TimedOut);
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn cancelling_stops_a_running_harness() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            "#!/bin/sh\necho '{\"type\":\"step_start\",\"sessionID\":\"session-1\"}'\nsleep 5\n",
        );
        let workspace = adapter.workspace(run_id());
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, None, 10))
            .unwrap();
        adapter.cancel(&handle).unwrap();

        assert_eq!(adapter.wait(&handle), Err(ExecutionError::Cancelled));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn refuses_a_harness_that_exits_without_a_session_id() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"text","part":{"text":"no session"}}'
exit 0
"#,
        );
        let workspace = adapter.workspace(run_id());
        let env = env();

        let error = adapter
            .start(request(&workspace, "do it", &env, None, 10))
            .unwrap_err();

        assert!(matches!(error, ExecutionError::Start(_)), "{error:?}");
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn tolerates_blank_and_non_json_lines() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-2"}'
echo
echo 'not json at all'
echo '{"type":"text","part":{"text":"still parsed"}}'
echo '{"type":"text","part":{"text":"   "}}'
"#,
        );
        let workspace = adapter.workspace(run_id());
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, None, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.harness_session_id, "session-2");
        assert_eq!(outcome.summary.as_deref(), Some("still parsed"));
        assert_eq!(outcome.tokens, None);
        assert_eq!(outcome.cost, None);
    }

    #[test]
    fn keeps_only_the_last_line_of_a_multi_line_answer() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
printf '%s\n' '{"type":"step_start","sessionID":"session-3"}'
printf '%s\n' '{"type":"text","part":{"text":"line one\nline two\n\n"}}'
"#,
        );
        let workspace = adapter.workspace(run_id());
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, None, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.summary.as_deref(), Some("line two"));
    }

    #[test]
    fn a_missing_template_fails_the_start() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, "#!/bin/sh\nexit 0\n");
        let workspace = adapter.workspace(run_id());
        let env = env();
        let missing = temp.path.join("does-not-exist");

        let error = adapter
            .start(request(
                &workspace,
                "do it",
                &env,
                Some(missing.to_str().unwrap()),
                10,
            ))
            .unwrap_err();

        assert!(matches!(error, ExecutionError::Start(_)), "{error:?}");
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn copies_template_contents_directly_into_the_target() {
        let temp = TempDir::new();
        let source = temp.path.join("source");
        let target = temp.path.join("target");
        fs::create_dir_all(source.join("a").join("b")).unwrap();
        fs::create_dir_all(&target).unwrap();
        fs::write(source.join("root.txt"), "root").unwrap();
        fs::write(source.join("a").join("b").join("deep.txt"), "deep").unwrap();

        copy_contents(&source, &target).unwrap();

        assert_eq!(fs::read_to_string(target.join("root.txt")).unwrap(), "root");
        assert_eq!(
            fs::read_to_string(target.join("a").join("b").join("deep.txt")).unwrap(),
            "deep"
        );
        assert!(!target.join("source").exists());
    }

    #[test]
    fn skips_symbolic_links_in_a_template() {
        let temp = TempDir::new();
        let source = temp.path.join("source");
        let target = temp.path.join("target");
        fs::create_dir_all(&source).unwrap();
        fs::create_dir_all(&target).unwrap();
        fs::write(source.join("real.txt"), "real").unwrap();
        std::os::unix::fs::symlink(source.join("real.txt"), source.join("link.txt")).unwrap();

        copy_contents(&source, &target).unwrap();

        assert!(target.join("real.txt").is_file());
        assert!(!target.join("link.txt").exists());
    }
}

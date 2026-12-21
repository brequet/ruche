//! Harness execution through the `opencode` command-line runner.
//!
//! A Run's Harness is started as `opencode run --standalone --format json`
//! inside its Workspace, with the rendered prompt written to
//! `.ruche.prompt.md` and attached as the child's standard input. Keeping the
//! prompt off argv avoids the Windows command-line length limit and preserves
//! its text unchanged. `standalone` defaults to true and can be disabled so
//! the command omits `--standalone`. When a Playbook enables `session_reuse`,
//! the adapter passes `--session <id>` for the previous Harness session.
//! When the `harness` configuration sets a model, agent or permission, the
//! adapter writes a workspace-local `opencode.json` only when the Workspace
//! does not already contain one: a template-provided file always wins.
//!
//! The adapter spools standard output and error to files so the Harness can be
//! chatty without filling a pipe, waits for the first stream line that names
//! the Harness session, and streams the remaining NDJSON lines once the
//! process exits. Standard output is deliberately kept away from the caller:
//! only the Run summary, token count and cost cross the port.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::app::{
    CancellationToken, ExecutionError, ExecutionHandle, ExecutionOutcome, ExecutionPort,
    ExecutionRequest, ExecutionStatus,
};
use crate::domain::{HarnessConfig, RunId};

use super::subprocess::{POLL_INTERVAL, Process, WaitOutcome, configure_child_env, deadline_after};
use super::transcript::{self, RUNNER_OPENCODE};

/// Where a Harness' standard output is spooled inside its Workspace.
const STDOUT_FILE: &str = ".ruche.opencode.stdout";

/// Where a Harness' standard error is spooled inside its Workspace.
const STDERR_FILE: &str = ".ruche.opencode.stderr";

/// Where the rendered prompt is written before being attached as stdin.
const PROMPT_FILE: &str = ".ruche.prompt.md";

/// Workspace-local OpenCode configuration generated from `harness` settings.
const OPENCODE_CONFIG_FILE: &str = "opencode.json";

/// Schema reference written to a generated `opencode.json`.
const OPENCODE_SCHEMA: &str = "https://opencode.ai/config.json";

/// Longest summary kept from the last line of the last text stream line.
const SUMMARY_LIMIT: usize = 200;

/// How much of standard error is kept when describing a failure.
const STDERR_TAIL: usize = 400;

/// Maximum bytes read from the stdout spool at a time while polling.
const SPOOL_CHUNK_BYTES: usize = 16 * 1024;

/// Maximum bytes kept from an unterminated line while scanning for a session id.
const SESSION_LINE_LIMIT: usize = 64 * 1024;

/// Maximum bytes kept from one NDJSON line while streaming the final report.
///
/// A line longer than this is drained without buffering and ignored, so a
/// chatty child cannot force an unbounded allocation with one huge line.
const MAX_REPORT_LINE_BYTES: usize = 256 * 1024;

/// Executes agent prompts through the `opencode` Harness.
///
/// An adapter owns the executions it has started; the Daemon builds one per
/// cycle. A Run can be started, waited for and cancelled; an execution that is
/// never waited for is stopped when the adapter is dropped.
#[derive(Debug)]
pub struct OpenCodeAdapter {
    binary: PathBuf,
    running: BTreeMap<RunId, Running>,
}

impl OpenCodeAdapter {
    /// An adapter that runs `binary` as the Harness.
    pub fn new(binary: impl Into<PathBuf>) -> Self {
        Self {
            binary: binary.into(),
            running: BTreeMap::new(),
        }
    }

    /// Record a started Harness and return its handle.
    fn register(
        &mut self,
        run: &RunId,
        workspace: &Path,
        session_id: String,
        mut process: Process,
        deadline: Instant,
        cancel: CancellationToken,
    ) -> Result<ExecutionHandle, ExecutionError> {
        let handle = match ExecutionHandle::new(run.clone(), session_id) {
            Ok(handle) => handle,
            Err(error) => {
                let status = format!("cannot register the harness handle: {error}");
                record_and_stop(workspace, &mut process, &status);
                return Err(error);
            }
        };

        self.running.insert(
            run.clone(),
            Running {
                process,
                workspace: workspace.to_path_buf(),
                deadline,
                cancelled: false,
                cancel,
            },
        );
        Ok(handle)
    }
}

impl Drop for OpenCodeAdapter {
    fn drop(&mut self) {
        for mut running in std::mem::take(&mut self.running).into_values() {
            let status = if running.cancelled {
                "cancelled when the adapter was dropped"
            } else {
                "stopped when the adapter was dropped"
            };
            record_and_stop(&running.workspace, &mut running.process, status);
        }
    }
}

impl ExecutionPort for OpenCodeAdapter {
    fn start(&mut self, request: ExecutionRequest<'_>) -> Result<ExecutionHandle, ExecutionError> {
        // The spools are truncated before the new process starts, so retire a
        // previous Harness (usually a retained cancelled one) first: shutting it
        // down afterwards would remove the new Harness' spools.
        if let Some(mut previous) = self.running.remove(request.run) {
            let status = if previous.cancelled {
                "cancelled when a new harness start replaced it"
            } else {
                "stopped when a new harness start replaced it"
            };
            record_and_stop(&previous.workspace, &mut previous.process, status);
        }

        let workspace = request.workspace.path();
        fs::create_dir_all(workspace)
            .map_err(|error| start_error("cannot create the workspace", &error))?;

        let timeout = Duration::from_secs(request.timeout.as_secs());
        let started = Instant::now();
        let deadline = deadline_after(started, timeout);
        let cancel = request.cancel.clone();
        if cancel.is_cancelled() {
            let _ = transcript::record_step(
                workspace,
                RUNNER_OPENCODE,
                "",
                "",
                "cancelled before the harness started",
            );
            return Err(ExecutionError::Cancelled);
        }

        let prompt_path = workspace.join(PROMPT_FILE);
        if let Err(error) = fs::write(&prompt_path, request.prompt) {
            let status = format!("cannot write the harness prompt: {error}");
            let _ = transcript::record_step(workspace, RUNNER_OPENCODE, "", "", &status);
            return Err(start_error("cannot write the harness prompt", &error));
        }
        if let Err(error) = write_opencode_config(workspace, request.harness) {
            let status = format!("cannot write the harness configuration: {error}");
            let _ = transcript::record_step(workspace, RUNNER_OPENCODE, "", "", &status);
            return Err(start_error(
                "cannot write the harness configuration",
                &error,
            ));
        }
        let prompt_file = match File::open(&prompt_path) {
            Ok(file) => file,
            Err(error) => {
                let status = format!("cannot open the harness prompt: {error}");
                let _ = transcript::record_step(workspace, RUNNER_OPENCODE, "", "", &status);
                return Err(start_error("cannot open the harness prompt", &error));
            }
        };

        let mut process = match Process::spawn_with_stdin(
            harness_command(&self.binary, request, workspace),
            workspace,
            STDOUT_FILE,
            STDERR_FILE,
            Stdio::from(prompt_file),
        ) {
            Ok(process) => process,
            Err(error) => {
                let status = format!("cannot start the harness: {error}");
                let _ = transcript::record_step(workspace, RUNNER_OPENCODE, "", "", &status);
                return Err(start_error("cannot start the harness", &error));
            }
        };

        let mut scanner = SessionScanner::default();
        let mut offset = 0;
        let mut chunk = Vec::new();
        loop {
            // A stop that lands before the Harness named its session leaves
            // no handle to store: stop the process group and report a
            // cancellation the orchestrator can record cleanly.
            if cancel.is_cancelled() {
                record_and_stop(
                    workspace,
                    &mut process,
                    "cancelled before the harness named its session",
                );
                return Err(ExecutionError::Cancelled);
            }

            loop {
                match process.read_stdout_chunk(&mut offset, SPOOL_CHUNK_BYTES, &mut chunk) {
                    Ok(0) => break,
                    Ok(read) => {
                        if let Some(session_id) = scanner.push(&chunk[..read]) {
                            return self.register(
                                request.run,
                                workspace,
                                session_id,
                                process,
                                deadline,
                                cancel,
                            );
                        }
                        if read < SPOOL_CHUNK_BYTES {
                            break;
                        }
                    }
                    Err(error) => {
                        let status = format!("cannot read the harness output: {error}");
                        record_and_stop(workspace, &mut process, &status);
                        return Err(start_error("cannot read the harness output", &error));
                    }
                }
            }

            match process.try_wait() {
                Ok(Some(status)) => {
                    // The child may have written its session id and exited
                    // between two polls; drain the spool before giving up.
                    loop {
                        match process.read_stdout_chunk(&mut offset, SPOOL_CHUNK_BYTES, &mut chunk)
                        {
                            Ok(0) => {
                                if let Some(session_id) = scanner.finish() {
                                    return self.register(
                                        request.run,
                                        workspace,
                                        session_id,
                                        process,
                                        deadline,
                                        cancel,
                                    );
                                }
                                break;
                            }
                            Ok(read) => {
                                if let Some(session_id) = scanner.push(&chunk[..read]) {
                                    return self.register(
                                        request.run,
                                        workspace,
                                        session_id,
                                        process,
                                        deadline,
                                        cancel,
                                    );
                                }
                            }
                            Err(error) => {
                                let status = format!("cannot read the harness output: {error}");
                                record_and_stop(workspace, &mut process, &status);
                                return Err(start_error("cannot read the harness output", &error));
                            }
                        }
                    }
                    let report = parse_report_file(process.stdout_path());
                    let stdout_text = process.stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                    let stderr_text = process.stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
                    let error = exit_without_session(status, &report, &stderr_text);
                    let _ = transcript::record_step(
                        workspace,
                        RUNNER_OPENCODE,
                        &stdout_text,
                        &stderr_text,
                        &error.to_string(),
                    );
                    process.remove_spools();
                    return Err(error);
                }
                Ok(None) => {}
                Err(error) => {
                    let status = format!("cannot wait for the harness: {error}");
                    record_and_stop(workspace, &mut process, &status);
                    return Err(start_error("cannot wait for the harness", &error));
                }
            }

            if Instant::now() >= deadline {
                record_and_stop(
                    workspace,
                    &mut process,
                    "timed out before the harness named its session",
                );
                return Err(ExecutionError::TimedOut);
            }
            sleep(POLL_INTERVAL);
        }
    }

    fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
        let Some(mut running) = self.running.remove(handle.run()) else {
            return Err(ExecutionError::Transport("no such execution".to_owned()));
        };

        let completion = match running
            .process
            .wait_until_cancelled(running.deadline, || running.cancel.is_cancelled())
        {
            Ok(completion) => completion,
            Err(error) => {
                let status = format!("cannot wait for the harness: {error}");
                record_and_stop(&running.workspace, &mut running.process, &status);
                return Err(ExecutionError::Transport(status));
            }
        };

        let report = parse_report_file(running.process.stdout_path());
        let stdout_text = running
            .process
            .stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
        let stderr_text = running
            .process
            .stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
        // Only a cancellation observed while the process was still running may
        // rewrite its status. A token cancelled after a successful exit must
        // not turn the work into an interruption.
        let cancelled = running.cancelled || matches!(completion, WaitOutcome::Cancelled);
        let status = if cancelled {
            // A cancellation is a request: the Harness reports Cancelled
            // even if the killed process has a status of its own. The
            // orchestrator records the Run itself from the token's stop reason.
            ExecutionStatus::Cancelled
        } else {
            match completion {
                WaitOutcome::TimedOut => ExecutionStatus::TimedOut,
                WaitOutcome::Exited(status) => exit_status(status, &stderr_text, &report),
                WaitOutcome::Cancelled => ExecutionStatus::Cancelled,
            }
        };
        let _ = transcript::record_step(
            &running.workspace,
            RUNNER_OPENCODE,
            &stdout_text,
            &stderr_text,
            &describe_status(&status),
        );
        running.process.remove_spools();
        let harness_session_id = report
            .session_id
            .unwrap_or_else(|| handle.harness_session_id().to_owned());
        Ok(ExecutionOutcome {
            harness_session_id,
            status,
            summary: report.summary,
            tokens: report.tokens,
            cost: report.cost,
        })
    }

    fn cancel(&mut self, handle: &ExecutionHandle) -> Result<(), ExecutionError> {
        let Some(running) = self.running.get_mut(handle.run()) else {
            return Ok(());
        };
        if running.cancelled {
            return Ok(());
        }
        // A Harness that already ended keeps its real status; cancelling it
        // afterwards must not rewrite that status to Cancelled.
        if matches!(running.process.try_wait(), Ok(Some(_))) {
            return Ok(());
        }

        // Keep the entry and its spools so `wait` can still report the usage
        // the Harness produced before it was stopped.
        running.process.stop();
        running.cancelled = true;
        Ok(())
    }
}

/// One Harness retained until `wait`, running or cancelled, with everything
/// `wait` needs after it.
#[derive(Debug)]
struct Running {
    process: Process,
    workspace: PathBuf,
    deadline: Instant,
    cancelled: bool,
    /// The cycle's cancellation flag, observed while waiting.
    cancel: CancellationToken,
}

/// What the Harness stream lines described, independent of how the process ended.
#[derive(Debug, Default)]
struct Report {
    session_id: Option<String>,
    summary: Option<String>,
    tokens: Option<u64>,
    cost: Option<f64>,
    /// Text of a fatal error event, if any. Any error event fails the
    /// execution, even when the process exits with code 0.
    error: Option<String>,
}

fn harness_command(binary: &Path, request: ExecutionRequest<'_>, workspace: &Path) -> Command {
    let mut process = Command::new(binary);
    process.arg("run");
    if request.harness.standalone() {
        process.arg("--standalone");
    }
    process.arg("--format").arg("json").current_dir(workspace);
    if let Some(session_id) = request
        .resume_session_id
        .map(str::trim)
        .filter(|session_id| !session_id.is_empty())
    {
        process.arg("--session").arg(session_id);
    }
    configure_child_env(&mut process, request.env_passthrough, request.env);
    process
}

/// Write a workspace-local `opencode.json` when `harness` sets any override.
///
/// Precedence: a file already present in the Workspace (typically copied from
/// the Playbook's `workspace_template`, or created by a hook) is never
/// overwritten. Ruche creates `opencode.json` only when it is absent.
fn write_opencode_config(workspace: &Path, harness: &HarnessConfig) -> io::Result<()> {
    let Some(config) = opencode_config(harness) else {
        return Ok(());
    };
    let mut contents = serde_json::to_string_pretty(&config)
        .map_err(|error| io::Error::other(error.to_string()))?;
    contents.push('\n');

    let path = workspace.join(OPENCODE_CONFIG_FILE);
    let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(()),
        Err(error) => return Err(error),
    };
    if let Err(error) = file.write_all(contents.as_bytes()) {
        let _ = fs::remove_file(&path);
        return Err(error);
    }
    Ok(())
}

/// Build the OpenCode configuration document from `harness`.
///
/// The field names follow the OpenCode configuration schema: `model` selects
/// the default model, `default_agent` selects the primary agent, and the
/// permission profile uses `permissions` for an ordered rule list (OpenCode
/// v2) or `permission` for a legacy action/object profile.
fn opencode_config(harness: &HarnessConfig) -> Option<Value> {
    if !harness.has_overrides() {
        return None;
    }
    let mut object = serde_json::Map::new();
    object.insert(
        "$schema".to_owned(),
        Value::String(OPENCODE_SCHEMA.to_owned()),
    );
    if let Some(model) = harness.model() {
        object.insert("model".to_owned(), Value::String(model.to_owned()));
    }
    if let Some(agent) = harness.agent() {
        object.insert("default_agent".to_owned(), Value::String(agent.to_owned()));
    }
    if let Some(permission) = harness.permission() {
        let key = if permission.is_array() {
            "permissions"
        } else {
            "permission"
        };
        object.insert(key.to_owned(), permission.clone());
    }
    Some(Value::Object(object))
}

/// A bounded scanner that looks for the first session id in complete lines.
///
/// It keeps at most one partial line up to [`SESSION_LINE_LIMIT`]. A line that
/// grows beyond the limit is discarded until its newline, so a chatty Harness
/// cannot grow memory before the session id appears.
#[derive(Debug, Default)]
struct SessionScanner {
    partial: Vec<u8>,
    overflowing: bool,
}

impl SessionScanner {
    /// Consume one chunk and return the first session id in a complete line.
    fn push(&mut self, chunk: &[u8]) -> Option<String> {
        let mut start = 0;
        for (index, &byte) in chunk.iter().enumerate() {
            if byte == b'\n' {
                if let Some(session_id) = self.complete_line(&chunk[start..index]) {
                    return Some(session_id);
                }
                start = index + 1;
            }
        }
        self.append(&chunk[start..]);
        None
    }

    /// Finish the stream, checking a final line that had no newline.
    fn finish(&mut self) -> Option<String> {
        let overflowing = std::mem::replace(&mut self.overflowing, false);
        let partial = std::mem::take(&mut self.partial);
        if overflowing {
            return None;
        }
        session_id_of_line(&String::from_utf8_lossy(&partial))
    }

    fn complete_line(&mut self, bytes: &[u8]) -> Option<String> {
        let overflowing = std::mem::replace(&mut self.overflowing, false);
        if overflowing {
            self.partial.clear();
            return None;
        }
        if self.partial.len().saturating_add(bytes.len()) > SESSION_LINE_LIMIT {
            self.partial.clear();
            return None;
        }
        if self.partial.is_empty() {
            return session_id_of_line(&String::from_utf8_lossy(bytes));
        }
        self.partial.extend_from_slice(bytes);
        let found = session_id_of_line(&String::from_utf8_lossy(&self.partial));
        self.partial.clear();
        found
    }

    fn append(&mut self, bytes: &[u8]) {
        if self.overflowing || bytes.is_empty() {
            return;
        }
        if self.partial.len().saturating_add(bytes.len()) > SESSION_LINE_LIMIT {
            self.partial.clear();
            self.overflowing = true;
        } else {
            self.partial.extend_from_slice(bytes);
        }
    }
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

/// Stream an NDJSON spool file into the outcome fields the Run records.
fn parse_report_file(path: &Path) -> Report {
    match File::open(path) {
        Ok(file) => parse_report(BufReader::new(file)),
        Err(_) => Report::default(),
    }
}

/// Turn the NDJSON stream lines into the outcome fields the Run records.
///
/// Any error event fails the execution; transient `retry` lines do not. The
/// last resolved error text wins and the Run ends failed. Lines are read one
/// at a time so a large spool never has to fit in memory at once.
fn parse_report<R: BufRead>(mut reader: R) -> Report {
    let mut report = Report::default();

    while let Ok(Some(bytes)) = read_bounded_line(&mut reader, MAX_REPORT_LINE_BYTES) {
        apply_report_line(&mut report, &String::from_utf8_lossy(&bytes));
    }

    report
}

/// Read one newline-terminated line, buffering at most `limit` bytes.
///
/// A larger line is drained to its newline without buffering the overflow, so
/// callers keep bounded memory on a chatty spool.
fn read_bounded_line<R: BufRead>(reader: &mut R, limit: usize) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let mut read_any = false;

    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if read_any { Some(line) } else { None });
        }
        read_any = true;
        let newline = available.iter().position(|&byte| byte == b'\n');
        let chunk = newline.map_or(available.len(), |index| index + 1);
        let keep = chunk.min(limit.saturating_sub(line.len()));
        line.extend_from_slice(&available[..keep]);
        reader.consume(chunk);

        if newline.is_some() {
            return Ok(Some(line));
        }
        if line.len() >= limit {
            loop {
                let available = reader.fill_buf()?;
                if available.is_empty() {
                    return Ok(Some(line));
                }
                if let Some(index) = available.iter().position(|&byte| byte == b'\n') {
                    reader.consume(index + 1);
                    return Ok(Some(line));
                }
                let len = available.len();
                reader.consume(len);
            }
        }
    }
}

fn apply_report_line(report: &mut Report, line: &str) {
    let line = line.trim();
    if line.is_empty() {
        return;
    }
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return;
    };

    if let Some(session_id) = session_id_of_value(&value) {
        report.session_id = Some(session_id);
    }
    if let Some(error) = fatal_error(&value) {
        report.error = Some(error);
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
        _ => {}
    }
}

/// The text of a fatal error event, if this line is one.
///
/// `opencode` also emits `retry` lines carrying a transient error; those are
/// not fatal. A fatal line is an `error` or `session.error` event, or any other
/// line carrying a `part.error`.
fn fatal_error(value: &Value) -> Option<String> {
    let kind = value.get("type").and_then(Value::as_str);
    let part_kind = value.pointer("/part/type").and_then(Value::as_str);
    let is_error_event = matches!(kind, Some("error") | Some("session.error"));
    let is_part_error = value.pointer("/part/error").is_some()
        && kind != Some("retry")
        && part_kind != Some("retry");

    if is_error_event || is_part_error {
        reported_error(value)
    } else {
        None
    }
}

/// The first non-empty error text among the shapes `opencode` emits.
///
/// Run-level errors put the text under `error`; part-level errors put it under
/// `part.error`. A real error may carry a `data.message` object, a plain
/// `message`, or only the error `name`.
fn reported_error(value: &Value) -> Option<String> {
    const PATHS: [&str; 6] = [
        "/error/data/message",
        "/error/message",
        "/error/name",
        "/part/error/data/message",
        "/part/error/message",
        "/part/error/name",
    ];

    PATHS.iter().find_map(|path| {
        let text = value.pointer(path)?.as_str()?.trim();
        if text.is_empty() {
            None
        } else {
            Some(text.to_owned())
        }
    })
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

/// Turn the process exit and the reported error into the Run's status.
///
/// Any error event fails the execution, even when the harness exits with code
/// 0: its reported error decides a failure on its own.
fn exit_status(status: ExitStatus, stderr: &str, report: &Report) -> ExecutionStatus {
    if status.success() && report.error.is_none() {
        return ExecutionStatus::Succeeded;
    }
    ExecutionStatus::Failed(failure_message(
        status.code(),
        stderr,
        report.error.as_deref(),
    ))
}

fn exit_without_session(status: ExitStatus, report: &Report, stderr: &str) -> ExecutionError {
    if status.success() {
        let mut message = "the harness exited without a session id".to_owned();
        let stderr = stderr.trim();
        if !stderr.is_empty() {
            message.push_str(": ");
            message.push_str(&tail(stderr, STDERR_TAIL));
        }
        if let Some(error) = report.error.as_deref() {
            message.push_str(": harness error: ");
            message.push_str(error);
        }
        ExecutionError::Start(message)
    } else {
        ExecutionError::Start(failure_message(
            status.code(),
            stderr,
            report.error.as_deref(),
        ))
    }
}

/// Describe a failed execution in a form fit for the Run's error field.
fn failure_message(exit_code: Option<i32>, stderr: &str, harness_error: Option<&str>) -> String {
    let mut message = match exit_code {
        Some(0) => String::new(),
        Some(code) => format!("exited with code {code}"),
        None => "was terminated by a signal".to_owned(),
    };

    let stderr = stderr.trim();
    if !stderr.is_empty() {
        if !message.is_empty() {
            message.push_str(": ");
        }
        message.push_str(&tail(stderr, STDERR_TAIL));
    }
    if let Some(harness_error) = harness_error {
        let harness_error = harness_error.trim();
        if !harness_error.is_empty() {
            if !message.is_empty() {
                message.push_str(": ");
            }
            message.push_str("harness error: ");
            message.push_str(harness_error);
        }
    }
    if message.is_empty() {
        message.push_str("reported an error");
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

/// Stop a Harness, persist what its spools observed so far, then drop them.
fn record_and_stop(workspace: &Path, process: &mut Process, status: &str) {
    process.stop();
    let stdout = process.stdout_tail(transcript::MAX_SPOOL_TAIL_BYTES);
    let stderr = process.stderr_tail(transcript::MAX_SPOOL_TAIL_BYTES);
    let _ = transcript::record_step(workspace, RUNNER_OPENCODE, &stdout, &stderr, status);
    process.shutdown();
}

/// Describe a finished Harness status for the transcript.
fn describe_status(status: &ExecutionStatus) -> String {
    match status {
        ExecutionStatus::Succeeded => "succeeded".to_owned(),
        ExecutionStatus::Failed(message) => format!("failed: {message}"),
        ExecutionStatus::TimedOut => "timed out".to_owned(),
        ExecutionStatus::Cancelled => "cancelled".to_owned(),
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::MutexGuard;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::adapters::test_support::serialize_processes;
    use crate::app::Workspace;
    use crate::domain::{Config, DurationSpec};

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
                "ruche-opencode-{}-{}",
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
        OpenCodeAdapter::new(binary)
    }

    /// The Workspace the orchestrator would pass in an `ExecutionRequest`.
    fn run_workspace(temp: &TempDir) -> Workspace {
        Workspace::under(&temp.path.join("runs"), run_id())
    }

    fn assert_transcript_has(workspace: &Workspace, stream: &str, needle: &str) {
        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.exists, "no transcript was persisted");
        assert!(
            reading.entries.iter().any(|entry| {
                entry.runner == transcript::RUNNER_OPENCODE
                    && entry.stream == stream
                    && entry.text.contains(needle)
            }),
            "transcript has no {stream} entry containing `{needle}`: {:?}",
            reading.entries
        );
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
        timeout_secs: u64,
    ) -> ExecutionRequest<'a> {
        static CANCEL: std::sync::OnceLock<CancellationToken> = std::sync::OnceLock::new();
        request_with_token(
            workspace,
            prompt,
            env,
            timeout_secs,
            CANCEL.get_or_init(CancellationToken::new),
        )
    }

    fn empty_harness() -> &'static HarnessConfig {
        static HARNESS: std::sync::OnceLock<HarnessConfig> = std::sync::OnceLock::new();
        HARNESS.get_or_init(HarnessConfig::default)
    }

    fn request_with_token<'a>(
        workspace: &'a Workspace,
        prompt: &'a str,
        env: &'a BTreeMap<String, String>,
        timeout_secs: u64,
        cancel: &'a CancellationToken,
    ) -> ExecutionRequest<'a> {
        ExecutionRequest {
            run: run_id(),
            workspace,
            prompt,
            resume_session_id: None,
            env,
            env_passthrough: &[],
            harness: empty_harness(),
            timeout: DurationSpec::from_secs(timeout_secs),
            cancel,
        }
    }

    fn request_with_harness<'a>(
        workspace: &'a Workspace,
        prompt: &'a str,
        env: &'a BTreeMap<String, String>,
        harness: &'a HarnessConfig,
        env_passthrough: &'a [String],
        timeout_secs: u64,
    ) -> ExecutionRequest<'a> {
        static CANCEL: std::sync::OnceLock<CancellationToken> = std::sync::OnceLock::new();
        ExecutionRequest {
            run: run_id(),
            workspace,
            prompt,
            resume_session_id: None,
            env,
            env_passthrough,
            harness,
            timeout: DurationSpec::from_secs(timeout_secs),
            cancel: CANCEL.get_or_init(CancellationToken::new),
        }
    }

    /// A minimal fake Harness that reports one session and text line.
    const MINIMAL_MOCK: &str = r#"#!/bin/sh
set -eu
cat > prompt.txt
printf '%s\n' '{"type":"step_start","sessionID":"session-min"}'
printf '%s\n' '{"type":"text","part":{"text":"done"}}'
"#;

    #[test]
    fn runs_the_harness_and_parses_its_stream_lines() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$@" > args.txt
cat > prompt.txt
printf '%s|%s\n' "${RUCHE_RUN_ID:-}" "${EVENT_KEY:-}" > env.txt
pwd > cwd.txt
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"first"}}'
echo '{"type":"text","part":{"text":"  final answer  "}}'
echo '{"type":"step_finish","part":{"tokens":{"input":10,"output":5,"reasoning":2,"cache":{"read":3,"write":1}},"cost":0.25}}'
echo '{"type":"step_finish","part":{"tokens":{"total":100},"cost":0.5}}'
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let prompt = "implement SAM-123";
        let handle = adapter
            .start(request(&workspace, prompt, &env, 10))
            .unwrap();

        assert_eq!(handle.run(), run_id());
        assert_eq!(handle.harness_session_id(), "session-1");

        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.harness_session_id, "session-1");
        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(outcome.summary.as_deref(), Some("final answer"));
        assert_eq!(outcome.tokens, Some(121));
        assert_eq!(outcome.cost, Some(0.75));

        assert_eq!(
            fs::read_to_string(workspace.path().join("env.txt"))
                .unwrap()
                .trim(),
            "run-1|SAM-123"
        );
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["run", "--standalone", "--format", "json"]
        );
        assert_eq!(
            fs::read_to_string(workspace.path().join("prompt.txt")).unwrap(),
            prompt
        );
        assert_eq!(
            fs::read_to_string(workspace.path().join(PROMPT_FILE)).unwrap(),
            prompt
        );
        assert_eq!(
            fs::read_to_string(workspace.path().join("cwd.txt"))
                .unwrap()
                .trim(),
            workspace.path().to_str().unwrap()
        );

        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STDOUT,
            "\"sessionID\":\"session-1\"",
        );
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STDOUT,
            "\"text\":\"  final answer  \"",
        );
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "succeeded");
    }

    #[test]
    fn sends_a_large_prompt_through_stdin_and_the_prompt_file() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$@" > args.txt
cat > prompt.txt
printf '%s\n' '{"type":"step_start","sessionID":"session-large"}'
printf '%s\n' '{"type":"text","part":{"text":"large prompt done"}}'
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let prompt = format!(
            "BEGIN-LARGE-PROMPT\n{}\nEND-LARGE-PROMPT\n",
            "0123456789abcdef".repeat(3_000)
        );
        assert!(prompt.len() > 40_000);

        let handle = adapter
            .start(request(&workspace, &prompt, &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        let received = fs::read_to_string(workspace.path().join("prompt.txt")).unwrap();
        assert_eq!(received.len(), prompt.len());
        assert!(received.starts_with("BEGIN-LARGE-PROMPT\n"));
        assert!(received.ends_with("\nEND-LARGE-PROMPT\n"));
        assert_eq!(
            fs::read_to_string(workspace.path().join(PROMPT_FILE)).unwrap(),
            prompt
        );
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["run", "--standalone", "--format", "json"]
        );
    }

    #[test]
    fn omits_standalone_when_the_harness_disables_it() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$@" > args.txt
cat > /dev/null
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"done"}}'
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let config =
            Config::parse("identity:\n  persona: bot\nharness:\n  standalone: false\n").unwrap();
        let harness = config.harness();
        let handle = adapter
            .start(request_with_harness(
                &workspace,
                "do it",
                &env,
                harness,
                harness.env_passthrough(),
                10,
            ))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["run", "--format", "json"]
        );
    }

    #[test]
    fn passes_the_session_flag_only_when_resuming() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$@" > args.txt
cat > /dev/null
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"done"}}'
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let harness = empty_harness();

        let first = adapter
            .start(request_with_harness(
                &workspace,
                "first",
                &env,
                harness,
                &[],
                10,
            ))
            .unwrap();
        adapter.wait(&first).unwrap();
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["run", "--standalone", "--format", "json"]
        );

        let mut resume = request_with_harness(&workspace, "second", &env, harness, &[], 10);
        resume.resume_session_id = Some("ses_prev");
        let second = adapter.start(resume).unwrap();
        adapter.wait(&second).unwrap();
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            [
                "run",
                "--standalone",
                "--format",
                "json",
                "--session",
                "ses_prev"
            ]
        );

        let mut blank = request_with_harness(&workspace, "third", &env, harness, &[], 10);
        blank.resume_session_id = Some("   ");
        let third = adapter.start(blank).unwrap();
        adapter.wait(&third).unwrap();
        let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["run", "--standalone", "--format", "json"]
        );
    }

    #[test]
    fn streams_a_chatty_harness_spool_and_keeps_the_outcome_bounded() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
set -eu
cat > /dev/null
echo '{"type":"step_start","sessionID":"session-chatty"}'
i=0
while [ "$i" -lt 3000 ]; do
  echo '{"type":"text","part":{"text":"chatter-0000-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}'
  i=$((i + 1))
done
echo '{"type":"text","part":{"text":"final answer"}}'
echo '{"type":"step_finish","part":{"tokens":{"total":42},"cost":0.5}}'
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(outcome.harness_session_id, "session-chatty");
        assert_eq!(outcome.summary.as_deref(), Some("final answer"));
        assert_eq!(outcome.tokens, Some(42));
        assert_eq!(outcome.cost, Some(0.5));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        let reading = transcript::read(workspace.path()).unwrap();
        assert!(reading.truncated);
        assert!(
            reading
                .entries
                .iter()
                .any(|entry| entry.stream == transcript::STREAM_STDOUT && entry.truncated)
        );
    }

    #[test]
    fn a_report_line_above_the_cap_is_drained_and_later_lines_still_parse() {
        let overflow = "x".repeat(MAX_REPORT_LINE_BYTES + 16);
        let input = format!(
            "{{\"type\":\"text\",\"part\":{{\"text\":\"{overflow}\"}}}}\n\
             {{\"type\":\"step_start\",\"sessionID\":\"session-after\"}}\n\
             {{\"type\":\"text\",\"part\":{{\"text\":\"kept\"}}}}\n\
             {{\"type\":\"step_finish\",\"part\":{{\"tokens\":{{\"total\":7}},\"cost\":0.25}}}}\n"
        );
        let report = parse_report(input.as_bytes());

        assert_eq!(report.session_id.as_deref(), Some("session-after"));
        assert_eq!(report.summary.as_deref(), Some("kept"));
        assert_eq!(report.tokens, Some(7));
        assert_eq!(report.cost, Some(0.25));
    }

    #[test]
    fn writes_opencode_json_when_the_harness_is_configured() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, MINIMAL_MOCK);
        let workspace = run_workspace(&temp);
        let env = env();
        let config = Config::parse(
            r#"identity:
  persona: ruche-bot
harness:
  model: opencode/test-model
  agent: build
  permission:
    edit: deny
"#,
        )
        .unwrap();
        let harness = config.harness();
        let handle = adapter
            .start(request_with_harness(
                &workspace,
                "do it",
                &env,
                harness,
                harness.env_passthrough(),
                10,
            ))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.status, ExecutionStatus::Succeeded);

        let written: Value = serde_json::from_str(
            &fs::read_to_string(workspace.path().join(OPENCODE_CONFIG_FILE)).unwrap(),
        )
        .unwrap();
        assert_eq!(written["$schema"], OPENCODE_SCHEMA);
        assert_eq!(written["model"], "opencode/test-model");
        assert_eq!(written["default_agent"], "build");
        assert_eq!(written["permission"]["edit"], "deny");
    }

    #[test]
    fn writes_no_opencode_json_without_harness_overrides() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, MINIMAL_MOCK);
        let workspace = run_workspace(&temp);
        let env = env();
        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert!(!workspace.path().join(OPENCODE_CONFIG_FILE).exists());
    }

    #[test]
    fn keeps_a_template_provided_opencode_json() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, MINIMAL_MOCK);
        let workspace = run_workspace(&temp);
        fs::create_dir_all(workspace.path()).unwrap();
        let existing = "{\"model\":\"template/model\"}\n";
        fs::write(workspace.path().join(OPENCODE_CONFIG_FILE), existing).unwrap();

        let env = env();
        let config = Config::parse(
            "identity:\n  persona: bot\nharness:\n  model: ruche/model\n  agent: build\n",
        )
        .unwrap();
        let harness = config.harness();
        let handle = adapter
            .start(request_with_harness(
                &workspace,
                "do it",
                &env,
                harness,
                harness.env_passthrough(),
                10,
            ))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(
            fs::read_to_string(workspace.path().join(OPENCODE_CONFIG_FILE)).unwrap(),
            existing
        );
    }

    #[test]
    fn maps_an_array_permission_profile_to_opencode_permissions() {
        let config = Config::parse(
            "identity:\n  persona: bot\nharness:\n  permission:\n    - action: edit\n      resource: \"*\"\n      effect: deny\n",
        )
        .unwrap();
        let value = opencode_config(config.harness()).unwrap();
        assert!(value.get("permissions").is_some());
        assert!(value.get("permission").is_none());
    }

    #[test]
    fn reports_a_non_zero_exit_and_the_stderr_tail() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"step_finish","part":{"tokens":{"total":7},"cost":0.5}}'
echo 'boom' >&2
echo '{"type":"error","error":{"data":{"message":"model exploded"}}}'
exit 3
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();
        let message = match &outcome.status {
            ExecutionStatus::Failed(message) => message.to_owned(),
            other => panic!("expected a failed outcome, got {other:?}"),
        };
        assert!(message.contains('3'), "{message}");
        assert!(message.contains("boom"), "{message}");
        assert!(message.contains("model exploded"), "{message}");
        assert_eq!(outcome.tokens, Some(7));
        assert_eq!(outcome.cost, Some(0.5));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(&workspace, transcript::STREAM_STDOUT, "\"type\":\"error\"");
        assert_transcript_has(&workspace, transcript::STREAM_STDERR, "boom");
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "failed:");
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "exited with code 3");
    }

    #[test]
    fn a_reported_error_fails_even_with_a_zero_exit() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"half done"}}'
echo '{"type":"step_finish","part":{"tokens":{"total":42},"cost":0.125}}'
echo '{"type":"error","error":{"data":{"message":"model exploded"}}}'
exit 0
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        let message = match &outcome.status {
            ExecutionStatus::Failed(message) => message.to_owned(),
            other => panic!("expected a failed outcome, got {other:?}"),
        };
        assert!(message.contains("model exploded"), "{message}");
        assert_eq!(outcome.summary.as_deref(), Some("half done"));
        assert_eq!(outcome.tokens, Some(42));
        assert_eq!(outcome.cost, Some(0.125));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn a_run_level_error_message_fails_the_execution() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","timestamp":1,"sessionID":"ses_1","part":{"type":"step-start"}}'
echo '{"type":"text","timestamp":2,"sessionID":"ses_1","part":{"type":"text","text":"half done"}}'
echo '{"type":"step_finish","timestamp":3,"sessionID":"ses_1","part":{"type":"step-finish","tokens":{"total":12},"cost":0.25}}'
echo '{"type":"error","timestamp":1,"sessionID":"ses_1","error":{"type":"provider.no-route","message":"Model unavailable: bogus/bogus"}}'
exit 0
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        let message = match &outcome.status {
            ExecutionStatus::Failed(message) => message.to_owned(),
            other => panic!("expected a failed outcome, got {other:?}"),
        };
        assert!(
            message.contains("Model unavailable: bogus/bogus"),
            "{message}"
        );
        assert_eq!(outcome.harness_session_id, "ses_1");
        assert_eq!(outcome.summary.as_deref(), Some("half done"));
        assert_eq!(outcome.tokens, Some(12));
        assert_eq!(outcome.cost, Some(0.25));
    }

    #[test]
    fn a_session_error_name_fails_even_with_a_zero_exit() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","timestamp":1,"sessionID":"ses_2","part":{"type":"step-start"}}'
echo '{"type":"text","timestamp":2,"sessionID":"ses_2","part":{"type":"text","text":"partial answer"}}'
echo '{"type":"step_finish","timestamp":3,"sessionID":"ses_2","part":{"type":"step-finish","tokens":{"total":42},"cost":0.125}}'
echo '{"type":"session.error","timestamp":4,"sessionID":"ses_2","error":{"name":"ProviderAuthError"}}'
exit 0
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        let message = match &outcome.status {
            ExecutionStatus::Failed(message) => message.to_owned(),
            other => panic!("expected a failed outcome, got {other:?}"),
        };
        assert!(message.contains("ProviderAuthError"), "{message}");
        assert_eq!(outcome.harness_session_id, "ses_2");
        assert_eq!(outcome.summary.as_deref(), Some("partial answer"));
        assert_eq!(outcome.tokens, Some(42));
        assert_eq!(outcome.cost, Some(0.125));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn a_transient_retry_does_not_fail_the_execution() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","timestamp":1,"sessionID":"ses_1","part":{"type":"step-start"}}'
echo '{"type":"retry","timestamp":2,"sessionID":"ses_1","error":{"type":"provider.rate-limit","message":"rate limited","status":429}}'
echo '{"type":"text","timestamp":3,"sessionID":"ses_1","part":{"type":"text","text":"recovered"}}'
echo '{"type":"step_finish","timestamp":4,"sessionID":"ses_1","part":{"type":"step-finish","tokens":{"total":77},"cost":0.5}}'
exit 0
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(outcome.harness_session_id, "ses_1");
        assert_eq!(outcome.summary.as_deref(), Some("recovered"));
        assert_eq!(outcome.tokens, Some(77));
        assert_eq!(outcome.cost, Some(0.5));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn only_error_events_are_fatal() {
        let retry = serde_json::json!({
            "type": "retry",
            "error": {"message": "rate limited"}
        });
        assert_eq!(fatal_error(&retry), None);

        let retry_part = serde_json::json!({
            "type": "message.part.updated",
            "part": {"type": "retry", "error": {"message": "rate limited"}}
        });
        assert_eq!(fatal_error(&retry_part), None);

        let error = serde_json::json!({"type": "error", "error": {"message": "boom"}});
        assert_eq!(fatal_error(&error).as_deref(), Some("boom"));

        let session_error = serde_json::json!({
            "type": "session.error",
            "error": {"name": "ProviderAuthError"}
        });
        assert_eq!(
            fatal_error(&session_error).as_deref(),
            Some("ProviderAuthError")
        );

        let part_error = serde_json::json!({
            "type": "message.part.updated",
            "part": {"error": {"message": "part boom"}}
        });
        assert_eq!(fatal_error(&part_error).as_deref(), Some("part boom"));
    }

    #[test]
    fn error_text_falls_back_through_the_real_shapes() {
        let cases = [
            (
                serde_json::json!({"error":{"data":{"message":"data message"}}}),
                "data message",
            ),
            (
                serde_json::json!({"error":{"message":"run message"}}),
                "run message",
            ),
            (serde_json::json!({"error":{"name":"RunError"}}), "RunError"),
            (
                serde_json::json!({"part":{"error":{"data":{"message":"part data"}}}}),
                "part data",
            ),
            (
                serde_json::json!({"part":{"error":{"message":"part message"}}}),
                "part message",
            ),
            (
                serde_json::json!({"part":{"error":{"name":"PartError"}}}),
                "PartError",
            ),
        ];
        for (value, expected) in cases {
            assert_eq!(reported_error(&value).as_deref(), Some(expected));
        }

        let precedence =
            serde_json::json!({"error":{"data":{"message":""},"message":"fallback","name":"last"}});
        assert_eq!(reported_error(&precedence).as_deref(), Some("fallback"));
        assert_eq!(
            reported_error(&serde_json::json!({"error":{"name":"   "}})),
            None
        );
    }

    #[test]
    fn times_out_when_the_harness_never_emits_a_session_id() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, "#!/bin/sh\nsleep 5\n");
        let workspace = run_workspace(&temp);
        let env = env();

        let error = adapter
            .start(request(&workspace, "do it", &env, 1))
            .unwrap_err();

        assert_eq!(error, ExecutionError::TimedOut);
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STATUS,
            "timed out before the harness named its session",
        );
    }

    #[test]
    fn times_out_after_the_session_started_and_kills_the_harness() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            "#!/bin/sh\necho '{\"type\":\"step_start\",\"sessionID\":\"session-1\"}'\nsleep 5\n",
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 1))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::TimedOut);
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STDOUT,
            "\"sessionID\":\"session-1\"",
        );
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "timed out");
    }

    #[test]
    fn a_timed_out_run_keeps_its_usage() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"half done"}}'
echo '{"type":"step_finish","part":{"tokens":{"total":64},"cost":0.25}}'
sleep 5
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 1))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::TimedOut);
        assert_eq!(outcome.harness_session_id, "session-1");
        assert_eq!(outcome.summary.as_deref(), Some("half done"));
        assert_eq!(outcome.tokens, Some(64));
        assert_eq!(outcome.cost, Some(0.25));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(&workspace, transcript::STREAM_STDOUT, "half done");
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "timed out");
    }

    #[test]
    fn cancelling_stops_a_running_harness() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            "#!/bin/sh\necho '{\"type\":\"step_start\",\"sessionID\":\"session-1\"}'\nsleep 5\n",
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        adapter.cancel(&handle).unwrap();
        assert!(workspace.path().join(STDOUT_FILE).exists());
        assert!(workspace.path().join(STDERR_FILE).exists());

        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.status, ExecutionStatus::Cancelled);
        assert_eq!(outcome.harness_session_id, "session-1");
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STDOUT,
            "\"sessionID\":\"session-1\"",
        );
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "cancelled");
    }

    #[test]
    fn a_cancelled_token_stops_the_harness_while_waiting() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"step_finish","part":{"tokens":{"total":12},"cost":0.25}}'
sleep 30
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let cancel = CancellationToken::new();

        let handle = adapter
            .start(request_with_token(&workspace, "do it", &env, 60, &cancel))
            .unwrap();
        cancel.cancel();
        let started = Instant::now();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Cancelled);
        assert_eq!(outcome.harness_session_id, "session-1");
        assert_eq!(outcome.tokens, Some(12));
        assert_eq!(outcome.cost, Some(0.25));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "a cancelled wait must not block for the harness timeout"
        );
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STDOUT,
            "\"sessionID\":\"session-1\"",
        );
        assert_transcript_has(&workspace, transcript::STREAM_STATUS, "cancelled");
    }

    #[test]
    fn a_cancelled_token_aborts_the_session_id_wait() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, "#!/bin/sh\nsleep 30\n");
        let workspace = run_workspace(&temp);
        let env = env();
        let cancel = CancellationToken::new();
        let canceller = cancel.clone();
        let cancelling = std::thread::spawn(move || {
            sleep(Duration::from_millis(100));
            canceller.cancel();
        });

        let started = Instant::now();
        let error = adapter
            .start(request_with_token(&workspace, "do it", &env, 60, &cancel))
            .unwrap_err();
        cancelling.join().unwrap();

        assert_eq!(error, ExecutionError::Cancelled);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "a cancelled start must not wait for a session id that never comes"
        );
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STATUS,
            "cancelled before the harness named its session",
        );
    }

    #[test]
    fn a_cancelled_run_keeps_the_usage_reported_before_it_stopped() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"half done"}}'
echo '{"type":"step_finish","part":{"tokens":{"total":55},"cost":0.75}}'
touch reported.txt
sleep 5
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let marker = workspace.path().join("reported.txt");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !marker.exists() {
            assert!(
                Instant::now() < deadline,
                "the harness never reported usage"
            );
            sleep(Duration::from_millis(10));
        }

        adapter.cancel(&handle).unwrap();
        assert!(workspace.path().join(STDOUT_FILE).exists());
        assert!(workspace.path().join(STDERR_FILE).exists());

        let outcome = adapter.wait(&handle).unwrap();
        assert_eq!(outcome.status, ExecutionStatus::Cancelled);
        assert_eq!(outcome.harness_session_id, "session-1");
        assert_eq!(outcome.summary.as_deref(), Some("half done"));
        assert_eq!(outcome.tokens, Some(55));
        assert_eq!(outcome.cost, Some(0.75));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[test]
    fn restarting_a_run_keeps_the_second_executions_usage() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
if [ -f first-run.txt ]; then
  echo '{"type":"step_start","sessionID":"session-2"}'
  echo '{"type":"text","part":{"text":"second run"}}'
  echo '{"type":"step_finish","part":{"tokens":{"total":20},"cost":0.2}}'
else
  touch first-run.txt
  echo '{"type":"step_start","sessionID":"session-1"}'
  echo '{"type":"text","part":{"text":"first run"}}'
  echo '{"type":"step_finish","part":{"tokens":{"total":10},"cost":0.1}}'
  sleep 5
fi
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let first = adapter
            .start(request(&workspace, "first", &env, 10))
            .unwrap();
        let marker = workspace.path().join("first-run.txt");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !marker.exists() {
            assert!(Instant::now() < deadline, "the first harness never started");
            sleep(Duration::from_millis(10));
        }
        adapter.cancel(&first).unwrap();

        let second = adapter
            .start(request(&workspace, "second", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&second).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(outcome.harness_session_id, "session-2");
        assert_eq!(outcome.summary.as_deref(), Some("second run"));
        assert_eq!(outcome.tokens, Some(20));
        assert_eq!(outcome.cost, Some(0.2));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cancelling_an_exited_harness_keeps_its_real_status() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"finished"}}'
echo '{"type":"step_finish","part":{"tokens":{"total":9},"cost":0.5}}'
echo $$ > harness.pid
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let pid_file = workspace.path().join("harness.pid");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !pid_file.exists() {
            assert!(Instant::now() < deadline, "the harness never started");
            sleep(Duration::from_millis(10));
        }
        let pid: i32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let stat_file = PathBuf::from(format!("/proc/{pid}/stat"));
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let exited = fs::read_to_string(&stat_file)
                .ok()
                .and_then(|stat| stat.split_once(") ").map(|(_, rest)| rest.starts_with('Z')))
                .unwrap_or(false);
            if exited {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the harness process {pid} did not exit"
            );
            sleep(Duration::from_millis(10));
        }

        adapter.cancel(&handle).unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(outcome.summary.as_deref(), Some("finished"));
        assert_eq!(outcome.tokens, Some(9));
        assert_eq!(outcome.cost, Some(0.5));
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_token_cancelled_after_a_successful_exit_keeps_the_success() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"step_start","sessionID":"session-1"}'
echo '{"type":"text","part":{"text":"finished"}}'
echo '{"type":"step_finish","part":{"tokens":{"total":9},"cost":0.5}}'
echo $$ > harness.pid
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let cancel = CancellationToken::new();

        let handle = adapter
            .start(request_with_token(&workspace, "do it", &env, 10, &cancel))
            .unwrap();
        let pid_file = workspace.path().join("harness.pid");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !pid_file.exists() {
            assert!(Instant::now() < deadline, "the harness never started");
            sleep(Duration::from_millis(10));
        }
        let pid: i32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let stat_file = PathBuf::from(format!("/proc/{pid}/stat"));
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let exited = fs::read_to_string(&stat_file)
                .ok()
                .and_then(|stat| stat.split_once(") ").map(|(_, rest)| rest.starts_with('Z')))
                .unwrap_or(false);
            if exited {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the harness process {pid} did not exit"
            );
            sleep(Duration::from_millis(10));
        }

        // The process did its work; a shutdown token arriving now must not
        // rewrite the terminal state as an interruption.
        cancel.cancel();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.status, ExecutionStatus::Succeeded);
        assert_eq!(outcome.tokens, Some(9));
        assert_eq!(outcome.cost, Some(0.5));
    }

    #[test]
    fn waiting_for_an_unknown_execution_is_a_transport_error() {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, "#!/bin/sh\nexit 0\n");
        let handle = ExecutionHandle::new(run_id().clone(), "session-unknown").unwrap();

        let error = adapter.wait(&handle).unwrap_err();

        assert_eq!(
            error,
            ExecutionError::Transport("no such execution".to_owned())
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dropping_the_adapter_kills_a_running_harness_and_removes_its_spools() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            "#!/bin/sh\necho '{\"type\":\"step_start\",\"sessionID\":\"session-1\"}'\necho $$ > harness.pid\nsleep 5\n",
        );
        let workspace = run_workspace(&temp);
        let env = env();
        let _handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();

        let pid_file = workspace.path().join("harness.pid");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !pid_file.exists() {
            assert!(Instant::now() < deadline, "the harness never started");
            sleep(Duration::from_millis(10));
        }
        let pid: i32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(workspace.path().join(STDOUT_FILE).exists());
        assert!(workspace.path().join(STDERR_FILE).exists());

        drop(adapter);

        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STDOUT,
            "\"sessionID\":\"session-1\"",
        );
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STATUS,
            "stopped when the adapter was dropped",
        );
        let process_dir = PathBuf::from(format!("/proc/{pid}"));
        let deadline = Instant::now() + Duration::from_secs(2);
        while process_dir.exists() {
            assert!(
                Instant::now() < deadline,
                "the harness process {pid} survived the adapter drop"
            );
            sleep(Duration::from_millis(20));
        }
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
        let workspace = run_workspace(&temp);
        let env = env();

        let error = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap_err();

        assert!(matches!(error, ExecutionError::Start(_)), "{error:?}");
        assert!(!workspace.path().join(STDOUT_FILE).exists());
        assert!(!workspace.path().join(STDERR_FILE).exists());
        assert_transcript_has(&workspace, transcript::STREAM_STDOUT, "no session");
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STATUS,
            "without a session id",
        );
    }

    #[test]
    fn reports_a_harness_error_when_it_exits_without_a_session_id() {
        let temp = TempDir::new();
        let mut adapter = adapter(
            &temp,
            r#"#!/bin/sh
echo '{"type":"error","timestamp":1,"error":{"message":"model exploded"}}'
exit 0
"#,
        );
        let workspace = run_workspace(&temp);
        let env = env();

        let error = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap_err();

        let ExecutionError::Start(message) = error else {
            panic!("expected a start error, got {error:?}");
        };
        assert!(message.contains("without a session id"), "{message}");
        assert!(
            message.contains("harness error: model exploded"),
            "{message}"
        );
        assert_transcript_has(&workspace, transcript::STREAM_STDOUT, "model exploded");
        assert_transcript_has(
            &workspace,
            transcript::STREAM_STATUS,
            "without a session id",
        );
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
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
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
        let workspace = run_workspace(&temp);
        let env = env();

        let handle = adapter
            .start(request(&workspace, "do it", &env, 10))
            .unwrap();
        let outcome = adapter.wait(&handle).unwrap();

        assert_eq!(outcome.summary.as_deref(), Some("line two"));
    }
}

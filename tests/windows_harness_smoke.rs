//! Model-free smoke test for the Windows Harness subprocess path.
//!
//! `OpenCodeAdapter` runs `<binary> run --standalone --format json` with the
//! prompt on standard input. On Windows a `.cmd` stub works as that binary, so these
//! tests exercise the real adapter and the real Job Object without a model, a
//! network or credentials. They cover a successful NDJSON stream, a non-zero
//! exit, a timeout after the session started, and the Job Object reaping a
//! long-lived grandchild on timeout, cancellation and adapter drop.

#![cfg(windows)]
// Test helpers build fixtures; clippy only recognizes `#[test]` bodies.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use ruche::adapters::opencode::OpenCodeAdapter;
use ruche::app::{
    CancellationToken, ExecutionHandle, ExecutionPort, ExecutionRequest, ExecutionStatus, Workspace,
};
use ruche::domain::{DurationSpec, HarnessConfig, RunId};

const STDOUT_FILE: &str = ".ruche.opencode.stdout";
const STDERR_FILE: &str = ".ruche.opencode.stderr";

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-windows-harness-{}-{}",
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

/// Serialize tests that start child processes.
fn serialize_processes() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn run_id() -> &'static RunId {
    static RUN: OnceLock<RunId> = OnceLock::new();
    RUN.get_or_init(|| RunId::new("run-1").unwrap())
}

fn run_workspace(temp: &TempDir) -> Workspace {
    Workspace::under(&temp.path.join("runs"), run_id())
}

fn env() -> &'static BTreeMap<String, String> {
    static ENV: OnceLock<BTreeMap<String, String>> = OnceLock::new();
    ENV.get_or_init(|| {
        let mut env = BTreeMap::new();
        env.insert("RUCHE_RUN_ID".to_owned(), "run-1".to_owned());
        env.insert("EVENT_KEY".to_owned(), "SAM-123".to_owned());
        env
    })
}

fn harness() -> &'static HarnessConfig {
    static HARNESS: OnceLock<HarnessConfig> = OnceLock::new();
    HARNESS.get_or_init(HarnessConfig::default)
}

fn request<'a>(
    workspace: &'a Workspace,
    cancel: &'a CancellationToken,
    timeout_secs: u64,
) -> ExecutionRequest<'a> {
    ExecutionRequest {
        run: run_id(),
        workspace,
        prompt: "windows smoke",
        resume_session_id: None,
        env: env(),
        env_passthrough: &[],
        harness: harness(),
        timeout: DurationSpec::from_secs(timeout_secs),
        cancel,
    }
}

/// Write a `.cmd` stub with CRLF line endings.
fn write_stub(directory: &Path, body: &str) -> PathBuf {
    let path = directory.join("opencode-stub.cmd");
    fs::write(&path, body.replace('\n', "\r\n")).unwrap();
    path
}

fn adapter(temp: &TempDir, body: &str) -> OpenCodeAdapter {
    OpenCodeAdapter::new(write_stub(&temp.path, body))
}

fn assert_spools_removed(workspace: &Workspace) {
    assert!(!workspace.path().join(STDOUT_FILE).exists());
    assert!(!workspace.path().join(STDERR_FILE).exists());
}

/// A Harness stream that names its session, answers and reports usage.
const SUCCESS_STUB: &str = r#"@echo off
echo %* > args.txt
powershell.exe -NoProfile -NonInteractive -Command "[IO.File]::WriteAllText('prompt.txt', [Console]::In.ReadToEnd())"
echo {"type":"step_start","sessionID":"ses_win_1"}
echo {"type":"text","part":{"text":"windows answer"}}
echo {"type":"step_finish","part":{"tokens":{"total":42},"cost":0.125}}
exit /b 0
"#;

/// A Harness that reports usage and then exits non-zero.
const FAILING_STUB: &str = r#"@echo off
echo {"type":"step_start","sessionID":"ses_win_fail"}
echo {"type":"step_finish","part":{"tokens":{"total":7},"cost":0.5}}
echo boom 1>&2
exit /b 3
"#;

/// A Harness that reports usage, then hangs until the timeout kills it.
const SLOW_STUB: &str = r#"@echo off
echo {"type":"step_start","sessionID":"ses_win_slow"}
echo {"type":"step_finish","part":{"tokens":{"total":64},"cost":0.25}}
ping -n 30 127.0.0.1 >nul
"#;

/// A Harness that starts a long-lived child, records its pid, then hangs.
const CHILD_STUB: &str = r#"@echo off
powershell.exe -NoProfile -NonInteractive -Command "$p = Start-Process -FilePath powershell.exe -ArgumentList '-NoProfile','-NonInteractive','-Command','Start-Sleep -Seconds 60' -PassThru -WindowStyle Hidden; [IO.File]::WriteAllText('child.pid', [string]$p.Id)"
echo {"type":"step_start","sessionID":"ses_win_child"}
ping -n 30 127.0.0.1 >nul
"#;

#[test]
fn a_cmd_stub_runs_and_reports_its_session_summary_and_usage() {
    let _serial = serialize_processes();
    let temp = TempDir::new();
    let mut adapter = adapter(&temp, SUCCESS_STUB);
    let workspace = run_workspace(&temp);
    let cancel = CancellationToken::new();

    let handle = adapter.start(request(&workspace, &cancel, 10)).unwrap();
    assert_eq!(handle.harness_session_id(), "ses_win_1");

    let outcome = adapter.wait(&handle).unwrap();
    assert_eq!(outcome.status, ExecutionStatus::Succeeded);
    assert_eq!(outcome.harness_session_id, "ses_win_1");
    assert_eq!(outcome.summary.as_deref(), Some("windows answer"));
    assert_eq!(outcome.tokens, Some(42));
    assert_eq!(outcome.cost, Some(0.125));

    let args = fs::read_to_string(workspace.path().join("args.txt")).unwrap();
    assert!(args.contains("run --standalone --format json"), "{args}");
    assert!(!args.contains("windows smoke"), "{args}");
    let prompt = fs::read_to_string(workspace.path().join("prompt.txt")).unwrap();
    assert_eq!(prompt, "windows smoke");
    assert_spools_removed(&workspace);
}

#[test]
fn a_non_zero_stub_exit_fails_with_its_code_and_stderr() {
    let _serial = serialize_processes();
    let temp = TempDir::new();
    let mut adapter = adapter(&temp, FAILING_STUB);
    let workspace = run_workspace(&temp);
    let cancel = CancellationToken::new();

    let handle = adapter.start(request(&workspace, &cancel, 10)).unwrap();
    let outcome = adapter.wait(&handle).unwrap();

    let message = match &outcome.status {
        ExecutionStatus::Failed(message) => message.to_owned(),
        other => panic!("expected a failed outcome, got {other:?}"),
    };
    assert!(message.contains('3'), "{message}");
    assert!(message.contains("boom"), "{message}");
    assert_eq!(outcome.tokens, Some(7));
    assert_eq!(outcome.cost, Some(0.5));
    assert_spools_removed(&workspace);
}

#[test]
fn a_stub_that_hangs_after_its_session_times_out_and_keeps_usage() {
    let _serial = serialize_processes();
    let temp = TempDir::new();
    let mut adapter = adapter(&temp, SLOW_STUB);
    let workspace = run_workspace(&temp);
    let cancel = CancellationToken::new();

    let handle = adapter.start(request(&workspace, &cancel, 1)).unwrap();
    let outcome = adapter.wait(&handle).unwrap();

    assert_eq!(outcome.status, ExecutionStatus::TimedOut);
    assert_eq!(outcome.harness_session_id, "ses_win_slow");
    assert_eq!(outcome.tokens, Some(64));
    assert_eq!(outcome.cost, Some(0.25));
    assert_spools_removed(&workspace);
}

/// One started child-stub Harness, with the grandchild it recorded.
struct ChildFixture {
    temp: TempDir,
    adapter: OpenCodeAdapter,
    workspace: Workspace,
    cancel: CancellationToken,
    handle: ExecutionHandle,
}

impl ChildFixture {
    fn start(timeout_secs: u64) -> Self {
        let temp = TempDir::new();
        let mut adapter = adapter(&temp, CHILD_STUB);
        let workspace = run_workspace(&temp);
        let cancel = CancellationToken::new();
        let handle = adapter
            .start(request(&workspace, &cancel, timeout_secs))
            .unwrap();
        Self {
            temp,
            adapter,
            workspace,
            cancel,
            handle,
        }
    }

    /// The grandchild pid the stub recorded before naming its session.
    fn child_pid(&self) -> u32 {
        let path = self.workspace.path().join("child.pid");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(text) = fs::read_to_string(&path)
                && let Ok(pid) = text.trim().parse()
            {
                return pid;
            }
            assert!(
                Instant::now() < deadline,
                "the stub never recorded its child pid"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn process_is_running(pid: u32) -> bool {
    let filter = format!("PID eq {pid}");
    let output = Command::new("tasklist")
        .args(["/FI", &filter, "/FO", "CSV", "/NH"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "tasklist failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).contains(&format!("\"{pid}\""))
}

fn assert_process_gone(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while process_is_running(pid) {
        assert!(
            Instant::now() < deadline,
            "the harness child process {pid} survived the Job Object"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_timeout_kills_the_harness_and_its_long_lived_child() {
    let _serial = serialize_processes();
    let mut fixture = ChildFixture::start(5);
    let pid = fixture.child_pid();

    let outcome = fixture.adapter.wait(&fixture.handle).unwrap();

    assert_eq!(outcome.status, ExecutionStatus::TimedOut);
    assert_process_gone(pid);
    assert_spools_removed(&fixture.workspace);
}

#[test]
fn cancelling_kills_the_harness_and_its_long_lived_child() {
    let _serial = serialize_processes();
    let mut fixture = ChildFixture::start(60);
    let pid = fixture.child_pid();

    fixture.cancel.cancel();
    let outcome = fixture.adapter.wait(&fixture.handle).unwrap();

    assert_eq!(outcome.status, ExecutionStatus::Cancelled);
    assert_process_gone(pid);
    assert_spools_removed(&fixture.workspace);
}

#[test]
fn dropping_the_adapter_kills_the_harness_and_its_long_lived_child() {
    let _serial = serialize_processes();
    let fixture = ChildFixture::start(60);
    let pid = fixture.child_pid();
    let ChildFixture {
        temp,
        adapter,
        workspace,
        handle: _handle,
        cancel: _cancel,
    } = fixture;

    drop(adapter);

    assert_process_gone(pid);
    assert_spools_removed(&workspace);
    drop(temp);
}

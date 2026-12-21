#![cfg(unix)]

//! End-to-end proof that child processes receive a curated environment.
//!
//! Rust 2024 makes mutating the current process environment unsafe, and the
//! crate forbids unsafe code. The parent test therefore re-executes this test
//! binary with the secret and allowlisted variables present in the child
//! process environment, then runs the real shell and OpenCode adapters there.

// Test helpers build fixtures; clippy only recognizes `#[test]` bodies.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

use ruche::adapters::opencode::OpenCodeAdapter;
use ruche::adapters::shell::ShellRunner;
use ruche::app::{
    CancellationToken, ExecutionPort, ExecutionRequest, ExecutionStatus, ShellCommand,
    ShellOutcome, ShellPort, Workspace, WorkspacePort,
};
use ruche::domain::{DurationSpec, HarnessConfig, RunId};

const HELPER_MARKER: &str = "RUCHE_CURATED_ENV_HELPER";
const RESULT_DIR: &str = "RUCHE_CURATED_ENV_RESULT_DIR";
const SECRET_NAME: &str = "RUCHE_TEST_SECRET_CURATED_ENV";
const ALLOWED_NAME: &str = "RUCHE_TEST_ALLOWED_CURATED_ENV";

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-curated-env-{}-{}",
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

#[test]
fn children_do_not_inherit_daemon_secrets_and_forward_allowlisted_variables() {
    let result_dir = TempDir::new();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "curated_env_child_helper", "--nocapture"])
        .env(HELPER_MARKER, "1")
        .env(RESULT_DIR, &result_dir.path)
        .env(SECRET_NAME, "parent-secret-value")
        .env(ALLOWED_NAME, "allowlisted-value")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "the curated-env child helper failed\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("1 passed"),
        "the curated-env child helper did not run\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

#[test]
fn curated_env_child_helper() {
    if std::env::var_os(HELPER_MARKER).is_none() {
        // The parent test re-executes this function with a controlled
        // environment; a normal test run only observes the marker absent.
        return;
    }
    let result_dir = PathBuf::from(std::env::var_os(RESULT_DIR).unwrap());
    assert_eq!(
        std::env::var(SECRET_NAME).unwrap(),
        "parent-secret-value",
        "the helper must actually inherit the secret from its parent"
    );
    assert_eq!(std::env::var(ALLOWED_NAME).unwrap(), "allowlisted-value");

    let run = RunId::new("run-1").unwrap();
    let trigger = BTreeMap::from([("RUCHE_RUN_ID".to_owned(), "run-1".to_owned())]);
    let passthrough = vec![ALLOWED_NAME.to_owned()];

    // --- shell hooks and runners ---------------------------------------
    let mut shell = ShellRunner::under(&result_dir.join("shell/.ruche"));
    let shell_workspace = shell.workspace(&run);
    let shell_cancel = CancellationToken::new();
    let outcome = shell
        .run(ShellCommand {
            run: &run,
            workspace: &shell_workspace,
            interpreter: "sh",
            script: "printf '%s|%s|%s' \"$RUCHE_RUN_ID\" \"${RUCHE_TEST_SECRET_CURATED_ENV:-unset}\" \"${RUCHE_TEST_ALLOWED_CURATED_ENV:-unset}\"",
            env: &trigger,
            env_passthrough: &passthrough,
            timeout: DurationSpec::from_secs(10),
            cancel: &shell_cancel,
        })
        .unwrap();
    assert_eq!(
        outcome,
        ShellOutcome::Success {
            stdout: "run-1|unset|allowlisted-value".to_owned()
        }
    );

    // --- OpenCode Harness ----------------------------------------------
    let binary = write_fake_opencode(
        &result_dir,
        r#"#!/bin/sh
set -eu
printf '%s|%s|%s\n' "${RUCHE_RUN_ID:-}" "${RUCHE_TEST_SECRET_CURATED_ENV:-unset}" "${RUCHE_TEST_ALLOWED_CURATED_ENV:-unset}" > env.txt
cat > prompt.txt
printf '%s\n' '{"type":"step_start","sessionID":"ses_curated_env"}'
printf '%s\n' '{"type":"text","part":{"text":"curated env ok"}}'
"#,
    );
    let mut adapter = OpenCodeAdapter::new(binary);
    let workspace = Workspace::under(&result_dir.join("opencode/runs"), &run);
    fs::create_dir_all(workspace.path()).unwrap();
    let cancel = CancellationToken::new();
    let harness = HarnessConfig::default();
    let handle = adapter
        .start(ExecutionRequest {
            run: &run,
            workspace: &workspace,
            prompt: "check the curated environment\n",
            resume_session_id: None,
            env: &trigger,
            env_passthrough: &passthrough,
            harness: &harness,
            timeout: DurationSpec::from_secs(10),
            cancel: &cancel,
        })
        .unwrap();
    let outcome = adapter.wait(&handle).unwrap();
    assert_eq!(outcome.status, ExecutionStatus::Succeeded);
    assert_eq!(
        fs::read_to_string(workspace.path().join("env.txt"))
            .unwrap()
            .trim(),
        "run-1|unset|allowlisted-value"
    );
    assert_eq!(
        fs::read_to_string(workspace.path().join("prompt.txt")).unwrap(),
        "check the curated environment\n"
    );
}

fn write_fake_opencode(directory: &Path, script: &str) -> PathBuf {
    let path = directory.join("fake-opencode");
    let staging = directory.join("fake-opencode.staging");
    fs::write(&staging, script).unwrap();
    let mut permissions = fs::metadata(&staging).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&staging, permissions).unwrap();
    fs::rename(&staging, &path).unwrap();
    path
}

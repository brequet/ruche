#![cfg(unix)]

//! End-to-end vertical slice for the Daemon control intents: manual Run,
//! cancel, reload, CLI JSON and `SIGHUP`.
//!
//! The tests start the real `ruche serve` binary with a temporary
//! configuration, Playbook directory and state directory. A mock `opencode`
//! executable on the child's `PATH` gives a live Harness that hangs until a
//! human cancellation stops it.

// Test helpers build fixtures; clippy only recognizes `#[test]` bodies.
#![allow(clippy::unwrap_used)]

use std::fs::{self, File};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use ruche::adapters::api::{ReloadErrorResponse, ReloadResponse, RunDto};
use ruche::adapters::http_client::HttpClient;

const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: sh
  default_timeout_shell: 10s
  default_timeout_opencode: 30s
"#;

const HANG_PLAYBOOK: &str = r#"---
name: hang
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
timeout: 30s
---
# Hang

Wait for {{event.key}}.
"#;

const DEPLOY_PLAYBOOK: &str = r#"---
name: deploy
runner: shell
on:
  - source: jira
    jql: "project = SAM"
---
echo "manual $EVENT_KEY"
"#;

const FRESH_PLAYBOOK: &str = r#"---
name: fresh
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
---
echo fresh
"#;

const ADDED_PLAYBOOK: &str = r#"---
name: added
runner: shell
on:
  - source: jira
    jql: "project = SAM"
---
echo added
"#;

const HANG_MOCK: &str = r#"#!/bin/sh
set -eu
printf 'started\n' > harness-started
printf '%s\n' '{"type":"step_start","timestamp":1,"sessionID":"ses_mock_hang","part":{"type":"step-start"}}'
printf '%s\n' '{"type":"text","timestamp":2,"sessionID":"ses_mock_hang","part":{"type":"text","text":"waiting"}}'
while true; do sleep 1; done
"#;

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-control-e2e-{}-{}",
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

/// The real `ruche serve` child, killed and reaped even when a test panics.
struct Daemon {
    child: Option<Child>,
}

impl Daemon {
    fn start(
        config: &Path,
        playbooks: &Path,
        state_dir: &Path,
        stderr: &Path,
        mock_dir: Option<&Path>,
    ) -> Self {
        let stderr_file = File::create(stderr).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_ruche"));
        command
            .args(["serve", "--config"])
            .arg(config)
            .arg("--playbooks")
            .arg(playbooks)
            .arg("--state-dir")
            .arg(state_dir)
            .args(["--port", "0"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file));
        if let Some(mock_dir) = mock_dir {
            let path = std::env::var_os("PATH").unwrap_or_default();
            let mut joined = mock_dir.as_os_str().to_os_string();
            joined.push(":");
            joined.push(path);
            command.env("PATH", joined);
        }
        let child = command.spawn().unwrap();
        Self { child: Some(child) }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    fn try_wait(&mut self) -> Option<ExitStatus> {
        self.child
            .as_mut()
            .and_then(|child| child.try_wait().unwrap())
    }

    fn kill(mut self) -> ExitStatus {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn log_text(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

/// Read the base URL the Daemon prints once its listener is bound.
fn wait_for_base_url(stderr: &Path, daemon: &mut Daemon) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(url) = log_text(stderr)
            .lines()
            .find_map(|line| line.split("listening on ").nth(1))
            .map(str::trim)
            .filter(|url| url.starts_with("http://"))
        {
            return url.to_owned();
        }
        if let Some(status) = daemon.try_wait() {
            panic!(
                "the daemon exited with {status} before binding its listener:\n{}",
                log_text(stderr)
            );
        }
        assert!(
            Instant::now() < deadline,
            "the daemon never reported its base URL:\n{}",
            log_text(stderr)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn write_playbook(playbooks: &Path, file: &str, contents: &str) {
    fs::write(playbooks.join(file), contents).unwrap();
}

fn write_mock_opencode(dir: &Path, script: &str) {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join("opencode");
    fs::write(&path, script).unwrap();
    let mut permissions = fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&path, permissions).unwrap();
}

/// Run the real `ruche` binary against `base_url`.
fn ruche(args: &[&str], base_url: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ruche"))
        .args(args)
        .env("RUCHE_URL", base_url)
        .env_remove("RUCHE_RESOURCE_KEY")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn wait_for_line(stderr: &Path, needle: &str, daemon: &mut Daemon) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if log_text(stderr).contains(needle) {
            return;
        }
        if let Some(status) = daemon.try_wait() {
            panic!(
                "the daemon exited with {status} while waiting for `{needle}`:\n{}",
                log_text(stderr)
            );
        }
        assert!(
            Instant::now() < deadline,
            "the daemon never logged `{needle}`:\n{}",
            log_text(stderr)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_active_harness(client: &HttpClient, run_id: &str, state_dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let active = client
            .get_run(&ruche::domain::RunId::new(run_id).unwrap())
            .map(|run| {
                run.state == "active" && run.harness_session_id.as_deref() == Some("ses_mock_hang")
            })
            .unwrap_or(false);
        let marker = state_dir
            .join("runs")
            .join(run_id)
            .join("harness-started")
            .is_file();
        if active && marker {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the mock Harness did not reach its waiting state (marker: {marker})"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_succeeded(client: &HttpClient, playbook: &str) -> RunDto {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(runs) = client.list_runs(Some(playbook), None)
            && let Some(run) = runs.into_iter().find(|run| run.state == "succeeded")
        {
            return run;
        }
        assert!(
            Instant::now() < deadline,
            "Playbook `{playbook}` did not reach a succeeded Run"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn wait_for_run_succeeded(client: &HttpClient, run_id: &str) -> RunDto {
    let id = ruche::domain::RunId::new(run_id).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(run) = client.get_run(&id)
            && run.state == "succeeded"
        {
            return run;
        }
        assert!(
            Instant::now() < deadline,
            "Run `{run_id}` did not reach a succeeded state"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_slot_free(client: &HttpClient) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if client
            .state()
            .map(|state| !state.active_run)
            .unwrap_or(false)
        {
            return;
        }
        assert!(Instant::now() < deadline, "the execution slot stayed busy");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn manual_run_cancel_and_reload_form_one_vertical_slice() {
    let temp = TempDir::new();
    let config = temp.path.join("config.yaml");
    let playbooks = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");
    let stderr = temp.path.join("daemon.stderr.log");
    let mock_dir = temp.path.join("mock");
    fs::create_dir_all(&playbooks).unwrap();
    fs::write(&config, CONFIG).unwrap();
    write_playbook(&playbooks, "deploy.md", DEPLOY_PLAYBOOK);
    write_playbook(&playbooks, "hang.md", HANG_PLAYBOOK);
    write_mock_opencode(&mock_dir, HANG_MOCK);

    let mut daemon = Daemon::start(&config, &playbooks, &state_dir, &stderr, Some(&mock_dir));
    let base_url = wait_for_base_url(&stderr, &mut daemon);
    let client = HttpClient::new(&base_url).unwrap();

    // --- manual run: --json, TriggerAudit, terminal success ------------
    let output = ruche(
        &["run", "deploy", "--resource", "jira:SAM-77", "--json"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "run --json failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let started: RunDto = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(started.playbook, "deploy");
    assert_eq!(started.resource_key, "jira:SAM-77");
    assert_eq!(started.state, "active");
    assert_eq!(started.state_fingerprint.len(), 64);

    let finished = wait_for_run_succeeded(&client, &started.id);
    assert_eq!(finished.summary.as_deref(), Some("manual SAM-77"));
    let audits = client.list_audits(Some("deploy")).unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].run_id.as_deref(), Some(started.id.as_str()));
    assert_eq!(
        audits[0].decision,
        ruche::domain::TriggerDecision::Fire { attempt: 1 }
    );
    assert_eq!(audits[0].state_fingerprint, started.state_fingerprint);
    assert_eq!(audits[0].resource_key, "jira:SAM-77");

    let output = ruche(&["run", "deploy", "--resource", "jira:SAM-78"], &base_url);
    assert!(output.status.success());
    let second_stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        second_stdout.starts_with("started run-") && second_stdout.contains("deploy"),
        "unexpected run output: {second_stdout}"
    );
    let second_id = second_stdout
        .split_whitespace()
        .nth(1)
        .expect("run output names the Run id");
    wait_for_run_succeeded(&client, second_id);

    let output = ruche(&["run", "missing", "--resource", "jira:SAM-1"], &base_url);
    assert!(!output.status.success());
    let stderr_text = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr_text.contains("404") && stderr_text.contains("missing"),
        "unexpected stderr: {stderr_text}"
    );

    let output = ruche(&["run", "deploy", "--resource", "not-a-key"], &base_url);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("invalid resource key"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let http = reqwest::blocking::Client::new();
    let response = http
        .post(format!("{base_url}/api/playbooks/deploy/run"))
        .json(&serde_json::json!({ "resource_key": "not-a-key" }))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 400);

    // --- a live Harness holds the slot: busy 409, then human cancel -----
    let output = ruche(
        &["run", "hang", "--resource", "jira:SAM-1", "--json"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "hang run failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let hung: RunDto = serde_json::from_slice(&output.stdout).unwrap();
    wait_for_active_harness(&client, &hung.id, &state_dir);

    let output = ruche(&["run", "deploy", "--resource", "jira:SAM-2"], &base_url);
    assert!(!output.status.success());
    let stderr_text = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr_text.contains("409") && stderr_text.contains("execution slot"),
        "unexpected busy stderr: {stderr_text}"
    );

    // A successful reload while the Harness runs must not stop it.
    write_playbook(&playbooks, "fresh.md", FRESH_PLAYBOOK);
    let output = ruche(&["reload", "--json"], &base_url);
    assert!(
        output.status.success(),
        "reload --json failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reloaded: ReloadResponse = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reloaded.playbooks, ["deploy", "fresh", "hang"]);
    let still_active = client
        .get_run(&ruche::domain::RunId::new(&hung.id).unwrap())
        .unwrap();
    assert_eq!(still_active.state, "active");

    let output = ruche(&["cancel", &hung.id, "--json"], &base_url);
    assert!(
        output.status.success(),
        "cancel --json failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let cancelled: RunDto = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(cancelled.id, hung.id);
    assert_eq!(cancelled.state, "cancelled");
    assert!(cancelled.ended_at.is_some());

    // The transcript survived the cancellation and records the stop.
    let output = ruche(
        &["run-summary", &hung.id, "--json", "--transcript"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "run-summary --transcript failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let combined: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(combined["run"]["state"], "cancelled");
    assert_eq!(combined["transcript"]["exists"], true);
    assert!(
        combined["transcript"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["stream"] == "status" && entry["text"] == "cancelled"),
        "missing cancelled status in transcript: {combined}"
    );

    // The reloaded Playbook is visible to the poller once the slot is free.
    let fresh = wait_for_succeeded(&client, "fresh");
    assert_eq!(fresh.playbook, "fresh");
    // Remove the every-second Playbook before the next manual Run so it
    // cannot occupy the slot between two CLI invocations.
    fs::remove_file(playbooks.join("fresh.md")).unwrap();
    let output = ruche(&["reload", "--json"], &base_url);
    assert!(output.status.success());
    let reloaded: ReloadResponse = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reloaded.playbooks, ["deploy", "hang"]);
    // A tick of the every-second Playbook may already have started while the
    // file was removed; let any in-flight Run release the slot.
    wait_for_slot_free(&client);

    // A text-mode cancellation also prints a concise confirmation.
    let output = ruche(
        &["run", "hang", "--resource", "jira:SAM-3", "--json"],
        &base_url,
    );
    assert!(output.status.success());
    let hung_again: RunDto = serde_json::from_slice(&output.stdout).unwrap();
    wait_for_active_harness(&client, &hung_again.id, &state_dir);
    let output = ruche(&["cancel", &hung_again.id], &base_url);
    assert!(
        output.status.success(),
        "cancel text failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("cancelled") && stdout.contains(&hung_again.id),
        "unexpected cancel output: {stdout}"
    );

    // --- cancel error paths: 404, 409, 400 and CLI failures -------------
    let output = ruche(&["cancel", "run-missing"], &base_url);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("run `run-missing` was not found"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = ruche(&["cancel", &hung_again.id], &base_url);
    assert!(!output.status.success());
    let stderr_text = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr_text.contains("409") && stderr_text.contains("already ended"),
        "unexpected stderr: {stderr_text}"
    );
    let output = ruche(&["cancel", "bad id"], &base_url);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("invalid run id"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let response = http
        .post(format!("{base_url}/api/runs/bad%20id/cancel"))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 400);
    let response = http
        .post(format!("{base_url}/api/runs/run-missing/cancel"))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 404);
    let response = http
        .post(format!("{base_url}/api/runs/{}/cancel", hung_again.id))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 409);

    // --- rejected reload reports every bad file and keeps the old set ---
    write_playbook(&playbooks, "broken.md", "# no frontmatter\n");
    write_playbook(&playbooks, "duplicate.md", DEPLOY_PLAYBOOK);
    let output = ruche(&["reload"], &base_url);
    assert!(!output.status.success());
    let stderr_text = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr_text.contains("broken.md"),
        "missing broken.md in: {stderr_text}"
    );
    assert!(
        stderr_text.contains("duplicate.md")
            && stderr_text.contains("duplicate Playbook name `deploy`"),
        "missing duplicate error in: {stderr_text}"
    );

    let output = ruche(&["reload", "--json"], &base_url);
    assert!(!output.status.success());
    let rejected: ReloadErrorResponse = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!rejected.error.is_empty());
    assert_eq!(rejected.errors.len(), 2, "unexpected errors: {rejected:?}");
    assert!(
        rejected
            .errors
            .iter()
            .any(|error| error.path.ends_with("broken.md"))
    );
    assert!(rejected.errors.iter().any(|error| {
        error.path.ends_with("duplicate.md")
            && error.error.contains("duplicate Playbook name `deploy`")
    }));

    let response = http.post(format!("{base_url}/api/reload")).send().unwrap();
    assert_eq!(response.status().as_u16(), 422);
    let body: ReloadErrorResponse = response.json().unwrap();
    assert!(!body.error.is_empty());
    assert_eq!(body.errors.len(), 2);

    // The previous set is still active: deploy still runs.
    let output = ruche(&["run", "deploy", "--resource", "jira:SAM-9"], &base_url);
    assert!(
        output.status.success(),
        "the old Playbook set was lost: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    fs::remove_file(playbooks.join("broken.md")).unwrap();
    fs::remove_file(playbooks.join("duplicate.md")).unwrap();
    let output = ruche(&["reload", "--json"], &base_url);
    assert!(output.status.success());
    let reloaded: ReloadResponse = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reloaded.playbooks, ["deploy", "hang"]);

    // --- CLI clients fail fast once the Daemon is gone ------------------
    daemon.kill();
    for args in [
        vec!["run", "deploy", "--resource", "jira:SAM-1"],
        vec!["cancel", "run-1"],
        vec!["reload"],
    ] {
        let output = ruche(&args, &base_url);
        assert!(!output.status.success(), "`{args:?}` must fail when down");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("cannot reach the ruche daemon"),
            "unexpected stderr for `{args:?}`: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn sighup_reloads_playbooks_without_stopping_the_daemon() {
    let temp = TempDir::new();
    let config = temp.path.join("config.yaml");
    let playbooks = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");
    let stderr = temp.path.join("daemon.stderr.log");
    fs::create_dir_all(&playbooks).unwrap();
    fs::write(&config, CONFIG).unwrap();
    write_playbook(&playbooks, "deploy.md", DEPLOY_PLAYBOOK);

    let mut daemon = Daemon::start(&config, &playbooks, &state_dir, &stderr, None);
    let base_url = wait_for_base_url(&stderr, &mut daemon);
    let client = HttpClient::new(&base_url).unwrap();

    write_playbook(&playbooks, "added.md", ADDED_PLAYBOOK);
    let status = Command::new("sh")
        .args(["-c", &format!("kill -HUP {}", daemon.pid())])
        .status()
        .unwrap();
    assert!(status.success());
    wait_for_line(
        &stderr,
        "reloaded 2 Playbook(s): added, deploy",
        &mut daemon,
    );
    assert!(
        daemon.try_wait().is_none(),
        "SIGHUP must not stop the Daemon"
    );

    let output = ruche(&["run", "added", "--resource", "jira:SAM-1"], &base_url);
    assert!(
        output.status.success(),
        "the SIGHUP-reloaded Playbook did not run: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = wait_for_succeeded(&client, "added");

    // A failed SIGHUP reload logs the error and keeps the previous set.
    write_playbook(&playbooks, "broken.md", "# no frontmatter\n");
    let status = Command::new("sh")
        .args(["-c", &format!("kill -HUP {}", daemon.pid())])
        .status()
        .unwrap();
    assert!(status.success());
    wait_for_line(&stderr, "reload failed for", &mut daemon);
    assert!(
        log_text(&stderr).contains("broken.md"),
        "missing failing path: {}",
        log_text(&stderr)
    );

    let output = ruche(&["run", "added", "--resource", "jira:SAM-2"], &base_url);
    assert!(
        output.status.success(),
        "the previous Playbook set was lost after a failed SIGHUP: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    daemon.kill();
}

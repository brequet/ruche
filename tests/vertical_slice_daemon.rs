//! End-to-end vertical slice for the Daemon, its HTTP API and the `ruche` CLI.
//!
//! The Playbook's `after_success` hook runs the real compiled `ruche` binary
//! while the orchestrator is still driving the Run. Because the orchestrator
//! injects `$RUCHE_URL` and `$RUCHE_RESOURCE_KEY`, and because the `SharedStore`
//! releases the SQLite mutex while the shell command runs, that inner `ruche
//! link` talks over HTTP to the live Daemon and records a Correlation.
//!
//! The test then drives the same Daemon through the real CLI and the
//! `HttpClient`, proving the whole slice shares one persistent store.

// Test helpers build fixtures; the workspace policy already allows `unwrap`
// inside tests, and clippy only recognizes `#[test]` bodies, not helpers.
#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

use ruche::adapters::api::{ApiErrorResponse, CorrelationDto, RunDto, TranscriptDto};
use ruche::adapters::daemon::{RunningDaemon, ServeOptions};
use ruche::adapters::http_client::HttpClient;
use ruche::adapters::lockfile::LOCK_FILE;
use ruche::adapters::shell::ShellRunner;
use ruche::app::{
    CancellationToken, Clock, CycleOutcome, CycleRequest, ExecutionError, ExecutionHandle,
    ExecutionOutcome, ExecutionPort, ExecutionRequest, StorePort, evaluate_and_run_playbook,
};
use ruche::domain::{
    Candidate, Config, ResourceKey, Run, RunId, RunSpec, RunState, RunnerKind, StartPhase,
    StateFingerprint, TriggerDecision,
};

#[cfg(unix)]
const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: sh
"#;

#[cfg(windows)]
const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: powershell.exe
"#;

/// A Harness the `runner: shell` cycle must never reach.
struct NoHarness;

impl ExecutionPort for NoHarness {
    fn start(&mut self, _request: ExecutionRequest<'_>) -> Result<ExecutionHandle, ExecutionError> {
        unreachable!("a shell Playbook must never start a Harness");
    }

    fn wait(&mut self, _handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
        unreachable!("a shell Playbook must never wait on a Harness");
    }

    fn cancel(&mut self, _handle: &ExecutionHandle) -> Result<(), ExecutionError> {
        unreachable!("a shell Playbook must never cancel a Harness");
    }
}

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-daemon-e2e-{}-{}",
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

/// A deterministic clock: returns `start`, then adds `step` on every read.
struct FakeClock {
    now: Cell<u64>,
    step: u64,
}

impl FakeClock {
    fn advancing(start: u64, step: u64) -> Self {
        Self {
            now: Cell::new(start),
            step,
        }
    }
}

impl Clock for FakeClock {
    fn now_secs(&self) -> u64 {
        let now = self.now.get();
        self.now.set(now + self.step);
        now
    }
}

/// The Playbook under test: a shell body whose `after_success` hook links the
/// current resource to a merge request through the live Daemon HTTP API.
#[cfg(unix)]
fn deploy_ticket_playbook(binary: &str) -> String {
    format!(
        r#"---
name: deploy-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM AND status = Done"
max_attempts: 2
hooks:
  after_success: |
    "{binary}" link "gitlab:mr:group/project!42"
---
echo "deployed $EVENT_KEY"
"#
    )
}

#[cfg(windows)]
fn deploy_ticket_playbook(binary: &str) -> String {
    format!(
        r#"---
name: deploy-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM AND status = Done"
max_attempts: 2
hooks:
  after_success: |
    & "{binary}" link "gitlab:mr:group/project!42"
---
Write-Output "deployed $env:EVENT_KEY"
"#
    )
}

fn jira_candidate() -> Candidate {
    let mut payload = BTreeMap::new();
    payload.insert("key".to_owned(), "SAM-123".to_owned());
    payload.insert("title".to_owned(), "Fix login [SAM-123]".to_owned());
    Candidate::new(
        ResourceKey::jira("SAM-123").unwrap(),
        StateFingerprint::new("fp-1").unwrap(),
        vec!["status_changed".to_owned()],
        payload,
        String::new(),
    )
}

/// Run the real `ruche` binary against `base_url`.
fn ruche(args: &[&str], base_url: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ruche"))
        .args(args)
        .env("RUCHE_URL", base_url)
        .env_remove("RUCHE_RESOURCE_KEY")
        .output()
        .unwrap()
}

fn empty_run() -> Run {
    let mut run = Run::start(
        RunSpec {
            id: RunId::new("run-empty").unwrap(),
            playbook: "deploy-ticket",
            runner_kind: RunnerKind::Shell,
            harness_session_id: None,
            resource_key: ResourceKey::jira("SAM-1").unwrap(),
            state_fingerprint: StateFingerprint::new("fp-empty").unwrap(),
            started_at: 900,
            tokens: None,
            cost: None,
        },
        StartPhase::Executing,
    );
    run.succeed(901, Some("done".to_owned())).unwrap();
    run
}

#[test]
fn the_daemon_http_api_and_cli_form_one_vertical_slice() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbooks_dir = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");

    fs::create_dir_all(&playbooks_dir).unwrap();
    fs::write(&config_path, CONFIG).unwrap();
    fs::write(
        playbooks_dir.join("deploy-ticket.md"),
        deploy_ticket_playbook(env!("CARGO_BIN_EXE_ruche")),
    )
    .unwrap();

    let daemon = RunningDaemon::start(ServeOptions {
        config_path,
        playbooks_dir,
        state_dir: state_dir.clone(),
        port: 0,
    })
    .unwrap();
    let base_url = daemon.base_url().to_owned();
    assert!(daemon.port() > 0);
    assert_eq!(daemon.playbooks().len(), 1);
    let playbook = daemon.playbooks()[0].clone();
    assert_eq!(playbook.name(), "deploy-ticket");

    // --- one cycle driven by the orchestrator ---------------------------
    let mut store = daemon.store();
    let mut shell = ShellRunner::under(&state_dir);
    let clock = FakeClock::advancing(1_000, 50);
    let candidate = jira_candidate();
    let config = Config::parse(CONFIG).unwrap();
    let cancel = CancellationToken::new();

    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &clock,
        &CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: &config,
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: &base_url,
            cancel: &cancel,
        },
    )
    .unwrap();

    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the cycle to finish, got {outcome:?}");
    };
    assert_eq!(run.id().as_str(), "run-1");
    assert_eq!(
        run.state(),
        &RunState::Succeeded {
            ended_at: 1_050,
            summary: Some("deployed SAM-123".to_owned()),
        }
    );

    // --- the CLI client against the same Daemon -------------------------
    let output = ruche(
        &["link", "jira:SAM-123", "gitlab:mr:group/other!99"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "link failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "linked jira:SAM-123 -> gitlab:mr:group/other!99\n"
    );

    let output = ruche(
        &["link", "--json", "jira:SAM-123", "gitlab:mr:group/json!7"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "link --json failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let linked: CorrelationDto = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(linked.from, "jira:SAM-123");
    assert_eq!(linked.to, "gitlab:mr:group/json!7");

    let output = ruche(
        &[
            "runs",
            "--playbook",
            "deploy-ticket",
            "--resource",
            "jira:SAM-123",
        ],
        &base_url,
    );
    assert!(
        output.status.success(),
        "runs failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("run-1\tdeploy-ticket\tjira:SAM-123\tsucceeded"),
        "unexpected runs output: {stdout}"
    );
    assert!(
        stdout.contains("summary: deployed SAM-123"),
        "unexpected runs output: {stdout}"
    );

    let output = ruche(&["runs", "--json"], &base_url);
    assert!(
        output.status.success(),
        "runs --json failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let runs: Vec<RunDto> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].id, "run-1");
    assert_eq!(runs[0].state, "succeeded");
    assert_eq!(runs[0].summary.as_deref(), Some("deployed SAM-123"));

    let output = ruche(&["run-summary", "run-1"], &base_url);
    assert!(
        output.status.success(),
        "run-summary failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in [
        "id: run-1",
        "playbook: deploy-ticket",
        "resource: jira:SAM-123",
        "state: succeeded",
        "summary: deployed SAM-123",
    ] {
        assert!(stdout.contains(line), "missing `{line}` in: {stdout}");
    }

    let output = ruche(&["run-summary", "run-1", "--transcript"], &base_url);
    assert!(
        output.status.success(),
        "run-summary --transcript failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in [
        "id: run-1",
        "state: succeeded",
        "[shell/stdout] deployed SAM-123",
        "[shell/stdout] linked jira:SAM-123 -> gitlab:mr:group/project!42",
    ] {
        assert!(stdout.contains(line), "missing `{line}` in: {stdout}");
    }
    assert!(
        stdout.contains("transcript: "),
        "missing transcript header in: {stdout}"
    );

    let output = ruche(&["run-summary", "run-1", "--json"], &base_url);
    assert!(
        output.status.success(),
        "run-summary --json failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let run: RunDto = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(run.id, "run-1");
    assert_eq!(run.playbook, "deploy-ticket");
    assert_eq!(run.state, "succeeded");

    let output = ruche(
        &["run-summary", "run-1", "--json", "--transcript"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "run-summary --json --transcript failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let combined: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let object = combined.as_object().unwrap();
    assert_eq!(object.len(), 2, "unexpected shape: {combined}");
    assert!(object.contains_key("run"), "missing run in: {combined}");
    assert!(
        object.contains_key("transcript"),
        "missing transcript in: {combined}"
    );
    assert_eq!(combined["run"]["id"], "run-1");
    assert_eq!(combined["run"]["state"], "succeeded");
    assert_eq!(combined["transcript"]["run_id"], "run-1");
    assert_eq!(combined["transcript"]["exists"], true);
    let entries = combined["transcript"]["entries"].as_array().unwrap();
    assert!(entries.iter().any(|entry| {
        entry["runner"] == "shell"
            && entry["stream"] == "stdout"
            && entry
                .get("text")
                .and_then(|text| text.as_str())
                .is_some_and(|text| text.contains("deployed SAM-123"))
    }));

    let output = ruche(&["run-summary", "run-missing"], &base_url);
    assert!(!output.status.success(), "a missing Run must fail the CLI");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("run `run-missing` was not found"),
        "unexpected stderr: {stderr}"
    );

    // --- the HTTP API exposes the same durable transcript ---------------
    let client = HttpClient::new(base_url.as_str()).unwrap();
    assert_eq!(client.health().unwrap().status, "ok");

    let transcript = client.transcript(&RunId::new("run-1").unwrap()).unwrap();
    assert_eq!(transcript.run_id, "run-1");
    assert!(transcript.exists);
    assert!(!transcript.truncated);
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "shell"
            && entry.stream == "stdout"
            && entry.text.contains("deployed SAM-123")
    }));
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "shell"
            && entry.stream == "stdout"
            && entry
                .text
                .contains("linked jira:SAM-123 -> gitlab:mr:group/project!42")
    }));
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "shell" && entry.stream == "status" && entry.text == "succeeded"
    }));

    let http = reqwest::blocking::Client::new();
    let response = http
        .get(format!("{base_url}/api/runs/bad%20id/transcript"))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 400);
    let body: ApiErrorResponse = response.json().unwrap();
    assert!(!body.error.is_empty());

    let response = http
        .get(format!("{base_url}/api/runs/run-missing/transcript"))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 404);
    let body: ApiErrorResponse = response.json().unwrap();
    assert!(body.error.contains("`run-missing`"), "{}", body.error);

    {
        let store = daemon.store();
        store.lock().unwrap().save_run(&empty_run()).unwrap();
    }
    let response = http
        .get(format!("{base_url}/api/runs/run-empty/transcript"))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let body: TranscriptDto = response.json().unwrap();
    assert_eq!(body.run_id, "run-empty");
    assert!(!body.exists);
    assert!(!body.truncated);
    assert!(body.entries.is_empty());

    let response = http
        .get(format!("{base_url}/api/runs/run-1/transcript"))
        .send()
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let body: TranscriptDto = response.json().unwrap();
    assert_eq!(body.run_id, "run-1");
    assert!(body.exists);
    assert!(!body.entries.is_empty());

    // --- the HTTP client sees the same durable state --------------------
    let key = ResourceKey::jira("SAM-123").unwrap();
    let correlations = client.list_correlations(&key).unwrap();
    let pairs: Vec<(String, String)> = correlations
        .iter()
        .map(|correlation| (correlation.from.clone(), correlation.to.clone()))
        .collect();
    assert_eq!(pairs.len(), 3, "unexpected Correlations: {pairs:?}");
    assert!(
        pairs.contains(&(
            "jira:SAM-123".to_owned(),
            "gitlab:mr:group/project!42".to_owned()
        )),
        "the Run's inner link is missing: {pairs:?}"
    );
    assert!(
        pairs.contains(&(
            "jira:SAM-123".to_owned(),
            "gitlab:mr:group/other!99".to_owned()
        )),
        "the CLI's explicit link is missing: {pairs:?}"
    );
    assert!(
        pairs.contains(&(
            "jira:SAM-123".to_owned(),
            "gitlab:mr:group/json!7".to_owned()
        )),
        "the CLI's JSON link is missing: {pairs:?}"
    );

    let audits = client.list_audits(Some("deploy-ticket")).unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].decision, TriggerDecision::Fire { attempt: 1 });
    assert_eq!(audits[0].run_id.as_deref(), Some("run-1"));

    // --- clean shutdown and fail-fast client ----------------------------
    daemon.shutdown().unwrap();
    assert!(state_dir.join(LOCK_FILE).is_file());

    let output = ruche(&["runs"], &base_url);
    assert!(
        !output.status.success(),
        "the CLI must fail once the Daemon is gone"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot reach the ruche daemon"),
        "unexpected stderr: {stderr}"
    );
}

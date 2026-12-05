#![cfg(unix)]

//! End-to-end vertical slice for `runner: opencode`.
//!
//! Drives the real Playbook parser, the real SQLite store, the live Daemon HTTP
//! API and the real `OpenCodeAdapter` against a mock `opencode` executable. The
//! mock emits NDJSON usage and calls the real `ruche link` binary from inside
//! the Harness, so the slice proves the Harness environment, the Workspace
//! template copy, usage persistence and the CLI summary all meet.

// Test helpers build fixtures; the workspace policy already allows `unwrap`
// inside tests, and clippy only recognizes `#[test]` bodies, not helpers.
#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

use ruche::adapters::daemon::{RunningDaemon, ServeOptions};
use ruche::adapters::http_client::HttpClient;
use ruche::adapters::opencode::OpenCodeAdapter;
use ruche::adapters::shell::ShellRunner;
use ruche::app::{Clock, CycleOutcome, CycleRequest, StorePort, evaluate_and_run_playbook};
use ruche::domain::{Candidate, ResourceKey, RunId, RunState, StateFingerprint, TriggerPolicy};

const CONFIG: &str = r#"identity:
  persona: ruche-bot
repos:
  - name: backend
    path: /srv/backend
    description: The backend service
"#;

const PLAYBOOK: &str = r#"---
name: implement-ticket
runner: opencode
on:
  - source: jira
    jql: "project = SAM AND status = 'To Do'"
max_attempts: 2
timeout: 5s
workspace_template: "__TEMPLATE__"
hooks:
  before: printf '%s\n' "$RUCHE_RUN_ID" > before.txt
  after_success: printf '%s\n' "$RUCHE_ATTEMPT" > after.txt
---
# Implement {{event.key}}

Title: {{event.title}}
Persona: {{persona}}

{{context.hydrated}}
"#;

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-opencode-e2e-{}-{}",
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

fn jira_candidate() -> Candidate {
    let mut payload = BTreeMap::new();
    payload.insert("key".to_owned(), "SAM-123".to_owned());
    payload.insert("title".to_owned(), "Fix login [SAM-123]".to_owned());
    payload.insert(
        "url".to_owned(),
        "https://jira.test/browse/SAM-123".to_owned(),
    );
    Candidate::new(
        ResourceKey::jira("SAM-123").unwrap(),
        StateFingerprint::new("fp-1").unwrap(),
        vec!["status_changed".to_owned()],
        payload,
        String::new(),
    )
}

/// The fake Harness: proves its environment and template, links through the
/// live Daemon, then emits the NDJSON stream a real `opencode run` produces.
fn mock_opencode(dir: &Path, ruche_binary: &str) -> PathBuf {
    let path = dir.join("opencode-mock");
    let staging = dir.join("opencode-mock.staging");
    let script = r#"#!/bin/sh
set -eu
printf '%s|%s|%s|%s\n' "$RUCHE_RUN_ID" "$RUCHE_RESOURCE_KEY" "$RUCHE_PLAYBOOK" "$RUCHE_ATTEMPT" > env.txt
printf '%s\n' "$@" > args.txt
test -f template-marker.txt || { echo "missing workspace template" >&2; exit 9; }
__RUCHE__ link "gitlab:mr:group/project!42"
printf '%s\n' '{"type":"step_start","timestamp":1,"sessionID":"ses_mock_123","part":{"type":"step-start"}}'
printf '%s\n' '{"type":"text","timestamp":2,"sessionID":"ses_mock_123","part":{"type":"text","text":"opened MR !42"}}'
printf '%s\n' '{"type":"step_finish","timestamp":3,"sessionID":"ses_mock_123","part":{"type":"step-finish","reason":"stop","tokens":{"total":1500,"input":1200,"output":300,"reasoning":0,"cache":{"read":0,"write":0}},"cost":0.0042}}'
"#;
    // Atomic rename: never exec an inode still open for writing (ETXTBSY).
    fs::write(&staging, script.replace("__RUCHE__", ruche_binary)).unwrap();
    let mut permissions = fs::metadata(&staging).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&staging, permissions).unwrap();
    fs::rename(&staging, &path).unwrap();
    path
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

#[test]
fn an_opencode_playbook_runs_end_to_end_and_reports_usage() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbooks_dir = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");
    let template_dir = temp.path.join("template");

    fs::create_dir_all(&playbooks_dir).unwrap();
    fs::create_dir_all(template_dir.join("nested")).unwrap();
    fs::write(&config_path, CONFIG).unwrap();
    fs::write(template_dir.join("template-marker.txt"), "seeded\n").unwrap();
    fs::write(template_dir.join("nested/notes.txt"), "nested\n").unwrap();
    fs::write(
        playbooks_dir.join("implement-ticket.md"),
        PLAYBOOK.replace("__TEMPLATE__", template_dir.to_str().unwrap()),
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
    let playbook = daemon.playbooks()[0].clone();
    assert_eq!(playbook.name(), "implement-ticket");

    let mock = mock_opencode(&temp.path, env!("CARGO_BIN_EXE_ruche"));
    let mut store = daemon.store();
    let mut shell = ShellRunner::under(&state_dir);
    let mut execution = OpenCodeAdapter::under(&state_dir).with_binary(&mock);
    let config = daemon.config().clone();
    let clock = FakeClock::advancing(1_000, 50);
    let candidate = jira_candidate();

    // --- one opencode cycle driven by the orchestrator ------------------
    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut execution,
        &clock,
        &CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            policy: TriggerPolicy::new(playbook.max_attempts(), 10, 0).unwrap(),
            config: &config,
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: &base_url,
        },
    )
    .unwrap();

    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the cycle to finish, got {outcome:?}");
    };
    assert_eq!(run.id().as_str(), "run-1");
    assert_eq!(run.harness_session_id(), Some("ses_mock_123"));
    assert_eq!(run.tokens(), Some(1_500));
    assert_eq!(run.cost(), Some(0.0042));
    assert_eq!(
        run.state(),
        &RunState::Succeeded {
            ended_at: 1_050,
            summary: Some("opened MR !42".to_owned()),
        }
    );

    // --- the Workspace was seeded, then used by hooks and the Harness --
    let workspace = state_dir.join("runs").join("run-1");
    assert_eq!(
        fs::read_to_string(workspace.join("template-marker.txt")).unwrap(),
        "seeded\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("nested/notes.txt")).unwrap(),
        "nested\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("env.txt")).unwrap(),
        "run-1|jira:SAM-123|implement-ticket|1\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("before.txt")).unwrap(),
        "run-1\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("after.txt")).unwrap(),
        "1\n"
    );
    let args = fs::read_to_string(workspace.join("args.txt")).unwrap();
    for expected in [
        "run",
        "--format",
        "json",
        "# Implement jira:SAM-123",
        "Title: Fix login [SAM-123]",
        "Persona: ruche-bot",
        "## Past runs",
        "## Correlations",
        "## Repositories",
        "- backend: /srv/backend",
    ] {
        assert!(args.contains(expected), "missing `{expected}` in: {args}");
    }

    // --- the Run is durable, including its Harness usage ---------------
    let stored = store
        .get_run(&RunId::new("run-1").unwrap())
        .unwrap()
        .expect("the run must be persisted");
    assert_eq!(stored.state(), run.state());
    assert_eq!(stored.harness_session_id(), Some("ses_mock_123"));
    assert_eq!(stored.tokens(), Some(1_500));
    assert_eq!(stored.cost(), Some(0.0042));

    // --- the CLI reads the usage back from the live Daemon -------------
    let output = ruche(&["run-summary", "run-1"], &base_url);
    assert!(
        output.status.success(),
        "run-summary failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in [
        "id: run-1",
        "playbook: implement-ticket",
        "runner: opencode",
        "harness_session: ses_mock_123",
        "resource: jira:SAM-123",
        "state: succeeded",
        "summary: opened MR !42",
        "tokens: 1500",
        "cost: 0.0042",
    ] {
        assert!(stdout.contains(line), "missing `{line}` in: {stdout}");
    }

    // --- the Harness linked through the live API -----------------------
    let client = HttpClient::new(base_url.as_str()).unwrap();
    let correlations = client.list_correlations(&candidate.resource_key).unwrap();
    assert!(
        correlations.iter().any(|correlation| {
            correlation.from == "jira:SAM-123" && correlation.to == "gitlab:mr:group/project!42"
        }),
        "the Harness link is missing: {correlations:?}"
    );

    let audits = client.list_audits(Some("implement-ticket")).unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].run_id.as_deref(), Some("run-1"));

    daemon.shutdown().unwrap();
}

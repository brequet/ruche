#![cfg(unix)]

//! End-to-end vertical slice for `runner: opencode`.
//!
//! Drives the real Playbook parser, the real SQLite store, the live Daemon HTTP
//! API and the real `OpenCodeAdapter` against a mock `opencode` executable. The
//! mocks emit the NDJSON stream a real `opencode run` produces, read the prompt
//! from stdin, call the real `ruche link` binary from inside the Harness and
//! hang after reporting usage, so the slice proves the Harness environment, the
//! Workspace template copy, Source-context Hydration, timeout usage and the CLI
//! summary all meet.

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
use ruche::app::{
    CancellationToken, Clock, CycleOutcome, CycleRequest, StorePort, evaluate_and_run_playbook,
};
use ruche::domain::{
    Candidate, FailurePhase, Playbook, ResourceKey, RunId, RunState, StateFingerprint,
};

const CONFIG: &str = r#"identity:
  persona: ruche-bot
repos:
  - name: backend
    path: /srv/backend
    description: The backend service
"#;

const HARNESS_CONFIG: &str = r#"identity:
  persona: ruche-bot
repos:
  - name: backend
    path: /srv/backend
    description: The backend service
harness:
  model: opencode/test-model
  agent: build
  permission:
    edit: deny
"#;

/// The Candidate context must reach the prompt under `## Source context`.
const HYDRATED: &str = "HYDRATED-4.1C: reporter alice, incident INC-42";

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
  before: test "$(cat template-marker.txt)" = "seeded-by-template" && printf '%s|%s\n' "$RUCHE_RUN_ID" "$(cat template-marker.txt)" > before.txt
  after_success: printf '%s\n' "$RUCHE_ATTEMPT" > after.txt
---
# Implement {{event.key}}

Title: {{event.title}}
Persona: {{persona}}

{{context.hydrated}}
"#;

const FAILING_PLAYBOOK: &str = r#"---
name: failing-ticket
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
max_attempts: 2
timeout: 5s
---
# Implement {{event.key}}
"#;

const SLOW_PLAYBOOK: &str = r#"---
name: slow-opencode-ticket
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
max_attempts: 2
timeout: 2s
---
# Implement {{event.key}}
"#;

const SESSION_REUSE_PLAYBOOK: &str = r#"---
name: maintain-session
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
max_attempts: 2
timeout: 5s
session_reuse: true
---
# Continue {{event.key}}
"#;

/// The happy-path Harness: proves its environment and template, links through
/// the live Daemon, then reports a summary, tokens and cost.
const SUCCESS_MOCK: &str = r#"#!/bin/sh
set -eu
printf '%s|%s|%s|%s\n' "$RUCHE_RUN_ID" "$RUCHE_RESOURCE_KEY" "$RUCHE_PLAYBOOK" "$RUCHE_ATTEMPT" > env.txt
printf '%s\n' "$@" > args.txt
cat > prompt.txt
test -f template-marker.txt || { echo "missing workspace template" >&2; exit 9; }
__RUCHE__ link "gitlab:mr:group/project!42"
printf '%s\n' '{"type":"step_start","timestamp":1,"sessionID":"ses_mock_123","part":{"type":"step-start"}}'
printf '%s\n' '{"type":"text","timestamp":2,"sessionID":"ses_mock_123","part":{"type":"text","text":"opened MR !42"}}'
printf '%s\n' '{"type":"step_finish","timestamp":3,"sessionID":"ses_mock_123","part":{"type":"step-finish","reason":"stop","tokens":{"total":1500,"input":1200,"output":300,"reasoning":0,"cache":{"read":0,"write":0}},"cost":0.0042}}'
"#;

/// Never names a session and exits successfully: `start()` must fail.
const NO_SESSION_MOCK: &str = r#"#!/bin/sh
set -eu
printf '%s\n' '{"type":"text","timestamp":1,"part":{"type":"text","text":"I forgot my session"}}'
exit 0
"#;

/// Reports usage, then hangs until the Run timeout kills it.
const SLOW_MOCK: &str = r#"#!/bin/sh
set -eu
printf '%s\n' '{"type":"step_start","timestamp":1,"sessionID":"ses_mock_slow","part":{"type":"step-start"}}'
printf '%s\n' '{"type":"step_finish","timestamp":2,"sessionID":"ses_mock_slow","part":{"type":"step-finish","reason":"stop","tokens":{"total":400,"input":300,"output":100,"reasoning":0,"cache":{"read":0,"write":0}},"cost":0.0013}}'
sleep 5
"#;

/// Records its arguments and reports a stable session id for reuse checks.
const SESSION_MOCK: &str = r#"#!/bin/sh
set -eu
printf '%s\n' "$@" > args.txt
cat > prompt.txt
printf '%s\n' '{"type":"step_start","timestamp":1,"sessionID":"ses_mock_prev","part":{"type":"step-start"}}'
printf '%s\n' '{"type":"text","timestamp":2,"sessionID":"ses_mock_prev","part":{"type":"text","text":"session work"}}'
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

/// A Daemon and its temp directory, with a template and one Playbook loaded.
///
/// `daemon` is declared first so it shuts down before the temp directory is
/// removed.
struct Fixture {
    daemon: RunningDaemon,
    temp: TempDir,
}

impl Fixture {
    fn new(playbook: &str) -> Self {
        Self::with_config(playbook, CONFIG, &[])
    }

    fn with_config(playbook: &str, config: &str, template_files: &[(&str, &str)]) -> Self {
        let temp = TempDir::new();
        let config_path = temp.path.join("config.yaml");
        let playbooks_dir = temp.path.join("playbooks");
        let template_dir = temp.path.join("template");

        fs::create_dir_all(&playbooks_dir).unwrap();
        fs::create_dir_all(template_dir.join("nested")).unwrap();
        fs::write(&config_path, config).unwrap();
        fs::write(
            template_dir.join("template-marker.txt"),
            "seeded-by-template\n",
        )
        .unwrap();
        fs::write(template_dir.join("nested/notes.txt"), "nested\n").unwrap();
        for (name, contents) in template_files {
            fs::write(template_dir.join(name), contents).unwrap();
        }
        fs::write(
            playbooks_dir.join("playbook.md"),
            playbook.replace("__TEMPLATE__", template_dir.to_str().unwrap()),
        )
        .unwrap();

        let daemon = RunningDaemon::start(ServeOptions {
            config_path,
            playbooks_dir,
            state_dir: temp.path.join(".ruche"),
            port: 0,
        })
        .unwrap();

        Self { daemon, temp }
    }

    fn state_dir(&self) -> PathBuf {
        self.temp.path.join(".ruche")
    }

    fn playbook(&self) -> Playbook {
        self.daemon.playbooks()[0].clone()
    }

    fn execution(&self, script: &str) -> OpenCodeAdapter {
        OpenCodeAdapter::new(write_mock(&self.temp.path, script))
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
    jira_candidate_with("fp-1")
}

fn jira_candidate_with(fingerprint: &str) -> Candidate {
    let mut payload = BTreeMap::new();
    payload.insert("key".to_owned(), "SAM-123".to_owned());
    payload.insert("title".to_owned(), "Fix login [SAM-123]".to_owned());
    payload.insert(
        "url".to_owned(),
        "https://jira.test/browse/SAM-123".to_owned(),
    );
    Candidate::new(
        ResourceKey::jira("SAM-123").unwrap(),
        StateFingerprint::new(fingerprint).unwrap(),
        vec!["status_changed".to_owned()],
        payload,
        HYDRATED.to_owned(),
    )
}

/// Write an executable mock Harness that calls the real `ruche` binary.
fn write_mock(dir: &Path, script: &str) -> PathBuf {
    let path = dir.join("opencode-mock");
    let staging = dir.join("opencode-mock.staging");
    // Atomic rename: never exec an inode still open for writing (ETXTBSY).
    fs::write(
        &staging,
        script.replace("__RUCHE__", env!("CARGO_BIN_EXE_ruche")),
    )
    .unwrap();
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

fn index_of(haystack: &str, needle: &str) -> usize {
    haystack
        .find(needle)
        .unwrap_or_else(|| panic!("missing `{needle}` in:\n{haystack}"))
}

fn cycle(fixture: &Fixture, execution: &mut OpenCodeAdapter, run_id: &str) -> CycleOutcome {
    cycle_with_candidate(fixture, execution, run_id, jira_candidate())
}

fn cycle_with_candidate(
    fixture: &Fixture,
    execution: &mut OpenCodeAdapter,
    run_id: &str,
    candidate: Candidate,
) -> CycleOutcome {
    let playbook = fixture.playbook();
    let config = fixture.daemon.config().clone();
    let mut store = fixture.daemon.store();
    let mut shell = ShellRunner::under(&fixture.state_dir());
    let base_url = fixture.daemon.base_url().to_owned();
    let clock = FakeClock::advancing(1_000, 50);
    let cancel = CancellationToken::new();

    evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        execution,
        &clock,
        &CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: &config,
            run_id: RunId::new(run_id).unwrap(),
            ruche_url: &base_url,
            cancel: &cancel,
        },
    )
    .unwrap()
}

#[test]
fn an_opencode_playbook_runs_end_to_end_and_reports_usage() {
    let fixture = Fixture::new(PLAYBOOK);
    let mut execution = fixture.execution(SUCCESS_MOCK);
    let base_url = fixture.daemon.base_url().to_owned();

    // --- one opencode cycle driven by the orchestrator ------------------
    let outcome = cycle(&fixture, &mut execution, "run-1");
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
    let workspace = fixture.state_dir().join("runs/run-1");
    assert_eq!(
        fs::read_to_string(workspace.join("template-marker.txt")).unwrap(),
        "seeded-by-template\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("nested/notes.txt")).unwrap(),
        "nested\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("before.txt")).unwrap(),
        "run-1|seeded-by-template\n",
        "the before hook must run after the workspace template is seeded"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("env.txt")).unwrap(),
        "run-1|jira:SAM-123|implement-ticket|1\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("after.txt")).unwrap(),
        "1\n"
    );

    let args = fs::read_to_string(workspace.join("args.txt")).unwrap();
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        ["run", "--standalone", "--format", "json"]
    );
    let prompt = fs::read_to_string(workspace.join("prompt.txt")).unwrap();
    assert_eq!(
        fs::read_to_string(workspace.join(".ruche.prompt.md")).unwrap(),
        prompt
    );
    for expected in [
        "# Implement SAM-123",
        "Title: Fix login [SAM-123]",
        "Persona: ruche-bot",
        "## Past runs",
        "## Correlations",
        "## Repositories",
        "- backend: /srv/backend",
    ] {
        assert!(
            prompt.contains(expected),
            "missing `{expected}` in: {prompt}"
        );
    }

    // `{{event.key}}` is the Source payload key, not the canonical
    // `ResourceKey`: the agent must not see `jira:SAM-1`.
    assert!(
        prompt.contains("# Implement SAM-123\n"),
        "the event key must render without its source prefix: {prompt}"
    );
    assert!(
        !prompt.contains("# Implement jira:SAM-123"),
        "`event.key` must not render the canonical ResourceKey: {prompt}"
    );

    // The Candidate Hydration reaches the prompt as its own section, before
    // the Past runs section.
    let source = index_of(&prompt, "## Source context");
    let hydrated = index_of(&prompt, HYDRATED);
    let past = index_of(&prompt, "## Past runs");
    assert!(
        source < hydrated,
        "the Candidate Hydration must sit under `## Source context`: {prompt}"
    );
    assert!(
        hydrated < past,
        "`## Source context` must precede `## Past runs`: {prompt}"
    );

    // --- the Run is durable, including its Harness usage ---------------
    let store = fixture.daemon.store();
    let stored = store
        .get_run(&RunId::new("run-1").unwrap())
        .unwrap()
        .expect("the run must be persisted");
    assert_eq!(stored.state(), run.state());
    assert_eq!(stored.harness_session_id(), Some("ses_mock_123"));
    assert_eq!(stored.tokens(), Some(1_500));
    assert_eq!(stored.cost(), Some(0.0042));

    // --- the CLI reads the usage and transcript back from the live Daemon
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

    let output = ruche(&["run-summary", "run-1", "--transcript"], &base_url);
    assert!(
        output.status.success(),
        "run-summary --transcript failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in [
        "transcript: ",
        "[opencode/stdout] ",
        "\"sessionID\":\"ses_mock_123\"",
        "opened MR !42",
    ] {
        assert!(stdout.contains(line), "missing `{line}` in: {stdout}");
    }

    // --- the Harness linked through the live API -----------------------
    let client = HttpClient::new(base_url.as_str()).unwrap();
    let transcript = client.transcript(&RunId::new("run-1").unwrap()).unwrap();
    assert_eq!(transcript.run_id, "run-1");
    assert!(transcript.exists);
    assert!(!transcript.truncated);
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode"
            && entry.stream == "stdout"
            && entry.text.contains("\"sessionID\":\"ses_mock_123\"")
    }));
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode"
            && entry.stream == "stdout"
            && entry.text.contains("opened MR !42")
    }));
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode" && entry.stream == "status" && entry.text == "succeeded"
    }));

    let candidate = jira_candidate();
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
}

#[test]
fn session_reuse_starts_fresh_then_passes_the_previous_session() {
    let fixture = Fixture::new(SESSION_REUSE_PLAYBOOK);
    let mut execution = fixture.execution(SESSION_MOCK);

    let first = cycle_with_candidate(
        &fixture,
        &mut execution,
        "run-1",
        jira_candidate_with("fp-1"),
    );
    let CycleOutcome::Finished(first_run) = first else {
        panic!("expected the first cycle to finish, got {first:?}");
    };
    assert_eq!(first_run.harness_session_id(), Some("ses_mock_prev"));
    let first_args = fs::read_to_string(fixture.state_dir().join("runs/run-1/args.txt")).unwrap();
    assert_eq!(
        first_args.lines().collect::<Vec<_>>(),
        ["run", "--standalone", "--format", "json"]
    );

    let second = cycle_with_candidate(
        &fixture,
        &mut execution,
        "run-2",
        jira_candidate_with("fp-2"),
    );
    assert!(
        matches!(&second, CycleOutcome::Finished(run) if matches!(run.state(), RunState::Succeeded { .. })),
        "unexpected second cycle: {second:?}"
    );
    let second_args = fs::read_to_string(fixture.state_dir().join("runs/run-2/args.txt")).unwrap();
    assert_eq!(
        second_args.lines().collect::<Vec<_>>(),
        [
            "run",
            "--standalone",
            "--format",
            "json",
            "--session",
            "ses_mock_prev"
        ]
    );
}

#[test]
fn session_reuse_false_never_passes_a_session_flag() {
    let fixture = Fixture::new(PLAYBOOK);
    let mut execution = fixture.execution(SUCCESS_MOCK);

    let first = cycle(&fixture, &mut execution, "run-1");
    assert!(matches!(first, CycleOutcome::Finished(_)));
    let second = cycle_with_candidate(
        &fixture,
        &mut execution,
        "run-2",
        jira_candidate_with("fp-2"),
    );
    assert!(matches!(second, CycleOutcome::Finished(_)));
    let args = fs::read_to_string(fixture.state_dir().join("runs/run-2/args.txt")).unwrap();
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        ["run", "--standalone", "--format", "json"]
    );
}

#[test]
fn the_harness_config_writes_opencode_json_and_a_template_copy_wins() {
    let fixture = Fixture::with_config(PLAYBOOK, HARNESS_CONFIG, &[]);
    let mut execution = fixture.execution(SUCCESS_MOCK);
    let outcome = cycle(&fixture, &mut execution, "run-1");
    assert!(matches!(outcome, CycleOutcome::Finished(_)));

    let workspace = fixture.state_dir().join("runs/run-1");
    let written: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(workspace.join("opencode.json")).unwrap())
            .unwrap();
    assert_eq!(written["model"], "opencode/test-model");
    assert_eq!(written["default_agent"], "build");
    assert_eq!(written["permission"]["edit"], "deny");

    let template = "{\"model\":\"template/model\"}\n";
    let fixture = Fixture::with_config(PLAYBOOK, HARNESS_CONFIG, &[("opencode.json", template)]);
    let mut execution = fixture.execution(SUCCESS_MOCK);
    let outcome = cycle(&fixture, &mut execution, "run-1");
    assert!(matches!(outcome, CycleOutcome::Finished(_)));
    assert_eq!(
        fs::read_to_string(fixture.state_dir().join("runs/run-1/opencode.json")).unwrap(),
        template
    );
}

#[test]
fn a_harness_start_failure_leaves_a_terminal_failed_run() {
    let fixture = Fixture::new(FAILING_PLAYBOOK);
    let mut execution = fixture.execution(NO_SESSION_MOCK);

    let outcome = cycle(&fixture, &mut execution, "run-1");
    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the failed cycle to finish, got {outcome:?}");
    };

    let RunState::Failed {
        phase,
        error,
        ended_at,
    } = run.state()
    else {
        panic!("expected a failed Run, got {:?}", run.state());
    };
    assert_eq!(*phase, FailurePhase::Runner);
    assert_eq!(*ended_at, 1_050);
    assert!(
        error.contains("without a session id"),
        "the start error must be recorded on the Run: {error}"
    );
    assert_eq!(run.tokens(), None);
    assert_eq!(run.cost(), None);

    // Read back through the same real SqliteStore the Daemon owns.
    let store = fixture.daemon.store();
    let stored = store
        .get_run(&RunId::new("run-1").unwrap())
        .unwrap()
        .expect("the failed start must still be persisted");
    assert!(
        matches!(
            stored.state(),
            RunState::Failed {
                phase: FailurePhase::Runner,
                ..
            }
        ),
        "a Harness start failure must end the Run, got {:?}",
        stored.state()
    );
    assert!(
        !stored.state().is_active(),
        "a Harness start failure must not leave the Run Active"
    );
    assert_eq!(stored.tokens(), None);
    assert_eq!(stored.cost(), None);

    let client = HttpClient::new(fixture.daemon.base_url()).unwrap();
    let transcript = client.transcript(&RunId::new("run-1").unwrap()).unwrap();
    assert!(transcript.exists);
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode"
            && entry.stream == "stdout"
            && entry.text.contains("I forgot my session")
    }));
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode"
            && entry.stream == "status"
            && entry.text.contains("without a session id")
    }));
}

#[test]
fn a_timed_out_harness_run_still_persists_the_usage_it_reported() {
    let fixture = Fixture::new(SLOW_PLAYBOOK);
    let mut execution = fixture.execution(SLOW_MOCK);

    let outcome = cycle(&fixture, &mut execution, "run-1");
    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the timed-out cycle to finish, got {outcome:?}");
    };

    assert!(
        matches!(
            run.state(),
            RunState::TimedOut {
                ended_at: 1_050,
                phase: FailurePhase::Runner,
            }
        ),
        "expected a timed-out Run, got {:?}",
        run.state()
    );
    assert_eq!(run.tokens(), Some(400));
    assert_eq!(run.cost(), Some(0.0013));

    let store = fixture.daemon.store();
    let stored = store
        .get_run(&RunId::new("run-1").unwrap())
        .unwrap()
        .expect("the timed-out run must be persisted");
    assert!(matches!(
        stored.state(),
        RunState::TimedOut {
            phase: FailurePhase::Runner,
            ..
        }
    ));
    assert_eq!(stored.tokens(), Some(400));
    assert_eq!(stored.cost(), Some(0.0013));

    let client = HttpClient::new(fixture.daemon.base_url()).unwrap();
    let transcript = client.transcript(&RunId::new("run-1").unwrap()).unwrap();
    assert!(transcript.exists);
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode"
            && entry.stream == "stdout"
            && entry.text.contains("ses_mock_slow")
    }));
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode" && entry.stream == "status" && entry.text == "timed out"
    }));
}

#[test]
fn a_cancelled_harness_run_keeps_its_transcript() {
    let fixture = Fixture::new(SLOW_PLAYBOOK);
    let mut execution = fixture.execution(SLOW_MOCK);
    let playbook = fixture.playbook();
    let config = fixture.daemon.config().clone();
    let mut store = fixture.daemon.store();
    let mut shell = ShellRunner::under(&fixture.state_dir());
    let base_url = fixture.daemon.base_url().to_owned();
    let candidate = jira_candidate();
    let clock = FakeClock::advancing(1_000, 50);
    let cancel = CancellationToken::new();
    cancel.cancel();

    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut execution,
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
        panic!("expected the cancelled cycle to finish, got {outcome:?}");
    };
    assert!(
        matches!(run.state(), RunState::Interrupted { .. }),
        "expected an interrupted Run, got {:?}",
        run.state()
    );

    let stored = store
        .get_run(&RunId::new("run-1").unwrap())
        .unwrap()
        .expect("the cancelled run must be persisted");
    assert!(matches!(stored.state(), RunState::Interrupted { .. }));

    let client = HttpClient::new(base_url.as_str()).unwrap();
    let transcript = client.transcript(&RunId::new("run-1").unwrap()).unwrap();
    assert!(transcript.exists);
    assert!(transcript.entries.iter().any(|entry| {
        entry.runner == "opencode"
            && entry.stream == "status"
            && entry.text.contains("cancelled before the harness started")
    }));
}

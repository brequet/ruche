//! End-to-end vertical slice for `runner: shell`.
//!
//! Drives the real Playbook parser, the real SQLite store, the `.ruche/` lock,
//! the real shell adapter and the orchestrator together, exactly as the Daemon
//! will: no fakes.

// Test helpers build fixtures; the workspace policy already allows `unwrap`
// inside tests, and clippy only recognizes `#[test]` bodies, not helpers.
#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use ruche::adapters::lockfile::RucheLock;
use ruche::adapters::shell::ShellRunner;
use ruche::adapters::sqlite::SqliteStore;
use ruche::app::{
    CancellationToken, Clock, CycleOutcome, CycleRequest, ExecutionError, ExecutionHandle,
    ExecutionOutcome, ExecutionPort, ExecutionRequest, StorePort, evaluate_and_run_playbook,
    recover_on_startup,
};
use ruche::domain::{
    Candidate, Config, Playbook, ResourceKey, RunId, RunState, RunnerKind, SkipReason,
    StateFingerprint, TriggerDecision,
};

#[cfg(unix)]
const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: sh
  default_timeout_shell: 30s
  default_timeout_opencode: 1h
"#;

#[cfg(windows)]
const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: powershell.exe
  default_timeout_shell: 30s
  default_timeout_opencode: 1h
"#;

/// The slow slice shortens the shell timeout through configuration.
#[cfg(unix)]
const SLOW_CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: sh
  default_timeout_shell: 1s
  default_timeout_opencode: 1h
"#;

#[cfg(windows)]
const SLOW_CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: powershell.exe
  default_timeout_shell: 1s
  default_timeout_opencode: 1h
"#;

#[cfg(unix)]
const PLAYBOOK: &str = r#"---
name: deploy-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM AND status = Done"
max_attempts: 2
hooks:
  before: printf '%s|%s|%s|%s|%s\n' "$EVENT_KEY" "$EVENT_TITLE" "$RUCHE_RUN_ID" "$RUCHE_RESOURCE_KEY" "$RUCHE_URL" > before.txt; echo before >> order.txt
  after_success: printf '%s|%s\n' "$EVENT_KEY" "$RUCHE_ATTEMPT" > after.txt; echo after_success >> order.txt
---
echo body >> order.txt
echo "deployed $EVENT_KEY"
"#;

#[cfg(windows)]
const PLAYBOOK: &str = r#"---
name: deploy-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM AND status = Done"
max_attempts: 2
hooks:
  before: |
    [IO.File]::WriteAllText('before.txt', "$env:EVENT_KEY|$env:EVENT_TITLE|$env:RUCHE_RUN_ID|$env:RUCHE_RESOURCE_KEY|$env:RUCHE_URL`n")
    [IO.File]::AppendAllText('order.txt', "before`n")
  after_success: |
    [IO.File]::WriteAllText('after.txt', "$env:EVENT_KEY|$env:RUCHE_ATTEMPT`n")
    [IO.File]::AppendAllText('order.txt', "after_success`n")
---
[IO.File]::AppendAllText('order.txt', "body`n")
Write-Output "deployed $env:EVENT_KEY"
"#;

#[cfg(unix)]
const SLOW_PLAYBOOK: &str = r#"---
name: slow-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM"
hooks:
  after_failure: echo failed >> after_failure.txt
---
sleep 5
"#;

#[cfg(windows)]
const SLOW_PLAYBOOK: &str = r#"---
name: slow-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM"
hooks:
  after_failure: |
    [IO.File]::AppendAllText('after_failure.txt', "failed`n")
---
Start-Sleep -Seconds 5
"#;

/// A Harness the `runner: shell` slice must never reach.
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

#[cfg(unix)]
const TEMPLATE_PLAYBOOK: &str = r#"---
name: templated-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM"
workspace_template: "__TEMPLATE__"
hooks:
  before: test "$(cat marker.txt)" = "seeded-by-template" && cp marker.txt before-marker.txt
---
test "$(cat marker.txt)" = "seeded-by-template"
echo "template seen"
"#;

#[cfg(windows)]
const TEMPLATE_PLAYBOOK: &str = r#"---
name: templated-ticket
runner: shell
on:
  - source: jira
    jql: "project = SAM"
workspace_template: "__TEMPLATE__"
hooks:
  before: |
    if ((Get-Content -Raw marker.txt).Trim() -eq 'seeded-by-template') { Copy-Item marker.txt before-marker.txt }
---
if ((Get-Content -Raw marker.txt).Trim() -ne 'seeded-by-template') { exit 1 }
Write-Output "template seen"
"#;

/// Serialize an arbitrary string as a YAML double-quoted scalar.
///
/// A Windows template path contains backslashes, which a hand-written
/// double-quoted YAML scalar would read as escape sequences.
fn yaml_string(value: &str) -> String {
    serde_json::to_string(value).unwrap()
}

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-e2e-{}-{}",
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

fn jira_candidate(fingerprint: &str) -> Candidate {
    let mut payload = BTreeMap::new();
    payload.insert("key".to_owned(), "SAM-123".to_owned());
    payload.insert("title".to_owned(), "Fix login [SAM-123]".to_owned());
    Candidate::new(
        ResourceKey::jira("SAM-123").unwrap(),
        StateFingerprint::new(fingerprint).unwrap(),
        vec!["status_changed".to_owned()],
        payload,
        String::new(),
    )
}

fn config() -> Config {
    Config::parse(CONFIG).unwrap()
}

fn request<'a>(
    playbook: &'a Playbook,
    candidate: &'a Candidate,
    config: &'a Config,
    run_id: &str,
) -> CycleRequest<'a> {
    static CANCEL: std::sync::OnceLock<CancellationToken> = std::sync::OnceLock::new();
    CycleRequest {
        playbook,
        candidate,
        config,
        run_id: RunId::new(run_id).unwrap(),
        ruche_url: "http://127.0.0.1:7420",
        cancel: CANCEL.get_or_init(CancellationToken::new),
    }
}

#[test]
fn a_shell_playbook_succeeds_once_and_skips_until_the_fingerprint_changes() {
    let temp = TempDir::new();
    let ruche_dir = temp.path.join(".ruche");
    let lock = RucheLock::acquire(&ruche_dir).unwrap();
    let mut store = SqliteStore::open(&ruche_dir).unwrap();
    let mut shell = ShellRunner::under(&ruche_dir);
    let playbook = Playbook::parse(PLAYBOOK).unwrap();
    let candidate = jira_candidate("fp-1");
    let config = config();

    assert_eq!(recover_on_startup(&mut store, 50).unwrap(), 0);

    // --- first cycle: fire and succeed ---------------------------------
    let clock = FakeClock::advancing(1_000, 50);
    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &clock,
        &request(&playbook, &candidate, &config, "run-1"),
    )
    .unwrap();
    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the first cycle to run, got {outcome:?}");
    };
    assert_eq!(run.id().as_str(), "run-1");
    assert_eq!(run.started_at(), 1_000);
    assert_eq!(
        run.state(),
        &RunState::Succeeded {
            ended_at: 1_050,
            summary: Some("deployed SAM-123".to_owned()),
        }
    );

    let workspace = ruche_dir.join("runs").join("run-1");
    assert!(workspace.is_dir(), "the run workspace must exist");
    assert_eq!(
        fs::read_to_string(workspace.join("order.txt")).unwrap(),
        "before\nbody\nafter_success\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("before.txt")).unwrap(),
        "SAM-123|Fix login [SAM-123]|run-1|jira:SAM-123|http://127.0.0.1:7420\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("after.txt")).unwrap(),
        "SAM-123|1\n"
    );

    let stored = store
        .get_run(&RunId::new("run-1").unwrap())
        .unwrap()
        .expect("the run must be persisted");
    assert_eq!(stored.state(), run.state());
    assert_eq!(stored.playbook(), "deploy-ticket");
    assert_eq!(stored.runner_kind(), RunnerKind::Shell);
    assert_eq!(
        store
            .list_runs_for_resource("deploy-ticket", &candidate.resource_key)
            .unwrap()
            .len(),
        1
    );

    let audits = store.list_audits(Some("deploy-ticket")).unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].decision, TriggerDecision::Fire { attempt: 1 });
    assert_eq!(audits[0].run_id.as_ref().map(RunId::as_str), Some("run-1"));
    assert_eq!(audits[0].evaluated_at, 1_000);

    // --- second cycle, same fingerprint: skip without executing --------
    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &FakeClock::advancing(2_000, 50),
        &request(&playbook, &candidate, &config, "run-2"),
    )
    .unwrap();
    assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::AlreadySucceeded));
    assert_eq!(
        fs::read_to_string(workspace.join("order.txt")).unwrap(),
        "before\nbody\nafter_success\n",
        "the shell script must not run again"
    );
    assert!(!ruche_dir.join("runs").join("run-2").exists());
    assert_eq!(
        store
            .list_runs_for_resource("deploy-ticket", &candidate.resource_key)
            .unwrap()
            .len(),
        1
    );

    let audits = store.list_audits(Some("deploy-ticket")).unwrap();
    assert_eq!(audits.len(), 2);
    assert_eq!(
        audits[1].decision,
        TriggerDecision::Skip(SkipReason::AlreadySucceeded)
    );
    assert_eq!(audits[1].run_id, None);
    assert_eq!(audits[1].evaluated_at, 2_000);

    // --- third cycle, new fingerprint: fire a fresh attempt 1 ----------
    let updated = jira_candidate("fp-2");
    let clock = FakeClock::advancing(3_000, 25);
    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &clock,
        &request(&playbook, &updated, &config, "run-3"),
    )
    .unwrap();
    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the new fingerprint to run, got {outcome:?}");
    };
    assert_eq!(run.id().as_str(), "run-3");
    assert_eq!(run.started_at(), 3_000);
    assert_eq!(
        run.state(),
        &RunState::Succeeded {
            ended_at: 3_025,
            summary: Some("deployed SAM-123".to_owned()),
        }
    );
    assert_eq!(
        fs::read_to_string(ruche_dir.join("runs").join("run-3").join("order.txt")).unwrap(),
        "before\nbody\nafter_success\n"
    );

    let audits = store.list_audits(Some("deploy-ticket")).unwrap();
    assert_eq!(audits.len(), 3);
    assert_eq!(audits[2].decision, TriggerDecision::Fire { attempt: 1 });
    assert_eq!(audits[2].run_id.as_ref().map(RunId::as_str), Some("run-3"));
    assert_eq!(audits[2].evaluated_at, 3_000);
    assert_eq!(
        store
            .list_runs_for_resource("deploy-ticket", &updated.resource_key)
            .unwrap()
            .len(),
        2
    );

    drop(lock);
    assert!(ruche_dir.join("ruche.lock").is_file());
}

#[test]
fn a_before_hook_sees_the_workspace_template_before_the_body() {
    let temp = TempDir::new();
    let ruche_dir = temp.path.join(".ruche");
    let template_dir = temp.path.join("template");
    fs::create_dir_all(&template_dir).unwrap();
    fs::write(template_dir.join("marker.txt"), "seeded-by-template\n").unwrap();

    let _lock = RucheLock::acquire(&ruche_dir).unwrap();
    let mut store = SqliteStore::open(&ruche_dir).unwrap();
    let mut shell = ShellRunner::under(&ruche_dir);
    let playbook = Playbook::parse(&TEMPLATE_PLAYBOOK.replace(
        "\"__TEMPLATE__\"",
        &yaml_string(template_dir.to_str().unwrap()),
    ))
    .unwrap();
    let candidate = jira_candidate("fp-1");
    let config = config();
    let clock = FakeClock::advancing(1_000, 50);

    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &clock,
        &request(&playbook, &candidate, &config, "run-1"),
    )
    .unwrap();

    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the templated cycle to run, got {outcome:?}");
    };
    assert!(
        matches!(run.state(), RunState::Succeeded { .. }),
        "the before hook must see the seeded template, got {:?}",
        run.state()
    );

    let workspace = ruche_dir.join("runs").join("run-1");
    assert_eq!(
        fs::read_to_string(workspace.join("marker.txt")).unwrap(),
        "seeded-by-template\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("before-marker.txt")).unwrap(),
        "seeded-by-template\n",
        "the before hook must read the template marker"
    );
}

#[test]
fn a_timed_out_shell_body_ends_timed_out_and_runs_after_failure() {
    let temp = TempDir::new();
    let ruche_dir = temp.path.join(".ruche");
    let _lock = RucheLock::acquire(&ruche_dir).unwrap();
    let mut store = SqliteStore::open(&ruche_dir).unwrap();
    let mut shell = ShellRunner::under(&ruche_dir);
    let playbook = Playbook::parse(SLOW_PLAYBOOK).unwrap();
    let candidate = jira_candidate("fp-1");
    let config = Config::parse(SLOW_CONFIG).unwrap();
    let clock = FakeClock::advancing(1_000, 50);

    let outcome = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &clock,
        &request(&playbook, &candidate, &config, "run-1"),
    )
    .unwrap();

    let CycleOutcome::Finished(run) = outcome else {
        panic!("expected the cycle to run, got {outcome:?}");
    };
    assert_eq!(run.started_at(), 1_000);
    assert!(matches!(
        run.state(),
        RunState::TimedOut {
            ended_at: 1_050,
            phase: ruche::domain::FailurePhase::Runner,
        }
    ));
    assert_eq!(
        fs::read_to_string(
            ruche_dir
                .join("runs")
                .join("run-1")
                .join("after_failure.txt"),
        )
        .unwrap(),
        "failed\n"
    );
    assert_eq!(
        store
            .list_runs_for_resource("slow-ticket", &candidate.resource_key)
            .unwrap()
            .len(),
        1
    );
}

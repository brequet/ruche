#![cfg(unix)]

//! End-to-end vertical slice for durable Run-budget resets.
//!
//! Starts the real Daemon, records a Run through the real `ruche` CLI, proves
//! the next cycle is skipped for budget exhaustion, resets the budget through
//! `ruche reset-budget`, proves the next cycle fires, and checks the reset
//! marker survives a reopen of SQLite.

// Test helpers build fixtures; the workspace policy already allows `unwrap`
// inside tests, and clippy only recognizes `#[test]` bodies, not helpers.
#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ruche::adapters::api::{BudgetResetDto, RunDto};
use ruche::adapters::daemon::{RunningDaemon, ServeOptions};
use ruche::adapters::http_client::HttpClient;
use ruche::adapters::shell::ShellRunner;
use ruche::adapters::sqlite::SqliteStore;
use ruche::app::{
    CancellationToken, Clock, CycleOutcome, CycleRequest, StorePort, evaluate_and_run_playbook,
};
use ruche::domain::{
    Candidate, Config, ResourceKey, RunId, RunState, SkipReason, StateFingerprint, TriggerDecision,
};

const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: sh
  default_timeout_shell: 10s
  max_runs_per_resource: 1
"#;

const PLAYBOOK: &str = r#"---
name: deploy
runner: shell
on:
  - source: jira
    jql: "project = SAM"
---
echo "budget $EVENT_KEY"
"#;

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-budget-e2e-{}-{}",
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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn candidate() -> Candidate {
    let mut payload = BTreeMap::new();
    payload.insert("key".to_owned(), "SAM-77".to_owned());
    payload.insert("title".to_owned(), "Budget test".to_owned());
    Candidate::new(
        ResourceKey::jira("SAM-77").unwrap(),
        StateFingerprint::new("fp-after-reset").unwrap(),
        vec!["status_changed".to_owned()],
        payload,
        String::new(),
    )
}

fn ruche(args: &[&str], base_url: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ruche"))
        .args(args)
        .env("RUCHE_URL", base_url)
        .env_remove("RUCHE_RESOURCE_KEY")
        .output()
        .unwrap()
}

fn wait_for_succeeded(client: &HttpClient, run_id: &str) -> RunDto {
    let id = RunId::new(run_id).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(run) = client.get_run(&id)
            && run.state == "succeeded"
        {
            return run;
        }
        assert!(
            Instant::now() < deadline,
            "run `{run_id}` did not succeed in time"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn reset_budget_unblocks_a_cycle_and_persists_across_reopen() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbooks_dir = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");
    fs::create_dir_all(&playbooks_dir).unwrap();
    fs::write(&config_path, CONFIG).unwrap();
    fs::write(playbooks_dir.join("deploy.md"), PLAYBOOK).unwrap();

    let daemon = RunningDaemon::start(ServeOptions {
        config_path,
        playbooks_dir,
        state_dir: state_dir.clone(),
        port: 0,
    })
    .unwrap();
    let base_url = daemon.base_url().to_owned();
    let client = HttpClient::new(&base_url).unwrap();

    // A real manual Run through the CLI consumes the single-Run budget.
    let output = ruche(
        &["run", "deploy", "--resource", "jira:SAM-77", "--json"],
        &base_url,
    );
    assert!(
        output.status.success(),
        "manual run failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let started: RunDto = serde_json::from_slice(&output.stdout).unwrap();
    let manual_run = wait_for_succeeded(&client, &started.id);

    let playbook = daemon.playbooks()[0].clone();
    let config = Config::parse(CONFIG).unwrap();
    let cycle_candidate = candidate();
    let key = cycle_candidate.resource_key.clone();
    let mut store = daemon.store();
    let mut shell = ShellRunner::under(&state_dir);
    let cancel = CancellationToken::new();

    let skipped = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &FakeClock::advancing(2_000_000_000, 1),
        &CycleRequest {
            playbook: &playbook,
            candidate: &cycle_candidate,
            config: &config,
            run_id: RunId::new("run-before-reset").unwrap(),
            ruche_url: &base_url,
            cancel: &cancel,
        },
    )
    .unwrap();
    assert_eq!(
        skipped,
        CycleOutcome::Skipped(SkipReason::ResourceBudgetExhausted {
            total_runs: 1,
            max_runs_per_resource: 1
        })
    );

    // A reset recorded in the same second as the old Run is inclusive by
    // design, so wait until the reset instant is strictly later.
    while now_secs() <= manual_run.started_at {
        std::thread::sleep(Duration::from_millis(25));
    }

    let output = ruche(
        &[
            "reset-budget",
            "deploy",
            "--resource",
            "jira:SAM-77",
            "--json",
        ],
        &base_url,
    );
    assert!(
        output.status.success(),
        "reset-budget failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reset: BudgetResetDto = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reset.playbook, "deploy");
    assert_eq!(reset.resource_key, "jira:SAM-77");
    let reset_at = reset.reset_at.expect("the reset instant must be present");
    assert!(reset_at > manual_run.started_at);
    assert_eq!(
        client.latest_budget_reset("deploy", &key).unwrap(),
        Some(reset_at)
    );

    let finished = evaluate_and_run_playbook(
        &mut store,
        &mut shell,
        &mut NoHarness,
        &FakeClock::advancing(2_000_000_100, 1),
        &CycleRequest {
            playbook: &playbook,
            candidate: &cycle_candidate,
            config: &config,
            run_id: RunId::new("run-after-reset").unwrap(),
            ruche_url: &base_url,
            cancel: &cancel,
        },
    )
    .unwrap();
    let CycleOutcome::Finished(run) = finished else {
        panic!("expected the reset cycle to finish, got {finished:?}");
    };
    assert!(
        matches!(run.state(), RunState::Succeeded { .. }),
        "expected success after reset, got {:?}",
        run.state()
    );
    assert_eq!(run.harness_session_id(), None);

    let audits = client.list_audits(Some("deploy")).unwrap();
    assert!(audits.iter().any(|audit| {
        audit.decision
            == TriggerDecision::Skip(SkipReason::ResourceBudgetExhausted {
                total_runs: 1,
                max_runs_per_resource: 1,
            })
    }));
    assert!(audits.iter().any(|audit| {
        audit.decision == TriggerDecision::Fire { attempt: 1 }
            && audit.run_id.as_deref() == Some("run-after-reset")
    }));

    daemon.shutdown().unwrap();
    let reopened = SqliteStore::open(&state_dir).unwrap();
    assert_eq!(
        reopened.latest_budget_reset("deploy", &key).unwrap(),
        Some(reset_at)
    );
}

/// A Harness the `runner: shell` cycle must never reach.
struct NoHarness;

impl ruche::app::ExecutionPort for NoHarness {
    fn start(
        &mut self,
        _request: ruche::app::ExecutionRequest<'_>,
    ) -> Result<ruche::app::ExecutionHandle, ruche::app::ExecutionError> {
        unreachable!("a shell Playbook must never start a Harness");
    }

    fn wait(
        &mut self,
        _handle: &ruche::app::ExecutionHandle,
    ) -> Result<ruche::app::ExecutionOutcome, ruche::app::ExecutionError> {
        unreachable!("a shell Playbook must never wait on a Harness");
    }

    fn cancel(
        &mut self,
        _handle: &ruche::app::ExecutionHandle,
    ) -> Result<(), ruche::app::ExecutionError> {
        unreachable!("a shell Playbook must never cancel a Harness");
    }
}

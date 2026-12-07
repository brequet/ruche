//! End-to-end slice for `ruche preview`.
//!
//! The mock Jira server exposes two issues. One fingerprint already has a
//! succeeded Run in `.ruche/ruche.sqlite3`, so preview must print `SKIP`; the
//! other has no history and must print `FIRE`. The test also snapshots the
//! whole state directory before and after to prove preview leaves it untouched.

// Test helpers build fixtures; clippy only recognizes `#[test]` bodies.
#![allow(clippy::unwrap_used)]

use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use axum::Router;
use axum::http::header;
use axum::routing::get;
use serde_json::json;

use ruche::adapters::sources::configured_registry;
use ruche::adapters::sqlite::{DATABASE_FILE, SqliteStore};
use ruche::app::{Clock, StorePort};
use ruche::domain::{Candidate, Config, Playbook, Run, RunId, RunSpec, RunState, RunnerKind};

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-preview-e2e-{}-{}",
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

/// A mock server running on its own thread and Tokio runtime.
struct MockServer {
    base_url: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    join: Option<JoinHandle<()>>,
}

impl MockServer {
    fn start(router: Router) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind the mock server");
        listener
            .set_nonblocking(true)
            .expect("make the mock listener non-blocking");
        let port = listener
            .local_addr()
            .expect("read the mock listener address")
            .port();
        let base_url = format!("http://127.0.0.1:{port}");
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        let join = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the mock server runtime");
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)
                    .expect("register the mock listener");
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
        });
        wait_until_listening(port);
        Self {
            base_url,
            shutdown: Some(shutdown),
            join: Some(join),
        }
    }

    fn base_url(&self) -> &str {
        &self.base_url
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn wait_until_listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "the mock server did not start listening on port {port}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn jira_router() -> Router {
    let body = json!({
        "issues": [
            {
                "key": "SAM-1",
                "fields": {
                    "summary": "Fix the login",
                    "description": "The login fails.",
                    "status": { "name": "To Do" },
                    "labels": ["backend"],
                    "comment": { "comments": [] }
                }
            },
            {
                "key": "SAM-2",
                "fields": {
                    "summary": "Add the audit log",
                    "description": "Record who changed what.",
                    "status": { "name": "To Do" },
                    "labels": ["backend"],
                    "comment": { "comments": [] }
                }
            }
        ],
        "isLast": true
    })
    .to_string();

    Router::new().route(
        "/rest/api/3/search/jql",
        get(move || {
            let body = body.clone();
            async move { ([(header::CONTENT_TYPE, "application/json")], body) }
        }),
    )
}

struct FixedClock(u64);

impl Clock for FixedClock {
    fn now_secs(&self) -> u64 {
        self.0
    }
}

fn snapshot(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut entries = Vec::new();
    visit(root, root, &mut entries);
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries
}

fn visit(root: &Path, directory: &Path, entries: &mut Vec<(PathBuf, Vec<u8>)>) {
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            visit(root, &path, entries);
        } else {
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            entries.push((relative, fs::read(&path).unwrap()));
        }
    }
}

fn preview(
    config: &Path,
    state_dir: &Path,
    playbooks: &Path,
    show_prompt: bool,
) -> std::process::Output {
    preview_with_url(
        config,
        state_dir,
        playbooks,
        show_prompt,
        &unreachable_url(),
    )
}

fn preview_with_url(
    config: &Path,
    state_dir: &Path,
    playbooks: &Path,
    show_prompt: bool,
    ruche_url: &str,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ruche"));
    command
        .arg("preview")
        .arg("--config")
        .arg(config)
        .arg("--state-dir")
        .arg(state_dir)
        .env("RUCHE_URL", ruche_url);
    if show_prompt {
        command.arg("--show-prompt");
    }
    command.arg(playbooks).output().unwrap()
}

/// A loopback URL with no listener, so preview takes its offline path.
fn unreachable_url() -> String {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind a probe port");
    let port = listener.local_addr().expect("read the probe port").port();
    drop(listener);
    format!("http://127.0.0.1:{port}")
}

fn jira_config(url: &str) -> String {
    format!(
        "identity:\n  persona: ruche-bot\nsources:\n  jira:\n    url: {url}\n    token: test-token\n    poll_interval: 60s\n"
    )
}

const JIRA_PLAYBOOK: &str = r#"---
name: implement-ticket
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
max_attempts: 2
---
# Implement {{event.key}}

{{context.hydrated}}
"#;

fn succeeded_run(id: &str, playbook: &str, candidate: &Candidate) -> Run {
    Run::restore(
        RunSpec {
            id: RunId::new(id).unwrap(),
            playbook,
            runner_kind: RunnerKind::Opencode,
            harness_session_id: None,
            resource_key: candidate.resource_key.clone(),
            state_fingerprint: candidate.state_fingerprint.clone(),
            started_at: 100,
            tokens: None,
            cost: None,
        },
        RunState::Succeeded {
            ended_at: 200,
            summary: Some("seeded".to_owned()),
        },
    )
    .unwrap()
}

#[test]
fn preview_reports_fire_and_skip_and_leaves_the_state_directory_untouched() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbooks_dir = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");
    fs::create_dir_all(&playbooks_dir).unwrap();

    let server = MockServer::start(jira_router());
    let config_yaml = format!(
        "identity:\n  persona: ruche-bot\nsources:\n  jira:\n    url: {}\n    token: test-token\n    poll_interval: 60s\n",
        server.base_url()
    );
    let playbook_markdown = r#"---
name: implement-ticket
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
max_attempts: 2
hooks:
  before: "touch hook-ran"
---
# Implement {{event.key}}

Title: {{event.title}}
Reasons: {{event.reasons}}

{{context.hydrated}}
"#;
    fs::write(&config_path, &config_yaml).unwrap();
    fs::write(playbooks_dir.join("implement-ticket.md"), playbook_markdown).unwrap();

    // Observe the same Candidates the preview will see, then seed SAM-1 as an
    // already-successful fingerprint. SAM-2 keeps empty history.
    let config = Config::parse(&config_yaml).unwrap();
    let playbook = Playbook::parse(playbook_markdown).unwrap();
    let registry = configured_registry(&config, Arc::new(FixedClock(1_700_000_000))).unwrap();
    let candidates = registry.poll(&playbook).unwrap();
    let seeded = candidates
        .iter()
        .find(|candidate| candidate.resource_key.to_string() == "jira:SAM-1")
        .expect("the mock returned SAM-1");
    let other = candidates
        .iter()
        .find(|candidate| candidate.resource_key.to_string() == "jira:SAM-2")
        .expect("the mock returned SAM-2");
    {
        let mut store = SqliteStore::open(&state_dir).unwrap();
        store
            .save_run(
                &Run::restore(
                    RunSpec {
                        id: RunId::new("run-seeded").unwrap(),
                        playbook: "implement-ticket",
                        runner_kind: RunnerKind::Opencode,
                        harness_session_id: None,
                        resource_key: seeded.resource_key.clone(),
                        state_fingerprint: seeded.state_fingerprint.clone(),
                        started_at: 100,
                        tokens: None,
                        cost: None,
                    },
                    RunState::Succeeded {
                        ended_at: 200,
                        summary: Some("seeded".to_owned()),
                    },
                )
                .unwrap(),
            )
            .unwrap();
        // A Run of another Playbook, on the same fingerprint as SAM-2: the
        // decision stays FIRE because triggering is Playbook-scoped, while
        // Hydration must still show the other Playbook's Run in the prompt. A
        // resource-scoped decision would wrongly say AlreadySucceeded here.
        store
            .save_run(
                &Run::restore(
                    RunSpec {
                        id: RunId::new("run-other").unwrap(),
                        playbook: "maintain-ticket",
                        runner_kind: RunnerKind::Opencode,
                        harness_session_id: None,
                        resource_key: other.resource_key.clone(),
                        state_fingerprint: other.state_fingerprint.clone(),
                        started_at: 150,
                        tokens: None,
                        cost: None,
                    },
                    RunState::Succeeded {
                        ended_at: 160,
                        summary: Some("seeded elsewhere".to_owned()),
                    },
                )
                .unwrap(),
            )
            .unwrap();
    }

    let before = snapshot(&state_dir);
    let output = preview(&config_path, &state_dir, &playbooks_dir, true);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "preview failed: {stderr}\n{stdout}"
    );

    for expected in [
        "history: read-only",
        "scope: read-only; no Run, hook or SQLite write is performed",
        "playbook: implement-ticket (opencode)",
        "candidate: jira:SAM-1",
        "decision: SKIP (this StateFingerprint already succeeded)",
        "candidate: jira:SAM-2",
        "decision: FIRE (attempt 1)",
        "prompt: ",
        "## Source context",
        "# Implement SAM-1",
        "# Implement SAM-2",
    ] {
        assert!(
            stdout.contains(expected),
            "missing `{expected}` in:\n{stdout}"
        );
    }
    assert!(
        !stdout.contains("# Implement jira:SAM-1"),
        "`event.key` must not render the canonical ResourceKey:\n{stdout}"
    );
    assert!(
        stdout.contains("- run-other (maintain-ticket): succeeded, started 150, ended 160"),
        "Hydration must include another Playbook's Run for the resource:\n{stdout}"
    );
    assert!(
        stdout.contains("characters"),
        "the prompt line must include a character count:\n{stdout}"
    );

    assert_eq!(
        snapshot(&state_dir),
        before,
        "preview changed the state directory"
    );
    assert!(
        !state_dir.join("runs").exists(),
        "preview created a Workspace"
    );
    assert!(!temp.path.join("hook-ran").exists(), "preview ran a hook");
}

#[test]
fn preview_without_a_database_uses_empty_history_and_creates_nothing() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbook_path = temp.path.join("tick.md");
    let state_dir = temp.path.join(".ruche-missing");
    fs::write(&config_path, "identity:\n  persona: ruche-bot\n").unwrap();
    fs::write(
        &playbook_path,
        r#"---
name: tick
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
---
echo tick
"#,
    )
    .unwrap();

    let output = preview(&config_path, &state_dir, &playbook_path, false);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "preview failed: {stderr}\n{stdout}"
    );
    assert!(
        stdout.contains("history: empty") && stdout.contains("preview created nothing"),
        "the empty-history mode must be explicit:\n{stdout}"
    );
    assert!(
        stdout.contains("candidate: cron:tick"),
        "missing cron Candidate:\n{stdout}"
    );
    assert!(
        stdout.contains("decision: FIRE (attempt 1)"),
        "empty history must fire:\n{stdout}"
    );
    assert!(!state_dir.exists(), "preview created the state directory");
}

#[test]
fn preview_reads_committed_wal_history_offline_and_leaves_it_untouched() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbook_path = temp.path.join("implement-ticket.md");
    let state_dir = temp.path.join(".ruche");

    let server = MockServer::start(jira_router());
    let config_yaml = jira_config(server.base_url());
    fs::write(&config_path, &config_yaml).unwrap();
    fs::write(&playbook_path, JIRA_PLAYBOOK).unwrap();

    let config = Config::parse(&config_yaml).unwrap();
    let playbook = Playbook::parse(JIRA_PLAYBOOK).unwrap();
    let registry = configured_registry(&config, Arc::new(FixedClock(1_700_000_000))).unwrap();
    let candidate = registry
        .poll(&playbook)
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.resource_key.to_string() == "jira:SAM-1")
        .expect("the mock returned SAM-1");

    // Keep the only SQLite connection open: the succeeded Run stays committed
    // in the WAL and is never checkpointed into the main database file.
    let mut store = SqliteStore::open(&state_dir).unwrap();
    store
        .save_run(&succeeded_run("run-wal", "implement-ticket", &candidate))
        .unwrap();
    let wal = state_dir.join(format!("{DATABASE_FILE}-wal"));
    assert!(wal.is_file(), "the seed did not leave a WAL sidecar");
    assert!(
        fs::metadata(&wal).unwrap().len() > 0,
        "the seed left an empty WAL sidecar"
    );

    let before = snapshot(&state_dir);
    let output = preview(&config_path, &state_dir, &playbook_path, false);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "preview failed: {stderr}\n{stdout}"
    );
    assert!(
        stdout.contains("history: read-only WAL snapshot"),
        "preview must read a WAL snapshot:\n{stdout}"
    );
    assert!(
        stdout.contains("candidate: jira:SAM-1")
            && stdout.contains("decision: SKIP (this StateFingerprint already succeeded)"),
        "uncheckpointed committed history was missed:\n{stdout}"
    );
    assert_eq!(
        snapshot(&state_dir),
        before,
        "preview changed the selected state directory"
    );
    assert!(
        wal.is_file(),
        "preview must not checkpoint or remove the selected WAL"
    );

    drop(store);
}

#[test]
fn preview_fails_explicitly_when_the_existing_database_is_unreadable() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let playbook_path = temp.path.join("tick.md");
    let state_dir = temp.path.join(".ruche");
    fs::write(&config_path, "identity:\n  persona: ruche-bot\n").unwrap();
    fs::write(
        &playbook_path,
        r#"---
name: tick
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
---
echo tick
"#,
    )
    .unwrap();
    fs::create_dir_all(&state_dir).unwrap();
    let database = state_dir.join(DATABASE_FILE);
    let garbage = b"this is not a SQLite database".to_vec();
    fs::write(&database, &garbage).unwrap();

    let output = preview(&config_path, &state_dir, &playbook_path, false);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "an unreadable database must fail preview:\n{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("cannot read the history of") && stderr.contains("ruche.sqlite3"),
        "the history error must name the database:\n{stderr}"
    );
    assert!(
        !format!("{stdout}{stderr}").contains("FIRE"),
        "preview must not guess with empty history:\n{stdout}\n{stderr}"
    );
    assert_eq!(
        fs::read(&database).unwrap(),
        garbage,
        "preview changed the unreadable database"
    );
}

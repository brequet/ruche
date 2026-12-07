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

use ruche::adapters::daemon::{RunningDaemon, ServeOptions};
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
    jira_router_with_keys(&["SAM-1", "SAM-2"])
}

fn jira_router_with_keys(keys: &[&str]) -> Router {
    let issues: Vec<serde_json::Value> = keys
        .iter()
        .map(|key| {
            json!({
                "key": key,
                "fields": {
                    "summary": format!("Issue {key}"),
                    "description": "A ticket.",
                    "status": { "name": "To Do" },
                    "labels": ["backend"],
                    "comment": { "comments": [] }
                }
            })
        })
        .collect();
    let body = json!({ "issues": issues, "isLast": true }).to_string();

    Router::new().route(
        "/rest/api/3/search/jql",
        get(move || {
            let body = body.clone();
            async move { ([(header::CONTENT_TYPE, "application/json")], body) }
        }),
    )
}

/// A file's identity without reading it: Windows locks the live SQLite files,
/// but metadata still proves preview neither wrote nor replaced them.
#[derive(Debug, PartialEq, Eq)]
struct FileStamp {
    relative: PathBuf,
    len: u64,
    modified: Option<std::time::SystemTime>,
}

fn durable_snapshot(root: &Path) -> Vec<FileStamp> {
    let mut entries = Vec::new();
    visit_stamps(root, root, &mut entries);
    entries.sort_by(|left, right| left.relative.cmp(&right.relative));
    entries
}

fn visit_stamps(root: &Path, directory: &Path, entries: &mut Vec<FileStamp>) {
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            visit_stamps(root, &path, entries);
            continue;
        }
        let relative = path.strip_prefix(root).unwrap().to_path_buf();
        if relative.to_string_lossy().ends_with("-shm") {
            // SQLite's shared-memory index changes when the Daemon reads, even
            // though no durable state changes.
            continue;
        }
        let metadata = fs::metadata(&path).unwrap();
        entries.push(FileStamp {
            relative,
            len: metadata.len(),
            modified: metadata.modified().ok(),
        });
    }
}

/// A Daemon whose only Playbook has no configured Source, so it never polls
/// or writes while a test inspects its state.
fn start_idle_daemon(config_path: &Path, playbooks_dir: &Path, state_dir: &Path) -> RunningDaemon {
    RunningDaemon::start(ServeOptions {
        config_path: config_path.to_path_buf(),
        playbooks_dir: playbooks_dir.to_path_buf(),
        state_dir: state_dir.to_path_buf(),
        port: 0,
    })
    .expect("start the idle daemon")
}

const UNRELATED_PLAYBOOK: &str = r#"---
name: unrelated
runner: shell
on:
  - source: gitlab.mr
    group: group/project
    state: opened
---
echo tick
"#;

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

fn only_jira_candidate(config_yaml: &str) -> Candidate {
    let config = Config::parse(config_yaml).unwrap();
    let playbook = Playbook::parse(JIRA_PLAYBOOK).unwrap();
    let registry = configured_registry(&config, Arc::new(FixedClock(1_700_000_000))).unwrap();
    registry
        .poll(&playbook)
        .unwrap()
        .into_iter()
        .next()
        .expect("the mock returned one Candidate")
}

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

#[test]
fn preview_fails_explicitly_when_the_database_path_is_not_a_regular_file() {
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

    let database = state_dir.join(DATABASE_FILE);
    fs::create_dir_all(&database).unwrap();

    let output = preview(&config_path, &state_dir, &playbook_path, false);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "a non-file database must fail preview:\n{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("cannot read the history of")
            && stderr.contains("ruche.sqlite3")
            && stderr.contains("not a regular file"),
        "the history error must name the non-file path:\n{stderr}"
    );
    assert!(
        !format!("{stdout}{stderr}").contains("FIRE"),
        "preview must not treat a non-file path as absent:\n{stdout}\n{stderr}"
    );
    assert!(database.is_dir(), "preview removed the non-file path");
}

#[test]
fn preview_uses_the_live_daemons_uncheckpointed_wal_history() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let preview_playbooks = temp.path.join("playbooks");
    let daemon_playbooks = temp.path.join("daemon-playbooks");
    let state_dir = temp.path.join(".ruche");
    fs::create_dir_all(&preview_playbooks).unwrap();
    fs::create_dir_all(&daemon_playbooks).unwrap();

    let server = MockServer::start(jira_router_with_keys(&["SAM-1"]));
    let config_yaml = jira_config(server.base_url());
    fs::write(&config_path, &config_yaml).unwrap();
    fs::write(preview_playbooks.join("implement-ticket.md"), JIRA_PLAYBOOK).unwrap();
    fs::write(daemon_playbooks.join("unrelated.md"), UNRELATED_PLAYBOOK).unwrap();

    let daemon = start_idle_daemon(&config_path, &daemon_playbooks, &state_dir);
    let candidate = only_jira_candidate(&config_yaml);
    {
        let store = daemon.store();
        store
            .lock()
            .unwrap()
            .save_run(&succeeded_run("run-live", "implement-ticket", &candidate))
            .unwrap();
    }

    // The committed Run lives only in the Daemon's WAL sidecar: an immutable
    // snapshot of `ruche.sqlite3` would miss it.
    let wal = state_dir.join(format!("{DATABASE_FILE}-wal"));
    assert!(
        wal.is_file() && fs::metadata(&wal).unwrap().len() > 0,
        "the live Daemon did not keep the seeded Run in its WAL"
    );

    let before = durable_snapshot(&state_dir);
    let output = preview_with_url(
        &config_path,
        &state_dir,
        &preview_playbooks,
        false,
        daemon.base_url(),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "preview failed: {stderr}\n{stdout}"
    );
    assert!(
        stdout.contains("history: daemon"),
        "preview must read the live Daemon's history:\n{stdout}"
    );
    assert!(
        stdout.contains("candidate: jira:SAM-1")
            && stdout.contains("decision: SKIP (this StateFingerprint already succeeded)"),
        "the live daemon's committed Run was missed:\n{stdout}"
    );
    assert!(
        !stdout.contains("FIRE"),
        "a succeeded Candidate must not fire:\n{stdout}"
    );
    assert_eq!(
        durable_snapshot(&state_dir),
        before,
        "preview changed the live Daemon's state directory"
    );
    assert!(
        wal.is_file(),
        "preview must not checkpoint the live Daemon's WAL"
    );

    daemon.shutdown().unwrap();
}

#[test]
fn preview_ignores_a_daemon_serving_another_state_directory() {
    let temp = TempDir::new();
    let config_path = temp.path.join("config.yaml");
    let preview_playbooks = temp.path.join("playbooks");
    let daemon_playbooks = temp.path.join("daemon-playbooks");
    let daemon_state = temp.path.join(".ruche-daemon");
    let selected_state = temp.path.join(".ruche-selected");
    fs::create_dir_all(&preview_playbooks).unwrap();
    fs::create_dir_all(&daemon_playbooks).unwrap();

    let server = MockServer::start(jira_router_with_keys(&["SAM-1"]));
    let config_yaml = jira_config(server.base_url());
    fs::write(&config_path, &config_yaml).unwrap();
    fs::write(preview_playbooks.join("implement-ticket.md"), JIRA_PLAYBOOK).unwrap();
    fs::write(daemon_playbooks.join("unrelated.md"), UNRELATED_PLAYBOOK).unwrap();

    let daemon = start_idle_daemon(&config_path, &daemon_playbooks, &daemon_state);
    let candidate = only_jira_candidate(&config_yaml);
    {
        let store = daemon.store();
        store
            .lock()
            .unwrap()
            .save_run(&succeeded_run(
                "run-other-daemon",
                "implement-ticket",
                &candidate,
            ))
            .unwrap();
    }

    let output = preview_with_url(
        &config_path,
        &selected_state,
        &preview_playbooks,
        false,
        daemon.base_url(),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "preview failed: {stderr}\n{stdout}"
    );
    assert!(
        stdout.contains("history: empty"),
        "a foreign Daemon's history must not be used:\n{stdout}"
    );
    assert!(
        stdout.contains("decision: FIRE (attempt 1)"),
        "the selected state directory is empty, so the Candidate fires:\n{stdout}"
    );
    assert!(
        !stdout.contains("already succeeded"),
        "the foreign Daemon's succeeded Run leaked into the preview:\n{stdout}"
    );
    assert!(
        !selected_state.exists(),
        "preview created the selected state directory"
    );

    daemon.shutdown().unwrap();
}

#[test]
fn preview_fails_when_a_reachable_daemon_cannot_report_its_state() {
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

    // A reachable server without `GET /api/state`: preview must not fall back
    // to a snapshot it cannot prove is current.
    let server = MockServer::start(Router::new());
    let output = preview_with_url(
        &config_path,
        &state_dir,
        &playbook_path,
        false,
        server.base_url(),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "an unverifiable daemon must fail preview:\n{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("cannot verify the daemon"),
        "the error must name the unverifiable daemon:\n{stderr}"
    );
    assert!(
        !format!("{stdout}{stderr}").contains("FIRE"),
        "preview must not guess with a stale snapshot:\n{stdout}\n{stderr}"
    );
}

//! Windows-only end-to-end test for a PowerShell `runner: shell` Playbook.
//!
//! The test starts the real `ruche.exe serve` Daemon as a child process, with a
//! temporary configuration, Playbook and state directory. It waits for the cron
//! Source to fire, proves the shell body wrote its marker inside the Run's
//! Workspace, reads the terminal Run through the live HTTP API, then kills and
//! reaps the Daemon and proves its `.ruche/` lock was released. No model,
//! credential or external network is involved.

#![cfg(windows)]
// Test helpers build fixtures; clippy only recognizes `#[test]` bodies.
#![allow(clippy::unwrap_used)]

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use ruche::adapters::http_client::HttpClient;
use ruche::adapters::lockfile::RucheLock;

const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: powershell.exe
  default_timeout_shell: 30s
"#;

const PLAYBOOK: &str = r#"---
name: windows-smoke
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
max_attempts: 1
---
[IO.File]::WriteAllText('ran.txt', "shell-ran $env:RUCHE_RESOURCE_KEY $env:RUCHE_RUN_ID`n")
Write-Output 'windows shell ok'
"#;

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-windows-shell-e2e-{}-{}",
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
    fn start(config: &Path, playbooks: &Path, state_dir: &Path, stderr: &Path) -> Self {
        let stderr_file = File::create(stderr).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_ruche"))
            .args(["serve", "--config"])
            .arg(config)
            .arg("--playbooks")
            .arg(playbooks)
            .arg("--state-dir")
            .arg(state_dir)
            .args(["--port", "0"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .unwrap();
        Self { child: Some(child) }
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

/// Wait for the cron Playbook's Run to succeed, then return its id.
fn wait_for_succeeded_run(client: &HttpClient, stderr: &Path, daemon: &mut Daemon) -> String {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if let Ok(runs) = client.list_runs(Some("windows-smoke"), None) {
            if let Some(run) = runs.iter().find(|run| run.state == "succeeded") {
                assert_eq!(run.runner_kind, "shell");
                assert_eq!(run.resource_key, "cron:windows-smoke");
                assert_eq!(run.summary.as_deref(), Some("windows shell ok"));
                return run.id.clone();
            }
            if let Some(run) = runs
                .iter()
                .find(|run| matches!(run.state.as_str(), "failed" | "timed_out" | "cancelled"))
            {
                panic!("the shell Run ended {}: {:?}", run.state, run.error);
            }
        }
        if let Some(status) = daemon.try_wait() {
            panic!(
                "the daemon exited with {status} before the Run succeeded:\n{}",
                log_text(stderr)
            );
        }
        assert!(
            Instant::now() < deadline,
            "the shell Run did not succeed in 45 s:\n{}",
            log_text(stderr)
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_powershell_runner_shell_playbook_runs_through_the_real_daemon() {
    let temp = TempDir::new();
    let config = temp.path.join("config.yaml");
    let playbooks = temp.path.join("playbooks");
    let state_dir = temp.path.join(".ruche");
    let stderr = temp.path.join("daemon.stderr.log");
    fs::create_dir_all(&playbooks).unwrap();
    fs::write(&config, CONFIG).unwrap();
    fs::write(playbooks.join("windows-smoke.md"), PLAYBOOK).unwrap();

    let mut daemon = Daemon::start(&config, &playbooks, &state_dir, &stderr);
    let base_url = wait_for_base_url(&stderr, &mut daemon);
    let client = HttpClient::new(&base_url).unwrap();
    let run_id = wait_for_succeeded_run(&client, &stderr, &mut daemon);

    // The shell body ran inside its own Workspace, with the Run environment.
    let marker = state_dir.join("runs").join(&run_id).join("ran.txt");
    assert!(
        marker.is_file(),
        "the shell body never wrote its marker at {}",
        marker.display()
    );
    let content = fs::read_to_string(&marker).unwrap();
    assert_eq!(
        content.trim(),
        format!("shell-ran cron:windows-smoke {run_id}")
    );

    let status = daemon.kill();
    assert!(
        !status.success(),
        "a killed daemon must not report a successful exit"
    );

    // The killed process released the OS lock, so a new owner can take it.
    let lock = RucheLock::acquire(&state_dir).unwrap();
    drop(lock);
}

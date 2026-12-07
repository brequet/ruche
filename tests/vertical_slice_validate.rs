//! End-to-end slice for `ruche validate`.
//!
//! `validate` is offline: it parses Playbooks and `config.yaml` without
//! resolving `$ENV_VAR`, reports every selected file on its own line, and
//! exits non-zero when a file is invalid or two Playbooks share a `name`.

// Test helpers build fixtures; clippy only recognizes `#[test]` bodies.
#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

struct TempDir {
    path: PathBuf,
}

static NEXT: AtomicU32 = AtomicU32::new(0);

impl TempDir {
    fn new() -> Self {
        let unique = format!(
            "ruche-validate-e2e-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(unique);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn write(&self, relative: &str, content: &str) -> PathBuf {
        // Build the path one component at a time so a fixture written with
        // `/` still compares equal to the native path the loader reports.
        let path = relative
            .split('/')
            .fold(self.path.clone(), |path, component| path.join(component));
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&path, content).unwrap();
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn validate(paths: &[&Path]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ruche"));
    command.arg("validate");
    for path in paths {
        command.arg(path);
    }
    command.output().unwrap()
}

fn playbook(name: &str) -> String {
    format!(
        "---\nname: {name}\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho {name}\n"
    )
}

#[test]
fn valid_playbook_and_config_are_ok() {
    let temp = TempDir::new();
    let config = temp.write("config.yaml", "identity:\n  persona: ruche-bot\n");
    let playbooks = temp.path.join("playbooks");
    let deploy = temp.write("playbooks/deploy.md", &playbook("deploy"));

    let output = validate(&[&config, &playbooks]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        output.status.success(),
        "validate failed: {stderr}\n{stdout}"
    );
    for path in [&config, &deploy] {
        assert!(
            stdout.contains(&format!("ok    {}", path.display())),
            "missing ok line for {}:\n{stdout}",
            path.display()
        );
    }
}

#[test]
fn invalid_yaml_fails_with_a_useful_message() {
    let temp = TempDir::new();
    let invalid = temp.write(
        "broken.md",
        "---\nname: broken\nrunner: shell\non: [\n---\necho broken\n",
    );

    let output = validate(&[&invalid]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "validate unexpectedly passed");
    assert!(
        stderr.contains(&format!("fail  {}:", invalid.display())),
        "missing fail line in:\n{stderr}"
    );
    assert!(
        stderr.contains("invalid Playbook frontmatter"),
        "the message must name the parse failure:\n{stderr}"
    );
}

#[test]
fn a_nested_broken_playbook_is_checked() {
    let temp = TempDir::new();
    let playbooks = temp.path.join("playbooks");
    temp.write("playbooks/top.md", &playbook("top"));
    let nested = temp.write(
        "playbooks/nested/broken.md",
        "---\nname: broken\nrunner: shell\non: [\n---\necho broken\n",
    );

    let output = validate(&[&playbooks]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "validate unexpectedly passed");
    assert!(
        stderr.contains(&format!("fail  {}:", nested.display())),
        "a broken nested Playbook must be reported:\n{stderr}"
    );
}

#[test]
fn a_file_alias_and_its_directory_are_not_duplicates() {
    let temp = TempDir::new();
    let playbooks = temp.path.join("playbooks");
    temp.write("playbooks/deploy.md", &playbook("deploy"));
    let alias = playbooks.join(".").join("deploy.md");

    let output = validate(&[&alias, &playbooks]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        output.status.success(),
        "the same file selected twice must not be a duplicate:\n{stderr}\n{stdout}"
    );
    assert_eq!(stdout.matches("ok    ").count(), 1, "{stdout}");
}

#[test]
fn two_playbooks_with_the_same_name_fail_clearly() {
    let temp = TempDir::new();
    let first = temp.write("a.md", &playbook("deploy"));
    let second = temp.write("b.md", &playbook("deploy"));

    let output = validate(&[&temp.path]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "validate unexpectedly passed");
    assert!(
        stderr.contains(&format!("fail  {}:", second.display())),
        "the duplicate must be reported on its file:\n{stderr}"
    );
    assert!(
        stderr.contains("duplicate Playbook name `deploy`")
            && stderr.contains(&format!("already declared in `{}`", first.display())),
        "the message must name both files:\n{stderr}"
    );
}

#[test]
fn an_unknown_trigger_field_fails_and_names_the_field() {
    let temp = TempDir::new();
    let invalid = temp.write(
        "deploy.md",
        "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n    unknown_field: true\n---\necho deploy\n",
    );

    let output = validate(&[&invalid]);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "validate unexpectedly passed");
    assert!(
        stderr.contains("unknown_field"),
        "the message must name the unknown field:\n{stderr}"
    );
}

#[test]
fn validate_does_not_resolve_environment_variables() {
    let temp = TempDir::new();
    let config = temp.write(
        "config.yaml",
        "identity:\n  persona: ruche-bot\nsources:\n  jira:\n    url: $JIRA_URL\n    token: $JIRA_TOKEN\n    poll_interval: 60s\n",
    );
    let playbook = temp.write(
        "deploy.md",
        "---\nname: deploy\nrunner: shell\non:\n  - source: jira\n    jql: $JQL\n---\necho deploy\n",
    );

    let output = validate(&[&config, &playbook]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        output.status.success(),
        "validate must stay offline: {stderr}\n{stdout}"
    );
    assert!(
        stdout.contains(&format!("ok    {}", config.display())),
        "missing ok line for the configuration:\n{stdout}"
    );
    assert!(
        stdout.contains(&format!("ok    {}", playbook.display())),
        "missing ok line for the Playbook:\n{stdout}"
    );
}

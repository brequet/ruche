//! Playbooks: Markdown with YAML frontmatter, parsed into a valid value.
//!
//! Parsing is the only constructor. The invariants a Playbook must satisfy are
//! checked here, so an invalid Playbook cannot exist in memory.

use std::str::FromStr;

use schemars::JsonSchema;
use schemars::schema::RootSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::duration::DurationSpec;
use super::env::{self, EnvError};
use super::template::{self, TemplateError};

/// Default attempts on one StateFingerprint when the frontmatter omits it.
const DEFAULT_MAX_ATTEMPTS: u32 = 3;

/// The runner a Playbook declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunnerKind {
    /// An agent Harness executes the Markdown body as a prompt.
    Opencode,
    /// A shell script executes the Markdown body deterministically.
    Shell,
}

impl RunnerKind {
    /// The keyword used in frontmatter.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Opencode => "opencode",
            Self::Shell => "shell",
        }
    }

    /// Parse the keyword used in frontmatter.
    pub fn parse(label: &str) -> Option<Self> {
        match label.trim() {
            "opencode" => Some(Self::Opencode),
            "shell" => Some(Self::Shell),
            _ => None,
        }
    }
}

/// The lifecycle state a GitLab merge request must be in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GitlabMrState {
    /// The merge request is still open.
    Opened,
    /// The merge request was merged.
    Merged,
}

/// Typed predicates on a GitLab merge request.
///
/// Conditions are OR predicates: a merge request matches when at least one of
/// the declared conditions holds, and every matching condition is collected in
/// the Candidate's `reasons`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GitlabMrCondition {
    /// The merge request still has unresolved discussion threads.
    PendingThreads,
    /// The merge request's pipeline failed.
    CiFailed,
    /// The merge request conflicts with its target branch.
    MergeConflict,
}

/// One trigger declared in a Playbook's `on` list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "source", deny_unknown_fields)]
pub enum TriggerSpec {
    /// A Jira search.
    #[serde(rename = "jira")]
    Jira {
        /// The JQL query that selects issues.
        jql: String,
    },
    /// A GitLab merge request search.
    #[serde(rename = "gitlab.mr")]
    GitlabMr {
        /// The GitLab group or project path to search.
        group: String,
        /// The merge request state to observe.
        state: GitlabMrState,
        /// Only act on merge requests authored by the configured persona.
        #[serde(default)]
        match_persona: Option<bool>,
        /// Typed predicates, OR-ed together: the merge request matches when at
        /// least one holds, and every matching predicate is collected.
        #[serde(default)]
        conditions: Vec<GitlabMrCondition>,
        /// Only match merge requests carrying every listed label.
        ///
        /// An empty list applies no label filter. When non-empty, each merge
        /// request must carry all listed labels; matching trims surrounding
        /// whitespace and compares case-insensitively. Entries are trimmed
        /// and deduplicated when the Playbook is parsed.
        #[serde(default)]
        labels: Vec<String>,
        /// How far back to look for merge requests. Mandatory once `state` is
        /// `merged`.
        #[serde(default)]
        lookback_window: Option<DurationSpec>,
    },
    /// A cron schedule.
    #[serde(rename = "cron")]
    Cron {
        /// The cron expression.
        schedule: String,
    },
}

impl TriggerSpec {
    /// The canonical source namespace this trigger observes.
    pub const fn source(&self) -> &'static str {
        match self {
            Self::Jira { .. } => "jira",
            Self::GitlabMr { .. } => "gitlab.mr",
            Self::Cron { .. } => "cron",
        }
    }
}

/// Shell hooks run around the main step. They receive environment variables
/// only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HooksSpec {
    #[serde(default)]
    before: Option<String>,
    #[serde(default)]
    after_success: Option<String>,
    #[serde(default)]
    after_failure: Option<String>,
}

impl HooksSpec {
    /// The command run before the runner.
    pub fn before(&self) -> Option<&str> {
        self.before.as_deref()
    }

    /// The command run after a successful runner.
    pub fn after_success(&self) -> Option<&str> {
        self.after_success.as_deref()
    }

    /// The command run after a failed runner.
    pub fn after_failure(&self) -> Option<&str> {
        self.after_failure.as_deref()
    }

    fn validate(&self) -> Result<(), PlaybookParseError> {
        for (field, command) in [
            ("hooks.before", &self.before),
            ("hooks.after_success", &self.after_success),
            ("hooks.after_failure", &self.after_failure),
        ] {
            if let Some(command) = command {
                ensure_non_empty(field, command)?;
                if template::opens_template(command) {
                    return Err(PlaybookParseError::TemplateForbidden { field });
                }
            }
        }
        Ok(())
    }
}

/// A validated Playbook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Playbook {
    name: String,
    runner: RunnerKind,
    shell_interpreter: Option<String>,
    session_reuse: bool,
    triggers: Vec<TriggerSpec>,
    max_attempts: u32,
    cooldown: Option<DurationSpec>,
    timeout: Option<DurationSpec>,
    hooks: HooksSpec,
    workspace_template: Option<String>,
    body: String,
}

impl Playbook {
    /// Parse a Playbook from a Markdown document with YAML frontmatter.
    ///
    /// # Errors
    ///
    /// Returns [`PlaybookParseError`] when the frontmatter is missing or
    /// malformed, when an invariant fails, or when a template expression
    /// appears where only environment variables are allowed.
    pub fn parse(markdown: &str) -> Result<Self, PlaybookParseError> {
        let (frontmatter, body) = split_frontmatter(markdown)?;
        let raw: Frontmatter = serde_yaml::from_str(frontmatter)?;
        Self::from_frontmatter(raw, body)
    }

    /// The JSON Schema of the frontmatter accepted by [`Playbook::parse`].
    pub fn json_schema() -> RootSchema {
        schemars::schema_for!(Frontmatter)
    }

    /// The Playbook name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The declared runner.
    pub const fn runner(&self) -> RunnerKind {
        self.runner
    }

    /// Optional shell interpreter override for `runner: shell`.
    pub fn shell_interpreter(&self) -> Option<&str> {
        self.shell_interpreter.as_deref()
    }

    /// Whether the Harness resumes the most recent session of this Playbook
    /// and ResourceKey instead of starting a fresh one.
    pub const fn session_reuse(&self) -> bool {
        self.session_reuse
    }

    /// The declared triggers.
    pub fn triggers(&self) -> &[TriggerSpec] {
        &self.triggers
    }

    /// Attempts allowed on one StateFingerprint.
    pub const fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// Minimum delay after the latest terminal Run for the resource.
    pub const fn cooldown(&self) -> Option<DurationSpec> {
        self.cooldown
    }

    /// Maximum wall-clock time for the runner.
    pub const fn timeout(&self) -> Option<DurationSpec> {
        self.timeout
    }

    /// The shell hooks.
    pub fn hooks(&self) -> &HooksSpec {
        &self.hooks
    }

    /// Optional template for the Run's Workspace path.
    pub fn workspace_template(&self) -> Option<&str> {
        self.workspace_template.as_deref()
    }

    /// The Markdown body: an agent prompt or a shell script.
    pub fn body(&self) -> &str {
        &self.body
    }

    /// Resolve every environment reference using `lookup`.
    ///
    /// The result is validated again, so a resolution that empties a required
    /// field or introduces a `{{...}}` template is rejected.
    ///
    /// # Errors
    ///
    /// Returns [`PlaybookParseError`] when a reference is missing or when a
    /// resolved field is no longer valid.
    pub fn resolve_env<F>(&self, lookup: F) -> Result<Self, PlaybookParseError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut resolved = self.clone();
        for trigger in &mut resolved.triggers {
            match trigger {
                TriggerSpec::Jira { jql } => {
                    *jql = env::resolve(jql, &lookup)?;
                    ensure_resolved("on.jira.jql", jql)?;
                }
                TriggerSpec::GitlabMr { group, .. } => {
                    *group = env::resolve(group, &lookup)?;
                    ensure_resolved("on.gitlab.mr.group", group)?;
                }
                TriggerSpec::Cron { .. } => {}
            }
        }
        if let Some(template) = &mut resolved.workspace_template {
            *template = env::resolve(template, &lookup)?;
            ensure_resolved("workspace_template", template)?;
        }
        Ok(resolved)
    }

    fn from_frontmatter(mut raw: Frontmatter, body: &str) -> Result<Self, PlaybookParseError> {
        if !is_slug(&raw.name) {
            return Err(PlaybookParseError::InvalidName);
        }
        if raw.on.is_empty() {
            return Err(PlaybookParseError::NoTriggers);
        }
        if raw.max_attempts < 1 {
            return Err(PlaybookParseError::InvalidMaxAttempts);
        }
        for trigger in &mut raw.on {
            trigger.validate()?;
        }
        raw.hooks.validate()?;
        if let Some(timeout) = raw.timeout {
            ensure_positive("timeout", timeout)?;
        }
        if raw.session_reuse && raw.runner != RunnerKind::Opencode {
            return Err(PlaybookParseError::SessionReuseUnsupported);
        }
        if let Some(template) = &raw.workspace_template {
            ensure_non_empty("workspace_template", template)?;
            ensure_no_template("workspace_template", template)?;
            env::validate(template)?;
        }

        match raw.runner {
            RunnerKind::Shell => {
                if template::opens_template(body) {
                    return Err(PlaybookParseError::TemplateForbidden { field: "body" });
                }
            }
            RunnerKind::Opencode => template::check_placeholders(body)?,
        }

        Ok(Self {
            name: raw.name,
            runner: raw.runner,
            shell_interpreter: raw.shell_interpreter,
            session_reuse: raw.session_reuse,
            triggers: raw.on,
            max_attempts: raw.max_attempts,
            cooldown: raw.cooldown,
            timeout: raw.timeout,
            hooks: raw.hooks,
            workspace_template: raw.workspace_template,
            body: body.to_owned(),
        })
    }
}

impl TriggerSpec {
    fn validate(&mut self) -> Result<(), PlaybookParseError> {
        match self {
            Self::Jira { jql } => {
                ensure_non_empty("on.jira.jql", jql)?;
                ensure_no_template("on.jira.jql", jql)?;
                env::validate(jql)?;
                Ok(())
            }
            Self::GitlabMr {
                group,
                state,
                labels,
                lookback_window,
                ..
            } => {
                ensure_non_empty("on.gitlab.mr.group", group)?;
                ensure_no_template("on.gitlab.mr.group", group)?;
                env::validate(group)?;
                normalize_labels(labels)?;
                if let Some(lookback_window) = lookback_window {
                    ensure_positive("on.gitlab.mr.lookback_window", *lookback_window)?;
                }
                if *state == GitlabMrState::Merged && lookback_window.is_none() {
                    return Err(PlaybookParseError::MissingLookbackWindow);
                }
                Ok(())
            }
            Self::Cron { schedule } => {
                ensure_non_empty("on.cron.schedule", schedule)?;
                let normalized = normalize_cron(schedule)?;
                *schedule = normalized;
                Ok(())
            }
        }
    }
}

/// Trim configured GitLab labels, reject blank or templated entries and drop
/// case-insensitive duplicates while keeping the first spelling.
fn normalize_labels(labels: &mut Vec<String>) -> Result<(), PlaybookParseError> {
    let mut normalized: Vec<String> = Vec::with_capacity(labels.len());
    for label in labels.drain(..) {
        let label = label.trim();
        if label.is_empty() {
            return Err(PlaybookParseError::EmptyField {
                field: "on.gitlab.mr.labels",
            });
        }
        ensure_no_template("on.gitlab.mr.labels", label)?;
        if !normalized
            .iter()
            .any(|existing| existing.to_lowercase() == label.to_lowercase())
        {
            normalized.push(label.to_owned());
        }
    }
    *labels = normalized;
    Ok(())
}

/// Normalize a cron expression to the 6/7-field form the `cron` crate expects.
///
/// A standard 5-field POSIX expression gains a leading `0` seconds field;
/// 6- and 7-field expressions are kept as written.
fn normalize_cron(schedule: &str) -> Result<String, PlaybookParseError> {
    let normalized = if schedule.split_whitespace().count() == 5 {
        format!("0 {schedule}")
    } else {
        schedule.to_owned()
    };
    if let Err(error) = cron::Schedule::from_str(&normalized) {
        return Err(PlaybookParseError::InvalidCron {
            schedule: schedule.to_owned(),
            reason: error.to_string(),
        });
    }
    Ok(normalized)
}

/// The frontmatter as it appears on disk. Deserialized before validation.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(title = "Playbook")]
struct Frontmatter {
    name: String,
    runner: RunnerKind,
    #[serde(default)]
    shell_interpreter: Option<String>,
    /// Resume the latest Harness session for the same Playbook and
    /// ResourceKey. Only valid with `runner: opencode`.
    #[serde(default)]
    session_reuse: bool,
    on: Vec<TriggerSpec>,
    #[serde(default = "default_max_attempts")]
    max_attempts: u32,
    #[serde(default)]
    cooldown: Option<DurationSpec>,
    #[serde(default)]
    timeout: Option<DurationSpec>,
    #[serde(default)]
    hooks: HooksSpec,
    #[serde(default)]
    workspace_template: Option<String>,
}

fn default_max_attempts() -> u32 {
    DEFAULT_MAX_ATTEMPTS
}

fn ensure_non_empty(field: &'static str, value: &str) -> Result<(), PlaybookParseError> {
    if value.trim().is_empty() {
        return Err(PlaybookParseError::EmptyField { field });
    }
    Ok(())
}

fn ensure_positive(field: &'static str, duration: DurationSpec) -> Result<(), PlaybookParseError> {
    if duration.as_secs() == 0 {
        return Err(PlaybookParseError::ZeroDuration { field });
    }
    Ok(())
}

fn ensure_no_template(field: &'static str, value: &str) -> Result<(), PlaybookParseError> {
    if template::opens_template(value) {
        return Err(PlaybookParseError::TemplateForbidden { field });
    }
    Ok(())
}

/// Re-check a field after `$ENV_VAR` resolution: it must stay non-empty and
/// must not have pulled a template expression in from the environment.
fn ensure_resolved(field: &'static str, value: &str) -> Result<(), PlaybookParseError> {
    ensure_non_empty(field, value)?;
    ensure_no_template(field, value)
}

/// A Playbook name is a slug: ASCII letters and digits, plus `-`, `_` and `.`.
fn is_slug(name: &str) -> bool {
    !name.is_empty()
        && name.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.')
        })
}

/// Split `---` frontmatter from the Markdown body.
fn split_frontmatter(input: &str) -> Result<(&str, &str), PlaybookParseError> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let rest = input
        .strip_prefix("---")
        .ok_or(PlaybookParseError::MissingFrontmatter)?;
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))
        .ok_or(PlaybookParseError::MissingFrontmatter)?;

    let mut offset = 0usize;
    for line in rest.split_inclusive('\n') {
        let content = line.trim_end_matches(['\r', '\n']);
        if content == "---" {
            let body_start = offset + line.len();
            return Ok((&rest[..offset], &rest[body_start..]));
        }
        offset += line.len();
    }

    Err(PlaybookParseError::UnterminatedFrontmatter)
}

/// Why a Playbook was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PlaybookParseError {
    /// The document does not start with `---`.
    #[error("a Playbook must start with YAML frontmatter delimited by `---`")]
    MissingFrontmatter,
    /// The opening `---` had no closing marker.
    #[error("the YAML frontmatter is not closed by a `---` line")]
    UnterminatedFrontmatter,
    /// The frontmatter is not valid YAML for the Playbook schema.
    #[error("invalid Playbook frontmatter: {0}")]
    Yaml(String),
    /// The name was empty or not a slug.
    #[error("`name` must be a non-empty slug (letters, digits, `-`, `_`, `.`)")]
    InvalidName,
    /// The `on` list was empty.
    #[error("`on` must declare at least one trigger")]
    NoTriggers,
    /// `max_attempts` was zero.
    #[error("`max_attempts` must be at least 1")]
    InvalidMaxAttempts,
    /// A duration that must make progress was zero.
    #[error("`{field}` must be greater than `0s`")]
    ZeroDuration {
        /// The offending field path.
        field: &'static str,
    },
    /// A merged merge request trigger omitted its lookback window.
    #[error("`on.gitlab.mr` with `state: merged` requires a `lookback_window`")]
    MissingLookbackWindow,
    /// `session_reuse` was enabled on a non-`opencode` Runner.
    #[error("`session_reuse` is only valid with `runner: opencode`")]
    SessionReuseUnsupported,
    /// A required string was empty.
    #[error("`{field}` must not be empty")]
    EmptyField {
        /// The offending field path.
        field: &'static str,
    },
    /// A cron expression could not be parsed.
    #[error("`{schedule}` is not a valid cron schedule: {reason}")]
    InvalidCron {
        /// The rejected expression.
        schedule: String,
        /// Why the parser refused it.
        reason: String,
    },
    /// An environment reference was malformed or could not be resolved.
    #[error(transparent)]
    Env(#[from] EnvError),
    /// A hook or shell body contained a template expression.
    #[error(
        "`{field}` must use environment variables (`$EVENT_*`, `$RUCHE_*`), never `{{{{...}}}}` templates"
    )]
    TemplateForbidden {
        /// The offending field path.
        field: &'static str,
    },
    /// The agent prompt contained an invalid placeholder.
    #[error("invalid placeholder in the Playbook body: {0}")]
    Template(#[from] TemplateError),
}

impl From<serde_yaml::Error> for PlaybookParseError {
    fn from(error: serde_yaml::Error) -> Self {
        Self::Yaml(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IMPLEMENT_TICKET: &str = r#"---
name: implement-ticket
runner: opencode
on:
  - source: jira
    jql: "project = SAM AND status = 'To Do'"
max_attempts: 3
cooldown: 60s
timeout: 1h
hooks:
  before: ./scripts/prepare.sh
  after_success: ./scripts/open-pr.sh
  after_failure: ./scripts/report.sh
workspace_template: "$RUCHE_WORKSPACE/implement"
---
# Implement {{event.key}}

Title: {{event.title}}
URL: {{event.url}}
Reasons: {{event.reasons}}

{{context.hydrated}}
"#;

    const MAINTAIN_MR: &str = r#"---
name: maintain-mr
runner: opencode
on:
  - source: gitlab.mr
    group: my-org/backend
    state: opened
    match_persona: true
    conditions:
      - pending_threads
      - ci_failed
      - merge_conflict
    lookback_window: 2h
max_attempts: 2
cooldown: 5m
---
Handle {{event.title}} at {{event.url}} ({{event.source_branch}} -> {{event.target_branch}}).
"#;

    const MR_MERGED_TO_DEPLOY: &str = r#"---
name: mr-merged-to-deploy
runner: shell
shell_interpreter: bash
on:
  - source: gitlab.mr
    group: my-org/backend
    state: merged
    lookback_window: 24h
hooks:
  after_success: "$RUCHE_URL/deploy.sh"
---
#!/usr/bin/env bash
set -euo pipefail
echo "deploying $EVENT_KEY from $EVENT_SOURCE_BRANCH"
"#;

    fn parse(markdown: &str) -> Playbook {
        Playbook::parse(markdown).unwrap()
    }

    #[test]
    fn parses_implement_ticket() {
        let playbook = parse(IMPLEMENT_TICKET);
        assert_eq!(playbook.name(), "implement-ticket");
        assert_eq!(playbook.runner(), RunnerKind::Opencode);
        assert_eq!(playbook.max_attempts(), 3);
        assert_eq!(playbook.cooldown().map(DurationSpec::as_secs), Some(60));
        assert_eq!(playbook.timeout().map(DurationSpec::as_secs), Some(3_600));
        assert_eq!(playbook.triggers().len(), 1);
        assert_eq!(playbook.triggers()[0].source(), "jira");
        assert_eq!(playbook.hooks().before(), Some("./scripts/prepare.sh"));
        assert_eq!(
            playbook.hooks().after_success(),
            Some("./scripts/open-pr.sh")
        );
        assert_eq!(
            playbook.hooks().after_failure(),
            Some("./scripts/report.sh")
        );
        assert_eq!(
            playbook.workspace_template(),
            Some("$RUCHE_WORKSPACE/implement")
        );
        assert!(playbook.body().contains("{{context.hydrated}}"));
    }

    #[test]
    fn parses_maintain_mr() {
        let playbook = parse(MAINTAIN_MR);
        assert_eq!(playbook.runner(), RunnerKind::Opencode);
        assert_eq!(playbook.max_attempts(), 2);
        let trigger = &playbook.triggers()[0];
        match trigger {
            TriggerSpec::GitlabMr {
                group,
                state,
                match_persona,
                conditions,
                labels,
                lookback_window,
            } => {
                assert_eq!(group, "my-org/backend");
                assert_eq!(*state, GitlabMrState::Opened);
                assert_eq!(*match_persona, Some(true));
                assert_eq!(
                    conditions,
                    &[
                        GitlabMrCondition::PendingThreads,
                        GitlabMrCondition::CiFailed,
                        GitlabMrCondition::MergeConflict
                    ]
                );
                assert!(labels.is_empty());
                assert_eq!(lookback_window.map(DurationSpec::as_secs), Some(7_200));
            }
            other => panic!("unexpected trigger: {other:?}"),
        }
    }

    #[test]
    fn session_reuse_defaults_false_and_parses_for_opencode() {
        assert!(!parse(MAINTAIN_MR).session_reuse());
        let markdown = r#"---
name: maintain
runner: opencode
session_reuse: true
on:
  - source: jira
    jql: "project = SAM"
---
Handle {{event.title}}.
"#;
        assert!(parse(markdown).session_reuse());
        let disabled = r#"---
name: review
runner: opencode
session_reuse: false
on:
  - source: jira
    jql: "project = SAM"
---
Review {{event.title}}.
"#;
        assert!(!parse(disabled).session_reuse());
    }

    #[test]
    fn rejects_session_reuse_on_a_shell_runner() {
        let markdown = r#"---
name: deploy
runner: shell
session_reuse: true
on:
  - source: cron
    schedule: "0 * * * *"
---
echo deploy
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::SessionReuseUnsupported
        );
    }

    #[test]
    fn parses_and_normalizes_gitlab_labels() {
        let markdown = r#"---
name: review-mr
runner: opencode
on:
  - source: gitlab.mr
    group: $GITLAB_GROUP
    state: opened
    labels:
      - "  ruche::review  "
      - Backend
      - "backend"
      - " ruche::review "
---
Review {{event.title}}.
"#;
        let playbook = parse(markdown);
        match &playbook.triggers()[0] {
            TriggerSpec::GitlabMr { labels, .. } => {
                assert_eq!(labels, &["ruche::review", "Backend"]);
            }
            other => panic!("unexpected trigger: {other:?}"),
        }
    }

    #[test]
    fn omitted_gitlab_labels_default_to_empty() {
        let playbook = parse(MAINTAIN_MR);
        match &playbook.triggers()[0] {
            TriggerSpec::GitlabMr { labels, .. } => assert!(labels.is_empty()),
            other => panic!("unexpected trigger: {other:?}"),
        }
    }

    #[test]
    fn rejects_blank_gitlab_labels() {
        for labels in [r#"["  "]"#, r#"["ruche::review", " "]"#] {
            let markdown = format!(
                r#"---
name: review-mr
runner: opencode
on:
  - source: gitlab.mr
    group: group/project
    state: opened
    labels: {labels}
---
Review the change.
"#
            );
            assert_eq!(
                Playbook::parse(&markdown).unwrap_err(),
                PlaybookParseError::EmptyField {
                    field: "on.gitlab.mr.labels"
                }
            );
        }
    }

    #[test]
    fn rejects_templates_in_gitlab_labels() {
        let markdown = r#"---
name: review-mr
runner: opencode
on:
  - source: gitlab.mr
    group: group/project
    state: opened
    labels:
      - "ruche::{{persona}}"
---
Review {{event.title}}.
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::TemplateForbidden {
                field: "on.gitlab.mr.labels"
            }
        );
    }

    #[test]
    fn parses_shell_playbook_with_environment_variables() {
        let playbook = parse(MR_MERGED_TO_DEPLOY);
        assert_eq!(playbook.runner(), RunnerKind::Shell);
        assert_eq!(playbook.shell_interpreter(), Some("bash"));
        assert_eq!(playbook.max_attempts(), 3);
        assert_eq!(playbook.triggers()[0].source(), "gitlab.mr");
        assert!(playbook.body().contains("$EVENT_KEY"));
    }

    #[test]
    fn rejects_a_merged_trigger_without_a_lookback_window() {
        let markdown = r#"---
name: deploy
runner: shell
on:
  - source: gitlab.mr
    group: my-org/backend
    state: merged
---
echo deploy
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::MissingLookbackWindow
        );
    }

    #[test]
    fn allows_an_opened_trigger_without_a_lookback_window() {
        let markdown = r#"---
name: maintain
runner: shell
on:
  - source: gitlab.mr
    group: my-org/backend
    state: opened
---
echo maintain
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap().max_attempts(),
            DEFAULT_MAX_ATTEMPTS
        );
    }

    #[test]
    fn rejects_templates_in_a_shell_body() {
        let markdown = r#"---
name: deploy
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
---
echo "{{event.key}}"
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::TemplateForbidden { field: "body" }
        );
    }

    #[test]
    fn rejects_templates_in_hooks() {
        let markdown = r#"---
name: deploy
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
hooks:
  after_success: echo "{{event.key}}"
---
echo deploy
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::TemplateForbidden {
                field: "hooks.after_success"
            }
        );
    }

    #[test]
    fn rejects_templates_in_workspace_template() {
        let markdown = r#"---
name: deploy
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
workspace_template: "{{persona}}"
---
echo deploy
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::TemplateForbidden {
                field: "workspace_template"
            }
        );
    }

    #[test]
    fn rejects_an_empty_workspace_template() {
        let markdown = r#"---
name: deploy
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
workspace_template: "  "
---
echo deploy
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::EmptyField {
                field: "workspace_template"
            }
        );
    }

    #[test]
    fn rejects_templates_in_trigger_fields() {
        let jira = r#"---
name: implement
runner: shell
on:
  - source: jira
    jql: "project = {{persona}}"
---
echo x
"#;
        assert_eq!(
            Playbook::parse(jira).unwrap_err(),
            PlaybookParseError::TemplateForbidden {
                field: "on.jira.jql"
            }
        );

        let gitlab = r#"---
name: maintain
runner: shell
on:
  - source: gitlab.mr
    group: "{{persona}}"
    state: opened
---
echo x
"#;
        assert_eq!(
            Playbook::parse(gitlab).unwrap_err(),
            PlaybookParseError::TemplateForbidden {
                field: "on.gitlab.mr.group"
            }
        );
    }

    #[test]
    fn rejects_unknown_placeholders_in_an_agent_prompt() {
        let markdown = r#"---
name: implement
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
---
# {{event.body}}
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::Template(TemplateError::Unknown {
                name: "event.body".to_owned()
            })
        );
    }

    #[test]
    fn rejects_an_unclosed_placeholder_in_an_agent_prompt() {
        let markdown = r#"---
name: implement
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
---
# {{event.title
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::Template(TemplateError::Unclosed)
        );
    }

    #[test]
    fn rejects_invalid_names_and_empty_triggers() {
        let missing_name = r#"---
name: ""
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
---
echo x
"#;
        assert_eq!(
            Playbook::parse(missing_name).unwrap_err(),
            PlaybookParseError::InvalidName
        );

        let bad_slug = r#"---
name: "not a slug"
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
---
echo x
"#;
        assert_eq!(
            Playbook::parse(bad_slug).unwrap_err(),
            PlaybookParseError::InvalidName
        );

        let no_triggers = r#"---
name: noop
runner: shell
on: []
---
echo x
"#;
        assert_eq!(
            Playbook::parse(no_triggers).unwrap_err(),
            PlaybookParseError::NoTriggers
        );
    }

    #[test]
    fn rejects_zero_max_attempts() {
        let markdown = r#"---
name: noop
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
max_attempts: 0
---
echo x
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::InvalidMaxAttempts
        );
    }

    #[test]
    fn rejects_empty_trigger_fields() {
        let markdown = r#"---
name: noop
runner: shell
on:
  - source: jira
    jql: "  "
---
echo x
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::EmptyField {
                field: "on.jira.jql"
            }
        );
    }

    #[test]
    fn rejects_bad_environment_syntax_in_trigger_fields() {
        let jira = r#"---
name: implement
runner: shell
on:
  - source: jira
    jql: "${UNCLOSED"
---
echo x
"#;
        assert_eq!(
            Playbook::parse(jira).unwrap_err(),
            PlaybookParseError::Env(EnvError::Unclosed)
        );

        let gitlab = r#"---
name: maintain
runner: shell
on:
  - source: gitlab.mr
    group: "${1BAD}"
    state: opened
---
echo x
"#;
        assert_eq!(
            Playbook::parse(gitlab).unwrap_err(),
            PlaybookParseError::Env(EnvError::InvalidName {
                name: "1BAD".to_owned()
            })
        );
    }

    #[test]
    fn rejects_bad_environment_syntax_in_workspace_template() {
        let markdown = r#"---
name: deploy
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
workspace_template: "${UNCLOSED"
---
echo deploy
"#;
        assert_eq!(
            Playbook::parse(markdown).unwrap_err(),
            PlaybookParseError::Env(EnvError::Unclosed)
        );
    }

    #[test]
    fn resolves_environment_references() {
        let markdown = r#"---
name: implement
runner: shell
on:
  - source: jira
    jql: "$JQL"
  - source: gitlab.mr
    group: "${GROUP:-my-org/backend}"
    state: opened
workspace_template: "$RUCHE_WORKSPACE/implement"
---
echo deploy
"#;
        let playbook = Playbook::parse(markdown).unwrap();
        let resolved = playbook
            .resolve_env(|name| match name {
                "JQL" => Some("project = SAM".to_owned()),
                "RUCHE_WORKSPACE" => Some("/srv/runs".to_owned()),
                _ => None,
            })
            .unwrap();

        match &resolved.triggers()[0] {
            TriggerSpec::Jira { jql } => assert_eq!(jql, "project = SAM"),
            other => panic!("unexpected trigger: {other:?}"),
        }
        match &resolved.triggers()[1] {
            TriggerSpec::GitlabMr { group, .. } => assert_eq!(group, "my-org/backend"),
            other => panic!("unexpected trigger: {other:?}"),
        }
        assert_eq!(resolved.workspace_template(), Some("/srv/runs/implement"));
        assert_eq!(
            playbook.workspace_template(),
            Some("$RUCHE_WORKSPACE/implement")
        );
    }

    #[test]
    fn reports_a_missing_environment_variable() {
        let markdown = r#"---
name: implement
runner: shell
on:
  - source: jira
    jql: "$JQL"
---
echo x
"#;
        let playbook = Playbook::parse(markdown).unwrap();
        assert_eq!(
            playbook.resolve_env(|_| None).unwrap_err(),
            PlaybookParseError::Env(EnvError::MissingVariable {
                name: "JQL".to_owned()
            })
        );
    }

    #[test]
    fn rejects_a_resolved_field_that_is_empty_or_a_template() {
        let markdown = r#"---
name: implement
runner: shell
on:
  - source: jira
    jql: "$JQL"
workspace_template: "$RUCHE_WORKSPACE"
---
echo x
"#;
        let playbook = Playbook::parse(markdown).unwrap();

        assert_eq!(
            playbook
                .resolve_env(|name| match name {
                    "JQL" => Some("  ".to_owned()),
                    "RUCHE_WORKSPACE" => Some("/srv/runs".to_owned()),
                    _ => None,
                })
                .unwrap_err(),
            PlaybookParseError::EmptyField {
                field: "on.jira.jql"
            }
        );

        assert_eq!(
            playbook
                .resolve_env(|name| match name {
                    "JQL" => Some("project = SAM".to_owned()),
                    "RUCHE_WORKSPACE" => Some("{{persona}}".to_owned()),
                    _ => None,
                })
                .unwrap_err(),
            PlaybookParseError::TemplateForbidden {
                field: "workspace_template"
            }
        );
    }

    #[test]
    fn rejects_missing_and_unterminated_frontmatter() {
        assert_eq!(
            Playbook::parse("# no frontmatter").unwrap_err(),
            PlaybookParseError::MissingFrontmatter
        );

        let unterminated = "---\nname: noop\n\nbody\n";
        assert_eq!(
            Playbook::parse(unterminated).unwrap_err(),
            PlaybookParseError::UnterminatedFrontmatter
        );
    }

    #[test]
    fn rejects_unknown_frontmatter_fields() {
        let markdown = r#"---
name: noop
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
unknown_field: true
---
echo x
"#;
        assert!(matches!(
            Playbook::parse(markdown),
            Err(PlaybookParseError::Yaml(_))
        ));
    }

    #[test]
    fn parses_durations_at_parse_time() {
        let markdown = r#"---
name: timed
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
cooldown: 90s
timeout: 1h
---
echo x
"#;
        let playbook = parse(markdown);
        assert_eq!(playbook.cooldown().map(DurationSpec::as_secs), Some(90));
        assert_eq!(playbook.timeout().map(DurationSpec::as_secs), Some(3_600));
    }

    #[test]
    fn rejects_an_invalid_duration() {
        let markdown = r#"---
name: timed
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
cooldown: "5 parsecs"
---
echo x
"#;
        assert!(matches!(
            Playbook::parse(markdown),
            Err(PlaybookParseError::Yaml(_))
        ));
    }

    #[test]
    fn rejects_a_zero_timeout_or_lookback_window_but_allows_zero_cooldown() {
        let timeout = r#"---
name: timed
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
timeout: 0s
---
echo x
"#;
        assert_eq!(
            Playbook::parse(timeout).unwrap_err(),
            PlaybookParseError::ZeroDuration { field: "timeout" }
        );

        let lookback = r#"---
name: maintain
runner: shell
on:
  - source: gitlab.mr
    group: my-org/backend
    state: opened
    lookback_window: 0s
---
echo maintain
"#;
        assert_eq!(
            Playbook::parse(lookback).unwrap_err(),
            PlaybookParseError::ZeroDuration {
                field: "on.gitlab.mr.lookback_window"
            }
        );

        let cooldown = r#"---
name: timed
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
cooldown: 0s
---
echo x
"#;
        assert_eq!(
            Playbook::parse(cooldown)
                .unwrap()
                .cooldown()
                .map(DurationSpec::as_secs),
            Some(0)
        );
    }

    #[test]
    fn rejects_unknown_trigger_fields() {
        let markdown = r#"---
name: noop
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
    jql: "project = SAM"
---
echo x
"#;
        assert!(matches!(
            Playbook::parse(markdown),
            Err(PlaybookParseError::Yaml(_))
        ));
    }

    #[test]
    fn runner_keywords_round_trip() {
        assert_eq!(RunnerKind::parse("opencode"), Some(RunnerKind::Opencode));
        assert_eq!(RunnerKind::parse(" shell "), Some(RunnerKind::Shell));
        assert_eq!(RunnerKind::parse("docker"), None);
        for runner in [RunnerKind::Opencode, RunnerKind::Shell] {
            assert_eq!(RunnerKind::parse(runner.as_str()), Some(runner));
        }
    }

    #[test]
    fn accepts_five_and_six_field_cron_schedules() {
        for schedule in ["0 * * * *", "*/5 * * * *", "0 0 * * * *"] {
            let markdown = format!(
                r#"---
name: scheduled
runner: shell
on:
  - source: cron
    schedule: "{schedule}"
---
echo tick
"#
            );
            let playbook = parse(&markdown);
            assert_eq!(playbook.triggers()[0].source(), "cron");
        }
    }

    #[test]
    fn normalizes_five_field_cron_schedules_to_six_fields() {
        let markdown = r#"---
name: scheduled
runner: shell
on:
  - source: cron
    schedule: "*/5 * * * *"
---
echo tick
"#;
        let playbook = parse(markdown);
        match &playbook.triggers()[0] {
            TriggerSpec::Cron { schedule } => {
                assert_eq!(schedule, "0 */5 * * * *");
                assert!(cron::Schedule::from_str(schedule).is_ok());
            }
            other => panic!("unexpected trigger: {other:?}"),
        }
    }

    #[test]
    fn keeps_six_and_seven_field_cron_schedules_unchanged() {
        for schedule in ["0 0 * * * *", "0 0 12 * * * 2027"] {
            let markdown = format!(
                r#"---
name: scheduled
runner: shell
on:
  - source: cron
    schedule: "{schedule}"
---
echo tick
"#
            );
            let playbook = parse(&markdown);
            match &playbook.triggers()[0] {
                TriggerSpec::Cron { schedule: stored } => {
                    assert_eq!(stored, schedule);
                    assert!(cron::Schedule::from_str(stored).is_ok());
                }
                other => panic!("unexpected trigger: {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_an_invalid_cron_schedule() {
        let markdown = r#"---
name: scheduled
runner: shell
on:
  - source: cron
    schedule: "not a cron"
---
echo tick
"#;
        match Playbook::parse(markdown).unwrap_err() {
            PlaybookParseError::InvalidCron { schedule, .. } => {
                assert_eq!(schedule, "not a cron");
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    fn find_property<'a>(
        value: &'a serde_json::Value,
        property: &str,
    ) -> Option<&'a serde_json::Value> {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(found) = map
                    .get("properties")
                    .and_then(serde_json::Value::as_object)
                    .and_then(|properties| properties.get(property))
                {
                    return Some(found);
                }
                map.values()
                    .find_map(|value| find_property(value, property))
            }
            serde_json::Value::Array(values) => values
                .iter()
                .find_map(|value| find_property(value, property)),
            _ => None,
        }
    }

    #[test]
    fn schema_is_json_serializable() {
        let schema = Playbook::json_schema();
        let json = serde_json::to_value(schema).unwrap();
        assert!(json.get("properties").is_some());
        assert!(json["properties"].get("on").is_some());
        assert!(json["properties"].get("max_attempts").is_some());
        let labels = find_property(&json, "labels").expect("schema must expose the label filter");
        assert_eq!(labels["type"], "array");
        assert!(
            labels["description"]
                .as_str()
                .is_some_and(|description| description.contains("case-insensitively"))
        );
        let session_reuse =
            find_property(&json, "session_reuse").expect("schema must expose session_reuse");
        assert_eq!(session_reuse["type"], "boolean");
        assert_eq!(session_reuse["default"], false);
    }
}

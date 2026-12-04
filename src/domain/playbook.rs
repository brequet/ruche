//! Playbooks: Markdown with YAML frontmatter, parsed into a valid value.
//!
//! Parsing is the only constructor. The invariants a Playbook must satisfy are
//! checked here, so an invalid Playbook cannot exist in memory.

use schemars::JsonSchema;
use schemars::schema::RootSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::duration::DurationSpec;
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
#[serde(tag = "source")]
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
        /// Typed predicates that must all hold.
        #[serde(default)]
        conditions: Vec<GitlabMrCondition>,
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

    fn from_frontmatter(raw: Frontmatter, body: &str) -> Result<Self, PlaybookParseError> {
        if !is_slug(&raw.name) {
            return Err(PlaybookParseError::InvalidName);
        }
        if raw.on.is_empty() {
            return Err(PlaybookParseError::NoTriggers);
        }
        if raw.max_attempts < 1 {
            return Err(PlaybookParseError::InvalidMaxAttempts);
        }
        for trigger in &raw.on {
            trigger.validate()?;
        }
        raw.hooks.validate()?;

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
    fn validate(&self) -> Result<(), PlaybookParseError> {
        match self {
            Self::Jira { jql } => ensure_non_empty("on.jira.jql", jql),
            Self::GitlabMr {
                group,
                state,
                lookback_window,
                ..
            } => {
                ensure_non_empty("on.gitlab.mr.group", group)?;
                if *state == GitlabMrState::Merged && lookback_window.is_none() {
                    return Err(PlaybookParseError::MissingLookbackWindow);
                }
                Ok(())
            }
            Self::Cron { schedule } => ensure_non_empty("on.cron.schedule", schedule),
        }
    }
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
    /// A merged merge request trigger omitted its lookback window.
    #[error("`on.gitlab.mr` with `state: merged` requires a `lookback_window`")]
    MissingLookbackWindow,
    /// A required string was empty.
    #[error("`{field}` must not be empty")]
    EmptyField {
        /// The offending field path.
        field: &'static str,
    },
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
workspace_template: "{{persona}}"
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
                assert_eq!(lookback_window.map(DurationSpec::as_secs), Some(7_200));
            }
            other => panic!("unexpected trigger: {other:?}"),
        }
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
    fn schema_is_json_serializable() {
        let schema = Playbook::json_schema();
        let json = serde_json::to_value(schema).unwrap();
        assert!(json.get("properties").is_some());
        assert!(json["properties"].get("on").is_some());
        assert!(json["properties"].get("max_attempts").is_some());
    }
}

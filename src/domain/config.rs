//! `config.yaml`: identity, sources, repositories and global limits.
//!
//! Like Playbooks, configuration is parsed into a value that cannot be
//! invalid. Secrets are referenced with `$NAME` or `${NAME:-default}` and
//! resolved by the caller, never by the domain.

use schemars::JsonSchema;
use schemars::schema::RootSchema;
use serde::Deserialize;
use thiserror::Error;

use super::duration::DurationSpec;
use super::env::{self, EnvError};

/// Default number of Runs allowed at once.
const DEFAULT_MAX_CONCURRENT_RUNS: u32 = 1;
/// Default number of Runs allowed for one resource.
const DEFAULT_MAX_RUNS_PER_RESOURCE: u32 = 10;
/// Default shell interpreter for `runner: shell`.
const DEFAULT_SHELL: &str = "sh";
/// Default runner timeout for an agent Harness.
const DEFAULT_OPENCODE_TIMEOUT_SECS: u64 = 60 * 60;
/// Default runner timeout for a shell script.
const DEFAULT_SHELL_TIMEOUT_SECS: u64 = 5 * 60;

/// A validated `config.yaml`.
#[derive(Clone)]
pub struct Config {
    file: ConfigFile,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Config")
            .field("persona", &self.file.identity.persona)
            .field("repos", &self.file.repos.len())
            .field("limits", &self.file.limits)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// Parse and validate a configuration document.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigParseError`] when the YAML is malformed, when a required
    /// value is empty, or when an environment reference is badly formed.
    pub fn parse(yaml: &str) -> Result<Self, ConfigParseError> {
        let file: ConfigFile = serde_yaml::from_str(yaml)?;
        validate(&file)?;
        Ok(Self { file })
    }

    /// The JSON Schema of the configuration accepted by [`Config::parse`].
    pub fn json_schema() -> RootSchema {
        schemars::schema_for!(ConfigFile)
    }

    /// The configured identity.
    pub fn identity(&self) -> &Identity {
        &self.file.identity
    }

    /// The configured sources.
    pub fn sources(&self) -> &Sources {
        &self.file.sources
    }

    /// The configured repositories.
    pub fn repos(&self) -> &[RepoEntry] {
        &self.file.repos
    }

    /// The global limits.
    pub fn limits(&self) -> &Limits {
        &self.file.limits
    }

    /// The optional Harness configuration.
    pub fn harness(&self) -> &HarnessConfig {
        &self.file.harness
    }

    /// Resolve every environment reference using `lookup`.
    ///
    /// The result is validated again, so a resolution that empties a required
    /// field is rejected.
    pub fn resolve_env<F>(&self, lookup: F) -> Result<Self, ConfigParseError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut file = self.file.clone();
        file.identity.persona = env::resolve(&file.identity.persona, &lookup)?;
        if let Some(service_username) = &file.identity.service_username {
            file.identity.service_username = Some(env::resolve(service_username, &lookup)?);
        }
        for author in &mut file.identity.ignored_authors {
            *author = env::resolve(author, &lookup)?;
        }
        file.limits.default_shell = env::resolve(&file.limits.default_shell, &lookup)?;
        for source in [&mut file.sources.jira, &mut file.sources.gitlab]
            .into_iter()
            .flatten()
        {
            source.url = env::resolve(&source.url, &lookup)?;
            source.token = env::resolve(&source.token, &lookup)?;
            if let Some(email) = &source.email {
                source.email = Some(env::resolve(email, &lookup)?);
            }
        }
        for repo in &mut file.repos {
            repo.path = env::resolve(&repo.path, &lookup)?;
        }
        if let Some(model) = &file.harness.model {
            file.harness.model = Some(env::resolve(model, &lookup)?);
        }
        if let Some(agent) = &file.harness.agent {
            file.harness.agent = Some(env::resolve(agent, &lookup)?);
        }
        validate(&file)?;
        Ok(Self { file })
    }
}

/// The agent identity Ruche presents to sources.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    /// Name the agent uses, and the default `match_persona` comparison.
    persona: String,
    #[serde(default)]
    ignored_authors: Vec<String>,
    #[serde(default)]
    service_username: Option<String>,
}

impl Identity {
    /// The configured persona.
    pub fn persona(&self) -> &str {
        &self.persona
    }

    /// Authors whose resources are never acted on.
    pub fn ignored_authors(&self) -> &[String] {
        &self.ignored_authors
    }

    /// Optional service account identifier, matched case-insensitively against
    /// the author values a Source exposes.
    ///
    /// Jira Cloud does not expose the account login in issue or comment
    /// authors; configure this with the account's `accountId` or `displayName`
    /// instead, which are the values Ruche can observe.
    pub fn service_username(&self) -> Option<&str> {
        self.service_username.as_deref()
    }

    /// Whether `author` is one of the configured ignored authors.
    ///
    /// The comparison is case-insensitive and ignores surrounding whitespace,
    /// so Jira account ids, Jira names, GitLab usernames and configuration all
    /// agree on what an author is.
    pub fn is_ignored_author(&self, author: &str) -> bool {
        let author = author.trim();
        !author.is_empty()
            && self
                .ignored_authors
                .iter()
                .any(|ignored| eq_ignore_case(ignored, author))
    }

    /// Whether `body` begins, after leading whitespace, with `[<persona>]`.
    pub fn is_persona_prefixed(&self, body: &str) -> bool {
        let persona = self.persona.trim();
        if persona.is_empty() {
            return false;
        }
        let prefix = format!("[{}]", persona.to_lowercase());
        body.trim_start().to_lowercase().starts_with(&prefix)
    }

    /// Whether `title` contains `[<persona>]`, anywhere and in any case.
    pub fn title_has_persona(&self, title: &str) -> bool {
        let persona = self.persona.trim();
        if persona.is_empty() {
            return false;
        }
        title
            .to_lowercase()
            .contains(&format!("[{}]", persona.to_lowercase()))
    }

    /// Whether `username` is the persona or the configured service account.
    pub fn is_self_author(&self, username: &str) -> bool {
        let username = username.trim();
        !username.is_empty()
            && (eq_ignore_case(&self.persona, username)
                || self
                    .service_username
                    .as_deref()
                    .is_some_and(|service| eq_ignore_case(service, username)))
    }
}

/// Compare two identity values without caring about case or outer whitespace.
fn eq_ignore_case(left: &str, right: &str) -> bool {
    left.trim().to_lowercase() == right.trim().to_lowercase()
}

/// Per-source connection settings.
#[derive(Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Sources {
    #[serde(default)]
    jira: Option<SourceConnection>,
    #[serde(default)]
    gitlab: Option<SourceConnection>,
}

impl Sources {
    /// The Jira connection, when configured.
    pub fn jira(&self) -> Option<&SourceConnection> {
        self.jira.as_ref()
    }

    /// The GitLab connection, when configured.
    pub fn gitlab(&self) -> Option<&SourceConnection> {
        self.gitlab.as_ref()
    }
}

/// Connection settings for one source.
#[derive(Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceConnection {
    url: String,
    token: String,
    #[serde(default)]
    email: Option<String>,
    poll_interval: DurationSpec,
}

impl SourceConnection {
    /// The base URL, possibly an environment reference.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The token, possibly an environment reference. Never log this value.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The account email for HTTP Basic authentication, when configured.
    ///
    /// Jira Cloud authenticates with `email:api_token`; keeping the email in
    /// its own field avoids overloading `token` and keeps the secret alone in
    /// the token reference.
    pub fn email(&self) -> Option<&str> {
        self.email.as_deref()
    }

    /// How often the source is polled.
    pub const fn poll_interval(&self) -> DurationSpec {
        self.poll_interval
    }
}

/// One local repository the agent may work in.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RepoEntry {
    name: String,
    path: String,
    #[serde(default)]
    description: String,
}

impl RepoEntry {
    /// The repository name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The path, possibly an environment reference.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// A short description shown to the agent.
    pub fn description(&self) -> &str {
        &self.description
    }
}

/// Optional Harness settings written to a workspace-local `opencode.json`.
///
/// Any of `model`, `agent` or `permission` marks the section as configured;
/// Ruche then writes `opencode.json` into the Run's Workspace only when the
/// template did not already provide one. An existing file always wins.
/// `standalone` is not written to `opencode.json`: it selects whether the
/// Harness command runs with `--standalone`, isolated from any shared
/// background process.
#[derive(Debug, Clone, PartialEq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HarnessConfig {
    /// Default OpenCode model in `provider/model` form.
    #[serde(default)]
    model: Option<String>,
    /// Default primary agent name.
    #[serde(default)]
    agent: Option<String>,
    /// Permission profile passed to OpenCode.
    #[serde(default)]
    permission: Option<serde_json::Value>,
    /// Daemon environment variables copied into Harness runs in addition to
    /// platform essentials.
    #[serde(default)]
    env_passthrough: Vec<String>,
    /// Run OpenCode with `--standalone`, isolated from a shared background
    /// process.
    #[serde(default = "default_standalone")]
    #[schemars(default = "default_standalone")]
    standalone: bool,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            model: None,
            agent: None,
            permission: None,
            env_passthrough: Vec::new(),
            standalone: default_standalone(),
        }
    }
}

impl HarnessConfig {
    /// The configured model, when set.
    pub fn model(&self) -> Option<&str> {
        self.model.as_deref()
    }

    /// The configured agent, when set.
    pub fn agent(&self) -> Option<&str> {
        self.agent.as_deref()
    }

    /// The configured permission profile, when set.
    pub fn permission(&self) -> Option<&serde_json::Value> {
        self.permission.as_ref()
    }

    /// Environment variables explicitly allowlisted for Harness runs.
    pub fn env_passthrough(&self) -> &[String] {
        &self.env_passthrough
    }

    /// Whether the Harness command runs with `--standalone`.
    pub fn standalone(&self) -> bool {
        self.standalone
    }

    /// Whether any OpenCode setting is present, so `opencode.json` is needed.
    pub fn has_overrides(&self) -> bool {
        self.model.is_some() || self.agent.is_some() || self.permission.is_some()
    }
}

/// Global limits applied to every Playbook.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// Runs executed at once. v1 owns a single execution slot, so this must
    /// be `1`; any other value is rejected instead of silently ignored.
    #[serde(default = "default_max_concurrent_runs")]
    #[schemars(schema_with = "max_concurrent_runs_schema")]
    max_concurrent_runs: u32,
    #[serde(default = "default_max_runs_per_resource")]
    max_runs_per_resource: u32,
    #[serde(default = "default_shell")]
    default_shell: String,
    #[serde(default = "default_timeout_opencode")]
    default_timeout_opencode: DurationSpec,
    #[serde(default = "default_timeout_shell")]
    default_timeout_shell: DurationSpec,
    /// Daemon environment variables copied into shell hooks and `runner: shell`
    /// bodies in addition to platform essentials.
    #[serde(default)]
    env_passthrough: Vec<String>,
}

impl Limits {
    /// How many Runs may execute at once.
    pub const fn max_concurrent_runs(&self) -> u32 {
        self.max_concurrent_runs
    }

    /// How many Runs one resource may consume.
    pub const fn max_runs_per_resource(&self) -> u32 {
        self.max_runs_per_resource
    }

    /// The default shell interpreter.
    pub fn default_shell(&self) -> &str {
        &self.default_shell
    }

    /// The default timeout for an agent Harness.
    pub const fn default_timeout_opencode(&self) -> DurationSpec {
        self.default_timeout_opencode
    }

    /// The default timeout for a shell script.
    pub const fn default_timeout_shell(&self) -> DurationSpec {
        self.default_timeout_shell
    }

    /// Environment variables explicitly allowlisted for shell steps.
    pub fn env_passthrough(&self) -> &[String] {
        &self.env_passthrough
    }
}

/// The configuration document as it appears on disk.
#[derive(Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(title = "Config")]
struct ConfigFile {
    identity: Identity,
    #[serde(default)]
    sources: Sources,
    #[serde(default)]
    repos: Vec<RepoEntry>,
    #[serde(default)]
    limits: Limits,
    #[serde(default)]
    harness: HarnessConfig,
}

fn validate(file: &ConfigFile) -> Result<(), ConfigParseError> {
    ensure_non_empty("identity.persona", &file.identity.persona)?;
    env::validate(&file.identity.persona)?;
    if let Some(service_username) = &file.identity.service_username {
        ensure_non_empty("identity.service_username", service_username)?;
        env::validate(service_username)?;
    }
    for author in &file.identity.ignored_authors {
        ensure_non_empty("identity.ignored_authors", author)?;
        env::validate(author)?;
    }
    if let Some(jira) = &file.sources.jira {
        validate_source("sources.jira", "sources.jira.poll_interval", jira)?;
    }
    if let Some(gitlab) = &file.sources.gitlab {
        validate_source("sources.gitlab", "sources.gitlab.poll_interval", gitlab)?;
    }
    for repo in &file.repos {
        ensure_non_empty("repos.name", &repo.name)?;
        ensure_non_empty("repos.path", &repo.path)?;
        env::validate(&repo.path)?;
    }
    if file.limits.max_concurrent_runs != 1 {
        return Err(ConfigParseError::InvalidConcurrency);
    }
    if file.limits.max_runs_per_resource < 1 {
        return Err(ConfigParseError::InvalidResourceBudget);
    }
    ensure_non_empty("limits.default_shell", &file.limits.default_shell)?;
    env::validate(&file.limits.default_shell)?;
    validate_env_passthrough("limits.env_passthrough", &file.limits.env_passthrough)?;
    validate_harness(&file.harness)?;
    Ok(())
}

fn validate_harness(harness: &HarnessConfig) -> Result<(), ConfigParseError> {
    if let Some(model) = &harness.model {
        ensure_non_empty("harness.model", model)?;
        env::validate(model)?;
    }
    if let Some(agent) = &harness.agent {
        ensure_non_empty("harness.agent", agent)?;
        env::validate(agent)?;
    }
    if let Some(permission) = &harness.permission {
        match permission {
            serde_json::Value::String(action) => {
                ensure_non_empty("harness.permission", action)?;
            }
            serde_json::Value::Object(_) | serde_json::Value::Array(_) => {}
            _ => return Err(ConfigParseError::InvalidPermission),
        }
    }
    validate_env_passthrough("harness.env_passthrough", &harness.env_passthrough)?;
    Ok(())
}

fn validate_env_passthrough(field: &'static str, names: &[String]) -> Result<(), ConfigParseError> {
    for name in names {
        if !env::is_valid_name(name) {
            return Err(ConfigParseError::InvalidEnvName {
                field,
                name: name.clone(),
            });
        }
    }
    Ok(())
}

fn validate_source(
    field: &'static str,
    poll_field: &'static str,
    source: &SourceConnection,
) -> Result<(), ConfigParseError> {
    ensure_non_empty(field, &source.url)?;
    ensure_non_empty(field, &source.token)?;
    env::validate(&source.url)?;
    env::validate(&source.token)?;
    if let Some(email) = &source.email {
        ensure_non_empty("sources.email", email)?;
        env::validate(email)?;
    }
    if source.poll_interval.as_secs() == 0 {
        return Err(ConfigParseError::ZeroDuration { field: poll_field });
    }
    Ok(())
}

fn ensure_non_empty(field: &'static str, value: &str) -> Result<(), ConfigParseError> {
    if value.trim().is_empty() {
        return Err(ConfigParseError::EmptyField { field });
    }
    Ok(())
}

fn default_max_concurrent_runs() -> u32 {
    DEFAULT_MAX_CONCURRENT_RUNS
}

fn default_max_runs_per_resource() -> u32 {
    DEFAULT_MAX_RUNS_PER_RESOURCE
}

fn default_shell() -> String {
    DEFAULT_SHELL.to_owned()
}

fn default_standalone() -> bool {
    true
}

fn default_timeout_opencode() -> DurationSpec {
    DurationSpec::from_secs(DEFAULT_OPENCODE_TIMEOUT_SECS)
}

fn default_timeout_shell() -> DurationSpec {
    DurationSpec::from_secs(DEFAULT_SHELL_TIMEOUT_SECS)
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_concurrent_runs: default_max_concurrent_runs(),
            max_runs_per_resource: default_max_runs_per_resource(),
            default_shell: default_shell(),
            default_timeout_opencode: default_timeout_opencode(),
            default_timeout_shell: default_timeout_shell(),
            env_passthrough: Vec::new(),
        }
    }
}

/// The schema of the single execution slot: exactly `1`, with the v1 reason.
fn max_concurrent_runs_schema(
    _: &mut schemars::r#gen::SchemaGenerator,
) -> schemars::schema::Schema {
    use schemars::schema::{InstanceType, Metadata, NumberValidation, Schema, SchemaObject};

    Schema::Object(SchemaObject {
        metadata: Some(Box::new(Metadata {
            description: Some(
                "Runs executed at once. v1 executes one Run at a time, so this must be 1."
                    .to_owned(),
            ),
            default: Some(serde_json::json!(1)),
            ..Metadata::default()
        })),
        instance_type: Some(InstanceType::Integer.into()),
        number: Some(Box::new(NumberValidation {
            minimum: Some(1.0),
            maximum: Some(1.0),
            ..NumberValidation::default()
        })),
        ..SchemaObject::default()
    })
}

/// Why a configuration document was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigParseError {
    /// The document is not valid YAML for the configuration schema.
    #[error("invalid configuration: {0}")]
    Yaml(String),
    /// A required field was empty.
    #[error("`{field}` must not be empty")]
    EmptyField {
        /// The offending field path.
        field: &'static str,
    },
    /// `max_concurrent_runs` was not the single slot v1 supports.
    #[error("v1 executes one Run at a time; `limits.max_concurrent_runs` must be 1")]
    InvalidConcurrency,
    /// `max_runs_per_resource` was zero.
    #[error("`limits.max_runs_per_resource` must be at least 1")]
    InvalidResourceBudget,
    /// A poll interval was zero.
    #[error("`{field}` must be greater than `0s`")]
    ZeroDuration {
        /// The offending field path.
        field: &'static str,
    },
    /// An environment passthrough entry was not a valid variable name.
    #[error("`{field}` contains an invalid environment variable name `{name}`")]
    InvalidEnvName {
        /// The offending field path.
        field: &'static str,
        /// The rejected name.
        name: String,
    },
    /// The Harness permission profile was not a string, object or rule list.
    #[error("`harness.permission` must be an action string, an object or a rule list")]
    InvalidPermission,
    /// An environment reference was malformed.
    #[error(transparent)]
    Env(#[from] EnvError),
}

impl From<serde_yaml::Error> for ConfigParseError {
    fn from(error: serde_yaml::Error) -> Self {
        Self::Yaml(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    const CONFIG: &str = r#"identity:
  persona: ruche-bot
  ignored_authors:
    - dependabot
  service_username: ruche-service
sources:
  jira:
    url: $JIRA_URL
    token: ${JIRA_TOKEN}
    email: $JIRA_EMAIL
    poll_interval: 60s
  gitlab:
    url: https://gitlab.example.com
    token: $GITLAB_TOKEN
    poll_interval: 30s
repos:
  - name: backend
    path: /srv/backend
    description: The backend service
limits:
  max_concurrent_runs: 1
  max_runs_per_resource: 5
  default_shell: bash
  default_timeout_opencode: 1h
  default_timeout_shell: 5m
"#;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let table: BTreeMap<String, String> = pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        move |name: &str| table.get(name).cloned()
    }

    #[test]
    fn parses_a_full_configuration() {
        let config = Config::parse(CONFIG).unwrap();
        assert_eq!(config.identity().persona(), "ruche-bot");
        assert_eq!(
            config.identity().ignored_authors(),
            ["dependabot"].map(str::to_owned)
        );
        assert_eq!(config.identity().service_username(), Some("ruche-service"));

        let jira = config.sources().jira().unwrap();
        assert_eq!(jira.url(), "$JIRA_URL");
        assert_eq!(jira.token(), "${JIRA_TOKEN}");
        assert_eq!(jira.email(), Some("$JIRA_EMAIL"));
        assert_eq!(jira.poll_interval().as_secs(), 60);

        let gitlab = config.sources().gitlab().unwrap();
        assert_eq!(gitlab.poll_interval().as_secs(), 30);

        assert_eq!(config.repos().len(), 1);
        assert_eq!(config.repos()[0].name(), "backend");
        assert_eq!(config.repos()[0].path(), "/srv/backend");
        assert_eq!(config.repos()[0].description(), "The backend service");

        assert_eq!(config.limits().max_concurrent_runs(), 1);
        assert_eq!(config.limits().max_runs_per_resource(), 5);
        assert_eq!(config.limits().default_shell(), "bash");
        assert_eq!(config.limits().default_timeout_opencode().as_secs(), 3_600);
        assert_eq!(config.limits().default_timeout_shell().as_secs(), 300);
    }

    #[test]
    fn applies_documented_defaults() {
        let config = Config::parse("identity:\n  persona: bot\n").unwrap();
        assert!(config.sources().jira().is_none());
        assert!(config.sources().gitlab().is_none());
        assert!(config.repos().is_empty());
        assert_eq!(config.limits().max_concurrent_runs(), 1);
        assert_eq!(config.limits().max_runs_per_resource(), 10);
        assert_eq!(config.limits().default_shell(), "sh");
        assert_eq!(config.limits().default_timeout_opencode().as_secs(), 3_600);
        assert_eq!(config.limits().default_timeout_shell().as_secs(), 300);
        assert!(config.limits().env_passthrough().is_empty());
        assert_eq!(config.harness(), &HarnessConfig::default());
        assert_eq!(config.harness().model(), None);
        assert_eq!(config.harness().agent(), None);
        assert_eq!(config.harness().permission(), None);
        assert!(config.harness().env_passthrough().is_empty());
        assert!(config.harness().standalone());
        assert!(!config.harness().has_overrides());
    }

    #[test]
    fn parses_harness_settings_and_shell_passthrough() {
        let yaml = r#"identity:
  persona: bot
harness:
  model: anthropic/claude-sonnet-4-5
  agent: build
  permission:
    edit: deny
    bash: ask
  env_passthrough:
    - ANTHROPIC_API_KEY
    - OPENCODE_CONFIG
limits:
  env_passthrough:
    - GIT_SSH_COMMAND
"#;
        let config = Config::parse(yaml).unwrap();
        let harness = config.harness();
        assert_eq!(harness.model(), Some("anthropic/claude-sonnet-4-5"));
        assert_eq!(harness.agent(), Some("build"));
        assert_eq!(
            harness.permission(),
            Some(&serde_json::json!({"edit": "deny", "bash": "ask"}))
        );
        assert_eq!(
            harness.env_passthrough(),
            ["ANTHROPIC_API_KEY", "OPENCODE_CONFIG"]
        );
        assert!(harness.has_overrides());
        assert_eq!(config.limits().env_passthrough(), ["GIT_SSH_COMMAND"]);
    }

    #[test]
    fn parses_a_harness_rule_list_permission_and_string_action() {
        let rules = r#"identity:
  persona: bot
harness:
  permission:
    - action: edit
      resource: "*"
      effect: deny
"#;
        let config = Config::parse(rules).unwrap();
        assert!(config.harness().permission().unwrap().is_array());

        let action = "identity:\n  persona: bot\nharness:\n  permission: allow\n";
        let config = Config::parse(action).unwrap();
        assert_eq!(
            config.harness().permission(),
            Some(&serde_json::json!("allow"))
        );
    }

    #[test]
    fn parses_the_standalone_harness_setting() {
        let default = Config::parse("identity:\n  persona: bot\n").unwrap();
        assert!(default.harness().standalone());
        assert!(!default.harness().has_overrides());

        let disabled =
            Config::parse("identity:\n  persona: bot\nharness:\n  standalone: false\n").unwrap();
        assert!(!disabled.harness().standalone());
        assert!(!disabled.harness().has_overrides());

        let enabled =
            Config::parse("identity:\n  persona: bot\nharness:\n  standalone: true\n").unwrap();
        assert!(enabled.harness().standalone());
    }

    #[test]
    fn validates_and_resolves_harness_model_and_agent_environment_references() {
        let yaml = r#"identity:
  persona: bot
harness:
  model: $HARNESS_MODEL
  agent: ${HARNESS_AGENT:-build}
"#;
        let config = Config::parse(yaml).unwrap();
        assert_eq!(config.harness().model(), Some("$HARNESS_MODEL"));
        assert_eq!(config.harness().agent(), Some("${HARNESS_AGENT:-build}"));

        let resolved = config
            .resolve_env(lookup(&[("HARNESS_MODEL", "anthropic/claude-sonnet-4-5")]))
            .unwrap();
        assert_eq!(
            resolved.harness().model(),
            Some("anthropic/claude-sonnet-4-5")
        );
        assert_eq!(resolved.harness().agent(), Some("build"));

        let explicit = config
            .resolve_env(lookup(&[
                ("HARNESS_MODEL", "opencode/test"),
                ("HARNESS_AGENT", "plan"),
            ]))
            .unwrap();
        assert_eq!(explicit.harness().model(), Some("opencode/test"));
        assert_eq!(explicit.harness().agent(), Some("plan"));
    }

    #[test]
    fn rejects_invalid_harness_environment_references() {
        for field in ["model", "agent"] {
            let malformed =
                format!("identity:\n  persona: bot\nharness:\n  {field}: \"${{UNCLOSED\"\n");
            assert_eq!(
                Config::parse(&malformed).unwrap_err(),
                ConfigParseError::Env(EnvError::Unclosed),
                "{field}"
            );

            let missing = Config::parse(&format!(
                "identity:\n  persona: bot\nharness:\n  {field}: $MISSING\n"
            ))
            .unwrap();
            assert_eq!(
                missing.resolve_env(lookup(&[])).unwrap_err(),
                ConfigParseError::Env(EnvError::MissingVariable {
                    name: "MISSING".to_owned()
                }),
                "{field}"
            );

            let whitespace = Config::parse(&format!(
                "identity:\n  persona: bot\nharness:\n  {field}: $VALUE\n"
            ))
            .unwrap();
            assert_eq!(
                whitespace
                    .resolve_env(lookup(&[("VALUE", "   ")]))
                    .unwrap_err(),
                ConfigParseError::EmptyField {
                    field: if field == "model" {
                        "harness.model"
                    } else {
                        "harness.agent"
                    }
                },
                "{field}"
            );

            let resolved_malformed = Config::parse(&format!(
                "identity:\n  persona: bot\nharness:\n  {field}: $VALUE\n"
            ))
            .unwrap();
            assert_eq!(
                resolved_malformed
                    .resolve_env(lookup(&[("VALUE", "${UNCLOSED")]))
                    .unwrap_err(),
                ConfigParseError::Env(EnvError::Unclosed),
                "{field}"
            );
        }
    }

    #[test]
    fn rejects_invalid_harness_fields() {
        let cases = [
            (
                "identity:\n  persona: bot\nharness:\n  model: \"  \"\n",
                ConfigParseError::EmptyField {
                    field: "harness.model",
                },
            ),
            (
                "identity:\n  persona: bot\nharness:\n  agent: \"\"\n",
                ConfigParseError::EmptyField {
                    field: "harness.agent",
                },
            ),
            (
                "identity:\n  persona: bot\nharness:\n  permission: \"  \"\n",
                ConfigParseError::EmptyField {
                    field: "harness.permission",
                },
            ),
            (
                "identity:\n  persona: bot\nharness:\n  permission: true\n",
                ConfigParseError::InvalidPermission,
            ),
            (
                "identity:\n  persona: bot\nharness:\n  env_passthrough:\n    - BAD-NAME\n",
                ConfigParseError::InvalidEnvName {
                    field: "harness.env_passthrough",
                    name: "BAD-NAME".to_owned(),
                },
            ),
            (
                "identity:\n  persona: bot\nharness:\n  env_passthrough:\n    - \"\"\n",
                ConfigParseError::InvalidEnvName {
                    field: "harness.env_passthrough",
                    name: String::new(),
                },
            ),
            (
                "identity:\n  persona: bot\nlimits:\n  env_passthrough:\n    - 1BAD\n",
                ConfigParseError::InvalidEnvName {
                    field: "limits.env_passthrough",
                    name: "1BAD".to_owned(),
                },
            ),
        ];
        for (yaml, expected) in cases {
            assert_eq!(Config::parse(yaml).unwrap_err(), expected, "{yaml}");
        }
    }

    #[test]
    fn rejects_unknown_fields_under_harness() {
        let yaml = "identity:\n  persona: bot\nharness:\n  model: m\n  extra: true\n";
        assert!(matches!(
            Config::parse(yaml),
            Err(ConfigParseError::Yaml(_))
        ));
    }

    #[test]
    fn harness_is_optional_and_defaults_to_empty() {
        let config = Config::parse("identity:\n  persona: bot\nharness: {}\n").unwrap();
        assert_eq!(config.harness(), &HarnessConfig::default());
    }

    #[test]
    fn resolves_environment_references() {
        let config = Config::parse(CONFIG).unwrap();
        let resolved = config
            .resolve_env(lookup(&[
                ("JIRA_URL", "https://jira.example.com"),
                ("JIRA_TOKEN", "jira-token"),
                ("JIRA_EMAIL", "bot@example.test"),
                ("GITLAB_TOKEN", "gitlab-token"),
            ]))
            .unwrap();

        assert_eq!(
            resolved.sources().jira().unwrap().url(),
            "https://jira.example.com"
        );
        assert_eq!(resolved.sources().jira().unwrap().token(), "jira-token");
        assert_eq!(
            resolved.sources().jira().unwrap().email(),
            Some("bot@example.test")
        );
        assert_eq!(resolved.sources().gitlab().unwrap().token(), "gitlab-token");
    }

    #[test]
    fn uses_environment_fallbacks() {
        let yaml = r#"identity:
  persona: bot
sources:
  gitlab:
    url: ${GITLAB_URL:-https://gitlab.com}
    token: $GITLAB_TOKEN
    poll_interval: 30s
"#;
        let config = Config::parse(yaml).unwrap();
        let resolved = config
            .resolve_env(lookup(&[("GITLAB_TOKEN", "token")]))
            .unwrap();
        assert_eq!(
            resolved.sources().gitlab().unwrap().url(),
            "https://gitlab.com"
        );
    }

    #[test]
    fn reports_a_missing_environment_variable() {
        let config = Config::parse(CONFIG).unwrap();
        assert_eq!(
            config.resolve_env(lookup(&[])).unwrap_err(),
            ConfigParseError::Env(EnvError::MissingVariable {
                name: "JIRA_URL".to_owned()
            })
        );
    }

    #[test]
    fn rejects_an_empty_persona() {
        let yaml = "identity:\n  persona: \"  \"\n";
        assert_eq!(
            Config::parse(yaml).unwrap_err(),
            ConfigParseError::EmptyField {
                field: "identity.persona"
            }
        );
    }

    #[test]
    fn validates_environment_syntax_in_the_persona() {
        let yaml = "identity:\n  persona: \"${UNCLOSED\"\n";
        assert_eq!(
            Config::parse(yaml).unwrap_err(),
            ConfigParseError::Env(EnvError::Unclosed)
        );
    }

    #[test]
    fn resolves_the_persona_environment_reference() {
        let config = Config::parse("identity:\n  persona: $PERSONA\n").unwrap();
        assert_eq!(config.identity().persona(), "$PERSONA");

        let resolved = config
            .resolve_env(lookup(&[("PERSONA", "ruche-bot")]))
            .unwrap();
        assert_eq!(resolved.identity().persona(), "ruche-bot");
    }

    #[test]
    fn resolves_identity_and_default_shell_environment_references() {
        let yaml = r#"identity:
  persona: bot
  service_username: $SERVICE_USER
  ignored_authors:
    - $IGNORED_AUTHOR
limits:
  default_shell: $SHELL
"#;
        let config = Config::parse(yaml).unwrap();
        let resolved = config
            .resolve_env(lookup(&[
                ("SERVICE_USER", "ruche-service"),
                ("IGNORED_AUTHOR", "dependabot"),
                ("SHELL", "bash"),
            ]))
            .unwrap();

        assert_eq!(
            resolved.identity().service_username(),
            Some("ruche-service")
        );
        assert_eq!(
            resolved.identity().ignored_authors(),
            ["dependabot"].map(str::to_owned)
        );
        assert_eq!(resolved.limits().default_shell(), "bash");
    }

    #[test]
    fn identity_matching_is_case_insensitive_and_source_agnostic() {
        let config = Config::parse(CONFIG).unwrap();
        let identity = config.identity();

        assert!(identity.is_ignored_author("  DEPENDABOT "));
        assert!(!identity.is_ignored_author("dependabot-2"));
        assert!(!identity.is_ignored_author("  "));

        assert!(identity.is_persona_prefixed("  [RUCHE-BOT] fixed it"));
        assert!(!identity.is_persona_prefixed("fixed it [ruche-bot]"));
        assert!(!identity.is_persona_prefixed(""));

        assert!(identity.title_has_persona("Fix login [Ruche-Bot] now"));
        assert!(!identity.title_has_persona("Fix login"));

        assert!(identity.is_self_author("RUCHE-BOT"));
        assert!(identity.is_self_author(" ruche-service "));
        assert!(!identity.is_self_author("alice"));
        assert!(!identity.is_self_author("  "));
    }

    #[test]
    fn an_absent_source_email_stays_none() {
        let yaml = r#"identity:
  persona: bot
sources:
  gitlab:
    url: https://gitlab.com
    token: $GITLAB_TOKEN
    poll_interval: 30s
"#;
        let config = Config::parse(yaml).unwrap();
        assert_eq!(config.sources().gitlab().unwrap().email(), None);
    }

    #[test]
    fn rejects_an_email_that_resolves_to_whitespace() {
        let yaml = r#"identity:
  persona: bot
sources:
  jira:
    url: https://jira.example.com
    token: $JIRA_TOKEN
    email: $JIRA_EMAIL
    poll_interval: 60s
"#;
        let config = Config::parse(yaml).unwrap();
        let error = config
            .resolve_env(lookup(&[("JIRA_TOKEN", "token"), ("JIRA_EMAIL", "   ")]))
            .unwrap_err();
        assert_eq!(
            error,
            ConfigParseError::EmptyField {
                field: "sources.email"
            }
        );
    }

    #[test]
    fn rejects_a_persona_that_resolves_to_whitespace() {
        let config = Config::parse("identity:\n  persona: ${PERSONA:-bot}\n").unwrap();

        assert_eq!(
            config
                .resolve_env(lookup(&[("PERSONA", "   ")]))
                .unwrap_err(),
            ConfigParseError::EmptyField {
                field: "identity.persona"
            }
        );
        assert_eq!(
            config.resolve_env(lookup(&[("PERSONA", "")])).unwrap_err(),
            ConfigParseError::EmptyField {
                field: "identity.persona"
            }
        );
    }

    #[test]
    fn rejects_zero_limits() {
        let concurrency = "identity:\n  persona: bot\nlimits:\n  max_concurrent_runs: 0\n";
        assert_eq!(
            Config::parse(concurrency).unwrap_err(),
            ConfigParseError::InvalidConcurrency
        );

        let budget = "identity:\n  persona: bot\nlimits:\n  max_runs_per_resource: 0\n";
        assert_eq!(
            Config::parse(budget).unwrap_err(),
            ConfigParseError::InvalidResourceBudget
        );
    }

    #[test]
    fn rejects_more_than_one_concurrent_run_in_v1() {
        let yaml = "identity:\n  persona: bot\nlimits:\n  max_concurrent_runs: 2\n";
        let error = Config::parse(yaml).unwrap_err();
        assert_eq!(error, ConfigParseError::InvalidConcurrency);
        assert!(
            error.to_string().contains("one Run at a time"),
            "the rejection must explain the v1 limit: {error}"
        );
    }

    #[test]
    fn rejects_a_zero_poll_interval() {
        let yaml = r#"identity:
  persona: bot
sources:
  jira:
    url: https://jira.example.com
    token: $JIRA_TOKEN
    poll_interval: 0s
"#;
        assert_eq!(
            Config::parse(yaml).unwrap_err(),
            ConfigParseError::ZeroDuration {
                field: "sources.jira.poll_interval"
            }
        );
    }

    #[test]
    fn rejects_missing_identity_and_unknown_fields() {
        assert!(matches!(
            Config::parse("repos: []\n"),
            Err(ConfigParseError::Yaml(_))
        ));
        assert!(matches!(
            Config::parse("identity:\n  persona: bot\nextra: true\n"),
            Err(ConfigParseError::Yaml(_))
        ));
    }

    #[test]
    fn rejects_bad_environment_syntax() {
        let yaml = r#"identity:
  persona: bot
sources:
  gitlab:
    url: https://gitlab.com
    token: ${UNCLOSED
    poll_interval: 30s
"#;
        assert!(matches!(
            Config::parse(yaml),
            Err(ConfigParseError::Env(EnvError::Unclosed))
        ));
    }

    #[test]
    fn empty_url_or_token_is_rejected() {
        let yaml = r#"identity:
  persona: bot
sources:
  jira:
    url: ""
    token: $JIRA_TOKEN
    poll_interval: 60s
"#;
        assert_eq!(
            Config::parse(yaml).unwrap_err(),
            ConfigParseError::EmptyField {
                field: "sources.jira"
            }
        );
    }

    #[test]
    fn schema_is_json_serializable() {
        let schema = Config::json_schema();
        let json = serde_json::to_value(schema).unwrap();
        assert!(json.get("properties").is_some());
        assert!(json["properties"].get("identity").is_some());
        assert!(json["properties"].get("limits").is_some());
        assert!(json["properties"].get("harness").is_some());

        let concurrency = &json["definitions"]["Limits"]["properties"]["max_concurrent_runs"];
        assert_eq!(concurrency["type"], "integer");
        assert_eq!(concurrency["minimum"], serde_json::json!(1.0));
        assert_eq!(concurrency["maximum"], serde_json::json!(1.0));
        assert_eq!(concurrency["default"], 1);
        assert!(
            json["definitions"]["Limits"]["properties"]
                .get("env_passthrough")
                .is_some()
        );

        let harness = &json["definitions"]["HarnessConfig"]["properties"];
        assert!(harness.get("model").is_some());
        assert!(harness.get("agent").is_some());
        assert!(harness.get("permission").is_some());
        assert!(harness.get("env_passthrough").is_some());
        assert_eq!(harness["standalone"]["type"], "boolean");
        assert_eq!(harness["standalone"]["default"], true);
    }
}

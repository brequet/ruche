//! Canonical identities: resources, state fingerprints and run ids.

use std::fmt;
use std::str::FromStr;

use sha2::Digest;
use thiserror::Error;

/// Namespaces whose canonical form contains a colon of their own.
const KNOWN_NAMESPACES: [&str; 3] = ["gitlab:mr", "jira", "cron"];

/// Canonical, source-owned identity of a resource: `jira:<key>`,
/// `gitlab:mr:<path>!<iid>` or `cron:<playbook>`.
///
/// A `ResourceKey` is always a valid `<namespace>:<id>` pair; it can only be
/// created through the constructors or through fallible parsing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ResourceKey {
    namespace: String,
    id: String,
}

impl ResourceKey {
    /// A Jira issue key, such as `SAM-123`.
    pub fn jira(key: impl Into<String>) -> Result<Self, ResourceKeyError> {
        Self::new("jira", key.into())
    }

    /// A merge request in a GitLab project path, such as `group/project!42`.
    pub fn gitlab_mr(path: impl Into<String>, iid: u64) -> Result<Self, ResourceKeyError> {
        let path = path.into();
        if path.is_empty() {
            return Err(ResourceKeyError::EmptyId);
        }
        Self::new("gitlab:mr", format!("{path}!{iid}"))
    }

    /// A cron trigger owned by one Playbook.
    pub fn cron(playbook: impl Into<String>) -> Result<Self, ResourceKeyError> {
        Self::new("cron", playbook.into())
    }

    fn new(namespace: impl Into<String>, id: impl Into<String>) -> Result<Self, ResourceKeyError> {
        let namespace = namespace.into();
        let id = id.into();
        if namespace.is_empty() {
            return Err(ResourceKeyError::EmptyNamespace);
        }
        if id.is_empty() {
            return Err(ResourceKeyError::EmptyId);
        }
        if !is_token(&namespace) || !is_token(&id) {
            return Err(ResourceKeyError::InvalidCharacter);
        }
        Ok(Self { namespace, id })
    }

    /// The source namespace, such as `jira`, `gitlab:mr` or `cron`.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The source-owned identifier inside the namespace.
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl fmt::Display for ResourceKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.namespace, self.id)
    }
}

impl FromStr for ResourceKey {
    type Err = ResourceKeyError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let (namespace, id) = split(input).ok_or(ResourceKeyError::MissingSeparator)?;
        Self::new(namespace, id)
    }
}

impl TryFrom<String> for ResourceKey {
    type Error = ResourceKeyError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl TryFrom<&str> for ResourceKey {
    type Error = ResourceKeyError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        value.parse()
    }
}

/// Split a canonical key into its namespace and id, preferring the known
/// namespaces that themselves contain a colon.
fn split(input: &str) -> Option<(&str, &str)> {
    for namespace in KNOWN_NAMESPACES {
        if let Some(rest) = input
            .strip_prefix(namespace)
            .and_then(|rest| rest.strip_prefix(':'))
        {
            return Some((namespace, rest));
        }
    }
    input.split_once(':')
}

/// Values used as tokens must be non-empty and free of whitespace and control
/// characters.
fn is_token(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Characters allowed in a [`RunId`]: ASCII letters, digits, `.`, `_` and `-`.
fn is_run_id_character(character: char) -> bool {
    character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-')
}

/// Why a string is not a valid [`ResourceKey`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ResourceKeyError {
    /// The input had no `:` at all.
    #[error("a resource key must look like `<namespace>:<id>`")]
    MissingSeparator,
    /// The part before the `:` was empty.
    #[error("a resource key namespace must not be empty")]
    EmptyNamespace,
    /// The part after the `:` was empty.
    #[error("a resource key id must not be empty")]
    EmptyId,
    /// The value contained whitespace or control characters.
    #[error("a resource key must not contain whitespace or control characters")]
    InvalidCharacter,
}

/// Hash of the observed state that matters for triggering.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StateFingerprint(String);

impl StateFingerprint {
    /// Validate a fingerprint.
    pub fn new(value: impl Into<String>) -> Result<Self, StateFingerprintError> {
        let value = value.into();
        if value.is_empty() {
            return Err(StateFingerprintError::Empty);
        }
        if !is_token(&value) {
            return Err(StateFingerprintError::InvalidCharacter);
        }
        Ok(Self(value))
    }

    /// Start the canonical hashing helper every Source shares.
    ///
    /// `version` is mixed in first so a semantic change in what a Source
    /// hashes can deliberately rotate every fingerprint it produces.
    pub fn builder(version: &str) -> FingerprintBuilder {
        let mut builder = FingerprintBuilder::default();
        builder.field("version", version);
        builder
    }

    /// The deterministic fingerprint of `state`: lowercase hexadecimal SHA-256.
    ///
    /// The same bytes always produce the same fingerprint across processes,
    /// platforms and runs; a Source hashes the observed state that matters for
    /// triggering, never a wall-clock reading of its own.
    pub fn from_sha256(state: impl AsRef<[u8]>) -> Self {
        const HEX: &[u8; 16] = b"0123456789abcdef";

        let digest = sha2::Sha256::digest(state.as_ref());
        let mut value = String::with_capacity(digest.len() * 2);
        for byte in digest {
            value.push(char::from(HEX[usize::from(byte >> 4)]));
            value.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        Self(value)
    }

    /// The fingerprint as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Deterministic, collision-resistant encoding of observed state.
///
/// Every field is length-prefixed, so two structurally different observations
/// can never produce the same byte sequence just because a value contains the
/// separator. Sources call [`StateFingerprint::builder`] rather than formatting
/// their own state, so Jira, GitLab and cron all hash the same way.
#[derive(Debug, Default)]
pub struct FingerprintBuilder {
    state: String,
}

impl FingerprintBuilder {
    /// Mix in one named field.
    pub fn field(&mut self, name: &str, value: &str) -> &mut Self {
        self.state.push_str(name);
        self.state.push(':');
        self.state.push_str(&value.len().to_string());
        self.state.push(':');
        self.state.push_str(value);
        self.state.push('\n');
        self
    }

    /// Mix in one field rendered from any displayable value.
    pub fn field_display(&mut self, name: &str, value: impl fmt::Display) -> &mut Self {
        self.field(name, &value.to_string())
    }

    /// Mix in one field only when it is present.
    ///
    /// An absent optional field leaves no trace, matching the long-standing
    /// Source encodings; a present-but-empty field is still encoded.
    pub fn field_opt(&mut self, name: &str, value: Option<&str>) -> &mut Self {
        if let Some(value) = value {
            self.field(name, value);
        }
        self
    }

    /// Finish the encoding and hash it.
    pub fn finish(&self) -> StateFingerprint {
        StateFingerprint::from_sha256(&self.state)
    }
}

impl fmt::Display for StateFingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for StateFingerprint {
    type Err = StateFingerprintError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        Self::new(input)
    }
}

impl TryFrom<String> for StateFingerprint {
    type Error = StateFingerprintError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Why a string is not a valid [`StateFingerprint`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StateFingerprintError {
    /// The fingerprint was empty.
    #[error("a state fingerprint must not be empty")]
    Empty,
    /// The fingerprint contained whitespace or control characters.
    #[error("a state fingerprint must not contain whitespace or control characters")]
    InvalidCharacter,
}

/// Identifier of one Run.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunId(String);

impl RunId {
    /// Validate a run id.
    ///
    /// A run id is a single path segment: ASCII letters, digits, `.`, `_` and
    /// `-`, and never `.` or `..` themselves.
    pub fn new(value: impl Into<String>) -> Result<Self, RunIdError> {
        let value = value.into();
        if value.is_empty() {
            return Err(RunIdError::Empty);
        }
        if value == "." || value == ".." {
            return Err(RunIdError::Reserved);
        }
        if !value.chars().all(is_run_id_character) {
            return Err(RunIdError::InvalidCharacter);
        }
        Ok(Self(value))
    }

    /// The id as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for RunId {
    type Err = RunIdError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        Self::new(input)
    }
}

impl TryFrom<String> for RunId {
    type Error = RunIdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Why a string is not a valid [`RunId`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RunIdError {
    /// The id was empty.
    #[error("a run id must not be empty")]
    Empty,
    /// The id was `.` or `..`.
    #[error("`.` and `..` are reserved run ids")]
    Reserved,
    /// The id contained a character outside the allowed set.
    #[error("a run id may contain only ASCII letters, digits, `.`, `_` and `-`")]
    InvalidCharacter,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_canonical_keys() {
        assert_eq!(
            ResourceKey::jira("SAM-123").unwrap().to_string(),
            "jira:SAM-123"
        );
        assert_eq!(
            ResourceKey::gitlab_mr("group/project", 42)
                .unwrap()
                .to_string(),
            "gitlab:mr:group/project!42"
        );
        assert_eq!(
            ResourceKey::cron("implement-ticket").unwrap().to_string(),
            "cron:implement-ticket"
        );
    }

    #[test]
    fn parses_canonical_keys() {
        let key: ResourceKey = "jira:SAM-123".parse().unwrap();
        assert_eq!(key.namespace(), "jira");
        assert_eq!(key.id(), "SAM-123");

        let key: ResourceKey = "gitlab:mr:group/project!42".parse().unwrap();
        assert_eq!(key.namespace(), "gitlab:mr");
        assert_eq!(key.id(), "group/project!42");

        let key: ResourceKey = "cron:nightly".parse().unwrap();
        assert_eq!(key.namespace(), "cron");
        assert_eq!(key.id(), "nightly");

        let key = ResourceKey::try_from(String::from("jira:SAM-9")).unwrap();
        assert_eq!(key.to_string(), "jira:SAM-9");
    }

    #[test]
    fn rejects_invalid_keys() {
        assert_eq!(
            "jira".parse::<ResourceKey>(),
            Err(ResourceKeyError::MissingSeparator)
        );
        assert_eq!(
            ":SAM-1".parse::<ResourceKey>(),
            Err(ResourceKeyError::EmptyNamespace)
        );
        assert_eq!(
            "jira:".parse::<ResourceKey>(),
            Err(ResourceKeyError::EmptyId)
        );
        assert_eq!(
            "jira:SAM 1".parse::<ResourceKey>(),
            Err(ResourceKeyError::InvalidCharacter)
        );
        assert_eq!(
            ResourceKey::jira("").unwrap_err(),
            ResourceKeyError::EmptyId
        );
        assert_eq!(
            ResourceKey::gitlab_mr("", 1).unwrap_err(),
            ResourceKeyError::EmptyId
        );
        assert_eq!(
            ResourceKey::gitlab_mr("group /project", 1).unwrap_err(),
            ResourceKeyError::InvalidCharacter
        );
    }

    #[test]
    fn fingerprints_are_lowercase_sha256_hex() {
        assert_eq!(
            StateFingerprint::from_sha256("").as_str(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            StateFingerprint::from_sha256("abc").as_str(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn fingerprints_are_deterministic_and_state_sensitive() {
        let first = StateFingerprint::from_sha256("cron:deploy:1700000000");
        let again = StateFingerprint::from_sha256("cron:deploy:1700000000");
        let next = StateFingerprint::from_sha256("cron:deploy:1700000060");

        assert_eq!(first, again);
        assert_ne!(first, next);
        assert_eq!(first.as_str().len(), 64);
    }

    #[test]
    fn the_builder_length_prefixes_every_field() {
        let encoded = "version:7:test-v1\nname:3:abc\n";
        assert_eq!(
            StateFingerprint::builder("test-v1")
                .field("name", "abc")
                .finish(),
            StateFingerprint::from_sha256(encoded)
        );

        // Moving a byte between two fields changes the encoding.
        let split_left = StateFingerprint::builder("test-v1")
            .field("a", "ab")
            .field("b", "c")
            .finish();
        let split_right = StateFingerprint::builder("test-v1")
            .field("a", "a")
            .field("b", "bc")
            .finish();
        assert_ne!(split_left, split_right);
    }

    #[test]
    fn the_builder_skips_absent_optionals_but_keeps_empty_ones() {
        let absent = StateFingerprint::builder("test-v1").finish();
        let empty = StateFingerprint::builder("test-v1")
            .field_opt("optional", Some(""))
            .finish();
        let present = StateFingerprint::builder("test-v1")
            .field_opt("optional", Some("value"))
            .finish();

        assert_ne!(absent, empty);
        assert_ne!(absent, present);
        assert_eq!(
            absent,
            StateFingerprint::builder("test-v1")
                .field_opt("optional", None)
                .finish()
        );
    }

    #[test]
    fn the_builder_renders_display_values() {
        assert_eq!(
            StateFingerprint::builder("test-v1")
                .field_display("iid", 42)
                .finish(),
            StateFingerprint::builder("test-v1")
                .field("iid", "42")
                .finish()
        );
    }

    #[test]
    fn validates_fingerprints() {
        assert_eq!(StateFingerprint::new("abc123").unwrap().as_str(), "abc123");
        assert_eq!(
            StateFingerprint::new("").unwrap_err(),
            StateFingerprintError::Empty
        );
        assert_eq!(
            StateFingerprint::new("a b").unwrap_err(),
            StateFingerprintError::InvalidCharacter
        );
        assert_eq!(
            "deadbeef".parse::<StateFingerprint>().unwrap().to_string(),
            "deadbeef"
        );
    }

    #[test]
    fn validates_run_ids() {
        for valid in ["run-1", "Run_1.2", "0"] {
            assert_eq!(RunId::new(valid).unwrap().as_str(), valid);
        }
        assert_eq!(RunId::new("").unwrap_err(), RunIdError::Empty);
        for reserved in [".", ".."] {
            assert_eq!(RunId::new(reserved).unwrap_err(), RunIdError::Reserved);
        }
        for invalid in ["/", "\\", "?", "#", "%", "run 1", "/abs/path", "../escape"] {
            assert_eq!(
                RunId::new(invalid).unwrap_err(),
                RunIdError::InvalidCharacter,
                "id `{invalid}`"
            );
        }
    }
}

//! Jira Source: read-only observation of issues selected by JQL.
//!
//! The Source never writes to Jira. It prefers the Enhanced JQL search API
//! (`/rest/api/3/search/jql`) used by Jira Cloud, which paginates with an
//! opaque `nextPageToken`. A Jira Server or Data Center instance that does not
//! expose that endpoint (HTTP 404 or 410) falls back to the classic
//! `/rest/api/2/search` API with `startAt`/`total` pagination.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::header::{ACCEPT, USER_AGENT};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::app::{SourceError, SourcePort};
use crate::domain::{Candidate, Identity, Playbook, ResourceKey, StateFingerprint, TriggerSpec};

/// How long one Jira HTTP request may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Page size requested from Jira.
const PAGE_SIZE: u64 = 100;

/// Maximum number of pages one poll may read.
const MAX_PAGES: usize = 100;

/// Version tag of the semantic fingerprint encoding.
const FINGERPRINT_VERSION: &str = "jira-state-v1";

/// Issue fields the Source asks Jira to return.
const FIELDS: &str = "summary,description,status,labels,assignee,comment";

/// User-Agent presented to Jira.
const RUCHE_USER_AGENT: &str = "ruche/0.1 (jira source)";

/// Enhanced JQL search endpoint (Jira Cloud).
const ENHANCED_SEARCH_PATH: &str = "/rest/api/3/search/jql";

/// Classic search endpoint (Jira Server and Data Center).
const CLASSIC_SEARCH_PATH: &str = "/rest/api/2/search";

/// Maximum characters of a Jira error body included in an error message.
const ERROR_SNIPPET_CHARS: usize = 500;

/// API suffixes a user may paste instead of the instance root.
const API_URL_SUFFIXES: [&str; 3] = ["/rest/api/3", "/rest/api/2", "/rest/api"];

/// A read-only Source polling one JQL query.
pub struct JiraSource {
    base_url: String,
    email: Option<String>,
    token: String,
    identity: Identity,
    client: Client,
}

impl JiraSource {
    /// Build a Source for one Jira instance.
    ///
    /// Jira Cloud authenticates with an account `email` and an API token over
    /// HTTP Basic. Without an email, a token containing a colon is treated as
    /// `username:secret` and sent with Basic authentication; any other token is
    /// sent as `Authorization: Bearer <token>`. The email and token are never
    /// logged and never appear in a `Debug` rendering.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::Invalid`] when `base_url` is empty once trailing
    /// slashes and an accidental `/rest/api[/<version>]` suffix are removed,
    /// and [`SourceError::Backend`] when the HTTP client cannot be built.
    pub fn new(
        base_url: impl Into<String>,
        email: Option<&str>,
        token: impl Into<String>,
        identity: Identity,
    ) -> Result<Self, SourceError> {
        let base_url = normalize_base_url(base_url.into())?;
        let email = email
            .map(str::trim)
            .filter(|email| !email.is_empty())
            .map(str::to_owned);
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| {
                SourceError::Backend(format!("cannot build the Jira HTTP client: {error}"))
            })?;
        Ok(Self {
            base_url,
            email,
            token: token.into(),
            identity,
            client,
        })
    }
}

impl fmt::Debug for JiraSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JiraSource")
            .field("base_url", &self.base_url)
            .field("email", &self.email.as_ref().map(|_| "[redacted]"))
            .field("token", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl SourcePort for JiraSource {
    fn source(&self) -> &'static str {
        "jira"
    }

    fn poll(
        &self,
        _playbook: &Playbook,
        trigger: &TriggerSpec,
    ) -> Result<Vec<Candidate>, SourceError> {
        let TriggerSpec::Jira { jql } = trigger else {
            return Err(SourceError::Invalid(format!(
                "the jira Source cannot poll a `{}` trigger",
                trigger.source()
            )));
        };
        self.search(jql)?
            .into_iter()
            .map(|issue| self.candidate(issue, jql))
            .collect()
    }
}

impl JiraSource {
    /// Search Jira, preferring the enhanced endpoint and falling back once to
    /// the classic endpoint when the enhanced one is unavailable.
    fn search(&self, jql: &str) -> Result<Vec<Issue>, SourceError> {
        match self.fetch_enhanced(jql, None)? {
            EnhancedFetch::Page(page) => self.follow_enhanced(jql, page),
            EnhancedFetch::Unavailable => self.search_classic(jql),
        }
    }

    /// Read every page of an enhanced search.
    fn follow_enhanced(&self, jql: &str, first: EnhancedPage) -> Result<Vec<Issue>, SourceError> {
        let mut issues = Vec::new();
        let mut page = first;
        for page_index in 0..MAX_PAGES {
            let next_token = page
                .next_page_token
                .take()
                .filter(|token| !token.is_empty());
            let is_last = page.is_last == Some(true);
            issues.append(&mut page.issues);
            if is_last {
                return Ok(issues);
            }
            let Some(next_token) = next_token else {
                return Ok(issues);
            };
            if page_index + 1 == MAX_PAGES {
                break;
            }
            page = match self.fetch_enhanced(jql, Some(&next_token))? {
                EnhancedFetch::Page(page) => page,
                EnhancedFetch::Unavailable => {
                    return Err(SourceError::Backend(
                        "the Jira enhanced search endpoint disappeared during pagination"
                            .to_owned(),
                    ));
                }
            };
        }
        Err(SourceError::Invalid(format!(
            "the Jira search for `{jql}` exceeded {MAX_PAGES} pages"
        )))
    }

    /// Read every page of a classic search.
    fn search_classic(&self, jql: &str) -> Result<Vec<Issue>, SourceError> {
        let mut issues = Vec::new();
        let mut start_at = 0_u64;
        for _ in 0..MAX_PAGES {
            let page = self.fetch_classic(jql, start_at)?;
            let received = page.issues.len() as u64;
            let next_start = page.start_at.saturating_add(received);
            issues.extend(page.issues);
            if received == 0 || next_start >= page.total {
                return Ok(issues);
            }
            start_at = next_start;
        }
        Err(SourceError::Invalid(format!(
            "the Jira search for `{jql}` exceeded {MAX_PAGES} pages"
        )))
    }

    /// One enhanced page, or a marker when the endpoint does not exist.
    fn fetch_enhanced(
        &self,
        jql: &str,
        next_page_token: Option<&str>,
    ) -> Result<EnhancedFetch, SourceError> {
        let mut query = vec![
            ("jql", jql.to_owned()),
            ("maxResults", PAGE_SIZE.to_string()),
            ("fields", FIELDS.to_owned()),
        ];
        if let Some(token) = next_page_token {
            query.push(("nextPageToken", token.to_owned()));
        }
        let response = self.send(self.request(ENHANCED_SEARCH_PATH).query(&query))?;
        let status = response.status();
        if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
            return Ok(EnhancedFetch::Unavailable);
        }
        let body = self.read_json(response, status)?;
        let page = serde_json::from_str::<EnhancedPage>(&body).map_err(|error| {
            SourceError::Invalid(format!(
                "the Jira search response is not valid JSON: {error}"
            ))
        })?;
        Ok(EnhancedFetch::Page(page))
    }

    /// One classic page.
    fn fetch_classic(&self, jql: &str, start_at: u64) -> Result<ClassicPage, SourceError> {
        let query = [
            ("jql", jql.to_owned()),
            ("startAt", start_at.to_string()),
            ("maxResults", PAGE_SIZE.to_string()),
            ("fields", FIELDS.to_owned()),
        ];
        let response = self.send(self.request(CLASSIC_SEARCH_PATH).query(&query))?;
        let status = response.status();
        let body = self.read_json(response, status)?;
        serde_json::from_str::<ClassicPage>(&body).map_err(|error| {
            SourceError::Invalid(format!(
                "the Jira search response is not valid JSON: {error}"
            ))
        })
    }

    /// A request for `path`, authenticated without ever exposing the token.
    fn request(&self, path: &str) -> RequestBuilder {
        let request = self
            .client
            .get(format!("{}{path}", self.base_url))
            .header(ACCEPT, "application/json")
            .header(USER_AGENT, RUCHE_USER_AGENT);
        match self.credentials() {
            Credentials::Bearer(token) => request.bearer_auth(token),
            Credentials::Basic { username, secret } => request.basic_auth(username, Some(secret)),
        }
    }

    /// The credential Jira expects for the configured connection.
    fn credentials(&self) -> Credentials<'_> {
        if let Some(email) = self.email.as_deref() {
            return Credentials::Basic {
                username: email,
                secret: &self.token,
            };
        }
        match self.token.split_once(':') {
            Some((username, secret)) => Credentials::Basic { username, secret },
            None => Credentials::Bearer(&self.token),
        }
    }

    fn send(&self, request: RequestBuilder) -> Result<Response, SourceError> {
        request
            .send()
            .map_err(|error| SourceError::Backend(format!("the Jira API request failed: {error}")))
    }

    fn read_json(&self, response: Response, status: StatusCode) -> Result<String, SourceError> {
        let body = response.text().map_err(|error| {
            SourceError::Backend(format!("cannot read the Jira API response: {error}"))
        })?;
        if status.is_success() {
            return Ok(body);
        }
        Err(self.backend_error(status, &body))
    }

    /// The actionable error for a non-2xx Jira response.
    fn backend_error(&self, status: StatusCode, body: &str) -> SourceError {
        let detail = self.redacted_snippet(body);
        if detail.is_empty() {
            SourceError::Backend(format!("the Jira API answered HTTP {status}"))
        } else {
            SourceError::Backend(format!("the Jira API answered HTTP {status}: {detail}"))
        }
    }

    /// A short, whitespace-collapsed excerpt of a Jira error body with every
    /// configured secret removed.
    fn redacted_snippet(&self, body: &str) -> String {
        let mut text = body.to_owned();
        for secret in self.secrets() {
            text = text.replace(secret, "[redacted]");
        }
        text.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(ERROR_SNIPPET_CHARS)
            .collect()
    }

    /// Configured values that must never leak through an error message.
    fn secrets(&self) -> impl Iterator<Item = &str> {
        let split_secret = self.token.split_once(':').map(|(_, secret)| secret);
        std::iter::once(self.token.as_str())
            .chain(split_secret)
            .filter(|secret| !secret.is_empty())
    }

    /// Turn one issue into a Candidate.
    fn candidate(&self, issue: Issue, jql: &str) -> Result<Candidate, SourceError> {
        let key = issue.key.trim();
        if key.is_empty() {
            return Err(SourceError::Invalid(
                "the Jira API returned an issue without a key".to_owned(),
            ));
        }
        let resource_key = ResourceKey::jira(key.to_owned()).map_err(|error| {
            SourceError::Invalid(format!("invalid Jira issue key `{key}`: {error}"))
        })?;

        let fields = issue.fields;
        let status = fields.status.map(|status| status.name).unwrap_or_default();
        let mut labels = fields.labels;
        labels.sort();
        let description = flatten(fields.description.as_ref());
        let summary = fields.summary;
        let assignee = fields.assignee;

        let mut relevant: Vec<&Comment> = fields
            .comment
            .comments
            .iter()
            .filter(|comment| is_relevant(comment, &self.identity))
            .collect();
        let latest = relevant
            .iter()
            .copied()
            .max_by(|left, right| comment_order(left).cmp(&comment_order(right)));
        let fingerprint = fingerprint(
            key,
            &status,
            &labels,
            assignee.as_ref(),
            &summary,
            &description,
            latest,
        );

        relevant.sort_by(|left, right| comment_order(left).cmp(&comment_order(right)));
        let url = format!("{}/browse/{key}", self.base_url);
        let header = format!("# {key}: {summary}");
        let hydrated = hydrate(
            &header,
            &url,
            &status,
            assignee.as_ref(),
            &labels,
            &description,
            &relevant,
        );

        let mut payload = BTreeMap::new();
        payload.insert("key".to_owned(), key.to_owned());
        payload.insert("title".to_owned(), summary);
        payload.insert("url".to_owned(), url);
        Ok(Candidate::new(
            resource_key,
            fingerprint,
            vec![format!("jira issue matches JQL `{jql}`")],
            payload,
            hydrated,
        ))
    }
}

/// The credential one Jira request presents.
enum Credentials<'a> {
    /// A bare API token, sent as `Authorization: Bearer <token>`.
    Bearer(&'a str),
    /// An account and secret, sent as HTTP Basic.
    Basic { username: &'a str, secret: &'a str },
}

/// The outcome of one enhanced search request.
enum EnhancedFetch {
    Page(EnhancedPage),
    Unavailable,
}

/// One page of the enhanced JQL search response.
#[derive(Debug, Default, Deserialize)]
struct EnhancedPage {
    #[serde(default)]
    issues: Vec<Issue>,
    #[serde(default, rename = "nextPageToken")]
    next_page_token: Option<String>,
    #[serde(default, rename = "isLast")]
    is_last: Option<bool>,
}

/// One page of the classic search response.
#[derive(Debug, Default, Deserialize)]
struct ClassicPage {
    #[serde(default, rename = "startAt")]
    start_at: u64,
    #[serde(default)]
    total: u64,
    #[serde(default)]
    issues: Vec<Issue>,
}

/// One Jira issue, with only the fields the Source asked for.
#[derive(Debug, Default, Deserialize)]
struct Issue {
    #[serde(default)]
    key: String,
    #[serde(default)]
    fields: IssueFields,
}

/// The issue fields the Source observes.
#[derive(Debug, Default, Deserialize)]
struct IssueFields {
    #[serde(default, deserialize_with = "deserialize_default")]
    summary: String,
    #[serde(default)]
    description: Option<Value>,
    #[serde(default)]
    status: Option<Status>,
    #[serde(default, deserialize_with = "deserialize_default")]
    labels: Vec<String>,
    #[serde(default)]
    assignee: Option<User>,
    #[serde(default, deserialize_with = "deserialize_default")]
    comment: CommentField,
}

/// Deserialize a field that may be an explicit `null` as its default value.
///
/// Jira sometimes sends `null` where its own schema promises a string, a list
/// or an object. A missing key already falls back through `#[serde(default)]`;
/// this helper makes an explicit `null` behave the same way.
fn deserialize_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// The `status` object of an issue.
#[derive(Debug, Default, Deserialize)]
struct Status {
    #[serde(default)]
    name: String,
}

/// The `comment` object of an issue.
#[derive(Debug, Default, Deserialize)]
struct CommentField {
    #[serde(default, deserialize_with = "deserialize_default")]
    comments: Vec<Comment>,
}

/// One Jira comment.
#[derive(Debug, Default, Deserialize)]
struct Comment {
    #[serde(default)]
    id: String,
    #[serde(default)]
    body: Option<Value>,
    #[serde(default)]
    author: Option<User>,
    #[serde(default)]
    created: Option<String>,
}

/// A Jira user, identified by `accountId` on Cloud and `name` on Server.
#[derive(Debug, Default, Deserialize)]
struct User {
    #[serde(default, rename = "accountId")]
    account_id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default, rename = "displayName")]
    display_name: Option<String>,
}

/// The deterministic order of comments: creation time, then id.
///
/// A missing creation time sorts before any present one.
fn comment_order(comment: &Comment) -> (Option<&str>, &str) {
    (comment.created.as_deref(), &comment.id)
}

/// Is this comment relevant, given the configured identity?
///
/// A comment is dropped when any identity value of its author is an ignored
/// author or the persona's own service account, and when its body already
/// carries the persona prefix (Ruche wrote it).
fn is_relevant(comment: &Comment, identity: &Identity) -> bool {
    if let Some(author) = &comment.author
        && author_fields(author)
            .any(|value| identity.is_ignored_author(value) || identity.is_self_author(value))
    {
        return false;
    }
    !identity.is_persona_prefixed(&flatten(comment.body.as_ref()))
}

/// Every non-empty identity value a user exposes.
fn author_fields(user: &User) -> impl Iterator<Item = &str> + '_ {
    user.account_id
        .as_deref()
        .into_iter()
        .chain(user.name.as_deref())
        .chain(user.display_name.as_deref())
        .filter(|value| !value.is_empty())
}

/// The stable identity the fingerprint uses: account id, then name, then
/// display name.
fn author_identity(user: &User) -> Option<&str> {
    user.account_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .or_else(|| user.name.as_deref().filter(|value| !value.is_empty()))
        .or_else(|| {
            user.display_name
                .as_deref()
                .filter(|value| !value.is_empty())
        })
}

/// The human-readable name hydration shows.
fn display_name(user: &User) -> &str {
    user.display_name
        .as_deref()
        .filter(|value| !value.is_empty())
        .or_else(|| user.name.as_deref().filter(|value| !value.is_empty()))
        .or_else(|| user.account_id.as_deref().filter(|value| !value.is_empty()))
        .unwrap_or("unknown")
}

/// Hash the semantic state of one issue.
///
/// Only fields whose change should trigger a fresh Run are hashed. `updated`,
/// `created`, comment order and transport details are deliberately absent.
fn fingerprint(
    key: &str,
    status: &str,
    labels: &[String],
    assignee: Option<&User>,
    summary: &str,
    description: &str,
    latest: Option<&Comment>,
) -> StateFingerprint {
    let mut state = StateFingerprint::builder(FINGERPRINT_VERSION);
    state.field("key", key);
    state.field("status", status);
    for label in labels {
        state.field("label", label);
    }
    if let Some(identity) = assignee.and_then(author_identity) {
        state.field("assignee", identity);
    }
    state.field("summary", summary);
    state.field("description", description);
    if let Some(comment) = latest {
        state.field("comment.id", &comment.id);
        state.field(
            "comment.author",
            comment
                .author
                .as_ref()
                .and_then(author_identity)
                .unwrap_or(""),
        );
        state.field("comment.body", &flatten(comment.body.as_ref()));
    }
    state.finish()
}

/// Render the deterministic Markdown context for one issue.
fn hydrate(
    header: &str,
    url: &str,
    status: &str,
    assignee: Option<&User>,
    labels: &[String],
    description: &str,
    comments: &[&Comment],
) -> String {
    let mut hydrated = String::new();
    let _ = writeln!(hydrated, "{header}");
    let _ = writeln!(hydrated);
    let _ = writeln!(hydrated, "- URL: {url}");
    let _ = writeln!(hydrated, "- Status: {status}");
    let _ = writeln!(
        hydrated,
        "- Assignee: {}",
        assignee.map(display_name).unwrap_or("unassigned")
    );
    if labels.is_empty() {
        let _ = writeln!(hydrated, "- Labels: none");
    } else {
        let _ = writeln!(hydrated, "- Labels: {}", labels.join(", "));
    }
    let _ = writeln!(hydrated);
    let _ = writeln!(hydrated, "## Description");
    let _ = writeln!(hydrated);
    if description.trim().is_empty() {
        let _ = writeln!(hydrated, "- none");
    } else {
        let _ = writeln!(hydrated, "{description}");
    }
    let _ = writeln!(hydrated);
    let _ = writeln!(hydrated, "## Comments");
    let _ = writeln!(hydrated);
    if comments.is_empty() {
        let _ = writeln!(hydrated, "- none");
        return hydrated;
    }
    let first = comments.len().saturating_sub(5);
    for comment in &comments[first..] {
        let author = comment
            .author
            .as_ref()
            .map(display_name)
            .unwrap_or("unknown");
        let created = comment.created.as_deref().unwrap_or("unknown");
        let body = flatten(comment.body.as_ref());
        let _ = writeln!(hydrated, "- {author} ({created}): {body}");
    }
    hydrated
}

/// Flatten a Jira text field: a plain string is used as-is, an Atlassian
/// Document Format object is reduced to its text.
fn flatten(value: Option<&Value>) -> String {
    value.map(flatten_value).unwrap_or_default()
}

fn flatten_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Array(items) => join_blocks(items.iter().map(flatten_value)),
        Value::Object(node) => flatten_node(node),
        Value::Null | Value::Bool(_) | Value::Number(_) => String::new(),
    }
}

fn flatten_node(node: &Map<String, Value>) -> String {
    match node.get("type").and_then(Value::as_str) {
        Some("hardBreak") => return "\n".to_owned(),
        Some("mention" | "status") => return node_attribute(node, "text"),
        Some("inlineCard") => return node_attribute(node, "url"),
        Some("emoji") => {
            let short_name = node_attribute(node, "shortName");
            return if short_name.is_empty() {
                node_attribute(node, "text")
            } else {
                short_name
            };
        }
        _ => {}
    }
    if let Some(text) = node.get("text").and_then(Value::as_str) {
        return text.to_owned();
    }
    let Some(children) = node.get("content").and_then(Value::as_array) else {
        return String::new();
    };
    let parts: Vec<String> = children.iter().map(flatten_value).collect();
    if children.iter().any(is_block_node) {
        join_blocks(parts.into_iter())
    } else {
        parts.concat()
    }
}

/// Read one string attribute of an ADF node, or the empty string.
fn node_attribute(node: &Map<String, Value>, name: &str) -> String {
    node.get("attrs")
        .and_then(|attrs| attrs.get(name))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn is_block_node(value: &Value) -> bool {
    value
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(is_block_type)
}

/// ADF node types that delimit blocks of text.
fn is_block_type(node_type: &str) -> bool {
    matches!(
        node_type,
        "doc"
            | "paragraph"
            | "heading"
            | "blockquote"
            | "codeBlock"
            | "panel"
            | "rule"
            | "bulletList"
            | "orderedList"
            | "listItem"
            | "taskList"
            | "taskItem"
            | "decisionList"
            | "decisionItem"
            | "table"
            | "tableRow"
            | "tableCell"
            | "tableHeader"
            | "mediaSingle"
            | "mediaGroup"
            | "expand"
            | "nestedExpand"
            | "layoutSection"
            | "layoutColumn"
            | "extension"
            | "bodiedExtension"
            | "multiBodiedExtension"
    )
}

/// Join non-empty rendered blocks with a single newline.
fn join_blocks(parts: impl Iterator<Item = String>) -> String {
    parts
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Trim whitespace and trailing slashes from a Jira base URL, and drop an
/// accidental `/rest/api`, `/rest/api/2` or `/rest/api/3` suffix so a pasted
/// API endpoint still resolves to the instance root.
///
/// A URL that embeds credentials is rejected without echoing it: `Debug`
/// renders the base URL, so accepting one would leak the embedded secret.
fn normalize_base_url(base_url: String) -> Result<String, SourceError> {
    let mut normalized = base_url.trim().trim_end_matches('/');
    for suffix in API_URL_SUFFIXES {
        if let Some(root) = normalized.strip_suffix(suffix) {
            normalized = root.trim_end_matches('/');
            break;
        }
    }
    if normalized.is_empty() {
        return Err(SourceError::Invalid(
            "the Jira base URL is empty; set the instance root, such as https://example.atlassian.net"
                .to_owned(),
        ));
    }
    let parsed = reqwest::Url::parse(normalized).map_err(|error| {
        SourceError::Invalid(format!(
            "the Jira base URL is not a valid absolute URL: {error}"
        ))
    })?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(SourceError::Invalid(
            "the Jira base URL must not embed credentials; set `email` and `token` instead"
                .to_owned(),
        ));
    }
    Ok(normalized.to_owned())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::extract::State;
    use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use serde_json::{Value, json};

    use super::*;
    use crate::adapters::sources::test_support::MockServer;
    use crate::domain::Config;

    const TOKEN: &str = "test-token";

    /// `printf %s 'bot@example.test:api-secret' | base64`.
    const BASIC_AUTH: &str = "Basic Ym90QGV4YW1wbGUudGVzdDphcGktc2VjcmV0";

    #[derive(Clone)]
    struct MockState {
        responses: Arc<Mutex<VecDeque<MockResponse>>>,
        requests: Arc<Mutex<Vec<SeenRequest>>>,
    }

    struct MockResponse {
        status: StatusCode,
        body: String,
    }

    impl MockResponse {
        fn ok(body: impl Into<String>) -> Self {
            Self {
                status: StatusCode::OK,
                body: body.into(),
            }
        }

        fn with_status(status: StatusCode) -> Self {
            Self {
                status,
                body: String::new(),
            }
        }

        fn error(status: StatusCode, body: impl Into<String>) -> Self {
            Self {
                status,
                body: body.into(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct SeenRequest {
        path: String,
        query: String,
        authorization: Option<String>,
        accept: Option<String>,
        user_agent: Option<String>,
    }

    impl SeenRequest {
        fn param(&self, name: &str) -> Option<String> {
            query_param(&self.query, name)
        }
    }

    async fn search(State(state): State<MockState>, uri: Uri, headers: HeaderMap) -> Response {
        state
            .requests
            .lock()
            .expect("record the mock request")
            .push(SeenRequest {
                path: uri.path().to_owned(),
                query: uri.query().unwrap_or_default().to_owned(),
                authorization: header_value(&headers, header::AUTHORIZATION),
                accept: header_value(&headers, header::ACCEPT),
                user_agent: header_value(&headers, header::USER_AGENT),
            });
        let response = state
            .responses
            .lock()
            .expect("take the canned response")
            .pop_front()
            .unwrap_or(MockResponse {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                body: String::new(),
            });
        let mut response = (response.status, response.body).into_response();
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }

    struct MockJira {
        server: MockServer,
        state: MockState,
    }

    impl MockJira {
        fn start(responses: Vec<MockResponse>) -> Self {
            let state = MockState {
                responses: Arc::new(Mutex::new(responses.into())),
                requests: Arc::new(Mutex::new(Vec::new())),
            };
            let router = Router::new()
                .route(ENHANCED_SEARCH_PATH, get(search))
                .route(CLASSIC_SEARCH_PATH, get(search))
                .with_state(state.clone());
            Self {
                server: MockServer::start(router),
                state,
            }
        }

        fn with_pages(pages: Vec<Value>) -> Self {
            Self::start(
                pages
                    .into_iter()
                    .map(|page| MockResponse::ok(page.to_string()))
                    .collect(),
            )
        }

        fn base_url(&self) -> &str {
            self.server.base_url()
        }

        fn requests(&self) -> Vec<SeenRequest> {
            self.state
                .requests
                .lock()
                .expect("read the mock requests")
                .clone()
        }
    }

    fn identity_with(persona: &str, ignored: &[&str]) -> Identity {
        identity_with_service(persona, ignored, None)
    }

    fn identity_with_service(persona: &str, ignored: &[&str], service: Option<&str>) -> Identity {
        let mut yaml = format!("identity:\n  persona: {persona}\n");
        if !ignored.is_empty() {
            yaml.push_str("  ignored_authors:\n");
            for author in ignored {
                yaml.push_str("    - ");
                yaml.push_str(author);
                yaml.push('\n');
            }
        }
        if let Some(service) = service {
            yaml.push_str("  service_username: ");
            yaml.push_str(service);
            yaml.push('\n');
        }
        Config::parse(&yaml)
            .expect("parse the test identity")
            .identity()
            .clone()
    }

    fn identity() -> Identity {
        identity_with("ruche-bot", &["ignored-bot"])
    }

    fn playbook() -> Playbook {
        Playbook::parse(
            "---\nname: implement\nrunner: shell\non:\n  - source: jira\n    jql: \"project = SAM\"\n---\necho tick\n",
        )
        .expect("parse the test playbook")
    }

    fn test_source(server: &MockJira, token: &str, identity: Identity) -> JiraSource {
        JiraSource::new(server.base_url(), None, token, identity)
            .expect("build the test Jira source")
    }

    fn source_for(server: &MockJira) -> JiraSource {
        test_source(server, TOKEN, identity())
    }

    fn source_for_identity(server: &MockJira, identity: Identity) -> JiraSource {
        test_source(server, TOKEN, identity)
    }

    fn jira_trigger(jql: &str) -> TriggerSpec {
        TriggerSpec::Jira {
            jql: jql.to_owned(),
        }
    }

    fn poll_ok(source: &JiraSource, jql: &str) -> Vec<Candidate> {
        source
            .poll(&playbook(), &jira_trigger(jql))
            .expect("the Jira Source poll succeeds")
    }

    fn enhanced_page(issues: Vec<Value>, next: Option<&str>, is_last: Option<bool>) -> Value {
        let mut page = json!({ "issues": issues });
        if let Some(token) = next {
            page["nextPageToken"] = json!(token);
        }
        if let Some(is_last) = is_last {
            page["isLast"] = json!(is_last);
        }
        page
    }

    fn classic_page(start_at: u64, total: u64, issues: Vec<Value>) -> Value {
        json!({
            "startAt": start_at,
            "maxResults": 100,
            "total": total,
            "issues": issues
        })
    }

    fn issue(key: &str) -> Value {
        json!({
            "key": key,
            "fields": {
                "summary": "Fix the bug",
                "description": "A short description.",
                "status": { "name": "To Do" },
                "labels": ["backend", "urgent"],
                "assignee": {
                    "accountId": "acc-alice",
                    "name": "alice",
                    "displayName": "Alice"
                },
                "comment": { "comments": [] },
                "updated": "2026-01-01T00:00:00.000+0000"
            }
        })
    }

    fn issue_with(key: &str, edit: impl FnOnce(&mut Value)) -> Value {
        let mut issue = issue(key);
        edit(&mut issue);
        issue
    }

    fn first_fingerprint(candidates: Vec<Candidate>) -> StateFingerprint {
        candidates
            .into_iter()
            .next()
            .expect("the poll returned a candidate")
            .state_fingerprint
    }

    #[test]
    fn paginates_with_next_page_tokens() {
        let mock = MockJira::with_pages(vec![
            enhanced_page(
                vec![issue("SAM-1"), issue("SAM-2")],
                Some("page-2"),
                Some(false),
            ),
            enhanced_page(vec![issue("SAM-3")], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let candidates = poll_ok(&source, "project = SAM");

        let keys: Vec<String> = candidates
            .iter()
            .map(|candidate| candidate.resource_key.to_string())
            .collect();
        assert_eq!(keys, ["jira:SAM-1", "jira:SAM-2", "jira:SAM-3"]);

        let requests = mock.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].path, ENHANCED_SEARCH_PATH);
        assert_eq!(requests[0].param("jql").as_deref(), Some("project = SAM"));
        assert_eq!(requests[0].param("maxResults").as_deref(), Some("100"));
        assert_eq!(requests[0].param("nextPageToken"), None);
        assert_eq!(requests[0].param("startAt"), None);
        assert_eq!(
            requests[0].authorization.as_deref(),
            Some("Bearer test-token")
        );
        assert_eq!(requests[0].accept.as_deref(), Some("application/json"));
        assert!(
            requests[0]
                .user_agent
                .as_deref()
                .is_some_and(|agent| agent.starts_with("ruche/"))
        );
        assert_eq!(requests[1].path, ENHANCED_SEARCH_PATH);
        assert_eq!(
            requests[1].param("nextPageToken").as_deref(),
            Some("page-2")
        );
        assert_eq!(
            requests[1].authorization.as_deref(),
            Some("Bearer test-token")
        );
    }

    #[test]
    fn falls_back_to_classic_search_when_enhanced_is_gone() {
        let mock = MockJira::start(vec![
            MockResponse::with_status(StatusCode::GONE),
            MockResponse::ok(classic_page(0, 3, vec![issue("SAM-1"), issue("SAM-2")]).to_string()),
            MockResponse::ok(classic_page(2, 3, vec![issue("SAM-3")]).to_string()),
        ]);
        let source = source_for(&mock);

        let candidates = poll_ok(&source, "project = SAM");

        assert_eq!(candidates.len(), 3);
        let requests = mock.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].path, ENHANCED_SEARCH_PATH);
        assert_eq!(requests[1].path, CLASSIC_SEARCH_PATH);
        assert_eq!(requests[1].param("startAt").as_deref(), Some("0"));
        assert_eq!(requests[1].param("maxResults").as_deref(), Some("100"));
        assert_eq!(
            requests[1].authorization.as_deref(),
            Some("Bearer test-token")
        );
        assert_eq!(requests[2].path, CLASSIC_SEARCH_PATH);
        assert_eq!(requests[2].param("startAt").as_deref(), Some("2"));
    }

    #[test]
    fn returns_no_candidates_for_an_empty_search() {
        let mock = MockJira::with_pages(vec![enhanced_page(vec![], None, Some(true))]);
        let source = source_for(&mock);

        assert!(poll_ok(&source, "project = NOTHING").is_empty());
        assert_eq!(mock.requests().len(), 1);
    }

    #[test]
    fn builds_the_candidate_payload_reasons_and_hydration() {
        let description = json!({
            "type": "doc",
            "version": 1,
            "content": [
                {
                    "type": "paragraph",
                    "content": [
                        { "type": "text", "text": "The login " },
                        { "type": "text", "text": "fails." }
                    ]
                },
                {
                    "type": "paragraph",
                    "content": [{ "type": "text", "text": "Fix it." }]
                }
            ]
        });
        let body = json!({
            "type": "doc",
            "content": [
                {
                    "type": "paragraph",
                    "content": [{ "type": "text", "text": "Looking into it." }]
                }
            ]
        });
        let issue = issue_with("SAM-123", |issue| {
            issue["fields"]["summary"] = json!("Fix the login");
            issue["fields"]["description"] = description;
            issue["fields"]["status"]["name"] = json!("In Progress");
            issue["fields"]["labels"] = json!(["ui", "bug"]);
            issue["fields"]["comment"]["comments"] = json!([
                {
                    "id": "1",
                    "body": body,
                    "author": {
                        "accountId": "acc-alice",
                        "name": "alice",
                        "displayName": "Alice"
                    },
                    "created": "2026-01-01T10:00:00.000+0000"
                },
                {
                    "id": "2",
                    "body": "  [RUCHE-BOT] internal triage",
                    "author": {
                        "accountId": "acc-alice",
                        "name": "alice",
                        "displayName": "Alice"
                    },
                    "created": "2026-01-01T11:00:00.000+0000"
                },
                {
                    "id": "3",
                    "body": "dependency bump",
                    "author": {
                        "accountId": "ACC-IGNORED-BOT",
                        "name": "Ignored-Bot",
                        "displayName": "Ignored-Bot"
                    },
                    "created": "2026-01-01T12:00:00.000+0000"
                }
            ]);
        });
        let mock = MockJira::with_pages(vec![enhanced_page(vec![issue], None, Some(true))]);
        let source = source_for(&mock);

        let candidates = poll_ok(&source, "project = SAM");

        assert_eq!(candidates.len(), 1);
        let candidate = &candidates[0];
        assert_eq!(candidate.resource_key.to_string(), "jira:SAM-123");
        assert_eq!(
            candidate.payload.get("key").map(String::as_str),
            Some("SAM-123")
        );
        assert_eq!(
            candidate.payload.get("title").map(String::as_str),
            Some("Fix the login")
        );
        let expected_url = format!("{}/browse/SAM-123", mock.base_url());
        assert_eq!(
            candidate.payload.get("url").map(String::as_str),
            Some(expected_url.as_str())
        );
        assert_eq!(
            candidate.reasons,
            ["jira issue matches JQL `project = SAM`".to_owned()]
        );
        assert!(candidate.hydrated.contains("# SAM-123: Fix the login"));
        assert!(
            candidate
                .hydrated
                .contains(&format!("- URL: {expected_url}"))
        );
        assert!(candidate.hydrated.contains("- Status: In Progress"));
        assert!(candidate.hydrated.contains("- Assignee: Alice"));
        assert!(candidate.hydrated.contains("- Labels: bug, ui"));
        assert!(candidate.hydrated.contains("The login fails.\nFix it."));
        assert!(
            candidate
                .hydrated
                .contains("- Alice (2026-01-01T10:00:00.000+0000): Looking into it.")
        );
        assert!(!candidate.hydrated.contains("internal triage"));
        assert!(!candidate.hydrated.contains("dependency bump"));
        assert!(!candidate.hydrated.contains("\"type\""));
    }

    #[test]
    fn adf_bodies_change_the_fingerprint_and_hydrate_as_text() {
        let old = issue_with("SAM-1", |issue| {
            issue["fields"]["description"] = adf("Old description");
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "1",
                "body": adf("Old comment"),
                "author": { "accountId": "acc-alice", "displayName": "Alice" },
                "created": "2026-01-01T00:00:00.000+0000"
            }]);
        });
        let new = issue_with("SAM-1", |issue| {
            issue["fields"]["description"] = adf("New description");
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "1",
                "body": adf("New comment"),
                "author": { "accountId": "acc-alice", "displayName": "Alice" },
                "created": "2026-01-01T00:00:00.000+0000"
            }]);
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![old], None, Some(true)),
            enhanced_page(vec![new], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let old_fingerprint = first_fingerprint(poll_ok(&source, "project = SAM"));
        let candidates = poll_ok(&source, "project = SAM");
        let new_fingerprint = candidates[0].state_fingerprint.clone();

        assert_ne!(old_fingerprint, new_fingerprint);
        assert!(candidates[0].hydrated.contains("New description"));
        assert!(candidates[0].hydrated.contains("New comment"));
        assert!(!candidates[0].hydrated.contains("\"type\""));
    }

    #[test]
    fn an_ignored_authors_comment_does_not_change_the_fingerprint() {
        let base = issue("SAM-1");
        let with_ignored = issue_with("SAM-1", |issue| {
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "99",
                "body": "dependency bump",
                "author": {
                    "accountId": "ACC-IGNORED-BOT",
                    "name": "Ignored-Bot",
                    "displayName": "Ignored-Bot"
                },
                "created": "2026-01-02T00:00:00.000+0000"
            }]);
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![base], None, Some(true)),
            enhanced_page(vec![with_ignored], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&source, "project = SAM"));

        assert_eq!(first, second);
    }

    #[test]
    fn a_persona_prefixed_comment_does_not_change_the_fingerprint() {
        let base = issue("SAM-1");
        let with_persona = issue_with("SAM-1", |issue| {
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "98",
                "body": "   [RUCHE-BOT] internal note",
                "author": { "accountId": "acc-alice", "displayName": "Alice" },
                "created": "2026-01-02T00:00:00.000+0000"
            }]);
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![base], None, Some(true)),
            enhanced_page(vec![with_persona], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&source, "project = SAM"));

        assert_eq!(first, second);
    }

    #[test]
    fn self_authored_comments_are_not_hydrated_and_do_not_rotate_the_fingerprint() {
        let service = identity_with_service("ruche-bot", &["ignored-bot"], Some("ruche-service"));
        let base = issue("SAM-1");
        let with_self_comments = issue_with("SAM-1", |issue| {
            issue["fields"]["comment"]["comments"] = json!([
                {
                    "id": "96",
                    "body": "A persona note without its prefix",
                    "author": {
                        "accountId": "acc-ruche",
                        "name": "ruche-bot",
                        "displayName": "RUCHE-BOT"
                    },
                    "created": "2026-01-02T00:00:00.000+0000"
                },
                {
                    "id": "97",
                    "body": "Automated service triage",
                    "author": {
                        "accountId": "acc-service",
                        "name": "RUCHE-SERVICE",
                        "displayName": "Ruche Service"
                    },
                    "created": "2026-01-02T01:00:00.000+0000"
                }
            ]);
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![base], None, Some(true)),
            enhanced_page(vec![with_self_comments], None, Some(true)),
        ]);
        let source = source_for_identity(&mock, service);

        let first = first_fingerprint(poll_ok(&source, "project = SAM"));
        let candidates = poll_ok(&source, "project = SAM");

        assert_eq!(first, candidates[0].state_fingerprint);
        assert!(!candidates[0].hydrated.contains("A persona note"));
        assert!(!candidates[0].hydrated.contains("Automated service triage"));
    }

    #[test]
    fn a_cloud_service_account_comment_is_ignored_by_display_name_or_account_id() {
        // Jira Cloud authors expose `accountId` and `displayName`, never the
        // login `name`; configure whichever of the two is observable.
        for service in ["Ruche Service", "acc-service"] {
            let identity = identity_with_service("ruche-bot", &["ignored-bot"], Some(service));
            let base = issue("SAM-1");
            let with_service = issue_with("SAM-1", |issue| {
                issue["fields"]["comment"]["comments"] = json!([{
                    "id": "95",
                    "body": "Cloud service triage",
                    "author": {
                        "accountId": "acc-service",
                        "displayName": "Ruche Service"
                    },
                    "created": "2026-01-02T02:00:00.000+0000"
                }]);
            });
            let mock = MockJira::with_pages(vec![
                enhanced_page(vec![base], None, Some(true)),
                enhanced_page(vec![with_service], None, Some(true)),
            ]);
            let source = source_for_identity(&mock, identity);

            let first = first_fingerprint(poll_ok(&source, "project = SAM"));
            let candidates = poll_ok(&source, "project = SAM");

            assert_eq!(
                first, candidates[0].state_fingerprint,
                "service `{service}` must not rotate the fingerprint"
            );
            assert!(
                !candidates[0].hydrated.contains("Cloud service triage"),
                "service `{service}` must not be hydrated"
            );
        }
    }

    #[test]
    fn semantic_changes_rotate_the_fingerprint_but_updated_does_not() {
        let base = issue("SAM-1");
        let touched = issue_with("SAM-1", |issue| {
            issue["fields"]["updated"] = json!("2026-12-31T23:59:59.000+0000");
        });
        let moved = issue_with("SAM-1", |issue| {
            issue["fields"]["status"]["name"] = json!("In Progress");
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![base], None, Some(true)),
            enhanced_page(vec![touched], None, Some(true)),
            enhanced_page(vec![moved], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let base_fingerprint = first_fingerprint(poll_ok(&source, "project = SAM"));
        let touched_fingerprint = first_fingerprint(poll_ok(&source, "project = SAM"));
        let moved_fingerprint = first_fingerprint(poll_ok(&source, "project = SAM"));

        assert_eq!(base_fingerprint, touched_fingerprint);
        assert_ne!(base_fingerprint, moved_fingerprint);
    }

    #[test]
    fn reordering_labels_does_not_change_the_fingerprint() {
        let ordered = issue_with("SAM-1", |issue| {
            issue["fields"]["labels"] = json!(["alpha", "beta", "alpha"]);
        });
        let reordered = issue_with("SAM-1", |issue| {
            issue["fields"]["labels"] = json!(["alpha", "alpha", "beta"]);
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![ordered], None, Some(true)),
            enhanced_page(vec![reordered], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&source, "project = SAM"));

        assert_eq!(first, second);
    }

    #[test]
    fn maps_failures_to_backend_and_malformed_json_to_invalid() {
        let failing = MockJira::start(vec![MockResponse::with_status(
            StatusCode::INTERNAL_SERVER_ERROR,
        )]);
        let source = source_for(&failing);
        let error = source
            .poll(&playbook(), &jira_trigger("project = SAM"))
            .unwrap_err();

        assert!(matches!(error, SourceError::Backend(message) if message.contains("500")));
        let requests = failing.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].path, ENHANCED_SEARCH_PATH);

        let malformed = MockJira::start(vec![MockResponse::ok("{ not json")]);
        let source = source_for(&malformed);
        let error = source
            .poll(&playbook(), &jira_trigger("project = SAM"))
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }

    #[test]
    fn surfaces_the_jira_error_body_without_the_token() {
        let body = format!(
            r#"{{
                "errorMessages": [
                    "Field 'nope' does not exist or you do not have permission to view it."
                ],
                "errors": {{}},
                "echo": "{TOKEN}"
            }}"#
        );
        let mock = MockJira::start(vec![MockResponse::error(StatusCode::BAD_REQUEST, body)]);
        let source = source_for(&mock);

        let error = source
            .poll(&playbook(), &jira_trigger("project = SAM"))
            .unwrap_err();

        let SourceError::Backend(message) = error else {
            panic!("a Jira 400 must be a backend error, got {error:?}");
        };
        assert!(message.contains("HTTP 400 Bad Request"), "{message}");
        assert!(message.contains("Field 'nope' does not exist"), "{message}");
        assert!(!message.contains(TOKEN), "{message}");
        assert!(message.contains("[redacted]"), "{message}");
        assert!(!message.contains('\n'), "{message}");
        assert!(!message.contains("  "), "{message}");
    }

    #[test]
    fn truncates_a_long_error_body() {
        let mock = MockJira::start(vec![MockResponse::error(
            StatusCode::BAD_REQUEST,
            "x".repeat(2_000),
        )]);
        let source = source_for(&mock);

        let error = source
            .poll(&playbook(), &jira_trigger("project = SAM"))
            .unwrap_err();

        let SourceError::Backend(message) = error else {
            panic!("a Jira 400 must be a backend error, got {error:?}");
        };
        assert_eq!(message.matches('x').count(), ERROR_SNIPPET_CHARS);
    }

    #[test]
    fn explicit_json_null_fields_decode_as_empty_values() {
        let nulled = issue_with("SAM-1", |issue| {
            issue["fields"]["summary"] = Value::Null;
            issue["fields"]["labels"] = Value::Null;
            issue["fields"]["comment"] = Value::Null;
        });
        let nulled_comments = issue_with("SAM-2", |issue| {
            issue["fields"]["comment"] = json!({ "comments": null });
        });
        let mock = MockJira::with_pages(vec![enhanced_page(
            vec![nulled, nulled_comments],
            None,
            Some(true),
        )]);
        let source = source_for(&mock);

        let candidates = poll_ok(&source, "project = SAM");

        assert_eq!(candidates.len(), 2);
        assert_eq!(
            candidates[0].payload.get("title").map(String::as_str),
            Some("")
        );
        assert!(candidates[0].hydrated.contains("- Labels: none"));
        assert!(candidates[0].hydrated.contains("## Comments\n\n- none"));
        assert!(candidates[1].hydrated.contains("## Comments\n\n- none"));
    }

    #[test]
    fn flattens_rich_adf_inline_nodes() {
        let issue = issue_with("SAM-1", |issue| {
            issue["fields"]["description"] = rich_adf();
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "1",
                "body": rich_adf(),
                "author": { "accountId": "acc-alice", "displayName": "Alice" },
                "created": "2026-01-01T00:00:00.000+0000"
            }]);
        });
        let mock = MockJira::with_pages(vec![enhanced_page(vec![issue], None, Some(true))]);
        let source = source_for(&mock);

        let candidates = poll_ok(&source, "project = SAM");

        let expected = concat!(
            "Hello @Alice see https://example.test/browse/SAM-1\n",
            "Status: In Progress :rocket:\n",
            "line one\n",
            "line two\n",
            "[smile]"
        );
        assert!(
            candidates[0].hydrated.contains(expected),
            "{}",
            candidates[0].hydrated
        );
        assert!(candidates[0].hydrated.contains(&format!(
            "- Alice (2026-01-01T00:00:00.000+0000): {expected}"
        )));
        assert!(!candidates[0].hydrated.contains("\"type\""));
    }

    #[test]
    fn refuses_a_trigger_of_another_namespace() {
        let mock = MockJira::with_pages(vec![]);
        let source = source_for(&mock);

        let error = source
            .poll(
                &playbook(),
                &TriggerSpec::Cron {
                    schedule: "0 * * * *".to_owned(),
                },
            )
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(message) if message.contains("cron")));
        assert!(mock.requests().is_empty());
    }

    #[test]
    fn rejects_an_issue_without_a_usable_key() {
        for key in ["", "SAM 1"] {
            let mock =
                MockJira::with_pages(vec![enhanced_page(vec![issue(key)], None, Some(true))]);
            let source = source_for(&mock);

            let error = source
                .poll(&playbook(), &jira_trigger("project = SAM"))
                .unwrap_err();

            assert!(
                matches!(error, SourceError::Invalid(_)),
                "key `{key}` must be rejected"
            );
        }
    }

    #[test]
    fn stops_at_the_page_cap() {
        let responses = (0..MAX_PAGES)
            .map(|_| {
                MockResponse::ok(
                    enhanced_page(vec![issue("SAM-1")], Some("next"), Some(false)).to_string(),
                )
            })
            .collect();
        let mock = MockJira::start(responses);
        let source = source_for(&mock);

        let error = source
            .poll(&playbook(), &jira_trigger("project = SAM"))
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(message) if message.contains("100 pages")));
        assert_eq!(mock.requests().len(), MAX_PAGES);
    }

    #[test]
    fn the_source_polls_the_playbook_jira_trigger() {
        let mock =
            MockJira::with_pages(vec![enhanced_page(vec![issue("SAM-7")], None, Some(true))]);
        let source = JiraSource::new(mock.base_url(), None, TOKEN, identity())
            .expect("build the Jira source");
        let playbook = playbook();

        assert_eq!(source.source(), "jira");
        let candidates = source
            .poll(&playbook, &playbook.triggers()[0])
            .expect("the Source polls the playbook trigger");

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].resource_key.to_string(), "jira:SAM-7");
        assert_eq!(mock.requests().len(), 1);
    }

    #[test]
    fn debug_redacts_the_email_and_token() {
        let source = JiraSource::new(
            "http://127.0.0.1:1",
            Some("bot@example.test"),
            "secret-token",
            identity(),
        )
        .expect("build the Jira source");

        let rendered = format!("{source:?}");

        assert!(!rendered.contains("secret-token"));
        assert!(!rendered.contains("bot@example.test"));
        assert!(rendered.contains("[redacted]"));
    }

    #[test]
    fn an_email_and_token_use_http_basic_auth() {
        let mock = MockJira::with_pages(vec![enhanced_page(vec![], None, Some(true))]);
        let source = JiraSource::new(
            mock.base_url(),
            Some("bot@example.test"),
            "api-secret",
            identity(),
        )
        .expect("build the Jira source");

        poll_ok(&source, "project = SAM");

        let requests = mock.requests();
        assert_eq!(requests[0].authorization.as_deref(), Some(BASIC_AUTH));
    }

    #[test]
    fn a_token_with_a_colon_uses_basic_auth() {
        let mock = MockJira::with_pages(vec![enhanced_page(vec![], None, Some(true))]);
        let source = test_source(&mock, "bot@example.test:api-secret", identity());

        poll_ok(&source, "project = SAM");

        let requests = mock.requests();
        assert_eq!(requests[0].authorization.as_deref(), Some(BASIC_AUTH));
    }

    #[test]
    fn normalizes_a_pasted_api_url() {
        for input in [
            "https://example.atlassian.net",
            "https://example.atlassian.net/",
            "https://example.atlassian.net/rest/api",
            "https://example.atlassian.net/rest/api/2",
            "https://example.atlassian.net/rest/api/3",
            "https://example.atlassian.net/rest/api/3/",
            "  https://example.atlassian.net/rest/api/3///  ",
        ] {
            assert_eq!(
                normalize_base_url(input.to_owned()).unwrap(),
                "https://example.atlassian.net",
                "input `{input}`"
            );
        }
    }

    #[test]
    fn rejects_a_base_url_that_is_empty_after_normalization() {
        for input in ["", "   ", "///", "/rest/api", "/rest/api/2", "/rest/api/3"] {
            let error = normalize_base_url(input.to_owned()).unwrap_err();
            assert!(
                matches!(error, SourceError::Invalid(message) if message.contains("base URL is empty")),
                "input `{input}`"
            );
        }
    }

    #[test]
    fn rejects_a_base_url_with_embedded_credentials() {
        for input in [
            "https://bot:api-secret@example.atlassian.net",
            "https://bot:api-secret@example.atlassian.net/rest/api/3/",
            "https://bot@example.atlassian.net",
        ] {
            let error = normalize_base_url(input.to_owned()).unwrap_err();
            let SourceError::Invalid(message) = error else {
                panic!("input `{input}` must be invalid, got {error:?}");
            };
            assert!(
                message.contains("credentials"),
                "input `{input}`: {message}"
            );
            assert!(
                !message.contains("api-secret"),
                "input `{input}`: {message}"
            );
            assert!(!message.contains("bot@"), "input `{input}`: {message}");
        }
    }

    #[test]
    fn a_pasted_api_url_still_targets_the_api_paths() {
        let mock =
            MockJira::with_pages(vec![enhanced_page(vec![issue("SAM-1")], None, Some(true))]);
        let source = JiraSource::new(
            format!("{}/rest/api/3/", mock.base_url()),
            None,
            TOKEN,
            identity(),
        )
        .expect("build the Jira source");

        let candidates = poll_ok(&source, "project = SAM");

        assert_eq!(mock.requests()[0].path, ENHANCED_SEARCH_PATH);
        let expected_url = format!("{}/browse/SAM-1", mock.base_url());
        assert_eq!(
            candidates[0].payload.get("url").map(String::as_str),
            Some(expected_url.as_str())
        );
    }

    #[test]
    fn the_golden_jira_fingerprint_is_pinned() {
        let issue = issue_with("SAM-1", |issue| {
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "1",
                "body": "A relevant comment",
                "author": { "accountId": "acc-alice", "displayName": "Alice" },
                "created": "2026-01-01T00:00:00.000+0000"
            }]);
        });
        let mock = MockJira::with_pages(vec![enhanced_page(vec![issue], None, Some(true))]);
        let source = source_for(&mock);

        let candidates = poll_ok(&source, "project = SAM");

        assert_eq!(
            candidates[0].state_fingerprint.as_str(),
            "5e2f0d8590aae6cfe1c957faad698ceb973791f45753b3bb3039a98d2ec1c732"
        );
    }

    #[test]
    fn the_same_fixture_yields_the_same_fingerprint() {
        let issue = issue_with("SAM-1", |issue| {
            issue["fields"]["comment"]["comments"] = json!([{
                "id": "1",
                "body": "A relevant comment",
                "author": { "accountId": "acc-alice", "displayName": "Alice" },
                "created": "2026-01-01T00:00:00.000+0000"
            }]);
        });
        let mock = MockJira::with_pages(vec![
            enhanced_page(vec![issue.clone()], None, Some(true)),
            enhanced_page(vec![issue], None, Some(true)),
        ]);
        let source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&source, "project = SAM"));

        assert_eq!(first, second);
        assert_eq!(first.as_str().len(), 64);
        assert!(
            first
                .as_str()
                .chars()
                .all(|character| character.is_ascii_digit() || matches!(character, 'a'..='f'))
        );
    }

    fn adf(text: &str) -> Value {
        json!({
            "type": "doc",
            "version": 1,
            "content": [{
                "type": "paragraph",
                "content": [{ "type": "text", "text": text }]
            }]
        })
    }

    /// One paragraph per ADF feature the flattener must render.
    fn rich_adf() -> Value {
        json!({
            "type": "doc",
            "version": 1,
            "content": [
                {
                    "type": "paragraph",
                    "content": [
                        { "type": "text", "text": "Hello " },
                        { "type": "mention", "attrs": { "id": "acc-alice", "text": "@Alice" } },
                        { "type": "text", "text": " see " },
                        {
                            "type": "inlineCard",
                            "attrs": { "url": "https://example.test/browse/SAM-1" }
                        }
                    ]
                },
                {
                    "type": "paragraph",
                    "content": [
                        { "type": "text", "text": "Status: " },
                        {
                            "type": "status",
                            "attrs": { "text": "In Progress", "color": "blue" }
                        },
                        { "type": "text", "text": " " },
                        {
                            "type": "emoji",
                            "attrs": { "shortName": ":rocket:", "text": "Rocket" }
                        }
                    ]
                },
                {
                    "type": "paragraph",
                    "content": [
                        { "type": "text", "text": "line one" },
                        { "type": "hardBreak" },
                        { "type": "text", "text": "line two" }
                    ]
                },
                {
                    "type": "paragraph",
                    "content": [
                        { "type": "emoji", "attrs": { "text": "[smile]" } }
                    ]
                }
            ]
        })
    }

    fn header_value(headers: &HeaderMap, name: header::HeaderName) -> Option<String> {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }

    fn query_param(query: &str, name: &str) -> Option<String> {
        query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            if key == name {
                Some(percent_decode(value))
            } else {
                None
            }
        })
    }

    fn percent_decode(value: &str) -> String {
        let bytes = value.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            match bytes[index] {
                b'+' => {
                    decoded.push(b' ');
                    index += 1;
                }
                b'%' if index + 2 < bytes.len() => {
                    let hex = std::str::from_utf8(&bytes[index + 1..index + 3])
                        .ok()
                        .and_then(|hex| u8::from_str_radix(hex, 16).ok());
                    if let Some(byte) = hex {
                        decoded.push(byte);
                        index += 3;
                    } else {
                        decoded.push(b'%');
                        index += 1;
                    }
                }
                byte => {
                    decoded.push(byte);
                    index += 1;
                }
            }
        }
        String::from_utf8_lossy(&decoded).into_owned()
    }
}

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

use super::SourceFactory;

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

/// Creates one [`JiraSource`] per Playbook.
pub struct JiraFactory {
    base_url: String,
    token: String,
    identity: Identity,
    client: Client,
}

impl JiraFactory {
    /// Build a factory for one Jira instance.
    ///
    /// A token without a colon is sent as `Authorization: Bearer <token>`; a
    /// token containing a colon is treated as `username:secret` and sent with
    /// HTTP Basic authentication, which is how Jira Cloud API tokens work.
    /// The token is never logged and never appears in a `Debug` rendering.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::Invalid`] when `base_url` is empty, and
    /// [`SourceError::Backend`] when the HTTP client cannot be built.
    pub fn new(
        base_url: impl Into<String>,
        token: impl Into<String>,
        identity: Identity,
    ) -> Result<Self, SourceError> {
        let base_url = normalize_base_url(base_url.into())?;
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| {
                SourceError::Backend(format!("cannot build the Jira HTTP client: {error}"))
            })?;
        Ok(Self {
            base_url,
            token: token.into(),
            identity,
            client,
        })
    }
}

impl fmt::Debug for JiraFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JiraFactory")
            .field("base_url", &self.base_url)
            .field("token", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl SourceFactory for JiraFactory {
    fn source(&self) -> &'static str {
        "jira"
    }

    fn open(&self, _playbook: &Playbook) -> Box<dyn SourcePort + Send> {
        Box::new(JiraSource {
            base_url: self.base_url.clone(),
            token: self.token.clone(),
            identity: self.identity.clone(),
            client: self.client.clone(),
        })
    }
}

/// A read-only Source polling one JQL query.
pub struct JiraSource {
    base_url: String,
    token: String,
    identity: Identity,
    client: Client,
}

impl fmt::Debug for JiraSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JiraSource")
            .field("base_url", &self.base_url)
            .field("token", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl SourcePort for JiraSource {
    fn poll(&mut self, trigger: &TriggerSpec) -> Result<Vec<Candidate>, SourceError> {
        let TriggerSpec::Jira { jql } = trigger else {
            return Err(SourceError::Invalid(format!(
                "the jira Source cannot poll a `{}` trigger",
                trigger.source()
            )));
        };
        let blocked: Vec<String> = self
            .identity
            .ignored_authors()
            .iter()
            .map(|author| author.to_lowercase())
            .collect();
        let persona_prefix = format!("[{}]", self.identity.persona().to_lowercase());

        self.search(jql)?
            .into_iter()
            .map(|issue| self.candidate(issue, jql, &persona_prefix, &blocked))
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
        match self.token.split_once(':') {
            Some((username, secret)) => request.basic_auth(username, Some(secret)),
            None => request.bearer_auth(&self.token),
        }
    }

    fn send(&self, request: RequestBuilder) -> Result<Response, SourceError> {
        request
            .send()
            .map_err(|error| SourceError::Backend(format!("the Jira API request failed: {error}")))
    }

    fn read_json(&self, response: Response, status: StatusCode) -> Result<String, SourceError> {
        if !status.is_success() {
            return Err(SourceError::Backend(format!(
                "the Jira API answered HTTP {status}"
            )));
        }
        response.text().map_err(|error| {
            SourceError::Backend(format!("cannot read the Jira API response: {error}"))
        })
    }

    /// Turn one issue into a Candidate.
    fn candidate(
        &self,
        issue: Issue,
        jql: &str,
        persona_prefix: &str,
        blocked: &[String],
    ) -> Result<Candidate, SourceError> {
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
            .filter(|comment| is_relevant(comment, blocked, persona_prefix))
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
    #[serde(default)]
    summary: String,
    #[serde(default)]
    description: Option<Value>,
    #[serde(default)]
    status: Option<Status>,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    assignee: Option<User>,
    #[serde(default)]
    comment: CommentField,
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
    #[serde(default)]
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
fn is_relevant(comment: &Comment, blocked: &[String], persona_prefix: &str) -> bool {
    if let Some(author) = &comment.author
        && author_fields(author).any(|value| {
            blocked
                .iter()
                .any(|ignored| value.to_lowercase() == ignored.as_str())
        })
    {
        return false;
    }
    let body = flatten(comment.body.as_ref());
    !body.trim_start().to_lowercase().starts_with(persona_prefix)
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
    let mut state = String::new();
    push_state_field(&mut state, "version", FINGERPRINT_VERSION);
    push_state_field(&mut state, "key", key);
    push_state_field(&mut state, "status", status);
    for label in labels {
        push_state_field(&mut state, "label", label);
    }
    if let Some(identity) = assignee.and_then(author_identity) {
        push_state_field(&mut state, "assignee", identity);
    }
    push_state_field(&mut state, "summary", summary);
    push_state_field(&mut state, "description", description);
    if let Some(comment) = latest {
        push_state_field(&mut state, "comment.id", &comment.id);
        push_state_field(
            &mut state,
            "comment.author",
            comment
                .author
                .as_ref()
                .and_then(author_identity)
                .unwrap_or(""),
        );
        push_state_field(&mut state, "comment.body", &flatten(comment.body.as_ref()));
    }
    StateFingerprint::from_sha256(state)
}

/// Append one length-prefixed field so values cannot collide on separators.
fn push_state_field(state: &mut String, name: &str, value: &str) {
    state.push_str(name);
    state.push(':');
    state.push_str(&value.len().to_string());
    state.push(':');
    state.push_str(value);
    state.push('\n');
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

/// Trim whitespace and trailing slashes from a Jira base URL.
fn normalize_base_url(base_url: String) -> Result<String, SourceError> {
    let normalized = base_url.trim().trim_end_matches('/').to_owned();
    if normalized.is_empty() {
        return Err(SourceError::Invalid(
            "the Jira base URL is empty".to_owned(),
        ));
    }
    Ok(normalized)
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
        let mut yaml = format!("identity:\n  persona: {persona}\n");
        if !ignored.is_empty() {
            yaml.push_str("  ignored_authors:\n");
            for author in ignored {
                yaml.push_str("    - ");
                yaml.push_str(author);
                yaml.push('\n');
            }
        }
        Config::parse(&yaml)
            .expect("parse the test identity")
            .identity()
            .clone()
    }

    fn identity() -> Identity {
        identity_with("ruche-bot", &["ignored-bot"])
    }

    fn test_source(server: &MockJira, token: &str, identity: Identity) -> JiraSource {
        JiraSource {
            base_url: server.base_url().to_owned(),
            token: token.to_owned(),
            identity,
            client: Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
                .expect("build the test HTTP client"),
        }
    }

    fn source_for(server: &MockJira) -> JiraSource {
        test_source(server, TOKEN, identity())
    }

    fn jira_trigger(jql: &str) -> TriggerSpec {
        TriggerSpec::Jira {
            jql: jql.to_owned(),
        }
    }

    fn poll_ok(source: &mut JiraSource, jql: &str) -> Vec<Candidate> {
        source
            .poll(&jira_trigger(jql))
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
        let mut source = source_for(&mock);

        let candidates = poll_ok(&mut source, "project = SAM");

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
        let mut source = source_for(&mock);

        let candidates = poll_ok(&mut source, "project = SAM");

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
        let mut source = source_for(&mock);

        assert!(poll_ok(&mut source, "project = NOTHING").is_empty());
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
        let mut source = source_for(&mock);

        let candidates = poll_ok(&mut source, "project = SAM");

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
        let mut source = source_for(&mock);

        let old_fingerprint = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let candidates = poll_ok(&mut source, "project = SAM");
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
        let mut source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&mut source, "project = SAM"));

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
        let mut source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&mut source, "project = SAM"));

        assert_eq!(first, second);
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
        let mut source = source_for(&mock);

        let base_fingerprint = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let touched_fingerprint = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let moved_fingerprint = first_fingerprint(poll_ok(&mut source, "project = SAM"));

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
        let mut source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&mut source, "project = SAM"));

        assert_eq!(first, second);
    }

    #[test]
    fn maps_failures_to_backend_and_malformed_json_to_invalid() {
        let failing = MockJira::start(vec![MockResponse::with_status(
            StatusCode::INTERNAL_SERVER_ERROR,
        )]);
        let mut source = source_for(&failing);
        let error = source.poll(&jira_trigger("project = SAM")).unwrap_err();

        assert!(matches!(error, SourceError::Backend(message) if message.contains("500")));
        let requests = failing.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].path, ENHANCED_SEARCH_PATH);

        let malformed = MockJira::start(vec![MockResponse::ok("{ not json")]);
        let mut source = source_for(&malformed);
        let error = source.poll(&jira_trigger("project = SAM")).unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }

    #[test]
    fn refuses_a_trigger_of_another_namespace() {
        let mock = MockJira::with_pages(vec![]);
        let mut source = source_for(&mock);

        let error = source
            .poll(&TriggerSpec::Cron {
                schedule: "0 * * * *".to_owned(),
            })
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(message) if message.contains("cron")));
        assert!(mock.requests().is_empty());
    }

    #[test]
    fn rejects_an_issue_without_a_usable_key() {
        for key in ["", "SAM 1"] {
            let mock =
                MockJira::with_pages(vec![enhanced_page(vec![issue(key)], None, Some(true))]);
            let mut source = source_for(&mock);

            let error = source.poll(&jira_trigger("project = SAM")).unwrap_err();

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
        let mut source = source_for(&mock);

        let error = source.poll(&jira_trigger("project = SAM")).unwrap_err();

        assert!(matches!(error, SourceError::Invalid(message) if message.contains("100 pages")));
        assert_eq!(mock.requests().len(), MAX_PAGES);
    }

    #[test]
    fn factory_opens_a_source_for_the_playbook_jira_trigger() {
        let mock =
            MockJira::with_pages(vec![enhanced_page(vec![issue("SAM-7")], None, Some(true))]);
        let factory =
            JiraFactory::new(mock.base_url(), TOKEN, identity()).expect("build the Jira factory");
        let playbook = Playbook::parse(
            "---\nname: implement\nrunner: shell\non:\n  - source: jira\n    jql: \"project = SAM\"\n---\necho tick\n",
        )
        .expect("parse the test playbook");

        assert_eq!(factory.source(), "jira");
        let mut source = factory.open(&playbook);
        let candidates = source
            .poll(&playbook.triggers()[0])
            .expect("the opened Source polls the playbook trigger");

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].resource_key.to_string(), "jira:SAM-7");
        assert_eq!(mock.requests().len(), 1);
    }

    #[test]
    fn factory_debug_redacts_the_token() {
        let factory = JiraFactory::new("http://127.0.0.1:1", "secret-token", identity())
            .expect("build the Jira factory");

        let rendered = format!("{factory:?}");

        assert!(!rendered.contains("secret-token"));
        assert!(rendered.contains("[redacted]"));
    }

    #[test]
    fn a_token_with_a_colon_uses_basic_auth() {
        let mock = MockJira::with_pages(vec![enhanced_page(vec![], None, Some(true))]);
        let mut source = test_source(&mock, "bot@example.test:api-secret", identity());

        poll_ok(&mut source, "project = SAM");

        let requests = mock.requests();
        let authorization = requests[0]
            .authorization
            .as_deref()
            .expect("the request carries an Authorization header");
        assert!(authorization.starts_with("Basic "));
        assert!(!authorization.contains("api-secret"));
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
        let mut source = source_for(&mock);

        let first = first_fingerprint(poll_ok(&mut source, "project = SAM"));
        let second = first_fingerprint(poll_ok(&mut source, "project = SAM"));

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

//! GitLab merge request Source: one Candidate per matching merge request.
//!
//! The Source is strictly read-only: it sends one GraphQL query (an HTTP POST
//! of a read operation) and never mutates the merge request. The
//! StateFingerprint hashes the semantic state that matters for triggering, so a
//! new head commit, a condition that starts matching or a new human note on an
//! unresolved thread rotates it, while an `updatedAt` bump or a title edit does
//! not.

use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, USER_AGENT};
use serde::{Deserialize, Serialize};

use crate::app::{Clock, SourceError, SourcePort};
use crate::domain::{
    Candidate, DurationSpec, GitlabMrCondition, GitlabMrState, Identity, Playbook, ResourceKey,
    StateFingerprint, TriggerSpec,
};

use super::SourceFactory;

/// Tag mixed into every fingerprint; bumping it rotates every observed state.
const FINGERPRINT_VERSION: &str = "gitlab-mr-state-v1";

/// GraphQL endpoint below the configured GitLab base URL.
const GRAPHQL_PATH: &str = "/api/graphql";

/// Upper bound on GraphQL pages for one poll.
const MAX_PAGES: usize = 100;

/// How long one GraphQL request may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// User agent sent with every GraphQL request.
const RUCHE_USER_AGENT: &str = concat!("ruche/", env!("CARGO_PKG_VERSION"));

/// The read-only query. GitLab merge request states are lowercase enum values;
/// pipeline and detailed merge statuses are uppercase.
const GRAPHQL_QUERY: &str = r#"query($group: ID!, $state: MergeRequestState!, $after: String) {
  group(fullPath: $group) {
    mergeRequests(state: $state, after: $after, first: 100, sort: UPDATED_DESC) {
      pageInfo { hasNextPage endCursor }
      nodes {
        iid title webUrl state sourceBranch targetBranch diffHeadSha
        mergeStatus detailedMergeStatus mergedAt
        author { username }
        project { fullPath }
        headPipeline { status }
        discussions(first: 100) {
          nodes {
            id resolvable resolved
            notes(first: 100) {
              nodes { id body createdAt system author { username } }
            }
          }
        }
      }
    }
  }
}"#;

/// Creates one [`GitlabMrSource`] per Playbook.
pub struct GitlabMrFactory<C> {
    base_url: String,
    token: String,
    identity: Identity,
    clock: Arc<C>,
    client: Client,
}

impl<C> GitlabMrFactory<C>
where
    C: Clock + Send + Sync + 'static,
{
    /// Build a factory talking to `base_url` with a bearer `token`.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError::Invalid`] when the base URL is empty, and
    /// [`SourceError::Backend`] when the HTTP client cannot be built.
    pub fn new(
        base_url: impl Into<String>,
        token: impl Into<String>,
        identity: Identity,
        clock: Arc<C>,
    ) -> Result<Self, SourceError> {
        let base_url = base_url.into();
        let base_url = base_url.trim().trim_end_matches('/').to_owned();
        if base_url.is_empty() {
            return Err(SourceError::Invalid(
                "the GitLab base URL must not be empty".to_owned(),
            ));
        }
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| {
                SourceError::Backend(format!("cannot build the GitLab HTTP client: {error}"))
            })?;
        Ok(Self {
            base_url,
            token: token.into(),
            identity,
            clock,
            client,
        })
    }
}

impl<C> SourceFactory for GitlabMrFactory<C>
where
    C: Clock + Send + Sync + 'static,
{
    fn source(&self) -> &'static str {
        "gitlab.mr"
    }

    fn open(&self, _playbook: &Playbook) -> Box<dyn SourcePort + Send> {
        Box::new(GitlabMrSource {
            base_url: self.base_url.clone(),
            token: self.token.clone(),
            identity: self.identity.clone(),
            clock: Arc::clone(&self.clock),
            client: self.client.clone(),
        })
    }
}

/// A read-only Source for `TriggerSpec::GitlabMr`.
pub struct GitlabMrSource<C> {
    base_url: String,
    token: String,
    identity: Identity,
    clock: Arc<C>,
    client: Client,
}

impl<C> SourcePort for GitlabMrSource<C>
where
    C: Clock + Send + Sync,
{
    fn poll(&mut self, trigger: &TriggerSpec) -> Result<Vec<Candidate>, SourceError> {
        let TriggerSpec::GitlabMr {
            group,
            state,
            match_persona,
            conditions,
            lookback_window,
        } = trigger
        else {
            return Err(SourceError::Invalid(format!(
                "the gitlab.mr Source cannot poll a `{}` trigger",
                trigger.source()
            )));
        };
        if *state == GitlabMrState::Merged && lookback_window.is_none() {
            return Err(SourceError::Invalid(
                "a `gitlab.mr` trigger with `state: merged` requires a lookback window".to_owned(),
            ));
        }

        // Read the clock once so every merge request of one poll uses the same
        // lookback cutoff.
        let now = self.clock.now_secs();
        let nodes = self.fetch_all(group, *state)?;

        let mut candidates = Vec::with_capacity(nodes.len());
        for node in nodes {
            if let Some(candidate) = self.candidate(
                node,
                *state,
                *match_persona,
                conditions,
                *lookback_window,
                now,
            )? {
                candidates.push(candidate);
            }
        }
        Ok(candidates)
    }
}

impl<C> GitlabMrSource<C>
where
    C: Clock + Send + Sync,
{
    /// Fetch every page of merge requests for one group.
    fn fetch_all(
        &self,
        group: &str,
        state: GitlabMrState,
    ) -> Result<Vec<MergeRequestNode>, SourceError> {
        let mut nodes = Vec::new();
        let mut after: Option<String> = None;
        let mut pages = 0usize;
        loop {
            if pages == MAX_PAGES {
                return Err(SourceError::Invalid(format!(
                    "the GitLab merge request query exceeded {MAX_PAGES} pages"
                )));
            }
            let page = self.fetch_page(group, state, after.as_deref())?;
            pages += 1;
            nodes.extend(page.nodes);
            if !page.page_info.has_next_page {
                return Ok(nodes);
            }
            after = Some(
                page.page_info
                    .end_cursor
                    .filter(|cursor| !cursor.trim().is_empty())
                    .ok_or_else(|| {
                        SourceError::Invalid(
                            "the GitLab merge request page has `hasNextPage: true` without an `endCursor`"
                                .to_owned(),
                        )
                    })?,
            );
        }
    }

    /// Send one GraphQL page request.
    fn fetch_page(
        &self,
        group: &str,
        state: GitlabMrState,
        after: Option<&str>,
    ) -> Result<MergeRequestsPage, SourceError> {
        let body = GraphqlRequest {
            query: GRAPHQL_QUERY,
            variables: Variables {
                group,
                state: state_name(state),
                after,
            },
        };
        let response = self
            .client
            .post(format!("{}{GRAPHQL_PATH}", self.base_url))
            .header(AUTHORIZATION, format!("Bearer {}", self.token))
            .header(USER_AGENT, RUCHE_USER_AGENT)
            .json(&body)
            .send()
            .map_err(|error| {
                SourceError::Backend(format!("the GitLab GraphQL request failed: {error}"))
            })?;

        let status = response.status();
        if !status.is_success() {
            return Err(SourceError::Backend(format!(
                "the GitLab GraphQL request returned HTTP {status}"
            )));
        }
        let bytes = response.bytes().map_err(|error| {
            SourceError::Backend(format!(
                "cannot read the GitLab GraphQL response body: {error}"
            ))
        })?;
        let envelope: GraphqlEnvelope = serde_json::from_slice(&bytes).map_err(|error| {
            SourceError::Invalid(format!(
                "cannot decode the GitLab GraphQL response: {error}"
            ))
        })?;
        envelope.into_page()
    }

    /// Turn one merge request node into a Candidate, or skip it.
    fn candidate(
        &self,
        node: MergeRequestNode,
        state: GitlabMrState,
        match_persona: Option<bool>,
        conditions: &[GitlabMrCondition],
        lookback: Option<DurationSpec>,
        now: u64,
    ) -> Result<Option<Candidate>, SourceError> {
        let full_path = node
            .project
            .as_ref()
            .map(|project| project.full_path.trim())
            .filter(|path| !path.is_empty())
            .ok_or_else(|| {
                SourceError::Invalid(
                    "a GitLab merge request is missing its project full path".to_owned(),
                )
            })?;
        let iid = node.iid.parse()?;

        if let Some(author) = &node.author
            && is_ignored(&self.identity, &author.username)
        {
            return Ok(None);
        }

        if match_persona == Some(true) {
            let Some(author) = node
                .author
                .as_ref()
                .map(|author| author.username.as_str())
                .filter(|username| !username.is_empty())
            else {
                return Ok(None);
            };
            if !matches_persona(&self.identity, author) {
                return Ok(None);
            }
        }

        if state == GitlabMrState::Merged {
            let Some(merged_at) = node
                .merged_at
                .as_deref()
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
            else {
                return Ok(None);
            };
            let Some(window) = lookback else {
                return Err(SourceError::Invalid(
                    "a `gitlab.mr` trigger with `state: merged` requires a lookback window"
                        .to_owned(),
                ));
            };
            let cutoff = i128::from(now) - i128::from(window.as_secs());
            if i128::from(merged_at.timestamp()) < cutoff {
                return Ok(None);
            }
        }

        let threads = pending_threads(&node, &self.identity);
        let mut matching = Vec::new();
        for condition in conditions {
            let holds = match condition {
                GitlabMrCondition::PendingThreads => !threads.is_empty(),
                GitlabMrCondition::CiFailed => is_ci_failed(&node),
                GitlabMrCondition::MergeConflict => is_merge_conflict(&node),
            };
            if holds && !matching.contains(condition) {
                matching.push(*condition);
            }
        }

        let reasons: Vec<String> = if conditions.is_empty() {
            vec![state_name(state).to_owned()]
        } else if matching.is_empty() {
            return Ok(None);
        } else {
            matching
                .iter()
                .map(|condition| condition_name(*condition).to_owned())
                .collect()
        };

        let key = ResourceKey::gitlab_mr(full_path, iid).map_err(|error| {
            SourceError::Invalid(format!(
                "invalid GitLab merge request `{full_path}!{iid}`: {error}"
            ))
        })?;

        let mut condition_names: Vec<&str> = matching
            .iter()
            .map(|condition| condition_name(*condition))
            .collect();
        condition_names.sort_unstable();
        condition_names.dedup();
        let head_sha = node.diff_head_sha.as_deref().unwrap_or("");
        let fingerprint = fingerprint(
            full_path,
            iid,
            state_name(state),
            head_sha,
            &condition_names,
            &threads,
        );

        let mut payload = std::collections::BTreeMap::new();
        payload.insert("key".to_owned(), format!("{full_path}!{iid}"));
        payload.insert("title".to_owned(), node.title.clone());
        payload.insert("url".to_owned(), node.web_url.clone());
        payload.insert("source_branch".to_owned(), node.source_branch.clone());
        payload.insert("target_branch".to_owned(), node.target_branch.clone());
        let hydrated = hydrate(&node, state, &threads);

        Ok(Some(Candidate::new(
            key,
            fingerprint,
            reasons,
            payload,
            hydrated,
        )))
    }
}

/// The request body of one GraphQL call.
#[derive(Serialize)]
struct GraphqlRequest<'a> {
    query: &'a str,
    variables: Variables<'a>,
}

#[derive(Serialize)]
struct Variables<'a> {
    group: &'a str,
    state: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<&'a str>,
}

#[derive(Deserialize)]
struct GraphqlEnvelope {
    #[serde(default)]
    data: Option<GraphqlData>,
    #[serde(default)]
    errors: Option<Vec<GraphqlError>>,
}

#[derive(Deserialize)]
struct GraphqlData {
    #[serde(default)]
    group: Option<GraphqlGroup>,
}

#[derive(Deserialize)]
struct GraphqlGroup {
    #[serde(rename = "mergeRequests")]
    merge_requests: MergeRequestsPage,
}

#[derive(Deserialize)]
struct GraphqlError {
    #[serde(default)]
    message: Option<String>,
}

impl GraphqlEnvelope {
    fn into_page(self) -> Result<MergeRequestsPage, SourceError> {
        if let Some(errors) = self.errors.as_ref().filter(|errors| !errors.is_empty()) {
            let messages: Vec<&str> = errors
                .iter()
                .filter_map(|error| error.message.as_deref())
                .collect();
            let detail = if messages.is_empty() {
                "no error message".to_owned()
            } else {
                messages.join("; ")
            };
            return Err(SourceError::Backend(format!(
                "the GitLab GraphQL query returned errors: {detail}"
            )));
        }
        let data = self.data.ok_or_else(|| {
            SourceError::Backend("the GitLab GraphQL response has no `data`".to_owned())
        })?;
        let group = data.group.ok_or_else(|| {
            SourceError::Backend(
                "the GitLab GraphQL response has no `data.group` (unknown group?)".to_owned(),
            )
        })?;
        Ok(group.merge_requests)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MergeRequestsPage {
    page_info: PageInfo,
    #[serde(default)]
    nodes: Vec<MergeRequestNode>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageInfo {
    #[serde(default)]
    has_next_page: bool,
    #[serde(default)]
    end_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MergeRequestNode {
    iid: Iid,
    title: String,
    web_url: String,
    source_branch: String,
    target_branch: String,
    #[serde(default)]
    diff_head_sha: Option<String>,
    #[serde(default)]
    merge_status: Option<String>,
    #[serde(default)]
    detailed_merge_status: Option<String>,
    #[serde(default)]
    merged_at: Option<String>,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    project: Option<Project>,
    #[serde(default)]
    head_pipeline: Option<HeadPipeline>,
    #[serde(default)]
    discussions: Option<Discussions>,
}

/// GitLab reports `iid` as a string in its schema; accept a JSON number too so
/// hand-written responses and older fixtures still decode.
#[derive(Deserialize)]
#[serde(untagged)]
enum Iid {
    String(String),
    Number(u64),
}

impl Iid {
    fn parse(&self) -> Result<u64, SourceError> {
        match self {
            Self::Number(iid) => Ok(*iid),
            Self::String(raw) => raw.trim().parse::<u64>().map_err(|_| {
                SourceError::Invalid(format!(
                    "a GitLab merge request has an invalid `iid` `{raw}`"
                ))
            }),
        }
    }
}

#[derive(Deserialize)]
struct Author {
    username: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Project {
    full_path: String,
}

#[derive(Deserialize)]
struct HeadPipeline {
    #[serde(default)]
    status: Option<String>,
}

#[derive(Deserialize)]
struct Discussions {
    #[serde(default)]
    nodes: Vec<Discussion>,
}

#[derive(Deserialize)]
struct Discussion {
    id: String,
    #[serde(default)]
    resolvable: bool,
    #[serde(default)]
    resolved: bool,
    #[serde(default)]
    notes: Option<Notes>,
}

#[derive(Deserialize)]
struct Notes {
    #[serde(default)]
    nodes: Vec<NoteNode>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NoteNode {
    id: String,
    body: String,
    created_at: String,
    #[serde(default)]
    system: bool,
    #[serde(default)]
    author: Option<Author>,
}

/// One unresolved, resolvable thread that still has at least one human note.
struct PendingThread<'a> {
    id: &'a str,
    human_notes: Vec<&'a NoteNode>,
}

/// The threads that matter: resolvable, still unresolved, with a human note.
///
/// Threads are sorted by id; human notes are sorted chronologically. General
/// discussions, resolved threads, system notes, ignored authors and
/// persona-prefixed replies never count.
fn pending_threads<'a>(node: &'a MergeRequestNode, identity: &Identity) -> Vec<PendingThread<'a>> {
    let Some(discussions) = &node.discussions else {
        return Vec::new();
    };
    let mut threads = Vec::new();
    for discussion in &discussions.nodes {
        if !discussion.resolvable || discussion.resolved {
            continue;
        }
        let Some(notes) = &discussion.notes else {
            continue;
        };
        let mut human_notes: Vec<&NoteNode> = notes
            .nodes
            .iter()
            .filter(|note| is_human_note(note, identity))
            .collect();
        if human_notes.is_empty() {
            continue;
        }
        human_notes.sort_by(|left, right| note_order(left).cmp(&note_order(right)));
        threads.push(PendingThread {
            id: &discussion.id,
            human_notes,
        });
    }
    threads.sort_by(|left, right| left.id.cmp(right.id));
    threads
}

/// Whether a note was written by a human this Source may act on.
fn is_human_note(note: &NoteNode, identity: &Identity) -> bool {
    if note.system {
        return false;
    }
    let Some(author) = note.author.as_ref().map(|author| author.username.trim()) else {
        return false;
    };
    if author.is_empty() || is_ignored(identity, author) {
        return false;
    }
    !starts_with_persona(&note.body, identity.persona())
}

/// Sort key for notes: `(createdAt, id)`, with unparseable dates last.
fn note_order(note: &NoteNode) -> (i64, u32, &str) {
    match DateTime::parse_from_rfc3339(&note.created_at) {
        Ok(created) => (
            created.timestamp(),
            created.timestamp_subsec_nanos(),
            note.id.as_str(),
        ),
        Err(_) => (i64::MAX, u32::MAX, note.id.as_str()),
    }
}

/// Whether a body begins, after leading whitespace, with `[persona]`.
fn starts_with_persona(body: &str, persona: &str) -> bool {
    if persona.is_empty() {
        return false;
    }
    let body = body.trim_start().as_bytes();
    let persona = persona.as_bytes();
    body.len() >= persona.len() + 2
        && body[0] == b'['
        && body[1..=persona.len()].eq_ignore_ascii_case(persona)
        && body[persona.len() + 1] == b']'
}

fn is_ignored(identity: &Identity, username: &str) -> bool {
    identity
        .ignored_authors()
        .iter()
        .any(|ignored| username.eq_ignore_ascii_case(ignored))
}

fn matches_persona(identity: &Identity, username: &str) -> bool {
    username.eq_ignore_ascii_case(identity.persona())
        || identity
            .service_username()
            .is_some_and(|service| username.eq_ignore_ascii_case(service))
}

fn is_ci_failed(node: &MergeRequestNode) -> bool {
    node.head_pipeline
        .as_ref()
        .and_then(|pipeline| pipeline.status.as_deref())
        .is_some_and(|status| status.eq_ignore_ascii_case("FAILED"))
}

fn is_merge_conflict(node: &MergeRequestNode) -> bool {
    node.detailed_merge_status
        .as_deref()
        .is_some_and(|status| status.eq_ignore_ascii_case("CONFLICT"))
        || node
            .merge_status
            .as_deref()
            .is_some_and(|status| status.eq_ignore_ascii_case("cannot_be_merged"))
}

const fn state_name(state: GitlabMrState) -> &'static str {
    match state {
        GitlabMrState::Opened => "opened",
        GitlabMrState::Merged => "merged",
    }
}

const fn condition_name(condition: GitlabMrCondition) -> &'static str {
    match condition {
        GitlabMrCondition::PendingThreads => "pending_threads",
        GitlabMrCondition::CiFailed => "ci_failed",
        GitlabMrCondition::MergeConflict => "merge_conflict",
    }
}

/// Hash the semantic state that matters for triggering.
///
/// Deliberately absent: `updatedAt`, title, description, discussion and note
/// ordering. Fields are length-prefixed in a fixed order so two structurally
/// different observations can never produce the same byte sequence.
fn fingerprint(
    full_path: &str,
    iid: u64,
    state: &str,
    head_sha: &str,
    conditions: &[&str],
    threads: &[PendingThread<'_>],
) -> StateFingerprint {
    let mut encoded = String::new();
    push_field(&mut encoded, "version", FINGERPRINT_VERSION);
    push_field(&mut encoded, "project", full_path);
    push_field(&mut encoded, "iid", &iid.to_string());
    push_field(&mut encoded, "state", state);
    push_field(&mut encoded, "head_sha", head_sha);
    for condition in conditions {
        push_field(&mut encoded, "condition", condition);
    }
    for thread in threads {
        push_field(&mut encoded, "thread", thread.id);
        if let Some(note) = thread.human_notes.last() {
            push_field(&mut encoded, "thread_note", &note.id);
            push_field(&mut encoded, "thread_body", &note.body);
            push_field(
                &mut encoded,
                "thread_author",
                note.author
                    .as_ref()
                    .map(|author| author.username.as_str())
                    .unwrap_or(""),
            );
        }
    }
    StateFingerprint::from_sha256(encoded)
}

fn push_field(buffer: &mut String, name: &str, value: &str) {
    buffer.push_str(name);
    buffer.push(':');
    buffer.push_str(&value.len().to_string());
    buffer.push(':');
    buffer.push_str(value);
    buffer.push('\n');
}

/// Deterministic Markdown handed to the runner.
fn hydrate(node: &MergeRequestNode, state: GitlabMrState, threads: &[PendingThread<'_>]) -> String {
    let ci = node
        .head_pipeline
        .as_ref()
        .and_then(|pipeline| pipeline.status.as_deref())
        .filter(|status| !status.is_empty())
        .unwrap_or("no pipeline");
    let mut hydrated = format!(
        "# {title}\n\n- URL: {url}\n- Branch: {source} -> {target}\n- State: {state}\n- CI: {ci}\n\n## Unresolved threads\n",
        title = node.title,
        url = node.web_url,
        source = node.source_branch,
        target = node.target_branch,
        state = state_name(state),
        ci = ci,
    );
    for thread in threads {
        hydrated.push_str(&format!("\n### {}\n", thread.id));
        let start = thread.human_notes.len().saturating_sub(5);
        for note in &thread.human_notes[start..] {
            hydrated.push_str(&format!(
                "- {author} ({created_at}): {body}\n",
                author = note
                    .author
                    .as_ref()
                    .map(|author| author.username.as_str())
                    .unwrap_or(""),
                created_at = note.created_at,
                body = note.body,
            ));
        }
    }
    hydrated
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode, header};
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use chrono::{SecondsFormat, Utc};
    use serde_json::{Value, json};

    use super::*;
    use crate::adapters::sources::SourceFactory;
    use crate::adapters::sources::test_support::MockServer;
    use crate::domain::{DurationSpec, GitlabMrCondition, GitlabMrState, Playbook};

    const TEST_TOKEN: &str = "test-token";
    const NOW: u64 = 1_780_000_000;

    struct FixedClock(AtomicU64);

    impl FixedClock {
        fn at(seconds: u64) -> Self {
            Self(AtomicU64::new(seconds))
        }
    }

    impl Clock for FixedClock {
        fn now_secs(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    #[derive(Clone)]
    struct RecordedRequest {
        authorization: Option<String>,
        user_agent: Option<String>,
        body: Value,
    }

    type Requests = Arc<Mutex<Vec<RecordedRequest>>>;

    #[derive(Clone)]
    struct Reply {
        status: u16,
        body: String,
    }

    impl Reply {
        fn json(value: Value) -> Self {
            Self {
                status: 200,
                body: value.to_string(),
            }
        }

        fn raw(status: u16, body: impl Into<String>) -> Self {
            Self {
                status,
                body: body.into(),
            }
        }

        fn into_response(self) -> Response {
            let status = StatusCode::from_u16(self.status).expect("valid test status");
            let mut response = self.body.into_response();
            *response.status_mut() = status;
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            );
            response
        }
    }

    #[derive(Clone)]
    struct ServerState {
        replies: Arc<Vec<Reply>>,
        next: Arc<Mutex<usize>>,
        requests: Requests,
    }

    fn mock_gitlab(replies: Vec<Reply>) -> (MockServer, Requests) {
        let requests = Requests::default();
        let state = ServerState {
            replies: Arc::new(replies),
            next: Arc::new(Mutex::new(0)),
            requests: Arc::clone(&requests),
        };
        let router = Router::new()
            .route("/api/graphql", post(handle_graphql))
            .with_state(state);
        (MockServer::start(router), requests)
    }

    async fn handle_graphql(
        State(state): State<ServerState>,
        headers: HeaderMap,
        axum::Json(body): axum::Json<Value>,
    ) -> Response {
        let index = {
            let mut next = state.next.lock().expect("lock the request counter");
            let index = *next;
            *next += 1;
            index
        };
        state
            .requests
            .lock()
            .expect("lock the request log")
            .push(RecordedRequest {
                authorization: headers
                    .get(header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned),
                user_agent: headers
                    .get(header::USER_AGENT)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned),
                body,
            });
        state
            .replies
            .get(index)
            .cloned()
            .unwrap_or_else(|| Reply::json(response(Vec::new(), false, None)))
            .into_response()
    }

    fn two_oh_six() -> String {
        DateTime::<Utc>::from_timestamp(i64::try_from(NOW).expect("test clock fits"), 0)
            .expect("valid test clock")
            .to_rfc3339_opts(SecondsFormat::Secs, true)
    }

    fn identity(persona: &str, ignored: &[&str], service: Option<&str>) -> Identity {
        let mut yaml = format!("persona: {persona}\n");
        if !ignored.is_empty() {
            yaml.push_str("ignored_authors:\n");
            for author in ignored {
                yaml.push_str(&format!("  - {author}\n"));
            }
        }
        if let Some(service) = service {
            yaml.push_str(&format!("service_username: {service}\n"));
        }
        serde_yaml::from_str(&yaml).expect("deserialize the test identity")
    }

    fn trigger(
        state: GitlabMrState,
        match_persona: Option<bool>,
        conditions: &[GitlabMrCondition],
        lookback: Option<DurationSpec>,
    ) -> TriggerSpec {
        TriggerSpec::GitlabMr {
            group: "group/project".to_owned(),
            state,
            match_persona,
            conditions: conditions.to_vec(),
            lookback_window: lookback,
        }
    }

    fn poll_playbook() -> Playbook {
        Playbook::parse(
            "---\nname: maintain\nrunner: shell\non:\n  - source: gitlab.mr\n    group: group/project\n    state: opened\n---\necho maintain\n",
        )
        .expect("parse the test Playbook")
    }

    fn poll_replies(
        replies: Vec<Reply>,
        identity: &Identity,
        now: u64,
        trigger: &TriggerSpec,
    ) -> (Result<Vec<Candidate>, SourceError>, Vec<RecordedRequest>) {
        let (server, requests) = mock_gitlab(replies);
        let factory = GitlabMrFactory::new(
            server.base_url(),
            TEST_TOKEN,
            identity.clone(),
            Arc::new(FixedClock::at(now)),
        )
        .expect("build the GitLab factory");
        let playbook = poll_playbook();
        let mut source = factory.open(&playbook);
        let result = source.poll(trigger);
        let recorded = requests.lock().expect("read the request log").clone();
        (result, recorded)
    }

    fn poll_ok(
        replies: Vec<Reply>,
        identity: &Identity,
        now: u64,
        trigger: &TriggerSpec,
    ) -> (Vec<Candidate>, Vec<RecordedRequest>) {
        let (result, requests) = poll_replies(replies, identity, now, trigger);
        (
            result.unwrap_or_else(|error| panic!("expected a successful poll, got {error}")),
            requests,
        )
    }

    fn base_mr(iid: u64, author: &str) -> Value {
        json!({
            "iid": iid.to_string(),
            "title": format!("Merge request {iid}"),
            "webUrl": format!("https://gitlab.example.com/group/project/-/merge_requests/{iid}"),
            "state": "opened",
            "sourceBranch": format!("feature-{iid}"),
            "targetBranch": "main",
            "diffHeadSha": "head0001",
            "mergeStatus": "can_be_merged",
            "detailedMergeStatus": "MERGEABLE",
            "mergedAt": null,
            "author": { "username": author },
            "project": { "fullPath": "group/project" },
            "headPipeline": { "status": "SUCCESS" },
            "discussions": { "nodes": [] }
        })
    }

    fn note(id: &str, author: &str, body: &str, created_at: &str) -> Value {
        json!({
            "id": id,
            "body": body,
            "createdAt": created_at,
            "system": false,
            "author": { "username": author }
        })
    }

    fn thread(id: &str, resolvable: bool, resolved: bool, notes: Vec<Value>) -> Value {
        json!({
            "id": id,
            "resolvable": resolvable,
            "resolved": resolved,
            "notes": { "nodes": notes }
        })
    }

    fn response(nodes: Vec<Value>, has_next: bool, cursor: Option<&str>) -> Value {
        json!({
            "data": {
                "group": {
                    "mergeRequests": {
                        "pageInfo": { "hasNextPage": has_next, "endCursor": cursor },
                        "nodes": nodes
                    }
                }
            }
        })
    }

    fn key_of(candidate: &Candidate) -> String {
        candidate.resource_key.to_string()
    }

    fn candidate<'a>(candidates: &'a [Candidate], key: &str) -> &'a Candidate {
        candidates
            .iter()
            .find(|candidate| key_of(candidate) == key)
            .unwrap_or_else(|| {
                panic!(
                    "no candidate `{key}` among {:?}",
                    candidates.iter().map(key_of).collect::<Vec<_>>()
                )
            })
    }

    #[test]
    fn collects_every_matching_condition_in_declaration_order() {
        let mut all = base_mr(1, "alice");
        all["headPipeline"]["status"] = json!("FAILED");
        all["detailedMergeStatus"] = json!("CONFLICT");
        all["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![note("n1", "bob", "please fix", "2026-01-01T10:00:00Z")]
        )]);
        let mut conflict = base_mr(2, "alice");
        conflict["detailedMergeStatus"] = json!("CONFLICT");
        let none = base_mr(3, "alice");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(
                vec![all, conflict, none],
                false,
                None,
            ))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[
                    GitlabMrCondition::PendingThreads,
                    GitlabMrCondition::CiFailed,
                    GitlabMrCondition::MergeConflict,
                ],
                None,
            ),
        );

        assert_eq!(candidates.len(), 2);
        assert_eq!(
            candidate(&candidates, "gitlab:mr:group/project!1").reasons,
            ["pending_threads", "ci_failed", "merge_conflict"]
        );
        assert_eq!(
            candidate(&candidates, "gitlab:mr:group/project!2").reasons,
            ["merge_conflict"]
        );
    }

    #[test]
    fn an_empty_condition_list_surfaces_every_remaining_merge_request() {
        let opened = vec![base_mr(1, "alice"), base_mr(2, "bob")];
        let (candidates, _) = poll_ok(
            vec![Reply::json(response(opened, false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        assert_eq!(candidates.len(), 2);
        for candidate in &candidates {
            assert_eq!(candidate.reasons, ["opened"]);
        }

        let mut merged = base_mr(3, "alice");
        merged["mergedAt"] = json!(two_oh_six());
        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![merged], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Merged,
                None,
                &[],
                Some(DurationSpec::from_secs(3_600)),
            ),
        );
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].reasons, ["merged"]);
    }

    #[test]
    fn applies_the_merged_lookback_window_inclusively() {
        let cutoff = i64::try_from(NOW).expect("test clock fits") - 3_600;
        let format = |seconds: i64| {
            DateTime::<Utc>::from_timestamp(seconds, 0)
                .expect("valid timestamp")
                .to_rfc3339_opts(SecondsFormat::Secs, true)
        };
        let mut at_cutoff = base_mr(10, "alice");
        at_cutoff["mergedAt"] = json!(format(cutoff));
        let mut older = base_mr(11, "alice");
        older["mergedAt"] = json!(format(cutoff - 1));

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![at_cutoff, older], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Merged,
                None,
                &[],
                Some(DurationSpec::from_secs(3_600)),
            ),
        );

        assert_eq!(candidates.len(), 1);
        assert_eq!(key_of(&candidates[0]), "gitlab:mr:group/project!10");
    }

    #[test]
    fn opened_ignores_the_lookback_window() {
        let ancient = 1_600_000_000_i64;
        let mut mr = base_mr(12, "alice");
        mr["mergedAt"] = json!(
            DateTime::<Utc>::from_timestamp(ancient, 0)
                .expect("valid timestamp")
                .to_rfc3339_opts(SecondsFormat::Secs, true)
        );

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[],
                Some(DurationSpec::from_secs(1)),
            ),
        );

        assert_eq!(candidates.len(), 1);
    }

    #[test]
    fn merged_without_a_lookback_window_is_invalid() {
        let (result, requests) = poll_replies(
            Vec::new(),
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Merged, None, &[], None),
        );

        assert!(matches!(result, Err(SourceError::Invalid(_))));
        assert!(requests.is_empty());
    }

    #[test]
    fn merged_requests_without_a_usable_merged_at_are_skipped() {
        let missing = base_mr(20, "alice");
        let mut invalid = base_mr(21, "alice");
        invalid["mergedAt"] = json!("not a date");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![missing, invalid], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Merged,
                None,
                &[],
                Some(DurationSpec::from_secs(3_600)),
            ),
        );

        assert!(candidates.is_empty());
    }

    #[test]
    fn skips_merge_requests_authored_by_an_ignored_username() {
        let ignored = base_mr(30, "Dependabot");
        let human = base_mr(31, "alice");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![ignored, human], false, None))],
            &identity("ruche-bot", &["dependabot"], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert_eq!(candidates.len(), 1);
        assert_eq!(key_of(&candidates[0]), "gitlab:mr:group/project!31");
    }

    #[test]
    fn an_ignored_authors_note_never_makes_a_thread_pending_or_rotates_the_fingerprint() {
        let plain = base_mr(32, "alice");
        let mut noted = base_mr(32, "alice");
        noted["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![note(
                "n1",
                "dependabot",
                "automated note",
                "2026-01-01T10:00:00Z"
            )]
        )]);
        let identity = identity("ruche-bot", &["dependabot"], None);

        let (pending, _) = poll_ok(
            vec![Reply::json(response(vec![noted.clone()], false, None))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::PendingThreads],
                None,
            ),
        );
        assert!(pending.is_empty());

        let (plain_candidates, _) = poll_ok(
            vec![Reply::json(response(vec![plain], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        let (noted_candidates, _) = poll_ok(
            vec![Reply::json(response(vec![noted], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        assert_eq!(
            plain_candidates[0].state_fingerprint,
            noted_candidates[0].state_fingerprint
        );
        assert!(!noted_candidates[0].hydrated.contains("automated note"));
    }

    #[test]
    fn match_persona_accepts_the_persona_and_the_service_username() {
        let persona = base_mr(40, "RUCHE-BOT");
        let service = base_mr(41, "Ruche-Service");
        let other = base_mr(42, "someone-else");
        let identity = identity("ruche-bot", &[], Some("ruche-service"));

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(
                vec![persona, service, other],
                false,
                None,
            ))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, Some(true), &[], None),
        );

        assert_eq!(candidates.len(), 2);
        candidate(&candidates, "gitlab:mr:group/project!40");
        candidate(&candidates, "gitlab:mr:group/project!41");
    }

    #[test]
    fn a_persona_prefixed_reply_does_not_make_a_thread_pending_or_rotate_the_fingerprint() {
        let plain = base_mr(50, "alice");
        let mut replied = base_mr(50, "alice");
        replied["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![note(
                "n1",
                "bob",
                "  [RUCHE-BOT] looking into it",
                "2026-01-01T10:00:00Z"
            )]
        )]);
        let identity = identity("ruche-bot", &[], None);

        let (pending, _) = poll_ok(
            vec![Reply::json(response(vec![replied.clone()], false, None))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::PendingThreads],
                None,
            ),
        );
        assert!(pending.is_empty());

        let (plain_candidates, _) = poll_ok(
            vec![Reply::json(response(vec![plain], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        let (replied_candidates, _) = poll_ok(
            vec![Reply::json(response(vec![replied], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        assert_eq!(
            plain_candidates[0].state_fingerprint,
            replied_candidates[0].state_fingerprint
        );
        assert!(!replied_candidates[0].hydrated.contains("looking into it"));
    }

    fn golden_mr() -> Value {
        let mut mr = base_mr(42, "alice");
        mr["title"] = json!("Golden fixture");
        mr["diffHeadSha"] = json!("abc1234");
        mr["headPipeline"]["status"] = json!("FAILED");
        mr["updatedAt"] = json!("2026-01-01T09:00:00Z");
        mr["discussions"]["nodes"] = json!([
            thread(
                "thread-a",
                true,
                false,
                vec![
                    note("n1", "alice", "first", "2026-01-01T10:00:00Z"),
                    note("n2", "bob", "second", "2026-01-01T11:00:00Z"),
                    note("n3", "bob", "[Ruche-Bot] a reply", "2026-01-01T12:00:00Z"),
                    note("n4", "dependabot", "bot noise", "2026-01-01T13:00:00Z"),
                ]
            ),
            thread(
                "thread-b",
                true,
                false,
                vec![note("m1", "alice", "needs work", "2026-01-01T09:00:00Z")]
            ),
        ]);
        mr
    }

    fn golden_fingerprint(mr: Value, conditions: &[GitlabMrCondition]) -> StateFingerprint {
        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &["dependabot"], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, conditions, None),
        );
        assert_eq!(candidates.len(), 1);
        candidates[0].state_fingerprint.clone()
    }

    #[test]
    fn the_golden_fingerprint_is_pinned() {
        let conditions = [
            GitlabMrCondition::PendingThreads,
            GitlabMrCondition::CiFailed,
            GitlabMrCondition::MergeConflict,
        ];
        let fingerprint = golden_fingerprint(golden_mr(), &conditions);

        assert_eq!(
            fingerprint.as_str(),
            "458118b35b61e2bfb4e55585cec7d71c3454d6f5f6526ceaebb58cd76d2dcbb6"
        );
    }

    #[test]
    fn a_new_head_sha_rotates_the_fingerprint() {
        let conditions = [GitlabMrCondition::PendingThreads];
        let first = golden_fingerprint(golden_mr(), &conditions);
        let mut changed = golden_mr();
        changed["diffHeadSha"] = json!("def5678");

        assert_ne!(first, golden_fingerprint(changed, &conditions));
    }

    #[test]
    fn a_new_human_note_or_a_resolved_thread_rotates_the_fingerprint() {
        let conditions = [GitlabMrCondition::PendingThreads];
        let first = golden_fingerprint(golden_mr(), &conditions);

        let mut new_note = golden_mr();
        new_note["discussions"]["nodes"][0]["notes"]["nodes"]
            .as_array_mut()
            .expect("note list")
            .push(note("n5", "carol", "still broken", "2026-01-01T14:00:00Z"));
        assert_ne!(first, golden_fingerprint(new_note, &conditions));

        let mut resolved = golden_mr();
        resolved["discussions"]["nodes"][1]["resolved"] = json!(true);
        assert_ne!(first, golden_fingerprint(resolved, &conditions));
    }

    #[test]
    fn a_new_matching_condition_rotates_the_fingerprint() {
        let conditions = [
            GitlabMrCondition::PendingThreads,
            GitlabMrCondition::MergeConflict,
        ];
        let first = golden_fingerprint(golden_mr(), &conditions);
        let mut conflicting = golden_mr();
        conflicting["detailedMergeStatus"] = json!("CONFLICT");

        assert_ne!(first, golden_fingerprint(conflicting, &conditions));
    }

    #[test]
    fn updated_at_and_title_changes_do_not_rotate_the_fingerprint() {
        let conditions = [GitlabMrCondition::PendingThreads];
        let first = golden_fingerprint(golden_mr(), &conditions);

        let mut updated = golden_mr();
        updated["updatedAt"] = json!("2030-01-01T00:00:00Z");
        assert_eq!(first, golden_fingerprint(updated, &conditions));

        let mut retitled = golden_mr();
        retitled["title"] = json!("Renamed fixture");
        assert_eq!(first, golden_fingerprint(retitled, &conditions));
    }

    #[test]
    fn paginates_and_carries_the_cursor_and_authentication() {
        let page_one = Reply::json(response(vec![base_mr(60, "alice")], true, Some("cursor-2")));
        let page_two = Reply::json(response(vec![base_mr(61, "bob")], false, None));

        let (candidates, requests) = poll_ok(
            vec![page_one, page_two],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert_eq!(candidates.len(), 2);
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].authorization.as_deref(),
            Some("Bearer test-token")
        );
        assert!(
            requests[0]
                .user_agent
                .as_deref()
                .is_some_and(|agent| agent.starts_with("ruche/"))
        );
        assert_eq!(requests[0].body["variables"]["group"], "group/project");
        assert_eq!(requests[0].body["variables"]["state"], "opened");
        assert!(requests[0].body["variables"].get("after").is_none());
        assert_eq!(requests[1].body["variables"]["after"], "cursor-2");
        assert_eq!(requests[1].body["variables"]["group"], "group/project");
        assert_eq!(requests[1].body["variables"]["state"], "opened");
    }

    #[test]
    fn a_numeric_iid_is_accepted_too() {
        let mut mr = base_mr(62, "alice");
        mr["iid"] = json!(62);

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert_eq!(key_of(&candidates[0]), "gitlab:mr:group/project!62");
    }

    #[test]
    fn a_blank_iid_is_invalid() {
        let mut mr = base_mr(63, "alice");
        mr["iid"] = json!("  ");

        let (result, _) = poll_replies(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert!(matches!(result, Err(SourceError::Invalid(_))));
    }

    #[test]
    fn graphql_errors_are_backend_failures_without_the_token() {
        let (result, _) = poll_replies(
            vec![Reply::json(json!({
                "errors": [{ "message": "the group does not exist" }]
            }))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        match result {
            Err(SourceError::Backend(message)) => {
                assert!(message.contains("the group does not exist"));
                assert!(!message.contains(TEST_TOKEN));
            }
            other => panic!("expected a Backend error, got {other:?}"),
        }
    }

    #[test]
    fn malformed_json_is_invalid() {
        let (result, _) = poll_replies(
            vec![Reply::raw(200, "not json")],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert!(matches!(result, Err(SourceError::Invalid(_))));
    }

    #[test]
    fn a_missing_group_is_backend_but_a_malformed_payload_is_invalid() {
        let (missing, _) = poll_replies(
            vec![Reply::json(json!({ "data": { "group": null } }))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        assert!(matches!(missing, Err(SourceError::Backend(_))));

        let (malformed, _) = poll_replies(
            vec![Reply::json(json!({ "data": { "group": {} } }))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        assert!(matches!(malformed, Err(SourceError::Invalid(_))));
    }

    #[test]
    fn a_non_success_status_is_a_backend_failure() {
        let (result, _) = poll_replies(
            vec![Reply::raw(503, "unavailable")],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        match result {
            Err(SourceError::Backend(message)) => {
                assert!(message.contains("503"));
                assert!(!message.contains(TEST_TOKEN));
            }
            other => panic!("expected a Backend error, got {other:?}"),
        }
    }

    #[test]
    fn refuses_a_trigger_of_another_namespace() {
        let (result, requests) = poll_replies(
            Vec::new(),
            &identity("ruche-bot", &[], None),
            NOW,
            &TriggerSpec::Cron {
                schedule: "0 * * * *".to_owned(),
            },
        );

        assert!(matches!(result, Err(SourceError::Invalid(_))));
        assert!(requests.is_empty());
    }

    #[test]
    fn the_factory_opens_a_source_that_polls_the_playbook_trigger() {
        let playbook = Playbook::parse(
            "---\nname: maintain\nrunner: shell\non:\n  - source: gitlab.mr\n    group: group/project\n    state: opened\n    conditions:\n      - pending_threads\n---\necho maintain\n",
        )
        .expect("parse the GitLab Playbook");
        let mut mr = base_mr(70, "alice");
        mr["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![note("n1", "bob", "please fix", "2026-01-01T10:00:00Z")]
        )]);
        let (server, requests) = mock_gitlab(vec![Reply::json(response(vec![mr], false, None))]);
        let factory = GitlabMrFactory::new(
            server.base_url(),
            TEST_TOKEN,
            identity("ruche-bot", &[], None),
            Arc::new(FixedClock::at(NOW)),
        )
        .expect("build the GitLab factory");

        assert_eq!(factory.source(), "gitlab.mr");
        let mut source = factory.open(&playbook);
        let candidates = source.poll(&playbook.triggers()[0]).expect("poll");

        assert_eq!(candidates.len(), 1);
        assert_eq!(key_of(&candidates[0]), "gitlab:mr:group/project!70");
        assert_eq!(requests.lock().expect("read the request log").len(), 1);
    }
}

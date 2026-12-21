//! GitLab merge request Source: one Candidate per matching merge request.
//!
//! The Source is strictly read-only: it sends one GraphQL query (an HTTP POST
//! of a read operation) and never mutates the merge request. The
//! StateFingerprint hashes the semantic state that matters for triggering, so a
//! new head commit, a condition that starts matching or a new human note on an
//! unresolved thread rotates it, while an `updatedAt` bump or a title edit does
//! not. Labels are deliberately absent from the fingerprint, and the
//! configured label filter only decides which merge requests surface: removing
//! and re-adding a label with the same head commit keeps the same fingerprint.
//! A persona-prefixed or self-authored reply settles a thread instead of
//! keeping it pending.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, USER_AGENT};
use serde::{Deserialize, Serialize};

use crate::app::{Clock, SourceError, SourcePort};
use crate::domain::{
    Candidate, DurationSpec, GitlabMrCondition, GitlabMrState, Identity, Playbook, ResourceKey,
    StateFingerprint, TriggerSpec,
};

/// Tag mixed into every fingerprint; bumping it rotates every observed state.
const FINGERPRINT_VERSION: &str = "gitlab-mr-state-v1";

/// GraphQL endpoint below the configured GitLab base URL.
const GRAPHQL_PATH: &str = "/api/graphql";

/// Upper bound on GraphQL pages for one poll.
const MAX_PAGES: usize = 100;

/// How long one GraphQL request may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Upper bound, in characters, of the body excerpt carried by a failed request.
const MAX_ERROR_SNIPPET: usize = 500;

/// User agent sent with every GraphQL request.
const RUCHE_USER_AGENT: &str = concat!("ruche/", env!("CARGO_PKG_VERSION"));

/// The read-only query used when unresolved discussions decide the trigger.
/// GitLab merge request states are lowercase enum values; pipeline and
/// detailed merge statuses are uppercase. Subgroups are always included, and
/// `mergedAfter` is left null by non-merged polls.
///
/// Two caps bound the thread data: `discussions(first: 100)` keeps the first
/// 100 threads of a merge request, and `notes(last: 100)` keeps the newest 100
/// notes of each thread, which is what the pending rule must inspect.
const GRAPHQL_QUERY: &str = r#"query($group: ID!, $state: MergeRequestState!, $after: String, $mergedAfter: Time) {
  group(fullPath: $group) {
    mergeRequests(state: $state, after: $after, first: 100, sort: UPDATED_DESC, includeSubgroups: true, mergedAfter: $mergedAfter) {
      pageInfo { hasNextPage endCursor }
      nodes {
        iid title webUrl state sourceBranch targetBranch diffHeadSha
        mergeStatus detailedMergeStatus mergedAt
        author { username }
        project { fullPath }
        labels { nodes { title } }
        headPipeline { status }
        discussions(first: 100) {
          nodes {
            id resolvable resolved
            notes(last: 100) {
              nodes { id body createdAt system author { username } }
            }
          }
        }
      }
    }
  }
}"#;

/// The same read-only query without `discussions`, for triggers that can never
/// inspect a thread: merged polls and CI or conflict-only conditions.
const GRAPHQL_QUERY_WITHOUT_DISCUSSIONS: &str = r#"query($group: ID!, $state: MergeRequestState!, $after: String, $mergedAfter: Time) {
  group(fullPath: $group) {
    mergeRequests(state: $state, after: $after, first: 100, sort: UPDATED_DESC, includeSubgroups: true, mergedAfter: $mergedAfter) {
      pageInfo { hasNextPage endCursor }
      nodes {
        iid title webUrl state sourceBranch targetBranch diffHeadSha
        mergeStatus detailedMergeStatus mergedAt
        author { username }
        project { fullPath }
        labels { nodes { title } }
        headPipeline { status }
      }
    }
  }
}"#;

/// A read-only Source for `TriggerSpec::GitlabMr`.
pub struct GitlabMrSource<C> {
    base_url: String,
    token: String,
    identity: Identity,
    clock: Arc<C>,
    client: Client,
}

impl<C> GitlabMrSource<C>
where
    C: Clock + Send + Sync + 'static,
{
    /// Build a Source talking to `base_url` with a bearer `token`.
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

impl<C> SourcePort for GitlabMrSource<C>
where
    C: Clock + Send + Sync,
{
    fn source(&self) -> &'static str {
        "gitlab.mr"
    }

    fn poll(
        &self,
        _playbook: &Playbook,
        trigger: &TriggerSpec,
    ) -> Result<Vec<Candidate>, SourceError> {
        let TriggerSpec::GitlabMr {
            group,
            state,
            match_persona,
            conditions,
            labels,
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
        let cutoff = match (*state, lookback_window) {
            (GitlabMrState::Merged, Some(window)) => Some(merged_cutoff(now, *window)),
            _ => None,
        };
        let nodes = self.fetch_all(group, *state, conditions, cutoff)?;

        let mut candidates = Vec::with_capacity(nodes.len());
        for node in nodes {
            if let Some(candidate) =
                self.candidate(node, *state, *match_persona, conditions, labels, cutoff)?
            {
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
        conditions: &[GitlabMrCondition],
        cutoff: Option<u64>,
    ) -> Result<Vec<MergeRequestNode>, SourceError> {
        let mut nodes = Vec::new();
        let mut after: Option<String> = None;
        let merged_after = cutoff.map(rfc3339_seconds);
        let mut pages = 0usize;
        loop {
            if pages == MAX_PAGES {
                return Err(SourceError::Invalid(format!(
                    "the GitLab merge request query exceeded {MAX_PAGES} pages"
                )));
            }
            let page = self.fetch_page(
                group,
                state,
                conditions,
                after.as_deref(),
                merged_after.as_deref(),
            )?;
            pages += 1;
            // GitLab sorts by `UPDATED_DESC`, so a page that already contains a
            // merge request older than the cutoff is as far back as the poll
            // needs to go.
            let reached_cutoff = cutoff
                .is_some_and(|cutoff| page.nodes.iter().any(|node| merged_before(node, cutoff)));
            nodes.extend(page.nodes);
            if reached_cutoff || !page.page_info.has_next_page {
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
        conditions: &[GitlabMrCondition],
        after: Option<&str>,
        merged_after: Option<&str>,
    ) -> Result<MergeRequestsPage, SourceError> {
        let body = GraphqlRequest {
            query: graphql_query(state, conditions),
            variables: Variables {
                group,
                state: state_name(state),
                after,
                merged_after,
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
            let body = response.text().unwrap_or_default();
            let mut message = format!("the GitLab GraphQL request returned HTTP {status}");
            if let Some(snippet) = error_snippet(&body, &self.token) {
                message.push_str(": ");
                message.push_str(&snippet);
            }
            return Err(SourceError::Backend(message));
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
    ///
    /// When `configured_labels` is non-empty, every listed label must be
    /// present on the merge request, compared after trimming and
    /// case-insensitively. Matched labels add `label:<name>` reasons after any
    /// condition or state reason. Merge request labels never enter the
    /// StateFingerprint.
    fn candidate(
        &self,
        node: MergeRequestNode,
        state: GitlabMrState,
        match_persona: Option<bool>,
        conditions: &[GitlabMrCondition],
        configured_labels: &[String],
        cutoff: Option<u64>,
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
            && self.identity.is_ignored_author(&author.username)
        {
            return Ok(None);
        }

        if match_persona == Some(true)
            && !self.identity.title_has_persona(&node.title)
            && !node
                .author
                .as_ref()
                .is_some_and(|author| self.identity.is_self_author(&author.username))
        {
            // A personal-token setup authors its merge requests as the persona
            // itself, while a shared setup tags them in the title.
            return Ok(None);
        }

        if state == GitlabMrState::Merged {
            let Some(cutoff) = cutoff else {
                return Err(SourceError::Invalid(
                    "a `gitlab.mr` trigger with `state: merged` requires a lookback window"
                        .to_owned(),
                ));
            };
            let Some(merged_at) = node
                .merged_at
                .as_deref()
                .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
            else {
                return Ok(None);
            };
            if i128::from(merged_at.timestamp()) < i128::from(cutoff) {
                return Ok(None);
            }
        }

        let labels = merge_request_labels(&node);
        if !configured_labels.is_empty()
            && !configured_labels
                .iter()
                .all(|required| labels.iter().any(|present| same_label(present, required)))
        {
            return Ok(None);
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

        let mut reasons: Vec<String> = if conditions.is_empty() {
            vec![state_name(state).to_owned()]
        } else if matching.is_empty() {
            return Ok(None);
        } else {
            matching
                .iter()
                .map(|condition| condition_name(*condition).to_owned())
                .collect()
        };
        for label in configured_labels {
            reasons.push(format!("label:{}", label.trim()));
        }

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
        // Only a title-tagged match adds a fingerprint field: an author match
        // and a poll without `match_persona` keep the pre-existing encoding.
        let matched_by_title =
            match_persona == Some(true) && self.identity.title_has_persona(&node.title);
        let fingerprint = fingerprint(
            full_path,
            iid,
            state_name(state),
            head_sha,
            matched_by_title,
            &condition_names,
            &threads,
        );

        let mut payload = std::collections::BTreeMap::new();
        payload.insert("key".to_owned(), format!("{full_path}!{iid}"));
        payload.insert("title".to_owned(), node.title.clone());
        payload.insert("url".to_owned(), node.web_url.clone());
        payload.insert("source_branch".to_owned(), node.source_branch.clone());
        payload.insert("target_branch".to_owned(), node.target_branch.clone());
        payload.insert("labels".to_owned(), labels.join(", "));
        let hydrated = hydrate(&node, state, &labels, &threads);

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
    #[serde(rename = "mergedAfter", skip_serializing_if = "Option::is_none")]
    merged_after: Option<&'a str>,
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
    labels: Option<LabelConnection>,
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
struct LabelConnection {
    #[serde(default)]
    nodes: Option<Vec<LabelNode>>,
}

#[derive(Deserialize)]
struct LabelNode {
    #[serde(default)]
    title: String,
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

/// One unresolved, resolvable thread whose latest relevant note is human.
struct PendingThread<'a> {
    id: &'a str,
    notes: Vec<&'a NoteNode>,
}

/// The threads that still need a human answer.
///
/// A thread counts only when it is resolvable and unresolved, and its latest
/// relevant note, ordered by `(createdAt, id)`, is human: not persona-prefixed
/// and not authored by the persona or the service account. A later agent reply
/// settles the thread, which stops the agent from answering itself forever.
/// Threads are sorted by id; notes are sorted chronologically. General
/// discussions, resolved threads, system notes and ignored authors never count.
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
        let mut relevant: Vec<&NoteNode> = notes
            .nodes
            .iter()
            .filter(|note| is_relevant_note(note, identity))
            .collect();
        relevant.sort_by(|left, right| note_order(left).cmp(&note_order(right)));
        if !relevant
            .last()
            .is_some_and(|note| is_human_note(note, identity))
        {
            continue;
        }
        threads.push(PendingThread {
            id: &discussion.id,
            notes: relevant,
        });
    }
    threads.sort_by(|left, right| left.id.cmp(right.id));
    threads
}

/// Whether a non-system note has an author this Source may act on.
fn is_relevant_note(note: &NoteNode, identity: &Identity) -> bool {
    if note.system {
        return false;
    }
    let Some(author) = note.author.as_ref().map(|author| author.username.trim()) else {
        return false;
    };
    !author.is_empty() && !identity.is_ignored_author(author)
}

/// Whether a note is a human answer that leaves the thread pending.
fn is_human_note(note: &NoteNode, identity: &Identity) -> bool {
    is_relevant_note(note, identity)
        && !identity.is_persona_prefixed(&note.body)
        && !note
            .author
            .as_ref()
            .is_some_and(|author| identity.is_self_author(&author.username))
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

/// The merge request's trimmed, non-empty labels, sorted case-insensitively
/// and deduplicated so payload and Hydration output stay deterministic.
fn merge_request_labels(node: &MergeRequestNode) -> Vec<String> {
    let mut labels: Vec<String> = node
        .labels
        .as_ref()
        .and_then(|connection| connection.nodes.as_deref())
        .map(|nodes| {
            nodes
                .iter()
                .map(|label| label.title.trim())
                .filter(|title| !title.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    labels.sort_by(|left, right| {
        left.to_lowercase()
            .cmp(&right.to_lowercase())
            .then_with(|| left.cmp(right))
    });
    labels.dedup_by(|left, right| same_label(left, right));
    labels
}

/// Compare two label titles ignoring surrounding whitespace and case.
fn same_label(left: &str, right: &str) -> bool {
    left.trim().to_lowercase() == right.trim().to_lowercase()
}

fn is_ci_failed(node: &MergeRequestNode) -> bool {
    node.head_pipeline
        .as_ref()
        .and_then(|pipeline| pipeline.status.as_deref())
        .is_some_and(|status| status.eq_ignore_ascii_case("FAILED"))
}

fn is_merge_conflict(node: &MergeRequestNode) -> bool {
    node.detailed_merge_status.as_deref().is_some_and(|status| {
        status.eq_ignore_ascii_case("CONFLICT") || status.eq_ignore_ascii_case("NEED_REBASE")
    }) || node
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

/// The query a poll needs: discussions only when an opened merge request's
/// unresolved threads decide the trigger.
fn graphql_query(state: GitlabMrState, conditions: &[GitlabMrCondition]) -> &'static str {
    let pending_threads = conditions.contains(&GitlabMrCondition::PendingThreads);
    if state == GitlabMrState::Opened && pending_threads {
        GRAPHQL_QUERY
    } else {
        GRAPHQL_QUERY_WITHOUT_DISCUSSIONS
    }
}

/// The earliest `mergedAt`, in Unix seconds, a merged poll accepts.
fn merged_cutoff(now: u64, window: DurationSpec) -> u64 {
    now.saturating_sub(window.as_secs())
}

/// Render a Unix timestamp as RFC 3339 with seconds precision.
fn rfc3339_seconds(seconds: u64) -> String {
    let seconds = i64::try_from(seconds).unwrap_or(i64::MAX);
    DateTime::<Utc>::from_timestamp(seconds, 0)
        .map(|value| value.to_rfc3339_opts(SecondsFormat::Secs, true))
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_owned())
}

/// Whether a node's parsed `mergedAt` falls strictly before `cutoff`.
fn merged_before(node: &MergeRequestNode, cutoff: u64) -> bool {
    node.merged_at
        .as_deref()
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .is_some_and(|merged_at| i128::from(merged_at.timestamp()) < i128::from(cutoff))
}

/// A bounded, single-line, token-free excerpt of a failed response body.
fn error_snippet(body: &str, token: &str) -> Option<String> {
    let mut snippet = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if !token.is_empty() {
        snippet = snippet.replace(token, "[redacted]");
    }
    if snippet.is_empty() {
        return None;
    }
    if snippet.chars().count() > MAX_ERROR_SNIPPET {
        let keep = MAX_ERROR_SNIPPET - 3;
        snippet = snippet.chars().take(keep).collect();
        snippet.push_str("...");
    }
    Some(snippet)
}

/// Hash the semantic state that matters for triggering.
///
/// Deliberately absent: `updatedAt`, the title text, description, discussion
/// and note ordering, and every merge request label. The configured label
/// filter is not part of the fingerprint either, so removing and re-adding a
/// label with the same `diffHeadSha` and threads yields the same fingerprint,
/// while a new `diffHeadSha` or a condition/thread change rotates it. In
/// `match_persona` mode a title-tagged match mixes a canonical
/// `matched_by_title` field, so losing the tag is an observable state change
/// instead of being hidden by the excluded title. That field is absent for
/// author-only and non-persona polls, so their encodings are unchanged; adding
/// it rotates existing title-tagged candidates once at upgrade, which may start
/// one extra Run subject to policy. Fields are length-prefixed in a fixed order
/// so two structurally different observations can never produce the same byte
/// sequence.
fn fingerprint(
    full_path: &str,
    iid: u64,
    state: &str,
    head_sha: &str,
    matched_by_title: bool,
    conditions: &[&str],
    threads: &[PendingThread<'_>],
) -> StateFingerprint {
    let mut builder = StateFingerprint::builder(FINGERPRINT_VERSION);
    builder.field("project", full_path);
    builder.field_display("iid", iid);
    builder.field("state", state);
    builder.field("head_sha", head_sha);
    if matched_by_title {
        builder.field("matched_by_title", "true");
    }
    for condition in conditions {
        builder.field("condition", condition);
    }
    for thread in threads {
        builder.field("thread", thread.id);
        if let Some(note) = thread.notes.last() {
            builder.field("thread_note", &note.id);
            builder.field("thread_body", &note.body);
            builder.field(
                "thread_author",
                note.author
                    .as_ref()
                    .map(|author| author.username.as_str())
                    .unwrap_or(""),
            );
        }
    }
    builder.finish()
}

/// Deterministic Markdown handed to the runner.
fn hydrate(
    node: &MergeRequestNode,
    state: GitlabMrState,
    labels: &[String],
    threads: &[PendingThread<'_>],
) -> String {
    let ci = node
        .head_pipeline
        .as_ref()
        .and_then(|pipeline| pipeline.status.as_deref())
        .filter(|status| !status.is_empty())
        .unwrap_or("no pipeline");
    let labels = if labels.is_empty() {
        "none".to_owned()
    } else {
        labels.join(", ")
    };
    let mut hydrated = format!(
        "# {title}\n\n- URL: {url}\n- Branch: {source} -> {target}\n- State: {state}\n- CI: {ci}\n- Labels: {labels}\n\n## Unresolved threads\n",
        title = node.title,
        url = node.web_url,
        source = node.source_branch,
        target = node.target_branch,
        state = state_name(state),
        ci = ci,
        labels = labels,
    );
    for thread in threads {
        hydrated.push_str(&format!("\n### {}\n", thread.id));
        let start = thread.notes.len().saturating_sub(5);
        for note in &thread.notes[start..] {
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
        trigger_with_labels(state, match_persona, conditions, lookback, &[])
    }

    fn trigger_with_labels(
        state: GitlabMrState,
        match_persona: Option<bool>,
        conditions: &[GitlabMrCondition],
        lookback: Option<DurationSpec>,
        labels: &[&str],
    ) -> TriggerSpec {
        TriggerSpec::GitlabMr {
            group: "group/project".to_owned(),
            state,
            match_persona,
            conditions: conditions.to_vec(),
            labels: labels.iter().map(|label| (*label).to_owned()).collect(),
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
        let source = GitlabMrSource::new(
            server.base_url(),
            TEST_TOKEN,
            identity.clone(),
            Arc::new(FixedClock::at(now)),
        )
        .expect("build the GitLab source");
        let playbook = poll_playbook();
        let result = source.poll(&playbook, trigger);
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

    fn with_labels(mut mr: Value, labels: &[&str]) -> Value {
        mr["labels"] = json!({
            "nodes": labels
                .iter()
                .map(|title| json!({ "title": title }))
                .collect::<Vec<_>>()
        });
        mr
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
    fn merged_pagination_stops_once_a_page_reaches_the_cutoff() {
        let cutoff = i64::try_from(NOW).expect("test clock fits") - 3_600;
        let format = |seconds: i64| {
            DateTime::<Utc>::from_timestamp(seconds, 0)
                .expect("valid timestamp")
                .to_rfc3339_opts(SecondsFormat::Secs, true)
        };
        let mut fresh = base_mr(80, "alice");
        fresh["mergedAt"] = json!(format(cutoff + 60));
        let mut old = base_mr(81, "alice");
        old["mergedAt"] = json!(format(cutoff - 1));
        let page_one = Reply::json(response(vec![fresh, old], true, Some("cursor-2")));

        let (candidates, requests) = poll_ok(
            vec![page_one],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Merged,
                None,
                &[],
                Some(DurationSpec::from_secs(3_600)),
            ),
        );

        assert_eq!(requests.len(), 1, "no second page may be requested");
        assert_eq!(candidates.len(), 1);
        assert_eq!(key_of(&candidates[0]), "gitlab:mr:group/project!80");
        let expected = format(cutoff);
        assert_eq!(
            requests[0].body["variables"]["mergedAfter"].as_str(),
            Some(expected.as_str())
        );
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
    fn labels_filter_requires_every_configured_label_case_insensitively() {
        let matching = with_labels(base_mr(100, "alice"), &["Backend", "Needs Review"]);
        let missing_one = with_labels(base_mr(101, "alice"), &["backend"]);
        let spaced = with_labels(base_mr(102, "alice"), &["  needs review ", "BACKEND"]);
        let unlabeled = base_mr(103, "alice");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(
                vec![matching, missing_one, spaced, unlabeled],
                false,
                None,
            ))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger_with_labels(
                GitlabMrState::Opened,
                None,
                &[],
                None,
                &["backend", "Needs Review"],
            ),
        );

        let keys: Vec<String> = candidates.iter().map(key_of).collect();
        assert_eq!(
            keys,
            ["gitlab:mr:group/project!100", "gitlab:mr:group/project!102"]
        );
        for candidate in &candidates {
            assert_eq!(
                candidate.reasons,
                ["opened", "label:backend", "label:Needs Review"]
            );
        }
    }

    #[test]
    fn label_reasons_follow_condition_reasons_and_payload_lists_all_labels() {
        let mut mr = with_labels(base_mr(104, "alice"), &["zeta", "Alpha", "alpha", " beta "]);
        mr["headPipeline"]["status"] = json!("FAILED");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger_with_labels(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::CiFailed],
                None,
                &["beta", "zeta"],
            ),
        );

        assert_eq!(candidates.len(), 1);
        assert_eq!(
            candidates[0].reasons,
            ["ci_failed", "label:beta", "label:zeta"]
        );
        assert_eq!(
            candidates[0].payload.get("labels").map(String::as_str),
            Some("Alpha, beta, zeta")
        );
        assert!(
            candidates[0]
                .hydrated
                .contains("- Labels: Alpha, beta, zeta"),
            "hydration must list the labels: {}",
            candidates[0].hydrated
        );
    }

    #[test]
    fn omitted_labels_filter_nothing_and_keep_reasons_unchanged() {
        let labeled = with_labels(base_mr(105, "alice"), &["alpha"]);
        let plain = base_mr(106, "alice");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![labeled, plain], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert_eq!(candidates.len(), 2);
        assert_eq!(
            candidate(&candidates, "gitlab:mr:group/project!105").reasons,
            ["opened"]
        );
        assert_eq!(
            candidate(&candidates, "gitlab:mr:group/project!106").reasons,
            ["opened"]
        );
        assert_eq!(
            candidate(&candidates, "gitlab:mr:group/project!105")
                .payload
                .get("labels")
                .map(String::as_str),
            Some("alpha")
        );
        assert_eq!(
            candidate(&candidates, "gitlab:mr:group/project!106")
                .payload
                .get("labels")
                .map(String::as_str),
            Some("")
        );
    }

    #[test]
    fn a_missing_labels_connection_is_tolerated() {
        let mut mr = with_labels(base_mr(107, "alice"), &["alpha"]);
        mr.as_object_mut()
            .expect("merge request object")
            .remove("labels");
        let mut null_nodes = base_mr(108, "alice");
        null_nodes["labels"] = json!({ "nodes": null });

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr, null_nodes], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        assert_eq!(candidates.len(), 2);
        for candidate in &candidates {
            assert_eq!(
                candidate.payload.get("labels").map(String::as_str),
                Some("")
            );
            assert!(candidate.hydrated.contains("- Labels: none"));
        }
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
    fn match_persona_accepts_a_persona_titled_merge_request_from_someone_else() {
        let mut titled = base_mr(43, "alice");
        titled["title"] = json!("[SAM-E] Fix login");
        let authored = base_mr(44, "SAM-E");
        let unrelated = base_mr(45, "bob");
        let identity = identity("SAM-E", &[], None);

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(
                vec![titled, authored, unrelated],
                false,
                None,
            ))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, Some(true), &[], None),
        );

        assert_eq!(candidates.len(), 2);
        candidate(&candidates, "gitlab:mr:group/project!43");
        candidate(&candidates, "gitlab:mr:group/project!44");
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

    #[test]
    fn an_agent_reply_settles_a_thread_but_a_new_head_sha_still_rotates_the_fingerprint() {
        let identity = identity("SAM-E", &[], None);
        let mut baseline = base_mr(51, "alice");
        baseline["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![note("n1", "bob", "please fix", "2026-01-01T10:00:00Z")]
        )]);
        let mut replied = baseline.clone();
        replied["diffHeadSha"] = json!("head0002");
        replied["discussions"]["nodes"][0]["notes"]["nodes"]
            .as_array_mut()
            .expect("note list")
            .push(note("n2", "SAM-E", "[SAM-E] Fixed", "2026-01-01T11:00:00Z"));

        let conditions = [GitlabMrCondition::PendingThreads];
        let (pending, _) = poll_ok(
            vec![Reply::json(response(vec![baseline.clone()], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &conditions, None),
        );
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].reasons, ["pending_threads"]);

        let (settled, _) = poll_ok(
            vec![Reply::json(response(vec![replied.clone()], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &conditions, None),
        );
        assert!(settled.is_empty());

        let mut replied_old_sha = replied.clone();
        replied_old_sha["diffHeadSha"] = json!("head0001");
        let (old_sha, _) = poll_ok(
            vec![Reply::json(response(vec![replied_old_sha], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        let (new_sha, _) = poll_ok(
            vec![Reply::json(response(vec![replied], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );
        assert_ne!(old_sha[0].state_fingerprint, new_sha[0].state_fingerprint);
    }

    #[test]
    fn a_plain_human_reply_keeps_a_thread_pending() {
        let mut mr = base_mr(52, "alice");
        mr["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![
                note("n1", "bob", "please fix", "2026-01-01T10:00:00Z"),
                note("n2", "carol", "still broken", "2026-01-01T11:00:00Z"),
            ]
        )]);

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("SAM-E", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::PendingThreads],
                None,
            ),
        );

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].reasons, ["pending_threads"]);
    }

    #[test]
    fn a_self_authored_reply_settles_a_thread_without_a_persona_prefix() {
        let mut mr = base_mr(53, "alice");
        mr["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![
                note("n1", "bob", "please fix", "2026-01-01T10:00:00Z"),
                note("n2", "SAM-E", "Fixed", "2026-01-01T11:00:00Z"),
            ]
        )]);

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("SAM-E", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::PendingThreads],
                None,
            ),
        );

        assert!(candidates.is_empty());
    }

    #[test]
    fn the_latest_note_is_chosen_by_created_at_regardless_of_list_order() {
        let identity = identity("SAM-E", &[], None);
        let conditions = [GitlabMrCondition::PendingThreads];

        let mut settled = base_mr(54, "alice");
        settled["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![
                note("n2", "SAM-E", "[SAM-E] Fixed", "2026-01-01T11:00:00Z"),
                note("n1", "bob", "please fix", "2026-01-01T10:00:00Z"),
            ]
        )]);
        let (settled_candidates, _) = poll_ok(
            vec![Reply::json(response(vec![settled], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &conditions, None),
        );
        assert!(settled_candidates.is_empty());

        let mut pending = base_mr(55, "alice");
        pending["discussions"]["nodes"] = json!([thread(
            "thread-a",
            true,
            false,
            vec![
                note("n2", "SAM-E", "[SAM-E] Fixed", "2026-01-01T09:00:00Z"),
                note("n1", "bob", "still broken", "2026-01-01T10:00:00Z"),
            ]
        )]);
        let (pending_candidates, _) = poll_ok(
            vec![Reply::json(response(vec![pending], false, None))],
            &identity,
            NOW,
            &trigger(GitlabMrState::Opened, None, &conditions, None),
        );
        assert_eq!(pending_candidates.len(), 1);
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
        golden_fingerprint_with_mode(mr, None, conditions)
    }

    fn golden_fingerprint_with_mode(
        mr: Value,
        match_persona: Option<bool>,
        conditions: &[GitlabMrCondition],
    ) -> StateFingerprint {
        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &["dependabot"], None),
            NOW,
            &trigger(GitlabMrState::Opened, match_persona, conditions, None),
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
            "b3c884671345cbee155f95180c1ce81ff05371fd4e46c3dd41d49e2dcb805444"
        );
    }

    #[test]
    fn only_a_title_match_adds_the_matched_by_title_field() {
        let conditions = [GitlabMrCondition::PendingThreads];
        let plain = golden_fingerprint(golden_mr(), &conditions);

        // An author match in persona mode adds no field: the encoding is the
        // same as a poll without `match_persona`.
        let mut authored = golden_mr();
        authored["author"] = json!({ "username": "RUCHE-BOT" });
        assert_eq!(
            golden_fingerprint_with_mode(authored, Some(true), &conditions),
            plain
        );

        // A title match adds the canonical field and rotates the fingerprint.
        let mut titled = golden_mr();
        titled["title"] = json!("[RUCHE-BOT] Golden fixture");
        assert_ne!(
            golden_fingerprint_with_mode(titled, Some(true), &conditions),
            plain
        );
    }

    #[test]
    fn losing_a_title_tag_rotates_the_fingerprint_in_persona_mode() {
        let identity = identity("SAM-E", &[], None);
        let mut tagged = base_mr(72, "SAM-E");
        tagged["title"] = json!("[SAM-E] Fix login");
        let mut untagged = tagged.clone();
        untagged["title"] = json!("Fix login");

        let poll = |mr: Value| {
            let (candidates, _) = poll_ok(
                vec![Reply::json(response(vec![mr], false, None))],
                &identity,
                NOW,
                &trigger(GitlabMrState::Opened, Some(true), &[], None),
            );
            assert_eq!(candidates.len(), 1);
            candidates[0].state_fingerprint.clone()
        };

        let successful = poll(tagged.clone());
        let without_tag = poll(untagged);
        assert_ne!(
            successful, without_tag,
            "the state after the tag is lost must not collide with the successful title match"
        );
        // Regaining the tag returns to the title-mode fingerprint, which is
        // distinct from the author-only state observed while the tag was gone.
        assert_eq!(successful, poll(tagged));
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
    fn the_label_filter_and_label_changes_keep_the_fingerprint() {
        let conditions = [GitlabMrCondition::PendingThreads];
        let plain = golden_fingerprint(golden_mr(), &conditions);
        let labeled = with_labels(golden_mr(), &["ruche::review", "backend"]);
        assert_eq!(golden_fingerprint(labeled.clone(), &conditions), plain);

        let identity = identity("ruche-bot", &["dependabot"], None);
        let filter = trigger_with_labels(
            GitlabMrState::Opened,
            None,
            &conditions,
            None,
            &["ruche::review"],
        );
        let (filtered, _) = poll_ok(
            vec![Reply::json(response(vec![labeled.clone()], false, None))],
            &identity,
            NOW,
            &filter,
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].state_fingerprint, plain);

        let mut removed = labeled;
        removed["labels"] = json!({ "nodes": [] });
        assert_eq!(golden_fingerprint(removed.clone(), &conditions), plain);

        let mut readded = golden_mr();
        readded["labels"] = json!({ "nodes": [{ "title": "RUCHE::REVIEW" }] });
        assert_eq!(golden_fingerprint(readded.clone(), &conditions), plain);

        let (hidden, _) = poll_ok(
            vec![Reply::json(response(vec![removed], false, None))],
            &identity,
            NOW,
            &filter,
        );
        assert!(hidden.is_empty());
        let (returned, _) = poll_ok(
            vec![Reply::json(response(vec![readded], false, None))],
            &identity,
            NOW,
            &filter,
        );
        assert_eq!(returned.len(), 1);
        assert_eq!(returned[0].state_fingerprint, filtered[0].state_fingerprint);
    }

    #[test]
    fn a_new_head_sha_rotates_the_fingerprint_under_a_label_filter() {
        let identity = identity("ruche-bot", &[], None);
        let trigger = trigger_with_labels(
            GitlabMrState::Opened,
            None,
            &[GitlabMrCondition::PendingThreads],
            None,
            &["ruche::review"],
        );
        let first = with_labels(golden_mr(), &["ruche::review"]);
        let mut second = first.clone();
        second["diffHeadSha"] = json!("def5678");

        let poll = |mr: Value| {
            let (candidates, _) = poll_ok(
                vec![Reply::json(response(vec![mr], false, None))],
                &identity,
                NOW,
                &trigger,
            );
            assert_eq!(candidates.len(), 1);
            candidates[0].state_fingerprint.clone()
        };

        assert_ne!(poll(first), poll(second));
    }

    #[test]
    fn a_new_human_note_or_a_resolved_thread_rotates_the_fingerprint() {
        let conditions = [GitlabMrCondition::PendingThreads];
        // The persona-prefixed reply n3 settles thread-a; a later human note
        // makes both threads pending again, so resolving one still rotates.
        let mut base = golden_mr();
        base["discussions"]["nodes"][0]["notes"]["nodes"]
            .as_array_mut()
            .expect("note list")
            .push(note("n5", "carol", "still broken", "2026-01-01T14:00:00Z"));
        let first = golden_fingerprint(base.clone(), &conditions);

        let mut new_note = base.clone();
        new_note["discussions"]["nodes"][1]["notes"]["nodes"]
            .as_array_mut()
            .expect("note list")
            .push(note("m2", "carol", "also broken", "2026-01-01T15:00:00Z"));
        assert_ne!(first, golden_fingerprint(new_note, &conditions));

        let mut resolved = base;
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
    fn need_rebase_counts_as_a_merge_conflict() {
        let mut mr = base_mr(46, "alice");
        mr["detailedMergeStatus"] = json!("NEED_REBASE");

        let (candidates, _) = poll_ok(
            vec![Reply::json(response(vec![mr], false, None))],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::MergeConflict],
                None,
            ),
        );

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].reasons, ["merge_conflict"]);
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
        assert!(requests[0].body["variables"].get("mergedAfter").is_none());
        assert_eq!(requests[1].body["variables"]["after"], "cursor-2");
        assert_eq!(requests[1].body["variables"]["group"], "group/project");
        assert_eq!(requests[1].body["variables"]["state"], "opened");
    }

    #[test]
    fn the_query_requests_subgroups_and_discussions_only_when_threads_matter() {
        let identity = identity("ruche-bot", &[], None);

        let (_, pending) = poll_ok(
            vec![Reply::json(response(
                vec![base_mr(90, "alice")],
                false,
                None,
            ))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::PendingThreads],
                None,
            ),
        );
        let query = pending[0].body["query"].as_str().expect("query string");
        assert!(query.contains("includeSubgroups: true"));
        assert!(query.contains("discussions(first: 100)"));
        assert!(query.contains("notes(last: 100)"));
        assert!(!query.contains("notes(first: 100)"));

        let mut without_discussions = base_mr(91, "alice");
        without_discussions["headPipeline"]["status"] = json!("FAILED");
        without_discussions
            .as_object_mut()
            .expect("merge request object")
            .remove("discussions");
        let (ci_candidates, ci_requests) = poll_ok(
            vec![Reply::json(response(
                vec![without_discussions],
                false,
                None,
            ))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[
                    GitlabMrCondition::CiFailed,
                    GitlabMrCondition::MergeConflict,
                ],
                None,
            ),
        );
        assert_eq!(ci_candidates.len(), 1);
        let query = ci_requests[0].body["query"].as_str().expect("query string");
        assert!(query.contains("includeSubgroups: true"));
        assert!(!query.contains("discussions"));

        let (_, merged) = poll_ok(
            vec![Reply::json(response(Vec::new(), false, None))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Merged,
                None,
                &[GitlabMrCondition::PendingThreads],
                Some(DurationSpec::from_secs(3_600)),
            ),
        );
        let query = merged[0].body["query"].as_str().expect("query string");
        assert!(query.contains("includeSubgroups: true"));
        assert!(!query.contains("discussions"));
        assert_eq!(merged[0].body["variables"]["state"], "merged");
    }

    #[test]
    fn both_graphql_queries_request_labels() {
        let identity = identity("ruche-bot", &[], None);
        let (_, pending) = poll_ok(
            vec![Reply::json(response(
                vec![base_mr(110, "alice")],
                false,
                None,
            ))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::PendingThreads],
                None,
            ),
        );
        let query = pending[0].body["query"].as_str().expect("query string");
        assert!(query.contains("labels { nodes { title } }"));
        assert!(query.contains("discussions(first: 100)"));

        let (_, ci) = poll_ok(
            vec![Reply::json(response(
                vec![base_mr(111, "alice")],
                false,
                None,
            ))],
            &identity,
            NOW,
            &trigger(
                GitlabMrState::Opened,
                None,
                &[GitlabMrCondition::CiFailed],
                None,
            ),
        );
        let query = ci[0].body["query"].as_str().expect("query string");
        assert!(query.contains("labels { nodes { title } }"));
        assert!(!query.contains("discussions"));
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
                assert!(message.contains("unavailable"));
                assert!(!message.contains(TEST_TOKEN));
            }
            other => panic!("expected a Backend error, got {other:?}"),
        }
    }

    #[test]
    fn a_non_success_status_carries_a_bounded_collapsed_redacted_snippet() {
        let body = format!(
            "  {{\n  \"error\": \"invalid token {TEST_TOKEN}\",\n  \"padding\": \"{}\"\n}}",
            "x".repeat(2_000)
        );
        let (result, _) = poll_replies(
            vec![Reply::raw(401, body)],
            &identity("ruche-bot", &[], None),
            NOW,
            &trigger(GitlabMrState::Opened, None, &[], None),
        );

        match result {
            Err(SourceError::Backend(message)) => {
                assert!(message.contains("401"));
                assert!(!message.contains(TEST_TOKEN));
                assert!(message.contains("[redacted]"));
                let snippet = message
                    .strip_prefix("the GitLab GraphQL request returned HTTP 401 Unauthorized: ")
                    .expect("the backend message carries a snippet");
                assert!(
                    snippet.chars().count() <= 500,
                    "the snippet must stay bounded, got {} chars",
                    snippet.chars().count()
                );
                assert!(snippet.contains("invalid token [redacted]"));
                assert!(!snippet.contains('\n'));
                assert!(!snippet.contains("  "));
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
    fn the_source_polls_the_playbook_trigger() {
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
        let source = GitlabMrSource::new(
            server.base_url(),
            TEST_TOKEN,
            identity("ruche-bot", &[], None),
            Arc::new(FixedClock::at(NOW)),
        )
        .expect("build the GitLab source");

        assert_eq!(source.source(), "gitlab.mr");
        let candidates = source
            .poll(&playbook, &playbook.triggers()[0])
            .expect("poll");

        assert_eq!(candidates.len(), 1);
        assert_eq!(key_of(&candidates[0]), "gitlab:mr:group/project!70");
        assert_eq!(requests.lock().expect("read the request log").len(), 1);
    }
}

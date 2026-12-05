//! Shared HTTP API contract between the Daemon (`axum`) and CLI clients.
//!
//! Routes, environment variable names, default bind parameters and JSON
//! request/response DTOs live here so the server and the client share one
//! definition.

use serde::{Deserialize, Serialize};

use crate::domain::{Correlation, Run, RunState, TriggerAudit, TriggerDecision};

/// Loopback address the Daemon binds to.
pub const DEFAULT_HOST: &str = "127.0.0.1";

/// Default TCP port the Daemon listens on.
pub const DEFAULT_PORT: u16 = 7420;

/// Environment variable holding the Daemon base URL (`$RUCHE_URL`).
pub const RUCHE_URL_ENV: &str = "RUCHE_URL";

/// Environment variable holding the current Run's [`crate::domain::ResourceKey`].
pub const RUCHE_RESOURCE_KEY_ENV: &str = "RUCHE_RESOURCE_KEY";

/// Route for liveness checks.
pub const HEALTH_PATH: &str = "/health";

/// Route returning the JSON Schemas for Playbooks and `config.yaml`.
pub const SCHEMA_PATH: &str = "/api/schema.json";

/// Route for listing Runs.
pub const RUNS_PATH: &str = "/api/runs";

/// Route pattern for fetching one Run by id.
pub const RUN_BY_ID_PATH: &str = "/api/runs/:id";

/// Route for creating and listing Correlations.
pub const CORRELATIONS_PATH: &str = "/api/correlations";

/// Route for listing trigger audits.
pub const AUDITS_PATH: &str = "/api/audits";

/// Default Daemon base URL when `$RUCHE_URL` is not set.
pub fn default_ruche_url() -> String {
    format!("http://{DEFAULT_HOST}:{DEFAULT_PORT}")
}

/// Response body of `GET /health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    /// Liveness status (`"ok"`).
    pub status: String,
}

/// Response body of `GET /api/schema.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemasResponse {
    /// JSON Schema for Playbook frontmatter.
    pub playbook: serde_json::Value,
    /// JSON Schema for `config.yaml`.
    pub config: serde_json::Value,
}

/// Query parameters for `GET /api/runs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunsQuery {
    /// Optional Playbook name filter.
    #[serde(default)]
    pub playbook: Option<String>,
    /// Optional canonical [`crate::domain::ResourceKey`] filter.
    #[serde(default)]
    pub resource_key: Option<String>,
}

/// JSON representation of one [`Run`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunDto {
    /// Run identifier.
    pub id: String,
    /// Playbook name.
    pub playbook: String,
    /// Declared runner kind (`opencode` or `shell`).
    pub runner_kind: String,
    /// Session identifier inside the Harness, when present.
    pub harness_session_id: Option<String>,
    /// Canonical resource key.
    pub resource_key: String,
    /// Observed state fingerprint.
    pub state_fingerprint: String,
    /// State label (`active`, `succeeded`, `completed_with_hook_error`,
    /// `failed`, `timed_out`, `interrupted`, `cancelled`).
    pub state: String,
    /// Active phase or failure phase, when applicable.
    pub phase: Option<String>,
    /// Start timestamp in seconds since the Unix epoch.
    pub started_at: u64,
    /// End timestamp in seconds since the Unix epoch, when terminal.
    pub ended_at: Option<u64>,
    /// Optional one-line outcome summary.
    pub summary: Option<String>,
    /// Error or hook error detail, when applicable.
    pub error: Option<String>,
    /// Tokens measured by the Harness, when it reports them.
    pub tokens: Option<u64>,
    /// Cost measured by the Harness, when it reports it.
    pub cost: Option<f64>,
}

impl From<&Run> for RunDto {
    fn from(run: &Run) -> Self {
        let state = run.state();
        let (summary, error) = match state {
            RunState::Succeeded { summary, .. } => (summary.clone(), None),
            RunState::CompletedWithHookError {
                summary,
                hook_error,
                ..
            } => (summary.clone(), Some(hook_error.clone())),
            RunState::Failed { error, .. } => (None, Some(error.clone())),
            _ => (None, None),
        };
        let phase = match state {
            RunState::Active { phase } => Some(phase.as_str().to_owned()),
            RunState::Failed { phase, .. } | RunState::TimedOut { phase, .. } => {
                Some(phase.as_str().to_owned())
            }
            _ => None,
        };

        Self {
            id: run.id().to_string(),
            playbook: run.playbook().to_owned(),
            runner_kind: run.runner_kind().to_owned(),
            harness_session_id: run.harness_session_id().map(str::to_owned),
            resource_key: run.resource_key().to_string(),
            state_fingerprint: run.state_fingerprint().to_string(),
            state: state.label().to_owned(),
            phase,
            started_at: run.started_at(),
            ended_at: state.ended_at(),
            summary,
            error,
            tokens: run.tokens(),
            cost: run.cost(),
        }
    }
}

/// Request body of `POST /api/correlations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateCorrelationRequest {
    /// Pointing resource key.
    pub from: String,
    /// Linked resource key.
    pub to: String,
}

/// Query parameters of `GET /api/correlations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorrelationsQuery {
    /// Resource key to look up on either side of a Correlation.
    pub resource_key: String,
}

/// JSON representation of one [`Correlation`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorrelationDto {
    /// Pointing resource key.
    pub from: String,
    /// Linked resource key.
    pub to: String,
}

impl From<&Correlation> for CorrelationDto {
    fn from(correlation: &Correlation) -> Self {
        Self {
            from: correlation.from.to_string(),
            to: correlation.to.to_string(),
        }
    }
}

/// Query parameters of `GET /api/audits`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditsQuery {
    /// Optional Playbook name filter.
    #[serde(default)]
    pub playbook: Option<String>,
}

/// JSON representation of one [`TriggerAudit`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditDto {
    /// Playbook that evaluated the Candidate.
    pub playbook: String,
    /// Observed resource key.
    pub resource_key: String,
    /// Observed state fingerprint.
    pub state_fingerprint: String,
    /// Evaluation timestamp in seconds since the Unix epoch.
    pub evaluated_at: u64,
    /// Decision recorded by the engine.
    pub decision: TriggerDecision,
    /// Started Run id when the decision fired.
    pub run_id: Option<String>,
}

impl From<&TriggerAudit> for AuditDto {
    fn from(audit: &TriggerAudit) -> Self {
        Self {
            playbook: audit.playbook.clone(),
            resource_key: audit.resource_key.to_string(),
            state_fingerprint: audit.state_fingerprint.to_string(),
            evaluated_at: audit.evaluated_at,
            decision: audit.decision.clone(),
            run_id: audit.run_id.as_ref().map(ToString::to_string),
        }
    }
}

/// Standard JSON error envelope returned by the HTTP API on 4xx/5xx responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorResponse {
    /// Human-readable error message.
    pub error: String,
}

//! Shared HTTP API contract between the Daemon (`axum`) and CLI clients.
//!
//! Routes, environment variable names, default bind parameters and JSON
//! request/response DTOs live here so the HTTP listener and the CLI client
//! share one definition.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::{
    ActivePhase, Correlation, FailurePhase, ResourceKey, Run, RunId, RunSpec, RunState, RunnerKind,
    StateFingerprint, TriggerAudit, TriggerDecision,
};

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

/// Route reporting which state directory the Daemon owns.
pub const STATE_PATH: &str = "/api/state";

/// Route for listing Runs.
pub const RUNS_PATH: &str = "/api/runs";

/// Route pattern for fetching one Run by id.
pub const RUN_BY_ID_PATH: &str = "/api/runs/:id";

/// Route pattern for fetching one Run's transcript by id.
pub const RUN_TRANSCRIPT_PATH: &str = "/api/runs/:id/transcript";

/// Route pattern for cancelling one active Run by id.
pub const RUN_CANCEL_PATH: &str = "/api/runs/:id/cancel";

/// Route pattern for manually starting a Playbook against one ResourceKey.
pub const PLAYBOOK_RUN_PATH: &str = "/api/playbooks/:name/run";

/// Route pattern for resetting one Playbook and ResourceKey's Run budget.
pub const PLAYBOOK_RESET_BUDGET_PATH: &str = "/api/playbooks/:name/reset-budget";

/// Route for reloading Playbooks from the Daemon's directory.
pub const RELOAD_PATH: &str = "/api/reload";

/// Route for creating and listing Correlations.
pub const CORRELATIONS_PATH: &str = "/api/correlations";

/// Route for listing trigger audits.
pub const AUDITS_PATH: &str = "/api/audits";

/// Default Daemon base URL when `$RUCHE_URL` is not set.
pub fn default_ruche_url() -> String {
    format!("http://{DEFAULT_HOST}:{DEFAULT_PORT}")
}

/// The route path cancelling one Run by id.
pub fn run_cancel_path(id: &RunId) -> String {
    format!("{RUNS_PATH}/{id}/cancel")
}

/// The route path manually running one Playbook by name.
pub fn playbook_run_path(name: &str) -> String {
    format!("/api/playbooks/{name}/run")
}

/// The route path resetting one Playbook and ResourceKey's Run budget.
pub fn playbook_reset_budget_path(name: &str) -> String {
    format!("/api/playbooks/{name}/reset-budget")
}

/// Response body of `GET /health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    /// Liveness status (`"ok"`).
    pub status: String,
}

/// Response body of `GET /api/state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateResponse {
    /// Canonical path of the `.ruche/` directory the Daemon owns.
    pub state_dir: String,
    /// Whether a Run currently holds the single execution slot.
    pub active_run: bool,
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

        Self {
            id: run.id().to_string(),
            playbook: run.playbook().to_owned(),
            runner_kind: run.runner_kind().as_str().to_owned(),
            harness_session_id: run.harness_session_id().map(str::to_owned),
            resource_key: run.resource_key().to_string(),
            state_fingerprint: run.state_fingerprint().to_string(),
            state: state.label().to_owned(),
            phase: state.phase_str().map(str::to_owned),
            started_at: run.started_at(),
            ended_at: state.ended_at(),
            summary: state.summary().map(str::to_owned),
            error: state.error_detail().map(str::to_owned),
            tokens: run.tokens(),
            cost: run.cost(),
        }
    }
}

/// One bounded entry of a Run's transcript.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptEntryDto {
    /// Runner that produced the entry (`shell` or `opencode`).
    pub runner: String,
    /// Stream label (`stdout`, `stderr`, `status` or `truncated`).
    pub stream: String,
    /// Bounded observed text.
    pub text: String,
    /// Whether this entry's text was cut to the per-entry bound.
    pub truncated: bool,
}

/// Response body of `GET /api/runs/:id/transcript`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscriptDto {
    /// Run identifier.
    pub run_id: String,
    /// Whether a non-empty transcript is stored for the Run.
    pub exists: bool,
    /// Whether the transcript or an entry was cut at a cap.
    pub truncated: bool,
    /// Bounded entries in observation order.
    pub entries: Vec<TranscriptEntryDto>,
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

impl TryFrom<&RunDto> for Run {
    type Error = DtoError;

    fn try_from(dto: &RunDto) -> Result<Self, Self::Error> {
        let context = |message: String| DtoError(format!("run `{}`: {message}", dto.id));
        let id = RunId::new(&dto.id).map_err(|error| context(error.to_string()))?;
        let runner_kind = RunnerKind::parse(&dto.runner_kind)
            .ok_or_else(|| context(format!("unknown runner `{}`", dto.runner_kind)))?;
        let resource_key = dto
            .resource_key
            .parse::<ResourceKey>()
            .map_err(|error| context(error.to_string()))?;
        let state_fingerprint = StateFingerprint::new(&dto.state_fingerprint)
            .map_err(|error| context(error.to_string()))?;
        let state = decode_dto_state(dto).map_err(context)?;

        Run::restore(
            RunSpec {
                id,
                playbook: &dto.playbook,
                runner_kind,
                harness_session_id: dto.harness_session_id.as_deref(),
                resource_key,
                state_fingerprint,
                started_at: dto.started_at,
                tokens: dto.tokens,
                cost: dto.cost,
            },
            state,
        )
        .map_err(|error| context(error.to_string()))
    }
}

fn decode_dto_state(dto: &RunDto) -> Result<RunState, String> {
    let ended = || dto.ended_at.ok_or_else(|| "missing ended_at".to_owned());
    let failure_phase = || {
        dto.phase
            .as_deref()
            .and_then(FailurePhase::parse)
            .ok_or_else(|| match dto.phase.as_deref() {
                Some(label) => format!("unknown failure phase `{label}`"),
                None => "missing failure phase".to_owned(),
            })
    };

    Ok(match dto.state.as_str() {
        "active" => RunState::Active {
            phase: dto
                .phase
                .as_deref()
                .and_then(ActivePhase::parse)
                .ok_or_else(|| match dto.phase.as_deref() {
                    Some(label) => format!("unknown active phase `{label}`"),
                    None => "missing active phase".to_owned(),
                })?,
        },
        "succeeded" => RunState::Succeeded {
            ended_at: ended()?,
            summary: dto.summary.clone(),
        },
        "completed_with_hook_error" => RunState::CompletedWithHookError {
            ended_at: ended()?,
            summary: dto.summary.clone(),
            hook_error: dto
                .error
                .clone()
                .ok_or_else(|| "missing hook error".to_owned())?,
        },
        "failed" => RunState::Failed {
            ended_at: ended()?,
            phase: failure_phase()?,
            error: dto.error.clone().unwrap_or_default(),
        },
        "timed_out" => RunState::TimedOut {
            ended_at: ended()?,
            phase: failure_phase()?,
        },
        "interrupted" => RunState::Interrupted { ended_at: ended()? },
        "cancelled" => RunState::Cancelled { ended_at: ended()? },
        other => return Err(format!("unknown state `{other}`")),
    })
}

impl TryFrom<&AuditDto> for TriggerAudit {
    type Error = DtoError;

    fn try_from(dto: &AuditDto) -> Result<Self, Self::Error> {
        let context = |message: String| {
            DtoError(format!(
                "trigger audit of `{}` by `{}`: {message}",
                dto.resource_key, dto.playbook
            ))
        };
        let resource_key = dto
            .resource_key
            .parse::<ResourceKey>()
            .map_err(|error| context(error.to_string()))?;
        let state_fingerprint = StateFingerprint::new(&dto.state_fingerprint)
            .map_err(|error| context(error.to_string()))?;
        let run_id = dto
            .run_id
            .as_deref()
            .map(RunId::new)
            .transpose()
            .map_err(|error| context(error.to_string()))?;

        Ok(TriggerAudit::new(
            dto.playbook.clone(),
            resource_key,
            state_fingerprint,
            dto.evaluated_at,
            dto.decision.clone(),
            run_id,
        ))
    }
}

impl TryFrom<&CorrelationDto> for Correlation {
    type Error = DtoError;

    fn try_from(dto: &CorrelationDto) -> Result<Self, Self::Error> {
        let from = dto
            .from
            .parse::<ResourceKey>()
            .map_err(|error| DtoError(format!("correlation source `{}`: {error}", dto.from)))?;
        let to = dto
            .to
            .parse::<ResourceKey>()
            .map_err(|error| DtoError(format!("correlation target `{}`: {error}", dto.to)))?;
        Ok(Correlation::new(from, to))
    }
}

/// Why a JSON payload from the Daemon is not a valid domain value.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid daemon payload: {0}")]
pub struct DtoError(String);

/// Request body of `POST /api/playbooks/:name/run`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerRunRequest {
    /// Canonical ResourceKey the manual Run works on.
    pub resource_key: String,
}

/// Request body of `POST /api/playbooks/:name/reset-budget`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetBudgetRequest {
    /// Canonical ResourceKey whose Run budget is reset.
    pub resource_key: String,
}

/// Query parameters of `GET /api/playbooks/:name/reset-budget`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetResetQuery {
    /// Canonical ResourceKey to look up.
    pub resource_key: String,
}

/// JSON representation of a Playbook/ResourceKey budget reset marker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetResetDto {
    /// Playbook name.
    pub playbook: String,
    /// Canonical ResourceKey.
    pub resource_key: String,
    /// Newest reset instant in seconds since the Unix epoch, when one exists.
    pub reset_at: Option<u64>,
}

/// Response body of `POST /api/reload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadResponse {
    /// Names of the Playbooks now active, in sorted path order.
    pub playbooks: Vec<String>,
}

/// One Playbook file error in a rejected reload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadFileErrorDto {
    /// Offending file (or directory).
    pub path: String,
    /// Why loading that file failed.
    pub error: String,
}

/// Response body of a rejected `POST /api/reload` (422).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadErrorResponse {
    /// Human-readable summary.
    pub error: String,
    /// Per-file validation errors.
    pub errors: Vec<ReloadFileErrorDto>,
}

/// Standard JSON error envelope returned by the HTTP API on 4xx/5xx responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorResponse {
    /// Human-readable error message.
    pub error: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        FailurePhase, ResourceKey, RunId, RunSpec, RunState, RunnerKind, StateFingerprint,
    };

    fn run(id: &str, state: RunState) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(id).unwrap(),
                playbook: "implement-ticket",
                runner_kind: RunnerKind::Opencode,
                harness_session_id: Some("session-1"),
                resource_key: ResourceKey::jira("SAM-123").unwrap(),
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at: 100,
                tokens: None,
                cost: None,
            },
            state,
        )
        .unwrap()
    }

    #[test]
    fn run_dto_projects_the_state_accessors() {
        let succeeded = RunDto::from(&run(
            "run-ok",
            RunState::Succeeded {
                ended_at: 200,
                summary: Some("done".to_owned()),
            },
        ));
        assert_eq!(succeeded.state, "succeeded");
        assert_eq!(succeeded.phase, None);
        assert_eq!(succeeded.summary.as_deref(), Some("done"));
        assert_eq!(succeeded.error, None);
        assert_eq!(succeeded.ended_at, Some(200));

        let hook = RunDto::from(&run(
            "run-hook",
            RunState::CompletedWithHookError {
                ended_at: 210,
                summary: Some("pushed".to_owned()),
                hook_error: "notify failed".to_owned(),
            },
        ));
        assert_eq!(hook.state, "completed_with_hook_error");
        assert_eq!(hook.phase, None);
        assert_eq!(hook.summary.as_deref(), Some("pushed"));
        assert_eq!(hook.error.as_deref(), Some("notify failed"));

        let failed = RunDto::from(&run(
            "run-failed",
            RunState::Failed {
                ended_at: 220,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        ));
        assert_eq!(failed.state, "failed");
        assert_eq!(failed.phase.as_deref(), Some("runner"));
        assert_eq!(failed.summary, None);
        assert_eq!(failed.error.as_deref(), Some("boom"));

        let timed_out = RunDto::from(&run(
            "run-timeout",
            RunState::TimedOut {
                ended_at: 230,
                phase: FailurePhase::HookBefore,
            },
        ));
        assert_eq!(timed_out.state, "timed_out");
        assert_eq!(timed_out.phase.as_deref(), Some("hook_before"));
        assert_eq!(timed_out.summary, None);
        assert_eq!(timed_out.error, None);
    }

    #[test]
    fn run_dto_round_trips_through_the_domain() {
        let original = run(
            "run-ok",
            RunState::Succeeded {
                ended_at: 200,
                summary: Some("done".to_owned()),
            },
        );
        let dto = RunDto::from(&original);
        assert_eq!(Run::try_from(&dto).unwrap(), original);

        let failed = run(
            "run-failed",
            RunState::Failed {
                ended_at: 220,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        );
        let dto = RunDto::from(&failed);
        assert_eq!(Run::try_from(&dto).unwrap(), failed);
    }

    #[test]
    fn a_run_dto_with_an_unknown_state_is_rejected() {
        let mut dto = RunDto::from(&run(
            "run-1",
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        ));
        dto.state = "exploded".to_owned();

        let error = Run::try_from(&dto).unwrap_err();
        assert!(error.to_string().contains("exploded"), "{error}");
    }

    #[test]
    fn audit_and_correlation_dtos_round_trip_through_the_domain() {
        let audit = TriggerAudit::new(
            "deploy",
            ResourceKey::jira("SAM-1").unwrap(),
            StateFingerprint::new("fp-1").unwrap(),
            100,
            TriggerDecision::Fire { attempt: 1 },
            Some(RunId::new("run-1").unwrap()),
        );
        let dto = AuditDto::from(&audit);
        assert_eq!(TriggerAudit::try_from(&dto).unwrap(), audit);

        let correlation = Correlation::new(
            ResourceKey::jira("SAM-1").unwrap(),
            ResourceKey::gitlab_mr("group/project", 7).unwrap(),
        );
        let dto = CorrelationDto::from(&correlation);
        assert_eq!(Correlation::try_from(&dto).unwrap(), correlation);
    }

    #[test]
    fn run_dto_keeps_the_typed_runner_and_usage() {
        let mut run = run(
            "run-usage",
            RunState::Failed {
                ended_at: 200,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        );
        run.record_usage(Some(1_500), Some(0.0042)).unwrap();

        let dto = RunDto::from(&run);
        assert_eq!(dto.id, "run-usage");
        assert_eq!(dto.playbook, "implement-ticket");
        assert_eq!(dto.runner_kind, "opencode");
        assert_eq!(dto.harness_session_id.as_deref(), Some("session-1"));
        assert_eq!(dto.resource_key, "jira:SAM-123");
        assert_eq!(dto.state_fingerprint, "fp-1");
        assert_eq!(dto.started_at, 100);
        assert_eq!(dto.tokens, Some(1_500));
        assert_eq!(dto.cost, Some(0.0042));
    }
}

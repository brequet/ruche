//! `axum` HTTP listener for the Daemon.

use std::sync::{Arc, Mutex};

use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::adapters::api::{
    AUDITS_PATH, ApiErrorResponse, AuditDto, AuditsQuery, BudgetResetDto, BudgetResetQuery,
    CORRELATIONS_PATH, CorrelationDto, CorrelationsQuery, CreateCorrelationRequest, HEALTH_PATH,
    HealthResponse, PLAYBOOK_RESET_BUDGET_PATH, PLAYBOOK_RUN_PATH, RELOAD_PATH, RUN_BY_ID_PATH,
    RUN_CANCEL_PATH, RUN_TRANSCRIPT_PATH, RUNS_PATH, ReloadErrorResponse, ReloadFileErrorDto,
    ReloadResponse, ResetBudgetRequest, RunDto, RunsQuery, SCHEMA_PATH, STATE_PATH,
    SchemasResponse, StateResponse, TranscriptDto, TranscriptEntryDto, TriggerRunRequest,
};
use crate::adapters::control::{CancelError, DaemonControl, TriggerError};
use crate::adapters::sqlite::SqliteStore;
use crate::adapters::transcript;
use crate::app::{StoreError, StorePort};
use crate::domain::{Config, Correlation, Playbook, ResourceKey, Run, RunId, TriggerAudit};

/// Thread-safe handle to a synchronous [`StorePort`].
pub type SharedStore<S> = Arc<Mutex<S>>;

/// JSON error envelope with its HTTP status.
type ApiError = (StatusCode, Json<ApiErrorResponse>);

/// JSON error envelope of a rejected reload with its HTTP status.
type ReloadApiError = (StatusCode, Json<ReloadErrorResponse>);

fn failure(status: StatusCode, error: impl Into<String>) -> ApiError {
    (
        status,
        Json(ApiErrorResponse {
            error: error.into(),
        }),
    )
}

fn store_failure(error: StoreError) -> ApiError {
    failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

impl<S> StorePort for SharedStore<S>
where
    S: StorePort,
{
    fn recover_interrupted_runs(&mut self, now: u64) -> Result<usize, StoreError> {
        let mut store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.recover_interrupted_runs(now);
        drop(store);
        result
    }

    fn has_active_run(&self) -> Result<bool, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.has_active_run();
        drop(store);
        result
    }

    fn list_runs_for_resource(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Vec<Run>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.list_runs_for_resource(playbook, key);
        drop(store);
        result
    }

    fn list_runs(
        &self,
        playbook: Option<&str>,
        key: Option<&ResourceKey>,
    ) -> Result<Vec<Run>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.list_runs(playbook, key);
        drop(store);
        result
    }

    fn get_run(&self, id: &RunId) -> Result<Option<Run>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.get_run(id);
        drop(store);
        result
    }

    fn save_run(&mut self, run: &Run) -> Result<(), StoreError> {
        let mut store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.save_run(run);
        drop(store);
        result
    }

    fn record_audit(&mut self, audit: &TriggerAudit) -> Result<(), StoreError> {
        let mut store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.record_audit(audit);
        drop(store);
        result
    }

    fn list_audits(&self, playbook: Option<&str>) -> Result<Vec<TriggerAudit>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.list_audits(playbook);
        drop(store);
        result
    }

    fn latest_audit(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<TriggerAudit>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.latest_audit(playbook, key);
        drop(store);
        result
    }

    fn record_budget_reset(
        &mut self,
        playbook: &str,
        key: &ResourceKey,
        reset_at: u64,
    ) -> Result<(), StoreError> {
        let mut store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.record_budget_reset(playbook, key, reset_at);
        drop(store);
        result
    }

    fn latest_budget_reset(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<u64>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.latest_budget_reset(playbook, key);
        drop(store);
        result
    }

    fn save_correlation(&mut self, correlation: &Correlation) -> Result<(), StoreError> {
        let mut store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.save_correlation(correlation);
        drop(store);
        result
    }

    fn list_correlations(&self, key: &ResourceKey) -> Result<Vec<Correlation>, StoreError> {
        let store = self
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let result = store.list_correlations(key);
        drop(store);
        result
    }
}

/// Build the HTTP API router backed by `store` and the shared `control`.
pub(crate) fn router(store: SharedStore<SqliteStore>, control: Arc<DaemonControl>) -> Router {
    Router::new()
        .route(HEALTH_PATH, get(health))
        .route(SCHEMA_PATH, get(schema))
        .route(STATE_PATH, get(state))
        .route(RELOAD_PATH, post(reload))
        .route(RUNS_PATH, get(list_runs))
        .route(RUN_BY_ID_PATH, get(get_run))
        .route(RUN_CANCEL_PATH, post(cancel_run))
        .route(RUN_TRANSCRIPT_PATH, get(get_run_transcript))
        .route(PLAYBOOK_RUN_PATH, post(trigger_run))
        .route(
            PLAYBOOK_RESET_BUDGET_PATH,
            get(get_budget_reset).post(reset_budget),
        )
        .route(
            CORRELATIONS_PATH,
            get(list_correlations).post(create_correlation),
        )
        .route(AUDITS_PATH, get(list_audits))
        .layer(Extension(control))
        .with_state(store)
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".to_owned(),
    })
}

async fn state(
    State(store): State<SharedStore<SqliteStore>>,
    Extension(control): Extension<Arc<DaemonControl>>,
) -> Result<Json<StateResponse>, ApiError> {
    let active_run = store.has_active_run().map_err(store_failure)?;
    Ok(Json(StateResponse {
        state_dir: control.state_dir().to_string_lossy().into_owned(),
        active_run,
    }))
}

async fn schema() -> Result<Json<SchemasResponse>, ApiError> {
    let playbook = serde_json::to_value(Playbook::json_schema())
        .map_err(|error| failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let config = serde_json::to_value(Config::json_schema())
        .map_err(|error| failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    Ok(Json(SchemasResponse { playbook, config }))
}

async fn list_runs(
    State(store): State<SharedStore<SqliteStore>>,
    Query(query): Query<RunsQuery>,
) -> Result<Json<Vec<RunDto>>, ApiError> {
    let resource_key = match query.resource_key.as_deref() {
        Some(raw) => Some(
            raw.parse::<ResourceKey>()
                .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?,
        ),
        None => None,
    };

    let runs = store
        .list_runs(query.playbook.as_deref(), resource_key.as_ref())
        .map_err(store_failure)?;
    Ok(Json(runs.iter().map(RunDto::from).collect()))
}

async fn get_run(
    State(store): State<SharedStore<SqliteStore>>,
    Path(id): Path<String>,
) -> Result<Json<RunDto>, ApiError> {
    let run_id =
        RunId::new(&id).map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;

    match store.get_run(&run_id).map_err(store_failure)? {
        Some(run) => Ok(Json(RunDto::from(&run))),
        None => Err(failure(
            StatusCode::NOT_FOUND,
            format!("run `{run_id}` was not found"),
        )),
    }
}

async fn get_run_transcript(
    State(store): State<SharedStore<SqliteStore>>,
    Extension(control): Extension<Arc<DaemonControl>>,
    Path(id): Path<String>,
) -> Result<Json<TranscriptDto>, ApiError> {
    let run_id =
        RunId::new(&id).map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;

    if store.get_run(&run_id).map_err(store_failure)?.is_none() {
        return Err(failure(
            StatusCode::NOT_FOUND,
            format!("run `{run_id}` was not found"),
        ));
    }

    let reading = transcript::read_for_run(control.state_dir(), &run_id).map_err(|error| {
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("cannot read the transcript of run `{run_id}`: {error}"),
        )
    })?;
    Ok(Json(TranscriptDto {
        run_id: run_id.to_string(),
        exists: reading.exists,
        truncated: reading.truncated,
        entries: reading
            .entries
            .into_iter()
            .map(|entry| TranscriptEntryDto {
                runner: entry.runner,
                stream: entry.stream,
                text: entry.text,
                truncated: entry.truncated,
            })
            .collect(),
    }))
}

async fn create_correlation(
    State(mut store): State<SharedStore<SqliteStore>>,
    Json(payload): Json<CreateCorrelationRequest>,
) -> Result<(StatusCode, Json<CorrelationDto>), ApiError> {
    let from = payload
        .from
        .parse::<ResourceKey>()
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    let to = payload
        .to
        .parse::<ResourceKey>()
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;

    let correlation = Correlation::new(from, to);
    store
        .save_correlation(&correlation)
        .map_err(store_failure)?;
    Ok((
        StatusCode::CREATED,
        Json(CorrelationDto::from(&correlation)),
    ))
}

async fn list_correlations(
    State(store): State<SharedStore<SqliteStore>>,
    Query(query): Query<CorrelationsQuery>,
) -> Result<Json<Vec<CorrelationDto>>, ApiError> {
    let key = query
        .resource_key
        .parse::<ResourceKey>()
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;

    let correlations = store.list_correlations(&key).map_err(store_failure)?;
    Ok(Json(
        correlations.iter().map(CorrelationDto::from).collect(),
    ))
}

async fn list_audits(
    State(store): State<SharedStore<SqliteStore>>,
    Query(query): Query<AuditsQuery>,
) -> Result<Json<Vec<AuditDto>>, ApiError> {
    let audits = store
        .list_audits(query.playbook.as_deref())
        .map_err(store_failure)?;
    Ok(Json(audits.iter().map(AuditDto::from).collect()))
}

async fn cancel_run(
    Extension(control): Extension<Arc<DaemonControl>>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<RunDto>), ApiError> {
    let run_id =
        RunId::new(&id).map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    match control.cancel_run(&run_id).await {
        Ok(result) => {
            let status = if result.settled {
                StatusCode::OK
            } else {
                StatusCode::ACCEPTED
            };
            Ok((status, Json(RunDto::from(&result.run))))
        }
        Err(CancelError::NotFound(_)) => Err(failure(
            StatusCode::NOT_FOUND,
            format!("run `{run_id}` was not found"),
        )),
        Err(CancelError::AlreadyTerminal { state, .. }) => Err(failure(
            StatusCode::CONFLICT,
            format!("run `{run_id}` already ended as `{state}`"),
        )),
        Err(CancelError::Store(error)) => Err(store_failure(error)),
        Err(CancelError::Run(error)) => Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            error.to_string(),
        )),
    }
}

async fn trigger_run(
    Extension(control): Extension<Arc<DaemonControl>>,
    Path(name): Path<String>,
    Json(payload): Json<TriggerRunRequest>,
) -> Result<(StatusCode, Json<RunDto>), ApiError> {
    let resource_key = payload
        .resource_key
        .parse::<ResourceKey>()
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    match control.trigger_manual(&name, resource_key).await {
        Ok(run) => Ok((StatusCode::CREATED, Json(RunDto::from(&run)))),
        Err(TriggerError::UnknownPlaybook(name)) => Err(failure(
            StatusCode::NOT_FOUND,
            format!("Playbook `{name}` was not found"),
        )),
        Err(TriggerError::Busy) => Err(failure(
            StatusCode::CONFLICT,
            "a Run already holds the execution slot",
        )),
        Err(TriggerError::ShuttingDown) => Err(failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "the Daemon is shutting down",
        )),
        Err(TriggerError::Store(error)) => Err(store_failure(error)),
        Err(error) => Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            error.to_string(),
        )),
    }
}

async fn reset_budget(
    Extension(control): Extension<Arc<DaemonControl>>,
    State(mut store): State<SharedStore<SqliteStore>>,
    Path(name): Path<String>,
    Json(payload): Json<ResetBudgetRequest>,
) -> Result<Json<BudgetResetDto>, ApiError> {
    let resource_key = payload
        .resource_key
        .parse::<ResourceKey>()
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    if !control
        .playbooks()
        .iter()
        .any(|playbook| playbook.name() == name)
    {
        return Err(failure(
            StatusCode::NOT_FOUND,
            format!("Playbook `{name}` was not found"),
        ));
    }
    let reset_at = control.now_secs();
    store
        .record_budget_reset(&name, &resource_key, reset_at)
        .map_err(store_failure)?;
    Ok(Json(BudgetResetDto {
        playbook: name,
        resource_key: resource_key.to_string(),
        reset_at: Some(reset_at),
    }))
}

async fn get_budget_reset(
    State(store): State<SharedStore<SqliteStore>>,
    Path(name): Path<String>,
    Query(query): Query<BudgetResetQuery>,
) -> Result<Json<BudgetResetDto>, ApiError> {
    let resource_key = query
        .resource_key
        .parse::<ResourceKey>()
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    let reset_at = store
        .latest_budget_reset(&name, &resource_key)
        .map_err(store_failure)?;
    Ok(Json(BudgetResetDto {
        playbook: name,
        resource_key: resource_key.to_string(),
        reset_at,
    }))
}

async fn reload(
    Extension(control): Extension<Arc<DaemonControl>>,
) -> Result<Json<ReloadResponse>, ReloadApiError> {
    match control.reload() {
        Ok(playbooks) => Ok(Json(ReloadResponse { playbooks })),
        Err(errors) => {
            let errors: Vec<ReloadFileErrorDto> = errors
                .into_iter()
                .map(|error| ReloadFileErrorDto {
                    path: error.path.to_string_lossy().into_owned(),
                    error: error.error,
                })
                .collect();
            let count = errors.len();
            Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ReloadErrorResponse {
                    error: format!("reload rejected: {count} Playbook file(s) have errors"),
                    errors,
                }),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use serde::de::DeserializeOwned;
    use tower::ServiceExt;

    use super::*;
    use crate::adapters::control::{ControlDeps, SharedClock, opencode_execution};
    use crate::adapters::loader::SystemClock;
    use crate::adapters::sources::SourceRegistry;
    use crate::domain::{
        ActivePhase, FailurePhase, RunSpec, RunState, RunnerKind, StateFingerprint, TriggerAudit,
        TriggerDecision,
    };

    type TestStore = Arc<Mutex<SqliteStore>>;

    fn store() -> TestStore {
        Arc::new(Mutex::new(SqliteStore::in_memory().unwrap()))
    }

    fn test_control(store: TestStore, state_dir: PathBuf) -> Arc<DaemonControl> {
        control_with(
            store,
            state_dir,
            PathBuf::from("/tmp/ruche-playbooks"),
            Vec::new(),
        )
    }

    fn control_with(
        store: TestStore,
        state_dir: PathBuf,
        playbooks_dir: PathBuf,
        playbooks: Vec<Playbook>,
    ) -> Arc<DaemonControl> {
        let config = Config::parse("identity:\n  persona: ruche-bot\n").unwrap();
        Arc::new(DaemonControl::new(ControlDeps {
            clock: SharedClock::new(Arc::new(SystemClock)),
            registry: Arc::new(SourceRegistry::new()),
            store,
            config,
            state_dir,
            ruche_url: "http://127.0.0.1:7420".to_owned(),
            playbooks_dir,
            playbooks,
            execution_factory: Arc::new(opencode_execution),
        }))
    }

    fn test_app(store: TestStore) -> Router {
        let state_dir = PathBuf::from("/tmp/ruche-state");
        let control = test_control(store.clone(), state_dir);
        router(store, control)
    }

    struct TempStateDir {
        path: PathBuf,
    }

    static NEXT_STATE: AtomicU32 = AtomicU32::new(0);

    impl TempStateDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-http-transcript-{}-{}",
                std::process::id(),
                NEXT_STATE.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempStateDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn transcript_app(store: TestStore, state: &TempStateDir) -> Router {
        let control = test_control(store.clone(), state.path.clone());
        router(store, control)
    }

    fn run(id: &str, playbook: &str, resource: &str, started_at: u64, state: RunState) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(id).unwrap(),
                playbook,
                runner_kind: RunnerKind::Shell,
                harness_session_id: Some("session-1"),
                resource_key: ResourceKey::jira(resource).unwrap(),
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at,
                tokens: None,
                cost: None,
            },
            state,
        )
        .unwrap()
    }

    fn succeeded(ended_at: u64) -> RunState {
        RunState::Succeeded {
            ended_at,
            summary: Some("done".to_owned()),
        }
    }

    fn save(store: &TestStore, run: &Run) {
        store.lock().unwrap().save_run(run).unwrap();
    }

    fn audit(playbook: &str, evaluated_at: u64) -> TriggerAudit {
        TriggerAudit::new(
            playbook,
            ResourceKey::jira("SAM-1").unwrap(),
            StateFingerprint::new("fp-1").unwrap(),
            evaluated_at,
            TriggerDecision::Fire { attempt: 1 },
            Some(RunId::new("run-1").unwrap()),
        )
    }

    async fn json<T: DeserializeOwned>(response: axum::response::Response) -> T {
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn get(uri: &str) -> Request<Body> {
        Request::builder().uri(uri).body(Body::empty()).unwrap()
    }

    fn post_json(uri: &str, body: &serde_json::Value) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn health_reports_ok() {
        let response = test_app(store()).oneshot(get(HEALTH_PATH)).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: HealthResponse = json(response).await;
        assert_eq!(
            body,
            HealthResponse {
                status: "ok".to_owned()
            }
        );
    }

    #[tokio::test]
    async fn state_reports_the_canonical_directory_and_active_run() {
        let store = store();
        let state_dir = PathBuf::from("/tmp/ruche-state");
        let control = test_control(store.clone(), state_dir.clone());
        let app = router(store.clone(), control);

        let response = app.clone().oneshot(get(STATE_PATH)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: StateResponse = json(response).await;
        assert_eq!(body.state_dir, state_dir.to_string_lossy());
        assert!(!body.active_run);

        save(
            &store,
            &run(
                "run-1",
                "deploy",
                "SAM-1",
                100,
                RunState::Active {
                    phase: ActivePhase::Executing,
                },
            ),
        );
        let response = app.oneshot(get(STATE_PATH)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: StateResponse = json(response).await;
        assert!(body.active_run);
    }

    #[tokio::test]
    async fn schema_exposes_the_playbook_and_config_schemas() {
        let response = test_app(store()).oneshot(get(SCHEMA_PATH)).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: SchemasResponse = json(response).await;
        assert!(body.playbook.get("properties").is_some());
        assert!(body.playbook["properties"].get("name").is_some());
        assert!(body.config.get("properties").is_some());
        assert!(body.config["properties"].get("identity").is_some());
        assert!(body.config["properties"].get("limits").is_some());
    }

    #[tokio::test]
    async fn runs_are_listed_in_start_order() {
        let store = store();
        let first = run("run-1", "deploy", "SAM-1", 100, succeeded(101));
        let second = run("run-2", "maintain", "SAM-1", 200, succeeded(201));
        let third = run("run-3", "deploy", "SAM-2", 300, succeeded(301));
        save(&store, &first);
        save(&store, &second);
        save(&store, &third);

        let response = test_app(store).oneshot(get(RUNS_PATH)).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let runs: Vec<RunDto> = json(response).await;
        assert_eq!(
            runs.iter().map(|run| run.id.as_str()).collect::<Vec<_>>(),
            ["run-1", "run-2", "run-3"]
        );
        assert_eq!(runs[0].playbook, "deploy");
        assert_eq!(runs[0].resource_key, "jira:SAM-1");
        assert_eq!(runs[0].state, "succeeded");
        assert_eq!(runs[0].summary.as_deref(), Some("done"));
    }

    #[tokio::test]
    async fn runs_can_be_filtered_by_playbook_and_resource() {
        let store = store();
        save(
            &store,
            &run("run-1", "deploy", "SAM-1", 100, succeeded(101)),
        );
        save(
            &store,
            &run("run-2", "maintain", "SAM-1", 200, succeeded(201)),
        );
        save(
            &store,
            &run("run-3", "deploy", "SAM-2", 300, succeeded(301)),
        );
        let app = test_app(store);

        let response = app
            .clone()
            .oneshot(get("/api/runs?playbook=deploy"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let runs: Vec<RunDto> = json(response).await;
        assert_eq!(
            runs.iter().map(|run| run.id.as_str()).collect::<Vec<_>>(),
            ["run-1", "run-3"]
        );

        let response = app
            .clone()
            .oneshot(get("/api/runs?resource_key=jira:SAM-1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let runs: Vec<RunDto> = json(response).await;
        assert_eq!(
            runs.iter().map(|run| run.id.as_str()).collect::<Vec<_>>(),
            ["run-1", "run-2"]
        );
    }

    #[tokio::test]
    async fn runs_reject_an_invalid_resource_key_filter() {
        let response = test_app(store())
            .oneshot(get("/api/runs?resource_key=not-a-key"))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body: ApiErrorResponse = json(response).await;
        assert!(!body.error.is_empty());
    }

    #[tokio::test]
    async fn a_known_run_is_returned_by_id() {
        let store = store();
        let mut saved = run(
            "run-1",
            "deploy",
            "SAM-1",
            100,
            RunState::Failed {
                ended_at: 110,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        );
        saved.record_usage(Some(900), Some(0.05)).unwrap();
        save(&store, &saved);

        let response = test_app(store)
            .oneshot(get("/api/runs/run-1"))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: RunDto = json(response).await;
        assert_eq!(body.id, "run-1");
        assert_eq!(body.state, "failed");
        assert_eq!(body.phase.as_deref(), Some("runner"));
        assert_eq!(body.error.as_deref(), Some("boom"));
        assert_eq!(body.tokens, Some(900));
        assert_eq!(body.cost, Some(0.05));
    }

    #[tokio::test]
    async fn an_unknown_run_is_a_not_found() {
        let response = test_app(store())
            .oneshot(get("/api/runs/run-missing"))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body: ApiErrorResponse = json(response).await;
        assert!(
            body.error.contains("`run-missing`"),
            "body did not name the run: {}",
            body.error
        );
    }

    #[tokio::test]
    async fn an_invalid_run_id_is_a_bad_request() {
        for uri in [
            "/api/runs/..%2Fbad",
            "/api/runs/bad%20id",
            "/api/runs/%2E%2E",
            "/api/runs/%2E",
        ] {
            let response = test_app(store()).oneshot(get(uri)).await.unwrap();

            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "uri `{uri}`");
            let body: ApiErrorResponse = json(response).await;
            assert!(!body.error.is_empty());
        }
    }

    #[tokio::test]
    async fn a_run_transcript_requires_a_valid_run_id() {
        for uri in [
            "/api/runs/..%2Fbad/transcript",
            "/api/runs/bad%20id/transcript",
            "/api/runs/%2E%2E/transcript",
            "/api/runs/%2E/transcript",
        ] {
            let response = test_app(store()).oneshot(get(uri)).await.unwrap();

            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "uri `{uri}`");
            let body: ApiErrorResponse = json(response).await;
            assert!(!body.error.is_empty());
        }
    }

    #[tokio::test]
    async fn an_unknown_run_transcript_is_a_not_found() {
        let response = test_app(store())
            .oneshot(get("/api/runs/run-missing/transcript"))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body: ApiErrorResponse = json(response).await;
        assert!(
            body.error.contains("`run-missing`"),
            "body did not name the run: {}",
            body.error
        );
    }

    #[tokio::test]
    async fn a_known_run_without_a_transcript_is_an_empty_ok() {
        let store = store();
        save(
            &store,
            &run("run-1", "deploy", "SAM-1", 100, succeeded(101)),
        );
        let state = TempStateDir::new();
        let app = transcript_app(store, &state);

        let response = app
            .clone()
            .oneshot(get("/api/runs/run-1/transcript"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: TranscriptDto = json(response).await;
        assert_eq!(body.run_id, "run-1");
        assert!(!body.exists);
        assert!(!body.truncated);
        assert!(body.entries.is_empty());

        let workspace = state.path.join("runs").join("run-1");
        fs::create_dir_all(&workspace).unwrap();
        fs::write(workspace.join(transcript::TRANSCRIPT_FILE), "").unwrap();
        let response = app
            .oneshot(get("/api/runs/run-1/transcript"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: TranscriptDto = json(response).await;
        assert_eq!(body.run_id, "run-1");
        assert!(!body.exists);
        assert!(body.entries.is_empty());
    }

    #[tokio::test]
    async fn a_known_run_transcript_is_returned_with_its_entries() {
        let store = store();
        save(
            &store,
            &run("run-1", "deploy", "SAM-1", 100, succeeded(101)),
        );
        let state = TempStateDir::new();
        let workspace = state.path.join("runs").join("run-1");
        transcript::record_step(
            &workspace,
            transcript::RUNNER_SHELL,
            "before\n",
            "",
            "succeeded",
        )
        .unwrap();
        transcript::record_step(
            &workspace,
            transcript::RUNNER_SHELL,
            "body\n",
            "warn\n",
            "failed: exited with code 2",
        )
        .unwrap();
        let app = transcript_app(store, &state);

        let response = app
            .oneshot(get("/api/runs/run-1/transcript"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: TranscriptDto = json(response).await;
        assert_eq!(body.run_id, "run-1");
        assert!(body.exists);
        assert!(!body.truncated);
        assert_eq!(body.entries.len(), 5);
        assert_eq!(body.entries[0].runner, "shell");
        assert_eq!(body.entries[0].stream, "stdout");
        assert_eq!(body.entries[0].text, "before\n");
        assert!(!body.entries[0].truncated);
        assert_eq!(body.entries[3].stream, "stderr");
        assert_eq!(body.entries[3].text, "warn\n");
        assert_eq!(body.entries[4].stream, "status");
        assert_eq!(body.entries[4].text, "failed: exited with code 2");
    }

    #[tokio::test]
    async fn a_truncated_transcript_is_reported_by_the_api() {
        let store = store();
        save(
            &store,
            &run("run-1", "deploy", "SAM-1", 100, succeeded(101)),
        );
        let state = TempStateDir::new();
        let workspace = state.path.join("runs").join("run-1");
        let long = format!("{}TAIL", "x".repeat(transcript::MAX_ENTRY_BYTES + 50));
        transcript::append(
            &workspace,
            transcript::RUNNER_OPENCODE,
            transcript::STREAM_STDOUT,
            &long,
        )
        .unwrap();
        let app = transcript_app(store, &state);

        let response = app
            .oneshot(get("/api/runs/run-1/transcript"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: TranscriptDto = json(response).await;
        assert!(body.exists);
        assert!(body.truncated);
        assert_eq!(body.entries.len(), 1);
        assert!(body.entries[0].truncated);
        assert_eq!(body.entries[0].text.len(), transcript::MAX_ENTRY_BYTES);
        assert!(body.entries[0].text.ends_with("TAIL"));
    }

    #[tokio::test]
    async fn correlations_are_created_and_read_from_both_sides() {
        let app = test_app(store());
        let payload = serde_json::json!({
            "from": "jira:SAM-1",
            "to": "gitlab:mr:group/project!7",
        });

        let response = app
            .clone()
            .oneshot(post_json(CORRELATIONS_PATH, &payload))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let created: CorrelationDto = json(response).await;
        assert_eq!(created.from, "jira:SAM-1");
        assert_eq!(created.to, "gitlab:mr:group/project!7");

        for key in ["jira:SAM-1", "gitlab:mr:group/project!7"] {
            let response = app
                .clone()
                .oneshot(get(&format!("{CORRELATIONS_PATH}?resource_key={key}")))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let correlations: Vec<CorrelationDto> = json(response).await;
            assert_eq!(correlations, vec![created.clone()]);
        }
    }

    #[tokio::test]
    async fn correlations_reject_invalid_resource_keys() {
        let app = test_app(store());

        let response = app
            .clone()
            .oneshot(post_json(
                CORRELATIONS_PATH,
                &serde_json::json!({ "from": "not-a-key", "to": "jira:SAM-1" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = app
            .oneshot(get("/api/correlations?resource_key=not-a-key"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn audits_are_listed_and_filtered_by_playbook() {
        let store = store();
        {
            let mut guard = store.lock().unwrap();
            guard.record_audit(&audit("deploy", 100)).unwrap();
            guard.record_audit(&audit("maintain", 200)).unwrap();
        }
        let app = test_app(store);

        let response = app.clone().oneshot(get(AUDITS_PATH)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let audits: Vec<AuditDto> = json(response).await;
        assert_eq!(audits.len(), 2);
        assert_eq!(audits[0].playbook, "deploy");
        assert_eq!(audits[0].run_id.as_deref(), Some("run-1"));

        let response = app
            .oneshot(get("/api/audits?playbook=deploy"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let audits: Vec<AuditDto> = json(response).await;
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0].playbook, "deploy");
    }

    fn post_empty(uri: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn cancel_rejects_invalid_unknown_and_terminal_runs() {
        let store = store();
        let app = test_app(store.clone());

        let response = app
            .clone()
            .oneshot(post_empty("/api/runs/bad%20id/cancel"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = app
            .clone()
            .oneshot(post_empty("/api/runs/run-missing/cancel"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body: ApiErrorResponse = json(response).await;
        assert!(body.error.contains("`run-missing`"), "{}", body.error);

        save(
            &store,
            &run("run-1", "deploy", "SAM-1", 100, succeeded(101)),
        );
        let response = app
            .oneshot(post_empty("/api/runs/run-1/cancel"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: ApiErrorResponse = json(response).await;
        assert!(body.error.contains("already ended"), "{}", body.error);
    }

    #[tokio::test]
    async fn cancelling_an_active_seeded_run_records_cancelled() {
        let store = store();
        save(
            &store,
            &run(
                "run-1",
                "deploy",
                "SAM-1",
                100,
                RunState::Active {
                    phase: ActivePhase::Executing,
                },
            ),
        );
        let app = test_app(store.clone());

        let response = app
            .oneshot(post_empty("/api/runs/run-1/cancel"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: RunDto = json(response).await;
        assert_eq!(body.id, "run-1");
        assert_eq!(body.state, "cancelled");
        assert!(body.ended_at.is_some());
        let stored = store
            .lock()
            .unwrap()
            .get_run(&RunId::new("run-1").unwrap())
            .unwrap()
            .unwrap();
        assert!(matches!(stored.state(), RunState::Cancelled { .. }));
    }

    #[tokio::test]
    async fn reload_swaps_valid_playbooks_and_reports_per_file_errors() {
        let store = store();
        let state = TempStateDir::new();
        let playbooks_dir = state.path.join("playbooks");
        fs::create_dir_all(&playbooks_dir).unwrap();
        fs::write(
            playbooks_dir.join("deploy.md"),
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho deploy\n",
        )
        .unwrap();
        let control = control_with(
            store.clone(),
            state.path.clone(),
            playbooks_dir.clone(),
            Vec::new(),
        );
        let app = router(store, control.clone());

        let response = app.clone().oneshot(post_empty(RELOAD_PATH)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: ReloadResponse = json(response).await;
        assert_eq!(body.playbooks, ["deploy"]);
        assert_eq!(control.playbooks().len(), 1);

        fs::write(playbooks_dir.join("broken.md"), "# no frontmatter\n").unwrap();
        fs::write(
            playbooks_dir.join("duplicate.md"),
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho duplicate\n",
        )
        .unwrap();
        let response = app.oneshot(post_empty(RELOAD_PATH)).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body: ReloadErrorResponse = json(response).await;
        assert!(!body.error.is_empty());
        assert_eq!(body.errors.len(), 2, "unexpected errors: {body:?}");
        assert!(
            body.errors
                .iter()
                .any(|error| error.path.ends_with("broken.md"))
        );
        assert!(body.errors.iter().any(|error| {
            error.path.ends_with("duplicate.md")
                && error.error.contains("duplicate Playbook name `deploy`")
        }));
        let names: Vec<String> = control
            .playbooks()
            .iter()
            .map(|playbook| playbook.name().to_owned())
            .collect();
        assert_eq!(names, ["deploy"], "the failed reload must keep the old set");
    }

    #[tokio::test]
    async fn a_manual_trigger_rejects_unknown_playbook_invalid_key_and_busy_slot() {
        let store = store();
        let playbook = Playbook::parse(
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho deploy\n",
        )
        .unwrap();
        let control = control_with(
            store.clone(),
            PathBuf::from("/tmp/ruche-state"),
            PathBuf::from("/tmp/ruche-playbooks"),
            vec![playbook],
        );
        let app = router(store.clone(), control);

        let response = app
            .clone()
            .oneshot(post_json(
                "/api/playbooks/missing/run",
                &serde_json::json!({ "resource_key": "jira:SAM-1" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        let response = app
            .clone()
            .oneshot(post_json(
                "/api/playbooks/deploy/run",
                &serde_json::json!({ "resource_key": "not-a-key" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        save(
            &store,
            &run(
                "run-busy",
                "other",
                "SAM-1",
                100,
                RunState::Active {
                    phase: ActivePhase::Executing,
                },
            ),
        );
        let response = app
            .oneshot(post_json(
                "/api/playbooks/deploy/run",
                &serde_json::json!({ "resource_key": "jira:SAM-2" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn reset_budget_records_and_reads_a_durable_marker() {
        let store = store();
        let playbook = Playbook::parse(
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho deploy\n",
        )
        .unwrap();
        let control = control_with(
            store.clone(),
            PathBuf::from("/tmp/ruche-state"),
            PathBuf::from("/tmp/ruche-playbooks"),
            vec![playbook],
        );
        let app = router(store.clone(), control);

        let response = app
            .clone()
            .oneshot(get(
                "/api/playbooks/deploy/reset-budget?resource_key=jira:SAM-7",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: BudgetResetDto = json(response).await;
        assert_eq!(body.playbook, "deploy");
        assert_eq!(body.resource_key, "jira:SAM-7");
        assert_eq!(body.reset_at, None);

        let response = app
            .clone()
            .oneshot(post_json(
                "/api/playbooks/deploy/reset-budget",
                &serde_json::json!({ "resource_key": "jira:SAM-7" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let reset: BudgetResetDto = json(response).await;
        assert_eq!(reset.playbook, "deploy");
        assert_eq!(reset.resource_key, "jira:SAM-7");
        let reset_at = reset.reset_at.expect("a reset must carry its instant");
        assert_eq!(
            store
                .lock()
                .unwrap()
                .latest_budget_reset("deploy", &ResourceKey::jira("SAM-7").unwrap())
                .unwrap(),
            Some(reset_at)
        );

        let response = app
            .clone()
            .oneshot(get(
                "/api/playbooks/deploy/reset-budget?resource_key=jira:SAM-7",
            ))
            .await
            .unwrap();
        let body: BudgetResetDto = json(response).await;
        assert_eq!(body.reset_at, Some(reset_at));

        let response = app
            .clone()
            .oneshot(post_json(
                "/api/playbooks/deploy/reset-budget",
                &serde_json::json!({ "resource_key": "not-a-key" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = app
            .oneshot(post_json(
                "/api/playbooks/missing/reset-budget",
                &serde_json::json!({ "resource_key": "jira:SAM-7" }),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn active_runs_carry_their_phase() {
        let store = store();
        save(
            &store,
            &run(
                "run-1",
                "deploy",
                "SAM-1",
                100,
                RunState::Active {
                    phase: ActivePhase::Executing,
                },
            ),
        );

        let response = test_app(store)
            .oneshot(get("/api/runs/run-1"))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body: RunDto = json(response).await;
        assert_eq!(body.state, "active");
        assert_eq!(body.phase.as_deref(), Some("executing"));
        assert_eq!(body.ended_at, None);
    }
}

//! Lightweight blocking HTTP client talking to the local Daemon over `$RUCHE_URL`.
//!
//! Only the short-lived CLI subcommands use it: it connects to loopback and
//! fails fast when the Daemon is down, so a mistyped command never hangs.

use std::time::Duration;

use reqwest::StatusCode;
use reqwest::blocking::{Client, RequestBuilder, Response};
use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::adapters::api::{
    ApiErrorResponse, AuditDto, AuditsQuery, BudgetResetDto, CORRELATIONS_PATH, CorrelationDto,
    CreateCorrelationRequest, HEALTH_PATH, HealthResponse, RELOAD_PATH, RUCHE_URL_ENV, RUNS_PATH,
    ReloadErrorResponse, ReloadFileErrorDto, ReloadResponse, ResetBudgetRequest, RunDto,
    STATE_PATH, StateResponse, TranscriptDto, TriggerRunRequest, default_ruche_url,
    playbook_reset_budget_path, playbook_run_path, run_cancel_path,
};
use crate::domain::{ResourceKey, RunId};

/// How long to wait for the TCP connection to the Daemon.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long one blocking request operation (send or body read) may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// HTTP client for short-lived `ruche` CLI subcommands.
#[derive(Debug, Clone)]
pub struct HttpClient {
    base_url: String,
    client: Client,
}

impl HttpClient {
    /// Build a client from `$RUCHE_URL`, defaulting to `http://127.0.0.1:7420`.
    ///
    /// An unset, empty or whitespace-only `$RUCHE_URL` falls back to the
    /// default URL.
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::Unreachable`] if the HTTP client cannot be
    /// built.
    pub fn from_env() -> Result<Self, HttpClientError> {
        let url = std::env::var(RUCHE_URL_ENV)
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(default_ruche_url);
        Self::new(url)
    }

    /// Build a client targeting `base_url`.
    ///
    /// Trailing slashes are trimmed so route paths can be appended directly.
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::Unreachable`] if `base_url` is empty or if
    /// the HTTP client cannot be built.
    pub fn new(base_url: impl Into<String>) -> Result<Self, HttpClientError> {
        let base_url = base_url.into();
        let base_url = base_url.trim().trim_end_matches('/').to_owned();
        if base_url.is_empty() {
            return Err(HttpClientError::Unreachable {
                url: base_url,
                reason: "the Daemon base URL is empty".to_owned(),
            });
        }
        let client = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| HttpClientError::Unreachable {
                url: base_url.clone(),
                reason: error.to_string(),
            })?;
        Ok(Self { base_url, client })
    }

    /// The Daemon base URL.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Check Daemon health (`GET /health`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable or answers
    /// with an error or an unexpected body.
    pub fn health(&self) -> Result<HealthResponse, HttpClientError> {
        let response = self.send(self.client.get(self.route(HEALTH_PATH)))?;
        self.decode(response)
    }

    /// Read the Daemon's state directory and execution slot (`GET /api/state`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable or answers
    /// with an error or an unexpected body.
    pub fn state(&self) -> Result<StateResponse, HttpClientError> {
        let response = self.send(self.client.get(self.route(STATE_PATH)))?;
        self.decode(response)
    }

    /// Create a Correlation (`POST /api/correlations`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable or rejects
    /// the Correlation.
    pub fn create_correlation(
        &self,
        from: &ResourceKey,
        to: &ResourceKey,
    ) -> Result<CorrelationDto, HttpClientError> {
        let body = CreateCorrelationRequest {
            from: from.to_string(),
            to: to.to_string(),
        };
        let response = self.send(self.client.post(self.route(CORRELATIONS_PATH)).json(&body))?;
        self.decode(response)
    }

    /// List Correlations for a resource (`GET /api/correlations`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable or answers
    /// with an error or an unexpected body.
    pub fn list_correlations(
        &self,
        resource_key: &ResourceKey,
    ) -> Result<Vec<CorrelationDto>, HttpClientError> {
        let response = self.send(
            self.client
                .get(self.route(CORRELATIONS_PATH))
                .query(&[("resource_key", resource_key.to_string())]),
        )?;
        self.decode(response)
    }

    /// List Runs (`GET /api/runs`), optionally filtered by Playbook name and
    /// ResourceKey.
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable or answers
    /// with an error or an unexpected body.
    pub fn list_runs(
        &self,
        playbook: Option<&str>,
        resource_key: Option<&ResourceKey>,
    ) -> Result<Vec<RunDto>, HttpClientError> {
        let mut query: Vec<(&str, String)> = Vec::new();
        if let Some(playbook) = playbook {
            query.push(("playbook", playbook.to_owned()));
        }
        if let Some(resource_key) = resource_key {
            query.push(("resource_key", resource_key.to_string()));
        }
        let mut request = self.client.get(self.route(RUNS_PATH));
        if !query.is_empty() {
            request = request.query(&query);
        }
        let response = self.send(request)?;
        self.decode(response)
    }

    /// Fetch one Run by id (`GET /api/runs/:id`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::NotFound`] when no Run has that id, and
    /// [`HttpClientError::Unreachable`] or [`HttpClientError::Api`] otherwise.
    pub fn get_run(&self, id: &RunId) -> Result<RunDto, HttpClientError> {
        let response = self.send(self.client.get(self.route(&format!("{RUNS_PATH}/{id}"))))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(HttpClientError::NotFound { id: id.to_string() });
        }
        self.decode(response)
    }

    /// Fetch one Run's bounded transcript (`GET /api/runs/:id/transcript`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::NotFound`] when no Run has that id, and
    /// [`HttpClientError::Unreachable`] or [`HttpClientError::Api`] otherwise.
    pub fn transcript(&self, id: &RunId) -> Result<TranscriptDto, HttpClientError> {
        let response = self.send(
            self.client
                .get(self.route(&format!("{RUNS_PATH}/{id}/transcript"))),
        )?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(HttpClientError::NotFound { id: id.to_string() });
        }
        self.decode(response)
    }

    /// Cancel one active Run (`POST /api/runs/:id/cancel`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::NotFound`] when no Run has that id, and
    /// [`HttpClientError::Unreachable`] or [`HttpClientError::Api`] otherwise
    /// (an already terminal Run is a 409).
    pub fn cancel_run(&self, id: &RunId) -> Result<RunDto, HttpClientError> {
        let response = self.send(self.client.post(self.route(&run_cancel_path(id))))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(HttpClientError::NotFound { id: id.to_string() });
        }
        self.decode(response)
    }

    /// Manually start a Playbook against one ResourceKey
    /// (`POST /api/playbooks/:name/run`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable, the
    /// Playbook is unknown (404), the ResourceKey is invalid (400) or the
    /// execution slot is busy (409).
    pub fn trigger_run(
        &self,
        playbook: &str,
        resource_key: &ResourceKey,
    ) -> Result<RunDto, HttpClientError> {
        let body = TriggerRunRequest {
            resource_key: resource_key.to_string(),
        };
        let response = self.send(
            self.client
                .post(self.route(&playbook_run_path(playbook)))
                .json(&body),
        )?;
        self.decode(response)
    }

    /// Reset one Playbook and ResourceKey's Run budget
    /// (`POST /api/playbooks/:name/reset-budget`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable, the
    /// Playbook is unknown (404), the ResourceKey is invalid (400) or the
    /// store fails.
    pub fn reset_budget(
        &self,
        playbook: &str,
        resource_key: &ResourceKey,
    ) -> Result<BudgetResetDto, HttpClientError> {
        let body = ResetBudgetRequest {
            resource_key: resource_key.to_string(),
        };
        let response = self.send(
            self.client
                .post(self.route(&playbook_reset_budget_path(playbook)))
                .json(&body),
        )?;
        self.decode(response)
    }

    /// Read the newest budget reset marker for one Playbook and ResourceKey
    /// (`GET /api/playbooks/:name/reset-budget`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable, the
    /// ResourceKey is invalid (400) or the response cannot be decoded.
    pub fn latest_budget_reset(
        &self,
        playbook: &str,
        resource_key: &ResourceKey,
    ) -> Result<Option<u64>, HttpClientError> {
        let response = self.send(
            self.client
                .get(self.route(&playbook_reset_budget_path(playbook)))
                .query(&[("resource_key", resource_key.to_string())]),
        )?;
        let dto: BudgetResetDto = self.decode(response)?;
        Ok(dto.reset_at)
    }

    /// Reload Playbooks from the Daemon's directory (`POST /api/reload`).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::ReloadRejected`] with the per-file errors
    /// when the Daemon rejects the reload (422), and
    /// [`HttpClientError::Unreachable`] or [`HttpClientError::Api`] otherwise.
    pub fn reload(&self) -> Result<ReloadResponse, HttpClientError> {
        let response = self.send(self.client.post(self.route(RELOAD_PATH)))?;
        let status = response.status();
        if status.is_success() {
            return response
                .json::<ReloadResponse>()
                .map_err(|error| HttpClientError::Api {
                    status: status.as_u16(),
                    message: error.to_string(),
                });
        }
        let body = response.text().unwrap_or_default();
        if let Ok(rejection) = serde_json::from_str::<ReloadErrorResponse>(&body) {
            return Err(HttpClientError::ReloadRejected {
                status: status.as_u16(),
                message: rejection.error,
                errors: rejection.errors,
            });
        }
        let message = serde_json::from_str::<ApiErrorResponse>(&body)
            .map(|error| error.error)
            .unwrap_or_else(|_| fallback_error_message(&body, status));
        Err(HttpClientError::Api {
            status: status.as_u16(),
            message,
        })
    }

    /// List trigger audits (`GET /api/audits`), optionally filtered by
    /// Playbook name.
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError`] when the Daemon is unreachable or answers
    /// with an error or an unexpected body.
    pub fn list_audits(&self, playbook: Option<&str>) -> Result<Vec<AuditDto>, HttpClientError> {
        let query = AuditsQuery {
            playbook: playbook.map(str::to_owned),
        };
        let response = self.send(
            self.client
                .get(self.route(crate::adapters::api::AUDITS_PATH))
                .query(&query),
        )?;
        self.decode(response)
    }

    /// Join the base URL and a route path.
    fn route(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    /// Send a request, mapping transport failures to [`HttpClientError::Unreachable`].
    fn send(&self, request: RequestBuilder) -> Result<Response, HttpClientError> {
        request
            .send()
            .map_err(|error| HttpClientError::Unreachable {
                url: self.base_url.clone(),
                reason: error.to_string(),
            })
    }

    /// Decode a response body, mapping HTTP and JSON failures to
    /// [`HttpClientError::Api`].
    fn decode<T: DeserializeOwned>(&self, response: Response) -> Result<T, HttpClientError> {
        let status = response.status();
        if !status.is_success() {
            return Err(HttpClientError::Api {
                status: status.as_u16(),
                message: error_message(response, status),
            });
        }
        response.json::<T>().map_err(|error| HttpClientError::Api {
            status: status.as_u16(),
            message: error.to_string(),
        })
    }
}

/// Extract a human-readable message from an error response.
fn error_message(response: Response, status: StatusCode) -> String {
    let body = response.text().unwrap_or_default();
    if let Ok(api_error) = serde_json::from_str::<ApiErrorResponse>(&body) {
        return api_error.error;
    }
    fallback_error_message(&body, status)
}

fn fallback_error_message(body: &str, status: StatusCode) -> String {
    let body = body.trim();
    if body.is_empty() {
        status
            .canonical_reason()
            .unwrap_or("request failed")
            .to_owned()
    } else {
        body.to_owned()
    }
}

/// Why a CLI request to the Daemon failed.
#[derive(Debug, Error)]
pub enum HttpClientError {
    /// The Daemon could not be reached at `$RUCHE_URL`.
    #[error("cannot reach the ruche daemon at `{url}`: {reason}")]
    Unreachable {
        /// Target URL.
        url: String,
        /// Underlying failure details.
        reason: String,
    },
    /// The requested Run was not found.
    #[error("run `{id}` was not found")]
    NotFound {
        /// Missing Run id.
        id: String,
    },
    /// The Daemon returned an HTTP error or invalid payload.
    #[error("daemon request failed ({status}): {message}")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Error message from the Daemon.
        message: String,
    },
    /// The Daemon rejected a Playbook reload with per-file errors.
    #[error("daemon rejected reload ({status}): {message}")]
    ReloadRejected {
        /// HTTP status code.
        status: u16,
        /// Summary error from the Daemon.
        message: String,
        /// Per-file validation errors.
        errors: Vec<ReloadFileErrorDto>,
    },
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread::JoinHandle;

    use super::*;

    /// Serve exactly one canned HTTP response, then close the connection.
    fn mock_daemon(status_line: &str, body: &str) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock Daemon");
        let port = listener.local_addr().expect("mock address").port();
        let response = format!(
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept mock request");
            let mut buffer = [0_u8; 8192];
            let read = stream.read(&mut buffer).expect("read mock request");
            assert!(read > 0, "mock request was empty");
            stream
                .write_all(response.as_bytes())
                .expect("write mock response");
            stream.flush().expect("flush mock response");
        });
        (format!("http://127.0.0.1:{port}"), handle)
    }

    #[test]
    fn defaults_to_the_loopback_object() {
        let url = default_ruche_url();
        assert_eq!(url, "http://127.0.0.1:7420");
        assert_eq!(default_ruche_url(), url);
    }

    #[test]
    fn normalizes_the_base_url() {
        let client = HttpClient::new("  http://127.0.0.1:7420/  ").expect("build client");
        assert_eq!(client.base_url(), "http://127.0.0.1:7420");
        assert_eq!(
            HttpClient::new("http://127.0.0.1:7420")
                .expect("build client")
                .base_url(),
            "http://127.0.0.1:7420"
        );
    }

    #[test]
    fn rejects_an_empty_base_url() {
        assert!(matches!(
            HttpClient::new("   "),
            Err(HttpClientError::Unreachable { .. })
        ));
    }

    #[test]
    fn fails_fast_when_nothing_listens() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind probe port");
        let port = listener.local_addr().expect("probe address").port();
        drop(listener);

        let client = HttpClient::new(format!("http://127.0.0.1:{port}")).expect("build client");
        match client.health() {
            Err(HttpClientError::Unreachable { url, .. }) => assert_eq!(url, client.base_url()),
            other => panic!("expected Unreachable, got {other:?}"),
        }
    }

    #[test]
    fn parses_the_health_payload() {
        let (url, handle) = mock_daemon("200 OK", r#"{"status":"ok"}"#);
        let client = HttpClient::new(url).expect("build client");

        let health = client.health().expect("health response");
        assert_eq!(health.status, "ok");
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn parses_the_state_payload() {
        let (url, handle) = mock_daemon(
            "200 OK",
            r#"{"state_dir":"/tmp/ruche/.ruche","active_run":true}"#,
        );
        let client = HttpClient::new(url).expect("build client");

        let state = client.state().expect("state response");
        assert_eq!(state.state_dir, "/tmp/ruche/.ruche");
        assert!(state.active_run);
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn maps_a_missing_run_to_not_found() {
        let (url, handle) = mock_daemon("404 Not Found", r#"{"error":"run not found"}"#);
        let client = HttpClient::new(url).expect("build client");
        let id = RunId::new("run-1").expect("valid run id");

        match client.get_run(&id) {
            Err(HttpClientError::NotFound { id }) => assert_eq!(id, "run-1"),
            other => panic!("expected NotFound, got {other:?}"),
        }
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn parses_the_transcript_payload() {
        let (url, handle) = mock_daemon(
            "200 OK",
            r#"{"run_id":"run-1","exists":true,"truncated":false,"entries":[{"runner":"shell","stream":"stdout","text":"hello\n","truncated":false}]}"#,
        );
        let client = HttpClient::new(url).expect("build client");
        let id = RunId::new("run-1").expect("valid run id");

        let transcript = client.transcript(&id).expect("transcript response");
        assert_eq!(transcript.run_id, "run-1");
        assert!(transcript.exists);
        assert!(!transcript.truncated);
        assert_eq!(transcript.entries.len(), 1);
        assert_eq!(transcript.entries[0].stream, "stdout");
        assert_eq!(transcript.entries[0].text, "hello\n");
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn maps_a_missing_run_transcript_to_not_found() {
        let (url, handle) = mock_daemon("404 Not Found", r#"{"error":"run not found"}"#);
        let client = HttpClient::new(url).expect("build client");
        let id = RunId::new("run-1").expect("valid run id");

        match client.transcript(&id) {
            Err(HttpClientError::NotFound { id }) => assert_eq!(id, "run-1"),
            other => panic!("expected NotFound, got {other:?}"),
        }
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn maps_a_transcript_api_failure_to_api() {
        let (url, handle) = mock_daemon("500 Internal Server Error", r#"{"error":"boom"}"#);
        let client = HttpClient::new(url).expect("build client");
        let id = RunId::new("run-1").expect("valid run id");

        match client.transcript(&id) {
            Err(HttpClientError::Api { status, message }) => {
                assert_eq!(status, 500);
                assert_eq!(message, "boom");
            }
            other => panic!("expected Api, got {other:?}"),
        }
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn parses_a_manual_run_and_maps_cancel_conflicts() {
        let (url, handle) = mock_daemon(
            "201 Created",
            r#"{"id":"run-1","playbook":"deploy","runner_kind":"shell","harness_session_id":null,"resource_key":"jira:SAM-1","state_fingerprint":"abcdef","state":"active","phase":"executing","started_at":1,"ended_at":null,"summary":null,"error":null,"tokens":null,"cost":null}"#,
        );
        let client = HttpClient::new(url).expect("build client");
        let key = ResourceKey::jira("SAM-1").expect("valid key");

        let run = client
            .trigger_run("deploy", &key)
            .expect("trigger response");
        assert_eq!(run.id, "run-1");
        assert_eq!(run.state, "active");
        handle.join().expect("join mock Daemon");

        let (url, handle) = mock_daemon("409 Conflict", r#"{"error":"already ended"}"#);
        let client = HttpClient::new(url).expect("build client");
        let id = RunId::new("run-1").expect("valid run id");
        match client.cancel_run(&id) {
            Err(HttpClientError::Api { status, message }) => {
                assert_eq!(status, 409);
                assert_eq!(message, "already ended");
            }
            other => panic!("expected Api, got {other:?}"),
        }
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn parses_a_budget_reset_and_a_missing_marker() {
        let body = r#"{"playbook":"deploy","resource_key":"jira:SAM-1","reset_at":1234}"#;
        let (url, handle) = mock_daemon("200 OK", body);
        let client = HttpClient::new(url).expect("build client");
        let key = ResourceKey::jira("SAM-1").expect("valid key");

        let reset = client
            .reset_budget("deploy", &key)
            .expect("budget reset response");
        assert_eq!(reset.playbook, "deploy");
        assert_eq!(reset.resource_key, "jira:SAM-1");
        assert_eq!(reset.reset_at, Some(1234));
        handle.join().expect("join mock Daemon");

        let body = r#"{"playbook":"deploy","resource_key":"jira:SAM-1","reset_at":null}"#;
        let (url, handle) = mock_daemon("200 OK", body);
        let client = HttpClient::new(url).expect("build client");
        assert_eq!(
            client
                .latest_budget_reset("deploy", &key)
                .expect("latest marker response"),
            None
        );
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn maps_a_rejected_reload_to_its_per_file_errors() {
        let body = r#"{"error":"reload rejected: 1 Playbook file(s) have errors","errors":[{"path":"/tmp/broken.md","error":"bad frontmatter"}]}"#;
        let (url, handle) = mock_daemon("422 Unprocessable Entity", body);
        let client = HttpClient::new(url).expect("build client");

        match client.reload() {
            Err(HttpClientError::ReloadRejected {
                status,
                message,
                errors,
            }) => {
                assert_eq!(status, 422);
                assert!(message.contains("reload rejected"), "{message}");
                assert_eq!(errors.len(), 1);
                assert_eq!(errors[0].path, "/tmp/broken.md");
                assert_eq!(errors[0].error, "bad frontmatter");
            }
            other => panic!("expected ReloadRejected, got {other:?}"),
        }
        handle.join().expect("join mock Daemon");
    }

    #[test]
    fn surfaces_api_error_messages() {
        let (url, handle) = mock_daemon("500 Internal Server Error", r#"{"error":"boom"}"#);
        let client = HttpClient::new(url).expect("build client");

        match client.health() {
            Err(HttpClientError::Api { status, message }) => {
                assert_eq!(status, 500);
                assert_eq!(message, "boom");
            }
            other => panic!("expected Api, got {other:?}"),
        }
        handle.join().expect("join mock Daemon");
    }
}

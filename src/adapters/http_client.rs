//! Lightweight HTTP CLI client talking to the local Daemon over `$RUCHE_URL`.

use thiserror::Error;

use crate::adapters::api::{AuditDto, CorrelationDto, HealthResponse, RunDto};
use crate::domain::{ResourceKey, RunId};

/// HTTP client for short-lived `ruche` CLI subcommands.
#[derive(Debug, Clone)]
pub struct HttpClient {
    base_url: String,
}

impl HttpClient {
    /// Build a client from `$RUCHE_URL`, defaulting to `http://127.0.0.1:7420`.
    pub fn from_env() -> Result<Self, HttpClientError> {
        let url = std::env::var(crate::adapters::api::RUCHE_URL_ENV)
            .unwrap_or_else(|_| crate::adapters::api::default_ruche_url());
        Self::new(url)
    }

    /// Build a client targeting `base_url`.
    pub fn new(base_url: impl Into<String>) -> Result<Self, HttpClientError> {
        Ok(Self {
            base_url: base_url.into(),
        })
    }

    /// The Daemon base URL.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Check Daemon health (`GET /health`).
    pub fn health(&self) -> Result<HealthResponse, HttpClientError> {
        Err(HttpClientError::Unreachable {
            url: self.base_url.clone(),
            reason: "not implemented".to_owned(),
        })
    }

    /// Create a Correlation (`POST /api/correlations`).
    pub fn create_correlation(
        &self,
        _from: &ResourceKey,
        _to: &ResourceKey,
    ) -> Result<CorrelationDto, HttpClientError> {
        Err(HttpClientError::Unreachable {
            url: self.base_url.clone(),
            reason: "not implemented".to_owned(),
        })
    }

    /// List Correlations for a resource (`GET /api/correlations`).
    pub fn list_correlations(
        &self,
        _resource_key: &ResourceKey,
    ) -> Result<Vec<CorrelationDto>, HttpClientError> {
        Err(HttpClientError::Unreachable {
            url: self.base_url.clone(),
            reason: "not implemented".to_owned(),
        })
    }

    /// List Runs (`GET /api/runs`).
    pub fn list_runs(
        &self,
        _playbook: Option<&str>,
        _resource_key: Option<&ResourceKey>,
    ) -> Result<Vec<RunDto>, HttpClientError> {
        Err(HttpClientError::Unreachable {
            url: self.base_url.clone(),
            reason: "not implemented".to_owned(),
        })
    }

    /// Fetch one Run by id (`GET /api/runs/:id`).
    pub fn get_run(&self, _id: &RunId) -> Result<RunDto, HttpClientError> {
        Err(HttpClientError::Unreachable {
            url: self.base_url.clone(),
            reason: "not implemented".to_owned(),
        })
    }

    /// List trigger audits (`GET /api/audits`).
    pub fn list_audits(&self, _playbook: Option<&str>) -> Result<Vec<AuditDto>, HttpClientError> {
        Err(HttpClientError::Unreachable {
            url: self.base_url.clone(),
            reason: "not implemented".to_owned(),
        })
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
}

//! Read-only [`StorePort`] over the live Daemon HTTP API.
//!
//! `ruche preview` uses it only after `GET /api/state` proved that the Daemon
//! owns the selected state directory. Every read travels over the same HTTP
//! endpoints a CLI client uses; every write is refused.

use crate::adapters::api::DtoError;
use crate::adapters::http_client::{HttpClient, HttpClientError};
use crate::app::{StoreError, StorePort};
use crate::domain::{Correlation, ResourceKey, Run, RunId, TriggerAudit};

/// History read from a live Daemon instead of a stale SQLite snapshot.
#[derive(Debug)]
pub struct ApiStore {
    client: HttpClient,
    active_run: bool,
}

impl ApiStore {
    /// Build a store for a Daemon that reported `active_run`.
    pub fn new(client: HttpClient, active_run: bool) -> Self {
        Self { client, active_run }
    }
}

impl StorePort for ApiStore {
    fn recover_interrupted_runs(&mut self, _now: u64) -> Result<usize, StoreError> {
        Err(read_only())
    }

    fn has_active_run(&self) -> Result<bool, StoreError> {
        Ok(self.active_run)
    }

    fn list_runs_for_resource(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Vec<Run>, StoreError> {
        let dtos = self
            .client
            .list_runs(Some(playbook), Some(key))
            .map_err(request_error)?;
        dtos.iter()
            .map(Run::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(dto_error)
    }

    fn list_runs(
        &self,
        playbook: Option<&str>,
        key: Option<&ResourceKey>,
    ) -> Result<Vec<Run>, StoreError> {
        let dtos = self
            .client
            .list_runs(playbook, key)
            .map_err(request_error)?;
        dtos.iter()
            .map(Run::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(dto_error)
    }

    fn get_run(&self, id: &RunId) -> Result<Option<Run>, StoreError> {
        match self.client.get_run(id) {
            Ok(dto) => Run::try_from(&dto).map(Some).map_err(dto_error),
            Err(HttpClientError::NotFound { .. }) => Ok(None),
            Err(error) => Err(request_error(error)),
        }
    }

    fn save_run(&mut self, _run: &Run) -> Result<(), StoreError> {
        Err(read_only())
    }

    fn record_audit(&mut self, _audit: &TriggerAudit) -> Result<(), StoreError> {
        Err(read_only())
    }

    fn list_audits(&self, playbook: Option<&str>) -> Result<Vec<TriggerAudit>, StoreError> {
        let dtos = self.client.list_audits(playbook).map_err(request_error)?;
        dtos.iter()
            .map(TriggerAudit::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(dto_error)
    }

    fn record_budget_reset(
        &mut self,
        _playbook: &str,
        _key: &ResourceKey,
        _reset_at: u64,
    ) -> Result<(), StoreError> {
        Err(read_only())
    }

    fn latest_budget_reset(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<u64>, StoreError> {
        self.client
            .latest_budget_reset(playbook, key)
            .map_err(request_error)
    }

    fn save_correlation(&mut self, _correlation: &Correlation) -> Result<(), StoreError> {
        Err(read_only())
    }

    fn list_correlations(&self, key: &ResourceKey) -> Result<Vec<Correlation>, StoreError> {
        let dtos = self.client.list_correlations(key).map_err(request_error)?;
        dtos.iter()
            .map(Correlation::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(dto_error)
    }
}

fn read_only() -> StoreError {
    StoreError::backend("preview only reads history from the daemon")
}

fn dto_error(error: DtoError) -> StoreError {
    StoreError::corrupt(error.to_string())
}

fn request_error(error: HttpClientError) -> StoreError {
    match error {
        HttpClientError::NotFound { id } => {
            StoreError::corrupt(format!("run `{id}` was not found"))
        }
        other => StoreError::backend(other.to_string()),
    }
}

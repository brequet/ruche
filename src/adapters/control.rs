//! Shared Daemon control state: execution slot, cancellation, manual Runs,
//! Playbook reload and the active Playbook catalog.
//!
//! `ruche serve` owns one [`DaemonControl`]. Both the poller and the HTTP API
//! act through it, so a manual Run and a polled cycle can never claim the
//! single execution slot at once or overwrite each other's cancellation token.
//! Reloading swaps the catalog atomically and never touches an in-flight cycle,
//! which keeps the Playbook it cloned when the cycle began.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use thiserror::Error;

use crate::adapters::http::SharedStore;
use crate::adapters::loader::{self, PlaybookFileError};
use crate::adapters::opencode::OpenCodeAdapter;
use crate::adapters::shell::ShellRunner;
use crate::adapters::sources::SourceRegistry;
use crate::adapters::sqlite::SqliteStore;
use crate::app::{
    CancellationToken, Clock, CycleRequest, ExecutionError, ExecutionHandle, ExecutionOutcome,
    ExecutionPort, ExecutionRequest, OrchestratorError, StopReason, StoreError, StorePort,
    evaluate_and_run_playbook, execute_prepared_run, manual_candidate, prepare_manual_run,
};
use crate::domain::{Candidate, Config, Playbook, ResourceKey, Run, RunError, RunId, RunState};

/// How long a human cancellation request waits for the active cycle to record
/// the Cancelled state before answering `202 Accepted` with the active Run.
const CANCEL_SETTLE_TIMEOUT: Duration = Duration::from_secs(2);

/// How often the cancellation request checks whether the cycle settled.
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Builds the Harness adapter one cycle executes through.
///
/// Production builds [`OpenCodeAdapter`]; a unit test injects a fake that
/// observes the cycle's [`CancellationToken`].
pub(crate) type ExecutionFactory = Arc<dyn Fn() -> CycleExecution + Send + Sync>;

/// The Harness one cycle executes through.
pub(crate) enum CycleExecution {
    /// The production `opencode` adapter.
    OpenCode(OpenCodeAdapter),
    /// A test double replacing the Harness.
    #[cfg(test)]
    Fake(Box<dyn ExecutionPort + Send>),
}

impl ExecutionPort for CycleExecution {
    fn start(&mut self, request: ExecutionRequest<'_>) -> Result<ExecutionHandle, ExecutionError> {
        match self {
            Self::OpenCode(adapter) => adapter.start(request),
            #[cfg(test)]
            Self::Fake(fake) => fake.start(request),
        }
    }

    fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
        match self {
            Self::OpenCode(adapter) => adapter.wait(handle),
            #[cfg(test)]
            Self::Fake(fake) => fake.wait(handle),
        }
    }

    fn cancel(&mut self, handle: &ExecutionHandle) -> Result<(), ExecutionError> {
        match self {
            Self::OpenCode(adapter) => adapter.cancel(handle),
            #[cfg(test)]
            Self::Fake(fake) => fake.cancel(handle),
        }
    }
}

/// The `opencode` adapter the Daemon uses in production.
pub(crate) fn opencode_execution() -> CycleExecution {
    CycleExecution::OpenCode(OpenCodeAdapter::new("opencode"))
}

/// A `Clock` that can be shared without making the Daemon generic.
#[derive(Clone)]
pub(crate) struct SharedClock(Arc<dyn Clock + Send + Sync>);

impl SharedClock {
    pub(crate) fn new<C>(clock: Arc<C>) -> Self
    where
        C: Clock + Send + Sync + 'static,
    {
        Self(clock)
    }
}

impl Clock for SharedClock {
    fn now_secs(&self) -> u64 {
        self.0.now_secs()
    }
}

/// Why a cycle could not claim the single execution slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimError {
    /// Another cycle already owns the slot.
    Busy,
    /// The Daemon is shutting down and refuses new cycles.
    Stopped,
}

/// The cycle currently owning the single execution slot, if any.
///
/// The poller, manual triggers and the HTTP cancel handler share one instance.
/// Each cycle claims a fresh [`CancellationToken`] with its Run id before its
/// blocking work starts; shutdown stops the current token as `Shutdown` and
/// refuses any later claim, while a human cancel stops only the matching Run's
/// token as `HumanCancel`.
#[derive(Debug, Default)]
pub(crate) struct ActiveCycle {
    /// Set by shutdown; a claim afterwards is refused.
    stopped: AtomicBool,
    next_sequence: AtomicU64,
    current: Mutex<Option<InstalledToken>>,
}

#[derive(Debug)]
struct InstalledToken {
    sequence: u64,
    run_id: RunId,
    token: CancellationToken,
}

impl ActiveCycle {
    /// Claim the slot for `run_id` and return its sequence and token.
    pub(crate) fn claim(&self, run_id: RunId) -> Result<(u64, CancellationToken), ClaimError> {
        let mut current = self.current.lock().map_err(|_| ClaimError::Stopped)?;
        if self.stopped.load(Ordering::SeqCst) {
            return Err(ClaimError::Stopped);
        }
        if current.is_some() {
            return Err(ClaimError::Busy);
        }
        let sequence = self.next_sequence.fetch_add(1, Ordering::SeqCst);
        let token = CancellationToken::new();
        *current = Some(InstalledToken {
            sequence,
            run_id,
            token: token.clone(),
        });
        Ok((sequence, token))
    }

    /// Clear the slot only when `sequence` still owns it.
    pub(crate) fn clear(&self, sequence: u64) {
        if let Ok(mut current) = self.current.lock()
            && current
                .as_ref()
                .is_some_and(|installed| installed.sequence == sequence)
        {
            *current = None;
        }
    }

    /// Stop the matching active cycle as a human cancellation.
    pub(crate) fn cancel_run(&self, run_id: &RunId) -> bool {
        if let Ok(current) = self.current.lock()
            && let Some(installed) = current.as_ref()
            && &installed.run_id == run_id
        {
            installed.token.stop(StopReason::HumanCancel);
            return true;
        }
        false
    }

    /// Whether `run_id` still owns the slot.
    pub(crate) fn owns(&self, run_id: &RunId) -> bool {
        self.current
            .lock()
            .map(|current| {
                current
                    .as_ref()
                    .is_some_and(|installed| &installed.run_id == run_id)
            })
            .unwrap_or(false)
    }

    /// Stop the active cycle as a Daemon shutdown and refuse later claims.
    pub(crate) fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Ok(current) = self.current.lock()
            && let Some(installed) = current.as_ref()
        {
            installed.token.stop(StopReason::Shutdown);
        }
    }
}

/// The Playbooks currently active for the Daemon.
#[derive(Debug, Default)]
struct PlaybookSet {
    /// Every loaded Playbook, including those whose Source is not configured.
    all: Vec<Playbook>,
    /// The subset the poller may poll.
    polled: Vec<Playbook>,
}

/// Atomically swappable Playbook set shared by the poller and the HTTP API.
#[derive(Debug, Default)]
struct PlaybookCatalog {
    inner: RwLock<Arc<PlaybookSet>>,
}

impl PlaybookCatalog {
    fn new(all: Vec<Playbook>, polled: Vec<Playbook>) -> Self {
        Self {
            inner: RwLock::new(Arc::new(PlaybookSet { all, polled })),
        }
    }

    fn snapshot(&self) -> Arc<PlaybookSet> {
        match self.inner.read() {
            Ok(guard) => Arc::clone(&guard),
            Err(poisoned) => Arc::clone(&poisoned.into_inner()),
        }
    }

    fn replace(&self, set: PlaybookSet) {
        let next = Arc::new(set);
        match self.inner.write() {
            Ok(mut guard) => *guard = next,
            Err(poisoned) => *poisoned.into_inner() = next,
        }
    }
}

/// Everything the Daemon control needs to build one instance.
pub(crate) struct ControlDeps {
    pub(crate) clock: SharedClock,
    pub(crate) registry: Arc<SourceRegistry>,
    pub(crate) store: SharedStore<SqliteStore>,
    pub(crate) config: Config,
    pub(crate) state_dir: PathBuf,
    pub(crate) ruche_url: String,
    pub(crate) playbooks_dir: PathBuf,
    pub(crate) playbooks: Vec<Playbook>,
    pub(crate) execution_factory: ExecutionFactory,
}

/// The outcome of a human cancellation request.
#[derive(Debug)]
pub(crate) struct CancelResult {
    /// The Run as last observed.
    pub(crate) run: Run,
    /// Whether the Run reached its terminal Cancelled state before the wait.
    pub(crate) settled: bool,
}

/// Why a human cancellation request failed.
#[derive(Debug, Error)]
pub(crate) enum CancelError {
    /// The store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// No Run has that id.
    #[error("run `{0}` was not found")]
    NotFound(RunId),
    /// The Run had already ended.
    #[error("run `{run_id}` already ended as `{state}`")]
    AlreadyTerminal {
        /// The Run id.
        run_id: RunId,
        /// Its terminal state label.
        state: &'static str,
    },
    /// The direct cancellation transition was refused.
    #[error(transparent)]
    Run(#[from] RunError),
}

/// Why a manual trigger failed.
#[derive(Debug, Error)]
pub(crate) enum TriggerError {
    /// No loaded Playbook has that name.
    #[error("Playbook `{0}` was not found")]
    UnknownPlaybook(String),
    /// A Run already holds the execution slot.
    #[error("the execution slot is busy")]
    Busy,
    /// The Daemon is shutting down.
    #[error("the Daemon is shutting down")]
    ShuttingDown,
    /// The store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Preparing or advancing the Run failed.
    #[error(transparent)]
    Orchestrator(#[from] OrchestratorError),
    /// A Run id could not be allocated.
    #[error("cannot allocate a Run id: {0}")]
    Runtime(String),
}

/// Shared control state for one Daemon.
pub(crate) struct DaemonControl {
    clock: SharedClock,
    registry: Arc<SourceRegistry>,
    store: SharedStore<SqliteStore>,
    config: Config,
    state_dir: PathBuf,
    ruche_url: String,
    playbooks_dir: PathBuf,
    catalog: PlaybookCatalog,
    active: Arc<ActiveCycle>,
    execution_factory: ExecutionFactory,
}

impl fmt::Debug for DaemonControl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DaemonControl")
            .field("state_dir", &self.state_dir)
            .field("playbooks_dir", &self.playbooks_dir)
            .finish_non_exhaustive()
    }
}

impl DaemonControl {
    /// Build the shared control state for one Daemon.
    pub(crate) fn new(deps: ControlDeps) -> Self {
        let polled = deps
            .playbooks
            .iter()
            .filter(|playbook| deps.registry.supports(playbook))
            .cloned()
            .collect();
        let catalog = PlaybookCatalog::new(deps.playbooks, polled);
        Self {
            clock: deps.clock,
            registry: deps.registry,
            store: deps.store,
            config: deps.config,
            state_dir: deps.state_dir,
            ruche_url: deps.ruche_url,
            playbooks_dir: deps.playbooks_dir,
            catalog,
            active: Arc::new(ActiveCycle::default()),
            execution_factory: deps.execution_factory,
        }
    }

    /// A handle to the Daemon's store.
    pub(crate) fn store(&self) -> SharedStore<SqliteStore> {
        Arc::clone(&self.store)
    }

    /// The canonical `.ruche/` directory.
    pub(crate) fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    /// The configured Source registry.
    pub(crate) fn registry(&self) -> Arc<SourceRegistry> {
        Arc::clone(&self.registry)
    }

    /// Current time as the Daemon sees it.
    pub(crate) fn now_secs(&self) -> u64 {
        self.clock.now_secs()
    }

    /// Every Playbook currently loaded, including unsupported Sources.
    pub(crate) fn playbooks(&self) -> Vec<Playbook> {
        self.catalog.snapshot().all.clone()
    }

    /// The subset of Playbooks the poller may poll.
    pub(crate) fn polled_playbooks(&self) -> Vec<Playbook> {
        self.catalog.snapshot().polled.clone()
    }

    /// Stop the active cycle as a Daemon shutdown.
    pub(crate) fn shutdown(&self) {
        self.active.shutdown();
    }

    /// Re-read and validate the Playbook directory, swapping the active set on
    /// success and leaving the previous set intact on any error.
    pub(crate) fn reload(&self) -> Result<Vec<String>, Vec<PlaybookFileError>> {
        let all = loader::load_playbooks_reporting(&self.playbooks_dir)?;
        report_unsupported_playbooks(&all, &self.registry);
        let polled = all
            .iter()
            .filter(|playbook| self.registry.supports(playbook))
            .cloned()
            .collect();
        let names: Vec<String> = all
            .iter()
            .map(|playbook| playbook.name().to_owned())
            .collect();
        self.catalog.replace(PlaybookSet { all, polled });
        Ok(names)
    }

    /// Request a human cancellation of one active Run.
    ///
    /// The store check, active-token signal and wait are ordered so a Run that
    /// already ended is rejected and a live cycle is asked to stop exactly
    /// once. A Run marked active without a matching live cycle (for example a
    /// Run seeded in the store) is cancelled directly.
    pub(crate) async fn cancel_run(&self, run_id: &RunId) -> Result<CancelResult, CancelError> {
        let run = self
            .load_run(run_id)?
            .ok_or_else(|| CancelError::NotFound(run_id.clone()))?;
        if run.is_terminal() {
            return Err(CancelError::AlreadyTerminal {
                run_id: run_id.clone(),
                state: run.state().label(),
            });
        }

        if self.active.cancel_run(run_id) {
            let deadline = Instant::now() + CANCEL_SETTLE_TIMEOUT;
            loop {
                let run = self
                    .load_run(run_id)?
                    .ok_or_else(|| CancelError::NotFound(run_id.clone()))?;
                if run.is_terminal() {
                    if matches!(run.state(), RunState::Cancelled { .. }) {
                        if !self.active.owns(run_id) || Instant::now() >= deadline {
                            return Ok(CancelResult { run, settled: true });
                        }
                    } else {
                        return Err(CancelError::AlreadyTerminal {
                            run_id: run_id.clone(),
                            state: run.state().label(),
                        });
                    }
                } else if Instant::now() >= deadline {
                    return Ok(CancelResult {
                        run,
                        settled: false,
                    });
                }
                tokio::time::sleep(CANCEL_POLL_INTERVAL).await;
            }
        }

        // No live cycle owns this active Run: cancel it directly under the
        // store lock so a terminal Run can never be rewritten.
        let now = self.clock.now_secs();
        let mut store = self
            .store
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        let Some(mut run) = store.get_run(run_id)? else {
            return Err(CancelError::NotFound(run_id.clone()));
        };
        if run.is_terminal() {
            return Err(CancelError::AlreadyTerminal {
                run_id: run_id.clone(),
                state: run.state().label(),
            });
        }
        run.cancel(now)?;
        store.save_run(&run)?;
        drop(store);
        Ok(CancelResult { run, settled: true })
    }

    /// Manually start one Playbook against one ResourceKey.
    ///
    /// The Run and its `Fire` audit are persisted before returning, so the
    /// HTTP response carries a real Run identity; the runner work continues in
    /// the background on a blocking thread. The slot is held from the claim
    /// through the end of that work.
    pub(crate) async fn trigger_manual(
        &self,
        playbook_name: &str,
        resource_key: ResourceKey,
    ) -> Result<Run, TriggerError> {
        let playbook = self
            .catalog
            .snapshot()
            .all
            .iter()
            .find(|playbook| playbook.name() == playbook_name)
            .cloned()
            .ok_or_else(|| TriggerError::UnknownPlaybook(playbook_name.to_owned()))?;

        let run_id = next_run_id().map_err(TriggerError::Runtime)?;
        let (sequence, cancel) =
            self.active
                .claim(run_id.clone())
                .map_err(|error| match error {
                    ClaimError::Busy => TriggerError::Busy,
                    ClaimError::Stopped => TriggerError::ShuttingDown,
                })?;
        if cancel.is_cancelled() {
            self.active.clear(sequence);
            return Err(TriggerError::ShuttingDown);
        }

        let candidate = manual_candidate(&playbook, resource_key, &run_id);
        let mut store = Arc::clone(&self.store);
        let config = self.config.clone();
        let ruche_url = self.ruche_url.clone();
        let prepared = {
            let request = CycleRequest {
                playbook: &playbook,
                candidate: &candidate,
                config: &config,
                run_id: run_id.clone(),
                ruche_url: &ruche_url,
                cancel: &cancel,
            };
            match prepare_manual_run(&mut store, &self.clock, &request) {
                Ok(prepared) => prepared,
                Err(error) => {
                    self.active.clear(sequence);
                    return Err(match error {
                        OrchestratorError::SlotBusy => TriggerError::Busy,
                        OrchestratorError::Store(error) => TriggerError::Store(error),
                        other => TriggerError::Orchestrator(other),
                    });
                }
            }
        };
        let run = prepared.run().clone();

        let state_dir = self.state_dir.clone();
        let execution_factory = Arc::clone(&self.execution_factory);
        let clock = self.clock.clone();
        let active = Arc::clone(&self.active);
        let cancel_for_task = cancel.clone();
        tokio::task::spawn_blocking(move || {
            let mut shell = ShellRunner::under(&state_dir);
            let mut execution = execution_factory();
            let request = CycleRequest {
                playbook: &playbook,
                candidate: &candidate,
                config: &config,
                run_id,
                ruche_url: &ruche_url,
                cancel: &cancel_for_task,
            };
            let result = execute_prepared_run(
                &mut store,
                &mut shell,
                &mut execution,
                &clock,
                &request,
                prepared,
            );
            active.clear(sequence);
            if let Err(error) = result {
                eprintln!(
                    "ruche: manual Run for Playbook `{}` on {} failed: {error}",
                    playbook.name(),
                    candidate.resource_key
                );
            }
        });

        Ok(run)
    }

    /// Run one polled Candidate on a blocking thread, claiming the slot first.
    pub(crate) async fn run_cycle(&self, playbook: &Playbook, candidate: Candidate, name: &str) {
        let run_id = match next_run_id() {
            Ok(run_id) => run_id,
            Err(error) => {
                eprintln!("ruche: {error}");
                return;
            }
        };
        let (sequence, cancel) = match self.active.claim(run_id.clone()) {
            Ok(claimed) => claimed,
            Err(ClaimError::Busy | ClaimError::Stopped) => return,
        };
        if cancel.is_cancelled() {
            // Shutdown raced this cycle: do not create a Run, a Workspace or
            // an audit row that would only be discarded.
            self.active.clear(sequence);
            return;
        }

        let resource_key = candidate.resource_key.to_string();
        let mut store = Arc::clone(&self.store);
        let state_dir = self.state_dir.clone();
        let execution_factory = Arc::clone(&self.execution_factory);
        let clock = self.clock.clone();
        let config = self.config.clone();
        let playbook = playbook.clone();
        let ruche_url = self.ruche_url.clone();
        let result = tokio::task::spawn_blocking(move || {
            let mut shell = ShellRunner::under(&state_dir);
            let mut execution = execution_factory();
            let request = CycleRequest {
                playbook: &playbook,
                candidate: &candidate,
                config: &config,
                run_id,
                ruche_url: &ruche_url,
                cancel: &cancel,
            };
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &request)
        })
        .await;

        // Only this cycle may clear its own slot: a later one may already have
        // claimed a fresher token.
        self.active.clear(sequence);

        match result {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                eprintln!("ruche: Playbook `{name}` failed on {resource_key}: {error}");
            }
            Err(error) => {
                eprintln!(
                    "ruche: the cycle for Playbook `{name}` on {resource_key} failed: {error}"
                );
            }
        }
    }

    fn load_run(&self, run_id: &RunId) -> Result<Option<Run>, StoreError> {
        let store = self
            .store
            .lock()
            .map_err(|_| StoreError::backend("store lock poisoned"))?;
        store.get_run(run_id)
    }
}

/// Report each Playbook the registry cannot poll, once the set changes.
pub(crate) fn report_unsupported_playbooks(playbooks: &[Playbook], registry: &SourceRegistry) {
    for playbook in playbooks {
        let missing = registry.missing_sources(playbook);
        if missing.is_empty() {
            continue;
        }
        eprintln!(
            "ruche: not polling Playbook `{}`: no Source for {}",
            playbook.name(),
            missing.join(", ")
        );
    }
}

/// Process-wide sequence keeping Run ids unique within one millisecond.
static RUN_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Allocate a Run id unique within this process and across restarts.
pub(crate) fn next_run_id() -> Result<RunId, String> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let sequence = RUN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    RunId::new(format!("run-{millis}-{sequence}"))
        .map_err(|error| format!("cannot allocate a Run id: {error}"))
}

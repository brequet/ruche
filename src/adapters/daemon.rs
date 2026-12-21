//! The `ruche serve` Daemon lifecycle.

use std::collections::BTreeMap;
#[cfg(test)]
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use thiserror::Error;

use crate::adapters::api::{DEFAULT_HOST, DEFAULT_PORT};
use crate::adapters::control::{
    ControlDeps, DaemonControl, ExecutionFactory, SharedClock, opencode_execution,
    report_unsupported_playbooks,
};
use crate::adapters::http::SharedStore;
use crate::adapters::loader::{self, LoadError, PlaybookFileError, SystemClock};
use crate::adapters::lockfile::RucheLock;
use crate::adapters::sources::configured_registry;
use crate::adapters::sqlite::SqliteStore;
use crate::app::{Clock, recover_on_startup};
use crate::domain::{Candidate, Config, DurationSpec, Playbook, TriggerSpec};

/// How often the Daemon's polling loop wakes.
///
/// Each wake asks [`PollSchedule`] which triggers are due; a Source is never
/// polled faster than the `poll_interval` it was registered with. Cron is
/// registered at `cron::CRON_POLL_INTERVAL` (1 s), so the base cadence matches
/// it.
const TICK_INTERVAL: Duration = Duration::from_secs(1);

/// Options for starting the Daemon (`ruche serve`).
#[derive(Debug, Clone)]
pub struct ServeOptions {
    /// Path to `config.yaml`.
    pub config_path: PathBuf,
    /// Directory containing `*.md` Playbooks.
    pub playbooks_dir: PathBuf,
    /// Path to the `.ruche/` state directory.
    pub state_dir: PathBuf,
    /// Loopback TCP port to bind (`127.0.0.1:<port>`).
    pub port: u16,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            config_path: PathBuf::from("config.yaml"),
            playbooks_dir: PathBuf::from("playbooks"),
            state_dir: PathBuf::from(".ruche"),
            port: DEFAULT_PORT,
        }
    }
}

/// A started Daemon, controllable in process.
///
/// [`RunningDaemon::start`] is synchronous: it takes the `.ruche/` lock, opens
/// SQLite, recovers Runs left active by a previous process, loads configuration
/// and Playbooks, and binds the listener before returning. The `axum` HTTP
/// listener then runs on a dedicated background thread with its own Tokio
/// runtime, so a synchronous caller (a `#[test]` using `reqwest::blocking`, or
/// `serve`) never has to own a runtime itself.
#[derive(Debug)]
pub struct RunningDaemon {
    base_url: String,
    port: u16,
    state_dir: PathBuf,
    config: Config,
    control: Arc<DaemonControl>,
    /// Proof of `.ruche/` ownership, held until the thread has joined.
    ///
    /// Keeping it here, rather than inside the serving future, closes the
    /// window in which the listener has stopped but a `spawn_blocking` cycle
    /// still writes to `.ruche/`.
    _lock: RucheLock,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    join: Option<std::thread::JoinHandle<()>>,
    failure: Arc<Mutex<Option<DaemonError>>>,
}

impl RunningDaemon {
    /// Start the Daemon and return once the listener is bound and serving.
    ///
    /// A `port` of `0` asks the OS for an ephemeral port; [`Self::port`] and
    /// [`Self::base_url`] report the one actually bound.
    ///
    /// # Errors
    ///
    /// Returns [`DaemonError`] if configuration or Playbooks are invalid, if
    /// another Daemon holds the `.ruche/` lock, if SQLite cannot be opened or
    /// recovered, or if the listener cannot be bound.
    pub fn start(options: ServeOptions) -> Result<Self, DaemonError> {
        Self::start_with(options, Arc::new(opencode_execution))
    }

    /// [`Self::start`] with an injected Harness factory, for tests.
    fn start_with(
        options: ServeOptions,
        execution_factory: ExecutionFactory,
    ) -> Result<Self, DaemonError> {
        let config = loader::load_config(&options.config_path)?;
        let playbooks = loader::load_playbooks(&options.playbooks_dir)?;

        let lock = RucheLock::acquire(&options.state_dir)?;
        // `ruche preview` verifies it is looking at the same state directory as
        // the live Daemon, so both sides compare canonical paths.
        let state_dir = options.state_dir.canonicalize().map_err(|error| {
            daemon_error(
                format!(
                    "cannot canonicalize the state directory `{}`",
                    options.state_dir.display()
                ),
                error,
            )
        })?;
        let mut store = SqliteStore::open(&state_dir)?;
        recover_on_startup(&mut store, SystemClock.now_secs())?;
        let store: SharedStore<SqliteStore> = Arc::new(Mutex::new(store));

        let listener =
            std::net::TcpListener::bind((DEFAULT_HOST, options.port)).map_err(|error| {
                daemon_error(
                    format!("cannot bind {DEFAULT_HOST}:{}", options.port),
                    error,
                )
            })?;
        listener
            .set_nonblocking(true)
            .map_err(|error| daemon_error("cannot make the daemon listener non-blocking", error))?;
        let bound_port = listener
            .local_addr()
            .map_err(|error| daemon_error("cannot read the daemon listener address", error))?
            .port();
        let base_url = format!("http://{DEFAULT_HOST}:{bound_port}");

        let clock = Arc::new(SystemClock);
        let registry = configured_registry(&config, Arc::clone(&clock))?;
        report_unsupported_playbooks(&playbooks, &registry);
        let registry = Arc::new(registry);
        let control = Arc::new(DaemonControl::new(ControlDeps {
            clock: SharedClock::new(clock),
            registry,
            store: Arc::clone(&store),
            config: config.clone(),
            state_dir: state_dir.clone(),
            ruche_url: base_url.clone(),
            playbooks_dir: options.playbooks_dir.clone(),
            playbooks: playbooks.clone(),
            execution_factory,
        }));

        let poller = Poller {
            control: Arc::clone(&control),
        };

        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let failure: Arc<Mutex<Option<DaemonError>>> = Arc::new(Mutex::new(None));
        let thread_failure = Arc::clone(&failure);
        let router_store = Arc::clone(&store);
        let router_control = Arc::clone(&control);

        let join = std::thread::Builder::new()
            .name("ruche-daemon".to_owned())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        set_failure(
                            &thread_failure,
                            daemon_error("cannot build the daemon runtime", error),
                        );
                        return;
                    }
                };

                let outcome = runtime.block_on(async move {
                    let listener =
                        tokio::net::TcpListener::from_std(listener).map_err(|error| {
                            daemon_error("cannot register the daemon listener", error)
                        })?;

                    let _ = ready_tx.send(());

                    // One oneshot fans out to the HTTP listener and the polling
                    // loop.
                    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
                    tokio::spawn(async move {
                        let _ = shutdown_rx.await;
                        let _ = stop_tx.send(true);
                    });

                    let poller = tokio::spawn(poller.run(stop_rx.clone()));
                    let http = axum::serve(
                        listener,
                        crate::adapters::http::router(router_store, router_control),
                    )
                    .with_graceful_shutdown(wait_for_stop(stop_rx));
                    let result = http
                        .await
                        .map_err(|error| daemon_error("the daemon HTTP listener failed", error));

                    // The poller observes the same stop signal; aborting is a
                    // belt-and-braces guard should the shutdown bridge have died.
                    poller.abort();
                    let _ = poller.await;
                    result
                });

                if let Err(error) = outcome {
                    set_failure(&thread_failure, error);
                }
            })
            .map_err(|error| daemon_error("cannot spawn the daemon thread", error))?;

        if ready_rx.recv().is_err() {
            let _ = join.join();
            return Err(take_failure(&failure));
        }

        eprintln!("ruche: listening on {base_url}");

        Ok(Self {
            base_url,
            port: bound_port,
            state_dir,
            config,
            control,
            _lock: lock,
            shutdown: Some(shutdown),
            join: Some(join),
            failure,
        })
    }

    /// The base URL the Daemon is listening on (`$RUCHE_URL`).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The TCP port the Daemon actually bound.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The canonical path of the `.ruche/` directory the Daemon owns.
    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    /// A handle to the Daemon's SQLite store.
    pub fn store(&self) -> SharedStore<SqliteStore> {
        self.control.store()
    }

    /// The resolved configuration the Daemon loaded.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The Playbooks currently active for the Daemon.
    ///
    /// Reloading swaps this set atomically; an in-flight cycle keeps the
    /// Playbook it started with.
    pub fn playbooks(&self) -> Vec<Playbook> {
        self.control.playbooks()
    }

    /// Stop the Daemon gracefully, join its thread and release the lock.
    ///
    /// # Errors
    ///
    /// Returns [`DaemonError::Runtime`] if the background runtime failed after
    /// the Daemon started serving.
    pub fn shutdown(mut self) -> Result<(), DaemonError> {
        self.stop_and_join()
    }

    fn stop_and_join(&mut self) -> Result<(), DaemonError> {
        // Cancel the in-flight Harness before joining: a graceful shutdown must
        // not wait for an agent execution whose budget is an hour. The slot
        // also refuses any cycle claimed after this point.
        self.control.shutdown();
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }

        match self.failure.lock() {
            Ok(mut slot) => match slot.take() {
                Some(error) => Err(error),
                None => Ok(()),
            },
            Err(_) => Err(DaemonError::Runtime(
                "the Daemon failure slot was poisoned".to_owned(),
            )),
        }
    }
}

impl Drop for RunningDaemon {
    fn drop(&mut self) {
        // A test that panics, or a caller that forgets `shutdown`, must still
        // stop the Daemon and release the `.ruche/` lock.
        let _ = self.stop_and_join();
    }
}

/// Run the Daemon until a shutdown signal arrives: `SIGINT` or `SIGTERM` on
/// Unix, `Ctrl+C` elsewhere. On Unix, `SIGHUP` reloads Playbooks without
/// stopping the Daemon; a failed reload keeps the previous set and is logged.
///
/// # Errors
///
/// Returns [`DaemonError`] if locking, SQLite initialization, configuration or
/// Playbook loading, or listener binding fails.
pub fn serve(options: ServeOptions) -> Result<(), DaemonError> {
    let daemon = RunningDaemon::start(options)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| daemon_error("cannot build the signal runtime", error))?;
    runtime.block_on(wait_for_signals(&daemon))?;
    daemon.shutdown()
}

impl RunningDaemon {
    fn reload_playbooks(&self) -> Result<Vec<String>, Vec<PlaybookFileError>> {
        self.control.reload()
    }

    fn report_reload(&self) {
        match self.reload_playbooks() {
            Ok(names) => {
                eprintln!(
                    "ruche: reloaded {} Playbook(s): {}",
                    names.len(),
                    names.join(", ")
                );
            }
            Err(errors) => {
                for error in errors {
                    eprintln!(
                        "ruche: reload failed for `{}`: {}",
                        error.path.display(),
                        error.error
                    );
                }
            }
        }
    }
}

/// Resolve when the Daemon receives `SIGINT` or `SIGTERM`; reload on `SIGHUP`.
#[cfg(unix)]
async fn wait_for_signals(daemon: &RunningDaemon) -> Result<(), DaemonError> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt())
        .map_err(|error| daemon_error("cannot listen for SIGINT", error))?;
    let mut terminate = signal(SignalKind::terminate())
        .map_err(|error| daemon_error("cannot listen for SIGTERM", error))?;
    let mut hangup = signal(SignalKind::hangup())
        .map_err(|error| daemon_error("cannot listen for SIGHUP", error))?;

    loop {
        tokio::select! {
            _ = interrupt.recv() => return Ok(()),
            _ = terminate.recv() => return Ok(()),
            _ = hangup.recv() => daemon.report_reload(),
        }
    }
}

/// Resolve once the process receives `Ctrl+C`.
#[cfg(not(unix))]
async fn wait_for_signals(_daemon: &RunningDaemon) -> Result<(), DaemonError> {
    tokio::signal::ctrl_c()
        .await
        .map_err(|error| daemon_error("cannot listen for SIGINT", error))
}

/// Everything the Source poll loop needs for the Daemon's lifetime.
struct Poller {
    control: Arc<DaemonControl>,
}

impl Poller {
    /// Poll the triggers that are due and run what their Sources surface.
    ///
    /// The loop wakes on a fixed tick, asks [`PollSchedule`] which triggers are
    /// due according to the injected [`Clock`], and awaits each orchestration
    /// cycle before continuing, so the single execution slot is never
    /// oversubscribed. Blocking Source work and cycles run on `spawn_blocking`;
    /// only the waiting stays async.
    async fn run(self, mut stop: tokio::sync::watch::Receiver<bool>) {
        let mut schedule = PollSchedule::new();
        let mut ticker = tokio::time::interval(TICK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
            }
            if *stop.borrow() {
                break;
            }

            let now = self.control.now_secs();
            if !self.poll_due(&mut schedule, now, &stop).await {
                return;
            }
        }
    }

    /// Poll every trigger due at `now`, then feed its Candidates to the
    /// orchestrator in order.
    ///
    /// The whole sweep is planned against one snapshot of [`PollSchedule`]
    /// before any Source is called. Stamping while planning would let the first
    /// Playbook claim a Source and starve every later Playbook of the same
    /// namespace, even though each owns a distinct query. Each Source is
    /// stamped with the instant its call is dispatched, not with the sweep
    /// start, so a slow earlier trigger cannot compress the next interval.
    ///
    /// Returns `false` when the stop signal arrived mid-sweep.
    async fn poll_due(
        &self,
        schedule: &mut PollSchedule,
        now: u64,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) -> bool {
        let playbooks = self.control.polled_playbooks();
        let registry = self.control.registry();
        let plan: Vec<(Playbook, Vec<TriggerSpec>)> = playbooks
            .iter()
            .map(|playbook| {
                let due = schedule
                    .due_triggers(playbook, now, |source| registry.poll_interval(source))
                    .into_iter()
                    .cloned()
                    .collect();
                (playbook.clone(), due)
            })
            .collect();

        for (playbook, triggers) in plan {
            let name = playbook.name().to_owned();
            for trigger in triggers {
                if *stop.borrow() {
                    return false;
                }
                let source = trigger.source();
                // The interval starts when the call is actually dispatched: a
                // long Run of an earlier trigger may have delayed it.
                schedule.mark_polled(source, self.control.now_secs());

                let candidates = {
                    let registry = Arc::clone(&registry);
                    let playbook = playbook.clone();
                    let trigger = trigger.clone();
                    match tokio::task::spawn_blocking(move || {
                        registry.poll_trigger(&playbook, &trigger)
                    })
                    .await
                    {
                        Ok(Ok(candidates)) => candidates,
                        Ok(Err(error)) => {
                            eprintln!(
                                "ruche: polling {source} for Playbook `{name}` failed: {error}"
                            );
                            continue;
                        }
                        Err(error) => {
                            eprintln!(
                                "ruche: the poll for Playbook `{name}` failed to complete: {error}"
                            );
                            continue;
                        }
                    }
                };

                for (position, candidate) in candidates.into_iter().enumerate() {
                    if *stop.borrow() {
                        return false;
                    }
                    if position == 0 {
                        // The batch was just observed: this Candidate is fresh.
                        self.control.run_cycle(&playbook, candidate, &name).await;
                        continue;
                    }
                    // Everything after the first Candidate may have waited
                    // behind an earlier Run, so it must be freshly eligible at
                    // dispatch.
                    match self
                        .refresh_candidate(&playbook, &trigger, &candidate, &name, source)
                        .await
                    {
                        RefreshedCandidate::Present(fresh) => {
                            self.control.run_cycle(&playbook, fresh, &name).await;
                        }
                        RefreshedCandidate::Absent => {
                            eprintln!(
                                "ruche: skipping {} for Playbook `{name}`: no longer surfaced by {source}",
                                candidate.resource_key
                            );
                        }
                        RefreshedCandidate::Deferred => {}
                    }
                }
            }
        }
        true
    }

    /// Re-observe a Candidate that waited behind another Run in the same batch.
    ///
    /// A Source poll can return several eligible Candidates, and each earlier
    /// Run may take long enough for a later one to become ineligible or change
    /// state. Polling again immediately before dispatch keeps the decision on
    /// fresh state. This is a correctness check, not a scheduled poll: it never
    /// touches [`PollSchedule`], so the source's interval still starts at its
    /// scheduled dispatch.
    ///
    /// A failed poll defers the Candidate instead of replaying a stale
    /// observation; the next scheduled poll will observe it again.
    async fn refresh_candidate(
        &self,
        playbook: &Playbook,
        trigger: &TriggerSpec,
        waited: &Candidate,
        name: &str,
        source: &'static str,
    ) -> RefreshedCandidate {
        let registry = self.control.registry();
        let playbook = playbook.clone();
        let trigger = trigger.clone();
        let result =
            tokio::task::spawn_blocking(move || registry.poll_trigger(&playbook, &trigger)).await;
        match result {
            Ok(Ok(candidates)) => candidates
                .into_iter()
                .find(|fresh| fresh.resource_key == waited.resource_key)
                .map_or(RefreshedCandidate::Absent, RefreshedCandidate::Present),
            Ok(Err(error)) => {
                eprintln!(
                    "ruche: deferring {} for Playbook `{name}`: refreshing {source} failed: {error}",
                    waited.resource_key
                );
                RefreshedCandidate::Deferred
            }
            Err(error) => {
                eprintln!(
                    "ruche: deferring {} for Playbook `{name}`: the refresh poll failed to complete: {error}",
                    waited.resource_key
                );
                RefreshedCandidate::Deferred
            }
        }
    }
}

/// What a freshness poll found for a Candidate that waited in a batch.
enum RefreshedCandidate {
    /// The Source still surfaces the resource; use its fresh observation.
    Present(Candidate),
    /// The Source no longer surfaces the resource; do not start a Run.
    Absent,
    /// The refresh poll failed; defer to the next scheduled poll.
    Deferred,
}

/// Which triggers are due at a given instant, per Source.
///
/// The Daemon keeps one last-poll instant per Source namespace, not per
/// Playbook, and `config.yaml` bounds how often that namespace may be polled.
/// A sweep plans every Playbook against the same snapshot before stamping, so
/// all Playbooks watching Jira (or sharing cron) are served in the same sweep;
/// the first Playbook must not claim the Source and starve the rest. Each due
/// trigger is still polled once per sweep, and the next sweep only polls that
/// namespace again after its interval elapsed.
///
/// Time comes from the injected [`Clock`] as Unix seconds, so the unit is pure
/// and testable without sleeps. The first poll of a Source is due immediately;
/// afterwards the next one is due at `last_polled + poll_interval`. A Source
/// whose interval is unknown falls back to polling on every tick, which is what
/// the Daemon did before it had a schedule (a registered Source always has an
/// interval).
#[derive(Debug, Default)]
struct PollSchedule {
    last_polled: BTreeMap<&'static str, u64>,
}

impl PollSchedule {
    fn new() -> Self {
        Self::default()
    }

    /// The triggers of `playbook` that may be polled at `now`.
    ///
    /// Read-only: the Daemon plans every Playbook against the same snapshot and
    /// stamps each Source only when its call is dispatched with
    /// [`Self::mark_polled`]. Mutating here would let the first Playbook of a
    /// sweep claim a shared Source and starve every later Playbook that polls
    /// the same namespace. Two triggers of the same Source are both returned
    /// when that Source is due.
    fn due_triggers<'a>(
        &self,
        playbook: &'a Playbook,
        now: u64,
        interval_of: impl Fn(&str) -> Option<DurationSpec>,
    ) -> Vec<&'a TriggerSpec> {
        let mut due = Vec::new();

        for trigger in playbook.triggers() {
            let source = trigger.source();
            let is_due = match self.last_polled.get(source) {
                None => true,
                Some(&last) => match interval_of(source) {
                    Some(interval) => now.saturating_sub(last) >= interval.as_secs(),
                    None => true,
                },
            };
            if is_due {
                due.push(trigger);
            }
        }

        due
    }

    /// Record that `source` was dispatched at `now`.
    ///
    /// Called immediately before the Source call, so a failing poll is still
    /// retried no faster than its interval.
    fn mark_polled(&mut self, source: &'static str, now: u64) {
        self.last_polled.insert(source, now);
    }
}

/// Resolve when the Daemon has been asked to stop.
async fn wait_for_stop(mut stop: tokio::sync::watch::Receiver<bool>) {
    loop {
        if *stop.borrow() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

fn daemon_error(context: impl std::fmt::Display, error: impl std::fmt::Display) -> DaemonError {
    DaemonError::Runtime(format!("{context}: {error}"))
}

fn set_failure(slot: &Mutex<Option<DaemonError>>, error: DaemonError) {
    if let Ok(mut slot) = slot.lock() {
        *slot = Some(error);
    }
}

fn take_failure(slot: &Mutex<Option<DaemonError>>) -> DaemonError {
    let recorded = slot.lock().ok().and_then(|mut slot| slot.take());
    recorded.unwrap_or_else(|| {
        DaemonError::Runtime("the Daemon thread stopped before it started serving".to_owned())
    })
}

/// Why the Daemon could not start or stopped with an error.
#[derive(Debug, Error)]
pub enum DaemonError {
    /// Failed to acquire the `.ruche/` lock.
    #[error(transparent)]
    Lock(#[from] crate::adapters::lockfile::LockError),
    /// Failed to open or initialize SQLite.
    #[error(transparent)]
    Sqlite(#[from] crate::adapters::sqlite::SqliteStoreError),
    /// Store recovery or persistence failed.
    #[error(transparent)]
    Orchestrator(#[from] crate::app::OrchestratorError),
    /// A configured Source could not be built.
    #[error(transparent)]
    Source(#[from] crate::app::SourceError),
    /// Configuration or Playbook file I/O failed.
    #[error("cannot read `{path}`: {source}")]
    Io {
        /// Offending path.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// `config.yaml` failed parsing or environment resolution.
    #[error("invalid configuration `{path}`: {source}")]
    Config {
        /// Offending path.
        path: PathBuf,
        /// Underlying parse error.
        #[source]
        source: crate::domain::ConfigParseError,
    },
    /// A Playbook failed parsing or environment resolution.
    #[error("invalid Playbook `{path}`: {source}")]
    Playbook {
        /// Offending path.
        path: PathBuf,
        /// Underlying parse error.
        #[source]
        source: crate::domain::PlaybookParseError,
    },
    /// Two Playbooks declared the same `name`.
    #[error("duplicate Playbook name `{name}` in `{path}`")]
    DuplicatePlaybook {
        /// Duplicated Playbook name.
        name: String,
        /// Offending file path.
        path: PathBuf,
    },
    /// The HTTP listener or runtime failed.
    #[error("Daemon runtime failed: {0}")]
    Runtime(String),
}

impl From<LoadError> for DaemonError {
    fn from(error: LoadError) -> Self {
        match error {
            LoadError::Read { path, source } => Self::Io { path, source },
            LoadError::Config { path, source } => Self::Config { path, source },
            LoadError::Playbook { path, source } => Self::Playbook { path, source },
            LoadError::DuplicatePlaybook { name, path, .. } => {
                Self::DuplicatePlaybook { name, path }
            }
            unsupported @ (LoadError::UnsupportedPath { .. } | LoadError::NoFiles) => {
                Self::Runtime(unsupported.to_string())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
    use std::time::Instant;

    use super::*;
    use crate::adapters::api::DEFAULT_HOST;
    use crate::adapters::control::{ActiveCycle, ClaimError, CycleExecution};
    use crate::adapters::http_client::{HttpClient, HttpClientError};
    use crate::adapters::lockfile::{LOCK_FILE, LockError, RucheLock};
    use crate::adapters::sources::SourceRegistry;
    use crate::adapters::sources::cron::{CATCH_UP_WINDOW_SECS, CRON_POLL_INTERVAL, CronSource};
    use crate::app::{
        CancellationToken, ExecutionError, ExecutionHandle, ExecutionOutcome, ExecutionPort,
        ExecutionRequest, ExecutionStatus, SourceError, SourcePort, StopReason, StorePort,
    };
    use crate::domain::{
        ActivePhase, ResourceKey, Run, RunId, RunSpec, RunState, RunnerKind, SkipReason,
        StartPhase, StateFingerprint, TriggerDecision,
    };

    #[cfg(unix)]
    const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: sh
"#;

    #[cfg(windows)]
    const CONFIG: &str = r#"identity:
  persona: ruche-bot
limits:
  default_shell: powershell.exe
"#;

    const PLAYBOOK: &str = r#"---
name: deploy
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
---
echo tick
"#;

    #[cfg(unix)]
    const CRON_PLAYBOOK: &str = r#"---
name: tick
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
---
echo tick > marker.txt
echo deployed
"#;

    #[cfg(windows)]
    const CRON_PLAYBOOK: &str = r#"---
name: tick
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
---
[IO.File]::WriteAllText('marker.txt', 'tick')
Write-Output 'deployed'
"#;

    /// A cron Playbook whose Harness is meant to outlive the test.
    const SLOW_OPENCODE_PLAYBOOK: &str = r#"---
name: slow-tick
runner: opencode
on:
  - source: cron
    schedule: "* * * * * *"
---
do the slow work
"#;

    const JIRA_PLAYBOOK: &str = r#"---
name: triage
runner: shell
on:
  - source: jira
    jql: "project = SAM"
---
echo tick
"#;

    /// A Jira Playbook whose Harness is a test double, for poller tests.
    const OPENCODE_JIRA_PLAYBOOK: &str = r#"---
name: triage
runner: opencode
on:
  - source: jira
    jql: "project = SAM"
---
do the work
"#;

    const GITLAB_PLAYBOOK: &str = r#"---
name: review
runner: shell
on:
  - source: gitlab.mr
    group: group/project
    state: opened
---
echo tick
"#;

    const MIXED_PLAYBOOK: &str = r#"---
name: mixed
runner: shell
on:
  - source: cron
    schedule: "0 * * * *"
  - source: jira
    jql: "project = SAM"
---
echo tick
"#;

    fn parsed_playbook(markdown: &str) -> Playbook {
        Playbook::parse(markdown).unwrap()
    }

    fn due_sources(due: &[&TriggerSpec]) -> Vec<&'static str> {
        due.iter().map(|trigger| trigger.source()).collect()
    }

    struct TempDir {
        path: PathBuf,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-daemon-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn options(&self) -> ServeOptions {
            ServeOptions {
                config_path: self.path.join("config.yaml"),
                playbooks_dir: self.path.join("playbooks"),
                state_dir: self.path.join(".ruche"),
                port: 0,
            }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn write_config(directory: &TempDir, yaml: &str) {
        fs::write(directory.path.join("config.yaml"), yaml).unwrap();
    }

    fn write_playbook(directory: &TempDir, file: &str, markdown: &str) {
        let playbooks = directory.path.join("playbooks");
        fs::create_dir_all(&playbooks).unwrap();
        fs::write(playbooks.join(file), markdown).unwrap();
    }

    fn active_run(id: &str) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(id).unwrap(),
                playbook: "deploy",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: ResourceKey::jira("SAM-1").unwrap(),
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at: 100,
                tokens: None,
                cost: None,
            },
            RunState::Active {
                phase: ActivePhase::Executing,
            },
        )
        .unwrap()
    }

    /// Flags the test shares with the injected Harness.
    #[derive(Debug, Default)]
    struct SlowHarness {
        waiting: AtomicBool,
    }

    /// A Harness whose `wait` only ends when its cycle token is cancelled.
    ///
    /// The un-cancelled sleep is long enough that this test can only pass
    /// quickly if `RunningDaemon::shutdown` cancels the token.
    #[derive(Debug)]
    struct SlowExecution {
        state: Arc<SlowHarness>,
        cancel: Option<CancellationToken>,
    }

    impl SlowExecution {
        fn new(state: Arc<SlowHarness>) -> Self {
            Self {
                state,
                cancel: None,
            }
        }
    }

    impl ExecutionPort for SlowExecution {
        fn start(
            &mut self,
            request: ExecutionRequest<'_>,
        ) -> Result<ExecutionHandle, ExecutionError> {
            if request.cancel.is_cancelled() {
                return Err(ExecutionError::Cancelled);
            }
            self.cancel = Some(request.cancel.clone());
            ExecutionHandle::new(request.run.clone(), "fake-session")
        }

        fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
            self.state.waiting.store(true, Ordering::SeqCst);
            let Some(cancel) = &self.cancel else {
                return Err(ExecutionError::Transport(
                    "the fake Harness was never started".to_owned(),
                ));
            };
            let deadline = Instant::now() + Duration::from_secs(60);
            while Instant::now() < deadline {
                if cancel.is_cancelled() {
                    return Ok(ExecutionOutcome {
                        harness_session_id: handle.harness_session_id().to_owned(),
                        status: ExecutionStatus::Cancelled,
                        summary: None,
                        tokens: None,
                        cost: None,
                    });
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(ExecutionOutcome {
                harness_session_id: handle.harness_session_id().to_owned(),
                status: ExecutionStatus::Succeeded,
                summary: None,
                tokens: None,
                cost: None,
            })
        }

        fn cancel(&mut self, _handle: &ExecutionHandle) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    #[test]
    fn starts_on_an_ephemeral_port_recovers_runs_and_shuts_down_cleanly() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "deploy.md", PLAYBOOK);
        let options = directory.options();

        // Seed an active Run as a previous, crashed Daemon would have left it.
        {
            let mut store = SqliteStore::open(&options.state_dir).unwrap();
            store.save_run(&active_run("run-crashed")).unwrap();
        }

        let daemon = RunningDaemon::start(options.clone()).unwrap();
        assert!(daemon.port() > 0);
        assert!(
            daemon
                .base_url()
                .starts_with(&format!("http://{DEFAULT_HOST}:"))
        );
        assert_eq!(daemon.config().identity().persona(), "ruche-bot");
        assert_eq!(daemon.playbooks().len(), 1);
        assert_eq!(daemon.playbooks()[0].name(), "deploy");

        let store = daemon.store();
        let recovered = store
            .lock()
            .unwrap()
            .get_run(&RunId::new("run-crashed").unwrap())
            .unwrap()
            .unwrap();
        assert!(matches!(recovered.state(), RunState::Interrupted { .. }));

        let error = RunningDaemon::start(options.clone()).unwrap_err();
        assert!(matches!(error, DaemonError::Lock(LockError::Held { .. })));

        let port = daemon.port();
        daemon.shutdown().unwrap();

        assert!(options.state_dir.join(LOCK_FILE).is_file());
        // The listener socket may take a moment to disappear after the serving
        // future returns; poll instead of racing the kernel on the same tick.
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::net::TcpStream::connect((DEFAULT_HOST, port)).is_ok() {
            assert!(
                Instant::now() < deadline,
                "the daemon kept accepting connections on port {port} after shutdown"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn the_state_endpoint_reports_the_canonical_directory_and_active_run() {
        use crate::adapters::http_client::HttpClient;

        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "review.md", GITLAB_PLAYBOOK);
        fs::create_dir_all(directory.path.join("nested")).unwrap();
        let state_dir = directory.path.join("nested").join("..").join(".ruche");
        let daemon = RunningDaemon::start(ServeOptions {
            config_path: directory.path.join("config.yaml"),
            playbooks_dir: directory.path.join("playbooks"),
            state_dir,
            port: 0,
        })
        .unwrap();

        let expected = fs::canonicalize(directory.path.join(".ruche")).unwrap();
        assert_eq!(daemon.state_dir(), expected);

        let client = HttpClient::new(daemon.base_url()).unwrap();
        let state = client.state().unwrap();
        assert_eq!(Path::new(&state.state_dir), expected);
        assert!(!state.active_run);

        {
            let store = daemon.store();
            store
                .lock()
                .unwrap()
                .save_run(&active_run("run-active"))
                .unwrap();
        }
        let state = client.state().unwrap();
        assert!(
            state.active_run,
            "the endpoint must report the seeded active Run"
        );

        daemon.shutdown().unwrap();
    }

    #[test]
    fn duplicate_playbook_names_are_rejected() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "a.md", PLAYBOOK);
        write_playbook(&directory, "b.md", PLAYBOOK);

        let error = RunningDaemon::start(directory.options()).unwrap_err();
        match error {
            DaemonError::DuplicatePlaybook { name, .. } => assert_eq!(name, "deploy"),
            other => panic!("unexpected error: {other}"),
        }
    }

    #[test]
    fn invalid_configuration_is_rejected() {
        let directory = TempDir::new();
        write_config(&directory, "identity:\n  persona: \"  \"\n");
        write_playbook(&directory, "deploy.md", PLAYBOOK);

        let error = RunningDaemon::start(directory.options()).unwrap_err();
        assert!(matches!(error, DaemonError::Config { .. }));
    }

    #[test]
    fn invalid_playbook_is_rejected() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "deploy.md", "# no frontmatter\n");

        let error = RunningDaemon::start(directory.options()).unwrap_err();
        assert!(matches!(error, DaemonError::Playbook { .. }));
    }

    #[test]
    fn a_cron_playbook_is_polled_and_its_run_succeeds_end_to_end() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "tick.md", CRON_PLAYBOOK);
        let options = directory.options();
        let daemon = RunningDaemon::start(options.clone()).unwrap();

        let store = daemon.store();
        let deadline = Instant::now() + Duration::from_secs(10);
        let run = loop {
            let runs = store.lock().unwrap().list_runs(None, None).unwrap();
            if let Some(run) = runs
                .into_iter()
                .find(|run| matches!(run.state(), RunState::Succeeded { .. }))
            {
                break run;
            }
            assert!(
                Instant::now() < deadline,
                "the cron Playbook did not run within 10 s"
            );
            std::thread::sleep(Duration::from_millis(25));
        };

        assert_eq!(run.playbook(), "tick");
        assert_eq!(run.resource_key().to_string(), "cron:tick");
        assert!(
            options
                .state_dir
                .join("runs")
                .join(run.id().as_str())
                .join("marker.txt")
                .is_file(),
            "the Run did not write its marker inside its Workspace"
        );

        let audits = store.lock().unwrap().list_audits(Some("tick")).unwrap();
        assert!(
            audits.iter().any(|audit| {
                audit.run_id.as_ref() == Some(run.id())
                    && audit.decision == TriggerDecision::Fire { attempt: 1 }
            }),
            "no Fire audit for the Run: {audits:?}"
        );

        let started = Instant::now();
        daemon.shutdown().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the Daemon took too long to shut down"
        );
    }

    /// A Harness that ignores cancellation and finishes after a delay.
    ///
    /// It holds the Daemon thread inside `spawn_blocking` so a test can prove
    /// the `.ruche/` lock is still held while shutdown joins.
    #[derive(Debug)]
    struct StubbornExecution;

    impl ExecutionPort for StubbornExecution {
        fn start(
            &mut self,
            request: ExecutionRequest<'_>,
        ) -> Result<ExecutionHandle, ExecutionError> {
            ExecutionHandle::new(request.run.clone(), "stubborn-session")
        }

        fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
            std::thread::sleep(Duration::from_millis(400));
            Ok(ExecutionOutcome {
                harness_session_id: handle.harness_session_id().to_owned(),
                status: ExecutionStatus::Succeeded,
                summary: None,
                tokens: None,
                cost: None,
            })
        }

        fn cancel(&mut self, _handle: &ExecutionHandle) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    #[test]
    fn the_state_directory_lock_is_held_while_shutdown_joins_a_cycle() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "slow.md", SLOW_OPENCODE_PLAYBOOK);
        let options = directory.options();
        let state_dir = options.state_dir.clone();

        let factory: ExecutionFactory =
            Arc::new(|| CycleExecution::Fake(Box::new(StubbornExecution)));
        let daemon = RunningDaemon::start_with(options, factory).unwrap();
        let store = daemon.store();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !store.lock().unwrap().has_active_run().unwrap() {
            assert!(Instant::now() < deadline, "the cycle never became active");
            std::thread::sleep(Duration::from_millis(10));
        }

        let shutdown = std::thread::spawn(move || daemon.shutdown());
        // The listener is stopping, but the blocking cycle still owns the
        // state directory until the thread joins.
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            matches!(RucheLock::acquire(&state_dir), Err(LockError::Held { .. })),
            "the lock must not be released before the blocking cycle finishes"
        );

        shutdown.join().unwrap().unwrap();
        let lock = RucheLock::acquire(&state_dir).unwrap();
        drop(lock);
    }

    #[test]
    fn shutdown_cancels_the_claimed_cycle_and_refuses_later_claims() {
        let active = ActiveCycle::default();
        let first = RunId::new("run-1").unwrap();
        let (sequence, claimed) = active.claim(first.clone()).unwrap();
        assert!(!claimed.is_cancelled());
        assert_eq!(claimed.stop_reason(), None);
        assert!(matches!(
            active.claim(RunId::new("run-2").unwrap()),
            Err(ClaimError::Busy)
        ));

        active.shutdown();
        assert!(
            claimed.is_cancelled(),
            "shutdown must stop the active cycle"
        );
        assert_eq!(claimed.stop_reason(), Some(StopReason::Shutdown));
        active.clear(sequence);

        assert!(matches!(
            active.claim(RunId::new("run-3").unwrap()),
            Err(ClaimError::Stopped)
        ));
    }

    #[test]
    fn a_human_cancel_stops_only_the_matching_run_and_keeps_the_slot_usable() {
        let active = ActiveCycle::default();
        let first = RunId::new("run-1").unwrap();
        let (sequence, claimed) = active.claim(first.clone()).unwrap();

        assert!(!active.cancel_run(&RunId::new("run-other").unwrap()));
        assert!(!claimed.is_cancelled());
        assert!(active.cancel_run(&first));
        assert_eq!(claimed.stop_reason(), Some(StopReason::HumanCancel));
        active.clear(sequence);
        assert!(
            active.claim(RunId::new("run-2").unwrap()).is_ok(),
            "a human cancel must not stop the Daemon"
        );
    }

    #[test]
    fn shutdown_cancels_a_running_harness_and_records_the_run_interrupted() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "slow.md", SLOW_OPENCODE_PLAYBOOK);
        let options = directory.options();

        let state = Arc::new(SlowHarness::default());
        let factory_state = Arc::clone(&state);
        let factory: ExecutionFactory = Arc::new(move || {
            CycleExecution::Fake(Box::new(SlowExecution::new(Arc::clone(&factory_state))))
        });
        let daemon = RunningDaemon::start_with(options.clone(), factory).unwrap();
        let store = daemon.store();

        let deadline = Instant::now() + Duration::from_secs(10);
        while !state.waiting.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "the fake Harness never started waiting"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        let started = Instant::now();
        daemon.shutdown().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "shutdown waited {:?} for the Harness",
            started.elapsed()
        );

        let runs = store.lock().unwrap().list_runs(None, None).unwrap();
        assert_eq!(runs.len(), 1, "the cycle must have persisted its Run");
        assert_eq!(runs[0].playbook(), "slow-tick");
        assert!(
            matches!(runs[0].state(), RunState::Interrupted { .. }),
            "the interrupted Run must end Interrupted, got {:?}",
            runs[0].state()
        );
        assert!(!runs[0].state().is_active());

        // The `.ruche/` lock is released once the Daemon thread has joined.
        let lock = RucheLock::acquire(&options.state_dir).unwrap();
        drop(lock);
    }

    #[test]
    fn cancelling_an_active_run_stops_its_harness_and_records_cancelled() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "triage.md", OPENCODE_JIRA_PLAYBOOK);
        let options = directory.options();
        let state = Arc::new(SlowHarness::default());
        let factory_state = Arc::clone(&state);
        let factory: ExecutionFactory = Arc::new(move || {
            CycleExecution::Fake(Box::new(SlowExecution::new(Arc::clone(&factory_state))))
        });
        let daemon = RunningDaemon::start_with(options, factory).unwrap();
        let client = HttpClient::new(daemon.base_url()).unwrap();
        let key = ResourceKey::jira("SAM-7").unwrap();

        let started = client.trigger_run("triage", &key).unwrap();
        assert_eq!(started.state, "active");
        let run_id = RunId::new(&started.id).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !state.waiting.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the fake Harness never waited");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(client.state().unwrap().active_run);

        let audits = client.list_audits(Some("triage")).unwrap();
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0].decision, TriggerDecision::Fire { attempt: 1 });
        assert_eq!(audits[0].run_id.as_deref(), Some(started.id.as_str()));
        assert_eq!(audits[0].state_fingerprint.len(), 64);

        let cancelled = client.cancel_run(&run_id).unwrap();
        assert_eq!(cancelled.id, started.id);
        assert_eq!(cancelled.state, "cancelled");
        assert!(cancelled.ended_at.is_some());
        assert!(!client.state().unwrap().active_run);

        let stored = daemon
            .store()
            .lock()
            .unwrap()
            .get_run(&run_id)
            .unwrap()
            .unwrap();
        assert!(matches!(stored.state(), RunState::Cancelled { .. }));

        match client.cancel_run(&RunId::new("run-missing").unwrap()) {
            Err(HttpClientError::NotFound { id }) => assert_eq!(id, "run-missing"),
            other => panic!("expected NotFound, got {other:?}"),
        }
        match client.cancel_run(&run_id) {
            Err(HttpClientError::Api { status, .. }) => assert_eq!(status, 409),
            other => panic!("expected a 409 conflict, got {other:?}"),
        }

        daemon.shutdown().unwrap();
    }

    #[test]
    fn a_manual_trigger_runs_even_after_the_resource_has_history() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "triage.md", JIRA_PLAYBOOK);
        let daemon = RunningDaemon::start(directory.options()).unwrap();
        let client = HttpClient::new(daemon.base_url()).unwrap();
        let key = ResourceKey::jira("SAM-7").unwrap();

        let seeded = Run::restore(
            RunSpec {
                id: RunId::new("seed-1").unwrap(),
                playbook: "triage",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: key.clone(),
                state_fingerprint: StateFingerprint::new("seed-fp").unwrap(),
                started_at: 1,
                tokens: None,
                cost: None,
            },
            RunState::Succeeded {
                ended_at: 2,
                summary: None,
            },
        )
        .unwrap();
        daemon.store().lock().unwrap().save_run(&seeded).unwrap();

        let started = client.trigger_run("triage", &key).unwrap();
        assert_eq!(started.playbook, "triage");
        assert_eq!(started.resource_key, "jira:SAM-7");
        assert_eq!(started.state, "active");
        assert_eq!(started.state_fingerprint.len(), 64);

        let deadline = Instant::now() + Duration::from_secs(10);
        let finished = loop {
            let runs = daemon
                .store()
                .lock()
                .unwrap()
                .list_runs(None, None)
                .unwrap();
            if let Some(run) = runs
                .iter()
                .find(|run| run.id().as_str() == started.id && run.is_terminal())
            {
                break run.clone();
            }
            assert!(Instant::now() < deadline, "the manual Run did not finish");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(matches!(finished.state(), RunState::Succeeded { .. }));

        let audits = client.list_audits(Some("triage")).unwrap();
        let audit = audits
            .iter()
            .find(|audit| audit.run_id.as_deref() == Some(started.id.as_str()))
            .expect("Fire audit for the manual Run");
        assert_eq!(audit.decision, TriggerDecision::Fire { attempt: 1 });
        assert_eq!(audit.resource_key, "jira:SAM-7");
        assert_eq!(audit.state_fingerprint, started.state_fingerprint);

        match client.trigger_run("missing", &key) {
            Err(HttpClientError::Api { status, message }) => {
                assert_eq!(status, 404);
                assert!(message.contains("missing"), "unexpected message: {message}");
            }
            other => panic!("expected a 404, got {other:?}"),
        }

        daemon.shutdown().unwrap();
    }

    #[test]
    fn a_busy_execution_slot_rejects_a_manual_trigger() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "triage.md", OPENCODE_JIRA_PLAYBOOK);
        let state = Arc::new(SlowHarness::default());
        let factory_state = Arc::clone(&state);
        let factory: ExecutionFactory = Arc::new(move || {
            CycleExecution::Fake(Box::new(SlowExecution::new(Arc::clone(&factory_state))))
        });
        let daemon = RunningDaemon::start_with(directory.options(), factory).unwrap();
        let client = HttpClient::new(daemon.base_url()).unwrap();
        let key = ResourceKey::jira("SAM-1").unwrap();

        let started = client.trigger_run("triage", &key).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !state.waiting.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the fake Harness never waited");
            std::thread::sleep(Duration::from_millis(10));
        }

        match client.trigger_run("triage", &ResourceKey::jira("SAM-2").unwrap()) {
            Err(HttpClientError::Api { status, message }) => {
                assert_eq!(status, 409);
                assert!(message.contains("execution slot"), "{message}");
            }
            other => panic!("expected a 409, got {other:?}"),
        }

        let cancelled = client
            .cancel_run(&RunId::new(&started.id).unwrap())
            .unwrap();
        assert_eq!(cancelled.state, "cancelled");
        daemon.shutdown().unwrap();
    }

    #[derive(Debug, Default)]
    struct ReleasableHarness {
        waiting: AtomicBool,
        release: AtomicBool,
    }

    #[derive(Debug)]
    struct ReleasableExecution {
        state: Arc<ReleasableHarness>,
        cancel: Option<CancellationToken>,
    }

    impl ExecutionPort for ReleasableExecution {
        fn start(
            &mut self,
            request: ExecutionRequest<'_>,
        ) -> Result<ExecutionHandle, ExecutionError> {
            self.cancel = Some(request.cancel.clone());
            ExecutionHandle::new(request.run.clone(), "releasable-session")
        }

        fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
            self.state.waiting.store(true, Ordering::SeqCst);
            let Some(cancel) = &self.cancel else {
                return Err(ExecutionError::Transport(
                    "the fake Harness was never started".to_owned(),
                ));
            };
            let deadline = Instant::now() + Duration::from_secs(60);
            while Instant::now() < deadline {
                if cancel.is_cancelled() {
                    return Ok(ExecutionOutcome {
                        harness_session_id: handle.harness_session_id().to_owned(),
                        status: ExecutionStatus::Cancelled,
                        summary: None,
                        tokens: None,
                        cost: None,
                    });
                }
                if self.state.release.load(Ordering::SeqCst) {
                    return Ok(ExecutionOutcome {
                        harness_session_id: handle.harness_session_id().to_owned(),
                        status: ExecutionStatus::Succeeded,
                        summary: Some("released".to_owned()),
                        tokens: None,
                        cost: None,
                    });
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(ExecutionOutcome {
                harness_session_id: handle.harness_session_id().to_owned(),
                status: ExecutionStatus::Succeeded,
                summary: None,
                tokens: None,
                cost: None,
            })
        }

        fn cancel(&mut self, _handle: &ExecutionHandle) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    #[test]
    fn reload_swaps_playbooks_and_keeps_an_in_flight_run_alive() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "triage.md", OPENCODE_JIRA_PLAYBOOK);
        let state = Arc::new(ReleasableHarness::default());
        let factory_state = Arc::clone(&state);
        let factory: ExecutionFactory = Arc::new(move || {
            CycleExecution::Fake(Box::new(ReleasableExecution {
                state: Arc::clone(&factory_state),
                cancel: None,
            }))
        });
        let daemon = RunningDaemon::start_with(directory.options(), factory).unwrap();
        let client = HttpClient::new(daemon.base_url()).unwrap();
        let key = ResourceKey::jira("SAM-7").unwrap();

        let started = client.trigger_run("triage", &key).unwrap();
        let run_id = RunId::new(&started.id).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !state.waiting.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the fake Harness never waited");
            std::thread::sleep(Duration::from_millis(10));
        }

        write_playbook(&directory, "deploy.md", PLAYBOOK);
        let reloaded = client.reload().unwrap();
        assert_eq!(reloaded.playbooks, ["deploy", "triage"]);
        let active_names: Vec<String> = daemon
            .playbooks()
            .iter()
            .map(|playbook| playbook.name().to_owned())
            .collect();
        assert_eq!(active_names, ["deploy", "triage"]);

        let still_active = client.get_run(&run_id).unwrap();
        assert_eq!(still_active.state, "active");
        assert_eq!(still_active.id, started.id);
        assert!(
            client.state().unwrap().active_run,
            "the in-flight Run must keep the execution slot"
        );

        state.release.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let run = client.get_run(&run_id).unwrap();
            if run.state == "succeeded" {
                assert_eq!(run.summary.as_deref(), Some("released"));
                break;
            }
            assert_eq!(run.state, "active", "reload must not end the Run");
            assert!(
                Instant::now() < deadline,
                "the in-flight Run never finished"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        write_playbook(&directory, "broken.md", "# not a Playbook\n");
        write_playbook(&directory, "duplicate.md", PLAYBOOK);
        match client.reload() {
            Err(HttpClientError::ReloadRejected { status, errors, .. }) => {
                assert_eq!(status, 422);
                assert_eq!(errors.len(), 2, "unexpected errors: {errors:?}");
                assert!(
                    errors.iter().any(|error| error.path.ends_with("broken.md")),
                    "missing broken.md: {errors:?}"
                );
                assert!(
                    errors.iter().any(|error| {
                        error.path.ends_with("duplicate.md")
                            && error.error.contains("duplicate Playbook name `deploy`")
                    }),
                    "missing duplicate error: {errors:?}"
                );
            }
            other => panic!("expected ReloadRejected, got {other:?}"),
        }
        let names_after_failure: Vec<String> = daemon
            .playbooks()
            .iter()
            .map(|playbook| playbook.name().to_owned())
            .collect();
        assert_eq!(
            names_after_failure,
            ["deploy", "triage"],
            "a rejected reload must keep the previous set"
        );

        daemon.shutdown().unwrap();
    }

    #[test]
    fn reloading_swaps_the_set_the_poller_reads() {
        let directory = TempDir::new();
        write_config(&directory, CONFIG);
        write_playbook(&directory, "deploy.md", PLAYBOOK);
        let daemon = RunningDaemon::start(directory.options()).unwrap();
        let store = daemon.store();
        let client = HttpClient::new(daemon.base_url()).unwrap();

        let fresh = r#"---
name: fresh
runner: shell
on:
  - source: cron
    schedule: "* * * * * *"
---
echo fresh
"#;
        write_playbook(&directory, "fresh.md", fresh);
        let reloaded = client.reload().unwrap();
        assert_eq!(reloaded.playbooks, ["deploy", "fresh"]);

        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let runs = store
                .lock()
                .unwrap()
                .list_runs(Some("fresh"), None)
                .unwrap();
            if runs
                .iter()
                .any(|run| matches!(run.state(), RunState::Succeeded { .. }))
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the poller never ran the reloaded Playbook"
            );
            std::thread::sleep(Duration::from_millis(25));
        }

        daemon.shutdown().unwrap();
    }

    // --- poll schedule ----------------------------------------------------

    #[test]
    fn the_first_poll_of_every_source_is_immediate() {
        let playbook = parsed_playbook(MIXED_PLAYBOOK);
        let schedule = PollSchedule::new();

        let due = schedule.due_triggers(&playbook, 1_000, |_| Some(DurationSpec::from_secs(60)));

        assert_eq!(due_sources(&due), ["cron", "jira"]);
    }

    #[test]
    fn planning_is_read_only_so_shared_sources_are_not_starved() {
        let first = parsed_playbook(MIXED_PLAYBOOK);
        let second = parsed_playbook(JIRA_PLAYBOOK);
        let schedule = PollSchedule::new();
        let interval = |_: &str| Some(DurationSpec::from_secs(60));

        let first_due = schedule.due_triggers(&first, 1_000, interval);
        let second_due = schedule.due_triggers(&second, 1_000, interval);

        assert_eq!(due_sources(&first_due), ["cron", "jira"]);
        assert_eq!(
            due_sources(&second_due),
            ["jira"],
            "planning one Playbook must not claim Jira from the next one"
        );
    }

    #[test]
    fn each_source_is_polled_no_faster_than_its_interval() {
        let cases = [
            (
                "jira",
                parsed_playbook(JIRA_PLAYBOOK),
                "jira",
                DurationSpec::from_secs(60),
                1_000,
                1_059,
                1_060,
            ),
            (
                "gitlab",
                parsed_playbook(GITLAB_PLAYBOOK),
                "gitlab.mr",
                DurationSpec::from_secs(30),
                1_000,
                1_029,
                1_030,
            ),
            (
                "cron",
                parsed_playbook(CRON_PLAYBOOK),
                "cron",
                crate::adapters::sources::cron::CRON_POLL_INTERVAL,
                500,
                500,
                501,
            ),
        ];

        for (name, playbook, source, duration, start, early, due) in cases {
            let interval = |actual: &str| (actual == source).then_some(duration);
            let seconds = duration.as_secs();
            let mut schedule = PollSchedule::new();

            assert_eq!(
                schedule.due_triggers(&playbook, start, interval).len(),
                1,
                "{name} must poll immediately"
            );
            schedule.mark_polled(source, start);
            assert!(
                schedule.due_triggers(&playbook, early, interval).is_empty(),
                "{name} must still be cooling down before {seconds} s have elapsed"
            );
            assert_eq!(schedule.due_triggers(&playbook, due, interval).len(), 1);

            schedule.mark_polled(source, due);
            assert!(
                schedule
                    .due_triggers(&playbook, due + seconds - 1, interval)
                    .is_empty(),
                "{name} must cool down again after the next poll"
            );
            assert_eq!(
                schedule
                    .due_triggers(&playbook, due + seconds, interval)
                    .len(),
                1
            );
        }
    }

    #[test]
    fn a_mixed_playbook_only_polls_the_due_trigger() {
        let playbook = parsed_playbook(MIXED_PLAYBOOK);
        let mut schedule = PollSchedule::new();
        let interval = |source: &str| match source {
            "jira" => Some(DurationSpec::from_secs(60)),
            _ => Some(DurationSpec::from_secs(1)),
        };

        assert_eq!(
            due_sources(&schedule.due_triggers(&playbook, 1_000, interval)),
            ["cron", "jira"]
        );
        schedule.mark_polled("cron", 1_000);
        schedule.mark_polled("jira", 1_000);
        assert_eq!(
            due_sources(&schedule.due_triggers(&playbook, 1_001, interval)),
            ["cron"],
            "Jira must not be polled while cron alone is due"
        );
        schedule.mark_polled("cron", 1_001);
        assert_eq!(
            due_sources(&schedule.due_triggers(&playbook, 1_010, interval)),
            ["cron"]
        );
        schedule.mark_polled("cron", 1_010);
        assert_eq!(
            due_sources(&schedule.due_triggers(&playbook, 1_060, interval)),
            ["cron", "jira"],
            "Jira is polled again once its interval elapsed"
        );
    }

    #[test]
    fn an_unknown_interval_falls_back_to_polling_every_tick() {
        let playbook = parsed_playbook(JIRA_PLAYBOOK);
        let mut schedule = PollSchedule::new();

        assert_eq!(schedule.due_triggers(&playbook, 1_000, |_| None).len(), 1);
        schedule.mark_polled("jira", 1_000);
        assert_eq!(
            schedule.due_triggers(&playbook, 1_001, |_| None).len(),
            1,
            "without a configured cadence the previous behaviour is kept"
        );
    }

    // --- poller sweep -----------------------------------------------------

    /// A clock the test and a Source can move forward explicitly.
    #[derive(Debug)]
    struct JumpingClock {
        now: AtomicU64,
    }

    impl JumpingClock {
        fn at(now: u64) -> Self {
            Self {
                now: AtomicU64::new(now),
            }
        }

        /// Move forward to `now`, never backward.
        fn advance_to(&self, now: u64) {
            self.now.fetch_max(now, Ordering::Relaxed);
        }
    }

    impl Clock for JumpingClock {
        fn now_secs(&self) -> u64 {
            self.now.load(Ordering::Relaxed)
        }
    }

    struct CountingSource {
        namespace: &'static str,
        polls: Arc<AtomicUsize>,
        clock: Option<Arc<JumpingClock>>,
        jump_to: u64,
    }

    impl CountingSource {
        fn new(namespace: &'static str, polls: Arc<AtomicUsize>) -> Self {
            Self {
                namespace,
                polls,
                clock: None,
                jump_to: 0,
            }
        }

        /// A Source whose poll simulates a long Run by advancing the clock.
        fn jumping(
            namespace: &'static str,
            polls: Arc<AtomicUsize>,
            clock: Arc<JumpingClock>,
            jump_to: u64,
        ) -> Self {
            Self {
                namespace,
                polls,
                clock: Some(clock),
                jump_to,
            }
        }
    }

    impl SourcePort for CountingSource {
        fn source(&self) -> &'static str {
            self.namespace
        }

        fn poll(
            &self,
            _playbook: &Playbook,
            _trigger: &TriggerSpec,
        ) -> Result<Vec<Candidate>, SourceError> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            if let Some(clock) = &self.clock {
                clock.advance_to(self.jump_to);
            }
            Ok(Vec::new())
        }
    }

    fn counting_poller<C>(
        directory: &TempDir,
        clock: Arc<C>,
        registry: SourceRegistry,
        playbooks: Vec<Playbook>,
    ) -> Poller
    where
        C: Clock + Send + Sync + 'static,
    {
        poller_with(
            directory,
            clock,
            registry,
            playbooks,
            Config::parse(CONFIG).unwrap(),
            Arc::new(opencode_execution),
        )
    }

    fn poller_with<C>(
        directory: &TempDir,
        clock: Arc<C>,
        registry: SourceRegistry,
        playbooks: Vec<Playbook>,
        config: Config,
        execution_factory: ExecutionFactory,
    ) -> Poller
    where
        C: Clock + Send + Sync + 'static,
    {
        let store: SharedStore<SqliteStore> =
            Arc::new(Mutex::new(SqliteStore::open(&directory.path).unwrap()));
        let control = Arc::new(DaemonControl::new(ControlDeps {
            clock: SharedClock::new(clock),
            registry: Arc::new(registry),
            store,
            config,
            state_dir: directory.path.join(".ruche"),
            ruche_url: "http://127.0.0.1:1".to_owned(),
            playbooks_dir: directory.path.join("playbooks"),
            playbooks,
            execution_factory,
        }));
        Poller { control }
    }

    fn named_cron_playbook(name: &str) -> Playbook {
        parsed_playbook(&format!(
            "---\nname: {name}\nrunner: shell\non:\n  - source: cron\n    schedule: \"* * * * * *\"\n---\necho tick\n"
        ))
    }

    fn cron_opencode_playbook(name: &str, schedule: &str) -> Playbook {
        parsed_playbook(&format!(
            "---\nname: {name}\nrunner: opencode\non:\n  - source: cron\n    schedule: \"{schedule}\"\n---\ndo the work\n"
        ))
    }

    fn source_candidate(key: ResourceKey, fingerprint: &str, title: &str) -> Candidate {
        let mut payload = BTreeMap::new();
        payload.insert("title".to_owned(), title.to_owned());
        Candidate::new(
            key,
            StateFingerprint::new(fingerprint).unwrap(),
            vec!["observed".to_owned()],
            payload,
            String::new(),
        )
    }

    fn seeded_success(playbook: &str, key: ResourceKey, fingerprint: &str, started_at: u64) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(format!("seed-{started_at}")).unwrap(),
                playbook,
                runner_kind: RunnerKind::Opencode,
                harness_session_id: None,
                resource_key: key,
                state_fingerprint: StateFingerprint::new(fingerprint).unwrap(),
                started_at,
                tokens: None,
                cost: None,
            },
            RunState::Succeeded {
                ended_at: started_at + 1,
                summary: None,
            },
        )
        .unwrap()
    }

    fn busy_run() -> Run {
        Run::start(
            RunSpec {
                id: RunId::new("run-busy").unwrap(),
                playbook: "other",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: ResourceKey::jira("SAM-9").unwrap(),
                state_fingerprint: StateFingerprint::new("busy-fp").unwrap(),
                started_at: 1,
                tokens: None,
                cost: None,
            },
            StartPhase::Executing,
        )
    }

    /// A Source whose observations the test can change while a Run holds the
    /// slot.
    struct MutableSource {
        namespace: &'static str,
        observations: Arc<Mutex<Vec<Candidate>>>,
        polls: Arc<AtomicUsize>,
        fail_on_poll: Option<usize>,
    }

    impl MutableSource {
        fn new(
            namespace: &'static str,
            observations: Arc<Mutex<Vec<Candidate>>>,
            polls: Arc<AtomicUsize>,
        ) -> Self {
            Self {
                namespace,
                observations,
                polls,
                fail_on_poll: None,
            }
        }

        fn failing_on_poll(mut self, poll: usize) -> Self {
            self.fail_on_poll = Some(poll);
            self
        }
    }

    impl SourcePort for MutableSource {
        fn source(&self) -> &'static str {
            self.namespace
        }

        fn poll(
            &self,
            _playbook: &Playbook,
            _trigger: &TriggerSpec,
        ) -> Result<Vec<Candidate>, SourceError> {
            let poll = self.polls.fetch_add(1, Ordering::SeqCst);
            if self.fail_on_poll == Some(poll) {
                return Err(SourceError::Backend("the source is down".to_owned()));
            }
            Ok(self.observations.lock().unwrap().clone())
        }
    }

    /// A Harness fake that records starts and lets the first one mutate the
    /// world.
    struct RecordingExecution {
        starts: Arc<AtomicUsize>,
        envs: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        on_first_start: Arc<dyn Fn() + Send + Sync>,
    }

    impl ExecutionPort for RecordingExecution {
        fn start(
            &mut self,
            request: ExecutionRequest<'_>,
        ) -> Result<ExecutionHandle, ExecutionError> {
            self.envs.lock().unwrap().push(request.env.clone());
            if self.starts.fetch_add(1, Ordering::SeqCst) == 0 {
                (self.on_first_start)();
            }
            ExecutionHandle::new(request.run.clone(), "recording-session")
        }

        fn wait(&mut self, handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
            Ok(ExecutionOutcome {
                harness_session_id: handle.harness_session_id().to_owned(),
                status: ExecutionStatus::Succeeded,
                summary: None,
                tokens: None,
                cost: None,
            })
        }

        fn cancel(&mut self, _handle: &ExecutionHandle) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    fn recording_factory(
        starts: Arc<AtomicUsize>,
        envs: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        on_first_start: Arc<dyn Fn() + Send + Sync>,
    ) -> ExecutionFactory {
        Arc::new(move || {
            CycleExecution::Fake(Box::new(RecordingExecution {
                starts: Arc::clone(&starts),
                envs: Arc::clone(&envs),
                on_first_start: Arc::clone(&on_first_start),
            }))
        })
    }

    fn cron_registry<C>(clock: Arc<C>) -> SourceRegistry
    where
        C: Clock + Send + Sync + 'static,
    {
        let mut registry = SourceRegistry::new();
        registry.register(Box::new(CronSource::new(clock)), CRON_POLL_INTERVAL);
        registry
    }

    #[tokio::test]
    async fn every_playbook_sharing_a_source_polls_on_the_first_sweep() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let cron_polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        registry.register(
            Box::new(CountingSource::new("cron", Arc::clone(&cron_polls))),
            crate::adapters::sources::cron::CRON_POLL_INTERVAL,
        );
        let poller = counting_poller(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![
                named_cron_playbook("tick-one"),
                named_cron_playbook("tick-two"),
            ],
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);
        assert_eq!(
            cron_polls.load(Ordering::Relaxed),
            2,
            "both Playbooks share cron but each owns a distinct query"
        );

        clock.advance_to(1_001);
        assert!(poller.poll_due(&mut schedule, 1_001, &stop).await);
        assert_eq!(
            cron_polls.load(Ordering::Relaxed),
            4,
            "both Playbooks remain due on the next second"
        );
    }

    #[tokio::test]
    async fn the_poller_submits_only_the_triggers_that_are_due() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let cron_polls = Arc::new(AtomicUsize::new(0));
        let jira_polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        registry.register(
            Box::new(CountingSource::new("cron", Arc::clone(&cron_polls))),
            crate::adapters::sources::cron::CRON_POLL_INTERVAL,
        );
        registry.register(
            Box::new(CountingSource::new("jira", Arc::clone(&jira_polls))),
            DurationSpec::from_secs(60),
        );
        let poller = counting_poller(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![parsed_playbook(MIXED_PLAYBOOK)],
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();
        let counts = || {
            (
                cron_polls.load(Ordering::Relaxed),
                jira_polls.load(Ordering::Relaxed),
            )
        };

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);
        assert_eq!(
            counts(),
            (1, 1),
            "the first poll of both Sources is immediate"
        );

        clock.advance_to(1_001);
        assert!(poller.poll_due(&mut schedule, 1_001, &stop).await);
        assert_eq!(counts(), (2, 1), "Jira is cooling down, so only cron polls");

        clock.advance_to(1_060);
        assert!(poller.poll_due(&mut schedule, 1_060, &stop).await);
        assert_eq!(
            counts(),
            (3, 2),
            "Jira is polled again once its interval elapsed"
        );
    }

    #[tokio::test]
    async fn a_clock_jump_during_a_sweep_does_not_re_poll_a_source_early() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let cron_polls = Arc::new(AtomicUsize::new(0));
        let jira_polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        // Polling cron stands in for the long Run of an earlier trigger: the
        // wall clock jumps five minutes before Jira is dispatched.
        registry.register(
            Box::new(CountingSource::jumping(
                "cron",
                Arc::clone(&cron_polls),
                Arc::clone(&clock),
                1_300,
            )),
            crate::adapters::sources::cron::CRON_POLL_INTERVAL,
        );
        registry.register(
            Box::new(CountingSource::new("jira", Arc::clone(&jira_polls))),
            DurationSpec::from_secs(60),
        );
        let poller = counting_poller(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![parsed_playbook(MIXED_PLAYBOOK)],
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();
        let counts = || {
            (
                cron_polls.load(Ordering::Relaxed),
                jira_polls.load(Ordering::Relaxed),
            )
        };

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);
        assert_eq!(counts(), (1, 1));

        clock.advance_to(1_301);
        assert!(poller.poll_due(&mut schedule, 1_301, &stop).await);
        assert_eq!(
            counts(),
            (2, 1),
            "Jira measures its interval from its dispatch at 1_300, not the sweep start"
        );
    }

    // --- stale candidates at dispatch ------------------------------------

    #[tokio::test]
    async fn a_candidate_that_waited_behind_a_run_is_rechecked_before_dispatch() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let sam_1 = ResourceKey::jira("SAM-1").unwrap();
        let sam_2 = ResourceKey::jira("SAM-2").unwrap();
        let observations = Arc::new(Mutex::new(vec![
            source_candidate(sam_1.clone(), "fp-1", "first"),
            source_candidate(sam_2.clone(), "fp-2", "second"),
        ]));
        let polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        registry.register(
            Box::new(MutableSource::new(
                "jira",
                Arc::clone(&observations),
                Arc::clone(&polls),
            )),
            DurationSpec::from_secs(60),
        );
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let first_start = {
            let observations = Arc::clone(&observations);
            let sam_2 = sam_2.clone();
            Arc::new(move || {
                observations
                    .lock()
                    .unwrap()
                    .retain(|candidate| candidate.resource_key != sam_2);
            })
        };
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![parsed_playbook(OPENCODE_JIRA_PLAYBOOK)],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), Arc::clone(&envs), first_start),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);

        assert_eq!(
            starts.load(Ordering::SeqCst),
            1,
            "only the first Candidate may start a Run"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "the waited Candidate is re-observed exactly once"
        );
        let runs = poller
            .control
            .store()
            .lock()
            .unwrap()
            .list_runs(None, None)
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].resource_key(), &sam_1);
    }

    #[tokio::test]
    async fn a_waited_candidate_runs_from_a_fresh_fingerprint_and_context() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let sam_1 = ResourceKey::jira("SAM-1").unwrap();
        let sam_2 = ResourceKey::jira("SAM-2").unwrap();
        // A prior success on the stale fingerprint means re-using the batch
        // observation would skip; only the fresh observation can fire.
        {
            let mut store = SqliteStore::open(&directory.path).unwrap();
            store
                .save_run(&seeded_success("triage", sam_2.clone(), "fp-2-old", 10))
                .unwrap();
        }
        let observations = Arc::new(Mutex::new(vec![
            source_candidate(sam_1.clone(), "fp-1", "first"),
            source_candidate(sam_2.clone(), "fp-2-old", "old title"),
        ]));
        let polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        registry.register(
            Box::new(MutableSource::new(
                "jira",
                Arc::clone(&observations),
                Arc::clone(&polls),
            )),
            DurationSpec::from_secs(60),
        );
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let first_start = {
            let observations = Arc::clone(&observations);
            let sam_2 = sam_2.clone();
            Arc::new(move || {
                let mut observations = observations.lock().unwrap();
                let candidate = observations
                    .iter_mut()
                    .find(|candidate| candidate.resource_key == sam_2)
                    .unwrap();
                candidate.state_fingerprint = StateFingerprint::new("fp-2-fresh").unwrap();
                candidate
                    .payload
                    .insert("title".to_owned(), "fresh title".to_owned());
            })
        };
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![parsed_playbook(OPENCODE_JIRA_PLAYBOOK)],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), Arc::clone(&envs), first_start),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);

        assert_eq!(starts.load(Ordering::SeqCst), 2);
        let runs = poller
            .control
            .store()
            .lock()
            .unwrap()
            .list_runs(Some("triage"), Some(&sam_2))
            .unwrap();
        assert_eq!(runs.len(), 2, "the seeded Run plus the fresh Run");
        assert_eq!(runs[1].state_fingerprint().as_str(), "fp-2-fresh");
        assert_eq!(envs.lock().unwrap()[1]["EVENT_TITLE"], "fresh title");
    }

    #[tokio::test]
    async fn a_refresh_poll_failure_defers_the_waited_candidate() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let sam_1 = ResourceKey::jira("SAM-1").unwrap();
        let sam_2 = ResourceKey::jira("SAM-2").unwrap();
        let observations = Arc::new(Mutex::new(vec![
            source_candidate(sam_1.clone(), "fp-1", "first"),
            source_candidate(sam_2.clone(), "fp-2", "second"),
        ]));
        let polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        registry.register(
            Box::new(
                MutableSource::new("jira", Arc::clone(&observations), Arc::clone(&polls))
                    .failing_on_poll(1),
            ),
            DurationSpec::from_secs(60),
        );
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![parsed_playbook(OPENCODE_JIRA_PLAYBOOK)],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), envs, Arc::new(|| {})),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);

        assert_eq!(
            starts.load(Ordering::SeqCst),
            1,
            "a stale Run must not start after a failed refresh"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "the refresh fails once instead of spinning"
        );
        let runs = poller
            .control
            .store()
            .lock()
            .unwrap()
            .list_runs(None, None)
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].resource_key(), &sam_1);
    }

    #[tokio::test]
    async fn a_freshness_poll_does_not_move_the_scheduled_interval() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(1_000));
        let sam_1 = ResourceKey::jira("SAM-1").unwrap();
        let sam_2 = ResourceKey::jira("SAM-2").unwrap();
        let observations = Arc::new(Mutex::new(vec![
            source_candidate(sam_1.clone(), "fp-1", "first"),
            source_candidate(sam_2.clone(), "fp-2", "second"),
        ]));
        let polls = Arc::new(AtomicUsize::new(0));
        let mut registry = SourceRegistry::new();
        registry.register(
            Box::new(MutableSource::new(
                "jira",
                Arc::clone(&observations),
                Arc::clone(&polls),
            )),
            DurationSpec::from_secs(60),
        );
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let first_start = {
            let observations = Arc::clone(&observations);
            let clock = Arc::clone(&clock);
            let sam_2 = sam_2.clone();
            Arc::new(move || {
                // The first Run is long: the refresh happens five minutes
                // later, but the scheduled poll still owns the interval.
                clock.advance_to(1_300);
                observations
                    .lock()
                    .unwrap()
                    .retain(|candidate| candidate.resource_key != sam_2);
            })
        };
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            registry,
            vec![parsed_playbook(OPENCODE_JIRA_PLAYBOOK)],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), envs, first_start),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, 1_000, &stop).await);
        assert_eq!(polls.load(Ordering::SeqCst), 2);

        // The clock is now 1_300 because of the long Run. The scheduled poll at
        // 1_000 still owns the interval, so Jira is due immediately; had the
        // refresh stamped the schedule, it would not be due until 1_360.
        assert!(poller.poll_due(&mut schedule, 1_300, &stop).await);
        assert_eq!(
            polls.load(Ordering::SeqCst),
            3,
            "the refresh poll must not push the next scheduled poll to 1_360"
        );
    }

    // --- cron catch-up and budgeting -------------------------------------

    /// 2026-01-01T00:00:00Z, the start of a cron occurrence.
    const CRON_START: u64 = 1_767_225_600;

    #[tokio::test]
    async fn more_than_ten_cron_occurrences_each_fire_despite_the_default_budget() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(CRON_START + 5));
        let playbook = cron_opencode_playbook("hourly", "0 0 * * * *");
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            cron_registry(Arc::clone(&clock)),
            vec![playbook],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), envs, Arc::new(|| {})),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        for occurrence in 0..12u64 {
            let now = CRON_START + occurrence * 3_600 + 5;
            clock.advance_to(now);
            assert!(poller.poll_due(&mut schedule, now, &stop).await);
            assert_eq!(
                starts.load(Ordering::SeqCst),
                occurrence as usize + 1,
                "occurrence {occurrence} must fire"
            );
        }

        let runs = poller
            .control
            .store()
            .lock()
            .unwrap()
            .list_runs(Some("hourly"), None)
            .unwrap();
        assert_eq!(runs.len(), 12);
        assert!(
            runs.iter()
                .all(|run| matches!(run.state(), RunState::Succeeded { .. }))
        );
        let mut fingerprints: Vec<&str> = runs
            .iter()
            .map(|run| run.state_fingerprint().as_str())
            .collect();
        fingerprints.sort_unstable();
        fingerprints.dedup();
        assert_eq!(
            fingerprints.len(),
            12,
            "every occurrence owns a distinct fingerprint"
        );
    }

    #[tokio::test]
    async fn a_busy_slot_defers_a_cron_occurrence_until_catch_up() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(CRON_START));
        let playbook = cron_opencode_playbook("hourly", "0 0 * * * *");
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            cron_registry(Arc::clone(&clock)),
            vec![playbook.clone()],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), envs, Arc::new(|| {})),
        );
        {
            let store = poller.control.store();
            let mut store = store.lock().unwrap();
            store.save_run(&busy_run()).unwrap();
        }
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, CRON_START, &stop).await);
        assert_eq!(
            starts.load(Ordering::SeqCst),
            0,
            "the occurrence waits while the slot is busy"
        );
        let audits = poller
            .control
            .store()
            .lock()
            .unwrap()
            .list_audits(Some("hourly"))
            .unwrap();
        assert_eq!(
            audits.last().map(|audit| &audit.decision),
            Some(&TriggerDecision::Skip(SkipReason::SlotBusy))
        );

        // The busy Run ends after ten minutes; the slot is free again.
        {
            let store = poller.control.store();
            let mut store = store.lock().unwrap();
            let mut run = store
                .get_run(&RunId::new("run-busy").unwrap())
                .unwrap()
                .unwrap();
            run.succeed(CRON_START + 600, None).unwrap();
            store.save_run(&run).unwrap();
        }
        clock.advance_to(CRON_START + 600);
        assert!(
            poller
                .poll_due(&mut schedule, CRON_START + 600, &stop)
                .await
        );

        assert_eq!(
            starts.load(Ordering::SeqCst),
            1,
            "the occurrence still fires from catch-up"
        );
        let runs = poller
            .control
            .store()
            .lock()
            .unwrap()
            .list_runs(Some("hourly"), None)
            .unwrap();
        assert_eq!(runs.len(), 1);
        let expected = CronSource::new(Arc::new(JumpingClock::at(CRON_START + 600)))
            .poll(&playbook, &playbook.triggers()[0])
            .unwrap()
            .remove(0);
        assert_eq!(runs[0].state_fingerprint(), &expected.state_fingerprint);
    }

    #[tokio::test]
    async fn a_completed_cron_occurrence_is_not_replayed_after_reopening_the_store() {
        let directory = TempDir::new();
        let clock = Arc::new(JumpingClock::at(CRON_START + 10));
        let playbook = cron_opencode_playbook("hourly", "0 0 * * * *");
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let factory = recording_factory(Arc::clone(&starts), envs, Arc::new(|| {}));
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            cron_registry(Arc::clone(&clock)),
            vec![playbook.clone()],
            Config::parse(CONFIG).unwrap(),
            Arc::clone(&factory),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();
        assert!(poller.poll_due(&mut schedule, CRON_START + 10, &stop).await);
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        drop(poller);

        // Restart within the catch-up window: the stored success still dedupes.
        clock.advance_to(CRON_START + 20);
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            cron_registry(Arc::clone(&clock)),
            vec![playbook],
            Config::parse(CONFIG).unwrap(),
            factory,
        );
        let mut schedule = PollSchedule::new();
        assert!(poller.poll_due(&mut schedule, CRON_START + 20, &stop).await);

        assert_eq!(
            starts.load(Ordering::SeqCst),
            1,
            "a completed occurrence must not be replayed"
        );
        assert_eq!(
            poller
                .control
                .store()
                .lock()
                .unwrap()
                .list_runs(Some("hourly"), None)
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_missed_recent_cron_occurrence_is_caught_up_after_a_restart() {
        let directory = TempDir::new();
        // A Daemon that was down across the occurrence opens its store only now.
        drop(SqliteStore::open(&directory.path).unwrap());
        let now = CRON_START + 1_800;
        let clock = Arc::new(JumpingClock::at(now));
        let playbook = cron_opencode_playbook("hourly", "0 0 * * * *");
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            cron_registry(Arc::clone(&clock)),
            vec![playbook],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), envs, Arc::new(|| {})),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, now, &stop).await);

        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(
            poller
                .control
                .store()
                .lock()
                .unwrap()
                .list_runs(Some("hourly"), None)
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn an_occurrence_older_than_the_catch_up_window_is_not_replayed() {
        let directory = TempDir::new();
        let now = CRON_START + CATCH_UP_WINDOW_SECS + 1;
        let clock = Arc::new(JumpingClock::at(now));
        let playbook = cron_opencode_playbook("daily", "0 0 0 * * *");
        let starts = Arc::new(AtomicUsize::new(0));
        let envs = Arc::new(Mutex::new(Vec::new()));
        let poller = poller_with(
            &directory,
            Arc::clone(&clock),
            cron_registry(Arc::clone(&clock)),
            vec![playbook],
            Config::parse(CONFIG).unwrap(),
            recording_factory(Arc::clone(&starts), envs, Arc::new(|| {})),
        );
        let (_stop_tx, stop) = tokio::sync::watch::channel(false);
        let mut schedule = PollSchedule::new();

        assert!(poller.poll_due(&mut schedule, now, &stop).await);

        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert!(
            poller
                .control
                .store()
                .lock()
                .unwrap()
                .list_runs(None, None)
                .unwrap()
                .is_empty()
        );
    }
}

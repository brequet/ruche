//! Use cases: recover Runs after a crash, and execute one Playbook against one
//! Candidate.
//!
//! The orchestrator owns one lifecycle for every Runner: decide, prepare the
//! Workspace, run the `before` hook, execute, run the success hook. Only the
//! executing step knows whether the Playbook declared `shell` or `opencode`.
//! It reaches the outside world only through [`StorePort`], [`WorkspacePort`],
//! [`ShellPort`] and [`ExecutionPort`], so every path is testable in memory.

use std::collections::BTreeMap;

use thiserror::Error;

use super::hydration::Hydration;
use super::ports::{
    CancellationToken, Clock, ExecutionError, ExecutionPort, ExecutionRequest, ExecutionStatus,
    ShellCommand, ShellError, ShellOutcome, ShellPort, StopReason, StoreError, StorePort,
    Workspace, WorkspaceError, WorkspacePort,
};
use crate::domain::{
    ActivePhase, Candidate, CandidateVars, Config, DurationSpec, FailurePhase, Playbook,
    ResourceKey, Run, RunError, RunId, RunSpec, RunnerKind, SkipReason, StartPhase,
    StateFingerprint, TemplateVars, TriggerAudit, TriggerDecision, TriggerPolicy, decide, render,
};

/// Everything one orchestration cycle needs.
///
/// The cycle is explicit about identity: the caller allocates the RunId, while
/// time comes from the injected [`Clock`], which keeps the use case
/// deterministic and lets `started_at` and `ended_at` reflect elapsed work.
/// Defaults that the Playbook does not override come from one [`Config`], so
/// persona, repositories and timeouts have a single source.
#[derive(Debug, Clone)]
pub struct CycleRequest<'a> {
    /// The Playbook being evaluated and, if it fires, executed.
    pub playbook: &'a Playbook,
    /// The Candidate the engine decides on.
    pub candidate: &'a Candidate,
    /// Configuration supplying the persona, repositories and default limits.
    pub config: &'a Config,
    /// Identity allocated for the Run this cycle may start.
    pub run_id: RunId,
    /// Base URL of the local Daemon injected as `$RUCHE_URL` into every step.
    pub ruche_url: &'a str,
    /// The cycle's cancellation flag, propagated to the Harness.
    pub cancel: &'a CancellationToken,
}

/// What one cycle did.
#[derive(Debug, Clone, PartialEq)]
pub enum CycleOutcome {
    /// The engine refused to start a Run.
    Skipped(SkipReason),
    /// A Run started and reached a terminal state during this cycle.
    Finished(Box<Run>),
}

/// Why a cycle could not complete.
#[derive(Debug, Error)]
pub enum OrchestratorError {
    /// The store refused an operation.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// A Run transition was refused; this is a bug in the orchestrator.
    #[error(transparent)]
    Run(#[from] RunError),
    /// A manual trigger found the single execution slot already occupied.
    #[error("a Run already holds the execution slot")]
    SlotBusy,
}

/// A Run that has been persisted active and audited, ready to execute.
///
/// Preparation is separated from execution so a manual trigger can return its
/// Run identity promptly while the slow runner work continues in the
/// background.
#[derive(Debug, Clone)]
pub struct PreparedRun {
    run: Box<Run>,
    env: BTreeMap<String, String>,
    /// Every past Run of the same resource, across Playbooks, for Hydration.
    related: Vec<Run>,
    /// Previous Harness session id to resume, when `session_reuse` is enabled.
    resume_session_id: Option<String>,
}

impl PreparedRun {
    /// The active Run this preparation persisted.
    pub fn run(&self) -> &Run {
        &self.run
    }
}

/// Build the Candidate of a manual trigger.
///
/// The StateFingerprint is derived from the Playbook, ResourceKey and Run
/// identity, so every manual trigger is a fresh fingerprint that cannot
/// collide with a Source's observation or with another manual Run. The
/// fingerprint is lowercase SHA-256 hex, exactly like every Source's.
pub fn manual_candidate(
    playbook: &Playbook,
    resource_key: ResourceKey,
    run_id: &RunId,
) -> Candidate {
    let fingerprint = StateFingerprint::builder("manual-v1")
        .field("playbook", playbook.name())
        .field("resource_key", &resource_key.to_string())
        .field("run_id", run_id.as_str())
        .finish();
    let mut payload = BTreeMap::new();
    payload.insert("key".to_owned(), manual_candidate_key(&resource_key));
    Candidate::new(
        resource_key,
        fingerprint,
        vec!["manual".to_owned()],
        payload,
        String::new(),
    )
}

/// The human-facing identity of a manually triggered ResourceKey.
///
/// Jira keys and GitLab merge request references match the Source payload
/// shape (`SAM-123`, `group/project!42`); every other namespace keeps the
/// canonical ResourceKey string.
fn manual_candidate_key(resource_key: &ResourceKey) -> String {
    match resource_key.namespace() {
        "jira" | "gitlab:mr" => resource_key.id().to_owned(),
        _ => resource_key.to_string(),
    }
}

/// Release Runs left active by a previous process.
///
/// # Errors
///
/// Returns [`OrchestratorError::Store`] when the store cannot record the
/// recovery.
pub fn recover_on_startup<S: StorePort>(
    store: &mut S,
    now: u64,
) -> Result<usize, OrchestratorError> {
    Ok(store.recover_interrupted_runs(now)?)
}

/// Decide on one Candidate and, when the decision fires, execute its Playbook
/// to a terminal state.
///
/// Both Runners share this lifecycle: decide, prepare the Workspace, run the
/// `before` hook, execute, then the success or failure hook. Only the executing
/// step branches on the declared Runner.
///
/// # Errors
///
/// Returns a store or transition error when the Run cannot be persisted or
/// advanced. A runner-level problem is recorded on the Run instead of being
/// returned.
pub fn evaluate_and_run_playbook<S, H, E, C>(
    store: &mut S,
    shell: &mut H,
    execution: &mut E,
    clock: &C,
    request: &CycleRequest<'_>,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort + WorkspacePort,
    E: ExecutionPort,
    C: Clock,
{
    let prepared = match prepare(store, clock, request)? {
        Preparation::Skipped(reason) => return Ok(CycleOutcome::Skipped(reason)),
        Preparation::Started {
            run,
            env,
            related,
            resume_session_id,
        } => PreparedRun {
            run,
            env,
            related,
            resume_session_id,
        },
    };
    execute_prepared_run(store, shell, execution, clock, request, prepared)
}

/// Prepare a manual Run without consulting the trigger policy.
///
/// The submission bypasses Source polling and every skip reason (a human
/// explicitly asked for it), but it still respects the single execution slot
/// and records a `Fire` audit with the Run id.
///
/// # Errors
///
/// Returns [`OrchestratorError::SlotBusy`] when a Run already holds the slot,
/// [`OrchestratorError::Store`] when the Run or audit cannot be persisted.
pub fn prepare_manual_run<S, C>(
    store: &mut S,
    clock: &C,
    request: &CycleRequest<'_>,
) -> Result<PreparedRun, OrchestratorError>
where
    S: StorePort,
    C: Clock,
{
    if store.has_active_run()? {
        return Err(OrchestratorError::SlotBusy);
    }
    let now = clock.now_secs();
    let related = if request.playbook.runner() == RunnerKind::Opencode {
        store.list_runs(None, Some(&request.candidate.resource_key))?
    } else {
        Vec::new()
    };
    let resume_session_id =
        resume_session_id(request.playbook, &request.candidate.resource_key, &related);
    let start = if request.playbook.hooks().before().is_some() {
        StartPhase::HookBefore
    } else {
        StartPhase::Executing
    };
    let run = Run::start(
        RunSpec {
            id: request.run_id.clone(),
            playbook: request.playbook.name(),
            runner_kind: request.playbook.runner(),
            harness_session_id: None,
            resource_key: request.candidate.resource_key.clone(),
            state_fingerprint: request.candidate.state_fingerprint.clone(),
            started_at: now,
            tokens: None,
            cost: None,
        },
        start,
    );
    store.save_run(&run)?;
    store.record_audit(&TriggerAudit::new(
        request.playbook.name(),
        request.candidate.resource_key.clone(),
        request.candidate.state_fingerprint.clone(),
        now,
        TriggerDecision::Fire { attempt: 1 },
        Some(request.run_id.clone()),
    ))?;

    let env = environment(&run, 1, request.candidate, request.ruche_url);
    Ok(PreparedRun {
        run: Box::new(run),
        env,
        related,
        resume_session_id,
    })
}

/// Execute a Run that has already been prepared, persisted and audited.
///
/// # Errors
///
/// Returns a store or transition error when the Run cannot be persisted or
/// advanced. A runner-level problem is recorded on the Run instead of being
/// returned.
pub fn execute_prepared_run<S, H, E, C>(
    store: &mut S,
    shell: &mut H,
    execution: &mut E,
    clock: &C,
    request: &CycleRequest<'_>,
    prepared: PreparedRun,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort + WorkspacePort,
    E: ExecutionPort,
    C: Clock,
{
    let PreparedRun {
        run,
        env,
        related,
        resume_session_id,
    } = prepared;
    let mut run = *run;

    // The Workspace is created and seeded once, before any hook, and the same
    // directory is handed to the shell and to the Harness.
    let workspace = shell.workspace(&request.run_id);
    let interpreter = request
        .playbook
        .shell_interpreter()
        .unwrap_or(request.config.limits().default_shell());
    // Shell commands are deterministic steps, not agent work: an `opencode`
    // Playbook may stretch its Harness budget to an hour, but its hooks keep
    // the shell budget. A `shell` Playbook's own `timeout` bounds both.
    let timeout = match request.playbook.runner() {
        RunnerKind::Shell => request
            .playbook
            .timeout()
            .unwrap_or(request.config.limits().default_timeout_shell()),
        RunnerKind::Opencode => request.config.limits().default_timeout_shell(),
    };
    let target = Target {
        run_id: &request.run_id,
        workspace: &workspace,
        interpreter,
        env: &env,
        env_passthrough: request.config.limits().env_passthrough(),
        timeout,
        cancel: request.cancel,
    };
    let mut context = RunContext {
        store,
        shell,
        clock,
        request,
        target,
    };

    if let Err(error) = context
        .shell
        .prepare(&workspace, request.playbook.workspace_template())
    {
        return end_unprepared(&mut context, &mut run, error);
    }

    // A human cancellation already requested before the first step stops the
    // Run without starting a command. Daemon shutdown still lets shell steps
    // finish or reach their timeout.
    if is_human_cancel(request.cancel) {
        return end_stopped(&mut context, &mut run);
    }

    if let Some(script) = request.playbook.hooks().before() {
        match shell_step(context.shell.run(context.target.command(script))) {
            ShellStepOutcome::Success(_) => {
                run.enter_executing()?;
                context.store.save_run(&run)?;
            }
            ShellStepOutcome::Cancelled => return end_stopped(&mut context, &mut run),
            ShellStepOutcome::Failed(error) => {
                return end_failure(
                    &mut context,
                    &mut run,
                    Failure::failed(FailurePhase::HookBefore, error),
                );
            }
            ShellStepOutcome::TimedOut => {
                return end_failure(
                    &mut context,
                    &mut run,
                    Failure::timed_out(FailurePhase::HookBefore),
                );
            }
        }
        // A cancellation observed between the hook and the runner stops the
        // Run before the next step starts.
        if is_human_cancel(request.cancel) {
            return end_stopped(&mut context, &mut run);
        }
    }

    // Only the executing step knows the Runner.
    match request.playbook.runner() {
        RunnerKind::Shell => {
            if is_human_cancel(request.cancel) {
                return end_stopped(&mut context, &mut run);
            }
            match shell_step(
                context
                    .shell
                    .run(context.target.command(request.playbook.body())),
            ) {
                ShellStepOutcome::Success(stdout) => {
                    complete_success(&mut context, &mut run, summary_of(&stdout))
                }
                ShellStepOutcome::Cancelled => end_stopped(&mut context, &mut run),
                ShellStepOutcome::Failed(error) => end_failure(
                    &mut context,
                    &mut run,
                    Failure::failed(FailurePhase::Runner, error),
                ),
                ShellStepOutcome::TimedOut => end_failure(
                    &mut context,
                    &mut run,
                    Failure::timed_out(FailurePhase::Runner),
                ),
            }
        }
        RunnerKind::Opencode => {
            if is_human_cancel(request.cancel) {
                return end_stopped(&mut context, &mut run);
            }
            run_harness(
                &mut context,
                execution,
                &mut run,
                &related,
                resume_session_id.as_deref(),
            )
        }
    }
}

/// The most recent non-empty Harness session id of this Playbook and
/// ResourceKey, when the Playbook opts into session reuse.
fn resume_session_id(
    playbook: &Playbook,
    resource_key: &ResourceKey,
    history: &[Run],
) -> Option<String> {
    if !playbook.session_reuse() {
        return None;
    }
    history
        .iter()
        .rev()
        .filter(|run| run.playbook() == playbook.name() && run.resource_key() == resource_key)
        .filter_map(Run::harness_session_id)
        .map(str::trim)
        .find(|session_id| !session_id.is_empty())
        .map(str::to_owned)
}

/// The outcome of deciding on a Candidate before any runner starts.
enum Preparation {
    /// The engine refused to start a Run; the skip audit is already recorded.
    Skipped(SkipReason),
    /// The Run is active, persisted and audited, ready for its runner.
    Started {
        run: Box<Run>,
        env: BTreeMap<String, String>,
        /// Every past Run of the same resource, across Playbooks, for
        /// Hydration; empty for a `shell` Playbook.
        related: Vec<Run>,
        /// Previous Harness session id to resume, when `session_reuse` is
        /// enabled.
        resume_session_id: Option<String>,
    },
}

/// Decide on the Candidate and, when the decision fires, register the Run.
fn prepare<S, C>(
    store: &mut S,
    clock: &C,
    request: &CycleRequest<'_>,
) -> Result<Preparation, OrchestratorError>
where
    S: StorePort,
    C: Clock,
{
    let now = clock.now_secs();
    let has_active_run = store.has_active_run()?;
    let history =
        store.list_runs_for_resource(request.playbook.name(), &request.candidate.resource_key)?;
    let policy = TriggerPolicy::for_playbook(request.playbook, request.config);
    let budget_reset_at =
        store.latest_budget_reset(request.playbook.name(), &request.candidate.resource_key)?;
    let decision = decide(
        request.candidate,
        policy,
        now,
        has_active_run,
        &history,
        budget_reset_at,
    );

    let attempt = match &decision {
        TriggerDecision::Fire { attempt } => *attempt,
        TriggerDecision::Skip(reason) => {
            // A poll that observes the same fingerprint and reaches the same
            // skip again is fully described by the previous audit row. Never
            // collapse across a Fire: the skip that follows a fired Run is a
            // new fact.
            let already_audited = store
                .latest_audit(request.playbook.name(), &request.candidate.resource_key)?
                .is_some_and(|latest| {
                    latest.state_fingerprint == request.candidate.state_fingerprint
                        && latest.decision == decision
                });
            if !already_audited {
                store.record_audit(&TriggerAudit::new(
                    request.playbook.name(),
                    request.candidate.resource_key.clone(),
                    request.candidate.state_fingerprint.clone(),
                    now,
                    decision.clone(),
                    None,
                ))?;
            }
            return Ok(Preparation::Skipped(reason.clone()));
        }
    };

    // Hydration spans Playbooks: the agent needs what any Playbook already did
    // on this resource. Only a Harness reads it, so a `shell` cycle skips the
    // extra read. Read before the current Run is saved so the prompt never
    // lists the Run that is about to start. `decide` above stays scoped to
    // this Playbook's own history.
    let related = if request.playbook.runner() == RunnerKind::Opencode {
        store.list_runs(None, Some(&request.candidate.resource_key))?
    } else {
        Vec::new()
    };
    let resume_session_id =
        resume_session_id(request.playbook, &request.candidate.resource_key, &history);

    let start = if request.playbook.hooks().before().is_some() {
        StartPhase::HookBefore
    } else {
        StartPhase::Executing
    };
    let run = Run::start(
        RunSpec {
            id: request.run_id.clone(),
            playbook: request.playbook.name(),
            runner_kind: request.playbook.runner(),
            harness_session_id: None,
            resource_key: request.candidate.resource_key.clone(),
            state_fingerprint: request.candidate.state_fingerprint.clone(),
            started_at: now,
            tokens: None,
            cost: None,
        },
        start,
    );
    store.save_run(&run)?;
    store.record_audit(&TriggerAudit::new(
        request.playbook.name(),
        request.candidate.resource_key.clone(),
        request.candidate.state_fingerprint.clone(),
        now,
        decision,
        Some(request.run_id.clone()),
    ))?;

    let env = environment(&run, attempt, request.candidate, request.ruche_url);
    Ok(Preparation::Started {
        run: Box::new(run),
        env,
        related,
        resume_session_id,
    })
}

/// Execute an `opencode` Playbook through the Harness.
///
/// Reached once the shared lifecycle has prepared the Workspace, run the
/// `before` hook and moved the Run to `executing`. Every path ends the Run and
/// saves it, including an invalid usage report, so a Run is never left `Active`
/// in the store.
fn run_harness<S, H, E, C>(
    context: &mut RunContext<'_, '_, S, H, C>,
    execution: &mut E,
    run: &mut Run,
    related: &[Run],
    resume_session_id: Option<&str>,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    E: ExecutionPort,
    C: Clock,
{
    let correlations = context
        .store
        .list_correlations(&context.request.candidate.resource_key)?;
    let prompt = match render_prompt(context.request, related, &correlations) {
        Ok(prompt) => prompt,
        Err(error) => {
            return end_failure(
                context,
                run,
                Failure::failed(FailurePhase::Runner, error.to_string()),
            );
        }
    };

    let timeout = context
        .request
        .playbook
        .timeout()
        .unwrap_or(context.request.config.limits().default_timeout_opencode());
    let harness = context.request.config.harness();
    let handle = match execution.start(ExecutionRequest {
        run: &context.request.run_id,
        workspace: context.target.workspace,
        prompt: &prompt,
        resume_session_id,
        env: context.target.env,
        env_passthrough: harness.env_passthrough(),
        harness,
        timeout,
        cancel: context.request.cancel,
    }) {
        Ok(handle) => handle,
        Err(ExecutionError::TimedOut) => {
            return end_failure(context, run, Failure::timed_out(FailurePhase::Runner));
        }
        Err(ExecutionError::Cancelled) => return end_stopped(context, run),
        Err(error) => {
            return end_failure(
                context,
                run,
                Failure::failed(FailurePhase::Runner, error.to_string()),
            );
        }
    };

    // Persist the session before blocking, so an interruption can resume it.
    run.record_harness_session_id(handle.harness_session_id())?;
    context.store.save_run(run)?;

    match execution.wait(&handle) {
        Ok(outcome) => {
            // Usage is recorded before the terminal transition, so a failed,
            // timed-out or cancelled Harness Run still carries what it consumed.
            record_usage_lossy(run, outcome.tokens, outcome.cost);
            if !outcome.harness_session_id.trim().is_empty()
                && run.harness_session_id() != Some(outcome.harness_session_id.as_str())
            {
                run.record_harness_session_id(&outcome.harness_session_id)?;
            }
            match outcome.status {
                ExecutionStatus::Succeeded => complete_success(context, run, outcome.summary),
                ExecutionStatus::Failed(error) => {
                    end_failure(context, run, Failure::failed(FailurePhase::Runner, error))
                }
                ExecutionStatus::TimedOut => {
                    end_failure(context, run, Failure::timed_out(FailurePhase::Runner))
                }
                ExecutionStatus::Cancelled => end_stopped(context, run),
            }
        }
        Err(ExecutionError::Cancelled) => end_stopped(context, run),
        Err(error) => end_failure(
            context,
            run,
            Failure::failed(FailurePhase::Runner, error.to_string()),
        ),
    }
}

/// Render the agent prompt from the Playbook body and the hydrated context.
///
/// `related` is every past Run of the resource, across Playbooks.
fn render_prompt(
    request: &CycleRequest<'_>,
    related: &[Run],
    correlations: &[crate::domain::Correlation],
) -> Result<String, crate::domain::TemplateError> {
    render_agent_prompt(
        request.playbook,
        request.candidate,
        request.config,
        related,
        correlations,
    )
}

/// Render the prompt a Candidate would receive, without starting a Run.
///
/// Used by `ruche preview --show-prompt`; hydration is the same deterministic
/// context the real cycle would build. `history` should be every past Run of
/// the Candidate's ResourceKey, across Playbooks, like the cycle passes.
pub fn render_agent_prompt(
    playbook: &Playbook,
    candidate: &Candidate,
    config: &Config,
    history: &[Run],
    correlations: &[crate::domain::Correlation],
) -> Result<String, crate::domain::TemplateError> {
    let hydrated = Hydration::new(candidate, history, correlations, config.repos()).render();
    let vars = TemplateVars {
        persona: config.identity().persona().to_owned(),
        hydrated,
        candidate: CandidateVars {
            // A Source that knows the human-facing key (`SAM-123`) exposes it
            // in its payload; the canonical key stays the fallback.
            key: candidate_key(candidate),
            title: candidate.payload.get("title").cloned(),
            url: candidate.payload.get("url").cloned(),
            source_branch: candidate.payload.get("source_branch").cloned(),
            target_branch: candidate.payload.get("target_branch").cloned(),
            reasons: candidate.reasons.clone(),
        },
    };
    render(playbook.body(), &vars)
}

/// The identity a Candidate is known by outside Ruche.
///
/// A Source that knows the human-facing key (`SAM-123`) exposes it as
/// `payload["key"]`; a blank value is treated as absent. Otherwise the
/// canonical ResourceKey (`jira:SAM-123`, `cron:nightly`) is used.
///
/// The agent prompt's `{{event.key}}` and the `$EVENT_KEY` variable both read
/// this function, so the two can never diverge.
fn candidate_key(candidate: &Candidate) -> String {
    candidate
        .payload
        .get("key")
        .map(|key| key.trim())
        .filter(|key| !key.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| candidate.resource_key.to_string())
}

/// Finish a successful runner by running `after_success` when present.
fn complete_success<S, H, C>(
    context: &mut RunContext<'_, '_, S, H, C>,
    run: &mut Run,
    summary: Option<String>,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    C: Clock,
{
    if let Some(script) = context.request.playbook.hooks().after_success() {
        // Cancellation before the next step skips the hook, but cancellation
        // observed after a step exits never rewrites that step's outcome.
        if is_human_cancel(context.request.cancel) {
            return end_stopped(context, run);
        }
        run.enter_hook_after()?;
        context.store.save_run(run)?;
        match shell_step(context.shell.run(context.target.command(script))) {
            ShellStepOutcome::Success(_) => run.succeed(context.clock.now_secs(), summary)?,
            ShellStepOutcome::Cancelled => return end_stopped(context, run),
            ShellStepOutcome::Failed(error) => {
                run.complete_with_hook_error(context.clock.now_secs(), summary, error)?;
            }
            ShellStepOutcome::TimedOut => run.complete_with_hook_error(
                context.clock.now_secs(),
                summary,
                "the after_success hook timed out".to_owned(),
            )?,
        }
    } else {
        run.succeed(context.clock.now_secs(), summary)?;
    }
    context.store.save_run(run)?;
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

/// A terminal failure to record: how the Run ended, where and why.
enum Failure {
    Failed { phase: FailurePhase, error: String },
    TimedOut { phase: FailurePhase },
}

impl Failure {
    fn failed(phase: FailurePhase, error: impl Into<String>) -> Self {
        Self::Failed {
            phase,
            error: error.into(),
        }
    }

    const fn timed_out(phase: FailurePhase) -> Self {
        Self::TimedOut { phase }
    }
}

/// A command template: everything but the script, which varies per step.
struct Target<'a> {
    run_id: &'a RunId,
    workspace: &'a Workspace,
    interpreter: &'a str,
    env: &'a BTreeMap<String, String>,
    env_passthrough: &'a [String],
    timeout: DurationSpec,
    cancel: &'a CancellationToken,
}

impl Target<'_> {
    fn command<'b>(&'b self, script: &'b str) -> ShellCommand<'b> {
        ShellCommand {
            run: self.run_id,
            workspace: self.workspace,
            interpreter: self.interpreter,
            script,
            env: self.env,
            env_passthrough: self.env_passthrough,
            timeout: self.timeout,
            cancel: self.cancel,
        }
    }
}

/// Shared dependencies and immutable inputs for one active Run.
struct RunContext<'a, 'r, S, H, C> {
    store: &'a mut S,
    shell: &'a mut H,
    clock: &'a C,
    request: &'a CycleRequest<'r>,
    target: Target<'a>,
}

/// How one shell step ended, as observed from its typed outcome.
enum ShellStepOutcome {
    Success(String),
    Failed(String),
    TimedOut,
    Cancelled,
}

fn shell_step(result: Result<ShellOutcome, ShellError>) -> ShellStepOutcome {
    match result {
        Ok(ShellOutcome::Success { stdout }) => ShellStepOutcome::Success(stdout),
        Ok(ShellOutcome::Failed { exit_code, stderr }) => {
            ShellStepOutcome::Failed(exit_message(exit_code, &stderr))
        }
        Ok(ShellOutcome::TimedOut) => ShellStepOutcome::TimedOut,
        Ok(ShellOutcome::Cancelled) => ShellStepOutcome::Cancelled,
        Err(error) => ShellStepOutcome::Failed(error.to_string()),
    }
}

fn end_failure<S, H, C>(
    context: &mut RunContext<'_, '_, S, H, C>,
    run: &mut Run,
    failure: Failure,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    C: Clock,
{
    let now = context.clock.now_secs();
    match failure {
        Failure::Failed { phase, error } => run.fail(now, phase, error)?,
        Failure::TimedOut { phase } => run.timeout(now, phase)?,
    }
    context.store.save_run(run)?;
    run_after_failure(context);
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

fn is_human_cancel(cancel: &CancellationToken) -> bool {
    cancel.stop_reason() == Some(StopReason::HumanCancel)
}

/// End a Run whose Harness was stopped, preserving why it was stopped.
///
/// A Daemon shutdown records `Interrupted`: the same StateFingerprint may be
/// retried and the Run consumes neither an Attempt nor Run budget. A human
/// cancellation records `Cancelled`: that is a decision, not a transient stop,
/// so the same StateFingerprint is never retried. A token stopped without an
/// explicit reason keeps the legacy shutdown interpretation.
fn end_stopped<S, H, C>(
    context: &mut RunContext<'_, '_, S, H, C>,
    run: &mut Run,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    C: Clock,
{
    let now = context.clock.now_secs();
    match context.request.cancel.stop_reason() {
        Some(StopReason::HumanCancel) => run.cancel(now)?,
        Some(StopReason::Shutdown) | None => run.interrupt(now)?,
    }
    context.store.save_run(run)?;
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

/// Fail a Run whose Workspace could not be prepared.
///
/// The failure phase follows the Run's active phase, so the transition can
/// never be refused as a phase mismatch and the Run can never stay `Active` in
/// the store.
fn end_unprepared<S, H, C>(
    context: &mut RunContext<'_, '_, S, H, C>,
    run: &mut Run,
    error: WorkspaceError,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    C: Clock,
{
    let phase = match run.state().phase() {
        Some(ActivePhase::HookBefore) => FailurePhase::HookBefore,
        _ => FailurePhase::Runner,
    };
    end_failure(context, run, Failure::failed(phase, error.to_string()))
}

/// Record Harness usage without letting an invalid cost strand an active Run.
///
/// Tokens are still preserved when the cost is rejected; the Run then proceeds
/// to its terminal state and is persisted.
fn record_usage_lossy(run: &mut Run, tokens: Option<u64>, cost: Option<f64>) {
    if run.record_usage(tokens, cost).is_err() {
        let _ = run.record_usage(tokens, None);
    }
}

/// Best-effort `after_failure` hook: its own failure never masks the Run's.
fn run_after_failure<S, H, C>(context: &mut RunContext<'_, '_, S, H, C>)
where
    H: ShellPort,
{
    if let Some(script) = context.request.playbook.hooks().after_failure() {
        let _ = context.shell.run(context.target.command(script));
    }
}

/// Variables every hook and shell step receives.
fn environment(
    run: &Run,
    attempt: u32,
    candidate: &Candidate,
    ruche_url: &str,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("RUCHE_RUN_ID".to_owned(), run.id().to_string());
    env.insert("RUCHE_PLAYBOOK".to_owned(), run.playbook().to_owned());
    env.insert(
        "RUCHE_RESOURCE_KEY".to_owned(),
        run.resource_key().to_string(),
    );
    env.insert("RUCHE_ATTEMPT".to_owned(), attempt.to_string());
    env.insert("RUCHE_URL".to_owned(), ruche_url.to_owned());
    env.insert("EVENT_REASONS".to_owned(), candidate.reasons.join(","));
    for (key, value) in &candidate.payload {
        env.insert(payload_variable(key), value.clone());
    }
    // Same value as `{{event.key}}`, even when the payload has no usable key.
    env.insert("EVENT_KEY".to_owned(), candidate_key(candidate));
    env
}

/// Turn a payload key into its `EVENT_*` variable name.
fn payload_variable(key: &str) -> String {
    let mut name = String::with_capacity("EVENT_".len() + key.len());
    name.push_str("EVENT_");
    for character in key.chars() {
        if character.is_ascii_alphanumeric() {
            name.push(character.to_ascii_uppercase());
        } else {
            name.push('_');
        }
    }
    name
}

/// One-line outcome: the last non-empty line of standard output, bounded.
fn summary_of(stdout: &str) -> Option<String> {
    stdout
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(|line| line.chars().take(200).collect())
}

/// Describe a non-zero exit in a form fit for the Run's `error` field.
fn exit_message(exit_code: Option<i32>, stderr: &str) -> String {
    let status = match exit_code {
        Some(code) => format!("exited with code {code}"),
        None => "was terminated by a signal".to_owned(),
    };
    let detail = stderr.trim();
    if detail.is_empty() {
        status
    } else {
        format!("{status}: {detail}")
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::path::{Path, PathBuf};
    use std::sync::OnceLock;

    use super::*;
    use crate::domain::{
        ActivePhase, Config, Correlation, ResourceKey, RunState, StateFingerprint,
    };

    use crate::app::ports::{ExecutionHandle, ExecutionOutcome, ShellError};

    // --- fakes -----------------------------------------------------------

    /// A clock that returns `start`, then advances by `step` on every read.
    struct FakeClock {
        now: Cell<u64>,
        step: u64,
    }

    impl FakeClock {
        fn starting_at(start: u64) -> Self {
            Self::advancing(start, 1)
        }

        fn advancing(start: u64, step: u64) -> Self {
            Self {
                now: Cell::new(start),
                step,
            }
        }
    }

    impl Clock for FakeClock {
        fn now_secs(&self) -> u64 {
            let now = self.now.get();
            self.now.set(now + self.step);
            now
        }
    }

    #[derive(Default)]
    struct FakeStore {
        runs: Vec<Run>,
        history: Vec<RunState>,
        audits: Vec<TriggerAudit>,
        correlations: Vec<Correlation>,
        budget_resets: BTreeMap<(String, ResourceKey), u64>,
    }

    impl StorePort for FakeStore {
        fn recover_interrupted_runs(&mut self, now: u64) -> Result<usize, StoreError> {
            let mut recovered = 0;
            for run in &mut self.runs {
                if run.state().is_active() {
                    run.interrupt(now)
                        .map_err(|error| StoreError::backend(error.to_string()))?;
                    recovered += 1;
                }
            }
            Ok(recovered)
        }

        fn has_active_run(&self) -> Result<bool, StoreError> {
            Ok(self.runs.iter().any(|run| run.state().is_active()))
        }

        fn list_runs_for_resource(
            &self,
            playbook: &str,
            key: &ResourceKey,
        ) -> Result<Vec<Run>, StoreError> {
            self.list_runs(Some(playbook), Some(key))
        }

        fn list_runs(
            &self,
            playbook: Option<&str>,
            key: Option<&ResourceKey>,
        ) -> Result<Vec<Run>, StoreError> {
            Ok(self
                .runs
                .iter()
                .filter(|run| {
                    playbook.is_none_or(|name| run.playbook() == name)
                        && key.is_none_or(|resource| run.resource_key() == resource)
                })
                .cloned()
                .collect())
        }

        fn get_run(&self, id: &RunId) -> Result<Option<Run>, StoreError> {
            Ok(self.runs.iter().find(|run| run.id() == id).cloned())
        }

        fn save_run(&mut self, run: &Run) -> Result<(), StoreError> {
            self.history.push(run.state().clone());
            match self.runs.iter_mut().find(|stored| stored.id() == run.id()) {
                Some(stored) => *stored = run.clone(),
                None => self.runs.push(run.clone()),
            }
            Ok(())
        }

        fn record_audit(&mut self, audit: &TriggerAudit) -> Result<(), StoreError> {
            self.audits.push(audit.clone());
            Ok(())
        }

        fn list_audits(&self, playbook: Option<&str>) -> Result<Vec<TriggerAudit>, StoreError> {
            Ok(self
                .audits
                .iter()
                .filter(|audit| playbook.is_none_or(|name| audit.playbook == name))
                .cloned()
                .collect())
        }

        fn record_budget_reset(
            &mut self,
            playbook: &str,
            key: &ResourceKey,
            reset_at: u64,
        ) -> Result<(), StoreError> {
            let entry = self
                .budget_resets
                .entry((playbook.to_owned(), key.clone()))
                .or_insert(reset_at);
            if reset_at > *entry {
                *entry = reset_at;
            }
            Ok(())
        }

        fn latest_budget_reset(
            &self,
            playbook: &str,
            key: &ResourceKey,
        ) -> Result<Option<u64>, StoreError> {
            Ok(self
                .budget_resets
                .get(&(playbook.to_owned(), key.clone()))
                .copied())
        }

        fn save_correlation(&mut self, correlation: &Correlation) -> Result<(), StoreError> {
            match self
                .correlations
                .iter_mut()
                .find(|stored| stored.from == correlation.from && stored.to == correlation.to)
            {
                Some(stored) => *stored = correlation.clone(),
                None => self.correlations.push(correlation.clone()),
            }
            Ok(())
        }

        fn list_correlations(&self, key: &ResourceKey) -> Result<Vec<Correlation>, StoreError> {
            Ok(self
                .correlations
                .iter()
                .filter(|correlation| &correlation.from == key || &correlation.to == key)
                .cloned()
                .collect())
        }
    }

    #[derive(Default)]
    struct FakeShell {
        outcomes: VecDeque<ShellOutcome>,
        scripts: Vec<String>,
        calls: Vec<String>,
        envs: Vec<BTreeMap<String, String>>,
        env_passthroughs: Vec<Vec<String>>,
        workspaces: Vec<String>,
        templates: Vec<Option<String>>,
        timeouts: Vec<u64>,
        spawn_error: Option<ShellError>,
        prepare_error: Option<WorkspaceError>,
        /// A token stopped as a human cancel while a step runs, simulating a
        /// cancellation racing a process exit.
        cancel_during_run: Option<CancellationToken>,
    }

    impl FakeShell {
        fn with_outcomes(outcomes: impl IntoIterator<Item = ShellOutcome>) -> Self {
            Self {
                outcomes: outcomes.into_iter().collect(),
                ..Self::default()
            }
        }

        fn failing(error: &str) -> Self {
            Self {
                spawn_error: Some(ShellError::Execution(error.to_owned())),
                ..Self::default()
            }
        }

        fn unprepared(workspace: PathBuf, reason: &str) -> Self {
            Self {
                prepare_error: Some(WorkspaceError::Prepare {
                    workspace,
                    reason: reason.to_owned(),
                }),
                ..Self::default()
            }
        }
    }

    impl WorkspacePort for FakeShell {
        fn workspace(&self, run: &RunId) -> Workspace {
            Workspace::under(Path::new("/tmp/ruche/runs"), run)
        }

        fn prepare(
            &mut self,
            workspace: &Workspace,
            template: Option<&str>,
        ) -> Result<(), WorkspaceError> {
            self.templates.push(template.map(str::to_owned));
            self.calls.push(format!("prepare:{workspace}"));
            match &self.prepare_error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }
    }

    impl ShellPort for FakeShell {
        fn run(&mut self, command: ShellCommand<'_>) -> Result<ShellOutcome, ShellError> {
            self.scripts.push(command.script.to_owned());
            self.calls.push(format!("run:{}", command.script));
            self.envs.push(command.env.clone());
            self.env_passthroughs.push(command.env_passthrough.to_vec());
            self.workspaces.push(command.workspace.to_string());
            self.timeouts.push(command.timeout.as_secs());
            if let Some(error) = &self.spawn_error {
                return Err(error.clone());
            }
            let outcome = self.outcomes.pop_front().unwrap_or(ShellOutcome::Success {
                stdout: String::new(),
            });
            if let Some(cancel) = &self.cancel_during_run {
                cancel.stop(StopReason::HumanCancel);
            }
            Ok(outcome)
        }
    }

    #[derive(Default)]
    struct FakeExecution {
        outcomes: VecDeque<Result<ExecutionOutcome, ExecutionError>>,
        start_error: Option<ExecutionError>,
        prompts: Vec<String>,
        envs: Vec<BTreeMap<String, String>>,
        env_passthroughs: Vec<Vec<String>>,
        harness: Vec<crate::domain::HarnessConfig>,
        workspaces: Vec<String>,
        timeouts: Vec<u64>,
        resume_session_ids: Vec<Option<String>>,
    }

    impl FakeExecution {
        fn with_outcomes(
            outcomes: impl IntoIterator<Item = Result<ExecutionOutcome, ExecutionError>>,
        ) -> Self {
            Self {
                outcomes: outcomes.into_iter().collect(),
                ..Self::default()
            }
        }

        fn cancelled_at_start() -> Self {
            Self {
                start_error: Some(ExecutionError::Cancelled),
                ..Self::default()
            }
        }
    }

    impl ExecutionPort for FakeExecution {
        fn start(
            &mut self,
            request: ExecutionRequest<'_>,
        ) -> Result<ExecutionHandle, ExecutionError> {
            self.prompts.push(request.prompt.to_owned());
            self.envs.push(request.env.clone());
            self.env_passthroughs.push(request.env_passthrough.to_vec());
            self.harness.push(request.harness.clone());
            self.workspaces.push(request.workspace.to_string());
            self.timeouts.push(request.timeout.as_secs());
            self.resume_session_ids
                .push(request.resume_session_id.map(str::to_owned));
            if let Some(error) = self.start_error.take() {
                return Err(error);
            }
            ExecutionHandle::new(request.run.clone(), "session-1")
        }

        fn wait(&mut self, _handle: &ExecutionHandle) -> Result<ExecutionOutcome, ExecutionError> {
            self.outcomes
                .pop_front()
                .unwrap_or_else(|| Ok(harness_outcome(None)))
        }

        fn cancel(&mut self, _handle: &ExecutionHandle) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    // --- helpers ---------------------------------------------------------

    const BODY: &str = "echo \"deployed $EVENT_KEY\"";

    fn playbook(hooks: &[(&str, &str)]) -> Playbook {
        let mut markdown = String::from(
            "---\nname: deploy\nrunner: shell\n\
             on:\n  - source: cron\n    schedule: \"0 * * * *\"\n\
             max_attempts: 3\n",
        );
        if !hooks.is_empty() {
            markdown.push_str("hooks:\n");
            for (name, script) in hooks {
                markdown.push_str(&format!("  {name}: '{script}'\n"));
            }
        }
        markdown.push_str("---\n");
        markdown.push_str(BODY);
        Playbook::parse(&markdown).unwrap()
    }

    const OPENCODE_BODY: &str = "# {{persona}}\n\n\
        {{event.key}} {{event.title}}\n\n\
        Reasons: {{event.reasons}}\n\n\
        {{context.hydrated}}\n";

    fn opencode_playbook(hooks: &[(&str, &str)]) -> Playbook {
        opencode_playbook_with(hooks, None)
    }

    fn opencode_playbook_with(hooks: &[(&str, &str)], timeout: Option<&str>) -> Playbook {
        let mut markdown = String::from(
            "---\nname: implement\nrunner: opencode\n\
             on:\n  - source: jira\n    jql: \"project = SAM\"\n\
             workspace_template: $RUCHE_WORKSPACE/implement\n",
        );
        if let Some(timeout) = timeout {
            markdown.push_str(&format!("timeout: {timeout}\n"));
        }
        if !hooks.is_empty() {
            markdown.push_str("hooks:\n");
            for (name, script) in hooks {
                markdown.push_str(&format!("  {name}: '{script}'\n"));
            }
        }
        markdown.push_str("---\n");
        markdown.push_str(OPENCODE_BODY);
        Playbook::parse(&markdown).unwrap()
    }

    fn session_reuse_playbook() -> Playbook {
        Playbook::parse(
            "---\nname: implement\nrunner: opencode\nsession_reuse: true\n\
             on:\n  - source: jira\n    jql: \"project = SAM\"\n---\n\
             # {{event.key}}\n",
        )
        .unwrap()
    }

    fn succeeded_run(
        id: &str,
        playbook: &str,
        resource_key: ResourceKey,
        fingerprint: &str,
        session_id: Option<&str>,
        started_at: u64,
    ) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(id).unwrap(),
                playbook,
                runner_kind: RunnerKind::Opencode,
                harness_session_id: session_id,
                resource_key,
                state_fingerprint: StateFingerprint::new(fingerprint).unwrap(),
                started_at,
                tokens: None,
                cost: None,
            },
            RunState::Succeeded {
                ended_at: started_at + 10,
                summary: None,
            },
        )
        .unwrap()
    }

    fn candidate(fingerprint: &str) -> Candidate {
        let mut payload = BTreeMap::new();
        payload.insert("key".to_owned(), "SAM-123".to_owned());
        payload.insert("title".to_owned(), "Fix login [SAM-123]".to_owned());
        Candidate::new(
            ResourceKey::jira("SAM-123").unwrap(),
            StateFingerprint::new(fingerprint).unwrap(),
            vec!["ci_failed".to_owned(), "assigned".to_owned()],
            payload,
            String::new(),
        )
    }

    fn started_run(key: ResourceKey, phase: StartPhase) -> Run {
        Run::start(
            RunSpec {
                id: RunId::new("run-1").unwrap(),
                playbook: "deploy",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: key,
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at: 100,
                tokens: None,
                cost: None,
            },
            phase,
        )
    }

    fn cycle_config() -> &'static Config {
        static CONFIG: OnceLock<Config> = OnceLock::new();
        CONFIG.get_or_init(|| {
            Config::parse(
                "identity:\n  persona: ruche-bot\n\
                 repos:\n  - name: backend\n    path: /srv/backend\n    \
                 description: The backend service\n\
                 limits:\n  default_shell: sh\n  default_timeout_shell: 30s\n  \
                 default_timeout_opencode: 1h\n",
            )
            .unwrap()
        })
    }

    fn request<'a>(
        playbook: &'a Playbook,
        candidate: &'a Candidate,
        run_id: &str,
    ) -> CycleRequest<'a> {
        request_with_config(playbook, candidate, run_id, cycle_config())
    }

    fn request_with_config<'a>(
        playbook: &'a Playbook,
        candidate: &'a Candidate,
        run_id: &str,
        config: &'a Config,
    ) -> CycleRequest<'a> {
        static CANCEL: OnceLock<CancellationToken> = OnceLock::new();
        CycleRequest {
            playbook,
            candidate,
            config,
            run_id: RunId::new(run_id).unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: CANCEL.get_or_init(CancellationToken::new),
        }
    }

    fn one_run_config() -> &'static Config {
        static CONFIG: OnceLock<Config> = OnceLock::new();
        CONFIG.get_or_init(|| {
            Config::parse("identity:\n  persona: ruche-bot\nlimits:\n  max_runs_per_resource: 1\n")
                .unwrap()
        })
    }

    /// Drive a `shell` Playbook through the unified use case.
    ///
    /// The Harness port is never reached for `runner: shell`, so a failing
    /// `FakeExecution` proves the lifecycle stays shell-only.
    fn run_shell<C: Clock>(
        store: &mut FakeStore,
        shell: &mut FakeShell,
        clock: &C,
        request: &CycleRequest<'_>,
    ) -> Result<CycleOutcome, OrchestratorError> {
        let mut execution = FakeExecution {
            start_error: Some(ExecutionError::Start(
                "a shell Playbook must not start a Harness".to_owned(),
            )),
            ..FakeExecution::default()
        };
        evaluate_and_run_playbook(store, shell, &mut execution, clock, request)
    }

    fn harness_outcome(summary: Option<&str>) -> ExecutionOutcome {
        ExecutionOutcome {
            harness_session_id: "session-1".to_owned(),
            status: ExecutionStatus::Succeeded,
            summary: summary.map(str::to_owned),
            tokens: Some(1_500),
            cost: Some(0.25),
        }
    }

    fn harness_outcome_with(status: ExecutionStatus) -> ExecutionOutcome {
        ExecutionOutcome {
            harness_session_id: "session-1".to_owned(),
            status,
            summary: None,
            tokens: Some(1_500),
            cost: Some(0.25),
        }
    }

    /// The persisted states with consecutive duplicates collapsed.
    fn transitions(store: &FakeStore) -> Vec<RunState> {
        let mut states = store.history.clone();
        states.dedup();
        states
    }

    fn success(stdout: &str) -> ShellOutcome {
        ShellOutcome::Success {
            stdout: stdout.to_owned(),
        }
    }

    fn failed(code: i32, stderr: &str) -> ShellOutcome {
        ShellOutcome::Failed {
            exit_code: Some(code),
            stderr: stderr.to_owned(),
        }
    }

    /// The Run-1 Workspace under the fake runs root.
    fn workspace_path() -> PathBuf {
        Path::new("/tmp/ruche/runs").join("run-1")
    }

    /// The rendered path of the Run-1 Workspace on the current platform.
    fn workspace_text() -> String {
        workspace_path().to_string_lossy().into_owned()
    }

    // --- lifecycle -------------------------------------------------------

    #[test]
    fn a_successful_cycle_runs_hooks_in_order_and_succeeds() {
        let playbook = playbook(&[
            ("before", "./before.sh"),
            ("after_success", "./after_success.sh"),
        ]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([
            success("prepared"),
            success("step 1\nstep 2\ndeployed\n\n"),
            success("notified"),
        ]);
        let clock = FakeClock::advancing(100, 7);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 107,
                summary: Some("deployed".to_owned()),
            }
        );
        assert_eq!(
            store.history,
            vec![
                RunState::Active {
                    phase: ActivePhase::HookBefore
                },
                RunState::Active {
                    phase: ActivePhase::Executing
                },
                RunState::Active {
                    phase: ActivePhase::HookAfter
                },
                RunState::Succeeded {
                    ended_at: 107,
                    summary: Some("deployed".to_owned()),
                },
            ]
        );
        assert_eq!(
            shell.scripts,
            vec!["./before.sh", BODY, "./after_success.sh"]
        );
        assert_eq!(shell.workspaces[0], workspace_text());

        assert_eq!(store.audits.len(), 1);
        let audit = &store.audits[0];
        assert_eq!(audit.decision, TriggerDecision::Fire { attempt: 1 });
        assert_eq!(audit.run_id.as_ref().map(RunId::as_str), Some("run-1"));
        assert_eq!(audit.evaluated_at, 100);
    }

    #[test]
    fn every_step_receives_the_trigger_environment() {
        let playbook = playbook(&[("before", "./before.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success(""), success("done")]);
        let clock = FakeClock::starting_at(100);

        run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        for env in &shell.envs {
            assert_eq!(env["RUCHE_RUN_ID"], "run-1");
            assert_eq!(env["RUCHE_PLAYBOOK"], "deploy");
            assert_eq!(env["RUCHE_RESOURCE_KEY"], "jira:SAM-123");
            assert_eq!(env["RUCHE_ATTEMPT"], "1");
            assert_eq!(env["RUCHE_URL"], "http://127.0.0.1:7420");
            assert_eq!(env["EVENT_REASONS"], "ci_failed,assigned");
            assert_eq!(env["EVENT_KEY"], "SAM-123");
            assert_eq!(env["EVENT_TITLE"], "Fix login [SAM-123]");
        }
    }

    #[test]
    fn passes_env_passthrough_and_harness_config_to_adapters() {
        let config = Config::parse(
            r#"identity:
  persona: ruche-bot
harness:
  model: test/model
  agent: build
  permission:
    edit: deny
  env_passthrough:
    - HARNESS_ONLY
limits:
  env_passthrough:
    - SHELL_ONLY
"#,
        )
        .unwrap();
        let candidate = candidate("fp-1");
        let clock = FakeClock::starting_at(100);

        let shell_playbook = playbook(&[("before", "./before.sh")]);
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("prepared"), success("done")]);
        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request_with_config(&shell_playbook, &candidate, "run-1", &config),
        )
        .unwrap();
        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(shell.env_passthroughs.len(), 2);
        assert!(
            shell
                .env_passthroughs
                .iter()
                .all(|names| names == &["SHELL_ONLY".to_owned()])
        );

        let opencode_playbook = opencode_playbook(&[]);
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(Some("done")))]);
        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request_with_config(&opencode_playbook, &candidate, "run-2", &config),
        )
        .unwrap();
        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(
            execution.env_passthroughs,
            vec![vec!["HARNESS_ONLY".to_owned()]]
        );
        assert_eq!(execution.harness[0].model(), Some("test/model"));
        assert_eq!(execution.harness[0].agent(), Some("build"));
        assert_eq!(
            execution.harness[0].permission(),
            Some(&serde_json::json!({"edit": "deny"}))
        );
    }

    #[test]
    fn payload_keys_are_sanitized_into_variables() {
        assert_eq!(payload_variable("source_branch"), "EVENT_SOURCE_BRANCH");
        assert_eq!(payload_variable("weird-key.1"), "EVENT_WEIRD_KEY_1");
        assert_eq!(payload_variable("url"), "EVENT_URL");
    }

    #[test]
    fn without_a_before_hook_the_run_starts_executing() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done")]);
        let clock = FakeClock::advancing(100, 2);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = &outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            store.history,
            vec![
                RunState::Active {
                    phase: ActivePhase::Executing
                },
                RunState::Succeeded {
                    ended_at: 102,
                    summary: Some("done".to_owned()),
                },
            ]
        );
        assert_eq!(shell.scripts, vec![BODY]);
    }

    #[test]
    fn shell_failures_timeouts_and_errors_are_recorded_per_phase() {
        struct Case {
            name: &'static str,
            hooks: &'static [(&'static str, &'static str)],
            outcomes: Vec<ShellOutcome>,
            spawn_error: Option<&'static str>,
            clock_step: u64,
            expected: RunState,
            scripts: &'static [&'static str],
        }

        let cases = [
            Case {
                name: "failed before hook",
                hooks: &[
                    ("before", "./before.sh"),
                    ("after_failure", "./after_failure.sh"),
                ],
                outcomes: vec![failed(7, "missing command"), success("reported")],
                spawn_error: None,
                clock_step: 3,
                expected: RunState::Failed {
                    ended_at: 103,
                    phase: FailurePhase::HookBefore,
                    error: "exited with code 7: missing command".to_owned(),
                },
                scripts: &["./before.sh", "./after_failure.sh"],
            },
            Case {
                name: "timed out before hook",
                hooks: &[
                    ("before", "./before.sh"),
                    ("after_failure", "./after_failure.sh"),
                ],
                outcomes: vec![ShellOutcome::TimedOut, success("reported")],
                spawn_error: None,
                clock_step: 4,
                expected: RunState::TimedOut {
                    ended_at: 104,
                    phase: FailurePhase::HookBefore,
                },
                scripts: &["./before.sh", "./after_failure.sh"],
            },
            Case {
                name: "failed runner",
                hooks: &[("after_failure", "./after_failure.sh")],
                outcomes: vec![failed(1, "deploy failed"), success("reported")],
                spawn_error: None,
                clock_step: 5,
                expected: RunState::Failed {
                    ended_at: 105,
                    phase: FailurePhase::Runner,
                    error: "exited with code 1: deploy failed".to_owned(),
                },
                scripts: &[BODY, "./after_failure.sh"],
            },
            Case {
                name: "timed out runner",
                hooks: &[],
                outcomes: vec![ShellOutcome::TimedOut],
                spawn_error: None,
                clock_step: 6,
                expected: RunState::TimedOut {
                    ended_at: 106,
                    phase: FailurePhase::Runner,
                },
                scripts: &[BODY],
            },
            Case {
                name: "failed after_success hook",
                hooks: &[("after_success", "./after_success.sh")],
                outcomes: vec![success("deployed"), failed(2, "notify failed")],
                spawn_error: None,
                clock_step: 7,
                expected: RunState::CompletedWithHookError {
                    ended_at: 107,
                    summary: Some("deployed".to_owned()),
                    hook_error: "exited with code 2: notify failed".to_owned(),
                },
                scripts: &[BODY, "./after_success.sh"],
            },
            Case {
                name: "timed out after_success hook",
                hooks: &[("after_success", "./after_success.sh")],
                outcomes: vec![success("deployed"), ShellOutcome::TimedOut],
                spawn_error: None,
                clock_step: 8,
                expected: RunState::CompletedWithHookError {
                    ended_at: 108,
                    summary: Some("deployed".to_owned()),
                    hook_error: "the after_success hook timed out".to_owned(),
                },
                scripts: &[BODY, "./after_success.sh"],
            },
            Case {
                name: "runner spawn error",
                hooks: &[],
                outcomes: Vec::new(),
                spawn_error: Some("permission denied"),
                clock_step: 1,
                expected: RunState::Failed {
                    ended_at: 101,
                    phase: FailurePhase::Runner,
                    error: "the shell command could not run: permission denied".to_owned(),
                },
                scripts: &[BODY],
            },
        ];

        for case in cases {
            let playbook = playbook(case.hooks);
            let candidate = candidate("fp-1");
            let mut store = FakeStore::default();
            let mut shell = match case.spawn_error {
                Some(error) => FakeShell::failing(error),
                None => FakeShell::with_outcomes(case.outcomes),
            };
            let clock = FakeClock::advancing(100, case.clock_step);

            let outcome = run_shell(
                &mut store,
                &mut shell,
                &clock,
                &request(&playbook, &candidate, "run-1"),
            )
            .unwrap();

            let CycleOutcome::Finished(run) = outcome else {
                panic!("expected a finished run for {}", case.name);
            };
            assert_eq!(run.started_at(), 100, "case: {}", case.name);
            assert_eq!(run.state(), &case.expected, "case: {}", case.name);
            assert_eq!(shell.scripts, case.scripts, "case: {}", case.name);
            assert_eq!(
                store.history.last(),
                Some(run.state()),
                "case: {}",
                case.name
            );
            assert_eq!(
                store.audits[0].run_id.as_ref().map(RunId::as_str),
                Some("run-1"),
                "case: {}",
                case.name
            );
        }
    }

    // --- decisions across cycles ----------------------------------------

    #[test]
    fn a_second_cycle_with_the_same_fingerprint_skips_without_running() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done")]);

        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();
        let written = shell.scripts.len();

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(200),
            &request(&playbook, &candidate, "run-2"),
        )
        .unwrap();

        assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::AlreadySucceeded));
        assert_eq!(shell.scripts.len(), written);
        assert_eq!(store.runs.len(), 1);
        assert_eq!(store.audits.len(), 2);
        let audit = &store.audits[1];
        assert_eq!(
            audit.decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
        assert_eq!(audit.run_id, None);
        assert_eq!(audit.evaluated_at, 200);
    }

    #[test]
    fn repeated_identical_polls_of_a_cron_candidate_leave_one_skip_audit() {
        let playbook = playbook(&[]);
        let candidate = Candidate::new(
            ResourceKey::cron("deploy").unwrap(),
            StateFingerprint::new("cron-bucket-1").unwrap(),
            vec!["cron schedule due".to_owned()],
            BTreeMap::new(),
            String::new(),
        );
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done")]);

        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();
        assert_eq!(store.audits.len(), 1);

        // Five polls inside the same cron bucket observe exactly the same state.
        for _ in 0..5 {
            let outcome = run_shell(
                &mut store,
                &mut shell,
                &FakeClock::starting_at(200),
                &request(&playbook, &candidate, "run-2"),
            )
            .unwrap();
            assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::AlreadySucceeded));
        }

        assert_eq!(
            store.audits.len(),
            2,
            "identical polls must not spam trigger_audit: {:?}",
            store.audits
        );
        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
        assert_eq!(
            store.audits[1].evaluated_at, 200,
            "the first skip of the streak is the one recorded"
        );
    }

    #[test]
    fn a_changed_fingerprint_records_a_new_skip_audit() {
        let playbook = playbook(&[]);
        let first = candidate("fp-1");
        let second = candidate("fp-2");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        store
            .save_run(
                &Run::restore(
                    RunSpec {
                        id: RunId::new("run-spent").unwrap(),
                        playbook: "deploy",
                        runner_kind: RunnerKind::Shell,
                        harness_session_id: None,
                        resource_key: first.resource_key.clone(),
                        state_fingerprint: StateFingerprint::new("fp-0").unwrap(),
                        started_at: 10,
                        tokens: None,
                        cost: None,
                    },
                    RunState::Succeeded {
                        ended_at: 20,
                        summary: None,
                    },
                )
                .unwrap(),
            )
            .unwrap();

        // One Run is the whole budget, so every fingerprint below is skipped
        // for the same reason; only the observation changes.
        let first_request = request_with_config(&playbook, &first, "run-1", one_run_config());
        let second_request = request_with_config(&playbook, &second, "run-2", one_run_config());

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &first_request,
        )
        .unwrap();
        assert_eq!(
            outcome,
            CycleOutcome::Skipped(SkipReason::ResourceBudgetExhausted {
                total_runs: 1,
                max_runs_per_resource: 1
            })
        );
        assert_eq!(store.audits.len(), 1);

        let skipped = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(200),
            &second_request,
        )
        .unwrap();
        assert!(matches!(skipped, CycleOutcome::Skipped(_)));
        assert_eq!(
            store.audits.len(),
            2,
            "a changed fingerprint is a new observation"
        );
        assert_ne!(
            store.audits[0].state_fingerprint,
            store.audits[1].state_fingerprint
        );
        assert_eq!(store.audits[1].decision, store.audits[0].decision);
    }

    #[test]
    fn a_budget_reset_marker_unblocks_the_next_cycle() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-2");
        let mut store = FakeStore::default();
        store
            .save_run(
                &Run::restore(
                    RunSpec {
                        id: RunId::new("run-old").unwrap(),
                        playbook: "deploy",
                        runner_kind: RunnerKind::Shell,
                        harness_session_id: None,
                        resource_key: candidate.resource_key.clone(),
                        state_fingerprint: StateFingerprint::new("fp-0").unwrap(),
                        started_at: 10,
                        tokens: None,
                        cost: None,
                    },
                    RunState::Succeeded {
                        ended_at: 20,
                        summary: None,
                    },
                )
                .unwrap(),
            )
            .unwrap();
        let mut shell = FakeShell::default();

        let skipped = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request_with_config(&playbook, &candidate, "run-1", one_run_config()),
        )
        .unwrap();
        assert_eq!(
            skipped,
            CycleOutcome::Skipped(SkipReason::ResourceBudgetExhausted {
                total_runs: 1,
                max_runs_per_resource: 1
            })
        );

        store
            .record_budget_reset("deploy", &candidate.resource_key, 50)
            .unwrap();
        shell = FakeShell::with_outcomes([success("done")]);
        let finished = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::advancing(100, 5),
            &request_with_config(&playbook, &candidate, "run-2", one_run_config()),
        )
        .unwrap();
        assert!(matches!(finished, CycleOutcome::Finished(_)));
    }

    #[test]
    fn a_changed_skip_reason_records_a_new_audit() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();

        // An active Run on the same fingerprint holds the slot: SlotBusy.
        let active = Run::start(
            RunSpec {
                id: RunId::new("busy").unwrap(),
                playbook: "deploy",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: candidate.resource_key.clone(),
                state_fingerprint: candidate.state_fingerprint.clone(),
                started_at: 50,
                tokens: None,
                cost: None,
            },
            StartPhase::Executing,
        );
        store.save_run(&active).unwrap();
        let mut shell = FakeShell::default();

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();
        assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::SlotBusy));

        // The Run succeeds, so the next poll of the same Candidate observes
        // that same fingerprint as already done.
        let mut finished = active;
        finished.succeed(105, None).unwrap();
        store.save_run(&finished).unwrap();

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(200),
            &request(&playbook, &candidate, "run-2"),
        )
        .unwrap();
        assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::AlreadySucceeded));

        assert_eq!(
            store.audits.len(),
            2,
            "a changed reason is a new observation"
        );
        assert_eq!(
            store.audits[0].decision,
            TriggerDecision::Skip(SkipReason::SlotBusy)
        );
        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
    }

    #[test]
    fn a_skip_after_a_fire_records_both_decisions() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done")]);

        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();
        assert_eq!(
            store.audits[0].decision,
            TriggerDecision::Fire { attempt: 1 }
        );

        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(200),
            &request(&playbook, &candidate, "run-2"),
        )
        .unwrap();

        assert_eq!(
            store.audits.len(),
            2,
            "a skip must never collapse into the Fire before it"
        );
        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
    }

    #[test]
    fn a_new_fingerprint_fires_a_fresh_first_attempt() {
        let playbook = playbook(&[]);
        let first = candidate("fp-1");
        let second = candidate("fp-2");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done"), success("done")]);

        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request(&playbook, &first, "run-1"),
        )
        .unwrap();
        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(200),
            &request(&playbook, &second, "run-2"),
        )
        .unwrap();

        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Fire { attempt: 1 }
        );
        assert_eq!(
            store.audits[1].run_id.as_ref().map(RunId::as_str),
            Some("run-2")
        );
    }

    #[test]
    fn a_failed_run_is_retried_with_the_next_attempt() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([failed(1, "boom"), success("done")]);

        run_shell(
            &mut store,
            &mut shell,
            &FakeClock::advancing(100, 5),
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();
        let outcome = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::advancing(200, 5),
            &request(&playbook, &candidate, "run-2"),
        )
        .unwrap();

        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Fire { attempt: 2 }
        );
        assert_eq!(store.runs[1].started_at(), 200);
        assert_eq!(
            store.runs[1].state(),
            &RunState::Succeeded {
                ended_at: 205,
                summary: Some("done".to_owned()),
            }
        );
    }

    #[test]
    fn a_busy_slot_skips_the_candidate() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let run = Run::start(
            RunSpec {
                id: RunId::new("busy").unwrap(),
                playbook: "deploy",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: candidate.resource_key.clone(),
                state_fingerprint: StateFingerprint::new("other").unwrap(),
                started_at: 50,
                tokens: None,
                cost: None,
            },
            StartPhase::Executing,
        );
        store.save_run(&run).unwrap();
        let mut shell = FakeShell::default();

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &FakeClock::starting_at(100),
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::SlotBusy));
        assert!(shell.scripts.is_empty());
        assert_eq!(store.runs.len(), 1);
    }

    #[test]
    fn startup_recovery_interrupts_and_releases_the_slot() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let active = Run::start(
            RunSpec {
                id: RunId::new("crashed").unwrap(),
                playbook: "deploy",
                runner_kind: RunnerKind::Shell,
                harness_session_id: None,
                resource_key: candidate.resource_key.clone(),
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at: 50,
                tokens: None,
                cost: None,
            },
            StartPhase::Executing,
        );
        store.save_run(&active).unwrap();

        assert_eq!(recover_on_startup(&mut store, 500).unwrap(), 1);
        assert_eq!(
            store.runs[0].state(),
            &RunState::Interrupted { ended_at: 500 }
        );
        assert!(!store.has_active_run().unwrap());

        let mut shell = FakeShell::with_outcomes([success("done")]);
        let clock = FakeClock::advancing(600, 3);
        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();
        let CycleOutcome::Finished(run) = &outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.started_at(), 600);
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 603,
                summary: Some("done".to_owned()),
            }
        );
        assert_eq!(
            store.audits[0].decision,
            TriggerDecision::Fire { attempt: 1 }
        );
    }

    // --- opencode lifecycle ---------------------------------------------

    #[test]
    fn a_successful_opencode_cycle_runs_hooks_and_records_usage() {
        let playbook = opencode_playbook(&[
            ("before", "./before.sh"),
            ("after_success", "./after_success.sh"),
        ]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        store.correlations.push(Correlation::new(
            ResourceKey::jira("SAM-123").unwrap(),
            ResourceKey::gitlab_mr("group/project", 42).unwrap(),
        ));
        let mut shell = FakeShell::with_outcomes([success("prepared"), success("notified")]);
        let mut execution =
            FakeExecution::with_outcomes([Ok(harness_outcome(Some("implemented")))]);
        let clock = FakeClock::advancing(100, 7);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 107,
                summary: Some("implemented".to_owned()),
            }
        );
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));
        assert_eq!(
            transitions(&store),
            vec![
                RunState::Active {
                    phase: ActivePhase::HookBefore
                },
                RunState::Active {
                    phase: ActivePhase::Executing
                },
                RunState::Active {
                    phase: ActivePhase::HookAfter
                },
                RunState::Succeeded {
                    ended_at: 107,
                    summary: Some("implemented".to_owned()),
                },
            ]
        );

        let prompt = &execution.prompts[0];
        assert!(prompt.contains("ruche-bot"), "persona missing: {prompt}");
        assert!(
            prompt.contains("jira:SAM-123"),
            "event.key missing: {prompt}"
        );
        assert!(
            prompt.contains("Fix login [SAM-123]"),
            "title missing: {prompt}"
        );
        assert!(
            prompt.contains("ci_failed, assigned"),
            "reasons missing: {prompt}"
        );
        assert!(
            prompt.contains("## Resource"),
            "hydration missing: {prompt}"
        );
        assert!(
            prompt.contains("## Correlations"),
            "correlations missing: {prompt}"
        );
        assert!(
            prompt.contains("- jira:SAM-123 -> gitlab:mr:group/project!42"),
            "correlation line missing: {prompt}"
        );
        assert!(
            prompt.contains("- backend: /srv/backend — The backend service"),
            "repositories missing: {prompt}"
        );

        assert_eq!(
            shell.templates,
            vec![Some("$RUCHE_WORKSPACE/implement".to_owned())]
        );
        assert_eq!(execution.timeouts, vec![3_600]);
        assert_eq!(execution.envs[0]["RUCHE_RUN_ID"], "run-1");
        assert_eq!(execution.envs[0]["RUCHE_PLAYBOOK"], "implement");
        assert_eq!(execution.envs[0]["RUCHE_RESOURCE_KEY"], "jira:SAM-123");
        assert_eq!(execution.envs[0]["RUCHE_ATTEMPT"], "1");
        assert_eq!(execution.envs[0]["RUCHE_URL"], "http://127.0.0.1:7420");
        assert_eq!(execution.envs[0]["EVENT_KEY"], "SAM-123");

        assert_eq!(shell.scripts, vec!["./before.sh", "./after_success.sh"]);
        let workspace = workspace_text();
        assert!(shell.workspaces.iter().all(|actual| actual == &workspace));
        assert_eq!(execution.workspaces, vec![workspace]);
        assert_eq!(shell.timeouts, vec![30, 30]);

        let stored = store.runs.first().expect("the run must be persisted");
        assert_eq!(stored.state(), run.state());
        assert_eq!(stored.harness_session_id(), Some("session-1"));
        assert_eq!(stored.tokens(), Some(1_500));
        assert_eq!(stored.cost(), Some(0.25));
        assert_eq!(store.audits.len(), 1);
        assert_eq!(
            store.audits[0].decision,
            TriggerDecision::Fire { attempt: 1 }
        );
    }

    #[test]
    fn session_reuse_is_opt_in_and_never_resumes_by_default() {
        let playbook = opencode_playbook(&[]);
        let candidate = candidate("fp-2");
        let mut store = FakeStore::default();
        store
            .save_run(&succeeded_run(
                "prior",
                "implement",
                candidate.resource_key.clone(),
                "fp-1",
                Some("ses-prev"),
                10,
            ))
            .unwrap();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(Some("done")))]);
        let clock = FakeClock::advancing(100, 5);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(execution.resume_session_ids, vec![None]);
    }

    #[test]
    fn session_reuse_starts_fresh_then_resumes_the_previous_session() {
        let playbook = session_reuse_playbook();
        let first = candidate("fp-1");
        let second = candidate("fp-2");
        let mut store = FakeStore::default();
        // Same resource, different Playbook: its session must not leak in.
        store
            .save_run(&succeeded_run(
                "other-playbook",
                "other",
                first.resource_key.clone(),
                "fp-other",
                Some("ses-other"),
                10,
            ))
            .unwrap();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([
            Ok(harness_outcome(Some("first"))),
            Ok(harness_outcome(Some("second"))),
        ]);
        let clock = FakeClock::advancing(100, 5);

        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &first, "run-1"),
        )
        .unwrap();
        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &second, "run-2"),
        )
        .unwrap();

        assert_eq!(
            execution.resume_session_ids,
            vec![None, Some("session-1".to_owned())]
        );
    }

    #[test]
    fn a_manual_run_with_session_reuse_passes_the_previous_session() {
        let playbook = session_reuse_playbook();
        let resource = ResourceKey::jira("SAM-123").unwrap();
        let run_id = RunId::new("manual-2").unwrap();
        let candidate = manual_candidate(&playbook, resource.clone(), &run_id);
        let mut store = FakeStore::default();
        store
            .save_run(&succeeded_run(
                "prior",
                "implement",
                resource,
                "fp-1",
                Some("ses-prev"),
                10,
            ))
            .unwrap();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(Some("done")))]);
        let clock = FakeClock::advancing(200, 5);
        let cancel = CancellationToken::new();
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: run_id.clone(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        let prepared = prepare_manual_run(&mut store, &clock, &request).unwrap();
        let outcome = execute_prepared_run(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request,
            prepared,
        )
        .unwrap();

        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(
            execution.resume_session_ids,
            vec![Some("ses-prev".to_owned())]
        );
    }

    #[test]
    fn resume_session_lookup_skips_missing_sessions_and_other_resources() {
        let playbook = session_reuse_playbook();
        let resource = ResourceKey::jira("SAM-123").unwrap();
        let other = ResourceKey::jira("SAM-999").unwrap();
        let history = [
            succeeded_run(
                "with-session",
                "implement",
                resource.clone(),
                "fp-1",
                Some("ses-old"),
                10,
            ),
            succeeded_run(
                "without-session",
                "implement",
                resource.clone(),
                "fp-2",
                None,
                20,
            ),
            succeeded_run(
                "other-resource",
                "implement",
                other,
                "fp-3",
                Some("ses-wrong"),
                30,
            ),
        ];

        assert_eq!(
            resume_session_id(&playbook, &resource, &history).as_deref(),
            Some("ses-old")
        );
    }

    #[test]
    fn opencode_execution_failures_and_timeouts_keep_usage() {
        let cases = [
            (
                "failed execution",
                ExecutionStatus::Failed("boom".to_owned()),
                5,
                RunState::Failed {
                    ended_at: 105,
                    phase: FailurePhase::Runner,
                    error: "boom".to_owned(),
                },
            ),
            (
                "timed out execution",
                ExecutionStatus::TimedOut,
                6,
                RunState::TimedOut {
                    ended_at: 106,
                    phase: FailurePhase::Runner,
                },
            ),
        ];

        for (name, status, clock_step, expected) in cases {
            let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
            let candidate = candidate("fp-1");
            let mut store = FakeStore::default();
            let mut shell = FakeShell::with_outcomes([success("reported")]);
            let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome_with(status))]);
            let clock = FakeClock::advancing(100, clock_step);

            let outcome = evaluate_and_run_playbook(
                &mut store,
                &mut shell,
                &mut execution,
                &clock,
                &request(&playbook, &candidate, "run-1"),
            )
            .unwrap();

            let CycleOutcome::Finished(run) = outcome else {
                panic!("expected a finished run for {name}, got {outcome:?}");
            };
            assert_eq!(run.state(), &expected, "case: {name}");
            assert_eq!(run.harness_session_id(), Some("session-1"));
            assert_eq!(run.tokens(), Some(1_500), "case: {name}");
            assert_eq!(run.cost(), Some(0.25), "case: {name}");
            assert_eq!(shell.scripts, vec!["./after_failure.sh"]);

            let stored = store.runs.first().expect("the run must be persisted");
            assert_eq!(stored.state(), run.state(), "case: {name}");
            assert_eq!(stored.tokens(), Some(1_500), "case: {name}");
            assert_eq!(stored.cost(), Some(0.25), "case: {name}");
        }
    }

    #[test]
    fn a_transport_failure_fails_the_run_with_the_handle_session() {
        let playbook = opencode_playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution =
            FakeExecution::with_outcomes([Err(ExecutionError::Transport("pipe broke".to_owned()))]);
        let clock = FakeClock::advancing(100, 5);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert!(matches!(
            run.state(),
            RunState::Failed { error, .. } if error.contains("pipe broke")
        ));
        assert_eq!(run.harness_session_id(), Some("session-1"));
    }

    #[test]
    fn opencode_start_failures_and_timeouts_are_recorded() {
        let cases = [
            (
                ExecutionError::Start("no binary".to_owned()),
                RunState::Failed {
                    ended_at: 103,
                    phase: FailurePhase::Runner,
                    error: "the harness could not start: no binary".to_owned(),
                },
            ),
            (
                ExecutionError::TimedOut,
                RunState::TimedOut {
                    ended_at: 103,
                    phase: FailurePhase::Runner,
                },
            ),
        ];

        for (start_error, expected) in cases {
            let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
            let candidate = candidate("fp-1");
            let mut store = FakeStore::default();
            let mut shell = FakeShell::with_outcomes([success("reported")]);
            let mut execution = FakeExecution {
                start_error: Some(start_error),
                ..FakeExecution::default()
            };
            let clock = FakeClock::advancing(100, 3);

            let outcome = evaluate_and_run_playbook(
                &mut store,
                &mut shell,
                &mut execution,
                &clock,
                &request(&playbook, &candidate, "run-1"),
            )
            .unwrap();

            let CycleOutcome::Finished(run) = outcome else {
                panic!("expected a finished run, got {outcome:?}");
            };
            assert_eq!(run.state(), &expected);
            assert_eq!(run.harness_session_id(), None);
            assert_eq!(shell.scripts, vec!["./after_failure.sh"]);
            assert_eq!(store.runs.first().map(Run::state), Some(run.state()));
        }
    }

    #[test]
    fn a_successful_opencode_cycle_without_after_success_succeeds_directly() {
        let playbook = opencode_playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(Some("done")))]);
        let clock = FakeClock::advancing(100, 2);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 102,
                summary: Some("done".to_owned()),
            }
        );
        assert_eq!(
            transitions(&store),
            vec![
                RunState::Active {
                    phase: ActivePhase::Executing
                },
                RunState::Succeeded {
                    ended_at: 102,
                    summary: Some("done".to_owned()),
                },
            ]
        );
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));
        assert!(shell.scripts.is_empty());
    }

    #[test]
    fn opencode_after_success_failures_keep_the_session_and_usage() {
        let cases = [
            (
                failed(2, "notify failed"),
                7,
                RunState::CompletedWithHookError {
                    ended_at: 107,
                    summary: Some("implemented".to_owned()),
                    hook_error: "exited with code 2: notify failed".to_owned(),
                },
            ),
            (
                ShellOutcome::TimedOut,
                8,
                RunState::CompletedWithHookError {
                    ended_at: 108,
                    summary: Some("implemented".to_owned()),
                    hook_error: "the after_success hook timed out".to_owned(),
                },
            ),
        ];

        for (shell_outcome, clock_step, expected) in cases {
            let playbook = opencode_playbook(&[("after_success", "./after_success.sh")]);
            let candidate = candidate("fp-1");
            let mut store = FakeStore::default();
            let mut shell = FakeShell::with_outcomes([shell_outcome]);
            let mut execution =
                FakeExecution::with_outcomes([Ok(harness_outcome(Some("implemented")))]);
            let clock = FakeClock::advancing(100, clock_step);

            let outcome = evaluate_and_run_playbook(
                &mut store,
                &mut shell,
                &mut execution,
                &clock,
                &request(&playbook, &candidate, "run-1"),
            )
            .unwrap();

            let CycleOutcome::Finished(run) = outcome else {
                panic!("expected a finished run, got {outcome:?}");
            };
            assert_eq!(run.state(), &expected);
            assert_eq!(run.harness_session_id(), Some("session-1"));
            assert_eq!(run.tokens(), Some(1_500));
            assert_eq!(run.cost(), Some(0.25));

            let stored = store.runs.first().expect("the run must be persisted");
            assert_eq!(stored.state(), run.state());
            assert_eq!(stored.harness_session_id(), Some("session-1"));
            assert_eq!(stored.tokens(), Some(1_500));
            assert_eq!(stored.cost(), Some(0.25));
        }
    }

    #[test]
    fn a_prompt_render_failure_fails_without_starting_the_harness() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let mut candidate = candidate("fp-1");
        candidate.payload.remove("title");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("reported")]);
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 3);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert!(matches!(
            run.state(),
            RunState::Failed {
                ended_at: 103,
                phase: FailurePhase::Runner,
                error,
            } if error.contains("event.title")
        ));
        assert_eq!(run.harness_session_id(), None);
        assert!(execution.prompts.is_empty());
        assert!(execution.workspaces.is_empty());
        assert_eq!(shell.scripts, vec!["./after_failure.sh"]);
    }

    #[test]
    fn a_human_cancelled_execution_records_cancelled_and_runs_no_after_failure() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution =
            FakeExecution::with_outcomes([Ok(harness_outcome_with(ExecutionStatus::Cancelled))]);
        let clock = FakeClock::advancing(100, 5);
        let cancel = CancellationToken::new();
        cancel.stop(StopReason::HumanCancel);
        let run_id = RunId::new("run-1").unwrap();
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id,
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &request)
                .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Cancelled { ended_at: 105 });
        assert_eq!(store.runs.first().map(Run::state), Some(run.state()));
        assert!(shell.scripts.is_empty());
    }

    #[test]
    fn a_human_cancelled_start_records_cancelled() {
        let playbook = opencode_playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::cancelled_at_start();
        let clock = FakeClock::advancing(100, 5);
        let cancel = CancellationToken::new();
        cancel.stop(StopReason::HumanCancel);
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &request)
                .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Cancelled { ended_at: 105 });
        assert!(!store.runs.iter().any(|run| run.state().is_active()));
    }

    #[test]
    fn a_human_cancelled_shell_run_is_not_started_and_skips_success_hook() {
        let playbook = playbook(&[("after_success", "./after_success.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done")]);
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 5);
        let cancel = CancellationToken::new();
        cancel.stop(StopReason::HumanCancel);
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &request)
                .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Cancelled { ended_at: 105 });
        assert!(
            shell.scripts.is_empty(),
            "a cancellation before the first step must not start the runner"
        );
        assert_eq!(store.runs.first().map(Run::state), Some(run.state()));
    }

    #[test]
    fn a_shell_step_that_returns_cancelled_skips_the_success_hook() {
        let playbook = playbook(&[("after_success", "./after_success.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let cancel = CancellationToken::new();
        let mut shell = FakeShell::with_outcomes([ShellOutcome::Cancelled]);
        shell.cancel_during_run = Some(cancel.clone());
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 5);
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &request)
                .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Cancelled { ended_at: 105 });
        assert_eq!(shell.scripts, vec![BODY]);
        assert_eq!(store.runs.first().map(Run::state), Some(run.state()));
    }

    #[test]
    fn a_cancellation_observed_after_a_succeeded_final_step_does_not_rewrite_it() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let cancel = CancellationToken::new();
        let mut shell = FakeShell::with_outcomes([success("done")]);
        shell.cancel_during_run = Some(cancel.clone());
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 5);
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &request)
                .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 105,
                summary: Some("done".to_owned()),
            }
        );
        assert_eq!(shell.scripts, vec![BODY]);
    }

    #[test]
    fn a_human_cancelled_fingerprint_is_not_retried() {
        let playbook = opencode_playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution =
            FakeExecution::with_outcomes([Ok(harness_outcome_with(ExecutionStatus::Cancelled))]);
        let clock = FakeClock::advancing(100, 5);
        let cancel = CancellationToken::new();
        cancel.stop(StopReason::HumanCancel);
        let first = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: RunId::new("run-1").unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };
        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &first)
                .unwrap();
        assert!(matches!(
            outcome,
            CycleOutcome::Finished(run) if matches!(run.state(), RunState::Cancelled { .. })
        ));
        assert!(
            execution.prompts.is_empty(),
            "a cancellation before the runner must not start the Harness"
        );

        let second = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: RunId::new("run-2").unwrap(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &CancellationToken::new(),
        };
        let outcome =
            evaluate_and_run_playbook(&mut store, &mut shell, &mut execution, &clock, &second)
                .unwrap();
        assert_eq!(outcome, CycleOutcome::Skipped(SkipReason::Cancelled));
        assert_eq!(
            execution.prompts.len(),
            0,
            "the cancelled fingerprint must not retry"
        );
        assert_eq!(store.runs.len(), 1);
        assert_eq!(store.audits.len(), 2);
        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Skip(SkipReason::Cancelled)
        );
    }

    #[test]
    fn a_manual_run_bypasses_the_trigger_policy_and_records_fire() {
        let playbook = playbook(&[]);
        let resource = ResourceKey::jira("SAM-123").unwrap();
        let run_id = RunId::new("manual-1").unwrap();
        let candidate = manual_candidate(&playbook, resource.clone(), &run_id);
        assert_eq!(
            candidate.payload.get("key").map(String::as_str),
            Some("SAM-123")
        );
        assert_eq!(
            manual_candidate(
                &playbook,
                ResourceKey::gitlab_mr("group/project", 42).unwrap(),
                &run_id
            )
            .payload
            .get("key")
            .map(String::as_str),
            Some("group/project!42")
        );
        assert_eq!(
            manual_candidate(&playbook, ResourceKey::cron("deploy").unwrap(), &run_id)
                .payload
                .get("key")
                .map(String::as_str),
            Some("cron:deploy")
        );
        assert_eq!(candidate.state_fingerprint.as_str().len(), 64);
        assert!(
            candidate
                .state_fingerprint
                .as_str()
                .chars()
                .all(|character| character.is_ascii_hexdigit())
        );
        assert_eq!(
            candidate,
            manual_candidate(&playbook, resource.clone(), &run_id)
        );
        assert_ne!(
            candidate.state_fingerprint,
            manual_candidate(
                &playbook,
                resource.clone(),
                &RunId::new("manual-2").unwrap()
            )
            .state_fingerprint
        );

        let mut store = FakeStore::default();
        // A prior success on the resource must not skip a manual trigger.
        let mut prior = started_run(ResourceKey::jira("SAM-123").unwrap(), StartPhase::Executing);
        prior.succeed(101, None).unwrap();
        store.save_run(&prior).unwrap();
        let mut shell = FakeShell::with_outcomes([success("manual done")]);
        let clock = FakeClock::advancing(200, 5);
        let cancel = CancellationToken::new();
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id: run_id.clone(),
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };
        let prepared = prepare_manual_run(&mut store, &clock, &request).unwrap();
        assert_eq!(prepared.run().id(), &run_id);
        assert!(matches!(
            prepared.run().state(),
            RunState::Active {
                phase: ActivePhase::Executing
            }
        ));
        let mut execution = FakeExecution::default();
        let outcome = execute_prepared_run(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request,
            prepared,
        )
        .unwrap();
        assert!(matches!(
            outcome,
            CycleOutcome::Finished(run)
                if matches!(run.state(), RunState::Succeeded { .. })
        ));
        assert_eq!(
            shell.envs[0].get("EVENT_KEY").map(String::as_str),
            Some("SAM-123")
        );
        let audit = store
            .audits
            .iter()
            .rev()
            .find(|audit| audit.run_id.as_ref() == Some(&run_id))
            .expect("manual audit");
        assert_eq!(audit.decision, TriggerDecision::Fire { attempt: 1 });
        assert_eq!(audit.resource_key, resource);
        assert_eq!(audit.state_fingerprint, candidate.state_fingerprint);
    }

    #[test]
    fn preparing_a_manual_run_refuses_a_busy_slot() {
        let playbook = playbook(&[]);
        let resource = ResourceKey::jira("SAM-9").unwrap();
        let run_id = RunId::new("manual-1").unwrap();
        let candidate = manual_candidate(&playbook, resource, &run_id);
        let mut store = FakeStore::default();
        store
            .save_run(&started_run(
                ResourceKey::jira("SAM-1").unwrap(),
                StartPhase::Executing,
            ))
            .unwrap();
        let clock = FakeClock::advancing(200, 5);
        let cancel = CancellationToken::new();
        let request = CycleRequest {
            playbook: &playbook,
            candidate: &candidate,
            config: cycle_config(),
            run_id,
            ruche_url: "http://127.0.0.1:7420",
            cancel: &cancel,
        };

        assert!(matches!(
            prepare_manual_run(&mut store, &clock, &request),
            Err(OrchestratorError::SlotBusy)
        ));
        assert_eq!(store.runs.len(), 1);
    }

    #[test]
    fn a_cancelled_execution_interrupts_the_run_without_after_failure() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution =
            FakeExecution::with_outcomes([Ok(harness_outcome_with(ExecutionStatus::Cancelled))]);
        let clock = FakeClock::advancing(100, 5);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Interrupted { ended_at: 105 });
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));
        assert!(shell.scripts.is_empty());
        assert_eq!(
            store.runs.first().map(Run::state),
            Some(&RunState::Interrupted { ended_at: 105 })
        );
        assert_eq!(store.runs.first().and_then(Run::tokens), Some(1_500));
        assert_eq!(store.runs.first().and_then(Run::cost), Some(0.25));
    }

    #[test]
    fn a_cancelled_start_interrupts_the_run_without_after_failure() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::cancelled_at_start();
        let clock = FakeClock::advancing(100, 5);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Interrupted { ended_at: 105 });
        assert_eq!(run.harness_session_id(), None);
        assert!(shell.scripts.is_empty());
        assert_eq!(
            store.runs.first().map(Run::state),
            Some(&RunState::Interrupted { ended_at: 105 })
        );
        assert!(!store.runs.iter().any(|run| run.state().is_active()));
    }

    #[test]
    fn a_cancelled_wait_interrupts_the_run_without_after_failure() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([Err(ExecutionError::Cancelled)]);
        let clock = FakeClock::advancing(100, 5);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(run.state(), &RunState::Interrupted { ended_at: 105 });
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert!(shell.scripts.is_empty());
        assert_eq!(
            store.runs.first().map(Run::state),
            Some(&RunState::Interrupted { ended_at: 105 })
        );
    }

    #[test]
    fn an_opencode_before_hook_and_the_harness_share_the_workspace() {
        let playbook = opencode_playbook(&[("before", "./before.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("prepared")]);
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(None))]);
        let clock = FakeClock::advancing(100, 1);

        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        assert_eq!(shell.workspaces, vec![workspace_text()]);
        assert_eq!(execution.workspaces, vec![workspace_text()]);
        assert_eq!(
            transitions(&store),
            vec![
                RunState::Active {
                    phase: ActivePhase::HookBefore
                },
                RunState::Active {
                    phase: ActivePhase::Executing
                },
                RunState::Succeeded {
                    ended_at: 101,
                    summary: None,
                },
            ]
        );
    }

    #[test]
    fn the_generalized_use_case_still_drives_a_shell_playbook() {
        let playbook = playbook(&[("before", "./before.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("prepared"), success("deployed")]);
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 3);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 103,
                summary: Some("deployed".to_owned()),
            }
        );
        assert_eq!(shell.scripts, vec!["./before.sh", BODY]);
        assert_eq!(shell.timeouts, vec![30, 30]);
        assert!(execution.prompts.is_empty());
    }

    #[test]
    fn shell_and_opencode_share_the_same_lifecycle() {
        let hooks = [
            ("before", "./before.sh"),
            ("after_success", "./after_success.sh"),
        ];

        let shell_playbook = playbook(&hooks);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([
            success("prepared"),
            success("deployed"),
            success("notified"),
        ]);
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 7);

        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&shell_playbook, &candidate, "run-1"),
        )
        .unwrap();

        let shell_transitions = transitions(&store);
        let shell_calls = shell.calls.clone();
        assert!(execution.prompts.is_empty());

        let opencode = opencode_playbook(&hooks);
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("prepared"), success("notified")]);
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(Some("deployed")))]);
        let clock = FakeClock::advancing(100, 7);

        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&opencode, &candidate, "run-1"),
        )
        .unwrap();

        let expected = vec![
            RunState::Active {
                phase: ActivePhase::HookBefore,
            },
            RunState::Active {
                phase: ActivePhase::Executing,
            },
            RunState::Active {
                phase: ActivePhase::HookAfter,
            },
            RunState::Succeeded {
                ended_at: 107,
                summary: Some("deployed".to_owned()),
            },
        ];
        assert_eq!(transitions(&store), shell_transitions);
        assert_eq!(shell_transitions, expected);

        // One prepare, before the `before` hook, for both runners; the shell
        // body is the only step the runners do not share.
        let prepare = format!("prepare:{}", workspace_text());
        assert_eq!(
            shell_calls.first().map(String::as_str),
            Some(prepare.as_str())
        );
        assert_eq!(
            shell_calls,
            vec![
                prepare.clone(),
                "run:./before.sh".to_owned(),
                format!("run:{BODY}"),
                "run:./after_success.sh".to_owned(),
            ]
        );
        assert_eq!(
            shell.calls,
            vec![
                prepare,
                "run:./before.sh".to_owned(),
                "run:./after_success.sh".to_owned(),
            ]
        );
    }

    #[test]
    fn a_workspace_preparation_failure_ends_the_run_for_both_runners() {
        let hooks = [
            ("before", "./before.sh"),
            ("after_failure", "./after_failure.sh"),
        ];
        let candidate = candidate("fp-1");

        for runner in [RunnerKind::Shell, RunnerKind::Opencode] {
            let playbook = match runner {
                RunnerKind::Shell => playbook(&hooks),
                RunnerKind::Opencode => opencode_playbook(&hooks),
            };
            let mut store = FakeStore::default();
            let mut shell = FakeShell::unprepared(workspace_path(), "missing template");
            let mut execution = FakeExecution::default();
            let clock = FakeClock::advancing(100, 3);

            let outcome = evaluate_and_run_playbook(
                &mut store,
                &mut shell,
                &mut execution,
                &clock,
                &request(&playbook, &candidate, "run-1"),
            )
            .unwrap();

            let CycleOutcome::Finished(run) = outcome else {
                panic!("expected a finished run for {runner:?}, got {outcome:?}");
            };
            assert!(matches!(
                run.state(),
                RunState::Failed {
                    phase: FailurePhase::HookBefore,
                    error,
                    ..
                } if error.contains("missing template")
            ));
            assert_eq!(shell.scripts, vec!["./after_failure.sh"]);
            assert!(execution.prompts.is_empty());
            assert!(execution.workspaces.is_empty());
            assert!(
                store
                    .runs
                    .first()
                    .is_some_and(|stored| !stored.state().is_active())
            );
        }
    }

    #[test]
    fn a_prepare_failure_follows_the_runs_active_phase() {
        let playbook = playbook(&[("before", "./before.sh")]);
        let candidate = candidate("fp-1");
        let request = request(&playbook, &candidate, "run-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();
        let clock = FakeClock::starting_at(100);
        let env = BTreeMap::new();
        let workspace = shell.workspace(&request.run_id);
        let target = Target {
            run_id: &request.run_id,
            workspace: &workspace,
            interpreter: "sh",
            env: &env,
            env_passthrough: &[],
            timeout: DurationSpec::from_secs(30),
            cancel: request.cancel,
        };
        let mut context = RunContext {
            store: &mut store,
            shell: &mut shell,
            clock: &clock,
            request: &request,
            target,
        };
        let error = || WorkspaceError::Prepare {
            workspace: workspace_path(),
            reason: "missing template".to_owned(),
        };

        // A Playbook with a `before` hook, but a Run already executing: the
        // failure follows the Run, so the transition cannot be a PhaseMismatch.
        let phases = [
            (StartPhase::Executing, FailurePhase::Runner),
            (StartPhase::HookBefore, FailurePhase::HookBefore),
        ];
        for (start, expected) in phases {
            let mut run = started_run(candidate.resource_key.clone(), start);
            let outcome = end_unprepared(&mut context, &mut run, error()).unwrap();
            assert!(matches!(
                outcome,
                CycleOutcome::Finished(run)
                    if matches!(
                        run.state(),
                        RunState::Failed { phase, .. } if *phase == expected
                    )
            ));
            assert!(
                context
                    .store
                    .runs
                    .first()
                    .is_some_and(|stored| !stored.state().is_active())
            );
        }
    }

    #[test]
    fn opencode_hooks_keep_the_shell_timeout_whatever_the_harness_budget() {
        let playbook = opencode_playbook_with(
            &[
                ("before", "./before.sh"),
                ("after_success", "./after_success.sh"),
            ],
            Some("2h"),
        );
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("prepared"), success("notified")]);
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(None))]);
        let clock = FakeClock::advancing(100, 2);

        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        assert_eq!(execution.timeouts, vec![7_200]);
        assert_eq!(shell.timeouts, vec![30, 30]);
    }

    #[test]
    fn hydration_spans_playbooks_without_skewing_the_decision() {
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        store
            .save_run(
                &Run::restore(
                    RunSpec {
                        id: RunId::new("run-review").unwrap(),
                        playbook: "review-ticket",
                        runner_kind: RunnerKind::Opencode,
                        harness_session_id: Some("ses-old"),
                        resource_key: candidate.resource_key.clone(),
                        // Same fingerprint as the Candidate: a resource-wide
                        // decision would skip as AlreadySucceeded, so this
                        // proves `decide` stays scoped to `implement`.
                        state_fingerprint: candidate.state_fingerprint.clone(),
                        started_at: 10,
                        tokens: None,
                        cost: None,
                    },
                    RunState::Succeeded {
                        ended_at: 20,
                        summary: Some("reviewed".to_owned()),
                    },
                )
                .unwrap(),
            )
            .unwrap();

        let playbook = opencode_playbook(&[]);
        let mut shell = FakeShell::default();
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome(None))]);
        let clock = FakeClock::advancing(100, 2);

        evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let prompt = &execution.prompts[0];
        assert!(
            prompt.contains(
                "- run-review (review-ticket): succeeded, started 10, ended 20, summary: reviewed"
            ),
            "cross-playbook Run missing: {prompt}"
        );
        assert!(
            !prompt.contains("- run-1 (implement)"),
            "the starting Run must not list itself: {prompt}"
        );
        // The other Run already succeeded on the same fingerprint, yet the
        // decision counts only `implement` Runs, so the Attempt is fresh.
        assert_eq!(
            store.audits[0].decision,
            TriggerDecision::Fire { attempt: 1 }
        );
    }

    #[test]
    fn payload_key_prefers_the_source_payload_and_falls_back_to_the_resource_key() {
        let playbook = opencode_playbook(&[]);
        let with_key = candidate("fp-1");

        let prompt = render_agent_prompt(&playbook, &with_key, cycle_config(), &[], &[]).unwrap();
        assert!(
            prompt.contains("SAM-123 Fix login [SAM-123]"),
            "the payload key must win: {prompt}"
        );
        assert!(
            !prompt.contains("jira:SAM-123 Fix login [SAM-123]"),
            "the canonical key must not replace the payload key: {prompt}"
        );

        let mut without_key = candidate("fp-1");
        without_key.payload.remove("key");
        let prompt =
            render_agent_prompt(&playbook, &without_key, cycle_config(), &[], &[]).unwrap();
        assert!(
            prompt.contains("jira:SAM-123 Fix login [SAM-123]"),
            "the canonical key must be the fallback: {prompt}"
        );

        let mut blank_key = candidate("fp-1");
        blank_key.payload.insert("key".to_owned(), "   ".to_owned());
        let prompt = render_agent_prompt(&playbook, &blank_key, cycle_config(), &[], &[]).unwrap();
        assert!(
            prompt.contains("jira:SAM-123 Fix login [SAM-123]"),
            "a blank payload key must fall back: {prompt}"
        );
    }

    #[test]
    fn candidate_key_variable_matches_the_prompt_key() {
        let with_key = candidate("fp-1");
        let run = started_run(with_key.resource_key.clone(), StartPhase::Executing);
        let env = environment(&run, 1, &with_key, "http://127.0.0.1:7420");
        assert_eq!(env["EVENT_KEY"], "SAM-123");

        let mut blank_key = candidate("fp-1");
        blank_key
            .payload
            .insert("key".to_owned(), "  \n ".to_owned());
        let env = environment(&run, 1, &blank_key, "http://127.0.0.1:7420");
        assert_eq!(
            env["EVENT_KEY"], "jira:SAM-123",
            "a blank payload key must fall back to the ResourceKey"
        );
    }

    #[test]
    fn a_cron_candidate_uses_its_resource_key_as_the_candidate_key() {
        let mut payload = BTreeMap::new();
        payload.insert("title".to_owned(), "Nightly maintenance".to_owned());
        let candidate = Candidate::new(
            ResourceKey::cron("deploy").unwrap(),
            StateFingerprint::new("fp-1").unwrap(),
            vec!["scheduled".to_owned()],
            payload,
            String::new(),
        );
        let run = started_run(candidate.resource_key.clone(), StartPhase::Executing);

        let env = environment(&run, 1, &candidate, "http://127.0.0.1:7420");
        assert_eq!(env["EVENT_KEY"], "cron:deploy");

        let prompt = render_agent_prompt(
            &opencode_playbook(&[]),
            &candidate,
            cycle_config(),
            &[],
            &[],
        )
        .unwrap();
        assert!(
            prompt.contains("cron:deploy Nightly maintenance"),
            "the prompt must use the same key: {prompt}"
        );
    }

    #[test]
    fn an_invalid_harness_cost_never_leaves_the_run_active() {
        for status in [
            ExecutionStatus::Failed("boom".to_owned()),
            ExecutionStatus::TimedOut,
            ExecutionStatus::Cancelled,
        ] {
            let playbook = opencode_playbook(&[]);
            let candidate = candidate("fp-1");
            let mut store = FakeStore::default();
            let mut shell = FakeShell::default();
            let mut execution = FakeExecution::with_outcomes([Ok(ExecutionOutcome {
                harness_session_id: "session-1".to_owned(),
                status: status.clone(),
                summary: None,
                tokens: Some(1_500),
                cost: Some(f64::NAN),
            })]);
            let clock = FakeClock::advancing(100, 5);

            let outcome = evaluate_and_run_playbook(
                &mut store,
                &mut shell,
                &mut execution,
                &clock,
                &request(&playbook, &candidate, "run-1"),
            )
            .unwrap();

            let CycleOutcome::Finished(run) = outcome else {
                panic!("expected a finished run, got {outcome:?}");
            };
            assert!(
                run.state().is_terminal(),
                "an invalid cost must not keep the run active: {status:?}"
            );
            assert_eq!(run.tokens(), Some(1_500));
            assert_eq!(run.cost(), None);

            let stored = store.runs.first().expect("the run must be persisted");
            assert!(stored.state().is_terminal());
            assert_eq!(stored.tokens(), Some(1_500));
            assert_eq!(stored.cost(), None);
        }
    }

    #[test]
    fn the_last_non_empty_stdout_line_becomes_the_summary() {
        assert_eq!(
            summary_of("first\nsecond\n\n  \n"),
            Some("second".to_owned())
        );
        assert_eq!(summary_of("   \n\n"), None);
        assert_eq!(
            summary_of(&"x".repeat(300)).map(|line| line.len()),
            Some(200)
        );
    }

    #[test]
    fn exit_messages_name_the_status_and_stderr() {
        assert_eq!(
            exit_message(Some(3), " boom \n"),
            "exited with code 3: boom"
        );
        assert_eq!(exit_message(Some(3), "  "), "exited with code 3");
        assert_eq!(exit_message(None, ""), "was terminated by a signal");
    }
}

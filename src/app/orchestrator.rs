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
    ShellCommand, ShellOutcome, ShellPort, StoreError, StorePort, Workspace, WorkspaceError,
    WorkspacePort,
};
use crate::domain::{
    ActivePhase, Candidate, CandidateVars, Config, DurationSpec, FailurePhase, Playbook, Run,
    RunError, RunId, RunSpec, RunnerKind, SkipReason, StartPhase, TemplateVars, TriggerAudit,
    TriggerDecision, TriggerPolicy, decide, render,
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
    let (mut run, env, related) = match prepare(store, clock, request)? {
        Preparation::Skipped(reason) => return Ok(CycleOutcome::Skipped(reason)),
        Preparation::Started { run, env, related } => (*run, env, related),
    };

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
        timeout,
    };

    if let Err(error) = shell.prepare(&workspace, request.playbook.workspace_template()) {
        return end_unprepared(store, shell, clock, &mut run, request, &target, error);
    }

    if let Some(script) = request.playbook.hooks().before() {
        match shell.run(target.command(script)) {
            Ok(ShellOutcome::Success { .. }) => {
                run.enter_executing()?;
                store.save_run(&run)?;
            }
            Ok(ShellOutcome::Failed { exit_code, stderr }) => {
                return end_failed(
                    store,
                    shell,
                    clock,
                    &mut run,
                    request,
                    &target,
                    Failure {
                        phase: FailurePhase::HookBefore,
                        error: exit_message(exit_code, &stderr),
                    },
                );
            }
            Ok(ShellOutcome::TimedOut) => {
                return end_timed_out(
                    store,
                    shell,
                    clock,
                    &mut run,
                    request,
                    &target,
                    FailurePhase::HookBefore,
                );
            }
            Err(error) => {
                return end_failed(
                    store,
                    shell,
                    clock,
                    &mut run,
                    request,
                    &target,
                    Failure {
                        phase: FailurePhase::HookBefore,
                        error: error.to_string(),
                    },
                );
            }
        }
    }

    // Only the executing step knows the Runner.
    match request.playbook.runner() {
        RunnerKind::Shell => match shell.run(target.command(request.playbook.body())) {
            Ok(ShellOutcome::Success { stdout }) => {
                let summary = summary_of(&stdout);
                complete_success(store, shell, clock, &mut run, request, &target, summary)
            }
            Ok(ShellOutcome::Failed { exit_code, stderr }) => end_failed(
                store,
                shell,
                clock,
                &mut run,
                request,
                &target,
                Failure {
                    phase: FailurePhase::Runner,
                    error: exit_message(exit_code, &stderr),
                },
            ),
            Ok(ShellOutcome::TimedOut) => end_timed_out(
                store,
                shell,
                clock,
                &mut run,
                request,
                &target,
                FailurePhase::Runner,
            ),
            Err(error) => end_failed(
                store,
                shell,
                clock,
                &mut run,
                request,
                &target,
                Failure {
                    phase: FailurePhase::Runner,
                    error: error.to_string(),
                },
            ),
        },
        RunnerKind::Opencode => run_harness(
            store,
            shell,
            execution,
            clock,
            request,
            HarnessStep {
                run: &mut run,
                related: &related,
                target: &target,
            },
        ),
    }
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
    let decision = decide(request.candidate, policy, now, has_active_run, &history);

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
    })
}

/// The Run being executed and the per-Run inputs the Harness step needs.
struct HarnessStep<'a> {
    /// The active Run to drive to a terminal state.
    run: &'a mut Run,
    /// Every past Run of the resource, across Playbooks.
    related: &'a [Run],
    /// The shared shell target: Workspace, interpreter, environment, timeout.
    target: &'a Target<'a>,
}

/// Execute an `opencode` Playbook through the Harness.
///
/// Reached once the shared lifecycle has prepared the Workspace, run the
/// `before` hook and moved the Run to `executing`. Every path ends the Run and
/// saves it, including an invalid usage report, so a Run is never left `Active`
/// in the store.
fn run_harness<S, H, E, C>(
    store: &mut S,
    shell: &mut H,
    execution: &mut E,
    clock: &C,
    request: &CycleRequest<'_>,
    step: HarnessStep<'_>,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    E: ExecutionPort,
    C: Clock,
{
    let HarnessStep {
        run,
        related,
        target,
    } = step;
    let correlations = store.list_correlations(&request.candidate.resource_key)?;
    let prompt = match render_prompt(request, related, &correlations) {
        Ok(prompt) => prompt,
        Err(error) => {
            return end_failed(
                store,
                shell,
                clock,
                run,
                request,
                target,
                Failure {
                    phase: FailurePhase::Runner,
                    error: error.to_string(),
                },
            );
        }
    };

    let timeout = request
        .playbook
        .timeout()
        .unwrap_or(request.config.limits().default_timeout_opencode());
    let handle = match execution.start(ExecutionRequest {
        run: &request.run_id,
        workspace: target.workspace,
        prompt: &prompt,
        env: target.env,
        timeout,
        cancel: request.cancel,
    }) {
        Ok(handle) => handle,
        Err(ExecutionError::TimedOut) => {
            return end_timed_out(
                store,
                shell,
                clock,
                run,
                request,
                target,
                FailurePhase::Runner,
            );
        }
        Err(ExecutionError::Cancelled) => return end_interrupted(store, clock, run),
        Err(error) => {
            return end_failed(
                store,
                shell,
                clock,
                run,
                request,
                target,
                Failure {
                    phase: FailurePhase::Runner,
                    error: error.to_string(),
                },
            );
        }
    };

    // Persist the session before blocking, so an interruption can resume it.
    run.record_harness_session_id(handle.harness_session_id())?;
    store.save_run(run)?;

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
                ExecutionStatus::Succeeded => {
                    complete_success(store, shell, clock, run, request, target, outcome.summary)
                }
                ExecutionStatus::Failed(error) => end_failed(
                    store,
                    shell,
                    clock,
                    run,
                    request,
                    target,
                    Failure {
                        phase: FailurePhase::Runner,
                        error,
                    },
                ),
                ExecutionStatus::TimedOut => end_timed_out(
                    store,
                    shell,
                    clock,
                    run,
                    request,
                    target,
                    FailurePhase::Runner,
                ),
                ExecutionStatus::Cancelled => end_interrupted(store, clock, run),
            }
        }
        Err(ExecutionError::Cancelled) => end_interrupted(store, clock, run),
        Err(error) => end_failed(
            store,
            shell,
            clock,
            run,
            request,
            target,
            Failure {
                phase: FailurePhase::Runner,
                error: error.to_string(),
            },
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
    store: &mut S,
    shell: &mut H,
    clock: &C,
    run: &mut Run,
    request: &CycleRequest<'_>,
    target: &Target<'_>,
    summary: Option<String>,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    C: Clock,
{
    if let Some(script) = request.playbook.hooks().after_success() {
        run.enter_hook_after()?;
        store.save_run(run)?;
        match shell.run(target.command(script)) {
            Ok(ShellOutcome::Success { .. }) => run.succeed(clock.now_secs(), summary)?,
            Ok(ShellOutcome::Failed { exit_code, stderr }) => {
                run.complete_with_hook_error(
                    clock.now_secs(),
                    summary,
                    exit_message(exit_code, &stderr),
                )?;
            }
            Ok(ShellOutcome::TimedOut) => run.complete_with_hook_error(
                clock.now_secs(),
                summary,
                "the after_success hook timed out".to_owned(),
            )?,
            Err(error) => {
                run.complete_with_hook_error(clock.now_secs(), summary, error.to_string())?;
            }
        }
    } else {
        run.succeed(clock.now_secs(), summary)?;
    }
    store.save_run(run)?;
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

/// A terminal failure to record: where it happened and what went wrong.
struct Failure {
    phase: FailurePhase,
    error: String,
}

/// A command template: everything but the script, which varies per step.
struct Target<'a> {
    run_id: &'a RunId,
    workspace: &'a Workspace,
    interpreter: &'a str,
    env: &'a BTreeMap<String, String>,
    timeout: DurationSpec,
}

impl Target<'_> {
    fn command<'b>(&'b self, script: &'b str) -> ShellCommand<'b> {
        ShellCommand {
            run: self.run_id,
            workspace: self.workspace,
            interpreter: self.interpreter,
            script,
            env: self.env,
            timeout: self.timeout,
        }
    }
}

fn end_failed<S, H, C>(
    store: &mut S,
    shell: &mut H,
    clock: &C,
    run: &mut Run,
    request: &CycleRequest<'_>,
    target: &Target<'_>,
    failure: Failure,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    C: Clock,
{
    run.fail(clock.now_secs(), failure.phase, failure.error)?;
    store.save_run(run)?;
    run_after_failure(shell, request.playbook, target);
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

fn end_timed_out<S, H, C>(
    store: &mut S,
    shell: &mut H,
    clock: &C,
    run: &mut Run,
    request: &CycleRequest<'_>,
    target: &Target<'_>,
    phase: FailurePhase,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
    C: Clock,
{
    run.timeout(clock.now_secs(), phase)?;
    store.save_run(run)?;
    run_after_failure(shell, request.playbook, target);
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

/// End a Run whose Harness was stopped by Daemon shutdown.
///
/// This is an interruption, not a human cancellation: the state records that
/// the Daemon went away while the Run was active, so the same
/// StateFingerprint may be retried and the interrupted Run consumes neither an
/// Attempt nor Run budget. A deliberate human cancellation would use
/// [`Run::cancel`] instead.
fn end_interrupted<S, C>(
    store: &mut S,
    clock: &C,
    run: &mut Run,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    C: Clock,
{
    run.interrupt(clock.now_secs())?;
    store.save_run(run)?;
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

/// Fail a Run whose Workspace could not be prepared.
///
/// The failure phase follows the Run's active phase, so the transition can
/// never be refused as a phase mismatch and the Run can never stay `Active` in
/// the store.
fn end_unprepared<S, H, C>(
    store: &mut S,
    shell: &mut H,
    clock: &C,
    run: &mut Run,
    request: &CycleRequest<'_>,
    target: &Target<'_>,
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
    end_failed(
        store,
        shell,
        clock,
        run,
        request,
        target,
        Failure {
            phase,
            error: error.to_string(),
        },
    )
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
fn run_after_failure<H: ShellPort>(shell: &mut H, playbook: &Playbook, target: &Target<'_>) {
    if let Some(script) = playbook.hooks().after_failure() {
        let _ = shell.run(target.command(script));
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
        workspaces: Vec<String>,
        templates: Vec<Option<String>>,
        timeouts: Vec<u64>,
        spawn_error: Option<ShellError>,
        prepare_error: Option<WorkspaceError>,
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
            self.workspaces.push(command.workspace.to_string());
            self.timeouts.push(command.timeout.as_secs());
            if let Some(error) = &self.spawn_error {
                return Err(error.clone());
            }
            Ok(self.outcomes.pop_front().unwrap_or(ShellOutcome::Success {
                stdout: String::new(),
            }))
        }
    }

    #[derive(Default)]
    struct FakeExecution {
        outcomes: VecDeque<Result<ExecutionOutcome, ExecutionError>>,
        start_error: Option<ExecutionError>,
        prompts: Vec<String>,
        envs: Vec<BTreeMap<String, String>>,
        workspaces: Vec<String>,
        timeouts: Vec<u64>,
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

        fn failing_to_start(error: &str) -> Self {
            Self {
                start_error: Some(ExecutionError::Start(error.to_owned())),
                ..Self::default()
            }
        }

        fn timing_out_at_start() -> Self {
            Self {
                start_error: Some(ExecutionError::TimedOut),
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
            self.workspaces.push(request.workspace.to_string());
            self.timeouts.push(request.timeout.as_secs());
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
    fn a_failed_before_hook_fails_in_hook_before_and_runs_after_failure() {
        let playbook = playbook(&[
            ("before", "./before.sh"),
            ("after_failure", "./after_failure.sh"),
        ]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell =
            FakeShell::with_outcomes([failed(7, "missing command"), success("reported")]);
        let clock = FakeClock::advancing(100, 3);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::Failed {
                ended_at: 103,
                phase: FailurePhase::HookBefore,
                error: "exited with code 7: missing command".to_owned(),
            }
        );
        assert_eq!(shell.scripts, vec!["./before.sh", "./after_failure.sh"]);
        assert_eq!(store.history.last(), Some(run.state()));
        assert_eq!(
            store.audits[0].run_id.as_ref().map(RunId::as_str),
            Some("run-1")
        );
    }

    #[test]
    fn a_timed_out_before_hook_times_out_in_hook_before() {
        let playbook = playbook(&[
            ("before", "./before.sh"),
            ("after_failure", "./after_failure.sh"),
        ]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([ShellOutcome::TimedOut, success("reported")]);
        let clock = FakeClock::advancing(100, 4);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::TimedOut {
                ended_at: 104,
                phase: FailurePhase::HookBefore,
            }
        );
        assert_eq!(shell.scripts, vec!["./before.sh", "./after_failure.sh"]);
    }

    #[test]
    fn a_failed_runner_fails_in_the_runner_phase() {
        let playbook = playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([failed(1, "deploy failed"), success("reported")]);
        let clock = FakeClock::advancing(100, 5);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::Failed {
                ended_at: 105,
                phase: FailurePhase::Runner,
                error: "exited with code 1: deploy failed".to_owned(),
            }
        );
        assert_eq!(shell.scripts, vec![BODY, "./after_failure.sh"]);
    }

    #[test]
    fn a_timed_out_runner_times_out_in_the_runner_phase() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([ShellOutcome::TimedOut]);
        let clock = FakeClock::advancing(100, 6);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::TimedOut {
                ended_at: 106,
                phase: FailurePhase::Runner,
            }
        );
        assert_eq!(shell.scripts, vec![BODY]);
    }

    #[test]
    fn a_failed_after_success_hook_completes_with_a_hook_error() {
        let playbook = playbook(&[("after_success", "./after_success.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("deployed"), failed(2, "notify failed")]);
        let clock = FakeClock::advancing(100, 7);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::CompletedWithHookError {
                ended_at: 107,
                summary: Some("deployed".to_owned()),
                hook_error: "exited with code 2: notify failed".to_owned(),
            }
        );
    }

    #[test]
    fn a_timed_out_after_success_hook_completes_with_a_hook_error() {
        let playbook = playbook(&[("after_success", "./after_success.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("deployed"), ShellOutcome::TimedOut]);
        let clock = FakeClock::advancing(100, 8);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(run.started_at(), 100);
        assert_eq!(
            run.state(),
            &RunState::CompletedWithHookError {
                ended_at: 108,
                summary: Some("deployed".to_owned()),
                hook_error: "the after_success hook timed out".to_owned(),
            }
        );
    }

    #[test]
    fn a_shell_spawn_error_fails_the_run() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::failing("permission denied");
        let clock = FakeClock::starting_at(100);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert!(matches!(
            run.state(),
            RunState::Failed {
                phase: FailurePhase::Runner,
                ..
            }
        ));
        assert!(matches!(
            run.state(),
            RunState::Failed { error, .. } if error.contains("permission denied")
        ));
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
    fn an_opencode_execution_failure_fails_in_the_runner_phase_and_keeps_usage() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("reported")]);
        let mut execution = FakeExecution::with_outcomes([Ok(harness_outcome_with(
            ExecutionStatus::Failed("boom".to_owned()),
        ))]);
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
        assert_eq!(
            run.state(),
            &RunState::Failed {
                ended_at: 105,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            }
        );
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));
        assert_eq!(shell.scripts, vec!["./after_failure.sh"]);

        let stored = store.runs.first().expect("the run must be persisted");
        assert_eq!(stored.state(), run.state());
        assert_eq!(stored.tokens(), Some(1_500));
        assert_eq!(stored.cost(), Some(0.25));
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
    fn an_opencode_execution_timeout_times_out_in_the_runner_phase_and_keeps_usage() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("reported")]);
        let mut execution =
            FakeExecution::with_outcomes([Ok(harness_outcome_with(ExecutionStatus::TimedOut))]);
        let clock = FakeClock::advancing(100, 6);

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
            &RunState::TimedOut {
                ended_at: 106,
                phase: FailurePhase::Runner,
            }
        );
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));
        assert_eq!(shell.scripts, vec!["./after_failure.sh"]);

        let stored = store.runs.first().expect("the run must be persisted");
        assert_eq!(stored.tokens(), Some(1_500));
        assert_eq!(stored.cost(), Some(0.25));
    }

    #[test]
    fn an_opencode_start_error_fails_in_the_runner_phase() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("reported")]);
        let mut execution = FakeExecution::failing_to_start("no binary");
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
            &RunState::Failed {
                ended_at: 103,
                phase: FailurePhase::Runner,
                error: "the harness could not start: no binary".to_owned(),
            }
        );
        assert_eq!(run.harness_session_id(), None);
        assert_eq!(shell.scripts, vec!["./after_failure.sh"]);
    }

    #[test]
    fn a_harness_start_timeout_times_out_in_the_runner_phase() {
        let playbook = opencode_playbook(&[("after_failure", "./after_failure.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("reported")]);
        let mut execution = FakeExecution::timing_out_at_start();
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
            &RunState::TimedOut {
                ended_at: 103,
                phase: FailurePhase::Runner,
            }
        );
        assert_eq!(run.harness_session_id(), None);
        assert_eq!(shell.scripts, vec!["./after_failure.sh"]);
        assert_eq!(
            store.runs.first().map(Run::state),
            Some(run.state()),
            "the timeout must be persisted"
        );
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
    fn a_failed_after_success_keeps_the_session_and_usage() {
        let playbook = opencode_playbook(&[("after_success", "./after_success.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([failed(2, "notify failed")]);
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
        assert_eq!(
            run.state(),
            &RunState::CompletedWithHookError {
                ended_at: 107,
                summary: Some("implemented".to_owned()),
                hook_error: "exited with code 2: notify failed".to_owned(),
            }
        );
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));

        let stored = store.runs.first().expect("the run must be persisted");
        assert_eq!(stored.state(), run.state());
        assert_eq!(stored.harness_session_id(), Some("session-1"));
        assert_eq!(stored.tokens(), Some(1_500));
        assert_eq!(stored.cost(), Some(0.25));
    }

    #[test]
    fn a_timed_out_after_success_keeps_the_session_and_usage() {
        let playbook = opencode_playbook(&[("after_success", "./after_success.sh")]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([ShellOutcome::TimedOut]);
        let mut execution =
            FakeExecution::with_outcomes([Ok(harness_outcome(Some("implemented")))]);
        let clock = FakeClock::advancing(100, 8);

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
            &RunState::CompletedWithHookError {
                ended_at: 108,
                summary: Some("implemented".to_owned()),
                hook_error: "the after_success hook timed out".to_owned(),
            }
        );
        assert_eq!(run.harness_session_id(), Some("session-1"));
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));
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

        let shell_playbook = playbook(&hooks);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::unprepared(workspace_path(), "missing template");
        let clock = FakeClock::advancing(100, 3);

        let outcome = run_shell(
            &mut store,
            &mut shell,
            &clock,
            &request(&shell_playbook, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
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
        assert!(
            store
                .runs
                .first()
                .is_some_and(|stored| !stored.state().is_active())
        );

        let opencode = opencode_playbook(&hooks);
        let mut store = FakeStore::default();
        let mut shell = FakeShell::unprepared(workspace_path(), "missing template");
        let mut execution = FakeExecution::default();
        let clock = FakeClock::advancing(100, 3);

        let outcome = evaluate_and_run_playbook(
            &mut store,
            &mut shell,
            &mut execution,
            &clock,
            &request(&opencode, &candidate, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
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
            timeout: DurationSpec::from_secs(30),
        };
        let error = || WorkspaceError::Prepare {
            workspace: workspace_path(),
            reason: "missing template".to_owned(),
        };

        // A Playbook with a `before` hook, but a Run already executing: the
        // failure follows the Run, so the transition cannot be a PhaseMismatch.
        let mut executing = started_run(candidate.resource_key.clone(), StartPhase::Executing);
        let outcome = end_unprepared(
            &mut store,
            &mut shell,
            &clock,
            &mut executing,
            &request,
            &target,
            error(),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            CycleOutcome::Finished(run)
                if matches!(
                    run.state(),
                    RunState::Failed {
                        phase: FailurePhase::Runner,
                        ..
                    }
                )
        ));
        assert!(
            store
                .runs
                .first()
                .is_some_and(|stored| !stored.state().is_active())
        );

        let mut hook_before = started_run(candidate.resource_key.clone(), StartPhase::HookBefore);
        let outcome = end_unprepared(
            &mut store,
            &mut shell,
            &clock,
            &mut hook_before,
            &request,
            &target,
            error(),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            CycleOutcome::Finished(run)
                if matches!(
                    run.state(),
                    RunState::Failed {
                        phase: FailurePhase::HookBefore,
                        ..
                    }
                )
        ));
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

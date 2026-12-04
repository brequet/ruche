//! Use cases: recover Runs after a crash, and execute one deterministic shell
//! Playbook against one Candidate.
//!
//! The orchestrator owns the sequence of shell steps and the Run state
//! machine. It reaches the outside world only through [`StorePort`] and
//! [`ShellPort`], so every lifecycle path is testable in memory.

use std::collections::BTreeMap;

use thiserror::Error;

use super::ports::{ShellCommand, ShellOutcome, ShellPort, StoreError, StorePort, Workspace};
use crate::domain::{
    Candidate, DurationSpec, FailurePhase, Playbook, Run, RunError, RunId, RunSpec, RunnerKind,
    SkipReason, StartPhase, TriggerAudit, TriggerDecision, TriggerPolicy, decide,
};

/// Everything one orchestration cycle needs.
///
/// The cycle is explicit about time and identity: the caller reads the clock
/// and allocates the RunId, which keeps the use case deterministic.
#[derive(Debug, Clone)]
pub struct CycleRequest<'a> {
    /// The Playbook being evaluated and, if it fires, executed.
    pub playbook: &'a Playbook,
    /// The Candidate the engine decides on.
    pub candidate: &'a Candidate,
    /// Limits taken from the Playbook configuration.
    pub policy: TriggerPolicy,
    /// Interpreter used when the Playbook declares none.
    pub default_interpreter: &'a str,
    /// Timeout used when the Playbook declares none.
    pub default_timeout: DurationSpec,
    /// Current time, in seconds since the epoch.
    pub now: u64,
    /// Identity allocated for the Run this cycle may start.
    pub run_id: RunId,
}

/// What one cycle did.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// The shell runner was handed a Playbook it cannot execute.
    #[error("the shell runner cannot execute a `{runner}` Playbook; only `shell` is supported")]
    UnsupportedRunner {
        /// The runner the Playbook declared.
        runner: &'static str,
    },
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

/// Decide on one Candidate and, when the decision fires, run its shell
/// Playbook to a terminal state.
///
/// # Errors
///
/// Returns [`OrchestratorError::UnsupportedRunner`] when the Playbook does not
/// declare `runner: shell`, and a store or transition error when the Run cannot
/// be persisted or advanced.
pub fn evaluate_and_run_shell_playbook<S, H>(
    store: &mut S,
    shell: &mut H,
    request: &CycleRequest<'_>,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
{
    if request.playbook.runner() != RunnerKind::Shell {
        return Err(OrchestratorError::UnsupportedRunner {
            runner: request.playbook.runner().as_str(),
        });
    }

    let has_active_run = store.has_active_run()?;
    let history =
        store.list_runs_for_resource(request.playbook.name(), &request.candidate.resource_key)?;
    let decision = decide(
        request.candidate,
        request.policy,
        request.now,
        has_active_run,
        &history,
    );

    let attempt = match &decision {
        TriggerDecision::Fire { attempt } => *attempt,
        TriggerDecision::Skip(reason) => {
            store.record_audit(&TriggerAudit::new(
                request.playbook.name(),
                request.candidate.resource_key.clone(),
                request.candidate.state_fingerprint.clone(),
                request.now,
                decision.clone(),
                None,
            ))?;
            return Ok(CycleOutcome::Skipped(reason.clone()));
        }
    };

    let start = if request.playbook.hooks().before().is_some() {
        StartPhase::HookBefore
    } else {
        StartPhase::Executing
    };
    let mut run = Run::start(
        RunSpec {
            id: request.run_id.clone(),
            playbook: request.playbook.name(),
            runner_kind: request.playbook.runner().as_str(),
            harness_session_id: None,
            resource_key: request.candidate.resource_key.clone(),
            state_fingerprint: request.candidate.state_fingerprint.clone(),
            started_at: request.now,
        },
        start,
    );
    store.save_run(&run)?;
    store.record_audit(&TriggerAudit::new(
        request.playbook.name(),
        request.candidate.resource_key.clone(),
        request.candidate.state_fingerprint.clone(),
        request.now,
        decision.clone(),
        Some(request.run_id.clone()),
    ))?;

    let workspace = shell.workspace(&request.run_id);
    let interpreter = request
        .playbook
        .shell_interpreter()
        .unwrap_or(request.default_interpreter);
    let timeout = request
        .playbook
        .timeout()
        .unwrap_or(request.default_timeout);
    let env = environment(&run, attempt, request.candidate);
    let target = Target {
        run_id: &request.run_id,
        workspace: &workspace,
        interpreter,
        env: &env,
        timeout,
    };

    if let Some(script) = request.playbook.hooks().before() {
        match shell.run(target.command(script)) {
            Ok(ShellOutcome::Success { .. }) => run.enter_executing()?,
            Ok(ShellOutcome::Failed { exit_code, stderr }) => {
                return end_failed(
                    store,
                    shell,
                    &mut run,
                    request,
                    &target,
                    FailurePhase::HookBefore,
                    exit_message(exit_code, &stderr),
                );
            }
            Ok(ShellOutcome::TimedOut) => {
                return end_timed_out(
                    store,
                    shell,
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
                    &mut run,
                    request,
                    &target,
                    FailurePhase::HookBefore,
                    error.to_string(),
                );
            }
        }
        store.save_run(&run)?;
    }

    match shell.run(target.command(request.playbook.body())) {
        Ok(ShellOutcome::Success { stdout }) => {
            let summary = summary_of(&stdout);
            if let Some(script) = request.playbook.hooks().after_success() {
                run.enter_hook_after()?;
                store.save_run(&run)?;
                match shell.run(target.command(script)) {
                    Ok(ShellOutcome::Success { .. }) => run.succeed(request.now, summary)?,
                    Ok(ShellOutcome::Failed { exit_code, stderr }) => run
                        .complete_with_hook_error(
                            request.now,
                            summary,
                            exit_message(exit_code, &stderr),
                        )?,
                    Ok(ShellOutcome::TimedOut) => run.complete_with_hook_error(
                        request.now,
                        summary,
                        "the after_success hook timed out".to_owned(),
                    )?,
                    Err(error) => {
                        run.complete_with_hook_error(request.now, summary, error.to_string())?;
                    }
                }
            } else {
                run.succeed(request.now, summary)?;
            }
            store.save_run(&run)?;
            Ok(CycleOutcome::Finished(Box::new(run)))
        }
        Ok(ShellOutcome::Failed { exit_code, stderr }) => end_failed(
            store,
            shell,
            &mut run,
            request,
            &target,
            FailurePhase::Runner,
            exit_message(exit_code, &stderr),
        ),
        Ok(ShellOutcome::TimedOut) => end_timed_out(
            store,
            shell,
            &mut run,
            request,
            &target,
            FailurePhase::Runner,
        ),
        Err(error) => end_failed(
            store,
            shell,
            &mut run,
            request,
            &target,
            FailurePhase::Runner,
            error.to_string(),
        ),
    }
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

fn end_failed<S, H>(
    store: &mut S,
    shell: &mut H,
    run: &mut Run,
    request: &CycleRequest<'_>,
    target: &Target<'_>,
    phase: FailurePhase,
    error: String,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
{
    run.fail(request.now, phase, error)?;
    store.save_run(run)?;
    run_after_failure(shell, request.playbook, target);
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

fn end_timed_out<S, H>(
    store: &mut S,
    shell: &mut H,
    run: &mut Run,
    request: &CycleRequest<'_>,
    target: &Target<'_>,
    phase: FailurePhase,
) -> Result<CycleOutcome, OrchestratorError>
where
    S: StorePort,
    H: ShellPort,
{
    run.timeout(request.now, phase)?;
    store.save_run(run)?;
    run_after_failure(shell, request.playbook, target);
    Ok(CycleOutcome::Finished(Box::new(run.clone())))
}

/// Best-effort `after_failure` hook: its own failure never masks the Run's.
fn run_after_failure<H: ShellPort>(shell: &mut H, playbook: &Playbook, target: &Target<'_>) {
    if let Some(script) = playbook.hooks().after_failure() {
        let _ = shell.run(target.command(script));
    }
}

/// Variables every hook and shell step receives.
fn environment(run: &Run, attempt: u32, candidate: &Candidate) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("RUCHE_RUN_ID".to_owned(), run.id().to_string());
    env.insert("RUCHE_PLAYBOOK".to_owned(), run.playbook().to_owned());
    env.insert(
        "RUCHE_RESOURCE_KEY".to_owned(),
        run.resource_key().to_string(),
    );
    env.insert("RUCHE_ATTEMPT".to_owned(), attempt.to_string());
    env.insert("EVENT_REASONS".to_owned(), candidate.reasons.join(","));
    for (key, value) in &candidate.payload {
        env.insert(event_variable(key), value.clone());
    }
    env
}

/// Turn a payload key into its `EVENT_*` variable name.
fn event_variable(key: &str) -> String {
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
    use std::collections::VecDeque;

    use super::*;
    use crate::domain::{ActivePhase, Correlation, ResourceKey, RunState, StateFingerprint};

    use crate::app::ports::ShellError;

    // --- fakes -----------------------------------------------------------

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
            Ok(self
                .runs
                .iter()
                .filter(|run| run.playbook() == playbook && run.resource_key() == key)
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
        envs: Vec<BTreeMap<String, String>>,
        workspaces: Vec<String>,
        spawn_error: Option<ShellError>,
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
    }

    impl ShellPort for FakeShell {
        fn workspace(&self, run: &RunId) -> Workspace {
            Workspace::new(format!("/tmp/ruche/runs/{run}"))
        }

        fn run(&mut self, command: ShellCommand<'_>) -> Result<ShellOutcome, ShellError> {
            self.scripts.push(command.script.to_owned());
            self.envs.push(command.env.clone());
            self.workspaces.push(command.workspace.to_string());
            if let Some(error) = &self.spawn_error {
                return Err(error.clone());
            }
            Ok(self.outcomes.pop_front().unwrap_or(ShellOutcome::Success {
                stdout: String::new(),
            }))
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

    fn opencode_playbook() -> Playbook {
        Playbook::parse(
            "---\nname: implement\nrunner: opencode\n\
             on:\n  - source: jira\n    jql: \"project = SAM\"\n---\n\
             # {{event.key}}\n",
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

    fn request<'a>(
        playbook: &'a Playbook,
        candidate: &'a Candidate,
        now: u64,
        run_id: &str,
    ) -> CycleRequest<'a> {
        CycleRequest {
            playbook,
            candidate,
            policy: TriggerPolicy::new(3, 10, 0).unwrap(),
            default_interpreter: "sh",
            default_timeout: DurationSpec::from_secs(30),
            now,
            run_id: RunId::new(run_id).unwrap(),
        }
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run, got {outcome:?}");
        };
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 100,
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
                    ended_at: 100,
                    summary: Some("deployed".to_owned()),
                },
            ]
        );
        assert_eq!(
            shell.scripts,
            vec!["./before.sh", BODY, "./after_success.sh"]
        );
        assert_eq!(shell.workspaces[0], "/tmp/ruche/runs/run-1");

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

        evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        for env in &shell.envs {
            assert_eq!(env["RUCHE_RUN_ID"], "run-1");
            assert_eq!(env["RUCHE_PLAYBOOK"], "deploy");
            assert_eq!(env["RUCHE_RESOURCE_KEY"], "jira:SAM-123");
            assert_eq!(env["RUCHE_ATTEMPT"], "1");
            assert_eq!(env["EVENT_REASONS"], "ci_failed,assigned");
            assert_eq!(env["EVENT_KEY"], "SAM-123");
            assert_eq!(env["EVENT_TITLE"], "Fix login [SAM-123]");
        }
    }

    #[test]
    fn payload_keys_are_sanitized_into_event_variables() {
        assert_eq!(event_variable("source_branch"), "EVENT_SOURCE_BRANCH");
        assert_eq!(event_variable("weird-key.1"), "EVENT_WEIRD_KEY_1");
        assert_eq!(event_variable("url"), "EVENT_URL");
    }

    #[test]
    fn without_a_before_hook_the_run_starts_executing() {
        let playbook = playbook(&[]);
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done")]);

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(
            store.history,
            vec![
                RunState::Active {
                    phase: ActivePhase::Executing
                },
                RunState::Succeeded {
                    ended_at: 100,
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
        let mut shell = FakeShell::with_outcomes([failed(7, "missing tool"), success("reported")]);

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(
            run.state(),
            &RunState::Failed {
                ended_at: 100,
                phase: FailurePhase::HookBefore,
                error: "exited with code 7: missing tool".to_owned(),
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(
            run.state(),
            &RunState::TimedOut {
                ended_at: 100,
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(
            run.state(),
            &RunState::Failed {
                ended_at: 100,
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(
            run.state(),
            &RunState::TimedOut {
                ended_at: 100,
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(
            run.state(),
            &RunState::CompletedWithHookError {
                ended_at: 100,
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();

        let CycleOutcome::Finished(run) = outcome else {
            panic!("expected a finished run");
        };
        assert_eq!(
            run.state(),
            &RunState::CompletedWithHookError {
                ended_at: 100,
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

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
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

        evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();
        let written = shell.scripts.len();

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 200, "run-2"),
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
    fn a_new_fingerprint_fires_a_fresh_first_attempt() {
        let playbook = playbook(&[]);
        let first = candidate("fp-1");
        let second = candidate("fp-2");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::with_outcomes([success("done"), success("done")]);

        evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &first, 100, "run-1"),
        )
        .unwrap();
        evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &second, 200, "run-2"),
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

        evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap();
        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 200, "run-2"),
        )
        .unwrap();

        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(
            store.audits[1].decision,
            TriggerDecision::Fire { attempt: 2 }
        );
        assert_eq!(
            store.runs[1].state(),
            &RunState::Succeeded {
                ended_at: 200,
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
                runner_kind: "shell",
                harness_session_id: None,
                resource_key: candidate.resource_key.clone(),
                state_fingerprint: StateFingerprint::new("other").unwrap(),
                started_at: 50,
            },
            StartPhase::Executing,
        );
        store.save_run(&run).unwrap();
        let mut shell = FakeShell::default();

        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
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
                runner_kind: "shell",
                harness_session_id: None,
                resource_key: candidate.resource_key.clone(),
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at: 50,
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
        let outcome = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 600, "run-1"),
        )
        .unwrap();
        assert!(matches!(outcome, CycleOutcome::Finished(_)));
        assert_eq!(
            store.audits[0].decision,
            TriggerDecision::Fire { attempt: 1 }
        );
    }

    #[test]
    fn an_opencode_playbook_is_refused_without_touching_the_store() {
        let playbook = opencode_playbook();
        let candidate = candidate("fp-1");
        let mut store = FakeStore::default();
        let mut shell = FakeShell::default();

        let error = evaluate_and_run_shell_playbook(
            &mut store,
            &mut shell,
            &request(&playbook, &candidate, 100, "run-1"),
        )
        .unwrap_err();

        assert!(matches!(
            error,
            OrchestratorError::UnsupportedRunner { runner: "opencode" }
        ));
        assert!(store.runs.is_empty());
        assert!(store.audits.is_empty());
        assert!(shell.scripts.is_empty());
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

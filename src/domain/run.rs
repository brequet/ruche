//! The Run state machine.
//!
//! A Run is active while it works and ends in exactly one terminal state.
//! Transitions are methods: an impossible transition is a typed error, and an
//! active phase that cannot exist after the Run ended simply is not
//! representable.

use std::fmt;

use thiserror::Error;

use super::ids::{ResourceKey, RunId, StateFingerprint};
use super::playbook::RunnerKind;

/// Where an active Run currently is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ActivePhase {
    /// Running the `before` hook, or starting the runner when there is none.
    HookBefore,
    /// The runner (agent prompt or shell script) is executing.
    Executing,
    /// Running the `after_success` hook.
    HookAfter,
}

impl ActivePhase {
    /// The phase name as it appears in logs and storage.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HookBefore => "hook_before",
            Self::Executing => "executing",
            Self::HookAfter => "hook_after",
        }
    }

    /// Parse a phase name written by [`ActivePhase::as_str`].
    pub fn parse(label: &str) -> Option<Self> {
        match label {
            "hook_before" => Some(Self::HookBefore),
            "executing" => Some(Self::Executing),
            "hook_after" => Some(Self::HookAfter),
            _ => None,
        }
    }
}

impl fmt::Display for ActivePhase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The phase a `Failed` or `TimedOut` Run was in when it stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FailurePhase {
    /// The `before` hook failed or timed out.
    HookBefore,
    /// The runner failed or timed out.
    Runner,
}

impl FailurePhase {
    /// The phase name as it appears in logs and storage.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HookBefore => "hook_before",
            Self::Runner => "runner",
        }
    }

    /// Parse a phase name written by [`FailurePhase::as_str`].
    pub fn parse(label: &str) -> Option<Self> {
        match label {
            "hook_before" => Some(Self::HookBefore),
            "runner" => Some(Self::Runner),
            _ => None,
        }
    }
}

impl fmt::Display for FailurePhase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The initial active phase a Run may start in.
///
/// A Run starts at the `before` hook or directly in the runner; it can never
/// start after its own success hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StartPhase {
    /// Start by running the `before` hook.
    HookBefore,
    /// Start directly in the runner.
    Executing,
}

impl StartPhase {
    /// The matching active phase.
    pub const fn as_active_phase(self) -> ActivePhase {
        match self {
            Self::HookBefore => ActivePhase::HookBefore,
            Self::Executing => ActivePhase::Executing,
        }
    }
}

/// The state of one Run. An active Run has no end time; a terminal Run has
/// exactly one end time and a discriminator for why it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunState {
    /// The Run is still working.
    Active {
        /// The phase it is in.
        phase: ActivePhase,
    },
    /// The runner succeeded and the success hook either passed or was absent.
    Succeeded {
        /// When the Run ended, in seconds since the epoch.
        ended_at: u64,
        /// Optional one-line outcome reported by the runner.
        summary: Option<String>,
    },
    /// The runner succeeded but the `after_success` hook failed.
    ///
    /// The agent is not retried: its work is already done.
    CompletedWithHookError {
        /// When the Run ended, in seconds since the epoch.
        ended_at: u64,
        /// Optional one-line outcome reported by the runner.
        summary: Option<String>,
        /// Why the `after_success` hook failed.
        hook_error: String,
    },
    /// The Run failed and may be retried up to the Playbook's `max_attempts`.
    Failed {
        /// When the Run ended, in seconds since the epoch.
        ended_at: u64,
        /// The phase that failed.
        phase: FailurePhase,
        /// The failure message.
        error: String,
    },
    /// The Run exceeded its timeout and may be retried up to `max_attempts`.
    TimedOut {
        /// When the Run ended, in seconds since the epoch.
        ended_at: u64,
        /// The phase that timed out.
        phase: FailurePhase,
    },
    /// The daemon stopped while the Run was active.
    ///
    /// The slot is released and the Run may be retried; it does not consume a
    /// failed Attempt.
    Interrupted {
        /// When the Run was recovered, in seconds since the epoch.
        ended_at: u64,
    },
    /// A human cancelled the Run. It is not retried.
    Cancelled {
        /// When the Run ended, in seconds since the epoch.
        ended_at: u64,
    },
}

impl RunState {
    /// Is the Run still working?
    pub const fn is_active(&self) -> bool {
        matches!(self, Self::Active { .. })
    }

    /// Has the Run ended?
    pub const fn is_terminal(&self) -> bool {
        !self.is_active()
    }

    /// The active phase, when the Run is active.
    pub const fn phase(&self) -> Option<ActivePhase> {
        match self {
            Self::Active { phase } => Some(*phase),
            _ => None,
        }
    }

    /// When the Run ended, when it has ended.
    pub const fn ended_at(&self) -> Option<u64> {
        match self {
            Self::Active { .. } => None,
            Self::Succeeded { ended_at, .. }
            | Self::CompletedWithHookError { ended_at, .. }
            | Self::Failed { ended_at, .. }
            | Self::TimedOut { ended_at, .. }
            | Self::Interrupted { ended_at }
            | Self::Cancelled { ended_at } => Some(*ended_at),
        }
    }

    /// A stable label for the state, for logs and storage.
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Active { .. } => "active",
            Self::Succeeded { .. } => "succeeded",
            Self::CompletedWithHookError { .. } => "completed_with_hook_error",
            Self::Failed { .. } => "failed",
            Self::TimedOut { .. } => "timed_out",
            Self::Interrupted { .. } => "interrupted",
            Self::Cancelled { .. } => "cancelled",
        }
    }

    /// The active phase or the phase the Run failed in, when it has one.
    pub const fn phase_str(&self) -> Option<&'static str> {
        match self {
            Self::Active { phase } => Some(phase.as_str()),
            Self::Failed { phase, .. } | Self::TimedOut { phase, .. } => Some(phase.as_str()),
            _ => None,
        }
    }

    /// The one-line outcome a successful runner reported, when present.
    pub fn summary(&self) -> Option<&str> {
        match self {
            Self::Succeeded { summary, .. } | Self::CompletedWithHookError { summary, .. } => {
                summary.as_deref()
            }
            _ => None,
        }
    }

    /// The failure detail: the runner or hook error, when the Run has one.
    pub fn error_detail(&self) -> Option<&str> {
        match self {
            Self::Failed { error, .. } => Some(error),
            Self::CompletedWithHookError { hook_error, .. } => Some(hook_error),
            _ => None,
        }
    }
}

/// Everything needed to assemble a Run.
#[derive(Debug, Clone)]
pub struct RunSpec<'a> {
    /// Identity of this Run.
    pub id: RunId,
    /// Playbook name.
    pub playbook: &'a str,
    /// Runner the Playbook declares.
    pub runner_kind: RunnerKind,
    /// Session id inside the Harness, once known. Only meaningful when
    /// restoring a persisted Run; a fresh Run starts without one.
    pub harness_session_id: Option<&'a str>,
    /// Resource the Run works on.
    pub resource_key: ResourceKey,
    /// Observed state that triggered the Run.
    pub state_fingerprint: StateFingerprint,
    /// When the Run started, in seconds since the epoch.
    pub started_at: u64,
    /// Tokens the Harness measured, once known. Only meaningful when restoring
    /// a persisted Run.
    pub tokens: Option<u64>,
    /// Cost the Harness measured, once known. Only meaningful when restoring a
    /// persisted Run.
    pub cost: Option<f64>,
}

/// One execution of a Playbook against one resource.
#[derive(Debug, Clone, PartialEq)]
pub struct Run {
    id: RunId,
    playbook: String,
    runner_kind: RunnerKind,
    harness_session_id: Option<String>,
    resource_key: ResourceKey,
    state_fingerprint: StateFingerprint,
    started_at: u64,
    tokens: Option<u64>,
    cost: Option<f64>,
    state: RunState,
}

impl Run {
    /// Start a Run in one of its valid initial phases.
    ///
    /// A fresh Run has no Harness session and no recorded usage yet;
    /// [`RunSpec::harness_session_id`], [`RunSpec::tokens`] and
    /// [`RunSpec::cost`] are only read by [`Run::restore`].
    pub fn start(spec: RunSpec<'_>, phase: StartPhase) -> Self {
        Self {
            id: spec.id,
            playbook: spec.playbook.to_owned(),
            runner_kind: spec.runner_kind,
            harness_session_id: None,
            resource_key: spec.resource_key,
            state_fingerprint: spec.state_fingerprint,
            started_at: spec.started_at,
            tokens: None,
            cost: None,
            state: RunState::Active {
                phase: phase.as_active_phase(),
            },
        }
    }

    /// Rebuild a Run from persisted fields, including a terminal state.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::EmptyHarnessSessionId`] when a stored session id is
    /// blank, and [`RunError::InvalidCost`] unless a stored cost is finite and
    /// non-negative. A stored Run with invalid fields is corrupt rather than
    /// silently normalized.
    pub fn restore(spec: RunSpec<'_>, state: RunState) -> Result<Self, RunError> {
        let harness_session_id = match spec.harness_session_id {
            Some(session_id) => {
                let trimmed = session_id.trim();
                if trimmed.is_empty() {
                    return Err(RunError::EmptyHarnessSessionId);
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };
        if let Some(cost) = spec.cost
            && (!cost.is_finite() || cost < 0.0)
        {
            return Err(RunError::InvalidCost);
        }

        Ok(Self {
            id: spec.id,
            playbook: spec.playbook.to_owned(),
            runner_kind: spec.runner_kind,
            harness_session_id,
            resource_key: spec.resource_key,
            state_fingerprint: spec.state_fingerprint,
            started_at: spec.started_at,
            tokens: spec.tokens,
            cost: spec.cost,
            state,
        })
    }

    /// Identity of this Run.
    pub fn id(&self) -> &RunId {
        &self.id
    }

    /// The Playbook this Run executes.
    pub fn playbook(&self) -> &str {
        &self.playbook
    }

    /// The runner the Playbook declares.
    pub const fn runner_kind(&self) -> RunnerKind {
        self.runner_kind
    }

    /// The Harness session, once one exists.
    pub fn harness_session_id(&self) -> Option<&str> {
        self.harness_session_id.as_deref()
    }

    /// Store the Harness session id of an active Run.
    ///
    /// The caller learns the id from the Harness after starting the execution
    /// and records it here before saving the Run and waiting on it, so an
    /// interruption can be resumed later.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::EmptyHarnessSessionId`] when the id is blank, and
    /// [`RunError::NotActive`] once the Run has ended.
    pub fn record_harness_session_id(
        &mut self,
        session_id: impl Into<String>,
    ) -> Result<(), RunError> {
        let session_id = session_id.into();
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Err(RunError::EmptyHarnessSessionId);
        }
        self.active_phase()?;
        self.harness_session_id = Some(trimmed.to_owned());
        Ok(())
    }

    /// The resource this Run works on.
    pub fn resource_key(&self) -> &ResourceKey {
        &self.resource_key
    }

    /// The observed state that triggered this Run.
    pub fn state_fingerprint(&self) -> &StateFingerprint {
        &self.state_fingerprint
    }

    /// When the Run started, in seconds since the epoch.
    pub fn started_at(&self) -> u64 {
        self.started_at
    }

    /// Tokens the Harness measured, once known.
    pub fn tokens(&self) -> Option<u64> {
        self.tokens
    }

    /// Cost the Harness measured, once known.
    pub fn cost(&self) -> Option<f64> {
        self.cost
    }

    /// Attach the usage the Harness measured.
    ///
    /// A missing value leaves the previous one unchanged, so an adapter that
    /// only knows one figure does not erase the other.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::InvalidCost`] unless `cost` is finite and
    /// non-negative. Nothing is recorded when the cost is rejected.
    pub fn record_usage(&mut self, tokens: Option<u64>, cost: Option<f64>) -> Result<(), RunError> {
        if let Some(cost) = cost
            && (!cost.is_finite() || cost < 0.0)
        {
            return Err(RunError::InvalidCost);
        }
        if tokens.is_some() {
            self.tokens = tokens;
        }
        if cost.is_some() {
            self.cost = cost;
        }
        Ok(())
    }

    /// The current state.
    pub fn state(&self) -> &RunState {
        &self.state
    }

    /// Has the Run ended?
    pub fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }

    /// Advance from the `before` hook to the runner.
    pub fn enter_executing(&mut self) -> Result<(), RunError> {
        match self.active_phase()? {
            ActivePhase::HookBefore => {
                self.state = RunState::Active {
                    phase: ActivePhase::Executing,
                };
                Ok(())
            }
            actual => Err(RunError::UnexpectedPhase {
                expected: ActivePhase::HookBefore,
                actual,
            }),
        }
    }

    /// Advance from the runner to the `after_success` hook.
    pub fn enter_hook_after(&mut self) -> Result<(), RunError> {
        match self.active_phase()? {
            ActivePhase::Executing => {
                self.state = RunState::Active {
                    phase: ActivePhase::HookAfter,
                };
                Ok(())
            }
            actual => Err(RunError::UnexpectedPhase {
                expected: ActivePhase::Executing,
                actual,
            }),
        }
    }

    /// End the Run as succeeded, from the runner or its success hook.
    pub fn succeed(&mut self, ended_at: u64, summary: Option<String>) -> Result<(), RunError> {
        match self.active_phase()? {
            ActivePhase::Executing | ActivePhase::HookAfter => {
                self.state = RunState::Succeeded { ended_at, summary };
                Ok(())
            }
            actual @ ActivePhase::HookBefore => Err(RunError::UnexpectedPhase {
                expected: ActivePhase::Executing,
                actual,
            }),
        }
    }

    /// End the Run as succeeded by the runner but failed by the success hook.
    ///
    /// Only reachable from the success hook: the hook must have run to fail.
    pub fn complete_with_hook_error(
        &mut self,
        ended_at: u64,
        summary: Option<String>,
        hook_error: impl Into<String>,
    ) -> Result<(), RunError> {
        match self.active_phase()? {
            ActivePhase::HookAfter => {
                self.state = RunState::CompletedWithHookError {
                    ended_at,
                    summary,
                    hook_error: hook_error.into(),
                };
                Ok(())
            }
            actual => Err(RunError::UnexpectedPhase {
                expected: ActivePhase::HookAfter,
                actual,
            }),
        }
    }

    /// End the Run as failed in a phase that matches its active phase.
    pub fn fail(
        &mut self,
        ended_at: u64,
        phase: FailurePhase,
        error: impl Into<String>,
    ) -> Result<(), RunError> {
        let active = self.active_phase()?;
        check_failure_phase(active, phase)?;
        self.state = RunState::Failed {
            ended_at,
            phase,
            error: error.into(),
        };
        Ok(())
    }

    /// End the Run as timed out in a phase that matches its active phase.
    pub fn timeout(&mut self, ended_at: u64, phase: FailurePhase) -> Result<(), RunError> {
        let active = self.active_phase()?;
        check_failure_phase(active, phase)?;
        self.state = RunState::TimedOut { ended_at, phase };
        Ok(())
    }

    /// Mark an active Run as interrupted, for example after a daemon crash.
    pub fn interrupt(&mut self, ended_at: u64) -> Result<(), RunError> {
        self.active_phase()?;
        self.state = RunState::Interrupted { ended_at };
        Ok(())
    }

    /// Mark an active Run as cancelled by a human.
    pub fn cancel(&mut self, ended_at: u64) -> Result<(), RunError> {
        self.active_phase()?;
        self.state = RunState::Cancelled { ended_at };
        Ok(())
    }

    fn active_phase(&self) -> Result<ActivePhase, RunError> {
        match &self.state {
            RunState::Active { phase } => Ok(*phase),
            _ => Err(RunError::NotActive),
        }
    }
}

fn check_failure_phase(active: ActivePhase, failure: FailurePhase) -> Result<(), RunError> {
    let allowed = matches!(
        (active, failure),
        (ActivePhase::HookBefore, FailurePhase::HookBefore)
            | (ActivePhase::Executing, FailurePhase::Runner)
    );
    if allowed {
        Ok(())
    } else {
        Err(RunError::PhaseMismatch { active, failure })
    }
}

/// Why a Run transition was refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RunError {
    /// The Run already ended.
    #[error("the run is no longer active")]
    NotActive,
    /// The transition needed another active phase.
    #[error("the run is in `{actual}` but this transition requires `{expected}`")]
    UnexpectedPhase {
        /// The phase the transition required.
        expected: ActivePhase,
        /// The phase the Run is actually in.
        actual: ActivePhase,
    },
    /// A failure phase cannot happen in the current active phase.
    #[error("a `{failure}` failure cannot happen while the run is in `{active}`")]
    PhaseMismatch {
        /// The current active phase.
        active: ActivePhase,
        /// The failure phase that was requested.
        failure: FailurePhase,
    },
    /// The Harness session id was blank.
    #[error("a harness session id must not be empty")]
    EmptyHarnessSessionId,
    /// The reported cost was negative or not a finite number.
    #[error("a run cost must be a non-negative finite number")]
    InvalidCost,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(resource: ResourceKey, fingerprint: &str) -> RunSpec<'static> {
        RunSpec {
            id: RunId::new("run-1").unwrap(),
            playbook: "implement-ticket",
            runner_kind: RunnerKind::Opencode,
            harness_session_id: None,
            resource_key: resource,
            state_fingerprint: StateFingerprint::new(fingerprint).unwrap(),
            started_at: 100,
            tokens: None,
            cost: None,
        }
    }

    fn key() -> ResourceKey {
        ResourceKey::jira("SAM-1").unwrap()
    }

    fn jira_run(fingerprint: &str) -> Run {
        Run::start(spec(key(), fingerprint), StartPhase::HookBefore)
    }

    #[test]
    fn starts_in_a_valid_phase_and_advances() {
        let mut run = jira_run("fp-1");
        assert_eq!(
            run.state(),
            &RunState::Active {
                phase: ActivePhase::HookBefore
            }
        );

        run.enter_executing().unwrap();
        assert_eq!(
            run.state(),
            &RunState::Active {
                phase: ActivePhase::Executing
            }
        );

        run.enter_hook_after().unwrap();
        assert_eq!(
            run.state(),
            &RunState::Active {
                phase: ActivePhase::HookAfter
            }
        );

        run.succeed(200, Some("done".to_owned())).unwrap();
        assert_eq!(
            run.state(),
            &RunState::Succeeded {
                ended_at: 200,
                summary: Some("done".to_owned())
            }
        );
        assert!(run.is_terminal());
    }

    #[test]
    fn can_start_directly_in_the_runner() {
        let mut run = Run::start(spec(key(), "fp-1"), StartPhase::Executing);
        run.succeed(200, None).unwrap();
        assert!(run.is_terminal());
    }

    #[test]
    fn rejects_out_of_order_advances() {
        let mut run = jira_run("fp-1");

        assert_eq!(
            run.enter_hook_after(),
            Err(RunError::UnexpectedPhase {
                expected: ActivePhase::Executing,
                actual: ActivePhase::HookBefore
            })
        );

        let mut executing = Run::start(spec(key(), "fp-1"), StartPhase::Executing);
        assert_eq!(
            executing.enter_executing(),
            Err(RunError::UnexpectedPhase {
                expected: ActivePhase::HookBefore,
                actual: ActivePhase::Executing
            })
        );

        assert_eq!(
            run.succeed(200, None),
            Err(RunError::UnexpectedPhase {
                expected: ActivePhase::Executing,
                actual: ActivePhase::HookBefore
            })
        );
    }

    #[test]
    fn hook_error_completes_without_retrying_the_agent() {
        let mut run = jira_run("fp-1");
        run.enter_executing().unwrap();
        run.enter_hook_after().unwrap();
        run.complete_with_hook_error(200, Some("pr opened".to_owned()), "hook exited 1")
            .unwrap();

        assert!(matches!(
            run.state(),
            RunState::CompletedWithHookError { ended_at: 200, .. }
        ));
        assert!(run.is_terminal());
    }

    #[test]
    fn hook_error_is_only_reachable_from_the_success_hook() {
        let mut run = jira_run("fp-1");
        run.enter_executing().unwrap();
        assert_eq!(
            run.complete_with_hook_error(200, None, "boom"),
            Err(RunError::UnexpectedPhase {
                expected: ActivePhase::HookAfter,
                actual: ActivePhase::Executing
            })
        );
    }

    #[test]
    fn failure_phase_must_match_the_active_phase() {
        let mut before = jira_run("fp-1");
        assert_eq!(
            before.fail(200, FailurePhase::Runner, "boom"),
            Err(RunError::PhaseMismatch {
                active: ActivePhase::HookBefore,
                failure: FailurePhase::Runner
            })
        );
        before
            .fail(200, FailurePhase::HookBefore, "hook boom")
            .unwrap();

        let mut executing = Run::start(spec(key(), "fp-1"), StartPhase::Executing);
        assert_eq!(
            executing.timeout(200, FailurePhase::HookBefore),
            Err(RunError::PhaseMismatch {
                active: ActivePhase::Executing,
                failure: FailurePhase::HookBefore
            })
        );
        executing.timeout(200, FailurePhase::Runner).unwrap();
        assert_eq!(
            executing.state(),
            &RunState::TimedOut {
                ended_at: 200,
                phase: FailurePhase::Runner
            }
        );
    }

    #[test]
    fn the_success_hook_cannot_report_a_runner_failure() {
        let mut run = jira_run("fp-1");
        run.enter_executing().unwrap();
        run.enter_hook_after().unwrap();

        let mismatch = RunError::PhaseMismatch {
            active: ActivePhase::HookAfter,
            failure: FailurePhase::Runner,
        };
        assert_eq!(
            run.fail(200, FailurePhase::Runner, "boom"),
            Err(mismatch.clone())
        );
        assert_eq!(run.timeout(200, FailurePhase::Runner), Err(mismatch));
        assert_eq!(
            run.state(),
            &RunState::Active {
                phase: ActivePhase::HookAfter
            }
        );

        run.succeed(200, Some("done".to_owned())).unwrap();
    }

    #[test]
    fn terminal_states_refuse_every_transition() {
        let mut run = jira_run("fp-1");
        run.enter_executing().unwrap();
        run.succeed(200, None).unwrap();

        assert_eq!(run.enter_executing(), Err(RunError::NotActive));
        assert_eq!(run.enter_hook_after(), Err(RunError::NotActive));
        assert_eq!(run.succeed(201, None), Err(RunError::NotActive));
        assert_eq!(
            run.complete_with_hook_error(201, None, "boom"),
            Err(RunError::NotActive)
        );
        assert_eq!(
            run.fail(201, FailurePhase::Runner, "boom"),
            Err(RunError::NotActive)
        );
        assert_eq!(
            run.timeout(201, FailurePhase::Runner),
            Err(RunError::NotActive)
        );
        assert_eq!(run.interrupt(201), Err(RunError::NotActive));
        assert_eq!(run.cancel(201), Err(RunError::NotActive));
    }

    #[test]
    fn interrupt_recovers_any_active_phase() {
        for phase in [StartPhase::HookBefore, StartPhase::Executing] {
            let mut run = Run::start(spec(key(), "fp-1"), phase);
            if phase == StartPhase::Executing {
                run.enter_hook_after().unwrap();
            }
            run.interrupt(300).unwrap();
            assert_eq!(run.state(), &RunState::Interrupted { ended_at: 300 });
        }
    }

    #[test]
    fn cancel_ends_an_active_run() {
        let mut run = jira_run("fp-1");
        run.cancel(400).unwrap();
        assert_eq!(run.state(), &RunState::Cancelled { ended_at: 400 });
    }

    #[test]
    fn usage_is_recorded_without_erasing_known_figures() {
        let mut run = jira_run("fp-1");
        assert_eq!(run.tokens(), None);
        assert_eq!(run.cost(), None);

        run.record_usage(Some(1_500), Some(0.25)).unwrap();
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.25));

        run.record_usage(None, Some(0.5)).unwrap();
        assert_eq!(run.tokens(), Some(1_500));
        assert_eq!(run.cost(), Some(0.5));

        run.record_usage(Some(2_000), None).unwrap();
        assert_eq!(run.tokens(), Some(2_000));
        assert_eq!(run.cost(), Some(0.5));
    }

    #[test]
    fn invalid_cost_is_rejected_without_recording_anything() {
        let mut run = jira_run("fp-1");

        for cost in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(
                run.record_usage(Some(10), Some(cost)),
                Err(RunError::InvalidCost)
            );
            assert_eq!(run.tokens(), None);
            assert_eq!(run.cost(), None);
        }

        run.record_usage(Some(10), Some(0.0)).unwrap();
        assert_eq!(run.tokens(), Some(10));
        assert_eq!(run.cost(), Some(0.0));
    }

    #[test]
    fn a_harness_session_id_is_recorded_only_while_active() {
        let mut run = jira_run("fp-1");
        run.record_harness_session_id("  session-1 \n").unwrap();
        assert_eq!(run.harness_session_id(), Some("session-1"));

        assert_eq!(
            run.record_harness_session_id("   "),
            Err(RunError::EmptyHarnessSessionId)
        );
        assert_eq!(
            run.record_harness_session_id(""),
            Err(RunError::EmptyHarnessSessionId)
        );

        run.enter_executing().unwrap();
        run.succeed(200, None).unwrap();
        assert_eq!(
            run.record_harness_session_id("session-2"),
            Err(RunError::NotActive)
        );
        assert_eq!(run.harness_session_id(), Some("session-1"));
    }

    #[test]
    fn state_helpers_report_time_and_activity() {
        let active = RunState::Active {
            phase: ActivePhase::Executing,
        };
        assert!(active.is_active());
        assert_eq!(active.ended_at(), None);
        assert_eq!(active.phase(), Some(ActivePhase::Executing));

        let ended = RunState::Succeeded {
            ended_at: 10,
            summary: None,
        };
        assert!(ended.is_terminal());
        assert_eq!(ended.ended_at(), Some(10));
        assert_eq!(ended.label(), "succeeded");
    }

    #[test]
    fn phase_labels_round_trip() {
        for phase in [
            ActivePhase::HookBefore,
            ActivePhase::Executing,
            ActivePhase::HookAfter,
        ] {
            assert_eq!(ActivePhase::parse(phase.as_str()), Some(phase));
        }
        for phase in [FailurePhase::HookBefore, FailurePhase::Runner] {
            assert_eq!(FailurePhase::parse(phase.as_str()), Some(phase));
        }
        assert_eq!(ActivePhase::parse("later"), None);
        assert_eq!(FailurePhase::parse("hook_after"), None);
    }

    #[test]
    fn restore_trims_a_session_and_rejects_a_blank_one() {
        let mut restored = spec(key(), "fp-1");
        restored.harness_session_id = Some("  session-1 \n");
        let run = Run::restore(
            restored,
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        )
        .unwrap();
        assert_eq!(run.harness_session_id(), Some("session-1"));

        for blank in ["", "   ", "\n\t"] {
            let mut restored = spec(key(), "fp-1");
            restored.harness_session_id = Some(blank);
            assert_eq!(
                Run::restore(
                    restored,
                    RunState::Succeeded {
                        ended_at: 200,
                        summary: None,
                    }
                ),
                Err(RunError::EmptyHarnessSessionId)
            );
        }
    }

    #[test]
    fn restore_rejects_an_invalid_cost() {
        for cost in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut restored = spec(key(), "fp-1");
            restored.cost = Some(cost);
            assert_eq!(
                Run::restore(
                    restored,
                    RunState::Succeeded {
                        ended_at: 200,
                        summary: None,
                    }
                ),
                Err(RunError::InvalidCost)
            );
        }

        let mut restored = spec(key(), "fp-1");
        restored.cost = Some(0.0);
        assert!(
            Run::restore(
                restored,
                RunState::Succeeded {
                    ended_at: 200,
                    summary: None,
                }
            )
            .is_ok()
        );
    }

    #[test]
    fn a_restored_run_keeps_its_typed_runner() {
        let mut restored = spec(key(), "fp-1");
        restored.runner_kind = RunnerKind::Shell;
        let run = Run::restore(
            restored,
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        )
        .unwrap();
        assert_eq!(run.runner_kind(), RunnerKind::Shell);

        let started = Run::start(spec(key(), "fp-1"), StartPhase::Executing);
        assert_eq!(started.runner_kind(), RunnerKind::Opencode);
    }

    #[test]
    fn state_read_accessors_project_the_same_fields() {
        let succeeded = RunState::Succeeded {
            ended_at: 10,
            summary: Some("done".to_owned()),
        };
        assert_eq!(succeeded.summary(), Some("done"));
        assert_eq!(succeeded.error_detail(), None);
        assert_eq!(succeeded.phase_str(), None);

        let failed = RunState::Failed {
            ended_at: 10,
            phase: FailurePhase::Runner,
            error: "boom".to_owned(),
        };
        assert_eq!(failed.summary(), None);
        assert_eq!(failed.error_detail(), Some("boom"));
        assert_eq!(failed.phase_str(), Some("runner"));

        let hook = RunState::CompletedWithHookError {
            ended_at: 10,
            summary: Some("pushed".to_owned()),
            hook_error: "notify failed".to_owned(),
        };
        assert_eq!(hook.summary(), Some("pushed"));
        assert_eq!(hook.error_detail(), Some("notify failed"));
        assert_eq!(hook.phase_str(), None);

        let timed_out = RunState::TimedOut {
            ended_at: 10,
            phase: FailurePhase::HookBefore,
        };
        assert_eq!(timed_out.phase_str(), Some("hook_before"));
        assert_eq!(timed_out.error_detail(), None);
    }
}

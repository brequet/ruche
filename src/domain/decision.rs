//! The pure trigger decision: should this Candidate start a Run, or not?
//!
//! The engine looks at the Candidate, the Playbook's limits, the current time,
//! the single execution slot and the history of past Runs for the same
//! Playbook and resource. It never performs I/O.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::candidate::Candidate;
use super::config::Config;
use super::playbook::Playbook;
use super::run::{Run, RunState};

/// Default cap on consecutive `Interrupted` Runs for one StateFingerprint.
pub const DEFAULT_MAX_CONSECUTIVE_INTERRUPTIONS: u32 = 3;

/// Limits that bound how often a Playbook may fire for one resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TriggerPolicy {
    /// Attempts allowed on one StateFingerprint.
    pub max_attempts: u32,
    /// Runs allowed for one resource, or for one cron occurrence.
    ///
    /// Jira and GitLab keep one lifetime budget across every StateFingerprint
    /// of the resource. A cron occurrence is the unit of work behind the stable
    /// `cron:<playbook>` resource, so its budget is scoped to its fingerprint.
    pub max_runs_per_resource: u32,
    /// Minimum delay after the latest terminal Run, in seconds.
    pub cooldown_secs: u64,
    /// Consecutive `Interrupted` Runs allowed on one StateFingerprint.
    pub max_consecutive_interruptions: u32,
}

impl TriggerPolicy {
    /// Build a policy, refusing limits that would make progress impossible.
    pub fn new(
        max_attempts: u32,
        max_runs_per_resource: u32,
        cooldown_secs: u64,
    ) -> Result<Self, TriggerPolicyError> {
        if max_attempts == 0 {
            return Err(TriggerPolicyError::ZeroAttempts);
        }
        if max_runs_per_resource == 0 {
            return Err(TriggerPolicyError::ZeroRunBudget);
        }
        Ok(Self {
            max_attempts,
            max_runs_per_resource,
            cooldown_secs,
            max_consecutive_interruptions: DEFAULT_MAX_CONSECUTIVE_INTERRUPTIONS,
        })
    }

    /// Override the cap on consecutive `Interrupted` Runs for one
    /// StateFingerprint.
    pub fn with_max_consecutive_interruptions(
        mut self,
        max_consecutive_interruptions: u32,
    ) -> Result<Self, TriggerPolicyError> {
        if max_consecutive_interruptions == 0 {
            return Err(TriggerPolicyError::ZeroInterruptionCap);
        }
        self.max_consecutive_interruptions = max_consecutive_interruptions;
        Ok(self)
    }

    /// Attempts allowed on one StateFingerprint.
    pub const fn max_attempts(self) -> u32 {
        self.max_attempts
    }

    /// Runs allowed for one resource, or for one cron occurrence.
    pub const fn max_runs_per_resource(self) -> u32 {
        self.max_runs_per_resource
    }

    /// Minimum delay after the latest terminal Run.
    pub const fn cooldown_secs(self) -> u64 {
        self.cooldown_secs
    }

    /// Consecutive `Interrupted` Runs allowed on one StateFingerprint.
    pub const fn max_consecutive_interruptions(self) -> u32 {
        self.max_consecutive_interruptions
    }

    /// The policy a Playbook declares under its configuration.
    ///
    /// Infallible by construction: [`Playbook::parse`] rejects a zero
    /// `max_attempts`, and [`Config::parse`] rejects a zero
    /// `max_runs_per_resource`, so the limits can never make progress
    /// impossible. That keeps every caller from re-deriving them, and keeps
    /// the Daemon and the read-only preview on the exact same policy.
    pub fn for_playbook(playbook: &Playbook, config: &Config) -> Self {
        Self {
            max_attempts: playbook.max_attempts(),
            max_runs_per_resource: config.limits().max_runs_per_resource(),
            cooldown_secs: playbook
                .cooldown()
                .map(|cooldown| cooldown.as_secs())
                .unwrap_or(0),
            max_consecutive_interruptions: DEFAULT_MAX_CONSECUTIVE_INTERRUPTIONS,
        }
    }
}

/// Why a policy is unusable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TriggerPolicyError {
    /// `max_attempts` was zero.
    #[error("max_attempts must be at least 1")]
    ZeroAttempts,
    /// `max_runs_per_resource` was zero.
    #[error("max_runs_per_resource must be at least 1")]
    ZeroRunBudget,
    /// `max_consecutive_interruptions` was zero.
    #[error("max_consecutive_interruptions must be at least 1")]
    ZeroInterruptionCap,
}

/// What the core decided for one Candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerDecision {
    /// Start a Run, as the given 1-based Attempt on the candidate fingerprint.
    Fire {
        /// Attempt number for the current StateFingerprint.
        attempt: u32,
    },
    /// Do not start a Run, for the given reason.
    Skip(SkipReason),
}

/// Why the core decided not to fire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipReason {
    /// An active Run already holds the execution slot.
    SlotBusy,
    /// This StateFingerprint already produced a successful Run.
    ///
    /// A Run that completed with a failed `after_success` hook counts: the
    /// agent already did its work and must not be retried.
    AlreadySucceeded,
    /// This StateFingerprint was cancelled by a human.
    Cancelled,
    /// Consecutive `Interrupted` Runs on this StateFingerprint reached the cap.
    InterruptedLoop {
        /// Trailing consecutive `Interrupted` Runs for this StateFingerprint.
        interruptions: u32,
        /// Consecutive `Interrupted` Runs allowed for this StateFingerprint.
        max_interruptions: u32,
    },
    /// Failed and timed-out Attempts on this StateFingerprint reached the cap.
    AttemptsExhausted {
        /// Attempts already consumed.
        attempts: u32,
        /// Attempts allowed.
        max_attempts: u32,
    },
    /// The resource already consumed its whole Run budget.
    ResourceBudgetExhausted {
        /// Non-interrupted Runs already recorded for the resource.
        total_runs: u32,
        /// Runs allowed for the resource.
        max_runs_per_resource: u32,
    },
    /// The latest terminal Run is too recent.
    InCooldown {
        /// Earliest time, in seconds since the epoch, when firing is allowed.
        until: u64,
    },
}

/// Decide whether to fire, in this order:
///
/// 1. the execution slot is free;
/// 2. the current StateFingerprint did not already succeed or get cancelled;
/// 3. its trailing consecutive `Interrupted` Runs are below
///    `max_consecutive_interruptions`;
/// 4. its failed Attempts are below `max_attempts`;
/// 5. the resource still has Run budget;
/// 6. the Cooldown after the latest terminal Run that is not `Interrupted`
///    has elapsed.
///
/// A new StateFingerprint starts a fresh Attempt count and an empty
/// interruption streak. An `Interrupted` Run consumes neither an Attempt nor
/// Run budget, and never anchors a Cooldown, but consecutive `Interrupted` Runs
/// on the same StateFingerprint are capped so a Run that reliably crashes the
/// Daemon cannot start forever. Any other terminal Run on that
/// StateFingerprint resets the streak.
///
/// `budget_reset_at` is the latest durable budget reset marker for this
/// Playbook and ResourceKey, when one exists. Only Runs started at or after
/// that instant count toward `max_runs_per_resource`, and only those Runs
/// contribute to the consecutive-interruption streak. A reset marker does not
/// clear an already succeeded or cancelled StateFingerprint, consumed
/// Attempts, or a Cooldown anchored by an older terminal Run.
///
/// Cron keeps one stable `cron:<playbook>` ResourceKey across occurrences: its
/// Run budget is scoped to the Candidate's StateFingerprint, so every
/// occurrence gets its own `max_runs_per_resource`. Jira and GitLab keep one
/// lifetime budget across every fingerprint of the resource.
pub fn decide(
    candidate: &Candidate,
    policy: TriggerPolicy,
    now: u64,
    has_active_run: bool,
    history: &[Run],
    budget_reset_at: Option<u64>,
) -> TriggerDecision {
    let mut scoped: Vec<&Run> = history
        .iter()
        .filter(|run| run.resource_key() == &candidate.resource_key)
        .collect();
    scoped.sort_by_key(|run| run.started_at());

    if has_active_run || scoped.iter().any(|run| run.state().is_active()) {
        return TriggerDecision::Skip(SkipReason::SlotBusy);
    }

    let same_fingerprint: Vec<&Run> = scoped
        .iter()
        .copied()
        .filter(|run| run.state_fingerprint() == &candidate.state_fingerprint)
        .collect();

    match latest_terminal(&same_fingerprint).map(|run| run.state()) {
        Some(RunState::Succeeded { .. } | RunState::CompletedWithHookError { .. }) => {
            return TriggerDecision::Skip(SkipReason::AlreadySucceeded);
        }
        Some(RunState::Cancelled { .. }) => {
            return TriggerDecision::Skip(SkipReason::Cancelled);
        }
        _ => {}
    }

    let interruption_history: Vec<&Run> = same_fingerprint
        .iter()
        .copied()
        .filter(|run| started_at_or_after_reset(run, budget_reset_at))
        .collect();
    let interruptions = trailing_interruptions(&interruption_history);
    if interruptions >= policy.max_consecutive_interruptions {
        return TriggerDecision::Skip(SkipReason::InterruptedLoop {
            interruptions,
            max_interruptions: policy.max_consecutive_interruptions,
        });
    }

    let attempts = same_fingerprint
        .iter()
        .filter(|run| {
            matches!(
                run.state(),
                RunState::Failed { .. } | RunState::TimedOut { .. }
            )
        })
        .count() as u32;
    if attempts >= policy.max_attempts {
        return TriggerDecision::Skip(SkipReason::AttemptsExhausted {
            attempts,
            max_attempts: policy.max_attempts,
        });
    }

    // Cron's stable ResourceKey makes every occurrence share one history; the
    // fingerprint is the occurrence identity, so budget each occurrence on its
    // own. Jira and GitLab keep the lifetime budget across all fingerprints.
    let budgeted: Vec<&Run> = if candidate.resource_key.namespace() == "cron" {
        &same_fingerprint
    } else {
        &scoped
    }
    .iter()
    .copied()
    .filter(|run| started_at_or_after_reset(run, budget_reset_at))
    .collect();
    let total_runs = budgeted
        .iter()
        .filter(|run| !matches!(run.state(), RunState::Interrupted { .. }))
        .count() as u32;
    if total_runs >= policy.max_runs_per_resource {
        return TriggerDecision::Skip(SkipReason::ResourceBudgetExhausted {
            total_runs,
            max_runs_per_resource: policy.max_runs_per_resource,
        });
    }

    if let Some(run) = latest_cooldown_anchor(&scoped)
        && let Some(ended_at) = run.state().ended_at()
        && now.saturating_sub(ended_at) < policy.cooldown_secs
    {
        return TriggerDecision::Skip(SkipReason::InCooldown {
            until: ended_at.saturating_add(policy.cooldown_secs),
        });
    }

    TriggerDecision::Fire {
        attempt: attempts + 1,
    }
}

/// Whether a Run is included by an optional budget reset marker.
///
/// A marker includes the instant it was recorded: Runs started exactly at
/// `reset_at` count, while older Runs are excluded from the budget and the
/// consecutive-interruption streak.
fn started_at_or_after_reset(run: &Run, reset_at: Option<u64>) -> bool {
    reset_at.is_none_or(|reset_at| run.started_at() >= reset_at)
}

fn latest_terminal<'a>(runs: &[&'a Run]) -> Option<&'a Run> {
    runs.iter()
        .rev()
        .copied()
        .find(|run| run.state().is_terminal())
}

/// How many `Interrupted` Runs trail this StateFingerprint's start-ordered
/// history without another terminal Run in between.
fn trailing_interruptions(runs: &[&Run]) -> u32 {
    runs.iter()
        .rev()
        .take_while(|run| matches!(run.state(), RunState::Interrupted { .. }))
        .count() as u32
}

/// The latest terminal Run that may anchor a Cooldown.
///
/// An `Interrupted` Run records when a crashed daemon was recovered, not when
/// the resource last did work: it must never start a Cooldown.
fn latest_cooldown_anchor<'a>(runs: &[&'a Run]) -> Option<&'a Run> {
    runs.iter().rev().copied().find(|run| {
        run.state().is_terminal() && !matches!(run.state(), RunState::Interrupted { .. })
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::domain::ids::{ResourceKey, RunId, StateFingerprint};
    use crate::domain::playbook::RunnerKind;
    use crate::domain::run::{ActivePhase, FailurePhase, Run, RunSpec, RunState, StartPhase};

    fn key() -> ResourceKey {
        ResourceKey::jira("SAM-1").unwrap()
    }

    fn candidate(fingerprint: &str) -> Candidate {
        Candidate::new(
            key(),
            StateFingerprint::new(fingerprint).unwrap(),
            vec!["ci_failed".to_owned()],
            BTreeMap::new(),
            String::new(),
        )
    }

    fn policy(max_attempts: u32, max_runs: u32, cooldown_secs: u64) -> TriggerPolicy {
        TriggerPolicy::new(max_attempts, max_runs, cooldown_secs).unwrap()
    }

    fn run(sequence: usize, fingerprint: &str, state: RunState) -> Run {
        run_for(key(), sequence, fingerprint, state)
    }

    fn run_for(resource: ResourceKey, sequence: usize, fingerprint: &str, state: RunState) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(format!("run-{sequence}")).unwrap(),
                playbook: "implement-ticket",
                runner_kind: RunnerKind::Opencode,
                harness_session_id: None,
                resource_key: resource,
                state_fingerprint: StateFingerprint::new(fingerprint).unwrap(),
                started_at: 100 + sequence as u64,
                tokens: None,
                cost: None,
            },
            state,
        )
        .unwrap()
    }

    fn cron_candidate(fingerprint: &str) -> Candidate {
        Candidate::new(
            ResourceKey::cron("deploy").unwrap(),
            StateFingerprint::new(fingerprint).unwrap(),
            vec!["cron schedule due".to_owned()],
            BTreeMap::new(),
            String::new(),
        )
    }

    fn cron_run(sequence: usize, fingerprint: &str, state: RunState) -> Run {
        run_for(
            ResourceKey::cron("deploy").unwrap(),
            sequence,
            fingerprint,
            state,
        )
    }

    fn cron_succeeded(sequence: usize, fingerprint: &str) -> Run {
        cron_run(
            sequence,
            fingerprint,
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        )
    }

    fn cron_failed(sequence: usize, fingerprint: &str) -> Run {
        cron_run(
            sequence,
            fingerprint,
            RunState::Failed {
                ended_at: 200,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        )
    }

    fn failed(sequence: usize, fingerprint: &str) -> Run {
        run(
            sequence,
            fingerprint,
            RunState::Failed {
                ended_at: 200,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        )
    }

    fn timed_out(sequence: usize, fingerprint: &str) -> Run {
        run(
            sequence,
            fingerprint,
            RunState::TimedOut {
                ended_at: 200,
                phase: FailurePhase::Runner,
            },
        )
    }

    fn interrupted(sequence: usize, fingerprint: &str) -> Run {
        run(
            sequence,
            fingerprint,
            RunState::Interrupted { ended_at: 200 },
        )
    }

    fn succeeded(sequence: usize, fingerprint: &str) -> Run {
        run(
            sequence,
            fingerprint,
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        )
    }

    fn terminal_at(sequence: usize, fingerprint: &str, started_at: u64, state: RunState) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(format!("run-{sequence}")).unwrap(),
                playbook: "implement-ticket",
                runner_kind: RunnerKind::Opencode,
                harness_session_id: None,
                resource_key: key(),
                state_fingerprint: StateFingerprint::new(fingerprint).unwrap(),
                started_at,
                tokens: None,
                cost: None,
            },
            state,
        )
        .unwrap()
    }

    #[test]
    fn fires_first_attempt_for_a_new_fingerprint() {
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &[],
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn fires_a_second_attempt_after_one_failure() {
        let history = [failed(1, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 2 });
    }

    #[test]
    fn fires_a_third_attempt_after_failure_and_timeout() {
        let history = [failed(1, "fp-a"), timed_out(2, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 3 });
    }

    #[test]
    fn skips_when_attempts_are_exhausted() {
        let history = [failed(1, "fp-a"), timed_out(2, "fp-a"), failed(3, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::AttemptsExhausted {
                attempts: 3,
                max_attempts: 3
            })
        );
    }

    #[test]
    fn a_single_attempt_budget_is_exhausted_by_one_failure() {
        let history = [failed(1, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(1, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::AttemptsExhausted {
                attempts: 1,
                max_attempts: 1
            })
        );
    }

    #[test]
    fn skips_an_already_succeeded_fingerprint() {
        let history = [succeeded(1, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
    }

    #[test]
    fn a_hook_error_does_not_retry_the_agent() {
        let history = [run(
            1,
            "fp-a",
            RunState::CompletedWithHookError {
                ended_at: 200,
                summary: None,
                hook_error: "after_success exited 1".to_owned(),
            },
        )];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
    }

    #[test]
    fn skips_a_cancelled_fingerprint() {
        let history = [run(1, "fp-a", RunState::Cancelled { ended_at: 200 })];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Skip(SkipReason::Cancelled));
    }

    #[test]
    fn a_cancelled_run_does_not_consume_an_attempt_on_another_fingerprint() {
        let history = [run(1, "fp-a", RunState::Cancelled { ended_at: 200 })];
        let decision = decide(
            &candidate("fp-b"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn a_new_fingerprint_resets_the_attempt_count() {
        let history = [failed(1, "fp-a"), succeeded(2, "fp-a")];
        let decision = decide(
            &candidate("fp-b"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn an_interrupted_run_does_not_consume_an_attempt() {
        let history = [run(1, "fp-a", RunState::Interrupted { ended_at: 200 })];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn two_consecutive_interruptions_still_fire_without_consuming_an_attempt() {
        let history = [interrupted(1, "fp-a"), interrupted(2, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn three_consecutive_interruptions_reach_the_default_cap() {
        let history = [
            interrupted(1, "fp-a"),
            interrupted(2, "fp-a"),
            interrupted(3, "fp-a"),
        ];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::InterruptedLoop {
                interruptions: 3,
                max_interruptions: DEFAULT_MAX_CONSECUTIVE_INTERRUPTIONS,
            })
        );
    }

    #[test]
    fn a_failed_run_resets_the_interruption_streak_and_consumes_an_attempt() {
        let history = [
            interrupted(1, "fp-a"),
            interrupted(2, "fp-a"),
            interrupted(3, "fp-a"),
            failed(4, "fp-a"),
        ];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 2 });
    }

    #[test]
    fn success_after_interruptions_returns_already_succeeded() {
        let history = [
            interrupted(1, "fp-a"),
            interrupted(2, "fp-a"),
            interrupted(3, "fp-a"),
            succeeded(4, "fp-a"),
        ];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
    }

    #[test]
    fn a_new_fingerprint_resets_the_interruption_streak() {
        let history = [
            interrupted(1, "fp-a"),
            interrupted(2, "fp-a"),
            interrupted(3, "fp-a"),
        ];
        let decision = decide(
            &candidate("fp-b"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn an_interrupted_run_after_a_failure_keeps_the_attempt_count() {
        let history = [failed(1, "fp-a"), interrupted(2, "fp-a")];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 2 });
    }

    #[test]
    fn an_interrupted_run_keeps_a_failed_cooldown_anchor() {
        let failed_run = terminal_at(
            1,
            "fp-a",
            100,
            RunState::Failed {
                ended_at: 150,
                phase: FailurePhase::Runner,
                error: "boom".to_owned(),
            },
        );
        let interrupted_run = terminal_at(2, "fp-a", 160, RunState::Interrupted { ended_at: 190 });
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 100),
            200,
            false,
            &[failed_run, interrupted_run],
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::InCooldown { until: 250 })
        );
    }

    #[test]
    fn a_custom_interruption_cap_skips_at_the_boundary() {
        let policy = policy(3, 10, 0)
            .with_max_consecutive_interruptions(2)
            .unwrap();

        let one = [interrupted(1, "fp-a")];
        assert_eq!(
            decide(&candidate("fp-a"), policy, 1_000, false, &one, None),
            TriggerDecision::Fire { attempt: 1 }
        );

        let two = [interrupted(1, "fp-a"), interrupted(2, "fp-a")];
        assert_eq!(
            decide(&candidate("fp-a"), policy, 1_000, false, &two, None),
            TriggerDecision::Skip(SkipReason::InterruptedLoop {
                interruptions: 2,
                max_interruptions: 2,
            })
        );
    }

    #[test]
    fn the_interruption_cap_precedes_attempts_and_cooldown() {
        let history = [
            terminal_at(
                1,
                "fp-a",
                100,
                RunState::Failed {
                    ended_at: 110,
                    phase: FailurePhase::Runner,
                    error: "boom".to_owned(),
                },
            ),
            terminal_at(2, "fp-a", 120, RunState::Interrupted { ended_at: 130 }),
            terminal_at(3, "fp-a", 140, RunState::Interrupted { ended_at: 150 }),
            terminal_at(4, "fp-a", 160, RunState::Interrupted { ended_at: 170 }),
        ];
        let decision = decide(
            &candidate("fp-a"),
            policy(1, 10, 1_000),
            180,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::InterruptedLoop {
                interruptions: 3,
                max_interruptions: 3,
            })
        );
    }

    #[test]
    fn skips_when_the_execution_slot_is_busy() {
        let decision = decide(&candidate("fp-a"), policy(3, 10, 0), 1_000, true, &[], None);
        assert_eq!(decision, TriggerDecision::Skip(SkipReason::SlotBusy));
    }

    #[test]
    fn skips_when_the_history_holds_an_active_run() {
        let history = [run(
            1,
            "fp-a",
            RunState::Active {
                phase: ActivePhase::Executing,
            },
        )];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Skip(SkipReason::SlotBusy));
    }

    #[test]
    fn skips_when_the_resource_budget_is_exhausted() {
        let history = [succeeded(1, "fp-a"), succeeded(2, "fp-b")];
        let decision = decide(
            &candidate("fp-c"),
            policy(3, 2, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::ResourceBudgetExhausted {
                total_runs: 2,
                max_runs_per_resource: 2
            })
        );
    }

    #[test]
    fn interrupted_runs_do_not_consume_the_resource_budget() {
        let history = [
            run(1, "fp-a", RunState::Interrupted { ended_at: 200 }),
            failed(2, "fp-a"),
        ];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 2, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 2 });
    }

    #[test]
    fn cron_occurrences_each_get_their_own_run_budget() {
        let policy = policy(3, 10, 0);
        let mut history = Vec::new();

        for occurrence in 0..15 {
            let fingerprint = format!("cron-occurrence-{occurrence}");
            let decision = decide(
                &cron_candidate(&fingerprint),
                policy,
                1_000,
                false,
                &history,
                None,
            );
            assert_eq!(
                decision,
                TriggerDecision::Fire { attempt: 1 },
                "occurrence {occurrence} must fire even though earlier occurrences consumed the stable resource"
            );
            history.push(cron_succeeded(occurrence, &fingerprint));
        }
    }

    #[test]
    fn cron_attempts_and_success_dedupe_stay_inside_one_occurrence() {
        let policy = policy(3, 10, 0);
        let mut history = Vec::new();

        assert_eq!(
            decide(
                &cron_candidate("cron-fp-1"),
                policy,
                1_000,
                false,
                &history,
                None
            ),
            TriggerDecision::Fire { attempt: 1 }
        );

        history.push(cron_failed(1, "cron-fp-1"));
        assert_eq!(
            decide(
                &cron_candidate("cron-fp-1"),
                policy,
                1_000,
                false,
                &history,
                None
            ),
            TriggerDecision::Fire { attempt: 2 },
            "a failure on the current occurrence consumes one Attempt"
        );

        history.push(cron_succeeded(2, "cron-fp-1"));
        assert_eq!(
            decide(
                &cron_candidate("cron-fp-1"),
                policy,
                1_000,
                false,
                &history,
                None
            ),
            TriggerDecision::Skip(SkipReason::AlreadySucceeded),
            "a successful occurrence is not retried"
        );

        assert_eq!(
            decide(
                &cron_candidate("cron-fp-2"),
                policy,
                1_000,
                false,
                &history,
                None
            ),
            TriggerDecision::Fire { attempt: 1 },
            "the next occurrence starts with a fresh Attempt count"
        );
    }

    #[test]
    fn lifetime_run_budget_still_covers_jira_and_gitlab_resources() {
        let policy = policy(3, 10, 0);
        let resources = [
            ResourceKey::jira("SAM-1").unwrap(),
            ResourceKey::gitlab_mr("group/project", 7).unwrap(),
        ];

        for resource in resources {
            let history: Vec<Run> = (0..10)
                .map(|sequence| {
                    run_for(
                        resource.clone(),
                        sequence,
                        &format!("state-{sequence}"),
                        RunState::Succeeded {
                            ended_at: 200,
                            summary: None,
                        },
                    )
                })
                .collect();
            let mut candidate = candidate("state-final");
            candidate.resource_key = resource.clone();

            assert_eq!(
                decide(&candidate, policy, 1_000, false, &history, None),
                TriggerDecision::Skip(SkipReason::ResourceBudgetExhausted {
                    total_runs: 10,
                    max_runs_per_resource: 10
                }),
                "{resource} must keep one lifetime Run budget"
            );
        }
    }

    #[test]
    fn skips_during_the_cooldown() {
        let history = [succeeded(1, "fp-a")];
        let decision = decide(
            &candidate("fp-b"),
            policy(3, 10, 60),
            250,
            false,
            &history,
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::InCooldown { until: 260 })
        );
    }

    #[test]
    fn fires_once_the_cooldown_elapsed() {
        let history = [succeeded(1, "fp-a")];
        let decision = decide(
            &candidate("fp-b"),
            policy(3, 10, 60),
            260,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn cooldown_ignores_an_interrupted_run() {
        let older = terminal_at(
            1,
            "fp-a",
            10,
            RunState::Succeeded {
                ended_at: 20,
                summary: None,
            },
        );
        let newer = terminal_at(2, "fp-b", 100, RunState::Interrupted { ended_at: 150 });
        let decision = decide(
            &candidate("fp-c"),
            policy(3, 10, 100),
            200,
            false,
            &[older, newer],
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Fire { attempt: 1 },
            "a crash recovery must not start a Cooldown"
        );
    }

    #[test]
    fn an_interrupted_run_does_not_mask_an_older_cooldown() {
        let older = terminal_at(
            1,
            "fp-a",
            100,
            RunState::Succeeded {
                ended_at: 150,
                summary: None,
            },
        );
        let newer = terminal_at(2, "fp-b", 180, RunState::Interrupted { ended_at: 190 });
        let decision = decide(
            &candidate("fp-c"),
            policy(3, 10, 100),
            200,
            false,
            &[older, newer],
            None,
        );
        assert_eq!(
            decision,
            TriggerDecision::Skip(SkipReason::InCooldown { until: 250 })
        );
    }

    #[test]
    fn ignores_runs_of_another_resource() {
        let other = ResourceKey::gitlab_mr("group/project", 7).unwrap();
        let history = [Run::restore(
            RunSpec {
                id: RunId::new("run-other").unwrap(),
                playbook: "implement-ticket",
                runner_kind: RunnerKind::Opencode,
                harness_session_id: None,
                resource_key: other,
                state_fingerprint: StateFingerprint::new("fp-a").unwrap(),
                started_at: 100,
                tokens: None,
                cost: None,
            },
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        )
        .unwrap()];
        let decision = decide(
            &candidate("fp-a"),
            policy(3, 10, 0),
            1_000,
            false,
            &history,
            None,
        );
        assert_eq!(decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn start_phase_is_usable_from_a_decision_test() {
        let mut run = Run::start(
            RunSpec {
                id: RunId::new("run-x").unwrap(),
                playbook: "implement-ticket",
                runner_kind: RunnerKind::Opencode,
                harness_session_id: None,
                resource_key: key(),
                state_fingerprint: StateFingerprint::new("fp-a").unwrap(),
                started_at: 1,
                tokens: None,
                cost: None,
            },
            StartPhase::HookBefore,
        );
        run.enter_executing().unwrap();
        assert_eq!(run.state().phase(), Some(ActivePhase::Executing));
    }

    #[test]
    fn a_budget_reset_excludes_runs_started_before_the_marker() {
        let history = [succeeded(1, "fp-a"), succeeded(2, "fp-b")];
        let candidate = candidate("fp-c");
        assert_eq!(
            decide(
                &candidate,
                policy(3, 2, 0),
                1_000,
                false,
                &history,
                Some(103)
            ),
            TriggerDecision::Fire { attempt: 1 }
        );
        assert_eq!(
            decide(
                &candidate,
                policy(3, 1, 0),
                1_000,
                false,
                &history,
                Some(102)
            ),
            TriggerDecision::Skip(SkipReason::ResourceBudgetExhausted {
                total_runs: 1,
                max_runs_per_resource: 1
            }),
            "a Run started at the reset instant still counts"
        );
    }

    #[test]
    fn a_budget_reset_clears_the_interrupted_loop_streak() {
        let history = [
            failed(1, "fp-a"),
            terminal_at(2, "fp-a", 102, RunState::Interrupted { ended_at: 200 }),
            terminal_at(3, "fp-a", 103, RunState::Interrupted { ended_at: 200 }),
            terminal_at(4, "fp-a", 104, RunState::Interrupted { ended_at: 200 }),
        ];
        let candidate = candidate("fp-a");
        assert_eq!(
            decide(&candidate, policy(3, 10, 0), 1_000, false, &history, None),
            TriggerDecision::Skip(SkipReason::InterruptedLoop {
                interruptions: 3,
                max_interruptions: 3
            })
        );
        assert_eq!(
            decide(
                &candidate,
                policy(3, 10, 0),
                1_000,
                false,
                &history,
                Some(105)
            ),
            TriggerDecision::Fire { attempt: 2 },
            "a reset after the streak clears it while keeping the failed Attempt"
        );

        let post_reset = [
            terminal_at(1, "fp-a", 110, RunState::Interrupted { ended_at: 200 }),
            terminal_at(2, "fp-a", 120, RunState::Interrupted { ended_at: 200 }),
            terminal_at(3, "fp-a", 130, RunState::Interrupted { ended_at: 200 }),
        ];
        assert_eq!(
            decide(
                &candidate,
                policy(3, 10, 0),
                1_000,
                false,
                &post_reset,
                Some(105)
            ),
            TriggerDecision::Skip(SkipReason::InterruptedLoop {
                interruptions: 3,
                max_interruptions: 3
            })
        );
    }

    #[test]
    fn a_budget_reset_keeps_success_dedupe_and_attempt_limits() {
        let succeeded_history = [succeeded(1, "fp-a")];
        assert_eq!(
            decide(
                &candidate("fp-a"),
                policy(3, 10, 0),
                1_000,
                false,
                &succeeded_history,
                Some(500)
            ),
            TriggerDecision::Skip(SkipReason::AlreadySucceeded)
        );
        let failed_history = [failed(1, "fp-a")];
        assert_eq!(
            decide(
                &candidate("fp-a"),
                policy(1, 10, 0),
                1_000,
                false,
                &failed_history,
                Some(500)
            ),
            TriggerDecision::Skip(SkipReason::AttemptsExhausted {
                attempts: 1,
                max_attempts: 1
            })
        );
    }

    #[test]
    fn policies_refuse_zero_limits() {
        assert_eq!(
            TriggerPolicy::new(0, 10, 0),
            Err(TriggerPolicyError::ZeroAttempts)
        );
        assert_eq!(
            TriggerPolicy::new(3, 0, 0),
            Err(TriggerPolicyError::ZeroRunBudget)
        );
        assert_eq!(
            policy(3, 10, 0).with_max_consecutive_interruptions(0),
            Err(TriggerPolicyError::ZeroInterruptionCap)
        );
    }

    #[test]
    fn policy_getters_expose_the_limits() {
        let policy = policy(2, 5, 30);
        assert_eq!(policy.max_attempts(), 2);
        assert_eq!(policy.max_runs_per_resource(), 5);
        assert_eq!(policy.cooldown_secs(), 30);
        assert_eq!(
            policy.max_consecutive_interruptions(),
            DEFAULT_MAX_CONSECUTIVE_INTERRUPTIONS
        );
    }

    #[test]
    fn for_playbook_reads_the_playbook_and_config_limits() {
        let playbook = Playbook::parse(
            "---\nname: deploy\nrunner: shell\n\
             on:\n  - source: cron\n    schedule: \"0 * * * *\"\n\
             max_attempts: 2\ncooldown: 90s\n---\necho hi\n",
        )
        .unwrap();
        let config =
            Config::parse("identity:\n  persona: bot\nlimits:\n  max_runs_per_resource: 5\n")
                .unwrap();

        let policy = TriggerPolicy::for_playbook(&playbook, &config);

        assert_eq!(policy.max_attempts(), 2);
        assert_eq!(policy.max_runs_per_resource(), 5);
        assert_eq!(policy.cooldown_secs(), 90);
        assert_eq!(
            policy.max_consecutive_interruptions(),
            DEFAULT_MAX_CONSECUTIVE_INTERRUPTIONS
        );
    }
}

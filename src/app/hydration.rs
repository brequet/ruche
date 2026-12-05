//! Deterministic, orchestration-owned Hydration of agent context.
//!
//! Before a Harness starts, the orchestrator prefetches what an agent needs:
//! the resource being worked on, its past Runs, the Correlations linked to it
//! and the configured repositories. This module turns those domain values into
//! stable Markdown, injected into the agent prompt as `{{context.hydrated}}`.
//!
//! Ordering is explicit: Runs by start time then id, Correlations by their
//! endpoints, repositories in configured order. The same inputs therefore
//! always produce byte-identical output.
//!
//! A Run line is `- <id> (<playbook>): <state>, started <started_at>`, then
//! `, ended ...`, `, summary: ...` and `, error: ...` when present. A Run that
//! ended with a success-hook failure renders `, hook_error: ...` instead of
//! `error:`, keeping a runner failure distinct from a failed hook.
//!
//! Rendering the `{{context.hydrated}}` placeholder itself and reporting
//! usage, tokens or cost are out of scope.

use std::fmt::Write as _;

use crate::domain::{Correlation, RepoEntry, ResourceKey, Run, RunState};

/// Deterministic context for one resource, assembled before a Harness starts.
pub struct Hydration<'a> {
    resource_key: &'a ResourceKey,
    runs: &'a [Run],
    correlations: &'a [Correlation],
    repos: &'a [RepoEntry],
}

impl<'a> Hydration<'a> {
    /// Assemble the Hydration for one resource.
    pub fn new(
        resource_key: &'a ResourceKey,
        runs: &'a [Run],
        correlations: &'a [Correlation],
        repos: &'a [RepoEntry],
    ) -> Self {
        Self {
            resource_key,
            runs,
            correlations,
            repos,
        }
    }

    /// Render the Markdown injected as `{{context.hydrated}}`.
    pub fn render(&self) -> String {
        let mut output = String::new();
        self.render_resource(&mut output);
        self.render_runs(&mut output);
        self.render_correlations(&mut output);
        self.render_repositories(&mut output);
        output
    }

    fn render_resource(&self, output: &mut String) {
        section(output, "Resource");
        let _ = writeln!(output, "- {}", self.resource_key);
    }

    fn render_runs(&self, output: &mut String) {
        section(output, "Past runs");
        if self.runs.is_empty() {
            render_none(output);
            return;
        }

        let mut runs: Vec<&Run> = self.runs.iter().collect();
        runs.sort_by(|left, right| {
            left.started_at()
                .cmp(&right.started_at())
                .then_with(|| left.id().cmp(right.id()))
        });

        for run in runs {
            let _ = write!(
                output,
                "- {} ({}): {}, started {}",
                run.id(),
                run.playbook(),
                run.state().label(),
                run.started_at()
            );
            if let Some(ended_at) = run.state().ended_at() {
                let _ = write!(output, ", ended {ended_at}");
            }
            match run.state() {
                RunState::Succeeded { summary, .. }
                | RunState::CompletedWithHookError { summary, .. } => {
                    if let Some(summary) = summary {
                        let _ = write!(output, ", summary: {summary}");
                    }
                }
                _ => {}
            }
            match run.state() {
                RunState::Failed { error, .. } => {
                    let _ = write!(output, ", error: {error}");
                }
                RunState::CompletedWithHookError { hook_error, .. } => {
                    let _ = write!(output, ", hook_error: {hook_error}");
                }
                _ => {}
            }
            output.push('\n');

            if matches!(run.state(), RunState::Interrupted { .. }) {
                render_interrupted_warning(output, run.harness_session_id());
            }
        }
    }

    fn render_correlations(&self, output: &mut String) {
        section(output, "Correlations");
        if self.correlations.is_empty() {
            render_none(output);
            return;
        }

        let mut correlations: Vec<&Correlation> = self.correlations.iter().collect();
        correlations.sort_by_cached_key(|correlation| {
            (correlation.from.to_string(), correlation.to.to_string())
        });

        for correlation in correlations {
            let _ = writeln!(output, "- {} -> {}", correlation.from, correlation.to);
        }
    }

    fn render_repositories(&self, output: &mut String) {
        section(output, "Repositories");
        if self.repos.is_empty() {
            render_none(output);
            return;
        }

        for repo in self.repos {
            let _ = write!(output, "- {}: {}", repo.name(), repo.path());
            if !repo.description().is_empty() {
                let _ = write!(output, " — {}", repo.description());
            }
            output.push('\n');
        }
    }
}

fn render_interrupted_warning(output: &mut String, harness_session_id: Option<&str>) {
    match harness_session_id.filter(|session_id| !session_id.trim().is_empty()) {
        Some(session_id) => {
            let _ = writeln!(
                output,
                "  WARNING: this run was interrupted; resume harness session `{session_id}` instead of starting a new one."
            );
        }
        None => {
            let _ = writeln!(
                output,
                "  WARNING: this run was interrupted; no harness session was recorded."
            );
        }
    }
}

fn section(output: &mut String, title: &str) {
    if !output.is_empty() {
        output.push('\n');
    }
    output.push_str("## ");
    output.push_str(title);
    output.push_str("\n\n");
}

fn render_none(output: &mut String) {
    output.push_str("- none\n");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ActivePhase, Config, FailurePhase, RunId, RunSpec, StateFingerprint};

    const PLAYBOOK: &str = "implement-ticket";

    fn key() -> ResourceKey {
        ResourceKey::jira("SAM-123").unwrap()
    }

    fn run(id: &str, started_at: u64, state: RunState) -> Run {
        restore_run(id, started_at, None, state)
    }

    fn restore_run(
        id: &str,
        started_at: u64,
        harness_session_id: Option<&str>,
        state: RunState,
    ) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(id).unwrap(),
                playbook: PLAYBOOK,
                runner_kind: "opencode",
                harness_session_id,
                resource_key: key(),
                state_fingerprint: StateFingerprint::new("fp-1").unwrap(),
                started_at,
                tokens: None,
                cost: None,
            },
            state,
        )
    }

    fn repos() -> Vec<RepoEntry> {
        Config::parse(
            "identity:\n  persona: bot\nrepos:\n  - name: backend\n    path: /srv/backend\n    description: The backend service\n  - name: docs\n    path: /srv/docs\n",
        )
        .unwrap()
        .repos()
        .to_vec()
    }

    #[test]
    fn empty_inputs_render_every_section_as_none() {
        let rendered = Hydration::new(&key(), &[], &[], &[]).render();

        let expected = "\
## Resource

- jira:SAM-123

## Past runs

- none

## Correlations

- none

## Repositories

- none
";
        assert_eq!(rendered, expected);
    }

    #[test]
    fn renders_the_full_golden_context() {
        let runs = vec![
            run(
                "run-1",
                100,
                RunState::Failed {
                    ended_at: 120,
                    phase: FailurePhase::Runner,
                    error: "tests failed".to_owned(),
                },
            ),
            restore_run(
                "run-2",
                150,
                Some("ses-abc"),
                RunState::Interrupted { ended_at: 160 },
            ),
            run(
                "run-3",
                200,
                RunState::Succeeded {
                    ended_at: 260,
                    summary: Some("opened merge request !42".to_owned()),
                },
            ),
            run(
                "run-4",
                300,
                RunState::CompletedWithHookError {
                    ended_at: 340,
                    summary: Some("pushed".to_owned()),
                    hook_error: "after_success exited 1".to_owned(),
                },
            ),
        ];
        let correlations = vec![
            Correlation::new(key(), ResourceKey::gitlab_mr("group/project", 42).unwrap()),
            Correlation::new(key(), ResourceKey::gitlab_mr("group/project", 7).unwrap()),
        ];

        let rendered = Hydration::new(&key(), &runs, &correlations, &repos()).render();

        let expected = "\
## Resource

- jira:SAM-123

## Past runs

- run-1 (implement-ticket): failed, started 100, ended 120, error: tests failed
- run-2 (implement-ticket): interrupted, started 150, ended 160
  WARNING: this run was interrupted; resume harness session `ses-abc` instead of starting a new one.
- run-3 (implement-ticket): succeeded, started 200, ended 260, summary: opened merge request !42
- run-4 (implement-ticket): completed_with_hook_error, started 300, ended 340, summary: pushed, hook_error: after_success exited 1

## Correlations

- jira:SAM-123 -> gitlab:mr:group/project!42
- jira:SAM-123 -> gitlab:mr:group/project!7

## Repositories

- backend: /srv/backend — The backend service
- docs: /srv/docs
";
        assert_eq!(rendered, expected);
    }

    #[test]
    fn runs_and_correlations_render_sorted_whatever_the_input_order() {
        let early = run("run-early", 10, RunState::Cancelled { ended_at: 11 });
        let middle = run(
            "run-middle",
            20,
            RunState::Succeeded {
                ended_at: 21,
                summary: None,
            },
        );
        let late = run(
            "run-late",
            20,
            RunState::TimedOut {
                ended_at: 31,
                phase: FailurePhase::Runner,
            },
        );

        let first = Correlation::new(key(), ResourceKey::gitlab_mr("group/project", 7).unwrap());
        let second = Correlation::new(key(), ResourceKey::gitlab_mr("group/project", 42).unwrap());
        let third = Correlation::new(
            ResourceKey::cron("nightly").unwrap(),
            ResourceKey::jira("SAM-9").unwrap(),
        );

        let sorted_runs = [early.clone(), middle.clone(), late.clone()];
        let sorted_correlations = [third.clone(), second.clone(), first.clone()];
        let scrambled_runs = [late, early, middle];
        let scrambled_correlations = [second, third, first];

        let sorted = Hydration::new(&key(), &sorted_runs, &sorted_correlations, &[]).render();
        let scrambled =
            Hydration::new(&key(), &scrambled_runs, &scrambled_correlations, &[]).render();

        assert_eq!(sorted, scrambled);
        assert!(sorted.contains(
            "- run-early (implement-ticket): cancelled, started 10, ended 11\n\
             - run-late (implement-ticket): timed_out, started 20, ended 31\n\
             - run-middle (implement-ticket): succeeded, started 20, ended 21\n"
        ));
        assert!(sorted.contains(
            "- cron:nightly -> jira:SAM-9\n\
             - jira:SAM-123 -> gitlab:mr:group/project!42\n\
             - jira:SAM-123 -> gitlab:mr:group/project!7\n"
        ));
    }

    #[test]
    fn interrupted_run_without_a_session_says_so() {
        let runs = [run("run-1", 100, RunState::Interrupted { ended_at: 110 })];

        let rendered = Hydration::new(&key(), &runs, &[], &[]).render();

        assert!(
            rendered.contains(
                "  WARNING: this run was interrupted; no harness session was recorded.\n"
            )
        );
        assert!(!rendered.contains("resume harness session"));
    }

    #[test]
    fn interrupted_run_with_a_blank_session_says_no_session_was_recorded() {
        let runs = [restore_run(
            "run-1",
            100,
            Some("   "),
            RunState::Interrupted { ended_at: 110 },
        )];

        let rendered = Hydration::new(&key(), &runs, &[], &[]).render();

        assert!(rendered.contains("no harness session was recorded"));
        assert!(!rendered.contains("resume harness session"));
    }

    #[test]
    fn every_state_renders_its_label() {
        let runs = vec![
            run(
                "run-active",
                10,
                RunState::Active {
                    phase: ActivePhase::Executing,
                },
            ),
            run(
                "run-succeeded",
                20,
                RunState::Succeeded {
                    ended_at: 21,
                    summary: None,
                },
            ),
            run(
                "run-hook",
                30,
                RunState::CompletedWithHookError {
                    ended_at: 31,
                    summary: None,
                    hook_error: "hook failed".to_owned(),
                },
            ),
            run(
                "run-failed",
                40,
                RunState::Failed {
                    ended_at: 41,
                    phase: FailurePhase::Runner,
                    error: "runner failed".to_owned(),
                },
            ),
            run(
                "run-timeout",
                50,
                RunState::TimedOut {
                    ended_at: 51,
                    phase: FailurePhase::Runner,
                },
            ),
            run(
                "run-interrupted",
                60,
                RunState::Interrupted { ended_at: 61 },
            ),
            run("run-cancelled", 70, RunState::Cancelled { ended_at: 71 }),
        ];

        let rendered = Hydration::new(&key(), &runs, &[], &[]).render();

        for line in [
            "- run-active (implement-ticket): active, started 10\n",
            "- run-succeeded (implement-ticket): succeeded, started 20, ended 21\n",
            "- run-hook (implement-ticket): completed_with_hook_error, started 30, ended 31, hook_error: hook failed\n",
            "- run-failed (implement-ticket): failed, started 40, ended 41, error: runner failed\n",
            "- run-timeout (implement-ticket): timed_out, started 50, ended 51\n",
            "- run-interrupted (implement-ticket): interrupted, started 60, ended 61\n",
            "- run-cancelled (implement-ticket): cancelled, started 70, ended 71\n",
        ] {
            assert!(rendered.contains(line), "missing line `{line}`");
        }
    }

    #[test]
    fn repositories_keep_their_configured_order() {
        let configured = Config::parse(
            "identity:\n  persona: bot\nrepos:\n  - name: zeta\n    path: /srv/zeta\n    description: Last alphabetically\n  - name: alpha\n    path: /srv/alpha\n",
        )
        .unwrap();
        let repos = configured.repos();

        let rendered = Hydration::new(&key(), &[], &[], repos).render();

        let expected = "\
- zeta: /srv/zeta — Last alphabetically
- alpha: /srv/alpha
";
        assert!(rendered.ends_with(expected));
    }

    #[test]
    fn repeated_renders_are_identical() {
        let runs = vec![
            restore_run(
                "run-1",
                100,
                Some("ses-abc"),
                RunState::Interrupted { ended_at: 110 },
            ),
            run(
                "run-2",
                120,
                RunState::Succeeded {
                    ended_at: 130,
                    summary: Some("done".to_owned()),
                },
            ),
        ];
        let correlations = vec![Correlation::new(
            key(),
            ResourceKey::gitlab_mr("group/project", 42).unwrap(),
        )];
        let repos = repos();
        let resource_key = key();
        let hydration = Hydration::new(&resource_key, &runs, &correlations, &repos);

        let first = hydration.render();
        let second = hydration.render();
        let third = Hydration::new(&resource_key, &runs, &correlations, &repos).render();

        assert_eq!(first, second);
        assert_eq!(first, third);
    }
}

//! Read-only use case: what would the Daemon decide for these Candidates?
//!
//! Preview reads history through [`StorePort`] and time through [`Clock`], then
//! runs the same [`decide`] engine and [`render_agent_prompt`] path as a real
//! cycle. It never writes, never records an audit, never starts a Run and never
//! touches a Workspace.

use super::orchestrator::render_agent_prompt;
use super::ports::{Clock, StoreError, StorePort};
use crate::domain::{
    Candidate, Config, Playbook, RunnerKind, TemplateError, TriggerDecision, TriggerPolicy, decide,
};

/// The read-only outcome for one Candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidatePreview {
    /// The decision the Daemon would take.
    pub decision: TriggerDecision,
    /// The rendered prompt, present only when requested for a Harness Runner.
    ///
    /// A rendering failure is carried, not returned: one bad prompt must not
    /// hide the decision of the remaining Candidates.
    pub prompt: Option<Result<String, TemplateError>>,
}

/// Evaluate `decide` for every Candidate of `playbook`, without writing.
///
/// The execution slot is read once and each Candidate's history is read
/// against the same clock instant, so the report is a coherent snapshot.
/// Prompts are rendered only
/// for an `opencode` Playbook when `show_prompt` is set; their hydration spans
/// every Run of the resource, whichever Playbook produced it.
///
/// # Errors
///
/// Returns [`StoreError`] when the historical Runs, the active-slot state or
/// the Correlations of a resource cannot be read.
pub fn preview_candidates<S, C>(
    store: &S,
    clock: &C,
    playbook: &Playbook,
    candidates: &[Candidate],
    config: &Config,
    show_prompt: bool,
) -> Result<Vec<CandidatePreview>, StoreError>
where
    S: StorePort + ?Sized,
    C: Clock,
{
    let policy = TriggerPolicy::for_playbook(playbook, config);
    let now = clock.now_secs();
    let has_active_run = store.has_active_run()?;
    let mut previews = Vec::with_capacity(candidates.len());

    for candidate in candidates {
        let history = store.list_runs_for_resource(playbook.name(), &candidate.resource_key)?;
        let budget_reset_at =
            store.latest_budget_reset(playbook.name(), &candidate.resource_key)?;
        let decision = decide(
            candidate,
            policy,
            now,
            has_active_run,
            &history,
            budget_reset_at,
        );

        let prompt = if show_prompt && playbook.runner() == RunnerKind::Opencode {
            let prompt_runs = store.list_runs(None, Some(&candidate.resource_key))?;
            let correlations = store.list_correlations(&candidate.resource_key)?;
            Some(render_agent_prompt(
                playbook,
                candidate,
                config,
                &prompt_runs,
                &correlations,
            ))
        } else {
            None
        };

        previews.push(CandidatePreview { decision, prompt });
    }

    Ok(previews)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::domain::{
        Correlation, ResourceKey, Run, RunId, RunSpec, RunState, StateFingerprint, TriggerAudit,
    };

    #[derive(Debug, Default)]
    struct FakeStore {
        runs: Vec<Run>,
        correlations: Vec<Correlation>,
        active: bool,
        budget_reset_at: Option<u64>,
    }

    impl StorePort for FakeStore {
        fn recover_interrupted_runs(&mut self, _now: u64) -> Result<usize, StoreError> {
            Ok(0)
        }

        fn has_active_run(&self) -> Result<bool, StoreError> {
            Ok(self.active)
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

        fn list_runs(
            &self,
            playbook: Option<&str>,
            key: Option<&ResourceKey>,
        ) -> Result<Vec<Run>, StoreError> {
            Ok(self
                .runs
                .iter()
                .filter(|run| playbook.is_none_or(|name| run.playbook() == name))
                .filter(|run| key.is_none_or(|key| run.resource_key() == key))
                .cloned()
                .collect())
        }

        fn get_run(&self, id: &RunId) -> Result<Option<Run>, StoreError> {
            Ok(self.runs.iter().find(|run| run.id() == id).cloned())
        }

        fn save_run(&mut self, _run: &Run) -> Result<(), StoreError> {
            Err(StoreError::backend("preview is read-only"))
        }

        fn record_audit(&mut self, _audit: &TriggerAudit) -> Result<(), StoreError> {
            Err(StoreError::backend("preview is read-only"))
        }

        fn list_audits(&self, _playbook: Option<&str>) -> Result<Vec<TriggerAudit>, StoreError> {
            Ok(Vec::new())
        }

        fn record_budget_reset(
            &mut self,
            _playbook: &str,
            _key: &ResourceKey,
            _reset_at: u64,
        ) -> Result<(), StoreError> {
            Err(StoreError::backend("preview is read-only"))
        }

        fn latest_budget_reset(
            &self,
            _playbook: &str,
            _key: &ResourceKey,
        ) -> Result<Option<u64>, StoreError> {
            Ok(self.budget_reset_at)
        }

        fn save_correlation(&mut self, _correlation: &Correlation) -> Result<(), StoreError> {
            Err(StoreError::backend("preview is read-only"))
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

    struct FixedClock(u64);

    impl Clock for FixedClock {
        fn now_secs(&self) -> u64 {
            self.0
        }
    }

    fn config() -> Config {
        Config::parse("identity:\n  persona: ruche-bot\nlimits:\n  max_runs_per_resource: 4\n")
            .unwrap()
    }

    fn playbook() -> Playbook {
        Playbook::parse(
            "---\nname: deploy\nrunner: opencode\n\
             on:\n  - source: jira\n    jql: \"project = SAM\"\n\
             max_attempts: 2\n---\n# {{event.key}}\n\n{{context.hydrated}}\n",
        )
        .unwrap()
    }

    fn candidate(fingerprint: &str) -> Candidate {
        let mut payload = BTreeMap::new();
        payload.insert("key".to_owned(), "SAM-1".to_owned());
        Candidate::new(
            ResourceKey::jira("SAM-1").unwrap(),
            StateFingerprint::new(fingerprint).unwrap(),
            vec!["assigned".to_owned()],
            payload,
            String::new(),
        )
    }

    fn succeeded(candidate: &Candidate) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new("run-1").unwrap(),
                playbook: "deploy",
                runner_kind: RunnerKind::Opencode,
                harness_session_id: None,
                resource_key: candidate.resource_key.clone(),
                state_fingerprint: candidate.state_fingerprint.clone(),
                started_at: 100,
                tokens: None,
                cost: None,
            },
            RunState::Succeeded {
                ended_at: 200,
                summary: None,
            },
        )
        .unwrap()
    }

    #[test]
    fn a_new_fingerprint_fires_without_writing() {
        let store = FakeStore::default();
        let candidate = candidate("fp-a");

        let previews = preview_candidates(
            &store,
            &FixedClock(1_000),
            &playbook(),
            &[candidate],
            &config(),
            false,
        )
        .unwrap();

        assert_eq!(previews[0].decision, TriggerDecision::Fire { attempt: 1 });
        assert_eq!(previews[0].prompt, None);
    }

    #[test]
    fn a_successful_fingerprint_skips_from_history() {
        let candidate = candidate("fp-a");
        let store = FakeStore {
            runs: vec![succeeded(&candidate)],
            ..FakeStore::default()
        };

        let previews = preview_candidates(
            &store,
            &FixedClock(1_000),
            &playbook(),
            &[candidate],
            &config(),
            false,
        )
        .unwrap();

        assert_eq!(
            previews[0].decision,
            TriggerDecision::Skip(crate::domain::SkipReason::AlreadySucceeded)
        );
    }

    #[test]
    fn a_budget_reset_marker_unblocks_the_preview_decision() {
        let fresh = candidate("fp-new");
        let runs: Vec<Run> = (0..4)
            .map(|index| succeeded(&candidate(&format!("fp-old-{index}"))))
            .collect();
        let exhausted = FakeStore {
            runs: runs.clone(),
            ..FakeStore::default()
        };
        let previews = preview_candidates(
            &exhausted,
            &FixedClock(1_000),
            &playbook(),
            std::slice::from_ref(&fresh),
            &config(),
            false,
        )
        .unwrap();
        assert_eq!(
            previews[0].decision,
            TriggerDecision::Skip(crate::domain::SkipReason::ResourceBudgetExhausted {
                total_runs: 4,
                max_runs_per_resource: 4
            })
        );

        let reset = FakeStore {
            runs,
            budget_reset_at: Some(101),
            ..FakeStore::default()
        };
        let previews = preview_candidates(
            &reset,
            &FixedClock(1_000),
            &playbook(),
            &[fresh],
            &config(),
            false,
        )
        .unwrap();
        assert_eq!(previews[0].decision, TriggerDecision::Fire { attempt: 1 });
    }

    #[test]
    fn a_busy_slot_skips_every_candidate() {
        let store = FakeStore {
            active: true,
            ..FakeStore::default()
        };

        let previews = preview_candidates(
            &store,
            &FixedClock(1_000),
            &playbook(),
            &[candidate("fp-a"), candidate("fp-b")],
            &config(),
            false,
        )
        .unwrap();

        for preview in &previews {
            assert_eq!(
                preview.decision,
                TriggerDecision::Skip(crate::domain::SkipReason::SlotBusy)
            );
        }
    }

    #[test]
    fn a_requested_harness_prompt_is_rendered_from_resource_history() {
        let candidate = candidate("fp-a");
        let store = FakeStore {
            runs: vec![succeeded(&candidate)],
            ..FakeStore::default()
        };

        let previews = preview_candidates(
            &store,
            &FixedClock(1_000),
            &playbook(),
            &[candidate],
            &config(),
            true,
        )
        .unwrap();

        let prompt = previews[0].prompt.as_ref().unwrap().as_ref().unwrap();
        assert!(prompt.contains("# SAM-1"), "prompt was: {prompt}");
        assert!(
            prompt.contains("- run-1 (deploy): succeeded, started 100, ended 200"),
            "Hydration must see the resource history: {prompt}"
        );
    }

    #[test]
    fn a_prompt_failure_is_carried_next_to_the_decision() {
        let mut payload = BTreeMap::new();
        payload.insert("key".to_owned(), "SAM-1".to_owned());
        let without_title = Candidate::new(
            ResourceKey::jira("SAM-1").unwrap(),
            StateFingerprint::new("fp-a").unwrap(),
            Vec::new(),
            payload,
            String::new(),
        );
        let require_title = Playbook::parse(
            "---\nname: deploy\nrunner: opencode\n\
             on:\n  - source: jira\n    jql: \"project = SAM\"\n---\n# {{event.title}}\n",
        )
        .unwrap();

        let previews = preview_candidates(
            &FakeStore::default(),
            &FixedClock(1_000),
            &require_title,
            &[without_title],
            &config(),
            true,
        )
        .unwrap();

        assert_eq!(previews[0].decision, TriggerDecision::Fire { attempt: 1 });
        assert_eq!(
            previews[0].prompt,
            Some(Err(TemplateError::MissingValue {
                name: "event.title".to_owned()
            }))
        );
    }
}

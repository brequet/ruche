//! Audit records: every Candidate evaluation, kept for observability.
//!
//! The engine records one [`TriggerAudit`] per Candidate it evaluates, whether
//! it fired or not. The record is what a GUI or a debugging human reads to
//! understand why a Run did or did not start.

use super::decision::TriggerDecision;
use super::ids::{ResourceKey, RunId, StateFingerprint};

/// One logged trigger evaluation for one Candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerAudit {
    /// Playbook that evaluated the Candidate.
    pub playbook: String,
    /// Resource the Candidate observed.
    pub resource_key: ResourceKey,
    /// Observed state of the resource.
    pub state_fingerprint: StateFingerprint,
    /// When the evaluation happened, in seconds since the epoch.
    pub evaluated_at: u64,
    /// What the core decided.
    pub decision: TriggerDecision,
    /// The Run that was started, when the decision was to fire.
    pub run_id: Option<RunId>,
}

impl TriggerAudit {
    /// Record one evaluation.
    pub fn new(
        playbook: impl Into<String>,
        resource_key: ResourceKey,
        state_fingerprint: StateFingerprint,
        evaluated_at: u64,
        decision: TriggerDecision,
        run_id: Option<RunId>,
    ) -> Self {
        Self {
            playbook: playbook.into(),
            resource_key,
            state_fingerprint,
            evaluated_at,
            decision,
            run_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_the_run_only_when_it_fired() {
        let fired = TriggerAudit::new(
            "deploy",
            ResourceKey::jira("SAM-1").unwrap(),
            StateFingerprint::new("fp-1").unwrap(),
            100,
            TriggerDecision::Fire { attempt: 1 },
            Some(RunId::new("run-1").unwrap()),
        );
        assert_eq!(fired.playbook, "deploy");
        assert_eq!(fired.resource_key.to_string(), "jira:SAM-1");
        assert_eq!(fired.evaluated_at, 100);
        assert_eq!(fired.run_id.as_ref().map(RunId::as_str), Some("run-1"));

        let skipped = TriggerAudit::new(
            "deploy",
            ResourceKey::jira("SAM-1").unwrap(),
            StateFingerprint::new("fp-1").unwrap(),
            100,
            TriggerDecision::Skip(super::super::SkipReason::SlotBusy),
            None,
        );
        assert_eq!(skipped.run_id, None);
    }
}

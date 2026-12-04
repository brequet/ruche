//! What a Source observes: Candidates and the Correlations between resources.

use std::collections::BTreeMap;

use super::ids::{ResourceKey, StateFingerprint};

/// One resource observed by a Source during a poll.
///
/// A Candidate is not a Run; the decision engine decides whether one starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// Canonical identity of the observed resource.
    pub resource_key: ResourceKey,
    /// Hash of the observed state that matters for triggering.
    pub state_fingerprint: StateFingerprint,
    /// Human-readable reasons the Source surfaced this resource.
    pub reasons: Vec<String>,
    /// Source-specific scalar fields, ready for injection.
    pub payload: BTreeMap<String, String>,
    /// Deterministic context fetched before the Harness starts.
    pub hydrated: String,
}

impl Candidate {
    /// Assemble a Candidate from its parts.
    pub fn new(
        resource_key: ResourceKey,
        state_fingerprint: StateFingerprint,
        reasons: Vec<String>,
        payload: BTreeMap<String, String>,
        hydrated: String,
    ) -> Self {
        Self {
            resource_key,
            state_fingerprint,
            reasons,
            payload,
            hydrated,
        }
    }
}

/// Durable link between resources across systems.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Correlation {
    /// The resource on the pointing side, typically a Jira issue.
    pub from: ResourceKey,
    /// The linked resource, typically a merge request.
    pub to: ResourceKey,
}

impl Correlation {
    /// Link two resources.
    pub fn new(from: ResourceKey, to: ResourceKey) -> Self {
        Self { from, to }
    }
}

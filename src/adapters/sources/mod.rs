//! Sources: read-only adapters that observe external systems.
//!
//! A [`SourceRegistry`] dispatches each Playbook trigger to the Source that
//! owns its namespace. A [`SourceFactory`] opens one Source per Playbook, so a
//! stateless Source still knows which resource it observes.

use crate::app::{SourceError, SourcePort};
use crate::domain::{Candidate, Playbook};

pub mod cron;
pub mod gitlab;
pub mod jira;
#[cfg(test)]
mod test_support;

pub use cron::CronFactory;
pub use gitlab::GitlabMrFactory;
pub use jira::JiraFactory;

/// Creates the Sources that observe one trigger namespace for a Playbook.
pub trait SourceFactory: Send + Sync {
    /// The trigger namespace this factory owns, such as `cron` or `jira`.
    fn source(&self) -> &'static str;

    /// A Source observing `playbook`'s resources in this namespace.
    fn open(&self, playbook: &Playbook) -> Box<dyn SourcePort + Send>;
}

/// The Sources available to the Daemon, keyed by trigger namespace.
#[derive(Default)]
pub struct SourceRegistry {
    factories: Vec<Box<dyn SourceFactory>>,
}

impl SourceRegistry {
    /// An empty registry: every trigger is unsupported until a factory is
    /// registered.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register the factory of one trigger namespace.
    pub fn register(&mut self, factory: Box<dyn SourceFactory>) {
        self.factories.push(factory);
    }

    /// Whether every trigger of `playbook` has a registered Source.
    ///
    /// The Daemon uses this at startup to report Playbooks it cannot poll yet
    /// once, instead of failing on every tick.
    pub fn supports(&self, playbook: &Playbook) -> bool {
        playbook
            .triggers()
            .iter()
            .all(|trigger| self.factory(trigger.source()).is_some())
    }

    /// Poll every trigger of `playbook` and collect what they surface.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError`] when a trigger namespace has no registered
    /// factory, or when a Source cannot complete its poll.
    pub fn poll(&self, playbook: &Playbook) -> Result<Vec<Candidate>, SourceError> {
        let mut candidates = Vec::new();
        for trigger in playbook.triggers() {
            let factory = self.factory(trigger.source()).ok_or_else(|| {
                SourceError::Backend(format!(
                    "no Source is registered for `{}`",
                    trigger.source()
                ))
            })?;
            let mut source = factory.open(playbook);
            candidates.extend(source.poll(trigger)?);
        }
        Ok(candidates)
    }

    fn factory(&self, source: &str) -> Option<&dyn SourceFactory> {
        self.factories
            .iter()
            .find(|factory| factory.source() == source)
            .map(Box::as_ref)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::domain::{ResourceKey, StateFingerprint, TriggerSpec};

    struct FixedFactory;

    struct FixedSource;

    impl SourcePort for FixedSource {
        fn poll(&mut self, trigger: &TriggerSpec) -> Result<Vec<Candidate>, SourceError> {
            let TriggerSpec::Cron { schedule } = trigger else {
                return Err(SourceError::Invalid("expected a cron trigger".to_owned()));
            };
            Ok(vec![Candidate::new(
                ResourceKey::cron("deploy").unwrap(),
                StateFingerprint::from_sha256(schedule),
                vec!["fixed".to_owned()],
                BTreeMap::new(),
                String::new(),
            )])
        }
    }

    impl SourceFactory for FixedFactory {
        fn source(&self) -> &'static str {
            "cron"
        }

        fn open(&self, _playbook: &Playbook) -> Box<dyn SourcePort + Send> {
            Box::new(FixedSource)
        }
    }

    fn playbook(source: &str) -> Playbook {
        let trigger = match source {
            "jira" => "  - source: jira\n    jql: \"project = SAM\"\n".to_owned(),
            other => format!("  - source: {other}\n    schedule: \"0 * * * *\"\n"),
        };
        Playbook::parse(&format!(
            "---\nname: deploy\nrunner: shell\non:\n{trigger}---\necho tick\n"
        ))
        .unwrap()
    }

    #[test]
    fn dispatches_a_trigger_to_its_registered_source() {
        let mut registry = SourceRegistry::new();
        registry.register(Box::new(FixedFactory));

        let candidates = registry.poll(&playbook("cron")).unwrap();

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].resource_key.to_string(), "cron:deploy");
        assert_eq!(candidates[0].reasons, ["fixed"]);
    }

    #[test]
    fn reports_a_namespace_without_a_source() {
        let registry = SourceRegistry::new();
        let jira = playbook("jira");

        assert!(!registry.supports(&jira));
        assert_eq!(
            registry.poll(&jira).unwrap_err(),
            SourceError::Backend("no Source is registered for `jira`".to_owned())
        );
    }

    #[test]
    fn supports_only_fully_covered_playbooks() {
        let mut registry = SourceRegistry::new();
        registry.register(Box::new(FixedFactory));

        assert!(registry.supports(&playbook("cron")));
        assert!(!registry.supports(&playbook("jira")));
    }
}

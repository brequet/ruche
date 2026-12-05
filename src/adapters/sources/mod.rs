//! Sources: read-only adapters that observe external systems.
//!
//! A [`SourceRegistry`] dispatches each Playbook trigger to the Source that
//! owns its namespace. A [`SourceFactory`] opens one Source per Playbook, so a
//! stateless Source still knows which resource it observes.

use std::sync::Arc;

use crate::app::{Clock, SourceError, SourcePort};
use crate::domain::{Candidate, Config, Playbook};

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

/// The Sources configured for one Daemon, keyed by trigger namespace.
///
/// Cron is always available. Jira and GitLab are registered only when their
/// connection is configured, so a Playbook whose namespace has no configured
/// Source is reported as unsupported instead of failing on every poll.
///
/// # Errors
///
/// Returns [`SourceError`] when the HTTP client of a configured Source cannot
/// be built.
pub fn configured_registry<C>(config: &Config, clock: Arc<C>) -> Result<SourceRegistry, SourceError>
where
    C: Clock + Send + Sync + 'static,
{
    let mut registry = SourceRegistry::new();
    registry.register(Box::new(CronFactory::new(Arc::clone(&clock))));
    if let Some(jira) = config.sources().jira() {
        registry.register(Box::new(JiraFactory::new(
            jira.url(),
            jira.token(),
            config.identity().clone(),
        )?));
    }
    if let Some(gitlab) = config.sources().gitlab() {
        registry.register(Box::new(GitlabMrFactory::new(
            gitlab.url(),
            gitlab.token(),
            config.identity().clone(),
            clock,
        )?));
    }
    Ok(registry)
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

    /// The trigger namespaces this registry can poll, in registration order.
    pub fn namespaces(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.factories.iter().map(|factory| factory.source())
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
    use crate::domain::{Config, ResourceKey, StateFingerprint, TriggerSpec};

    struct FixedClock;

    impl Clock for FixedClock {
        fn now_secs(&self) -> u64 {
            1_700_000_000
        }
    }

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
            "gitlab.mr" => {
                "  - source: gitlab.mr\n    group: group/project\n    state: opened\n".to_owned()
            }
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

    #[test]
    fn configured_registry_registers_only_the_configured_sources() {
        let bare = Config::parse("identity:\n  persona: bot\n").unwrap();
        let registry = configured_registry(&bare, Arc::new(FixedClock)).unwrap();

        assert!(registry.supports(&playbook("cron")));
        assert!(!registry.supports(&playbook("jira")));
        assert!(!registry.supports(&playbook("gitlab.mr")));
        assert_eq!(registry.namespaces().collect::<Vec<_>>(), ["cron"]);

        let config = Config::parse(
            r#"identity:
  persona: bot
sources:
  jira:
    url: http://127.0.0.1:1
    token: jira-token
    poll_interval: 60s
  gitlab:
    url: http://127.0.0.1:1
    token: gitlab-token
    poll_interval: 30s
"#,
        )
        .unwrap();
        let registry = configured_registry(&config, Arc::new(FixedClock)).unwrap();

        assert!(registry.supports(&playbook("cron")));
        assert!(registry.supports(&playbook("jira")));
        assert!(registry.supports(&playbook("gitlab.mr")));
        assert_eq!(
            registry.namespaces().collect::<Vec<_>>(),
            ["cron", "jira", "gitlab.mr"]
        );
    }
}

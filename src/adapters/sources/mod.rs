//! Sources: read-only adapters that observe external systems.
//!
//! A [`SourceRegistry`] dispatches each Playbook trigger to the stateless
//! Source that owns its namespace. Each registration also carries the poll
//! interval from `config.yaml`, so the Daemon can poll every Source no faster
//! than its configuration allows.

use std::sync::Arc;

use crate::app::{Clock, SourceError, SourcePort};
use crate::domain::{Candidate, Config, DurationSpec, Playbook, TriggerSpec};

pub mod cron;
pub mod gitlab;
pub mod jira;
#[cfg(test)]
mod test_support;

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
    registry.register(
        Box::new(cron::CronSource::new(Arc::clone(&clock))),
        cron::CRON_POLL_INTERVAL,
    );
    if let Some(jira) = config.sources().jira() {
        registry.register(
            Box::new(jira::JiraSource::new(
                jira.url(),
                jira.email(),
                jira.token(),
                config.identity().clone(),
            )?),
            jira.poll_interval(),
        );
    }
    if let Some(gitlab) = config.sources().gitlab() {
        registry.register(
            Box::new(gitlab::GitlabMrSource::new(
                gitlab.url(),
                gitlab.token(),
                config.identity().clone(),
                clock,
            )?),
            gitlab.poll_interval(),
        );
    }
    Ok(registry)
}

/// One Source and the interval it may be polled at.
struct RegisteredSource {
    source: Box<dyn SourcePort>,
    poll_interval: DurationSpec,
}

/// The Sources available to the Daemon, keyed by trigger namespace.
#[derive(Default)]
pub struct SourceRegistry {
    sources: Vec<RegisteredSource>,
}

impl SourceRegistry {
    /// An empty registry: every trigger is unsupported until a Source is
    /// registered.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register the Source of one trigger namespace.
    pub fn register(&mut self, source: Box<dyn SourcePort>, poll_interval: DurationSpec) {
        self.sources.push(RegisteredSource {
            source,
            poll_interval,
        });
    }

    /// The trigger namespaces this registry can poll, in registration order.
    pub fn namespaces(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.sources
            .iter()
            .map(|registered| registered.source.source())
    }

    /// The minimum delay between two polls of `source`, when it is registered.
    pub fn poll_interval(&self, source: &str) -> Option<DurationSpec> {
        self.registered(source)
            .map(|registered| registered.poll_interval)
    }

    /// Trigger namespaces of `playbook` that have no registered Source.
    ///
    /// The Daemon and `preview` report these once, by name, instead of failing
    /// on every tick.
    pub fn missing_sources(&self, playbook: &Playbook) -> Vec<&'static str> {
        let mut missing: Vec<&'static str> = playbook
            .triggers()
            .iter()
            .map(TriggerSpec::source)
            .filter(|source| self.registered(source).is_none())
            .collect();
        missing.sort_unstable();
        missing.dedup();
        missing
    }

    /// Whether every trigger of `playbook` has a registered Source.
    pub fn supports(&self, playbook: &Playbook) -> bool {
        self.missing_sources(playbook).is_empty()
    }

    /// Poll every trigger of `playbook` and collect what they surface.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError`] when a trigger namespace has no registered
    /// Source, or when a Source cannot complete its poll.
    pub fn poll(&self, playbook: &Playbook) -> Result<Vec<Candidate>, SourceError> {
        let mut candidates = Vec::new();
        for trigger in playbook.triggers() {
            candidates.extend(self.poll_trigger(playbook, trigger)?);
        }
        Ok(candidates)
    }

    /// Poll exactly one trigger of `playbook`.
    ///
    /// # Errors
    ///
    /// Returns [`SourceError`] when the trigger namespace has no registered
    /// Source, or when the Source cannot complete its poll.
    pub fn poll_trigger(
        &self,
        playbook: &Playbook,
        trigger: &TriggerSpec,
    ) -> Result<Vec<Candidate>, SourceError> {
        self.registered(trigger.source())
            .ok_or_else(|| {
                SourceError::Backend(format!(
                    "no Source is registered for `{}`",
                    trigger.source()
                ))
            })?
            .source
            .poll(playbook, trigger)
    }

    fn registered(&self, source: &str) -> Option<&RegisteredSource> {
        self.sources
            .iter()
            .find(|registered| registered.source.source() == source)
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

    struct FixedSource;

    impl SourcePort for FixedSource {
        fn source(&self) -> &'static str {
            "cron"
        }

        fn poll(
            &self,
            _playbook: &Playbook,
            trigger: &TriggerSpec,
        ) -> Result<Vec<Candidate>, SourceError> {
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

    fn registry() -> SourceRegistry {
        let mut registry = SourceRegistry::new();
        registry.register(Box::new(FixedSource), DurationSpec::from_secs(1));
        registry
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
        let registry = registry();

        let candidates = registry.poll(&playbook("cron")).unwrap();

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].resource_key.to_string(), "cron:deploy");
        assert_eq!(candidates[0].reasons, ["fixed"]);
        assert_eq!(
            registry.poll_interval("cron"),
            Some(DurationSpec::from_secs(1))
        );
        assert_eq!(registry.poll_interval("jira"), None);
    }

    #[test]
    fn polls_one_trigger_at_a_time() {
        let registry = registry();
        let playbook = playbook("cron");

        let candidates = registry
            .poll_trigger(&playbook, &playbook.triggers()[0])
            .unwrap();

        assert_eq!(candidates.len(), 1);
    }

    #[test]
    fn reports_a_namespace_without_a_source() {
        let registry = SourceRegistry::new();
        let jira = playbook("jira");

        assert!(!registry.supports(&jira));
        assert_eq!(registry.missing_sources(&jira), ["jira"]);
        assert_eq!(
            registry.poll(&jira).unwrap_err(),
            SourceError::Backend("no Source is registered for `jira`".to_owned())
        );
        assert_eq!(
            registry
                .poll_trigger(&jira, &jira.triggers()[0])
                .unwrap_err(),
            SourceError::Backend("no Source is registered for `jira`".to_owned())
        );
    }

    #[test]
    fn supports_only_fully_covered_playbooks() {
        let registry = registry();

        assert!(registry.supports(&playbook("cron")));
        assert!(!registry.supports(&playbook("jira")));
        assert_eq!(registry.missing_sources(&playbook("jira")), ["jira"]);
    }

    #[test]
    fn missing_sources_are_unique_and_sorted() {
        let playbook = Playbook::parse(
            "---\nname: deploy\nrunner: shell\non:\n  - source: jira\n    jql: \"project = SAM\"\n  - source: jira\n    jql: \"project = OPS\"\n  - source: gitlab.mr\n    group: group/project\n    state: opened\n---\necho tick\n",
        )
        .unwrap();

        assert_eq!(
            SourceRegistry::new().missing_sources(&playbook),
            ["gitlab.mr", "jira"]
        );
    }

    #[test]
    fn configured_registry_registers_only_the_configured_sources() {
        let bare = Config::parse("identity:\n  persona: bot\n").unwrap();
        let registry = configured_registry(&bare, Arc::new(FixedClock)).unwrap();

        assert!(registry.supports(&playbook("cron")));
        assert!(!registry.supports(&playbook("jira")));
        assert!(!registry.supports(&playbook("gitlab.mr")));
        assert_eq!(registry.namespaces().collect::<Vec<_>>(), ["cron"]);
        assert_eq!(
            registry.poll_interval("cron"),
            Some(cron::CRON_POLL_INTERVAL)
        );

        let config = Config::parse(
            r#"identity:
  persona: bot
sources:
  jira:
    url: http://127.0.0.1:1
    email: bot@example.test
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
        assert_eq!(
            registry.poll_interval("jira"),
            Some(DurationSpec::from_secs(60))
        );
        assert_eq!(
            registry.poll_interval("gitlab.mr"),
            Some(DurationSpec::from_secs(30))
        );
    }
}

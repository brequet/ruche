//! Cron Source: one Candidate per scheduled time bucket.
//!
//! The Source is stateless. It maps the current instant to the scheduled
//! occurrence it belongs to: the latest occurrence no older than
//! [`BUCKET_GRACE_SECS`]. The occurrence's Unix timestamp is hashed into the
//! StateFingerprint, so polling again inside the same bucket yields the same
//! fingerprint and the decision engine skips it; the next occurrence yields a
//! new fingerprint and starts a fresh Attempt count.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use cron::Schedule;

use crate::app::{Clock, SourceError, SourcePort};
use crate::domain::{Candidate, Playbook, ResourceKey, StateFingerprint, TriggerSpec};

use super::SourceFactory;

/// How long after a scheduled instant its bucket is still considered current.
///
/// It must comfortably exceed the Daemon poll interval so a poll always lands
/// inside the bucket, while staying far shorter than the gap between two
/// occurrences so a late start does not replay a past schedule.
const BUCKET_GRACE_SECS: u64 = 5;

/// Creates one [`CronSource`] per Playbook.
#[derive(Debug)]
pub struct CronFactory<C> {
    clock: Arc<C>,
}

impl<C> CronFactory<C>
where
    C: Clock + Send + Sync,
{
    /// A factory whose Sources read time from `clock`.
    pub fn new(clock: Arc<C>) -> Self {
        Self { clock }
    }
}

impl<C> SourceFactory for CronFactory<C>
where
    C: Clock + Send + Sync + 'static,
{
    fn source(&self) -> &'static str {
        "cron"
    }

    fn open(&self, playbook: &Playbook) -> Box<dyn SourcePort + Send> {
        Box::new(CronSource::new(playbook.name(), Arc::clone(&self.clock)))
    }
}

/// A stateless Source for `TriggerSpec::Cron`.
#[derive(Debug)]
pub struct CronSource<C> {
    playbook: String,
    clock: Arc<C>,
}

impl<C> CronSource<C>
where
    C: Clock + Send + Sync,
{
    /// A Source observing the `cron:<playbook>` resource.
    pub fn new(playbook: impl Into<String>, clock: Arc<C>) -> Self {
        Self {
            playbook: playbook.into(),
            clock,
        }
    }
}

impl<C> SourcePort for CronSource<C>
where
    C: Clock + Send + Sync,
{
    fn poll(&mut self, trigger: &TriggerSpec) -> Result<Vec<Candidate>, SourceError> {
        let TriggerSpec::Cron { schedule } = trigger else {
            return Err(SourceError::Invalid(format!(
                "the cron Source cannot poll a `{}` trigger",
                trigger.source()
            )));
        };
        let parsed = Schedule::from_str(schedule).map_err(|error| {
            SourceError::Invalid(format!("invalid cron schedule `{schedule}`: {error}"))
        })?;

        let Some(bucket) = current_bucket(&parsed, self.clock.now_secs())? else {
            return Ok(Vec::new());
        };

        let key = ResourceKey::cron(self.playbook.clone())
            .map_err(|error| SourceError::Invalid(error.to_string()))?;
        let fingerprint =
            StateFingerprint::from_sha256(format!("cron:{}:{}", self.playbook, bucket.timestamp()));
        let mut payload = BTreeMap::new();
        payload.insert("schedule".to_owned(), schedule.clone());
        payload.insert("scheduled_at".to_owned(), bucket.to_rfc3339());

        Ok(vec![Candidate::new(
            key,
            fingerprint,
            vec!["cron schedule due".to_owned()],
            payload,
            String::new(),
        )])
    }
}

/// The scheduled occurrence `now` belongs to, when one is within the bucket
/// grace period.
fn current_bucket(schedule: &Schedule, now: u64) -> Result<Option<DateTime<Utc>>, SourceError> {
    let now = i64::try_from(now)
        .ok()
        .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0))
        .ok_or_else(|| {
            SourceError::Backend(
                "the clock returned a timestamp outside the supported range".to_owned(),
            )
        })?;
    let window_start = DateTime::<Utc>::from_timestamp(
        now.timestamp().saturating_sub(BUCKET_GRACE_SECS as i64),
        0,
    )
    .ok_or_else(|| {
        SourceError::Backend("the bucket window starts outside the supported range".to_owned())
    })?;

    Ok(schedule
        .after(&window_start)
        .next()
        .filter(|bucket| *bucket <= now))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// A clock frozen at a Unix timestamp; tests move it explicitly.
    struct FixedClock(AtomicU64);

    impl FixedClock {
        fn at(seconds: u64) -> Self {
            Self(AtomicU64::new(seconds))
        }

        fn set(&self, seconds: u64) {
            self.0.store(seconds, Ordering::Relaxed);
        }
    }

    impl Clock for FixedClock {
        fn now_secs(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    /// 2026-01-01T00:00:00Z.
    const MINUTE: u64 = 1_767_225_600;

    fn source(clock: u64) -> CronSource<FixedClock> {
        CronSource::new("deploy", Arc::new(FixedClock::at(clock)))
    }

    fn trigger(schedule: &str) -> TriggerSpec {
        TriggerSpec::Cron {
            schedule: schedule.to_owned(),
        }
    }

    #[test]
    fn fires_inside_a_bucket_and_is_idempotent_within_it() {
        let mut source = source(MINUTE + 2);
        let trigger = trigger("0 * * * * *");

        let first = source.poll(&trigger).unwrap();
        assert_eq!(first.len(), 1);
        let candidate = &first[0];
        assert_eq!(candidate.resource_key.to_string(), "cron:deploy");
        assert_eq!(
            candidate.payload.get("scheduled_at").map(String::as_str),
            Some("2026-01-01T00:00:00+00:00")
        );

        let again = source.poll(&trigger).unwrap();
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].state_fingerprint, candidate.state_fingerprint);
    }

    #[test]
    fn fires_again_on_the_next_bucket() {
        let mut source = source(MINUTE + 2);
        let trigger = trigger("0 * * * * *");
        let first = source.poll(&trigger).unwrap()[0].state_fingerprint.clone();

        source.clock.set(MINUTE + 62);
        let next = source.poll(&trigger).unwrap();

        assert_eq!(next.len(), 1);
        assert_ne!(next[0].state_fingerprint, first);
        assert_eq!(
            next[0].payload.get("scheduled_at").map(String::as_str),
            Some("2026-01-01T00:01:00+00:00")
        );
    }

    #[test]
    fn stays_silent_between_buckets() {
        let mut source = source(MINUTE + 30);

        assert!(source.poll(&trigger("0 * * * * *")).unwrap().is_empty());
    }

    #[test]
    fn refuses_a_trigger_of_another_namespace() {
        let mut source = source(MINUTE);

        let error = source
            .poll(&TriggerSpec::Jira {
                jql: "project = SAM".to_owned(),
            })
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }
}

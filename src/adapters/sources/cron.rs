//! Cron Source: one Candidate per scheduled time bucket.
//!
//! The Source is stateless. It maps the current instant to the scheduled
//! occurrence it belongs to: the latest occurrence no more than
//! [`BUCKET_GRACE_SECS`] old. The occurrence's Unix timestamp is hashed into the
//! StateFingerprint, so polling again inside the same bucket yields the same
//! fingerprint and the decision engine skips it; the next occurrence yields a
//! new fingerprint and starts a fresh Attempt count.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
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
///
/// The window is inclusive at both ends: the occurrence instant itself fires
/// (age zero), and so does `occurrence + BUCKET_GRACE_SECS` (age exactly the
/// grace). The following second is silent until the next occurrence. Within the
/// window the *latest* occurrence wins, so a schedule finer than the grace
/// still advances one bucket per occurrence instead of replaying the first.
fn current_bucket(schedule: &Schedule, now: u64) -> Result<Option<DateTime<Utc>>, SourceError> {
    let now = i64::try_from(now)
        .ok()
        .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0))
        .ok_or_else(|| {
            SourceError::Backend(
                "the clock returned a timestamp outside the supported range".to_owned(),
            )
        })?;
    let window_start = now
        .checked_sub_signed(TimeDelta::seconds(BUCKET_GRACE_SECS as i64))
        .ok_or_else(|| {
            SourceError::Backend("the bucket window starts outside the supported range".to_owned())
        })?;
    // `Schedule::after` is strictly after its argument, but the window start is
    // inclusive; stepping back one second admits an occurrence exactly there.
    let search_from = window_start
        .checked_sub_signed(TimeDelta::seconds(1))
        .ok_or_else(|| {
            SourceError::Backend("the bucket window starts outside the supported range".to_owned())
        })?;

    Ok(schedule
        .after(&search_from)
        .take_while(|occurrence| *occurrence <= now)
        .last())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::adapters::sources::SourceFactory;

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
    const START: u64 = 1_767_225_600;

    /// The minute schedule used by most tests.
    const EVERY_MINUTE: &str = "0 * * * * *";

    fn source_at(playbook: &str, clock: u64) -> CronSource<FixedClock> {
        CronSource::new(playbook, Arc::new(FixedClock::at(clock)))
    }

    fn trigger(schedule: &str) -> TriggerSpec {
        TriggerSpec::Cron {
            schedule: schedule.to_owned(),
        }
    }

    fn poll_one(source: &mut CronSource<FixedClock>, schedule: &str) -> Candidate {
        let mut candidates = source.poll(&trigger(schedule)).unwrap();
        assert_eq!(candidates.len(), 1, "schedule `{schedule}`");
        candidates.remove(0)
    }

    fn scheduled_at(candidate: &Candidate) -> &str {
        candidate
            .payload
            .get("scheduled_at")
            .expect("the cron payload carries the scheduled instant")
    }

    #[test]
    fn fires_inside_a_bucket_with_a_useful_candidate() {
        let mut source = source_at("deploy", START + 2);

        let candidate = poll_one(&mut source, EVERY_MINUTE);

        assert_eq!(candidate.resource_key.to_string(), "cron:deploy");
        assert_eq!(
            candidate.payload.get("schedule").map(String::as_str),
            Some(EVERY_MINUTE)
        );
        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:00+00:00");
        let fingerprint = candidate.state_fingerprint.as_str();
        assert_eq!(fingerprint.len(), 64);
        assert!(
            fingerprint
                .chars()
                .all(|character| character.is_ascii_digit() || matches!(character, 'a'..='f'))
        );
    }

    #[test]
    fn same_bucket_yields_the_same_fingerprint() {
        let mut source = source_at("deploy", START + 1);
        let first = poll_one(&mut source, EVERY_MINUTE).state_fingerprint;

        source.clock.set(START + 4);
        let again = poll_one(&mut source, EVERY_MINUTE).state_fingerprint;

        assert_eq!(again, first);
    }

    #[test]
    fn the_next_bucket_yields_a_new_fingerprint() {
        let mut source = source_at("deploy", START + 2);
        let first = poll_one(&mut source, EVERY_MINUTE).state_fingerprint;

        source.clock.set(START + 62);
        let next = poll_one(&mut source, EVERY_MINUTE);

        assert_ne!(next.state_fingerprint, first);
        assert_eq!(scheduled_at(&next), "2026-01-01T00:01:00+00:00");
    }

    #[test]
    fn fires_at_the_occurrence_instant() {
        let mut source = source_at("deploy", START);

        let candidate = poll_one(&mut source, EVERY_MINUTE);

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:00+00:00");
    }

    #[test]
    fn keeps_the_bucket_through_the_grace_boundary() {
        let mut source = source_at("deploy", START + BUCKET_GRACE_SECS);

        let candidate = poll_one(&mut source, EVERY_MINUTE);
        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:00+00:00");

        source.clock.set(START + BUCKET_GRACE_SECS + 1);
        assert!(source.poll(&trigger(EVERY_MINUTE)).unwrap().is_empty());
    }

    #[test]
    fn stays_silent_when_no_occurrence_is_within_the_grace_window() {
        let mut source = source_at("deploy", START + 30);

        assert!(source.poll(&trigger(EVERY_MINUTE)).unwrap().is_empty());
    }

    #[test]
    fn honours_a_schedule_with_a_seconds_field() {
        let mut source = source_at("deploy", START + 12);

        let candidate = poll_one(&mut source, "*/10 * * * * *");

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:10+00:00");
    }

    #[test]
    fn finer_than_grace_schedules_advance_one_bucket_per_occurrence() {
        let mut source = source_at("deploy", START + 4);

        let candidate = poll_one(&mut source, "* * * * * *");

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:04+00:00");
    }

    #[test]
    fn fingerprints_are_deterministic_across_source_instances() {
        let mut first = source_at("deploy", START + 1);
        let mut second = source_at("deploy", START + 4);

        assert_eq!(
            poll_one(&mut first, EVERY_MINUTE).state_fingerprint,
            poll_one(&mut second, EVERY_MINUTE).state_fingerprint
        );
    }

    #[test]
    fn the_playbook_name_is_part_of_the_fingerprint() {
        let mut deploy = source_at("deploy", START + 1);
        let mut nightly = source_at("nightly", START + 1);

        assert_ne!(
            poll_one(&mut deploy, EVERY_MINUTE).state_fingerprint,
            poll_one(&mut nightly, EVERY_MINUTE).state_fingerprint
        );
    }

    #[test]
    fn refuses_a_trigger_of_another_namespace() {
        let mut source = source_at("deploy", START);

        let error = source
            .poll(&TriggerSpec::Jira {
                jql: "project = SAM".to_owned(),
            })
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }

    #[test]
    fn refuses_an_unparseable_schedule() {
        let mut source = source_at("deploy", START);

        let error = source.poll(&trigger("not a cron")).unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }

    #[test]
    fn the_factory_opens_a_source_for_the_playbook() {
        let playbook = Playbook::parse(
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho tick\n",
        )
        .unwrap();
        let factory = CronFactory::new(Arc::new(FixedClock::at(START + 2)));

        assert_eq!(factory.source(), "cron");
        let mut source = factory.open(&playbook);
        let candidates = source.poll(&playbook.triggers()[0]).unwrap();

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].resource_key.to_string(), "cron:deploy");
    }
}

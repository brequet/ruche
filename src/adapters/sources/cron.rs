//! Cron Source: one Candidate per scheduled occurrence.
//!
//! The Source is stateless. It maps the current instant to the latest scheduled
//! occurrence within [`CATCH_UP_WINDOW_SECS`]. The occurrence's Unix timestamp
//! is hashed into the StateFingerprint, so polling again inside the same
//! occurrence yields the same fingerprint and the decision engine skips it; the
//! next occurrence yields a new fingerprint and starts a fresh Attempt count.
//!
//! The catch-up window lets an occurrence survive a long Run or a Daemon
//! restart: the slot may free well after the scheduled instant, and the Source
//! still surfaces the latest occurrence as long as it is recent enough. Once
//! the window passes, a missed occurrence is not replayed.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use cron::Schedule;

use crate::app::{Clock, SourceError, SourcePort};
use crate::domain::{
    Candidate, DurationSpec, Playbook, ResourceKey, StateFingerprint, TriggerSpec,
};

/// How often the Daemon checks the cron Source.
///
/// Cron is cheap and local, so it ticks at the Daemon's base cadence; the
/// catch-up window below keeps a scheduled occurrence eligible across a long
/// Run or a restart.
pub const CRON_POLL_INTERVAL: DurationSpec = DurationSpec::from_secs(1);

/// How long after its scheduled instant an occurrence remains eligible.
///
/// The Daemon may be busy with an earlier Run, or restart, across a scheduled
/// instant. Within this window the Source surfaces the latest due occurrence so
/// the Run still happens; beyond it the occurrence is considered missed and is
/// not replayed. One hour covers a long Harness Run and a short restart while
/// staying far shorter than the gap between daily occurrences.
pub const CATCH_UP_WINDOW_SECS: u64 = 60 * 60;

/// Version tag of the cron StateFingerprint encoding.
///
/// The encoding is versioned: changing this tag, or the fields hashed with it,
/// intentionally rotates every cron fingerprint once at upgrade. Each existing
/// schedule then starts one extra Run, subject to its Playbook's policy. The
/// current shared-builder encoding already differs from the legacy
/// `cron:<playbook>:<bucket>` bytes, so that one-time rotation has happened.
/// Completed occurrences already in SQLite must keep deduping, so this stays
/// stable; a test pins one encoded fingerprint.
const FINGERPRINT_VERSION: &str = "cron-state-v1";

/// A stateless Source for `TriggerSpec::Cron`.
#[derive(Debug)]
pub struct CronSource<C> {
    clock: Arc<C>,
}

impl<C> CronSource<C>
where
    C: Clock + Send + Sync,
{
    /// A Source reading time from `clock`.
    pub fn new(clock: Arc<C>) -> Self {
        Self { clock }
    }
}

impl<C> SourcePort for CronSource<C>
where
    C: Clock + Send + Sync,
{
    fn source(&self) -> &'static str {
        "cron"
    }

    fn poll(
        &self,
        playbook: &Playbook,
        trigger: &TriggerSpec,
    ) -> Result<Vec<Candidate>, SourceError> {
        let TriggerSpec::Cron { schedule } = trigger else {
            return Err(SourceError::Invalid(format!(
                "the cron Source cannot poll a `{}` trigger",
                trigger.source()
            )));
        };
        let parsed = Schedule::from_str(schedule).map_err(|error| {
            SourceError::Invalid(format!("invalid cron schedule `{schedule}`: {error}"))
        })?;

        let Some(bucket) = latest_occurrence(&parsed, self.clock.now_secs())? else {
            return Ok(Vec::new());
        };

        let key = ResourceKey::cron(playbook.name())
            .map_err(|error| SourceError::Invalid(error.to_string()))?;
        let fingerprint = StateFingerprint::builder(FINGERPRINT_VERSION)
            .field("playbook", playbook.name())
            .field_display("bucket", bucket.timestamp())
            .finish();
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

/// The latest scheduled occurrence `now` may still run, within the catch-up
/// window.
///
/// The window is inclusive at both ends: the occurrence instant itself fires
/// (age zero), and so does `occurrence + CATCH_UP_WINDOW_SECS` (age exactly the
/// window). The following second is silent until a newer occurrence enters the
/// window. Within the window the *latest* occurrence wins, so a schedule finer
/// than the window advances one occurrence per poll instead of replaying the
/// first, and a missed occurrence is superseded rather than replayed late.
fn latest_occurrence(schedule: &Schedule, now: u64) -> Result<Option<DateTime<Utc>>, SourceError> {
    let now = i64::try_from(now)
        .ok()
        .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0))
        .ok_or_else(|| {
            SourceError::Backend(
                "the clock returned a timestamp outside the supported range".to_owned(),
            )
        })?;
    let window_start = now
        .checked_sub_signed(TimeDelta::seconds(CATCH_UP_WINDOW_SECS as i64))
        .ok_or_else(|| {
            SourceError::Backend(
                "the catch-up window starts outside the supported range".to_owned(),
            )
        })?;
    // `Schedule::after` is strictly after its argument, but the window start is
    // inclusive; stepping back one second admits an occurrence exactly there.
    let search_from = window_start
        .checked_sub_signed(TimeDelta::seconds(1))
        .ok_or_else(|| {
            SourceError::Backend(
                "the catch-up window starts outside the supported range".to_owned(),
            )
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

    /// One occurrence a day, so a long window cannot pick a newer occurrence.
    const DAILY: &str = "0 0 0 * * *";

    fn source_at(clock: u64) -> CronSource<FixedClock> {
        CronSource::new(Arc::new(FixedClock::at(clock)))
    }

    fn playbook() -> Playbook {
        Playbook::parse(
            "---\nname: deploy\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho tick\n",
        )
        .unwrap()
    }

    fn trigger(schedule: &str) -> TriggerSpec {
        TriggerSpec::Cron {
            schedule: schedule.to_owned(),
        }
    }

    fn poll_one(source: &CronSource<FixedClock>, schedule: &str) -> Candidate {
        let mut candidates = source.poll(&playbook(), &trigger(schedule)).unwrap();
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
    fn fires_within_the_catch_up_window_with_a_useful_candidate() {
        let source = source_at(START + 2);

        let candidate = poll_one(&source, EVERY_MINUTE);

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
    fn the_fingerprint_of_a_stored_occurrence_does_not_change() {
        // A successful occurrence persisted by an older Daemon must keep
        // deduping after an upgrade. This literal pins the version tag, field
        // names, field order and value rendering of the encoding.
        let source = source_at(START);

        let candidate = poll_one(&source, EVERY_MINUTE);

        assert_eq!(
            candidate.state_fingerprint.as_str(),
            "c6a210f4167aa948603c3727f566ac8f18d7457419bff3213b4b431fa4642fc4"
        );
    }

    #[test]
    fn same_occurrence_yields_the_same_fingerprint() {
        let source = source_at(START + 1);
        let first = poll_one(&source, EVERY_MINUTE).state_fingerprint;

        source.clock.set(START + 4);
        let again = poll_one(&source, EVERY_MINUTE).state_fingerprint;

        assert_eq!(again, first);
    }

    #[test]
    fn the_next_occurrence_yields_a_new_fingerprint() {
        let source = source_at(START + 2);
        let first = poll_one(&source, EVERY_MINUTE).state_fingerprint;

        source.clock.set(START + 62);
        let next = poll_one(&source, EVERY_MINUTE);

        assert_ne!(next.state_fingerprint, first);
        assert_eq!(scheduled_at(&next), "2026-01-01T00:01:00+00:00");
    }

    #[test]
    fn fires_at_the_occurrence_instant() {
        let source = source_at(START);

        let candidate = poll_one(&source, EVERY_MINUTE);

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:00+00:00");
    }

    #[test]
    fn keeps_an_occurrence_through_the_catch_up_boundary() {
        let source = source_at(START + CATCH_UP_WINDOW_SECS);

        let candidate = poll_one(&source, DAILY);
        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:00+00:00");

        source.clock.set(START + CATCH_UP_WINDOW_SECS + 1);
        assert!(
            source
                .poll(&playbook(), &trigger(DAILY))
                .unwrap()
                .is_empty(),
            "an occurrence older than the window must not be replayed"
        );
    }

    #[test]
    fn catches_up_the_latest_occurrence_inside_the_window() {
        let source = source_at(START + 90);

        let candidate = poll_one(&source, EVERY_MINUTE);

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:01:00+00:00");
    }

    #[test]
    fn stays_silent_when_the_last_occurrence_predates_the_window() {
        // Ten seconds before START, the daily occurrence is almost a full day
        // old: far outside the catch-up window.
        let source = source_at(START - 10);

        assert!(
            source
                .poll(&playbook(), &trigger(DAILY))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn honours_a_schedule_with_a_seconds_field() {
        let source = source_at(START + 12);

        let candidate = poll_one(&source, "*/10 * * * * *");

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:10+00:00");
    }

    #[test]
    fn the_latest_occurrence_wins_even_finer_than_the_window() {
        let source = source_at(START + 4);

        let candidate = poll_one(&source, "* * * * * *");

        assert_eq!(scheduled_at(&candidate), "2026-01-01T00:00:04+00:00");
    }

    #[test]
    fn fingerprints_are_deterministic_across_source_instances() {
        let first = source_at(START + 1);
        let second = source_at(START + 4);

        assert_eq!(
            poll_one(&first, EVERY_MINUTE).state_fingerprint,
            poll_one(&second, EVERY_MINUTE).state_fingerprint
        );
    }

    #[test]
    fn the_playbook_name_is_part_of_the_fingerprint() {
        let source = source_at(START + 1);
        let team = Playbook::parse(
            "---\nname: nightly\nrunner: shell\non:\n  - source: cron\n    schedule: \"0 * * * *\"\n---\necho tick\n",
        )
        .unwrap();

        let deploy = source
            .poll(&playbook(), &trigger(EVERY_MINUTE))
            .unwrap()
            .remove(0);
        let nightly = source
            .poll(&team, &trigger(EVERY_MINUTE))
            .unwrap()
            .remove(0);

        assert_ne!(deploy.state_fingerprint, nightly.state_fingerprint);
        assert_eq!(nightly.resource_key.to_string(), "cron:nightly");
    }

    #[test]
    fn refuses_a_trigger_of_another_namespace() {
        let source = source_at(START);

        let error = source
            .poll(
                &playbook(),
                &TriggerSpec::Jira {
                    jql: "project = SAM".to_owned(),
                },
            )
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }

    #[test]
    fn refuses_an_unparseable_schedule() {
        let source = source_at(START);

        let error = source
            .poll(&playbook(), &trigger("not a cron"))
            .unwrap_err();

        assert!(matches!(error, SourceError::Invalid(_)));
    }

    #[test]
    fn reports_its_namespace_and_polls_a_playbook_trigger() {
        let source = source_at(START + 2);
        let playbook = playbook();

        assert_eq!(source.source(), "cron");
        let candidates = source.poll(&playbook, &playbook.triggers()[0]).unwrap();

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].resource_key.to_string(), "cron:deploy");
    }
}

//! SQLite store: the Daemon's durable state for Runs, audits and Correlations.
//!
//! One database per state directory. The schema is versioned with
//! `PRAGMA user_version`, so a new migration appends to [`MIGRATIONS`] and old
//! files are upgraded on open.

use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use thiserror::Error;

use crate::app::{StoreError, StorePort};
use crate::domain::{
    ActivePhase, Correlation, FailurePhase, ResourceKey, Run, RunId, RunSpec, RunState, RunnerKind,
    StateFingerprint, TriggerAudit, TriggerDecision,
};

/// Name of the database file inside `.ruche/`.
pub const DATABASE_FILE: &str = "ruche.sqlite3";

/// How long SQLite waits for a competing writer before giving up, in
/// milliseconds.
pub const BUSY_TIMEOUT_MS: i64 = 5_000;

/// Numbered migrations, applied in order by `PRAGMA user_version`.
const MIGRATIONS: &[&str] = &[
    MIGRATION_001_INIT,
    MIGRATION_002_RESOURCE_HISTORY,
    MIGRATION_003_AUDIT_BY_RESOURCE,
    MIGRATION_004_INDEXES,
    MIGRATION_005_BUDGET_RESETS,
];

/// The initial schema: Runs, Correlations and trigger audits.
const MIGRATION_001_INIT: &str = "
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    playbook TEXT NOT NULL,
    runner_kind TEXT NOT NULL,
    harness_session_id TEXT,
    state_kind TEXT NOT NULL,
    phase TEXT,
    resource_key TEXT NOT NULL,
    state_fingerprint TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    ended_at INTEGER,
    summary TEXT,
    error TEXT,
    tokens INTEGER,
    cost REAL
);

CREATE INDEX runs_by_resource ON runs (playbook, resource_key, started_at);

CREATE TABLE correlations (
    from_key TEXT NOT NULL,
    to_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (from_key, to_key)
);

CREATE TABLE trigger_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    playbook TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    state_fingerprint TEXT NOT NULL,
    evaluated_at INTEGER NOT NULL,
    decision_kind TEXT NOT NULL,
    decision_detail TEXT NOT NULL,
    run_id TEXT
);
";

/// Cross-Playbook Hydration reads every Run of one ResourceKey in start order.
const MIGRATION_002_RESOURCE_HISTORY: &str =
    "CREATE INDEX runs_by_resource_started ON runs (resource_key, started_at);";

/// Audit deduplication reads the newest audit of one Playbook and ResourceKey.
const MIGRATION_003_AUDIT_BY_RESOURCE: &str =
    "CREATE INDEX audit_by_resource ON trigger_audit (playbook, resource_key, id);";

/// Correlation lookups by target, and audit listings filtered by Playbook.
const MIGRATION_004_INDEXES: &str = "
CREATE INDEX correlations_by_to_key ON correlations (to_key);
CREATE INDEX audit_by_playbook ON trigger_audit (playbook);
";

/// Durable budget-reset markers, one newest instant per Playbook and resource.
const MIGRATION_005_BUDGET_RESETS: &str = "
CREATE TABLE budget_resets (
    playbook TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    reset_at INTEGER NOT NULL,
    PRIMARY KEY (playbook, resource_key)
);
";

const RUN_COLUMNS: &str = "id, playbook, runner_kind, harness_session_id, state_kind, phase, \
                           resource_key, state_fingerprint, started_at, ended_at, summary, error, \
                           tokens, cost";

/// The Daemon's SQLite database.
#[derive(Debug)]
pub struct SqliteStore {
    connection: Connection,
}

impl SqliteStore {
    /// Open (or create) the database of a state directory.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteStoreError`] when the directory or the database cannot be
    /// created, or when a migration fails.
    pub fn open(ruche_dir: &Path) -> Result<Self, SqliteStoreError> {
        fs::create_dir_all(ruche_dir).map_err(|source| SqliteStoreError::Directory {
            path: ruche_dir.to_path_buf(),
            source,
        })?;

        let path = ruche_dir.join(DATABASE_FILE);
        let mut connection = Connection::open(&path).map_err(|source| SqliteStoreError::Open {
            path: path.clone(),
            source,
        })?;
        initialize(&mut connection)?;
        Ok(Self { connection })
    }

    /// An empty database in memory, for tests.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteStoreError`] when the schema cannot be created.
    pub fn in_memory() -> Result<Self, SqliteStoreError> {
        let mut connection = Connection::open_in_memory()?;
        initialize(&mut connection)?;
        Ok(Self { connection })
    }

    /// Open the existing database read-only, without creating or migrating it.
    ///
    /// Unlike [`Self::open`], this never creates the state directory, runs a
    /// migration or switches the journal mode. A missing file is an
    /// [`SqliteStoreError::Open`] error rather than a new database.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteStoreError::Open`] when the database cannot be opened
    /// read-only, and [`SqliteStoreError::Database`] when a connection pragma
    /// fails.
    pub fn open_read_only(ruche_dir: &Path) -> Result<Self, SqliteStoreError> {
        let path = ruche_dir.join(DATABASE_FILE);
        // `immutable=1` promises SQLite the file cannot change, so it skips
        // locking and never creates `-shm`/`-wal` sidecars or checkpoints. The
        // `ruche preview` command must leave `.ruche/` byte-for-byte untouched.
        let uri = immutable_uri(&path);
        let connection = Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_URI,
        )
        .map_err(|source| SqliteStoreError::Open {
            path: path.clone(),
            source,
        })?;
        connection.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
        connection.pragma_update(None, "query_only", true)?;
        Ok(Self { connection })
    }

    /// Open one database file read-only *without* `immutable=1`.
    ///
    /// This is the read-only mode for a private copy of a live `.ruche/`
    /// snapshot: SQLite must still consult the copied `-wal` and `-shm`
    /// sidecars, which an immutable connection ignores. `query_only` keeps the
    /// copy unchanged as well.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteStoreError::Open`] when the database cannot be opened
    /// read-only, and [`SqliteStoreError::Database`] when a connection pragma
    /// fails.
    pub fn open_snapshot(database: &Path) -> Result<Self, SqliteStoreError> {
        let connection = Connection::open_with_flags(
            database,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|source| SqliteStoreError::Open {
            path: database.to_path_buf(),
            source,
        })?;
        connection.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
        connection.pragma_update(None, "query_only", true)?;
        Ok(Self { connection })
    }
}

/// The read-only SQLite URI of `path`, with `immutable=1`.
///
/// A SQLite URI is not a plain file path: `?`, `#` and `%` would otherwise be
/// read as query, fragment or escape syntax, and Windows `\` separators must be
/// escaped too. Every byte outside the URI unreserved set and `/` is therefore
/// percent-encoded, so no path byte can change the URI's structure. A second
/// leading slash is encoded too, so a `//` path never becomes an authority.
fn immutable_uri(path: &Path) -> String {
    let mut uri = String::from("file:");
    for (index, byte) in path.to_string_lossy().bytes().enumerate() {
        // A leading `//` would make SQLite parse the next component as a URI
        // authority. Encode the second slash so `//tmp/x` stays a path.
        let authority_slash = index == 1 && byte == b'/';
        let unreserved = byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'.' | b'_' | b'~')
            || (byte == b'/' && !authority_slash);
        if unreserved {
            uri.push(char::from(byte));
        } else {
            uri.push_str(&format!("%{byte:02X}"));
        }
    }
    uri.push_str("?immutable=1");
    uri
}

fn initialize(connection: &mut Connection) -> Result<(), SqliteStoreError> {
    configure(connection)?;

    let applied: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let known = MIGRATIONS.len();
    if applied > known as i64 {
        return Err(SqliteStoreError::UnknownVersion {
            found: applied,
            known,
        });
    }

    for (index, migration) in MIGRATIONS.iter().enumerate() {
        let version = index as i64 + 1;
        if applied >= version {
            continue;
        }
        // One transaction per step, so a failed migration rolls back both its
        // schema changes and its `user_version` bump.
        let transaction = connection.transaction()?;
        transaction.execute_batch(migration)?;
        transaction.pragma_update(None, "user_version", version)?;
        transaction.commit()?;
    }
    Ok(())
}

/// Apply the pragmas every connection needs before any migration runs.
fn configure(connection: &Connection) -> Result<(), SqliteStoreError> {
    // The Daemon is the only writer, but a CLI client or a crash recovery pass
    // may briefly overlap: wait for the file instead of failing on the spot.
    // This must precede the WAL switch, which itself may need the write lock.
    connection.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
    // WAL lets a reader proceed while the Daemon writes, and a crash cannot
    // leave the database needing a rollback journal replay. An in-memory
    // database reports `memory` instead, which is not an error.
    connection.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
    // SQLite leaves referential integrity off by default, per connection.
    connection.pragma_update(None, "foreign_keys", true)?;
    Ok(())
}

impl StorePort for SqliteStore {
    fn recover_interrupted_runs(&mut self, now: u64) -> Result<usize, StoreError> {
        let now = i64::try_from(now)
            .map_err(|_| StoreError::backend("timestamp does not fit a 64-bit integer"))?;
        self.connection
            .execute(
                "UPDATE runs SET state_kind = 'interrupted', phase = NULL, ended_at = ?1 \
                 WHERE state_kind = 'active'",
                [now],
            )
            .map_err(store_error)
    }

    fn has_active_run(&self) -> Result<bool, StoreError> {
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE state_kind = 'active')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(store_error)
    }

    fn list_runs_for_resource(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Vec<Run>, StoreError> {
        self.list_runs(Some(playbook), Some(key))
    }

    fn list_runs(
        &self,
        playbook: Option<&str>,
        key: Option<&ResourceKey>,
    ) -> Result<Vec<Run>, StoreError> {
        let key_str = key.map(ToString::to_string);
        let mut statement = self
            .connection
            .prepare(&format!(
                "SELECT {RUN_COLUMNS} FROM runs \
                 WHERE (?1 IS NULL OR playbook = ?1) \
                   AND (?2 IS NULL OR resource_key = ?2) \
                 ORDER BY started_at, id"
            ))
            .map_err(store_error)?;
        let rows = statement
            .query_map(params![playbook, key_str.as_deref()], load_run_row)
            .map_err(store_error)?;

        let mut runs = Vec::new();
        for row in rows {
            runs.push(decode_run(row.map_err(store_error)?)?);
        }
        Ok(runs)
    }

    fn get_run(&self, id: &RunId) -> Result<Option<Run>, StoreError> {
        let mut statement = self
            .connection
            .prepare(&format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?1"))
            .map_err(store_error)?;
        let stored = statement
            .query_row([id.as_str()], load_run_row)
            .optional()
            .map_err(store_error)?;
        stored.map(decode_run).transpose()
    }

    fn save_run(&mut self, run: &Run) -> Result<(), StoreError> {
        let stored = encode_run(run)?;
        self.connection
            .execute(
                "INSERT INTO runs (id, playbook, runner_kind, harness_session_id, state_kind, \
                 phase, resource_key, state_fingerprint, started_at, ended_at, summary, error, \
                 tokens, cost) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14) \
                 ON CONFLICT(id) DO UPDATE SET \
                 playbook = excluded.playbook, runner_kind = excluded.runner_kind, \
                 harness_session_id = excluded.harness_session_id, \
                 state_kind = excluded.state_kind, phase = excluded.phase, \
                 resource_key = excluded.resource_key, \
                 state_fingerprint = excluded.state_fingerprint, \
                 started_at = excluded.started_at, ended_at = excluded.ended_at, \
                 summary = excluded.summary, error = excluded.error, \
                 tokens = excluded.tokens, cost = excluded.cost",
                params![
                    stored.id,
                    stored.playbook,
                    stored.runner_kind,
                    stored.harness_session_id,
                    stored.state_kind,
                    stored.phase,
                    stored.resource_key,
                    stored.state_fingerprint,
                    stored.started_at,
                    stored.ended_at,
                    stored.summary,
                    stored.error,
                    stored.tokens,
                    stored.cost,
                ],
            )
            .map_err(store_error)?;
        Ok(())
    }

    fn record_audit(&mut self, audit: &TriggerAudit) -> Result<(), StoreError> {
        self.connection
            .execute(
                "INSERT INTO trigger_audit (playbook, resource_key, state_fingerprint, \
                 evaluated_at, decision_kind, decision_detail, run_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    audit.playbook,
                    audit.resource_key.to_string(),
                    audit.state_fingerprint.to_string(),
                    i64::try_from(audit.evaluated_at)
                        .map_err(|_| StoreError::backend("audit time does not fit"))?,
                    decision_kind(&audit.decision),
                    serde_json::to_string(&audit.decision)
                        .map_err(|error| StoreError::corrupt(error.to_string()))?,
                    audit.run_id.as_ref().map(RunId::as_str),
                ],
            )
            .map_err(store_error)?;
        Ok(())
    }

    fn list_audits(&self, playbook: Option<&str>) -> Result<Vec<TriggerAudit>, StoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT playbook, resource_key, state_fingerprint, evaluated_at, \
                 decision_kind, decision_detail, run_id FROM trigger_audit \
                 WHERE ?1 IS NULL OR playbook = ?1 ORDER BY id",
            )
            .map_err(store_error)?;
        let rows = statement
            .query_map([playbook], load_audit_row)
            .map_err(store_error)?;

        let mut audits = Vec::new();
        for row in rows {
            audits.push(decode_audit(row.map_err(store_error)?)?);
        }
        Ok(audits)
    }

    fn latest_audit(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<TriggerAudit>, StoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT playbook, resource_key, state_fingerprint, evaluated_at, \
                 decision_kind, decision_detail, run_id FROM trigger_audit \
                 WHERE playbook = ?1 AND resource_key = ?2 ORDER BY id DESC LIMIT 1",
            )
            .map_err(store_error)?;
        let mut rows = statement
            .query_map(params![playbook, key.to_string()], load_audit_row)
            .map_err(store_error)?;
        match rows.next() {
            Some(row) => decode_audit(row.map_err(store_error)?).map(Some),
            None => Ok(None),
        }
    }

    fn record_budget_reset(
        &mut self,
        playbook: &str,
        key: &ResourceKey,
        reset_at: u64,
    ) -> Result<(), StoreError> {
        let reset_at = i64::try_from(reset_at)
            .map_err(|_| StoreError::backend("budget reset time does not fit"))?;
        self.connection
            .execute(
                "INSERT INTO budget_resets (playbook, resource_key, reset_at) \
                 VALUES (?1, ?2, ?3) \
                 ON CONFLICT(playbook, resource_key) DO UPDATE SET \
                 reset_at = CASE WHEN excluded.reset_at > budget_resets.reset_at \
                 THEN excluded.reset_at ELSE budget_resets.reset_at END",
                params![playbook, key.to_string(), reset_at],
            )
            .map_err(store_error)?;
        Ok(())
    }

    fn latest_budget_reset(
        &self,
        playbook: &str,
        key: &ResourceKey,
    ) -> Result<Option<u64>, StoreError> {
        let stored: Option<i64> = self
            .connection
            .query_row(
                "SELECT reset_at FROM budget_resets \
                 WHERE playbook = ?1 AND resource_key = ?2",
                params![playbook, key.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(store_error)?;
        stored
            .map(|value| {
                u64::try_from(value)
                    .map_err(|_| StoreError::corrupt("budget reset time is negative"))
            })
            .transpose()
    }

    fn save_correlation(&mut self, correlation: &Correlation) -> Result<(), StoreError> {
        self.connection
            .execute(
                "INSERT INTO correlations (from_key, to_key, created_at) \
                 VALUES (?1, ?2, unixepoch()) \
                 ON CONFLICT(from_key, to_key) DO NOTHING",
                params![correlation.from.to_string(), correlation.to.to_string()],
            )
            .map_err(store_error)?;
        Ok(())
    }

    fn list_correlations(&self, key: &ResourceKey) -> Result<Vec<Correlation>, StoreError> {
        let key = key.to_string();
        let mut statement = self
            .connection
            .prepare(
                "SELECT from_key, to_key FROM correlations WHERE from_key = ?1 OR to_key = ?1 \
                 ORDER BY created_at, from_key, to_key",
            )
            .map_err(store_error)?;
        let rows = statement
            .query_map([key.as_str()], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(store_error)?;

        let mut correlations = Vec::new();
        for row in rows {
            let (from, to) = row.map_err(store_error)?;
            correlations.push(Correlation::new(
                from.parse::<ResourceKey>()
                    .map_err(|error| StoreError::corrupt(format!("correlation source: {error}")))?,
                to.parse::<ResourceKey>()
                    .map_err(|error| StoreError::corrupt(format!("correlation target: {error}")))?,
            ));
        }
        Ok(correlations)
    }
}

/// Why the database could not be opened or migrated.
#[derive(Debug, Error)]
pub enum SqliteStoreError {
    /// The state directory could not be created.
    #[error("cannot create the state directory `{path}`: {source}")]
    Directory {
        /// The offending path.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// The database file could not be opened.
    #[error("cannot open `{path}`: {source}")]
    Open {
        /// The offending path.
        path: PathBuf,
        /// The underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// The database schema is newer than this binary knows.
    #[error("database schema version {found} is newer than the newest known version {known}")]
    UnknownVersion {
        /// Version stored in `PRAGMA user_version`.
        found: i64,
        /// Number of migrations this binary knows.
        known: usize,
    },
    /// SQLite refused a statement or a migration.
    #[error("SQLite failed: {0}")]
    Database(#[from] rusqlite::Error),
}

/// One Run as it travels to and from the table.
struct StoredRun {
    id: String,
    playbook: String,
    runner_kind: String,
    harness_session_id: Option<String>,
    state_kind: &'static str,
    phase: Option<&'static str>,
    resource_key: String,
    state_fingerprint: String,
    started_at: i64,
    ended_at: Option<i64>,
    summary: Option<String>,
    error: Option<String>,
    tokens: Option<i64>,
    cost: Option<f64>,
}

fn encode_run(run: &Run) -> Result<StoredRun, StoreError> {
    let state = run.state();
    let summary = state.summary().map(str::to_owned);
    let error = state.error_detail().map(str::to_owned);
    let phase = state.phase_str();

    Ok(StoredRun {
        id: run.id().to_string(),
        playbook: run.playbook().to_owned(),
        runner_kind: run.runner_kind().as_str().to_owned(),
        harness_session_id: run.harness_session_id().map(str::to_owned),
        state_kind: state.label(),
        phase,
        resource_key: run.resource_key().to_string(),
        state_fingerprint: run.state_fingerprint().to_string(),
        started_at: i64::try_from(run.started_at())
            .map_err(|_| StoreError::corrupt("started_at does not fit a 64-bit integer"))?,
        ended_at: state
            .ended_at()
            .map(|ended| {
                i64::try_from(ended)
                    .map_err(|_| StoreError::corrupt("ended_at does not fit a 64-bit integer"))
            })
            .transpose()?,
        summary,
        error,
        tokens: run
            .tokens()
            .map(|tokens| {
                i64::try_from(tokens)
                    .map_err(|_| StoreError::corrupt("tokens do not fit a 64-bit integer"))
            })
            .transpose()?,
        cost: run.cost(),
    })
}

fn load_run_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredRunRow> {
    Ok(StoredRunRow {
        id: row.get(0)?,
        playbook: row.get(1)?,
        runner_kind: row.get(2)?,
        harness_session_id: row.get(3)?,
        state_kind: row.get(4)?,
        phase: row.get(5)?,
        resource_key: row.get(6)?,
        state_fingerprint: row.get(7)?,
        started_at: row.get(8)?,
        ended_at: row.get(9)?,
        summary: row.get(10)?,
        error: row.get(11)?,
        tokens: row.get(12)?,
        cost: row.get(13)?,
    })
}

/// The raw columns of a `runs` row, before validation.
struct StoredRunRow {
    id: String,
    playbook: String,
    runner_kind: String,
    harness_session_id: Option<String>,
    state_kind: String,
    phase: Option<String>,
    resource_key: String,
    state_fingerprint: String,
    started_at: i64,
    ended_at: Option<i64>,
    summary: Option<String>,
    error: Option<String>,
    tokens: Option<i64>,
    cost: Option<f64>,
}

fn decode_run(stored: StoredRunRow) -> Result<Run, StoreError> {
    let StoredRunRow {
        id,
        playbook,
        runner_kind,
        harness_session_id,
        state_kind,
        phase,
        resource_key,
        state_fingerprint,
        started_at,
        ended_at,
        summary,
        error,
        tokens,
        cost,
    } = stored;

    let run_id = RunId::new(&id).map_err(|source| corrupt_run(&id, source))?;
    let runner_kind = RunnerKind::parse(&runner_kind)
        .ok_or_else(|| corrupt_run(&id, format!("unknown runner `{runner_kind}`")))?;
    let key: ResourceKey = resource_key
        .parse()
        .map_err(|source| corrupt_run(&id, source))?;
    let fingerprint =
        StateFingerprint::new(&state_fingerprint).map_err(|source| corrupt_run(&id, source))?;
    let state = decode_state(&id, &state_kind, phase.as_deref(), ended_at, summary, error)?;
    let tokens = tokens
        .map(|value| u64::try_from(value).map_err(|_| corrupt_run(&id, "tokens are negative")))
        .transpose()?;

    Run::restore(
        RunSpec {
            id: run_id,
            playbook: &playbook,
            runner_kind,
            harness_session_id: harness_session_id.as_deref(),
            resource_key: key,
            state_fingerprint: fingerprint,
            started_at: u64::try_from(started_at)
                .map_err(|_| corrupt_run(&id, "started_at is negative"))?,
            tokens,
            cost,
        },
        state,
    )
    .map_err(|error| corrupt_run(&id, error))
}

fn decode_state(
    id: &str,
    kind: &str,
    phase: Option<&str>,
    ended_at: Option<i64>,
    summary: Option<String>,
    error: Option<String>,
) -> Result<RunState, StoreError> {
    let ended = || {
        ended_at
            .ok_or_else(|| corrupt_run(id, "missing ended_at"))
            .and_then(|value| {
                u64::try_from(value).map_err(|_| corrupt_run(id, "ended_at is negative"))
            })
    };

    Ok(match kind {
        "active" => RunState::Active {
            phase: parse_active_phase(id, phase)?,
        },
        "succeeded" => RunState::Succeeded {
            ended_at: ended()?,
            summary,
        },
        "completed_with_hook_error" => RunState::CompletedWithHookError {
            ended_at: ended()?,
            summary,
            hook_error: error.ok_or_else(|| corrupt_run(id, "missing hook error"))?,
        },
        "failed" => RunState::Failed {
            ended_at: ended()?,
            phase: parse_failure_phase(id, phase)?,
            error: error.unwrap_or_default(),
        },
        "timed_out" => RunState::TimedOut {
            ended_at: ended()?,
            phase: parse_failure_phase(id, phase)?,
        },
        "interrupted" => RunState::Interrupted { ended_at: ended()? },
        "cancelled" => RunState::Cancelled { ended_at: ended()? },
        other => return Err(corrupt_run(id, format!("unknown state `{other}`"))),
    })
}

fn parse_active_phase(id: &str, phase: Option<&str>) -> Result<ActivePhase, StoreError> {
    let Some(label) = phase else {
        return Err(corrupt_run(id, "missing active phase"));
    };
    ActivePhase::parse(label)
        .ok_or_else(|| corrupt_run(id, format!("unknown active phase `{label}`")))
}

fn parse_failure_phase(id: &str, phase: Option<&str>) -> Result<FailurePhase, StoreError> {
    let Some(label) = phase else {
        return Err(corrupt_run(id, "missing failure phase"));
    };
    FailurePhase::parse(label)
        .ok_or_else(|| corrupt_run(id, format!("unknown failure phase `{label}`")))
}

fn corrupt_run(id: &str, message: impl std::fmt::Display) -> StoreError {
    StoreError::corrupt(format!("run `{id}`: {message}"))
}

/// One audit row, as read from the table.
struct StoredAuditRow {
    playbook: String,
    resource_key: String,
    state_fingerprint: String,
    evaluated_at: i64,
    decision_kind: String,
    decision_detail: String,
    run_id: Option<String>,
}

fn load_audit_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredAuditRow> {
    Ok(StoredAuditRow {
        playbook: row.get(0)?,
        resource_key: row.get(1)?,
        state_fingerprint: row.get(2)?,
        evaluated_at: row.get(3)?,
        decision_kind: row.get(4)?,
        decision_detail: row.get(5)?,
        run_id: row.get(6)?,
    })
}

fn decode_audit(stored: StoredAuditRow) -> Result<TriggerAudit, StoreError> {
    let decision: TriggerDecision = serde_json::from_str(&stored.decision_detail)
        .map_err(|error| StoreError::corrupt(format!("trigger audit decision: {error}")))?;
    if stored.decision_kind != decision_kind(&decision) {
        return Err(StoreError::corrupt(format!(
            "trigger audit says `{}` but stores a `{}` decision",
            stored.decision_kind,
            decision_kind(&decision)
        )));
    }

    Ok(TriggerAudit::new(
        stored.playbook,
        stored
            .resource_key
            .parse()
            .map_err(|error| StoreError::corrupt(format!("trigger audit resource: {error}")))?,
        StateFingerprint::new(&stored.state_fingerprint)
            .map_err(|error| StoreError::corrupt(format!("trigger audit fingerprint: {error}")))?,
        u64::try_from(stored.evaluated_at)
            .map_err(|_| StoreError::corrupt("trigger audit time is negative"))?,
        decision,
        stored
            .run_id
            .map(RunId::new)
            .transpose()
            .map_err(|error| StoreError::corrupt(format!("trigger audit run id: {error}")))?,
    ))
}

fn decision_kind(decision: &TriggerDecision) -> &'static str {
    match decision {
        TriggerDecision::Fire { .. } => "fire",
        TriggerDecision::Skip(_) => "skip",
    }
}

fn store_error(error: impl std::fmt::Display) -> StoreError {
    StoreError::backend(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::adapters::lockfile::RucheLock;
    use crate::domain::ActivePhase;

    struct TempDir {
        path: PathBuf,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-sqlite-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn run(
        id: &str,
        playbook: &str,
        resource: &str,
        fingerprint: &str,
        started_at: u64,
        state: RunState,
    ) -> Run {
        Run::restore(
            RunSpec {
                id: RunId::new(id).unwrap(),
                playbook,
                runner_kind: RunnerKind::Shell,
                harness_session_id: Some("session-1"),
                resource_key: ResourceKey::jira(resource).unwrap(),
                state_fingerprint: StateFingerprint::new(fingerprint).unwrap(),
                started_at,
                tokens: None,
                cost: None,
            },
            state,
        )
        .unwrap()
    }

    fn simple(id: &str, state: RunState) -> Run {
        run(id, "deploy", "SAM-1", "fp-1", 100, state)
    }

    fn active(id: &str) -> Run {
        simple(
            id,
            RunState::Active {
                phase: ActivePhase::Executing,
            },
        )
    }

    fn every_state() -> Vec<RunState> {
        vec![
            RunState::Active {
                phase: ActivePhase::HookBefore,
            },
            RunState::Active {
                phase: ActivePhase::Executing,
            },
            RunState::Active {
                phase: ActivePhase::HookAfter,
            },
            RunState::Succeeded {
                ended_at: 110,
                summary: Some("done".to_owned()),
            },
            RunState::Succeeded {
                ended_at: 110,
                summary: None,
            },
            RunState::CompletedWithHookError {
                ended_at: 120,
                summary: Some("deployed".to_owned()),
                hook_error: "hook exited 2".to_owned(),
            },
            RunState::Failed {
                ended_at: 130,
                phase: FailurePhase::HookBefore,
                error: "before failed".to_owned(),
            },
            RunState::Failed {
                ended_at: 130,
                phase: FailurePhase::Runner,
                error: "runner failed".to_owned(),
            },
            RunState::TimedOut {
                ended_at: 140,
                phase: FailurePhase::HookBefore,
            },
            RunState::TimedOut {
                ended_at: 140,
                phase: FailurePhase::Runner,
            },
            RunState::Interrupted { ended_at: 150 },
            RunState::Cancelled { ended_at: 160 },
        ]
    }

    #[test]
    fn round_trips_every_run_state() {
        let mut store = SqliteStore::in_memory().unwrap();
        let states = every_state();

        for (index, state) in states.iter().enumerate() {
            let saved = simple(&format!("run-{index}"), state.clone());
            store.save_run(&saved).unwrap();

            let loaded = store
                .get_run(saved.id())
                .unwrap()
                .expect("the run must exist");
            assert_eq!(loaded.state(), state, "state {state:?} did not round-trip");
            assert_eq!(loaded.playbook(), "deploy");
            assert_eq!(loaded.runner_kind(), RunnerKind::Shell);
            assert_eq!(loaded.harness_session_id(), Some("session-1"));
            assert_eq!(loaded.resource_key().to_string(), "jira:SAM-1");
            assert_eq!(loaded.state_fingerprint().to_string(), "fp-1");
            assert_eq!(loaded.started_at(), 100);
        }

        assert_eq!(
            store
                .list_runs_for_resource("deploy", &key())
                .unwrap()
                .len(),
            states.len()
        );
    }

    fn key() -> ResourceKey {
        ResourceKey::jira("SAM-1").unwrap()
    }

    #[test]
    fn saving_a_run_twice_updates_it_in_place() {
        let mut store = SqliteStore::in_memory().unwrap();
        let mut saved = active("run-1");
        store.save_run(&saved).unwrap();

        saved.enter_hook_after().unwrap();
        saved.succeed(200, Some("done".to_owned())).unwrap();
        store.save_run(&saved).unwrap();

        assert_eq!(
            store.get_run(saved.id()).unwrap().unwrap().state(),
            saved.state()
        );
        assert_eq!(
            store
                .list_runs_for_resource("deploy", &key())
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn usage_round_trips_and_survives_an_update() {
        let mut store = SqliteStore::in_memory().unwrap();
        let mut saved = simple(
            "run-usage",
            RunState::Succeeded {
                ended_at: 110,
                summary: Some("done".to_owned()),
            },
        );
        store.save_run(&saved).unwrap();
        assert_eq!(store.get_run(saved.id()).unwrap().unwrap().tokens(), None);

        saved.record_usage(Some(2_500), Some(0.125)).unwrap();
        store.save_run(&saved).unwrap();

        let loaded = store.get_run(saved.id()).unwrap().unwrap();
        assert_eq!(loaded.tokens(), Some(2_500));
        assert_eq!(loaded.cost(), Some(0.125));

        let listed = store
            .list_runs_for_resource("deploy", &key())
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(listed.tokens(), Some(2_500));
        assert_eq!(listed.cost(), Some(0.125));
    }

    #[test]
    fn a_corrupt_cost_or_session_is_rejected_by_restore() {
        let mut store = SqliteStore::in_memory().unwrap();
        store.save_run(&active("run-1")).unwrap();
        store
            .connection
            .execute("UPDATE runs SET cost = -1.0 WHERE id = 'run-1'", [])
            .unwrap();

        let error = store.get_run(&RunId::new("run-1").unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
        assert!(error.to_string().contains("run-1"), "{error}");

        store
            .connection
            .execute(
                "UPDATE runs SET cost = NULL, harness_session_id = '   ' WHERE id = 'run-1'",
                [],
            )
            .unwrap();
        let error = store.get_run(&RunId::new("run-1").unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
        assert!(error.to_string().contains("run-1"), "{error}");

        // Listing decodes rows through the same fallible restore path.
        let error = store.list_runs(None, None).unwrap_err();
        assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    }

    #[test]
    fn an_unknown_stored_runner_is_reported_as_corrupt() {
        let mut store = SqliteStore::in_memory().unwrap();
        store.save_run(&active("run-1")).unwrap();
        store
            .connection
            .execute(
                "UPDATE runs SET runner_kind = 'telepathy' WHERE id = 'run-1'",
                [],
            )
            .unwrap();

        let error = store.get_run(&RunId::new("run-1").unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
        assert!(error.to_string().contains("telepathy"), "{error}");
    }

    #[test]
    fn a_negative_stored_token_is_reported_as_corrupt() {
        let mut store = SqliteStore::in_memory().unwrap();
        store.save_run(&active("run-1")).unwrap();
        store
            .connection
            .execute("UPDATE runs SET tokens = -1 WHERE id = 'run-1'", [])
            .unwrap();

        let error = store.get_run(&RunId::new("run-1").unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::Corrupt(_)));
    }

    #[test]
    fn lists_only_the_runs_of_one_playbook_and_resource_in_start_order() {
        let mut store = SqliteStore::in_memory().unwrap();
        let other_key = ResourceKey::jira("SAM-2").unwrap();
        let failed = |id: &str, resource: &str, started_at: u64| {
            run(
                id,
                "deploy",
                resource,
                "fp-1",
                started_at,
                RunState::Failed {
                    ended_at: started_at + 1,
                    phase: FailurePhase::Runner,
                    error: "boom".to_owned(),
                },
            )
        };

        let first = failed("run-1", "SAM-1", 100);
        let second = failed("run-2", "SAM-1", 200);
        store.save_run(&second).unwrap();
        store.save_run(&first).unwrap();
        store
            .save_run(&failed("run-other-key", "SAM-2", 150))
            .unwrap();
        store
            .save_run(&run(
                "run-other-playbook",
                "maintain",
                "SAM-1",
                "fp-1",
                150,
                RunState::Cancelled { ended_at: 151 },
            ))
            .unwrap();
        assert_ne!(first.resource_key(), &other_key);

        let runs = store.list_runs_for_resource("deploy", &key()).unwrap();
        assert_eq!(
            runs.iter().map(Run::id).collect::<Vec<&RunId>>(),
            vec![first.id(), second.id()]
        );
    }

    #[test]
    fn has_active_run_tracks_the_execution_slot() {
        let mut store = SqliteStore::in_memory().unwrap();
        assert!(!store.has_active_run().unwrap());

        store.save_run(&active("run-1")).unwrap();
        assert!(store.has_active_run().unwrap());

        let mut finished = active("run-1");
        finished.succeed(200, None).unwrap();
        store.save_run(&finished).unwrap();
        assert!(!store.has_active_run().unwrap());
    }

    #[test]
    fn recovery_interrupts_every_active_run_and_nothing_else() {
        let mut store = SqliteStore::in_memory().unwrap();
        store.save_run(&active("run-active")).unwrap();
        let finished = simple(
            "run-finished",
            RunState::Succeeded {
                ended_at: 110,
                summary: None,
            },
        );
        store.save_run(&finished).unwrap();

        assert_eq!(store.recover_interrupted_runs(500).unwrap(), 1);
        assert_eq!(
            store.get_run(finished.id()).unwrap().unwrap().state(),
            finished.state()
        );
        assert_eq!(
            store
                .get_run(&RunId::new("run-active").unwrap())
                .unwrap()
                .unwrap()
                .state(),
            &RunState::Interrupted { ended_at: 500 }
        );
        assert!(!store.has_active_run().unwrap());
        assert_eq!(store.recover_interrupted_runs(600).unwrap(), 0);
    }

    fn audit(playbook: &str, evaluated_at: u64, decision: TriggerDecision) -> TriggerAudit {
        let run_id = match decision_kind(&decision) {
            "fire" => Some(RunId::new("run-1").unwrap()),
            _ => None,
        };
        TriggerAudit::new(
            playbook,
            key(),
            StateFingerprint::new("fp-1").unwrap(),
            evaluated_at,
            decision,
            run_id,
        )
    }

    #[test]
    fn round_trips_every_audit_decision() {
        let mut store = SqliteStore::in_memory().unwrap();
        let audits = [
            audit("deploy", 100, TriggerDecision::Fire { attempt: 2 }),
            audit(
                "deploy",
                200,
                TriggerDecision::Skip(crate::domain::SkipReason::AttemptsExhausted {
                    attempts: 3,
                    max_attempts: 3,
                }),
            ),
            audit(
                "deploy",
                300,
                TriggerDecision::Skip(crate::domain::SkipReason::InCooldown { until: 400 }),
            ),
        ];
        for recorded in &audits {
            store.record_audit(recorded).unwrap();
        }

        assert_eq!(store.list_audits(None).unwrap(), audits);
        assert_eq!(store.list_audits(Some("deploy")).unwrap(), audits);
        assert!(store.list_audits(Some("maintain")).unwrap().is_empty());
    }

    fn audit_for(
        playbook: &str,
        key: &ResourceKey,
        fingerprint: &str,
        evaluated_at: u64,
        decision: TriggerDecision,
    ) -> TriggerAudit {
        TriggerAudit::new(
            playbook,
            key.clone(),
            StateFingerprint::new(fingerprint).unwrap(),
            evaluated_at,
            decision,
            None,
        )
    }

    #[test]
    fn latest_audit_selects_the_newest_row_for_the_exact_playbook_and_key() {
        use crate::domain::SkipReason;

        let mut store = SqliteStore::in_memory().unwrap();
        let first_key = key();
        let second_key = ResourceKey::jira("SAM-2").unwrap();
        let third_key = ResourceKey::gitlab_mr("group/project", 7).unwrap();

        // Interleave Playbooks and ResourceKeys so neither row id nor the
        // Playbook filter alone can produce the right answer.
        let rows = [
            audit_for(
                "deploy",
                &first_key,
                "fp-a",
                100,
                TriggerDecision::Skip(SkipReason::SlotBusy),
            ),
            audit_for(
                "maintain",
                &first_key,
                "fp-b",
                110,
                TriggerDecision::Fire { attempt: 1 },
            ),
            audit_for(
                "deploy",
                &second_key,
                "fp-c",
                120,
                TriggerDecision::Skip(SkipReason::AlreadySucceeded),
            ),
            audit_for(
                "deploy",
                &first_key,
                "fp-d",
                130,
                TriggerDecision::Fire { attempt: 2 },
            ),
            audit_for(
                "maintain",
                &third_key,
                "fp-e",
                140,
                TriggerDecision::Skip(SkipReason::Cancelled),
            ),
            audit_for(
                "deploy",
                &second_key,
                "fp-f",
                150,
                TriggerDecision::Skip(SkipReason::InCooldown { until: 200 }),
            ),
        ];
        for row in &rows {
            store.record_audit(row).unwrap();
        }

        let latest = store.latest_audit("deploy", &first_key).unwrap().unwrap();
        assert_eq!(latest, rows[3], "the newest row of the exact pair must win");
        assert_eq!(latest.state_fingerprint.to_string(), "fp-d");

        let latest = store.latest_audit("deploy", &second_key).unwrap().unwrap();
        assert_eq!(latest, rows[5]);

        assert_eq!(store.latest_audit("maintain", &second_key).unwrap(), None);
        assert_eq!(store.latest_audit("review", &first_key).unwrap(), None);
        assert_eq!(
            store.latest_audit("maintain", &third_key).unwrap(),
            Some(rows[4].clone())
        );
    }

    #[test]
    fn correlations_are_readable_from_both_sides() {
        let mut store = SqliteStore::in_memory().unwrap();

        let jira = ResourceKey::jira("SAM-1").unwrap();
        let merge_request = ResourceKey::gitlab_mr("group/project", 7).unwrap();
        let correlation = Correlation::new(jira.clone(), merge_request.clone());
        store.save_correlation(&correlation).unwrap();
        store.save_correlation(&correlation).unwrap();

        assert_eq!(
            store.list_correlations(&jira).unwrap(),
            vec![correlation.clone()]
        );
        assert_eq!(
            store.list_correlations(&merge_request).unwrap(),
            vec![correlation.clone()]
        );
        assert!(
            store
                .list_correlations(&ResourceKey::jira("SAM-2").unwrap())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn opening_a_database_applies_the_pragmas() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let store = SqliteStore::open(&ruche_dir).unwrap();

        let journal_mode: String = store
            .connection
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        let foreign_keys: bool = store
            .connection
            .pragma_query_value(None, "foreign_keys", |row| row.get(0))
            .unwrap();
        let busy_timeout: i64 = store
            .connection
            .pragma_query_value(None, "busy_timeout", |row| row.get(0))
            .unwrap();
        let user_version: i64 = store
            .connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();

        assert_eq!(journal_mode, "wal");
        assert!(foreign_keys);
        assert_eq!(busy_timeout, BUSY_TIMEOUT_MS);
        assert_eq!(user_version, MIGRATIONS.len() as i64);
    }

    #[test]
    fn an_existing_database_gains_the_new_indexes() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        fs::create_dir_all(&ruche_dir).unwrap();
        let path = ruche_dir.join(DATABASE_FILE);
        {
            // Start from the schema and version a previous binary left behind.
            let connection = Connection::open(&path).unwrap();
            connection.execute_batch(MIGRATION_001_INIT).unwrap();
            connection.pragma_update(None, "user_version", 1).unwrap();
        }

        let store = SqliteStore::open(&ruche_dir).unwrap();
        let user_version: i64 = store
            .connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(user_version, MIGRATIONS.len() as i64);

        for (name, migration) in [
            ("runs_by_resource_started", "002"),
            ("audit_by_resource", "003"),
            ("correlations_by_to_key", "004"),
            ("audit_by_playbook", "004"),
        ] {
            let index: i64 = store
                .connection
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master \
                     WHERE type = 'index' AND name = ?1",
                    [name],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                index, 1,
                "migration {migration} must add the `{name}` index"
            );
        }
        assert!(store.list_runs(None, None).unwrap().is_empty());
    }

    #[test]
    fn a_version_three_database_gains_the_004_indexes() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        fs::create_dir_all(&ruche_dir).unwrap();
        let path = ruche_dir.join(DATABASE_FILE);
        {
            // The schema exactly as the previous binary left it.
            let connection = Connection::open(&path).unwrap();
            for migration in &MIGRATIONS[..3] {
                connection.execute_batch(migration).unwrap();
            }
            connection.pragma_update(None, "user_version", 3).unwrap();
        }

        let store = SqliteStore::open(&ruche_dir).unwrap();
        let user_version: i64 = store
            .connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(
            user_version,
            MIGRATIONS.len() as i64,
            "later migrations must bump user_version"
        );

        for name in ["correlations_by_to_key", "audit_by_playbook"] {
            let index: i64 = store
                .connection
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master \
                     WHERE type = 'index' AND name = ?1",
                    [name],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(index, 1, "migration 004 must add the `{name}` index");
        }
        let table: i64 = store
            .connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master \
                 WHERE type = 'table' AND name = 'budget_resets'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(table, 1, "migration 005 must create `budget_resets`");
    }

    #[test]
    fn a_version_four_database_gains_the_budget_resets_table() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        fs::create_dir_all(&ruche_dir).unwrap();
        let path = ruche_dir.join(DATABASE_FILE);
        {
            let connection = Connection::open(&path).unwrap();
            for migration in &MIGRATIONS[..4] {
                connection.execute_batch(migration).unwrap();
            }
            connection.pragma_update(None, "user_version", 4).unwrap();
        }

        let mut store = SqliteStore::open(&ruche_dir).unwrap();
        let user_version: i64 = store
            .connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(user_version, 5, "migration 005 must bump user_version");
        store.record_budget_reset("deploy", &key(), 700).unwrap();
        assert_eq!(
            store.latest_budget_reset("deploy", &key()).unwrap(),
            Some(700)
        );
    }

    #[test]
    fn budget_resets_are_scoped_to_playbook_and_resource_and_keep_the_newest() {
        let mut store = SqliteStore::in_memory().unwrap();
        let first = key();
        let second = ResourceKey::jira("SAM-2").unwrap();
        assert_eq!(store.latest_budget_reset("deploy", &first).unwrap(), None);

        store.record_budget_reset("deploy", &first, 100).unwrap();
        store.record_budget_reset("deploy", &first, 250).unwrap();
        store.record_budget_reset("deploy", &first, 150).unwrap();
        store.record_budget_reset("maintain", &first, 300).unwrap();
        store.record_budget_reset("deploy", &second, 400).unwrap();

        assert_eq!(
            store.latest_budget_reset("deploy", &first).unwrap(),
            Some(250),
            "an older marker must not move the reset backwards"
        );
        assert_eq!(
            store.latest_budget_reset("maintain", &first).unwrap(),
            Some(300)
        );
        assert_eq!(
            store.latest_budget_reset("deploy", &second).unwrap(),
            Some(400)
        );
        assert_eq!(
            store.latest_budget_reset("maintain", &second).unwrap(),
            None
        );
    }

    #[test]
    fn budget_resets_persist_across_reopen_and_read_only_access() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        {
            let mut store = SqliteStore::open(&ruche_dir).unwrap();
            store.record_budget_reset("deploy", &key(), 900).unwrap();
        }
        let read_only = SqliteStore::open_read_only(&ruche_dir).unwrap();
        assert_eq!(
            read_only.latest_budget_reset("deploy", &key()).unwrap(),
            Some(900)
        );
        drop(read_only);

        let store = SqliteStore::open(&ruche_dir).unwrap();
        assert_eq!(
            store.latest_budget_reset("deploy", &key()).unwrap(),
            Some(900)
        );
    }

    #[test]
    fn a_database_from_a_newer_binary_is_rejected() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        {
            let store = SqliteStore::open(&ruche_dir).unwrap();
            store
                .connection
                .pragma_update(None, "user_version", MIGRATIONS.len() as i64 + 1)
                .unwrap();
        }

        let error = SqliteStore::open(&ruche_dir).unwrap_err();
        match error {
            SqliteStoreError::UnknownVersion { found, known } => {
                assert_eq!(found, MIGRATIONS.len() as i64 + 1);
                assert_eq!(known, MIGRATIONS.len());
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[test]
    fn a_failed_migration_rolls_back_its_schema_and_version() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        fs::create_dir_all(&ruche_dir).unwrap();
        let path = ruche_dir.join(DATABASE_FILE);

        // Make the initial migration fail after it has already created `runs`
        // and its index, so a missing transaction would leave half a schema.
        {
            let connection = Connection::open(&path).unwrap();
            connection
                .execute_batch("CREATE TABLE correlations (conflict INTEGER);")
                .unwrap();
        }

        let error = SqliteStore::open(&ruche_dir).unwrap_err();
        assert!(
            matches!(&error, SqliteStoreError::Database(_)),
            "unexpected error: {error}"
        );

        let connection = Connection::open(&path).unwrap();
        let user_version: i64 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        let created: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master \
                 WHERE name IN ('runs', 'runs_by_resource')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            user_version, 0,
            "a failed migration must not bump the version"
        );
        assert_eq!(
            created, 0,
            "a failed migration must not leave half the schema behind"
        );
        connection
            .execute_batch("DROP TABLE correlations;")
            .unwrap();
        drop(connection);

        SqliteStore::open(&ruche_dir).unwrap();
    }

    #[test]
    fn a_state_directory_survives_a_crash_and_recovery() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        let lock = RucheLock::acquire(&ruche_dir).unwrap();

        {
            let mut store = SqliteStore::open(&ruche_dir).unwrap();
            store.save_run(&active("run-crashed")).unwrap();
        }

        assert!(ruche_dir.join(DATABASE_FILE).is_file());
        drop(lock);
        assert!(
            ruche_dir
                .join(crate::adapters::lockfile::LOCK_FILE)
                .is_file()
        );

        let mut store = SqliteStore::open(&ruche_dir).unwrap();
        assert!(store.has_active_run().unwrap());
        assert_eq!(store.recover_interrupted_runs(700).unwrap(), 1);
        assert_eq!(
            store
                .get_run(&RunId::new("run-crashed").unwrap())
                .unwrap()
                .unwrap()
                .state(),
            &RunState::Interrupted { ended_at: 700 }
        );
    }

    fn snapshot(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        let mut paths: Vec<PathBuf> = fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        paths.sort();
        paths
            .into_iter()
            .map(|path| {
                let name = path.strip_prefix(root).unwrap().to_path_buf();
                (name, fs::read(&path).unwrap())
            })
            .collect()
    }

    #[test]
    fn a_read_only_snapshot_leaves_the_database_untouched() {
        let directory = TempDir::new();
        {
            let mut store = SqliteStore::open(&directory.path).unwrap();
            store
                .save_run(&simple(
                    "run-1",
                    RunState::Succeeded {
                        ended_at: 110,
                        summary: Some("done".to_owned()),
                    },
                ))
                .unwrap();
        }

        let before = snapshot(&directory.path);
        {
            let store = SqliteStore::open_read_only(&directory.path).unwrap();
            assert_eq!(store.list_runs(None, None).unwrap().len(), 1);
            assert!(!store.has_active_run().unwrap());
        }
        assert_eq!(snapshot(&directory.path), before);
    }

    #[test]
    fn the_read_only_uri_preserves_path_structure() {
        let cases = [
            (
                "/tmp/odd ?#%\\ dir/ruche.sqlite3",
                "file:/tmp/odd%20%3F%23%25%5C%20dir/ruche.sqlite3?immutable=1",
            ),
            (
                "//tmp/ruche/ruche.sqlite3",
                "file:/%2Ftmp/ruche/ruche.sqlite3?immutable=1",
            ),
        ];

        for (path, expected) in cases {
            assert_eq!(immutable_uri(Path::new(path)), expected, "path: {path}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn read_only_snapshots_accept_uri_sensitive_paths() {
        let directory = TempDir::new();
        // POSIX treats a leading `//` like `/`; SQLite must not read it as a
        // URI authority.
        let double_slash = PathBuf::from(format!("/{}", directory.path.display()));
        let paths = [double_slash, directory.path.join("odd ? # % \\ state")];

        for path in paths {
            {
                let mut store = SqliteStore::open(&path).unwrap();
                store
                    .save_run(&simple(
                        "run-1",
                        RunState::Succeeded {
                            ended_at: 110,
                            summary: Some("done".to_owned()),
                        },
                    ))
                    .unwrap();
            }

            let before = snapshot(&path);
            {
                let store = SqliteStore::open_read_only(&path).unwrap();
                assert_eq!(store.list_runs(None, None).unwrap().len(), 1);
                assert!(!store.has_active_run().unwrap());
            }
            assert_eq!(
                snapshot(&path),
                before,
                "a read-only open must not create sidecars or touch the database"
            );
        }
    }

    #[test]
    fn a_read_only_snapshot_refuses_writes() {
        let directory = TempDir::new();
        {
            SqliteStore::open(&directory.path).unwrap();
        }

        let mut store = SqliteStore::open_read_only(&directory.path).unwrap();
        assert!(
            store
                .save_run(&simple(
                    "run-1",
                    RunState::Succeeded {
                        ended_at: 110,
                        summary: None,
                    },
                ))
                .is_err(),
            "a read-only store must refuse writes"
        );
    }

    #[test]
    fn a_corrupt_row_is_reported_as_corrupt() {
        let mut store = SqliteStore::in_memory().unwrap();
        store.save_run(&active("run-1")).unwrap();
        store
            .connection
            .execute(
                "UPDATE runs SET state_kind = 'exploded' WHERE id = 'run-1'",
                [],
            )
            .unwrap();

        let error = store.get_run(&RunId::new("run-1").unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::Corrupt(_)));
    }
}

//! Coordination for adapter unit tests that start real child processes.
//!
//! A fixture executable is written through a descriptor that any concurrent
//! fork inherits. Until that child execs, the file is still open for writing
//! and running it fails with `ETXTBSY` (text file busy). Both test modules that
//! start processes therefore hold one process-wide lock for their whole body,
//! so a fixture is never written while another test forks.

use std::sync::{Mutex, MutexGuard};

/// Held by every adapter test that may fork, for its whole body.
static PROCESSES: Mutex<()> = Mutex::new(());

/// Serialize a test with every other test that starts child processes.
pub(crate) fn serialize_processes() -> MutexGuard<'static, ()> {
    PROCESSES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

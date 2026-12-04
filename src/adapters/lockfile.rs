//! The `.ruche/` daemon lock.
//!
//! Only one Daemon may own a state directory. The lock is an atomically
//! created file holding the owner's process id; it disappears when the
//! [`RucheLock`] is dropped, so a clean shutdown leaves no trace.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use thiserror::Error;

/// Name of the lock file inside `.ruche/`.
pub const LOCK_FILE: &str = "ruche.lock";

/// Proof that this process owns a `.ruche/` state directory.
#[derive(Debug)]
pub struct RucheLock {
    directory: PathBuf,
    path: PathBuf,
}

impl RucheLock {
    /// Take the lock of `ruche_dir`, creating the directory if needed.
    ///
    /// # Errors
    ///
    /// Returns [`LockError::Held`] when another process already holds the lock,
    /// and [`LockError::Directory`] or [`LockError::Create`] on I/O failure.
    pub fn acquire(ruche_dir: &Path) -> Result<Self, LockError> {
        fs::create_dir_all(ruche_dir).map_err(|source| LockError::Directory {
            path: ruche_dir.to_path_buf(),
            source,
        })?;

        let path = ruche_dir.join(LOCK_FILE);
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(mut file) => {
                let _ = writeln!(file, "{}", std::process::id());
                Ok(Self {
                    directory: ruche_dir.to_path_buf(),
                    path,
                })
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                Err(LockError::Held { path })
            }
            Err(source) => Err(LockError::Create { path, source }),
        }
    }

    /// The state directory this lock protects.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// The lock file itself.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for RucheLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Why a lock could not be acquired.
#[derive(Debug, Error)]
pub enum LockError {
    /// The state directory could not be created.
    #[error("cannot create the state directory `{path}`: {source}")]
    Directory {
        /// The offending path.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: io::Error,
    },
    /// Another process owns the state directory.
    #[error("another daemon holds `{path}`; stop it, or remove the file if it is stale")]
    Held {
        /// The lock file that is already present.
        path: PathBuf,
    },
    /// The lock file could not be created.
    #[error("cannot create the lock file `{path}`: {source}")]
    Create {
        /// The offending path.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: io::Error,
    },
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    static NEXT: AtomicU32 = AtomicU32::new(0);

    impl TempDir {
        fn new() -> Self {
            let unique = format!(
                "ruche-lock-{}-{}",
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

    #[test]
    fn acquiring_creates_the_directory_and_the_lock_file() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let lock = RucheLock::acquire(&ruche_dir).unwrap();

        assert_eq!(lock.directory(), ruche_dir);
        assert_eq!(lock.path(), ruche_dir.join(LOCK_FILE));
        assert!(lock.path().is_file());
        let pid = fs::read_to_string(lock.path()).unwrap();
        assert_eq!(pid.trim(), std::process::id().to_string());
    }

    #[test]
    fn a_second_daemon_cannot_take_the_lock() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let _held = RucheLock::acquire(&ruche_dir).unwrap();
        let error = RucheLock::acquire(&ruche_dir).unwrap_err();

        assert!(matches!(error, LockError::Held { .. }));
        assert!(ruche_dir.join(LOCK_FILE).is_file());
    }

    #[test]
    fn dropping_the_lock_removes_the_file_and_allows_another_owner() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let first = RucheLock::acquire(&ruche_dir).unwrap();
        let lock_path = first.path().to_path_buf();
        drop(first);
        assert!(!lock_path.exists());

        let second = RucheLock::acquire(&ruche_dir).unwrap();
        assert!(second.path().is_file());
    }

    #[test]
    fn a_path_that_is_a_file_fails_cleanly() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join("not-a-directory");
        fs::write(&ruche_dir, b"file").unwrap();

        let error = RucheLock::acquire(&ruche_dir).unwrap_err();
        assert!(matches!(error, LockError::Directory { .. }));
    }
}

//! The `.ruche/` daemon lock.
//!
//! Only one Daemon may own a state directory. The lock is an OS advisory lock
//! on `.ruche/ruche.lock`, held for as long as the [`RucheLock`] lives. A crash
//! or a `SIGKILL` releases the lock with the process, so a file left on disk by
//! a dead Daemon never blocks the next one. The file itself only records the
//! owner's process id for diagnostics; it stays on disk when the lock is
//! released and is reused by the next owner. A clean shutdown does not remove
//! it.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use thiserror::Error;

/// Name of the lock file inside `.ruche/`.
pub const LOCK_FILE: &str = "ruche.lock";

/// Proof that this process owns a `.ruche/` state directory.
#[derive(Debug)]
pub struct RucheLock {
    directory: PathBuf,
    path: PathBuf,
    /// Holding the open file is what holds the advisory lock.
    file: File,
}

impl RucheLock {
    /// Take the lock of `ruche_dir`, creating the directory if needed.
    ///
    /// The lock file is opened without truncating it, so a process that loses
    /// the race cannot wipe the owner's process id before it fails.
    ///
    /// # Errors
    ///
    /// Returns [`LockError::Held`] when another live process holds the lock,
    /// and [`LockError::Directory`] or [`LockError::Create`] on I/O failure.
    pub fn acquire(ruche_dir: &Path) -> Result<Self, LockError> {
        fs::create_dir_all(ruche_dir).map_err(|source| LockError::Directory {
            path: ruche_dir.to_path_buf(),
            source,
        })?;

        let path = ruche_dir.join(LOCK_FILE);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| LockError::Create {
                path: path.clone(),
                source,
            })?;

        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(LockError::Held { path }),
            Err(TryLockError::Error(source)) => {
                return Err(LockError::Create { path, source });
            }
        }

        // The lock is ours: replace whatever a dead owner left behind.
        let write = |source| LockError::Create {
            path: path.clone(),
            source,
        };
        file.set_len(0).map_err(write)?;
        file.seek(SeekFrom::Start(0)).map_err(write)?;
        writeln!(file, "{}", std::process::id()).map_err(write)?;
        file.flush().map_err(write)?;

        Ok(Self {
            directory: ruche_dir.to_path_buf(),
            path,
            file,
        })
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
        // Release the advisory lock but leave the file on disk: the next owner
        // reopens it, which keeps the inode stable and avoids unlink races.
        let _ = self.file.unlock();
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
        source: std::io::Error,
    },
    /// Another process owns the state directory.
    #[error("another daemon holds `{path}`; stop it before starting a new one")]
    Held {
        /// The lock file that is already present.
        path: PathBuf,
    },
    /// The lock file could not be opened, locked or written.
    #[error("cannot create or update the lock file `{path}`: {source}")]
    Create {
        /// The offending path.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: std::io::Error,
    },
}

#[cfg(test)]
mod tests {
    use std::io::Read;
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

    /// Read the owner pid through the lock's own handle.
    ///
    /// On Windows the `LockFileEx` byte-range lock denies reads through any
    /// other handle, including a second one opened by the same process.
    fn owner_pid(lock: &RucheLock) -> String {
        let mut file = &lock.file;
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        text.trim().to_owned()
    }

    #[test]
    fn acquiring_creates_the_directory_and_the_lock_file() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let lock = RucheLock::acquire(&ruche_dir).unwrap();

        assert_eq!(lock.directory(), ruche_dir);
        assert_eq!(lock.path(), ruche_dir.join(LOCK_FILE));
        assert!(lock.path().is_file());
        assert_eq!(owner_pid(&lock), std::process::id().to_string());
    }

    #[test]
    fn a_second_daemon_cannot_take_the_lock() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let held = RucheLock::acquire(&ruche_dir).unwrap();
        let error = RucheLock::acquire(&ruche_dir).unwrap_err();

        assert!(matches!(error, LockError::Held { .. }));
        assert!(ruche_dir.join(LOCK_FILE).is_file());
        assert_eq!(owner_pid(&held), std::process::id().to_string());
    }

    #[test]
    fn a_stale_lock_file_is_reclaimed_and_its_pid_replaced() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");
        fs::create_dir_all(&ruche_dir).unwrap();
        let path = ruche_dir.join(LOCK_FILE);
        // No live file lock backs this file: a dead Daemon left it behind.
        fs::write(&path, b"999999\n").unwrap();

        let lock = RucheLock::acquire(&ruche_dir).unwrap();

        assert_eq!(owner_pid(&lock), std::process::id().to_string());
    }

    #[test]
    fn dropping_the_lock_keeps_the_file_and_allows_another_owner() {
        let temp = TempDir::new();
        let ruche_dir = temp.path.join(".ruche");

        let first = RucheLock::acquire(&ruche_dir).unwrap();
        let lock_path = first.path().to_path_buf();
        drop(first);
        assert!(lock_path.is_file());

        let second = RucheLock::acquire(&ruche_dir).unwrap();
        assert!(second.path().is_file());
        assert_eq!(owner_pid(&second), std::process::id().to_string());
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

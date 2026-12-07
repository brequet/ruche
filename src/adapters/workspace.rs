//! Workspace preparation shared by the shell and Harness adapters.
//!
//! One filesystem routine creates the Run directory and seeds it from the
//! Playbook's `workspace_template`, so both Runners see the same prepared
//! Workspace before any hook runs.

use std::fs;
use std::io;
use std::path::Path;

/// Create `workspace` and copy the contents of `template` into it, when given.
pub(crate) fn prepare(workspace: &Path, template: Option<&str>) -> io::Result<()> {
    fs::create_dir_all(workspace)?;
    if let Some(template) = template {
        copy_contents(Path::new(template), workspace)?;
    }
    Ok(())
}

/// Copy the contents of `source` into the existing directory `target`.
///
/// Only regular files and directories are copied; symbolic links and special
/// entries are skipped so a template cannot smuggle a path outside the
/// Workspace.
fn copy_contents(source: &Path, target: &Path) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let destination = target.join(entry.file_name());

        if file_type.is_file() {
            fs::copy(entry.path(), destination)?;
        } else if file_type.is_dir() {
            fs::create_dir_all(&destination)?;
            copy_contents(&entry.path(), &destination)?;
        }
    }
    Ok(())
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
                "ruche-workspace-{}-{}",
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
    fn creates_the_workspace_without_a_template() {
        let temp = TempDir::new();
        let workspace = temp.path.join("runs").join("run-1");

        prepare(&workspace, None).unwrap();

        assert!(workspace.is_dir());
    }

    #[test]
    fn copies_template_contents_directly_into_the_workspace() {
        let temp = TempDir::new();
        let source = temp.path.join("source");
        let target = temp.path.join("target");
        fs::create_dir_all(source.join("a").join("b")).unwrap();
        fs::write(source.join("root.txt"), "root").unwrap();
        fs::write(source.join("a").join("b").join("deep.txt"), "deep").unwrap();

        prepare(&target, Some(source.to_str().unwrap())).unwrap();

        assert_eq!(fs::read_to_string(target.join("root.txt")).unwrap(), "root");
        assert_eq!(
            fs::read_to_string(target.join("a").join("b").join("deep.txt")).unwrap(),
            "deep"
        );
        assert!(!target.join("source").exists());
    }

    /// Create a symbolic link to a file, on either platform.
    fn symlink_file(original: &Path, link: &Path) -> io::Result<()> {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(original, link)
        }
        #[cfg(windows)]
        {
            std::os::windows::fs::symlink_file(original, link)
        }
    }

    #[test]
    fn skips_symbolic_links_in_a_template() {
        let temp = TempDir::new();
        let source = temp.path.join("source");
        let target = temp.path.join("target");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("real.txt"), "real").unwrap();
        if let Err(error) = symlink_file(&source.join("real.txt"), &source.join("link.txt")) {
            // Windows only grants SeCreateSymbolicLinkPrivilege to elevated
            // processes or when Developer Mode is enabled. Without it there is
            // no symlink to skip, so the test cannot exercise the branch.
            #[cfg(windows)]
            if error.raw_os_error() == Some(1314) {
                return;
            }
            panic!("cannot create the symbolic link: {error}");
        }

        prepare(&target, Some(source.to_str().unwrap())).unwrap();

        assert!(target.join("real.txt").is_file());
        assert!(!target.join("link.txt").exists());
    }

    #[test]
    fn a_missing_template_fails_preparation() {
        let temp = TempDir::new();
        let target = temp.path.join("target");
        let missing = temp.path.join("does-not-exist");

        assert!(prepare(&target, Some(missing.to_str().unwrap())).is_err());
    }
}

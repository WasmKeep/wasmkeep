//! Directories for a database that is built and not kept: the one that `actor
//! restore` puts in an actor's place, and the empty one of a delete. In the data
//! directory, in the clear like every local database, also in an app whose state
//! is encrypted in the bucket.
//!
//! Each goes with its user. A process that is killed removes nothing, so the next
//! start does. Nothing else tells what is left from what is in use: not every node
//! locks its data directory, and a node that serves several apps starts one again
//! in place while a thread of the start before may still be at work. So each user
//! holds a lock in its directory, which dies with the process.

use std::path::Path;

use wasmkeep_storage::private;

/// What the directories are named. Those of 0.18 and before had other names, and
/// no lock.
const PREFIX: &str = "scratch-";
const LOCK: &str = "in-use";

/// One directory, removed when dropped. Whatever uses files in it holds it.
#[derive(Debug)]
pub(crate) struct Scratch {
    // Removed before the lock is let go.
    dir: tempfile::TempDir,
    _lock: std::fs::File,
}

impl Scratch {
    /// A new one in `parent`, which is created if it is not there.
    pub(crate) fn new(parent: &Path) -> std::io::Result<Self> {
        private::create_dir_all(parent)?;
        let mut dir = tempfile::Builder::new();
        dir.prefix(PREFIX);
        #[cfg(unix)]
        dir.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let dir = dir.tempdir_in(parent)?;
        // Locked before it has the name that a start looks for.
        let unnamed = dir.path().join("new");
        let lock = private::create_new(&unnamed)?;
        lock.try_lock()?;
        std::fs::rename(&unnamed, dir.path().join(LOCK))?;
        Ok(Self { dir, _lock: lock })
    }

    pub(crate) fn path(&self) -> &Path {
        self.dir.path()
    }

    /// As a process that is killed leaves it: there, and not locked.
    #[cfg(test)]
    pub(crate) fn kill(self) -> std::path::PathBuf {
        self.dir.keep()
    }
}

/// Removes from `parent` what processes that were killed left there. What cannot
/// be removed is said, and stops nothing.
pub(crate) fn sweep(parent: &Path) {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        // Not through a link.
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let path = entry.path();
        let locks = entry.file_name().to_string_lossy().starts_with(PREFIX);
        // Held until its directory is gone.
        let lock = locks.then(|| std::fs::File::open(path.join(LOCK)));
        match &lock {
            Some(Ok(lock)) if lock.try_lock().is_err() => continue,
            // Being made: it holds nothing yet.
            Some(Err(_)) => continue,
            Some(Ok(_)) | None => {}
        }
        match std::fs::remove_dir_all(&path) {
            Ok(()) => {
                tracing::info!(folder = %path.display(), "removed the scratch directory of a process that was killed");
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                tracing::error!(folder = %path.display(), error = %e, "the scratch directory of a process that was killed cannot be removed, and may hold an actor's database: remove it");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_removes_what_nobody_uses() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("a/b");
        sweep(&parent);
        let used = Scratch::new(&parent).unwrap();
        std::fs::write(used.path().join("x.db"), "a database").unwrap();
        let killed = Scratch::new(&parent).unwrap().kill();
        std::fs::write(killed.join("x.db"), "a database").unwrap();
        let of_before = parent.join("restore-0123456789abcdef");
        std::fs::create_dir_all(of_before.join("actors")).unwrap();
        let being_made = parent.join(format!("{PREFIX}made"));
        std::fs::create_dir(&being_made).unwrap();
        for _ in 0..2 {
            sweep(&parent);
            assert!(used.path().join("x.db").exists());
            assert!(being_made.exists());
            assert!(!killed.exists() && !of_before.exists());
        }
        let path = used.path().to_owned();
        drop(used);
        assert!(!path.exists());
    }

    /// The app of a node that serves several is started again in place, while a
    /// restore of the start before is still at work.
    #[tokio::test]
    async fn a_second_start_in_one_process_leaves_what_the_first_uses() {
        let dir = tempfile::tempdir().unwrap();
        let start = || {
            let config = crate::ActorConfig::new(dir.path());
            crate::ActorService::new(crate::test_runtime(), config, vec![]).unwrap()
        };
        let first = start();
        let root = crate::StateRoot::new("", "default", "default");
        let parent = dir.path().join(crate::state_dir(&root).scratch);
        let used = Scratch::new(&parent).unwrap();
        let killed = Scratch::new(&parent).unwrap().kill();
        drop(first);
        let _second = start();
        assert!(used.path().exists());
        assert!(!killed.exists());
    }
}

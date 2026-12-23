//! Where a backup or a verification replays databases, in the clear.
//!
//! SQLite takes a file by its name, so a replay is a file on this machine for
//! as long as its checks last, whatever the bucket holds. Every one of a
//! command is under one directory, which goes with the command: when it ends,
//! fails, or is stopped by a signal it hears. One that is killed outright
//! cannot remove anything, so the next one removes what it left. A lock that
//! dies with its process tells the two apart.

use std::path::Path;

use anyhow::Context as _;

/// What the directories are named, for a later command to find.
const PREFIX: &str = ".wasmkeep-backup-";
const LOCK: &str = "in-use";

#[derive(Debug)]
pub(super) struct Scratch {
    // Removed before the lock is let go.
    dir: tempfile::TempDir,
    /// `None` where files cannot be locked: nothing sweeps it then.
    _lock: Option<std::fs::File>,
}

impl Scratch {
    /// In the system's directory for temporary files.
    pub(super) fn new() -> anyhow::Result<Self> {
        Self::new_in(&std::env::temp_dir())
    }

    pub(super) fn new_in(parent: &Path) -> anyhow::Result<Self> {
        Self::locked_with(parent, |file| Ok(file.try_lock()?))
    }

    fn locked_with(
        parent: &Path,
        lock: impl Fn(&std::fs::File) -> std::io::Result<()>,
    ) -> anyhow::Result<Self> {
        sweep(parent);
        let dir = crate::private_builder()
            .prefix(PREFIX)
            .tempdir_in(parent)
            .with_context(|| format!("creating a scratch directory in {}", parent.display()))?;
        // Locked before it has the name a sweep looks for.
        let unnamed = dir.path().join("new");
        let locked = std::fs::File::create_new(&unnamed).and_then(|file| {
            lock(&file)?;
            std::fs::rename(&unnamed, dir.path().join(LOCK))?;
            Ok(file)
        });
        if let Err(e) = &locked {
            // The work does not need it, only the sweep after a kill does.
            eprintln!(
                "WARNING: files in {} cannot be locked ({e}): if this command is killed, what it \
                 leaves in {} is not removed by the next one. Use a TMPDIR on a local disk.",
                parent.display(),
                dir.path().display()
            );
        }
        Ok(Self {
            dir,
            _lock: locked.ok(),
        })
    }

    pub(super) fn path(&self) -> &Path {
        self.dir.path()
    }
}

/// A directory for this account alone, in `scratch` if the command has one.
pub(super) fn tempdir(scratch: Option<&Scratch>) -> std::io::Result<tempfile::TempDir> {
    match scratch {
        Some(scratch) => crate::private_tempdir_in(scratch.path()),
        None => crate::private_tempdir(),
    }
}

/// Removes what commands that were killed left in `parent`. What cannot be
/// removed is told: it may hold actors' data in the clear.
fn sweep(parent: &Path) {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let ours = entry.file_name().to_string_lossy().starts_with(PREFIX);
        let path = entry.path();
        if !ours || !is_own_directory(&path) {
            continue;
        }
        // Without its lock file it is being made, and holds nothing yet.
        let Ok(lock) = std::fs::File::open(path.join(LOCK)) else {
            continue;
        };
        if lock.try_lock().is_err() {
            continue;
        }
        match std::fs::remove_dir_all(&path) {
            Ok(()) => eprintln!(
                "Removed {}, the scratch directory of a backup command that was killed.",
                path.display()
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => eprintln!(
                "WARNING: {} was left by a backup command that was killed, may hold actors' data \
                 in the clear, and cannot be removed: {e}",
                path.display()
            ),
        }
    }
}

/// A directory, not a link to one, that this account owns.
fn is_own_directory(path: &Path) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if meta.uid() != rustix::process::geteuid().as_raw() {
            return false;
        }
    }
    meta.is_dir()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file system without locks: the command goes on, its directory goes
    /// with it, and nobody takes it for one that was left.
    #[test]
    fn a_directory_without_locks_does_not_fail_the_command() {
        let parent = tempfile::tempdir().unwrap();
        let none = |_: &std::fs::File| Err(std::io::ErrorKind::Unsupported.into());
        let live = Scratch::locked_with(parent.path(), none).unwrap();
        std::fs::write(live.path().join("a.db"), b"live").unwrap();
        let next = Scratch::new_in(parent.path()).unwrap();
        assert!(live.path().join("a.db").exists());
        drop((live, next));
        assert_eq!(std::fs::read_dir(parent.path()).unwrap().count(), 0);
    }

    #[test]
    fn what_a_killed_command_left_goes_and_a_live_ones_stays() {
        let parent = tempfile::tempdir().unwrap();
        let live = Scratch::new_in(parent.path()).unwrap();
        std::fs::write(live.path().join("a.db"), b"live").unwrap();
        // As after SIGKILL: the lock went with its process, the files stay.
        let dead = parent.path().join(format!("{PREFIX}dead"));
        std::fs::create_dir(&dead).unwrap();
        std::fs::write(dead.join(LOCK), b"").unwrap();
        std::fs::write(dead.join("a.db"), b"dead").unwrap();
        // One that is being made, and one that is not ours.
        let made = parent.path().join(format!("{PREFIX}made"));
        std::fs::create_dir(&made).unwrap();
        let other = parent.path().join("other");
        std::fs::create_dir(&other).unwrap();
        std::fs::write(other.join(LOCK), b"").unwrap();

        let next = Scratch::new_in(parent.path()).unwrap();
        assert!(!dead.exists());
        for kept in [live.path(), &made, &other, next.path()] {
            assert!(kept.exists(), "{}", kept.display());
        }
        assert!(live.path().join("a.db").exists());
        let gone = next.path().to_owned();
        drop(next);
        assert!(!gone.exists());
    }
}

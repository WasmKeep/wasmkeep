//! The lock a process takes on its app's part of the data directory, for as long as it
//! lives (ADR 0020, amendment of 2026-12-24), with a bucket or without one.
//!
//! In a cluster, a predecessor whose lease says that its stop was complete sends nothing more to the
//! bucket, but its process may still be ending. The lock keeps the two apart on the disk.
//! It says nothing about who owns an actor: that is the leases'. It is never given back:
//! the kernel does, when the process is gone.

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use wasmkeep_storage::private;

/// Where the locks are, beside the apps' folders: an app's own is removed with it.
const FOLDER: &str = ".locks";
/// How long a start waits for a process that is ending.
const WAIT: Duration = Duration::from_secs(5);

/// The locks of this process, until it ends; `None` where the file system has none.
static HELD: Mutex<BTreeMap<PathBuf, Option<File>>> = Mutex::new(BTreeMap::new());

fn path(data_dir: &Path, tenant: &str, app: &str) -> PathBuf {
    let name = wasmkeep_storage::encode_segment;
    data_dir.join(FOLDER).join(name(tenant)).join(name(app))
}

/// Takes the lock of app `tenant/app` under `data_dir`, or finds that this process has
/// it. `Ok(true)`: no other process has. `Ok(false)`: the file system has no locks
/// (said once), so nothing tells.
///
/// # Errors
/// Another process has it: which directory, for the operator.
pub fn hold(data_dir: &Path, tenant: &str, app: &str) -> io::Result<bool> {
    let at = path(data_dir, tenant, app);
    let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(file) = held.get(&at) {
        return Ok(file.is_some());
    }
    let locked = open(&at).and_then(|file| match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "another process serves {tenant}/{app} from the data directory {}: stop it, \
                 or give this one a data directory of its own",
                data_dir.display()
            ),
        )),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    });
    let file = match locked {
        Ok(file) => Some(file),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(e),
        Err(e) => {
            tracing::warn!(
                path = %at.display(),
                error = %e,
                "the data directory cannot be locked: do not start a second process on it. A \
                 restart of a cluster's node waits until its earlier lease is ttl plus grace old"
            );
            None
        }
    };
    let locked = file.is_some();
    held.insert(at, file);
    Ok(locked)
}

/// [`hold`], waiting a few seconds for a process that is ending.
///
/// # Errors
/// As [`hold`], once the wait is over.
pub async fn hold_soon(data_dir: &Path, tenant: &str, app: &str) -> io::Result<bool> {
    let until = tokio::time::Instant::now() + WAIT;
    loop {
        match hold(data_dir, tenant, app) {
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            done => return done,
        }
    }
}

/// Does `work` while nobody has the lock of the app whose folder is `tenant/app` under the
/// data directory's `state`, as they are spelled there. Not if this process or another serves
/// the app, nor where the file system has no locks: then nothing tells.
pub(crate) fn while_free(
    data_dir: &Path,
    tenant: &std::ffi::OsStr,
    app: &std::ffi::OsStr,
    work: impl FnOnce(),
) {
    let at = data_dir.join(FOLDER).join(tenant).join(app);
    // Kept to the end: nobody in this process begins to serve it meanwhile.
    let held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
    if held.contains_key(&at) {
        return;
    }
    if let Ok(file) = open(&at)
        && file.try_lock().is_ok()
    {
        work();
    }
}

fn open(at: &Path) -> io::Result<File> {
    if let Some(dir) = at.parent() {
        private::create_dir_all(dir)?;
    }
    private::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(at)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Another holder of the file (a process, or as here another open file) is waited
    /// for, then named; the same process finds its own.
    #[tokio::test(start_paused = true)]
    async fn a_data_directory_has_one_process() {
        let dir = tempfile::tempdir().unwrap();
        let other = open(&path(dir.path(), "t", "a")).unwrap();
        other.try_lock().unwrap();
        let e = hold_soon(dir.path(), "t", "a").await.unwrap_err();
        assert!(
            e.to_string().contains(&dir.path().display().to_string()),
            "{e}"
        );
        // Another app's part is free.
        assert!(hold(dir.path(), "t", "b").unwrap());
        let ending = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            drop(other);
        });
        assert!(hold_soon(dir.path(), "t", "a").await.unwrap());
        ending.await.unwrap();
        assert!(hold(dir.path(), "t", "a").unwrap());
        assert!(
            open(&path(dir.path(), "t", "a"))
                .unwrap()
                .try_lock()
                .is_err()
        );
    }

    /// What other apps left in their spools goes, the plain files of one that moved away after
    /// a crash too: not that of an app which is served now, by this process or another one, and
    /// nothing else of any. The folder itself stays, since it tells whose data lies there.
    #[test]
    fn what_other_apps_left_in_their_spools_is_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let spool = |app: &str| dir.path().join("state/t").join(app).join(".blob-spool");
        for app in ["gone", "here", "there"] {
            std::fs::create_dir_all(spool(app)).unwrap();
            std::fs::write(spool(app).join("half"), "a file").unwrap();
            std::fs::write(spool(app).with_file_name("other"), "stays").unwrap();
        }
        std::fs::create_dir_all(dir.path().join("state/t/none")).unwrap();
        std::fs::write(dir.path().join("state/stray"), "").unwrap();
        assert!(hold(dir.path(), "t", "here").unwrap());
        let there = open(&path(dir.path(), "t", "there")).unwrap();
        there.try_lock().unwrap();
        crate::blobs::clear_left_spools(dir.path());
        for (app, left) in [("gone", 0), ("here", 1), ("there", 1)] {
            assert_eq!(
                std::fs::read_dir(spool(app)).unwrap().count(),
                left,
                "{app}"
            );
            assert!(spool(app).with_file_name("other").exists());
        }
        // It keeps nobody from serving the app.
        assert!(hold(dir.path(), "t", "gone").unwrap());
        // That process ended.
        drop(there);
        crate::blobs::clear_left_spools(dir.path());
        assert_eq!(std::fs::read_dir(spool("there")).unwrap().count(), 0);
    }

    /// Without a lock nothing tells, and the start goes on.
    #[test]
    fn a_directory_that_cannot_be_locked_says_so() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(FOLDER), "a file in the way").unwrap();
        assert!(!hold(dir.path(), "t", "a").unwrap());
    }
}

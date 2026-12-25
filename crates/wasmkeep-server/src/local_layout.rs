//! The node's data directory at start, before anything else touches it:
//! its layout's marker, then the move of the databases of the layout
//! before 0.4.0, once (ADR 0022).
//!
//! **The marker** (ADR 0043, section 2's table: a change to the local
//! layout needs a marker first). `<data_dir>/wasmkeep-data` holds one
//! line, `wasmkeep-data 1`: today's layout. An absent one is written; a
//! later number refuses the start, since a later WasmKeep changed the
//! layout and this binary would misread it; anything else refuses it as
//! unreadable. A binary from before the marker does not read the file: it
//! sits beside `state/`, where nothing lists it.
//!
//! **The move.**
//! Before 0.4.0 a tenant's databases lived at `<data_dir>/actors/<t>/`,
//! shared by every app of the tenant; they now live under the app's root,
//! `<data_dir>/state/<t>/<a>/actors/`.
//!
//! - **In a cluster whose bucket was migrated** (`cluster/migrated/<t>`
//!   exists) the bucket is the truth: the old folder is put aside, at
//!   `<data_dir>/actors.pre-0.4/<t>`, and each actor restores from its new
//!   root on its first wake.
//! - **Otherwise** the local copy is the only one: the old folder becomes
//!   this app's, if no app of the tenant has local state yet. Otherwise the
//!   start is refused: which app it belongs to is the operator's call. A
//!   start with a cluster over data that never was in one is refused before
//!   it comes here ([`crate::data_home`]).
//!
//! Either way it is one `rename(2)` (atomic, the sidecars move with the
//! databases; never a copy, so a rename across file systems is refused),
//! then a regular file at the old path saying where the data went: a
//! binary from before 0.4.0 then fails to create its folder instead of
//! starting empty. Both folders present (a crash before that file, then an
//! older binary ran) is refused, naming both: they are never merged.

use std::path::{Path, PathBuf};

use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::encode_segment;

use crate::Error;

/// Where a cluster node puts the old folders aside, under the data
/// directory.
pub(crate) const PUT_ASIDE: &str = "actors.pre-0.4";

/// The marker's file name, at the top of the data directory.
pub(crate) const MARKER: &str = "wasmkeep-data";

/// The marker's one line: the layout this binary writes and reads.
const MARKER_BODY: &[u8] = b"wasmkeep-data 1\n";

/// The layout number [`MARKER_BODY`] names.
const LAYOUT: u32 = 1;

/// Checks the data directory's marker, writing it if it is absent
/// (creating the directory if needed). See the module documentation.
///
/// Safe to run beside another start on the same directory: the marker is
/// written to a file of its own name and linked into place, so it is
/// never seen half written and never replaces one that appeared since it
/// was read (that one is checked instead).
pub(crate) fn mark(data_dir: &Path) -> Result<(), Error> {
    let marker = data_dir.join(MARKER);
    let io = |what: &str, path: &Path, e: std::io::Error| {
        Error::LocalLayout(format!("{what} {}: {e}", path.display()))
    };
    match std::fs::read(&marker) {
        Ok(body) => check_marker(&marker, &body),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(data_dir).map_err(|e| io("creating", data_dir, e))?;
            match write_marker(data_dir, &marker) {
                Ok(()) => {
                    tracing::info!(marker = %marker.display(), "data directory marked as layout 1");
                    Ok(())
                }
                // Another start wrote one first: it is read like any.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let body = std::fs::read(&marker).map_err(|e| io("reading", &marker, e))?;
                    check_marker(&marker, &body)
                }
                Err(e) => Err(io("writing", &marker, e)),
            }
        }
        // A directory at that path, or no permission: never guessed past.
        Err(e) => Err(Error::LocalLayout(format!(
            "the data directory's marker {} is unreadable ({e}): it must be a file holding \
             `wasmkeep-data {LAYOUT}`. Fix it or restore the data directory from a backup, then \
             start again",
            marker.display()
        ))),
    }
}

/// What a marker's bytes allow: this layout, a later one (refused, naming
/// what to do), or nothing it can read (refused).
fn check_marker(marker: &Path, body: &[u8]) -> Result<(), Error> {
    if body == MARKER_BODY {
        return Ok(());
    }
    // `wasmkeep-data <n>` on the first line, `n` a number without a
    // leading zero: a later layout may add lines after it.
    let number = std::str::from_utf8(body)
        .ok()
        .and_then(|text| text.split_once('\n'))
        .and_then(|(first, _)| first.strip_prefix("wasmkeep-data "))
        .filter(|n| !n.starts_with('0') && n.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|n| n.parse::<u32>().ok());
    match number {
        Some(n) if n > LAYOUT => Err(Error::LocalLayout(format!(
            "{} says this data directory has layout {n}, written by a later WasmKeep; this \
             binary ({}) reads layout {LAYOUT} only. Install the release that last ran on \
             this data directory, or a later one, and start again",
            marker.display(),
            crate::VERSION
        ))),
        _ => Err(Error::LocalLayout(format!(
            "the data directory's marker {} is unreadable ({} bytes): it must hold \
             `wasmkeep-data {LAYOUT}`. Fix it or restore the data directory from a backup, then \
             start again",
            marker.display(),
            body.len()
        ))),
    }
}

/// Writes [`MARKER_BODY`] at `marker`: a file of this process's own,
/// synced, linked into place (`AlreadyExists` if a marker is there), and
/// the directory synced.
fn write_marker(data_dir: &Path, marker: &Path) -> std::io::Result<()> {
    use std::io::Write as _;
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let temp = data_dir.join(format!(".{MARKER}.{}.{n}.tmp", std::process::id()));
    let written = (|| {
        let mut file = std::fs::File::create_new(&temp)?;
        file.write_all(MARKER_BODY)?;
        file.sync_all()?;
        match std::fs::hard_link(&temp, marker) {
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => {
                // A file system without hard links: renamed instead.
                std::fs::rename(&temp, marker).map_err(|_| e)
            }
            linked => linked,
        }
    })();
    let _ = std::fs::remove_file(&temp);
    written?;
    std::fs::File::open(data_dir)?.sync_all()
}

/// Moves `root`'s tenant's databases of the layout before 0.4.0, if any:
/// aside when the bucket holds the migrated truth (`put_aside`), into
/// `root` otherwise. See the module documentation.
pub(crate) fn prepare(data_dir: &Path, root: &StateRoot, put_aside: bool) -> Result<(), Error> {
    let cluster = put_aside;
    let old = data_dir.join(root.bare_local(encode_segment));
    let new = if cluster {
        data_dir.join(PUT_ASIDE).join(encode_segment(root.tenant()))
    } else {
        data_dir.join(root.local(encode_segment))
    };
    let refuse = |why: String| Err(Error::LocalLayout(why));
    let io = |what: &str, path: &Path, e: std::io::Error| {
        Error::LocalLayout(format!("{what} {}: {e}", path.display()))
    };
    match std::fs::symlink_metadata(&old) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // A crash between the rename and the file: write the file.
            // Only in a data directory of the old layout (its `actors/`
            // folder is left behind), so a fresh one stays clean.
            if new.is_dir() && data_dir.join("actors").is_dir() {
                write_note(&old, &new).map_err(|e| io("writing", &old, e))?;
            }
            Ok(())
        }
        Err(e) => Err(io("reading", &old, e)),
        // Moved already: the file is ours.
        Ok(m) if m.is_file() => Ok(()),
        Ok(m) if !m.is_dir() => refuse(format!(
            "{} is neither the databases of a version before 0.4.0 nor the note this \
             version leaves there: move it away and start again",
            old.display()
        )),
        Ok(_) => {
            // The folder that would receive it, and anything an app of the
            // tenant already has there.
            let taken = if cluster {
                new.exists().then(|| new.clone())
            } else {
                let tenant_dir = data_dir.join("state").join(encode_segment(root.tenant()));
                first_entry(&tenant_dir).map_err(|e| io("reading", &tenant_dir, e))?
            };
            if let Some(taken) = taken {
                return refuse(format!(
                    "both {} (databases of a version before 0.4.0) and {} exist: they are \
                     never merged. Keep the one to serve, move the other out of the data \
                     directory, and start again (docs/deploy/upgrading-before-0.15.md)",
                    old.display(),
                    taken.display()
                ));
            }
            if let Some(parent) = new.parent() {
                std::fs::create_dir_all(parent).map_err(|e| io("creating", parent, e))?;
            }
            // Never a copy: a failed rename (another file system, say)
            // leaves everything where it was.
            std::fs::rename(&old, &new).map_err(|e| {
                Error::LocalLayout(format!(
                    "moving {} to {}: {e}; nothing was moved (a copy is never made: \
                     move it by hand with mv on one file system)",
                    old.display(),
                    new.display()
                ))
            })?;
            write_note(&old, &new).map_err(|e| io("writing", &old, e))?;
            tracing::info!(
                from = %old.display(),
                to = %new.display(),
                "databases of a version before 0.4.0 moved (ADR 0022)"
            );
            Ok(())
        }
    }
}

/// The first entry of `dir`, if it has one (`None` if it does not exist).
fn first_entry(dir: &Path) -> std::io::Result<Option<PathBuf>> {
    match std::fs::read_dir(dir) {
        Ok(mut entries) => entries.next().transpose().map(|e| e.map(|e| e.path())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The regular file left at `old`, saying where the databases went.
fn write_note(old: &Path, new: &Path) -> std::io::Result<()> {
    std::fs::write(
        old,
        format!(
            "WasmKeep 0.4.0 moved the databases that were here to\n{}\n\
             (ADR 0022). This file keeps an older WasmKeep from starting empty here.\n",
            new.display()
        ),
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    fn root() -> StateRoot {
        StateRoot::new("", "acme", "blog")
    }

    /// A data directory of the old layout: one database and its sidecar.
    fn old_layout(dir: &Path) -> PathBuf {
        let class = dir.join("actors/acme/chat");
        std::fs::create_dir_all(&class).unwrap();
        std::fs::write(class.join("room.db"), b"db").unwrap();
        std::fs::write(class.join("room.db-wal"), b"wal").unwrap();
        dir.join("actors/acme")
    }

    #[test]
    fn alone_the_old_folder_becomes_this_apps() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_layout(dir.path());
        prepare(dir.path(), &root(), false).unwrap();
        let moved = dir.path().join("state/acme/blog/actors/chat");
        assert_eq!(std::fs::read(moved.join("room.db")).unwrap(), b"db");
        assert_eq!(std::fs::read(moved.join("room.db-wal")).unwrap(), b"wal");
        // A file where the folder was: an older binary cannot create it.
        assert!(old.is_file());
        assert!(std::fs::create_dir_all(old.join("chat")).is_err());
        // Once only.
        prepare(dir.path(), &root(), false).unwrap();
        assert!(moved.join("room.db").is_file());
    }

    #[test]
    fn with_a_migrated_bucket_the_old_folder_is_put_aside() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_layout(dir.path());
        prepare(dir.path(), &root(), true).unwrap();
        assert!(
            dir.path()
                .join("actors.pre-0.4/acme/chat/room.db")
                .is_file()
        );
        assert!(!dir.path().join("state").exists());
        assert!(old.is_file());
    }

    #[test]
    fn a_crash_before_the_note_is_finished_by_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_layout(dir.path());
        let new = dir.path().join("state/acme/blog/actors");
        std::fs::create_dir_all(new.parent().unwrap()).unwrap();
        std::fs::rename(&old, &new).unwrap();
        prepare(dir.path(), &root(), false).unwrap();
        assert!(old.is_file());
        assert!(new.join("chat/room.db").is_file());
    }

    #[test]
    fn a_fresh_data_directory_stays_clean() {
        let dir = tempfile::tempdir().unwrap();
        prepare(dir.path(), &root(), false).unwrap();
        std::fs::create_dir_all(dir.path().join("state/acme/blog/actors")).unwrap();
        prepare(dir.path(), &root(), false).unwrap();
        assert!(!dir.path().join("actors").exists());
    }

    #[test]
    fn an_absent_marker_is_written_once() {
        let dir = tempfile::tempdir().unwrap();
        // A data directory of an earlier version: state, no marker.
        std::fs::create_dir_all(dir.path().join("state/acme/blog/actors")).unwrap();
        mark(dir.path()).unwrap();
        let marker = dir.path().join(MARKER);
        assert_eq!(std::fs::read(&marker).unwrap(), b"wasmkeep-data 1\n");
        // Nothing else is left beside it (no temporary file).
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["state", MARKER]);
        // A data directory that does not exist yet is created and marked.
        let fresh = dir.path().join("fresh/data");
        mark(&fresh).unwrap();
        assert_eq!(
            std::fs::read(fresh.join(MARKER)).unwrap(),
            b"wasmkeep-data 1\n"
        );
    }

    #[test]
    fn an_exact_marker_is_kept_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        mark(dir.path()).unwrap();
        let marker = dir.path().join(MARKER);
        let before = std::fs::metadata(&marker).unwrap().modified().unwrap();
        mark(dir.path()).unwrap();
        mark(dir.path()).unwrap();
        assert_eq!(std::fs::read(&marker).unwrap(), b"wasmkeep-data 1\n");
        assert_eq!(
            std::fs::metadata(&marker).unwrap().modified().unwrap(),
            before
        );
    }

    #[test]
    fn a_later_data_directory_marker_refuses_the_start() {
        for body in [
            &b"wasmkeep-data 2\n"[..],
            b"wasmkeep-data 2\nwitness\n",
            b"wasmkeep-data 10\n",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join(MARKER);
            std::fs::write(&marker, body).unwrap();
            let e = mark(dir.path()).unwrap_err().to_string();
            assert!(e.contains("later WasmKeep"), "{e}");
            assert!(e.contains(crate::VERSION), "names this binary: {e}");
            assert!(e.contains("Install the release"), "says what to do: {e}");
            // Never rewritten down.
            assert_eq!(std::fs::read(&marker).unwrap(), body);
        }
    }

    #[test]
    fn an_unreadable_marker_refuses_the_start() {
        for body in [
            &b""[..],
            b"wasmkeep-data 1",
            b"wasmkeep-data 1\nmore\n",
            b"wasmkeep-data 0\n",
            b"wasmkeep-data 01\n",
            b"wasmkeep-data x\n",
            b"wasmkeep-data -1\n",
            b"wasmkeep-data 99999999999999999999\n",
            b"wasmkeep-owner 1\n",
            b"\xff\xfe\n",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join(MARKER);
            std::fs::write(&marker, body).unwrap();
            let e = mark(dir.path()).unwrap_err().to_string();
            assert!(e.contains("unreadable"), "{body:?}: {e}");
            assert!(e.contains(&marker.display().to_string()), "{e}");
            assert_eq!(std::fs::read(&marker).unwrap(), body, "left as it was");
        }
        // Not a file.
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(MARKER)).unwrap();
        let e = mark(dir.path()).unwrap_err().to_string();
        assert!(e.contains("unreadable"), "{e}");
    }

    /// What a binary that does not read the marker does at its start: the
    /// layout's move and the first open of an actor's folder. The marker
    /// is one file at the top of the data directory, beside `state/`, so
    /// neither sees it: the data directory still counts as fresh.
    #[test]
    fn a_marked_data_directory_opens_as_before() {
        let dir = tempfile::tempdir().unwrap();
        mark(dir.path()).unwrap();
        prepare(dir.path(), &root(), false).unwrap();
        prepare(dir.path(), &root(), true).unwrap();
        assert!(!dir.path().join("actors").exists());
        assert!(!dir.path().join(PUT_ASIDE).exists());
        // An old layout beside the marker still moves.
        let old = old_layout(dir.path());
        prepare(dir.path(), &root(), false).unwrap();
        assert!(old.is_file());
        assert!(
            dir.path()
                .join("state/acme/blog/actors/chat/room.db")
                .is_file()
        );
        assert_eq!(
            std::fs::read(dir.path().join(MARKER)).unwrap(),
            b"wasmkeep-data 1\n"
        );
    }

    #[test]
    fn both_folders_are_refused_and_never_merged() {
        let dir = tempfile::tempdir().unwrap();
        let old = old_layout(dir.path());
        // Another app of the tenant already has local state.
        std::fs::create_dir_all(dir.path().join("state/acme/shop/actors")).unwrap();
        let e = prepare(dir.path(), &root(), false).unwrap_err().to_string();
        assert!(e.contains("never merged"), "{e}");
        assert!(e.contains("state/acme/shop"), "{e}");
        assert!(old.join("chat/room.db").is_file());
        // A migrated bucket: a folder put aside earlier.
        std::fs::create_dir_all(dir.path().join("actors.pre-0.4/acme")).unwrap();
        let e = prepare(dir.path(), &root(), true).unwrap_err().to_string();
        assert!(e.contains("actors.pre-0.4"), "{e}");
        assert!(old.join("chat/room.db").is_file());
    }
}

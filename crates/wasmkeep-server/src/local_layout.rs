//! The node's data directory at start, before anything else touches it:
//! its layout's marker, and the refusal of databases in the layout before
//! 0.4.0 (ADR 0022).
//!
//! **The marker** (ADR 0043, section 2's table: a change to the local
//! layout needs a marker first). `<data_dir>/wasmkeep-data` holds one
//! line, `wasmkeep-data 1`: today's layout. An absent one is written; a
//! later number refuses the start, since a later WasmKeep changed the
//! layout and this binary would misread it; anything else refuses it as
//! unreadable. A binary from before the marker does not read the file: it
//! sits beside `state/`, where nothing lists it.
//!
//! **The refusal.** Before 0.4.0 a tenant's databases lived at
//! `<data_dir>/actors/<t>/`; they now live under the app's root,
//! `<data_dir>/state/<t>/<a>/actors/`. Up to 0.19 a start moved them, and left
//! a regular file at the old path. A folder there was never moved, and may be
//! the only copy of its data: a start that passed it by would begin empty.

use std::path::Path;

use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::{encode_segment, private};

use crate::Error;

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
            private::create_dir_all(data_dir).map_err(|e| io("creating", data_dir, e))?;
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
        let mut file = private::create_new(&temp)?;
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

/// Refuses a data directory that holds the databases of `root`'s tenant in the
/// layout before 0.4.0. See the module documentation.
pub(crate) fn refuse_old(data_dir: &Path, root: &StateRoot) -> Result<(), Error> {
    let old = data_dir.join(root.bare_local(encode_segment));
    match std::fs::symlink_metadata(&old) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::LocalLayout(format!(
            "reading {}: {e}",
            old.display()
        ))),
        // The note that a move left.
        Ok(m) if m.is_file() => Ok(()),
        Ok(_) => Err(Error::LocalLayout(format!(
            "{} holds the databases of a version before 0.4.0, which this version does not move: \
             start once on {}, with the same options, then on this version again. Nothing there \
             was changed. If the data is not needed, move that folder out of the data directory",
            old.display(),
            wasmkeep_cluster::app_format::floor::THROUGH
        ))),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    fn root() -> StateRoot {
        StateRoot::new("", "acme", "blog")
    }

    /// Not started over, moved or merged, whatever else is there: a start
    /// that went on would begin empty. The note of a move is no folder.
    #[test]
    fn databases_of_before_0_4_refuse_the_start_and_stay() {
        for beside in [None, Some("state/acme/blog/actors"), Some("actors/other")] {
            let dir = tempfile::tempdir().unwrap();
            refuse_old(dir.path(), &root()).unwrap();
            let class = dir.path().join("actors/acme/chat");
            std::fs::create_dir_all(&class).unwrap();
            std::fs::write(class.join("room.db"), b"db").unwrap();
            if let Some(beside) = beside {
                std::fs::create_dir_all(dir.path().join(beside)).unwrap();
            }
            let e = refuse_old(dir.path(), &root()).unwrap_err().to_string();
            assert!(
                e.contains("actors/acme") && e.contains("once on 0.19"),
                "{e}"
            );
            assert_eq!(std::fs::read(class.join("room.db")).unwrap(), b"db");
            // Another tenant's app is not concerned.
            refuse_old(dir.path(), &StateRoot::new("", "umbra", "blog")).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("actors")).unwrap();
        std::fs::write(dir.path().join("actors/acme"), b"moved").unwrap();
        refuse_old(dir.path(), &root()).unwrap();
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
}

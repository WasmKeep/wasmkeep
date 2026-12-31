//! Files and directories of this account alone: 0600 and 0700 on Unix, given
//! as they are created, so that there is no moment at which another account can
//! open one. The umask is not relied on: a directory's default rights replace it.
//!
//! What a node keeps under its data directory is created here, also when that
//! directory is open to others: it holds what the actors hold. What is there
//! already keeps its rights.

use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Result, Write as _};
use std::path::Path;

/// Options that create a private file.
#[must_use]
pub fn options() -> OpenOptions {
    #[allow(unused_mut)] // only Unix sets a mode
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

/// Creates the file at `path`, which must not exist, to write it.
///
/// # Errors
/// It exists, or cannot be created.
pub fn create_new(path: &Path) -> Result<File> {
    options().write(true).create_new(true).open(path)
}

/// Creates the file at `path` anew, to write it: for a temporary name, where a
/// file that a stopped process left may have other rights.
///
/// # Errors
/// The one there cannot be removed, or none created.
pub fn create_anew(path: &Path) -> Result<File> {
    match create_new(path) {
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            std::fs::remove_file(path)?;
            create_new(path)
        }
        created => created,
    }
}

/// Writes `bytes` to `path`, created if it is missing. Nothing is synced.
///
/// # Errors
/// It cannot be opened or written.
pub fn write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = options();
    options.write(true).create(true).truncate(true);
    options.open(path)?.write_all(bytes)
}

fn directories() -> DirBuilder {
    #[allow(unused_mut)] // only Unix sets a mode
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
}

/// Creates the directory `path`.
///
/// # Errors
/// It exists, or cannot be created.
pub fn create_dir(path: &Path) -> Result<()> {
    directories().create(path)
}

/// Creates the directory `path` and what is missing above it.
///
/// # Errors
/// One of them cannot be created.
pub fn create_dir_all(path: &Path) -> Result<()> {
    directories().recursive(true).create(path)
}

/// Creates an empty file at `path` for `SQLite` to open as a new database, if
/// none is there. `SQLite` gives a database's rights to its journals.
///
/// Its own flag to create a database must be left out: it goes by the umask.
/// Whatever stops this is then what it reports when it opens the file.
pub fn prepare_database(path: &Path) {
    let _ = create_new(path);
}

#[cfg(all(test, unix))]
mod tests {
    #![allow(clippy::unwrap_used)] // test code
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// A directory gives what is created in it rights of its own, where the
    /// file system has any: none of these takes them.
    #[test]
    fn nothing_takes_the_directorys_default_rights() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(target_os = "linux")]
        {
            // Everything for the owner, the group and others
            // (linux/posix_acl_xattr.h: version 2; a tag, the rights, no id).
            let mut acl = 2u32.to_le_bytes().to_vec();
            for tag in [0x01u16, 0x04, 0x20] {
                acl.extend(tag.to_le_bytes());
                acl.extend(7u16.to_le_bytes());
                acl.extend(u32::MAX.to_le_bytes());
            }
            let none = rustix::fs::XattrFlags::empty();
            match rustix::fs::setxattr(dir.path(), "system.posix_acl_default", &acl, none) {
                Ok(()) => {
                    std::fs::write(dir.path().join("probe"), b"").unwrap();
                    assert_eq!(mode(&dir.path().join("probe")), 0o666, "they count");
                }
                Err(rustix::io::Errno::OPNOTSUPP) => eprintln!("no default rights here"),
                Err(e) => panic!("{e}"),
            }
        }
        let at = |name: &str| dir.path().join(name);
        create_dir(&at("one")).unwrap();
        create_dir_all(&at("two/three")).unwrap();
        for name in ["one", "two", "two/three"] {
            assert_eq!(mode(&at(name)), 0o700, "{name}");
        }
        create_new(&at("new")).unwrap();
        write(&at("written"), b"x").unwrap();
        // Left by a process that was stopped.
        std::fs::write(at("left"), b"left").unwrap();
        std::fs::set_permissions(at("left"), std::fs::Permissions::from_mode(0o644)).unwrap();
        create_anew(&at("left")).unwrap();
        assert_eq!(std::fs::read(at("left")).unwrap(), b"");
        for name in ["new", "written", "left"] {
            assert_eq!(mode(&at(name)), 0o600, "{name}");
        }
        assert!(create_new(&at("new")).is_err());
    }
}

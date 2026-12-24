//! Who can open what the feed writes.
use super::{note, set_note};
use rusqlite::Connection;
use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
};

/// The note that says that the feed's files are this account's alone, for the
/// commands that are given no secrets key.
const PRIVATE: &str = "private";

/// The rights of the files and directories that the feed creates. They are
/// given at creation, so that there is no moment at which another account can
/// open one, and do not rest on the umask, which a directory's default rights
/// replace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rights {
    /// What this account's umask leaves: a feed that was never given a key.
    Umask,
    /// This account's alone: 0600, and 0700 for a directory.
    Private,
}

impl Rights {
    /// Whoever gives a key says that the data is not for everybody, whatever
    /// the bucket says at this moment.
    pub(super) fn of_poll(keys: &[PathBuf]) -> Self {
        if keys.is_empty() {
            Self::Umask
        } else {
            Self::Private
        }
    }

    /// These rights, or [`Self::Private`] if the feed noted that it is.
    pub(super) fn or_noted(self, db: &Connection) -> anyhow::Result<Self> {
        Ok(match note(db, PRIVATE)? {
            Some(_) => Self::Private,
            None => self,
        })
    }

    /// Notes that the feed is private from now on, if it is.
    pub(super) fn keep(self, db: &Connection) -> anyhow::Result<()> {
        match self {
            Self::Umask => Ok(()),
            Self::Private => set_note(db, PRIVATE, Some("yes")),
        }
    }

    /// Options that create a file with these rights.
    pub(super) fn options(self) -> OpenOptions {
        #[allow(unused_mut)] // only Unix sets a mode
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        if self == Self::Private {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options
    }

    /// Creates the file at `partial` anew: one that a stopped command left may
    /// have other rights.
    pub(super) fn create_anew(self, partial: &Path) -> std::io::Result<std::fs::File> {
        match std::fs::remove_file(partial) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        self.options().write(true).create_new(true).open(partial)
    }

    /// Creates one directory with these rights.
    pub(super) fn create_dir(self, path: &Path) -> std::io::Result<()> {
        #[allow(unused_mut)] // only Unix sets a mode
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        if self == Self::Private {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(path)
    }
}

/// What to say of the feed's directories that are open to other accounts, one
/// line for each. Their rights stay: somebody may have given them on purpose.
#[cfg(unix)]
pub(super) fn open_to_others(dirs: &[&Path]) -> Vec<String> {
    use std::os::unix::fs::PermissionsExt;
    fn open(meta: &std::fs::Metadata) -> bool {
        meta.permissions().mode() & 0o077 != 0
    }
    /// Whether anything in `dir` is open too. A link is not followed.
    fn within(dir: &Path) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return false;
        };
        entries.flatten().any(|entry| {
            entry.metadata().is_ok_and(|meta| {
                !meta.is_symlink() && (open(&meta) || (meta.is_dir() && within(&entry.path())))
            })
        })
    }
    let mut said = Vec::new();
    for dir in dirs {
        // A closed directory closes all that is in it.
        if !std::fs::metadata(dir).is_ok_and(|meta| open(&meta)) {
            continue;
        }
        let quoted = format!("'{}'", dir.display().to_string().replace('\'', r"'\''"));
        said.push(if within(dir) {
            format!(
                "warning: {} is open to other accounts, and so are files in it that hold the \
                 actors' data in the clear. Their rights are left as they are. Unless you gave \
                 them on purpose, run: chmod -R go= -- {quoted}",
                dir.display()
            )
        } else {
            format!(
                "warning: {} is open to other accounts; the files in it are not. Unless that is \
                 on purpose, run: chmod 700 -- {quoted}",
                dir.display()
            )
        });
    }
    said
}
#[cfg(not(unix))]
pub(super) fn open_to_others(_: &[&Path]) -> Vec<String> {
    Vec::new()
}

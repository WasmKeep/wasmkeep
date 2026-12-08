//! Development assets: a table rebuilt by the CLI, and descriptor-relative reads.
use super::Index;
use std::{
    fs::File,
    io,
    path::Path,
    sync::{Arc, RwLock},
};

#[derive(Debug)]
pub struct Local {
    parent: File,
    name: std::ffi::OsString,
    index: RwLock<Arc<Index>>,
    /// Files never served under any name, by identity (device, inode),
    /// each with an open handle so its inode is not reused while dev runs.
    /// Only ever added to: an identity seen once stays refused.
    protected: RwLock<Vec<(File, (u64, u64))>>,
}
impl Local {
    /// Resolves DIR once. Children are never followed through symbolic links.
    pub fn new(dir: &Path, index: Index) -> io::Result<Arc<Self>> {
        let root = dir.canonicalize()?;
        let local = Arc::new(Self {
            parent: File::open(root.parent().unwrap_or(&root))?,
            name: root
                .file_name()
                .unwrap_or_else(|| std::ffi::OsStr::new("."))
                .to_owned(),
            index: RwLock::new(Arc::new(index)),
            protected: RwLock::new(Vec::new()),
        });
        local.directory()?;
        Ok(local)
    }
    /// Reopen the resolved DIR relative to its pinned parent. Builds may replace
    /// the directory; replacing it with a symlink never changes the root.
    #[cfg(unix)]
    pub fn directory(&self) -> io::Result<File> {
        use rustix::fs::{Mode, OFlags, openat};
        Ok(File::from(openat(
            &self.parent,
            &self.name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?))
    }
    #[cfg(not(unix))]
    pub fn directory(&self) -> io::Result<File> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "safe dev asset scanning requires Unix",
        ))
    }
    pub fn replace(&self, index: Index) {
        *self.index.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(index);
    }
    /// Refuses `path`'s file under any name from now on, a hard link
    /// included: the file there now joins the ones seen before (a
    /// replaced file stays refused too). A path that does not exist
    /// protects nothing; any other failure to read it is an error.
    #[cfg(unix)]
    pub fn protect(&self, path: &Path) -> io::Result<()> {
        use rustix::fs::{Mode, OFlags, open};
        use std::os::unix::fs::MetadataExt as _;
        let file = match open(
            path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => File::from(fd),
            Err(e) if e == rustix::io::Errno::NOENT => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let meta = file.metadata()?;
        let id = (meta.dev(), meta.ino());
        let mut protected = self.protected.write().unwrap_or_else(|p| p.into_inner());
        if !protected.iter().any(|(_, seen)| *seen == id) {
            protected.push((file, id));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    pub fn protect(&self, _path: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "safe dev asset reads require Unix",
        ))
    }
    /// The identities (device, inode) never served.
    pub fn protected(&self) -> Vec<(u64, u64)> {
        self.protected
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(_, id)| *id)
            .collect()
    }
    pub(super) fn index(&self) -> Arc<Index> {
        self.index.read().unwrap_or_else(|p| p.into_inner()).clone()
    }
    #[cfg(unix)]
    pub(super) fn open(&self, name: &str) -> io::Result<File> {
        use rustix::fs::{Mode, OFlags, openat};
        if !super::valid_name(name) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut file = self.directory()?;
        let mut parts = name.split('/').peekable();
        while let Some(part) = parts.next() {
            let mut flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
            if parts.peek().is_some() {
                flags |= OFlags::DIRECTORY;
            }
            file = File::from(openat(&file, part, flags, Mode::empty())?);
        }
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        // Judged on the descriptor that is read: an indexed asset replaced
        // by a link to a protected file between scans is never served.
        use std::os::unix::fs::MetadataExt as _;
        let id = (meta.dev(), meta.ino());
        if self
            .protected
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .any(|(_, seen)| *seen == id)
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    pub(super) fn open(&self, _name: &str) -> io::Result<File> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "safe dev asset reads require Unix",
        ))
    }
}

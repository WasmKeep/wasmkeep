use std::collections::HashMap;
use std::hash::Hasher;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime};

use sha2::{Digest, Sha256};
use wasmtime::component::Component;

use crate::{Error, Runtime};

const MAX_CACHE_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_CACHE_ENTRIES: usize = 1024;
const REFRESH_AFTER: Duration = Duration::from_secs(60 * 60);
const STALE_TEMP_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// On-disk cache of pre-compiled components, keyed by content.
///
/// The key is SHA-256 over the engine's compatibility hash (Wasmtime version,
/// target, compiler settings) and the component bytes, so a Wasmtime upgrade
/// or a config change never loads an incompatible artifact; it misses and
/// recompiles. A successful cache hit refreshes its artifact's modified time,
/// at most once an hour, best effort. At open and on a miss, unused
/// artifacts are pruned oldest first to at most 1 GiB and 1024 entries.
/// An artifact that cannot fit beside the loaded versions is used without
/// caching. Unlocked temporary files older than a day are removed too.
/// The directory must be private to the node: anything in it is
/// loaded as native code. So, on Unix, an entry is loaded only while the
/// directory and the file belong to this process's user and neither its
/// group nor others can write to them, checked on the handles it is read
/// through (the entry opened without following a symlink); otherwise the
/// component is compiled again, with a warning (in a directory others can
/// write to, in memory, without the cache).
#[derive(Debug, Clone)]
pub struct ComponentCache {
    runtime: Runtime,
    dir: PathBuf,
    /// Whether the directory's refusal has been logged.
    warned: Arc<AtomicBool>,
    /// One lifetime per app version. Clones keep the same version loaded.
    version: Arc<()>,
    /// Components shared by all versions, such as the embedded scheduler.
    shared: Arc<()>,
    maintenance: Arc<Mutex<Loaded>>,
}

/// Serializes hits, publication and pruning across all apps on the node.
/// The last handle for a version releases its entries, including on a
/// failed deploy. A component may belong to several live versions.
#[derive(Debug, Default)]
struct Loaded(HashMap<String, Vec<Weak<()>>>);

impl Loaded {
    fn keep(&mut self, name: String, version: &Arc<()>) {
        let versions = self.0.entry(name).or_default();
        versions.retain(|v| v.strong_count() != 0);
        let version = Arc::downgrade(version);
        if !versions.iter().any(|v| v.ptr_eq(&version)) {
            versions.push(version);
        }
    }

    /// Takes `version` back from an entry that it could not load.
    fn release(&mut self, name: &str, version: &Arc<()>) {
        if let Some(versions) = self.0.get_mut(name) {
            versions.retain(|v| v.strong_count() != 0 && v.as_ptr() != Arc::as_ptr(version));
            if versions.is_empty() {
                self.0.remove(name);
            }
        }
    }
}

impl ComponentCache {
    /// A separate app or candidate version using the same directory and
    /// limits. Keep this handle while that version is installed.
    pub fn for_version(&self) -> Self {
        Self {
            version: Arc::new(()),
            ..self.clone()
        }
    }

    /// Load a component that stays installed across all versions.
    pub fn get_or_compile_shared(&self, wasm: &[u8]) -> Result<Component, Error> {
        self.load(wasm, &self.shared)
    }

    /// Opens a cache directory, creating it if needed (the owner's alone,
    /// mode 0700). The path is resolved once, here (a relative one from the
    /// current directory, symlinks to the real directory). A directory the
    /// cache cannot use, or one inside a directory others can write to, is
    /// logged here, once.
    pub fn new(runtime: Runtime, dir: impl Into<PathBuf>) -> Result<Self, Error> {
        let dir = dir.into();
        let dir = std::path::absolute(&dir).map_err(|e| Error::cache_io(&dir, e))?;
        create_private_dir(&dir)?;
        let dir = std::fs::canonicalize(&dir).map_err(|e| Error::cache_io(&dir, e))?;
        let cache = Self {
            runtime,
            dir,
            warned: Arc::default(),
            version: Arc::default(),
            shared: Arc::default(),
            maintenance: Arc::default(),
        };
        match checked::open_dir(&cache.dir) {
            Ok(dir) => {
                cache.make_room(&dir, &mut Loaded::default(), 0);
            }
            Err(why) => cache.warn_dir(&why),
        }
        checked::warn_ancestors(&cache.dir);
        Ok(cache)
    }

    /// The cache directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The hex cache key for `wasm` under this engine.
    pub fn key(&self, wasm: &[u8]) -> String {
        let mut hasher = Sha256Hasher(Sha256::new());
        std::hash::Hash::hash(
            &self.runtime.engine().precompile_compatibility_hash(),
            &mut hasher,
        );
        let mut digest = hasher.0;
        digest.update(wasm);
        let bytes = digest.finalize();
        let mut hex = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            hex.push_str(&format!("{b:02x}"));
        }
        hex
    }

    /// Where the pre-compiled artifact for `wasm` lives.
    pub fn path_for(&self, wasm: &[u8]) -> PathBuf {
        self.dir.join(self.name_for(wasm))
    }

    fn name_for(&self, wasm: &[u8]) -> String {
        format!("{}.cwasm", self.key(wasm))
    }

    /// Loads `wasm` from the cache, pre-compiling and storing it on a miss.
    /// An unreadable or incompatible cache entry is replaced, not returned
    /// as an error, and so is one others could have written or a symlink.
    /// In a cache directory others could write to, `wasm` is compiled
    /// without the cache. A failure to store the artifact is logged, and
    /// the component compiled is still returned.
    pub fn get_or_compile(&self, wasm: &[u8]) -> Result<Component, Error> {
        self.load(wasm, &self.version)
    }

    fn load(&self, wasm: &[u8], version: &Arc<()>) -> Result<Component, Error> {
        // Before the cache: an artifact found there skips the compile.
        self.runtime.check_world(wasm)?;
        let dir = match checked::open_dir(&self.dir) {
            Ok(dir) => dir,
            Err(why) => {
                self.warn_dir(&why);
                return self.runtime.compile(wasm);
            }
        };
        let name = self.name_for(wasm);
        let path = self.dir.join(&name);
        // Kept before it is read, so that no pruning takes it in between, and
        // read without the lock: the apps of a node load side by side.
        let maintenance = || self.maintenance.lock().unwrap_or_else(|p| p.into_inner());
        maintenance().keep(name.clone(), version);
        match checked::read_entry(&dir, &name) {
            checked::Entry::Bytes { bytes, file } => {
                if let Ok(component) = self.deserialize(&bytes) {
                    // Touch the same handle that was checked and read, never
                    // a path that could now name another file. Recency is best
                    // effort: a read-only cache must still serve a valid hit.
                    let now = SystemTime::now();
                    if let Ok(modified) = file.metadata().and_then(|m| m.modified())
                        && now
                            .duration_since(modified)
                            .is_ok_and(|age| age >= REFRESH_AFTER)
                    {
                        let _ = file.set_modified(now);
                    }
                    return Ok(component);
                }
            }
            checked::Entry::Missing => {}
            checked::Entry::Refused(why) => tracing::warn!(
                path = %path.display(),
                "cached component not loaded: the file {why}; compiling it again"
            ),
        }
        maintenance().release(&name, version);
        let artifact = self.runtime.precompile(wasm)?;
        {
            let mut loaded = maintenance();
            // A concurrent compile may have published the same component.
            if loaded
                .0
                .get(&name)
                .is_some_and(|owners| owners.iter().any(|v| v.strong_count() != 0))
                && checked::prunable_file(&dir, &name).is_ok()
            {
                loaded.keep(name, version);
            } else if self.make_room(&dir, &mut loaded, artifact.len() as u64) {
                match write_atomically(&self.dir, &path, &artifact, &mut temp_names()) {
                    Ok(()) => loaded.keep(name, version),
                    Err(error) => tracing::warn!(
                        path = %path.display(), %error,
                        "compiled component not cached; it is compiled again at the next start"
                    ),
                }
            }
        }
        // What was just compiled, not the file: nothing to check again.
        let component = self.deserialize(&artifact);
        drop(artifact);
        crate::memory::trim_after_compile();
        component
    }

    fn make_room(&self, dir: &checked::Dir, loaded: &mut Loaded, bytes: u64) -> bool {
        let Some(limit) = MAX_CACHE_BYTES.checked_sub(bytes) else {
            return false;
        };
        loaded
            .0
            .retain(|_, versions| versions.iter().any(|v| v.strong_count() != 0));
        let entries = MAX_CACHE_ENTRIES - usize::from(bytes != 0);
        match prune_unused(dir, SystemTime::now(), limit, entries, loaded) {
            Ok(fits) => fits,
            Err(error) => {
                tracing::warn!(dir = %self.dir.display(), %error, "component cache pruning failed");
                false
            }
        }
    }

    /// A component from an artifact's bytes.
    fn deserialize(&self, bytes: &[u8]) -> Result<Component, Error> {
        // SAFETY: `deserialize` trusts the bytes to be an artifact that
        // Wasmtime produced, since they are run as native code. They are
        // either what `Engine::precompile_component` just returned, or read
        // by `checked::read_entry` through the very handle checked to be a
        // regular file of this user's, writable by no one else, inside a
        // directory checked the same way (on Unix). Wasmtime still checks
        // the header and the engine compatibility, so a stale or truncated
        // file is an error, not undefined behaviour; a file planted by this
        // user, or by root, is outside the threat model (they could replace
        // the binary too).
        unsafe { Component::deserialize(self.runtime.engine(), bytes) }.map_err(Error::compile)
    }

    /// Logs, once, why the directory is not used.
    fn warn_dir(&self, why: &str) {
        if !self.warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                dir = %self.dir.display(),
                fix = %checked::fix(&self.dir),
                "component cache not used: the directory {why}; components are compiled \
                 at each start until it is fixed"
            );
        }
    }
}

/// Creates `dir`, if missing, with mode 0700 on Unix (its parents as usual).
fn create_private_dir(dir: &Path) -> Result<(), Error> {
    if let Some(parent) = dir.parent() {
        std::fs::create_dir_all(parent).map_err(|e| Error::cache_io(parent, e))?;
    }
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && dir.is_dir() => Ok(()),
        Err(e) => Err(Error::cache_io(dir, e)),
    }
}

/// Opening the cache directory and its entries, checked on the handles
/// they are read through: on Linux and macOS, with `openat`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod checked {
    use std::io::Read as _;
    use std::os::fd::OwnedFd;
    use std::path::Path;

    use rustix::fs::{FileType, Mode, OFlags, Stat};

    /// The open cache directory.
    pub(super) struct Dir(OwnedFd);

    /// What an entry holds.
    pub(super) enum Entry {
        Missing,
        Refused(String),
        Bytes { bytes: Vec<u8>, file: std::fs::File },
    }

    fn euid() -> u32 {
        rustix::process::geteuid().as_raw()
    }

    #[allow(clippy::unnecessary_cast)] // u16 on macOS
    fn mode(stat: &Stat) -> u32 {
        stat.st_mode as u32
    }

    /// This user's, and writable by no one else.
    fn private(stat: &Stat) -> Result<(), String> {
        let mode = mode(stat);
        if mode & 0o022 != 0 {
            return Err(format!(
                "can be written by its group or others (mode {:o})",
                mode & 0o777
            ));
        }
        let me = euid();
        if stat.st_uid != me {
            return Err(format!(
                "belongs to user {}, not this process's ({me})",
                stat.st_uid
            ));
        }
        Ok(())
    }

    pub(super) fn open_dir(path: &Path) -> Result<Dir, String> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        let fd = rustix::fs::open(path, flags, Mode::empty())
            .map_err(|e| format!("cannot be opened ({e})"))?;
        let stat = rustix::fs::fstat(&fd).map_err(|e| format!("cannot be checked ({e})"))?;
        private(&stat)?;
        Ok(Dir(fd))
    }

    pub(super) fn read_entry(dir: &Dir, name: &str) -> Entry {
        // Never through a symlink; never blocking on a fifo.
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        let fd = match rustix::fs::openat(&dir.0, name, flags, Mode::empty()) {
            Ok(fd) => fd,
            Err(rustix::io::Errno::NOENT) => return Entry::Missing,
            Err(rustix::io::Errno::LOOP) => return Entry::Refused("is a symlink".into()),
            Err(e) => return Entry::Refused(format!("cannot be opened ({e})")),
        };
        let stat = match rustix::fs::fstat(&fd) {
            Ok(stat) => stat,
            Err(e) => return Entry::Refused(format!("cannot be checked ({e})")),
        };
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Entry::Refused("is not a regular file".into());
        }
        if let Err(why) = private(&stat) {
            return Entry::Refused(why);
        }
        if mode(&stat) & 0o077 != 0 {
            // Readable by others, as older versions wrote it: the owner's
            // alone from now on. Loading does not depend on it.
            let _ = rustix::fs::fchmod(&fd, Mode::from_raw_mode(0o600));
        }
        let mut bytes = Vec::new();
        let mut file = std::fs::File::from(fd);
        match file.read_to_end(&mut bytes) {
            Ok(_) => Entry::Bytes { bytes, file },
            Err(e) => Entry::Refused(format!("cannot be read ({e})")),
        }
    }

    pub(super) fn names(dir: &Dir) -> std::io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in rustix::fs::Dir::read_from(&dir.0)? {
            let entry = entry?;
            if let Ok(name) = entry.file_name().to_str() {
                names.push(name.to_owned());
            }
        }
        Ok(names)
    }

    pub(super) fn prunable_file(dir: &Dir, name: &str) -> std::io::Result<std::fs::File> {
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        let fd = rustix::fs::openat(&dir.0, name, flags, Mode::empty())?;
        let stat = rustix::fs::fstat(&fd)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(std::io::Error::other("not a regular file"));
        }
        private(&stat).map_err(std::io::Error::other)?;
        Ok(std::fs::File::from(fd))
    }

    pub(super) fn remove(dir: &Dir, name: &str) -> std::io::Result<()> {
        rustix::fs::unlinkat(&dir.0, name, rustix::fs::AtFlags::empty())?;
        Ok(())
    }

    /// The commands that make `dir` usable.
    pub(super) fn fix(dir: &Path) -> String {
        let dir = dir.display();
        format!("chown {} {dir} && chmod 700 {dir}", euid())
    }

    /// Logs the first directory above `dir` that someone other than root
    /// or this user could write to without the sticky bit: they could
    /// replace the cache directory.
    pub(super) fn warn_ancestors(dir: &Path) {
        use std::os::unix::fs::MetadataExt;
        let me = euid();
        for ancestor in dir.ancestors().skip(1) {
            let Ok(meta) = std::fs::metadata(ancestor) else {
                continue;
            };
            let (mode, owner) = (meta.mode(), meta.uid());
            let sticky = mode & 0o1000 != 0;
            let others_write = mode & 0o022 != 0 && !sticky;
            let owner_other = owner != 0 && owner != me && mode & 0o200 != 0;
            if others_write || owner_other {
                tracing::warn!(
                    dir = %dir.display(),
                    ancestor = %ancestor.display(),
                    mode = format!("{:o}", mode & 0o7777),
                    owner,
                    "the component cache is inside a directory others can write to: they \
                     could replace the cache directory"
                );
                return;
            }
        }
    }
}

/// Elsewhere: checked by path (on other Unix systems, the modes only).
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod checked {
    use std::io::Read as _;
    use std::path::{Path, PathBuf};

    pub(super) struct Dir(PathBuf);

    pub(super) enum Entry {
        Missing,
        Refused(String),
        Bytes { bytes: Vec<u8>, file: std::fs::File },
    }

    #[cfg(unix)]
    fn writable_by_others(meta: &std::fs::Metadata) -> Result<(), String> {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o022 != 0 {
            return Err(format!(
                "can be written by its group or others (mode {:o})",
                mode & 0o777
            ));
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn writable_by_others(_: &std::fs::Metadata) -> Result<(), String> {
        Ok(())
    }

    pub(super) fn open_dir(path: &Path) -> Result<Dir, String> {
        let meta = std::fs::metadata(path).map_err(|e| format!("cannot be checked ({e})"))?;
        writable_by_others(&meta)?;
        Ok(Dir(path.to_owned()))
    }

    pub(super) fn read_entry(dir: &Dir, name: &str) -> Entry {
        let path = dir.0.join(name);
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Entry::Missing,
            Err(e) => return Entry::Refused(format!("cannot be checked ({e})")),
        };
        if !meta.file_type().is_file() {
            return Entry::Refused("is not a regular file".into());
        }
        if let Err(why) = writable_by_others(&meta) {
            return Entry::Refused(why);
        }
        let mut file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(e) => return Entry::Refused(format!("cannot be read ({e})")),
        };
        let mut bytes = Vec::new();
        match file.read_to_end(&mut bytes) {
            Ok(_) => Entry::Bytes { bytes, file },
            Err(e) => Entry::Refused(format!("cannot be read ({e})")),
        }
    }

    pub(super) fn names(dir: &Dir) -> std::io::Result<Vec<String>> {
        std::fs::read_dir(&dir.0)?
            .filter_map(|entry| match entry {
                Ok(entry) => entry.file_name().into_string().ok().map(Ok),
                Err(error) => Some(Err(error)),
            })
            .collect()
    }

    pub(super) fn prunable_file(dir: &Dir, name: &str) -> std::io::Result<std::fs::File> {
        let path = dir.0.join(name);
        let meta = std::fs::symlink_metadata(&path)?;
        if !meta.is_file() {
            return Err(std::io::Error::other("not a regular file"));
        }
        writable_by_others(&meta).map_err(std::io::Error::other)?;
        std::fs::File::open(path)
    }

    pub(super) fn remove(dir: &Dir, name: &str) -> std::io::Result<()> {
        std::fs::remove_file(dir.0.join(name))
    }

    pub(super) fn fix(dir: &Path) -> String {
        format!("chmod 700 {}", dir.display())
    }

    pub(super) fn warn_ancestors(_: &Path) {}
}

/// Only names produced by this cache are candidates; unrelated files and
/// non-regular entries are left alone. Removal uses the checked directory.
fn prune_unused(
    dir: &checked::Dir,
    now: SystemTime,
    max_bytes: u64,
    max_entries: usize,
    loaded: &Loaded,
) -> std::io::Result<bool> {
    fn hex(s: &str, len: usize) -> bool {
        s.len() == len
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
    let mut artifacts = Vec::new();
    let mut total = 0_u64;
    let mut count = 0;
    let mut protected = 0_u64;
    for name in checked::names(dir)? {
        let temporary = name.strip_prefix(".tmp-").is_some_and(|s| hex(s, 16));
        let artifact = name.strip_suffix(".cwasm").is_some_and(|s| hex(s, 64));
        if !temporary && !artifact {
            continue;
        }
        let Ok(file) = checked::prunable_file(dir, &name) else {
            continue;
        };
        let meta = file.metadata()?;
        let modified = meta.modified()?;
        if temporary {
            // Every writer holds this lock until rename. A killed writer
            // releases it, so even an old but active write is left alone.
            if now
                .duration_since(modified)
                .is_ok_and(|age| age >= STALE_TEMP_AGE)
                && file.try_lock().is_ok()
            {
                remove_if_present(dir, &name)?;
            }
        } else {
            total = total.saturating_add(meta.len());
            count += 1;
            if loaded.0.contains_key(&name) {
                protected = protected.saturating_add(meta.len());
            } else {
                artifacts.push((modified, name, meta.len()));
            }
        }
    }
    // If even removing every unused entry would not make enough
    // room, leave them for a later deploy.
    if protected > max_bytes || count - artifacts.len() > max_entries {
        return Ok(false);
    }
    artifacts.sort_unstable();
    for (_, name, size) in artifacts {
        if total <= max_bytes && count <= max_entries {
            break;
        }
        remove_if_present(dir, &name)?;
        total = total.saturating_sub(size);
        count -= 1;
    }
    Ok(total <= max_bytes && count <= max_entries)
}

fn remove_if_present(dir: &checked::Dir, name: &str) -> std::io::Result<()> {
    match checked::remove(dir, name) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Writes to a temp file in `dir`, then renames over `path`, so concurrent
/// readers never see a partial artifact. The file is the owner's alone
/// (0600 on Unix). The temp name is the first of `names` not taken: a
/// file another process left there is never reused. Pruning removes old,
/// unlocked temp files separately.
fn write_atomically(
    dir: &Path,
    path: &Path,
    bytes: &[u8],
    names: &mut dyn Iterator<Item = String>,
) -> Result<(), Error> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    for name in names.take(16) {
        let tmp = dir.join(name);
        let mut file = match options.open(&tmp) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(Error::cache_io(path, e)),
        };
        // From here the temp file is this call's own: removed on failure.
        let written = file
            .lock()
            .and_then(|()| file.write_all(bytes))
            .and_then(|()| file.sync_all())
            .and_then(|()| std::fs::rename(&tmp, path));
        if let Err(e) = written {
            let _ = std::fs::remove_file(&tmp);
            return Err(Error::cache_io(path, e));
        }
        return Ok(());
    }
    Err(Error::cache_io(
        path,
        std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "no free temporary file name",
        ),
    ))
}

/// Temp file names unlikely to be any other process's: random (the
/// standard library's per-process random keys), with the pid, the time and
/// a counter hashed in.
fn temp_names() -> impl Iterator<Item = String> {
    use std::hash::BuildHasher;
    let state = std::collections::hash_map::RandomState::new();
    (0u64..).map(move |n| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let random = state.hash_one((std::process::id(), unique(), n, now));
        format!(".tmp-{random:016x}")
    })
}

fn unique() -> u64 {
    use std::sync::atomic::AtomicU64;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Feeds `Hash` output into SHA-256 so the compatibility hash is stable
/// across processes (unlike `DefaultHasher`, which is not guaranteed stable).
struct Sha256Hasher(Sha256);

impl Hasher for Sha256Hasher {
    fn write(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    fn finish(&self) -> u64 {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prune(
        dir: &checked::Dir,
        now: SystemTime,
        bytes: u64,
        entries: usize,
    ) -> std::io::Result<bool> {
        prune_unused(dir, now, bytes, entries, &Loaded::default())
    }

    #[test]
    fn a_recent_cache_hit_does_not_rewrite_the_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(&crate::RuntimeConfig {
            max_instances: 8,
            ..crate::RuntimeConfig::default()
        })
        .unwrap();
        let cache = ComponentCache::new(runtime, dir.path()).unwrap();
        let wasm = wat::parse_str(include_str!("../tests/fixtures/answer.wat")).unwrap();
        cache.get_or_compile(&wasm).unwrap();
        let file = std::fs::File::options()
            .write(true)
            .open(cache.path_for(&wasm))
            .unwrap();
        let now = SystemTime::now();
        file.set_modified(now - Duration::from_secs(55 * 60))
            .unwrap();
        let modified = || file.metadata().unwrap().modified().unwrap();
        let recent = modified();
        cache.get_or_compile(&wasm).unwrap();
        assert_eq!(modified(), recent);
        file.set_modified(now - Duration::from_secs(65 * 60))
            .unwrap();
        cache.get_or_compile(&wasm).unwrap();
        assert!(modified() > recent);
    }

    #[test]
    fn a_cache_hit_keeps_an_old_artifact_ahead_of_an_unused_newer_one() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(&crate::RuntimeConfig {
            max_instances: 8,
            ..crate::RuntimeConfig::default()
        })
        .unwrap();
        let cache = ComponentCache::new(runtime, dir.path()).unwrap();
        let wat = include_str!("../tests/fixtures/answer.wat");
        let used = wat::parse_str(wat).unwrap();
        let unused = wat::parse_str(wat.replace("i32.const 42", "i32.const 7")).unwrap();
        cache.get_or_compile(&used).unwrap();
        cache.get_or_compile(&unused).unwrap();
        let (used_path, unused_path) = (cache.path_for(&used), cache.path_for(&unused));
        let now = SystemTime::now();
        for (path, age) in [(&used_path, 2), (&unused_path, 1)] {
            std::fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(now - Duration::from_secs(age * 24 * 60 * 60))
                .unwrap();
        }
        cache.get_or_compile(&used).unwrap();
        let checked = checked::open_dir(cache.dir()).unwrap();
        prune(&checked, now, u64::MAX, 1).unwrap();
        assert!(
            used_path.exists(),
            "the cache hit refreshed the older artifact"
        );
        assert!(
            !unused_path.exists(),
            "the unused artifact was evicted first"
        );
    }

    /// A temp file another process left (a killed start, a container
    /// whose pid is always 1) neither fails the write nor is touched.
    #[test]
    fn writing_does_not_reuse_an_existing_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let stale = dir.path().join(".tmp-taken");
        std::fs::write(&stale, b"someone else's").unwrap();
        let path = dir.path().join("x.cwasm");
        let mut names = [".tmp-taken", ".tmp-free"].into_iter().map(String::from);
        write_atomically(dir.path(), &path, b"artefact", &mut names).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"artefact");
        assert_eq!(std::fs::read(&stale).unwrap(), b"someone else's");
        assert!(!dir.path().join(".tmp-free").exists());
    }

    fn artifact(dir: &Path, id: u8, bytes: u64, modified: SystemTime) -> PathBuf {
        let path = dir.join(format!("{id:064x}.cwasm"));
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(bytes).unwrap();
        file.set_modified(modified).unwrap();
        path
    }

    #[test]
    fn pruning_bounds_bytes_and_entries_oldest_first() {
        for (max_bytes, max_entries) in [(10, 10), (100, 1)] {
            let dir = tempfile::tempdir().unwrap();
            let now = SystemTime::now();
            let old = artifact(dir.path(), 1, 6, now - Duration::from_secs(2));
            let middle = artifact(dir.path(), 2, 6, now - Duration::from_secs(1));
            let newest = artifact(dir.path(), 3, 6, now);
            let checked = checked::open_dir(dir.path()).unwrap();
            prune(&checked, now, max_bytes, max_entries).unwrap();
            assert!(!old.exists());
            assert!(!middle.exists());
            assert!(newest.exists());
            // An oversized artifact cannot defeat the byte bound.
            let huge = artifact(dir.path(), 4, max_bytes + 1, now);
            prune(&checked, now, max_bytes, max_entries).unwrap();
            assert!(!huge.exists());

            // Either limit must count a loaded file, even though it cannot
            // be a victim. Newer unpinned files go first in that case.
            let active = artifact(dir.path(), 5, 6, now - Duration::from_secs(3));
            let idle = artifact(dir.path(), 6, 6, now);
            let mut loaded = Loaded::default();
            let version = Arc::new(());
            loaded.keep(
                active.file_name().unwrap().to_str().unwrap().into(),
                &version,
            );
            assert!(prune_unused(&checked, now, max_bytes, max_entries, &loaded).unwrap());
            assert!(active.exists());
            assert!(!idle.exists());
        }
    }

    #[test]
    fn pruning_removes_only_stale_unlocked_temporary_files() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let old = now - STALE_TEMP_AGE;
        let stale = dir.path().join(".tmp-0000000000000001");
        let active = dir.path().join(".tmp-0000000000000002");
        let recent = dir.path().join(".tmp-0000000000000003");
        let future = dir.path().join(".tmp-0000000000000004");
        let unrelated = dir.path().join(".tmp-someone-elses");
        for (path, modified) in [
            (&stale, old),
            (&active, old),
            (&recent, now),
            (&future, now + STALE_TEMP_AGE),
            (&unrelated, old),
        ] {
            let file = std::fs::File::create(path).unwrap();
            file.set_modified(modified).unwrap();
        }
        let writer = std::fs::File::options().write(true).open(&active).unwrap();
        writer.lock().unwrap();
        let checked = checked::open_dir(dir.path()).unwrap();
        prune(&checked, now, 0, 0).unwrap();
        assert!(!stale.exists());
        assert!(active.exists());
        assert!(recent.exists());
        assert!(future.exists());
        assert!(unrelated.exists());
        drop(writer);
        prune(&checked, now, 0, 0).unwrap();
        assert!(!active.exists());
    }

    #[test]
    fn pruning_leaves_unrelated_files_and_directories_alone() {
        let dir = tempfile::tempdir().unwrap();
        let unrelated = dir.path().join("backup.cwasm");
        std::fs::write(&unrelated, b"unrelated").unwrap();
        let nested = dir.path().join(format!("{:064x}.cwasm", 1));
        std::fs::create_dir(&nested).unwrap();
        let inside = artifact(&nested, 2, 1, SystemTime::now());
        let checked = checked::open_dir(dir.path()).unwrap();
        prune(&checked, SystemTime::now(), 0, 0).unwrap();
        assert!(unrelated.exists());
        assert!(inside.exists());
    }

    #[cfg(unix)]
    #[test]
    fn pruning_does_not_follow_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let target = artifact(outside.path(), 1, 1, SystemTime::now());
        let link = dir.path().join(format!("{:064x}.cwasm", 1));
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let checked = checked::open_dir(dir.path()).unwrap();
        prune(&checked, SystemTime::now(), 0, 0).unwrap();
        assert!(target.exists());
        assert!(std::fs::symlink_metadata(link).unwrap().is_symlink());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn pruning_uses_the_checked_directory_after_a_path_is_replaced() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("cache");
        create_private_dir(&path).unwrap();
        let old = artifact(&path, 1, 1, SystemTime::now());
        let checked = checked::open_dir(&path).unwrap();
        let moved = root.path().join("moved");
        std::fs::rename(&path, &moved).unwrap();
        create_private_dir(&path).unwrap();
        let replacement = artifact(&path, 1, 1, SystemTime::now());
        prune(&checked, SystemTime::now(), 0, 0).unwrap();
        assert!(!moved.join(old.file_name().unwrap()).exists());
        assert!(replacement.exists());
    }

    #[test]
    fn temp_names_differ() {
        let names: std::collections::BTreeSet<_> = temp_names().take(100).collect();
        assert_eq!(names.len(), 100);
        assert!(names.iter().all(|n| n.starts_with(".tmp-")));
    }
}

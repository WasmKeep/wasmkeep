//! Room kept on the witness's disk for the two writes that a full one must not refuse: a
//! landing, after which held segments go, and a seal, after which a takeover goes on
//! ([`Disk::stage_kept`]).
//!
//! It is a file of [`SIZE`] bytes beside the store's folder, not in it: a node of an earlier
//! version refuses a file there that it does not know. The first of the two writes that finds
//! the disk short removes it. From then on the store holds no new segment, until there is room
//! for the file again above the line at which the node says that its disk is almost full.
//!
//! **It is no promise.** Another program can take the freed room first. Then the write fails as
//! it did before, the takeover waits, and nothing is lost.

use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ring::rand::SecureRandom as _;

#[cfg(doc)]
use super::Disk;

/// Many of the two writes: each takes a block for its file, and a few for new folders. After a
/// node's death the actors that it held are sealed one after another.
pub(super) const SIZE: u64 = if cfg!(test) {
    256 * 1024
} else {
    4 * 1024 * 1024
};
/// The file, in the data directory.
pub(super) const FILE: &str = "witness-reserve";
/// How long after a try that found no room the next one is made.
const AGAIN: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(5)
};

/// Stores of this process that want the room and have none.
static MISSING: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn missing() -> usize {
    MISSING.load(Ordering::Relaxed)
}

#[derive(Debug)]
pub(super) struct Reserve {
    data: PathBuf,
    kept: bool,
    tried: Option<Instant>,
    /// Counted in [`MISSING`].
    missing: bool,
    /// The log has said so since it was last kept.
    said: bool,
}

impl Reserve {
    /// What an earlier process kept in `data`, if it is whole. Nothing is written: a store on a
    /// full disk opens.
    pub(super) fn open(data: &Path) -> Self {
        let _ = fs::remove_file(data.join(FILE).with_extension("pending"));
        Self {
            data: data.to_path_buf(),
            kept: fs::metadata(data.join(FILE)).is_ok_and(|m| whole(&m)),
            tried: None,
            missing: false,
            said: false,
        }
    }

    pub(super) fn kept(&self) -> bool {
        self.kept
    }

    /// Whether the disk has less left than what is kept.
    pub(super) fn short(&self) -> bool {
        space(&self.data).is_some_and(|(free, _)| free < SIZE)
    }

    /// Gives the room back to the disk.
    pub(super) fn give_back(&mut self) {
        let path = self.data.join(FILE);
        let gone = fs::remove_file(&path).and_then(|()| sync(&self.data));
        self.kept = false;
        self.said = true;
        self.lacks(true);
        let path = path.display();
        match gone {
            Ok(()) => tracing::warn!(
                %path,
                bytes = SIZE,
                "the disk of this node's witness store is full: the room kept for landings and takeovers was given back. The store holds nothing new until there is room again: make some on this volume, and delete no actor or witness files"
            ),
            Err(error) => {
                tracing::warn!(%path, %error, "the room kept for this node's witness store could not be given back");
            }
        }
    }

    /// Whether the room is kept, taking it now if the disk has it to spare.
    pub(super) fn keep(&mut self) -> bool {
        if self.kept {
            return true;
        }
        if self.tried.is_some_and(|at| at.elapsed() < AGAIN) {
            return false;
        }
        self.tried = Some(Instant::now());
        // Where nothing tells how much there is, the write does.
        let spare = space(&self.data).is_none_or(|(free, total)| {
            free.checked_sub(SIZE)
                .is_some_and(|left| !crate::actor::disk_is_low(left, total))
        });
        let taken = spare.then(|| self.take());
        self.kept = matches!(taken, Some(Ok(())));
        if self.kept && self.missing {
            tracing::info!("this node's witness store has room again, and holds new writes");
        }
        self.lacks(!self.kept);
        if !std::mem::replace(&mut self.said, !self.kept) && !self.kept {
            let why = match taken {
                Some(Err(error)) => error.to_string(),
                _ => "the disk is almost full".to_owned(),
            };
            tracing::warn!(data = %self.data.display(), %why, "this node's witness store has no room kept for landings and takeovers: it holds no new writes until there is some, so their owners wait for the bucket. Make room on this volume, and delete no actor or witness files");
        }
        self.kept
    }

    /// Real blocks, on disk once this returns: random bytes, so that no file system packs them.
    fn take(&self) -> std::io::Result<()> {
        let path = self.data.join(FILE);
        let temp = path.with_extension("pending");
        let made = (|| {
            let mut bytes = vec![0; SIZE as usize];
            ring::rand::SystemRandom::new()
                .fill(&mut bytes)
                .map_err(|_| std::io::Error::other("no randomness"))?;
            let mut file = wasmkeep_storage::private::create_anew(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&temp, &path)?;
            sync(&self.data)
        })();
        if made.is_err() {
            let _ = fs::remove_file(&temp);
            let _ = fs::remove_file(&path);
        }
        made
    }

    fn lacks(&mut self, missing: bool) {
        match (self.missing, missing) {
            (false, true) => MISSING.fetch_add(1, Ordering::Relaxed),
            (true, false) => MISSING.fetch_sub(1, Ordering::Relaxed),
            _ => return,
        };
        self.missing = missing;
    }
}

impl Drop for Reserve {
    fn drop(&mut self) {
        self.lacks(false);
    }
}

fn sync(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

/// A file with holes, or cut, keeps nothing.
fn whole(meta: &fs::Metadata) -> bool {
    #[cfg(unix)]
    let blocks = std::os::unix::fs::MetadataExt::blocks(meta) * 512;
    #[cfg(not(unix))]
    let blocks = meta.len();
    meta.is_file() && meta.len() == SIZE && blocks >= SIZE
}

/// Free and total bytes of the disk of `data`.
fn space(data: &Path) -> Option<(u64, u64)> {
    #[cfg(test)]
    if super::tests::full(data).is_some() {
        return Some((0, 1 << 40));
    }
    crate::actor::disk_space(data)
}

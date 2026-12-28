//! The downloads of node links that are open on this process, and how many may be. Each
//! holds a request to the bucket, or a file, and what of it the client has not taken yet,
//! for as long as a slow client likes.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Downloads through node links open at once on a process by default
/// (`--max-open-downloads`). One that its client does not read holds up to about 1 MiB, so
/// these take half a GiB at worst.
pub const DEFAULT_OPEN_DOWNLOADS: NonZeroUsize = NonZeroUsize::new(512).unwrap();

static PROCESS: Downloads = Downloads::new(DEFAULT_OPEN_DOWNLOADS);

/// Lets at most `limit` downloads through node links be open at once on this process.
pub fn limit_open_downloads(limit: NonZeroUsize) {
    PROCESS.limit.store(limit.get(), Ordering::Relaxed);
}

/// The process's.
pub(crate) fn process() -> &'static Downloads {
    &PROCESS
}

#[derive(Debug)]
pub(crate) struct Downloads {
    limit: AtomicUsize,
    open: AtomicUsize,
}

impl Downloads {
    pub(crate) const fn new(limit: NonZeroUsize) -> Self {
        Self {
            limit: AtomicUsize::new(limit.get()),
            open: AtomicUsize::new(0),
        }
    }

    /// One more, until what is returned is dropped; `None`: there are as many as may be.
    pub(crate) fn begin(&'static self) -> Option<Download> {
        let limit = self.limit.load(Ordering::Relaxed);
        self.open
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |open| {
                (open < limit).then_some(open + 1)
            })
            .ok()
            .map(|_| Download(self))
    }

    /// Those open now.
    pub(crate) fn open(&self) -> usize {
        self.open.load(Ordering::Relaxed)
    }
}

/// One download that is open.
#[derive(Debug)]
pub(crate) struct Download(&'static Downloads);

impl Drop for Download {
    fn drop(&mut self) {
        self.0.open.fetch_sub(1, Ordering::Relaxed);
    }
}

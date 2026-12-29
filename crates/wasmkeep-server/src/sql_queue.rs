//! Guest SQLite admission for one app (ADR 0065).
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

tokio::task_local! {
    // The event timer owns the cut. A simultaneous wake for a slot must
    // not start a new statement once that timer is due.
    pub(crate) static DEADLINE: Option<Instant>;
}

#[derive(Debug)]
pub(crate) struct SqlQueue {
    pub(crate) limit: usize,
    pub(crate) slots: Arc<Semaphore>,
    pub(crate) waits: AtomicU64,
    pub(crate) wait_ns: AtomicU64,
    pub(crate) timeouts: AtomicU64,
}

impl SqlQueue {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            slots: Arc::new(Semaphore::new(limit)),
            waits: AtomicU64::default(),
            wait_ns: AtomicU64::default(),
            timeouts: AtomicU64::default(),
        }
    }

    pub(crate) async fn acquire(&self) -> wasmtime::Result<OwnedSemaphorePermit> {
        let deadline = DEADLINE.try_with(|d| *d).ok().flatten();
        let slots = Arc::clone(&self.slots);
        if let Ok(slot) = Arc::clone(&slots).try_acquire_owned() {
            if !expired(deadline) {
                return Ok(slot);
            }
            drop(slot);
            return std::future::pending().await;
        }
        crate::metrics::inc(&self.waits);
        let _wait = Wait {
            queue: self,
            start: Instant::now(),
            deadline,
        };
        let slot = slots.acquire_owned().await?;
        if expired(deadline) {
            drop(slot);
            return std::future::pending().await;
        }
        Ok(slot)
    }
}

fn expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|at| Instant::now() >= at)
}

struct Wait<'a> {
    queue: &'a SqlQueue,
    start: Instant,
    deadline: Option<Instant>,
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let ns = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.queue.wait_ns.fetch_add(ns, Ordering::Relaxed);
        if expired(self.deadline) {
            crate::metrics::inc(&self.queue.timeouts);
        }
    }
}

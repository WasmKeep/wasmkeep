//! The lock of a restore of the whole app, `apps/<t>/<a>/restore-lock`, as `state seal
//! --finish`, `state rotate-key --finish` and the last two steps of `state seal --files` take it:
//! none of these lines may be written while a restore is at work, whose objects the app would take
//! no more (ADR 0051, section 7; ADR 0063, section 8).
//!
//! Every `backup restore` creates the lock, or replaces one that says `unlocked`, on a
//! condition, before it writes anything else, and lets it go once the app is open again. It
//! refuses any other. So also one of an older version stays out while an end holds the lock.
//!
//! An end holds it for a moment, and sends nothing for longer than [`HOLDS`] from before it
//! asked for it. What it had sent lands within [`LATE_WRITES`](super::LATE_WRITES). So a lock
//! of an end that was cut off needs nobody: whoever has watched the same one for that long
//! takes it over.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, UpdateVersion};
use tokio::time::Instant;
use wasmkeep_cluster::lease::steady_ms;

use super::{AppRef, DeployError, LATE_WRITES, provider};

/// How long an end acts under the lock, from before it asked for it.
const HOLDS: Duration = Duration::from_secs(20);
/// How often one that waits looks.
pub const LOOK_EVERY: Duration = Duration::from_secs(2);
/// What the lock of an end says it is held for.
const OPERATION: &str = "state-finish";

/// Whether `body` is the lock of an end.
fn is_of_an_end(body: &[u8]) -> bool {
    let read = serde_json::from_slice::<serde_json::Value>(body);
    read.is_ok_and(|lock| lock["binding"]["operation"] == OPERATION)
}

/// The lock of an end, as somebody who waits for it sees it.
#[derive(Debug, Default)]
pub struct Watch {
    /// The lock, and since when it is known to be there.
    seen: Option<(Vec<u8>, Instant)>,
}

impl Watch {
    /// `None`: `body`, just read, is no lock of an end. Else whether nothing of who holds it
    /// can come any more: it may be taken over then, on the condition that it is still this one.
    pub fn is_over(&mut self, body: &[u8]) -> Option<bool> {
        if !is_of_an_end(body) {
            return None;
        }
        match &self.seen {
            // Each has a name of its own in it.
            Some((seen, since)) if seen == body => Some(since.elapsed() >= HOLDS + LATE_WRITES),
            _ => {
                self.seen = Some((body.to_vec(), Instant::now()));
                Some(false)
            }
        }
    }
}

/// Why an end has no lock.
#[derive(Debug)]
pub enum NoLock {
    /// Another command holds it, at this path: a restore, or one that was cut off.
    Held(String),
    /// The bucket did not answer.
    Bucket(DeployError),
}

/// The lock, held by an end.
#[derive(Debug)]
pub struct EndLock {
    store: Arc<dyn ObjectStore>,
    path: Path,
    version: UpdateVersion,
    holder: String,
    /// By [`steady_ms`]: nothing is sent from then on.
    until_ms: u64,
}

impl EndLock {
    /// Takes the lock of `app`. `None` while another end holds it, or one that was cut off can
    /// still do something: to be called again after [`LOOK_EVERY`], with the same `watch`, and
    /// after all is asked again that has to hold under the lock.
    ///
    /// # Errors
    /// Why it was not taken.
    pub async fn take(app: &AppRef, watch: &mut Watch) -> Result<Option<Self>, NoLock> {
        let store = Arc::clone(&app.store);
        let path = app.path("restore-lock");
        let bucket = |e| NoLock::Bucket(provider(e));
        loop {
            let mode = match store.get(&path).await {
                Err(object_store::Error::NotFound { .. }) => PutMode::Create,
                Err(e) => return Err(bucket(e)),
                Ok(there) => {
                    let version = UpdateVersion {
                        e_tag: there.meta.e_tag.clone(),
                        version: there.meta.version.clone(),
                    };
                    let body = there.bytes().await.map_err(bucket)?;
                    if !body.starts_with(b"unlocked ") {
                        match watch.is_over(&body) {
                            None => return Err(NoLock::Held(path.to_string())),
                            Some(true) => {}
                            Some(false) => return Ok(None),
                        }
                    }
                    PutMode::Update(version)
                }
            };
            // Before it is asked for: whoever finds it counts from after it landed.
            let until_ms = steady_ms().saturating_add(HOLDS.as_millis() as u64);
            let holder = wasmkeep_cluster::control::new_request_id();
            let lock = serde_json::json!({"binding": {"operation": OPERATION}, "holder": holder});
            let body = lock.to_string();
            let options = PutOptions {
                mode,
                ..PutOptions::default()
            };
            let version = match store.put_opts(&path, body.clone().into(), options).await {
                Ok(put) => UpdateVersion {
                    e_tag: put.e_tag,
                    version: put.version,
                },
                // Another was first, or the answer was lost: the bucket client sends such a
                // write again, and then meets its own.
                Err(e) => {
                    let there = store.get(&path).await.map_err(bucket)?;
                    let version = UpdateVersion {
                        e_tag: there.meta.e_tag.clone(),
                        version: there.meta.version.clone(),
                    };
                    let now = there.bytes().await.map_err(bucket)?;
                    if now != body.as_bytes() {
                        match e {
                            object_store::Error::AlreadyExists { .. }
                            | object_store::Error::Precondition { .. } => continue,
                            e => return Err(bucket(e)),
                        }
                    }
                    version
                }
            };
            return Ok(Some(Self {
                store,
                path,
                version,
                holder,
                until_ms,
            }));
        }
    }

    /// What `work` came to, or `None` once the lock may not be acted under any more: `work`
    /// is dropped then, and what it had sent may still land. The time is asked before each of
    /// its steps, by a clock that counts the machine's sleep.
    pub async fn within<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let mut work = std::pin::pin!(work);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        std::future::poll_fn(|cx| {
            if steady_ms() >= self.until_ms {
                return std::task::Poll::Ready(None);
            }
            // Wakes this one; a step of `work` does too.
            while tick.poll_tick(cx).is_ready() {}
            work.as_mut().poll(cx).map(Some)
        })
        .await
    }

    /// Lets the lock go, once nothing done under it can still land. Without an answer it goes
    /// by itself, as that of one that was cut off.
    pub async fn release(self) {
        let options = PutOptions {
            mode: PutMode::Update(self.version),
            ..PutOptions::default()
        };
        let body = format!("unlocked {}", self.holder);
        let _ = self.store.put_opts(&self.path, body.into(), options).await;
    }
}

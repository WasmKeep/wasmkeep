//! A real `ActorState` of a batched hold whose upload task takes the next
//! segment itself (ADR 0067, section 4): while the mailbox is busy, never
//! for a hold that was given up, and never in place of a flush's own wait.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, PutOptions, PutPayload};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::wal::WalBoundary;
use wasmkeep_storage::{Storage, StorageConfig};

use super::batched_state_tests::{node, restored, state};
use super::uploads::{DbAt, flush_through, pump};
use super::*;

/// A bucket whose segment uploads wait while the gate is shut.
#[derive(Debug)]
struct Gated {
    inner: object_store::memory::InMemory,
    open: tokio::sync::watch::Sender<bool>,
}

impl std::fmt::Display for Gated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Gated")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Gated {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if location.as_ref().contains("/wal/") {
            let mut open = self.open.subscribe();
            let _ = open.wait_for(|open| *open).await;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

struct Fixture {
    gated: Arc<Gated>,
    mailboxes: Mailboxes<ActorState>,
    _dir: tempfile::TempDir,
}

async fn fixture() -> Fixture {
    let gated = Arc::new(Gated {
        inner: object_store::memory::InMemory::new(),
        open: tokio::sync::watch::Sender::new(true),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gated) as Arc<dyn ObjectStore>;
    let cluster = node(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let mailboxes = Mailboxes::new_with_residency(
        wasmkeep_runtime::MailboxConfig::default(),
        move |address: ActorAddress, residency| {
            let (storage, cluster) = (storage.clone(), Arc::clone(&cluster));
            async move {
                Ok::<_, wasmkeep_runtime::BoxError>(state(address, residency, storage, cluster))
            }
        },
    );
    Fixture {
        gated,
        mailboxes,
        _dir: dir,
    }
}

impl Gated {
    /// The transaction ids of `name`'s segments in the bucket.
    async fn segments(&self, name: &str) -> Vec<u64> {
        let mut found: Vec<u64> = self
            .inner
            .list(None)
            .filter_map(|meta| async move { meta.ok() })
            .map(|meta| meta.location.to_string())
            .filter(|key| std::future::ready(key.contains(name) && key.contains("/wal/")))
            .map(|key| {
                let file = key.rsplit('/').next().unwrap().to_owned();
                u64::from_str_radix(file.split('-').next().unwrap(), 16).unwrap()
            })
            .collect()
            .await;
        found.sort_unstable();
        found
    }

    /// Waits for an upload to reach the shut gate.
    async fn upload_at_the_gate(&self) {
        let started = std::time::Instant::now();
        while self.open.receiver_count() == 0 {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "no upload reached the gate"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// An event's write and its end: a row, its boundary, the replica told.
async fn write(s: &mut ActorState) -> WalBoundary {
    let db = s.db.as_mut().unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let b = db.mark_boundary().unwrap().unwrap();
    s.batched_replica()
        .unwrap()
        .lock()
        .await
        .note_named_boundary(b, std::time::Instant::now(), None);
    b
}

/// The mailbox's capture at an event's end, with the driver of its segment.
async fn capture(s: &mut ActorState) {
    let (slot, completion) = (s.batched_replica().unwrap(), s.completion());
    let db = s.db.as_mut().unwrap();
    assert!(
        pump(&slot, &mut DbAt::Resident(db), Some(&completion), None)
            .await
            .unwrap()
    );
}

fn sidecar(s: &ActorState) -> (u64, u64) {
    let path = s.storage.db_path(s.address.class(), s.address.name());
    let at =
        wasmkeep_storage::files::sidecar::read(&wasmkeep_storage::ActorFiles::new(&path)).unwrap();
    (at.generation, at.txid)
}

/// A write that ended while a segment was in flight goes up when that
/// segment lands, while the mailbox is still in its job, as in an event
/// that runs long: the job never captures, applies or yields the actor.
/// What went up so is acknowledged to nobody until the mailbox applies it:
/// the sidecar stays, and a flush then finds the hold at its barrier.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_goes_up_while_the_mailbox_is_busy() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "busy").unwrap();
    let gated = Arc::clone(&f.gated);
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                gated.open.send_replace(false);
                let first = write(s).await;
                capture(s).await;
                gated.upload_at_the_gate().await;
                let second = write(s).await;
                let before = sidecar(s);
                assert_eq!(gated.segments("busy").await, Vec::<u64>::new());
                // The long event: statements of its own, and no step of the
                // uploader by the mailbox.
                gated.open.send_replace(true);
                let started = std::time::Instant::now();
                while gated.segments("busy").await.len() < 2 {
                    assert!(
                        started.elapsed() < Duration::from_secs(10),
                        "the second write waited for the mailbox"
                    );
                    s.db.as_mut()
                        .unwrap()
                        .exec("INSERT INTO t VALUES (2)", &[])
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let slot = s.batched_replica().unwrap();
                {
                    let r = slot.lock().await;
                    assert!(!r.acknowledged_covers(first) && !r.acknowledged_covers(second));
                    assert!(!r.nothing_pending());
                }
                assert_eq!(sidecar(s), before, "the sidecar is the mailbox's");
                // The event's own commits were in no segment: unmarked.
                assert_eq!(s.unmarked_commits(), Some(true));
                assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
                let r = slot.lock().await;
                assert!(r.acknowledged_covers(second));
                assert_eq!(sidecar(s).1, r.head().txid);
                assert_eq!(
                    gated.segments("busy").await.last().copied(),
                    Some(r.head().txid)
                );
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// A hold given up while a segment is in flight leaves nothing for the
/// upload task: the write marked behind that segment is never captured or
/// uploaded, whatever becomes of the segment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_given_up_leaves_no_capture_to_the_upload_task() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "given-up").unwrap();
    let gated = Arc::clone(&f.gated);
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                gated.open.send_replace(false);
                write(s).await;
                capture(s).await;
                gated.upload_at_the_gate().await;
                write(s).await;
                let head = s.batched_replica().unwrap().lock().await.head().txid;
                s.abandon("the test gives the hold up");
                gated.open.send_replace(true);
                tokio::time::sleep(Duration::from_millis(500)).await;
                let segments = gated.segments("given-up").await;
                assert!(
                    segments.iter().all(|txid| *txid <= head + 1),
                    "a segment went up after the hold ended: {segments:?} past {head}"
                );
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// A flush still answers only once its own boundary is acknowledged, with
/// the upload task taking segments beside it: every commit before it is in
/// the bucket and named by the sidecar when it returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_beside_the_upload_task_waits_for_every_commit_before_it() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "flushed").unwrap();
    let gated = Arc::clone(&f.gated);
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                for round in 0..40 {
                    write(s).await;
                    capture(s).await;
                    for _ in 0..round % 3 {
                        write(s).await;
                        tokio::task::yield_now().await;
                    }
                    let last = write(s).await;
                    // A commit of the flushing event itself, not marked yet.
                    s.db.as_mut()
                        .unwrap()
                        .exec("INSERT INTO t VALUES (3)", &[])
                        .unwrap();
                    let (slot, completion) = (s.batched_replica().unwrap(), s.completion());
                    let db = s.db.as_mut().unwrap();
                    flush_through(
                        &slot,
                        &mut DbAt::Resident(db),
                        Some(&completion),
                        tokio::time::Instant::now() + Duration::from_secs(20),
                    )
                    .await
                    .unwrap();
                    assert!(!db.has_pending_boundaries(), "round {round}");
                    assert!(!db.has_unmarked_commits().unwrap());
                    let head = {
                        let r = slot.lock().await;
                        assert!(r.acknowledged_covers(last), "round {round}");
                        r.head().txid
                    };
                    assert_eq!(sidecar(s).1, head, "round {round}");
                    assert_eq!(
                        gated.segments("flushed").await.last().copied(),
                        Some(head),
                        "round {round}"
                    );
                }
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

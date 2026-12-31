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
use super::uploads::{DbAt, flush_through, hold_at_event_end, pump};
use super::*;

/// A bucket whose segment uploads wait while the gate is shut, but for the
/// ones let through one by one.
#[derive(Debug)]
pub(super) struct Gated {
    inner: object_store::memory::InMemory,
    pub(super) open: tokio::sync::watch::Sender<bool>,
    /// Uploads that may pass a shut gate.
    pub(super) passes: tokio::sync::watch::Sender<usize>,
    /// Uploads fail, once the gate lets them by.
    pub(super) fails: std::sync::atomic::AtomicBool,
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
            let mut passes = self.passes.subscribe();
            loop {
                let took = self.passes.send_if_modified(|n| {
                    let some = *n > 0;
                    *n -= usize::from(some);
                    some
                });
                if took || *open.borrow_and_update() {
                    break;
                }
                tokio::select! {
                    _ = open.changed() => {}
                    _ = passes.changed() => {}
                }
            }
            if self.fails.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "gated",
                    source: "upload failed".into(),
                });
            }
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

pub(super) struct Fixture {
    pub(super) gated: Arc<Gated>,
    pub(super) mailboxes: Mailboxes<ActorState>,
    _dir: tempfile::TempDir,
}

pub(super) async fn fixture() -> Fixture {
    let gated = Arc::new(Gated {
        inner: object_store::memory::InMemory::new(),
        open: tokio::sync::watch::Sender::new(true),
        passes: tokio::sync::watch::Sender::new(0),
        fails: std::sync::atomic::AtomicBool::new(false),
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
    pub(super) async fn segments(&self, name: &str) -> Vec<u64> {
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
    pub(super) async fn upload_at_the_gate(&self) {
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
pub(super) async fn write(s: &mut ActorState) -> WalBoundary {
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
pub(super) async fn capture(s: &mut ActorState) {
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

/// A flush that waits for the segment in flight answers once the mailbox
/// wrote the sidecar, though the upload task applied that segment in
/// memory between the flush's own apply and its look at the replica: the
/// turn is over when the flush starts its wait, and the wait must not be
/// for it. (A flush's boundary is the last one marked, so no segment
/// follows the one that holds it: the wait is ready because nothing is in
/// flight, and because a sidecar is due.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_does_not_miss_the_turn_that_put_its_boundary_in_the_bucket() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "missed").unwrap();
    let gated = Arc::clone(&f.gated);
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                gated.open.send_replace(false);
                let first = write(s).await;
                capture(s).await;
                gated.upload_at_the_gate().await;
                let (reached, go) = super::uploads::pause_after_pump();
                let (slot, completion) = (s.batched_replica().unwrap(), s.completion());
                let before = slot.lock().await.head().txid;
                let mut db = DbAt::Resident(s.db.as_mut().unwrap());
                // Nothing new to mark: the flush waits for the segment in flight.
                let flush = flush_through(
                    &slot,
                    &mut db,
                    Some(&completion),
                    tokio::time::Instant::now() + Duration::from_secs(3),
                );
                let turn = async {
                    reached.await.unwrap();
                    // The segment lands, and the task applies it in memory.
                    gated.passes.send_replace(1);
                    let started = std::time::Instant::now();
                    while slot.lock().await.head().txid == before {
                        assert!(started.elapsed() < Duration::from_secs(10));
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    assert!(!slot.lock().await.acknowledged_covers(first));
                    go.send(()).unwrap();
                };
                let (flushed, ()) = tokio::join!(flush, turn);
                assert_eq!(flushed, Ok(()));
                let head = {
                    let r = slot.lock().await;
                    assert!(r.acknowledged_covers(first));
                    r.head().txid
                };
                assert_eq!(sidecar(s).1, head);
                gated.open.send_replace(true);
                assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// A flush with nothing new to wait for still leaves the sidecar at the
/// acknowledged head: the upload task applied the last segment in memory
/// and found nothing marked, so nothing is in flight and the sidecar is
/// due. "Acknowledged" says that the sidecar names it (ADR 0034, section 5).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_with_nothing_new_writes_a_sidecar_that_is_due() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "due").unwrap();
    let gated = Arc::clone(&f.gated);
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                let before = sidecar(s);
                let first = write(s).await;
                capture(s).await;
                let slot = s.batched_replica().unwrap();
                // The task's turn: the head moved, nothing more to take.
                let started = std::time::Instant::now();
                while slot.lock().await.head().txid == before.1 {
                    assert!(started.elapsed() < Duration::from_secs(10));
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert_eq!(sidecar(s), before, "the sidecar is due");
                assert_eq!(gated.segments("due").await.len(), 1);
                let completion = s.completion();
                let db = s.db.as_mut().unwrap();
                flush_through(
                    &slot,
                    &mut DbAt::Resident(db),
                    Some(&completion),
                    tokio::time::Instant::now() + Duration::from_secs(3),
                )
                .await
                .unwrap();
                let r = slot.lock().await;
                assert!(r.acknowledged_covers(first));
                assert_eq!(sidecar(s).1, r.head().txid);
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// An event over the cap waits for its own segment at its end, also when
/// the upload task takes it while the event's end is looking: the segment
/// before it lands and the task captures the event between the look at the
/// database and the look at the replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_over_the_cap_is_waited_for_when_the_upload_task_takes_it() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "oversize").unwrap();
    let gated = Arc::clone(&f.gated);
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored(s).await;
                s.db.as_mut().unwrap().set_segment_byte_cap(64 << 10);
                gated.open.send_replace(false);
                write(s).await;
                capture(s).await;
                gated.upload_at_the_gate().await;
                // The event over the cap, marked while the first segment is in flight.
                let slot = s.batched_replica().unwrap();
                {
                    let db = s.db.as_mut().unwrap();
                    db.exec("INSERT INTO t VALUES (zeroblob(400000))", &[])
                        .unwrap();
                    let b = db.mark_boundary().unwrap().unwrap();
                    slot.lock()
                        .await
                        .note_named_boundary(b, std::time::Instant::now(), None);
                }
                let completion = s.completion();
                let before = slot.lock().await.head().txid;
                let (reached, go) = super::uploads::pause_at_event_end();
                let ended = std::sync::atomic::AtomicBool::new(false);
                let mut db = DbAt::Resident(s.db.as_mut().unwrap());
                let end = async {
                    let held = hold_at_event_end(
                        &slot,
                        &mut db,
                        &completion,
                        Duration::from_secs(3600),
                        None,
                    )
                    .await;
                    ended.store(true, std::sync::atomic::Ordering::SeqCst);
                    held
                };
                let turn = async {
                    reached.await.unwrap();
                    // The first segment lands; the task takes the event over the cap.
                    gated.passes.send_replace(1);
                    let started = std::time::Instant::now();
                    loop {
                        let r = slot.lock().await;
                        if r.head().txid != before && r.in_flight_oversize() {
                            break;
                        }
                        drop(r);
                        assert!(started.elapsed() < Duration::from_secs(10));
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    go.send(()).unwrap();
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    assert!(
                        !ended.load(std::sync::atomic::Ordering::SeqCst),
                        "the event ended while its segment was still on its way"
                    );
                    gated.open.send_replace(true);
                };
                let (held, ()) = tokio::join!(end, turn);
                assert_eq!(held, Ok(()));
                assert!(ended.load(std::sync::atomic::Ordering::SeqCst));
                assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// A hold given up at a stop does not wait for the upload task's read of
/// the log, nor does the close of the database that follows: a capture
/// stalled on the disk would keep the lease, and a thread of the runtime,
/// for as long. What it cannot ask then counts as one event more, and the
/// stalled capture uploads nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_surrender_does_not_wait_for_a_capture_stalled_on_the_disk() {
    const POINT: &str = "capture_read";
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "stalled").unwrap();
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
                // The first segment lands; the task's capture of the second
                // stalls in its read, with the capture locked.
                wasmkeep_storage::faults::hold_next(POINT);
                gated.passes.send_replace(1);
                let started = std::time::Instant::now();
                while !wasmkeep_storage::faults::held(POINT) {
                    assert!(started.elapsed() < Duration::from_secs(10));
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert_eq!(
                    s.unmarked_commits(),
                    None,
                    "it cannot tell, and does not wait"
                );
                let started = std::time::Instant::now();
                s.give_up_at_stop();
                assert!(s.held.is_none());
                drop(s.db.take());
                assert!(
                    started.elapsed() < Duration::from_secs(2),
                    "the surrender waited {:?} for the capture",
                    started.elapsed()
                );
                assert!(wasmkeep_storage::faults::held(POINT));
                let before = gated.segments("stalled").await;
                wasmkeep_storage::faults::release(POINT);
                gated.open.send_replace(true);
                tokio::time::sleep(Duration::from_millis(500)).await;
                assert_eq!(
                    gated.segments("stalled").await,
                    before,
                    "the stalled capture went up after the hold ended"
                );
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

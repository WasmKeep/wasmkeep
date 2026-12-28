//! One reader and one lister for the bucket (`replica/bucket.rs`), under
//! the rules of each of their callers: a restore's reads and an upload's
//! read-back (`bounded_get`), the lease-free history reads
//! (`history::get`), a restore's listing and the listing that seeds a
//! first generation (`list_with` with an idle limit), a collection pass's
//! (without one), and the history listings (`history::list_objects`,
//! `history::list_objects_bounded`).
//!
//! Each test puts the same fault before both callers' rules and checks
//! what each makes of it: how many requests, how long (the clock is
//! paused, so times are exact), and which error.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt,
};
use wasmkeep_storage::ltx::DbChecksum;

use crate::replica::history::{self, Error};
use crate::replica::{
    OwnInFlight, PAUSE_GATE, READ_ATTEMPTS, READ_IDLE, READ_PAUSE, ReadTime, ReplicaError, Turn,
    bounded_get, get_expected, list_with,
};

const MIB: usize = 1 << 20;

/// What the bucket makes of the next GET.
enum Get {
    /// Refused.
    Fail(object_store::Error),
    /// Never answered.
    Hang,
    /// Answered, with this body in place of the object's.
    Body(Vec<Piece>),
    /// Answered, declaring this size, with the object's own body.
    Declares(u64),
}

/// A step of a scripted body. A body whose steps run out ends there.
#[derive(Clone, Copy)]
enum Piece {
    /// The object's next bytes.
    Bytes(usize),
    /// Bytes the object does not have.
    Extra(usize),
    /// Nothing for this long.
    Wait(Duration),
    /// The connection breaks.
    Break,
    /// The object is gone, the bucket says, its body half sent.
    Gone,
    /// Nothing, ever.
    Hang,
}

/// What the bucket makes of the next create.
enum Put {
    /// Applied, and answered with a broken connection.
    LandsUnanswered,
}

/// What the bucket makes of the next LIST.
enum List {
    /// No key ever comes.
    Hang,
    /// Refused.
    Fail,
    /// This many keys, then nothing.
    HangAfter(usize),
    /// An object outside the prefix first, then the listing.
    Foreign(Box<ObjectMeta>),
}

/// An in-memory bucket whose next GETs and LISTs follow a script; past
/// the script, it answers as the bucket does.
#[derive(Default)]
struct Scripted {
    inner: InMemory,
    gets: Mutex<VecDeque<Get>>,
    puts: Mutex<VecDeque<Put>>,
    lists: Mutex<VecDeque<List>>,
    /// The conditions of each GET received: `If-Match` and the version.
    asked: Mutex<Vec<(Option<String>, Option<String>)>>,
    listed: AtomicU32,
    /// Each page of 1,000 keys of a listing takes this long.
    page: Mutex<Option<Duration>>,
    /// Listings after a key give the first two keys of each page in the wrong order.
    unordered: std::sync::atomic::AtomicBool,
    /// With a node on the bucket: only requests whose key holds this are
    /// scripted and counted (an actor's history, not the node's own
    /// heartbeats and sweeps).
    only: Mutex<Option<&'static str>>,
}

impl Scripted {
    fn new() -> Arc<Self> {
        Arc::default()
    }

    fn store(self: &Arc<Self>) -> Arc<dyn ObjectStore> {
        Arc::clone(self) as Arc<dyn ObjectStore>
    }

    fn next_gets(&self, gets: impl IntoIterator<Item = Get>) {
        self.asked.lock().unwrap().clear();
        *self.gets.lock().unwrap() = gets.into_iter().collect();
    }

    fn next_lists(&self, lists: impl IntoIterator<Item = List>) {
        self.listed.store(0, SeqCst);
        *self.lists.lock().unwrap() = lists.into_iter().collect();
    }

    /// GETs received since the last script.
    fn gets(&self) -> usize {
        self.asked.lock().unwrap().len()
    }

    /// LISTs received since the last script.
    fn lists(&self) -> u32 {
        self.listed.load(SeqCst)
    }

    /// Whether a request for `key` is scripted and counted.
    fn scripted(&self, key: Option<&StorePath>) -> bool {
        let only = *self.only.lock().unwrap();
        only.is_none_or(|only| key.is_some_and(|key| key.as_ref().contains(only)))
    }
}

impl std::fmt::Debug for Scripted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Scripted")
    }
}

impl std::fmt::Display for Scripted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Scripted")
    }
}

fn reset() -> object_store::Error {
    object_store::Error::Generic {
        store: "Scripted",
        source: "connection reset".into(),
    }
}

fn not_found() -> object_store::Error {
    object_store::Error::NotFound {
        path: "gone".into(),
        source: "404".into(),
    }
}

fn denied() -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: "kept".into(),
        source: "403".into(),
    }
}

fn precondition() -> object_store::Error {
    object_store::Error::Precondition {
        path: "changed".into(),
        source: "412".into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for Scripted {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let next = self.puts.lock().unwrap().pop_front();
        let put = self.inner.put_opts(location, payload, opts).await;
        match next {
            None => put,
            Some(Put::LandsUnanswered) => put.and(Err(reset())),
        }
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
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if !self.scripted(Some(location)) {
            return self.inner.get_opts(location, options).await;
        }
        // A HEAD is not a read of the object: answered as the bucket does.
        if options.head {
            return self.inner.get_opts(location, options).await;
        }
        self.asked
            .lock()
            .unwrap()
            .push((options.if_match.clone(), options.version.clone()));
        let next = self.gets.lock().unwrap().pop_front();
        let (pieces, declared) = match next {
            None => return self.inner.get_opts(location, options).await,
            Some(Get::Fail(e)) => return Err(e),
            Some(Get::Hang) => return std::future::pending().await,
            Some(Get::Body(pieces)) => (pieces, None),
            Some(Get::Declares(size)) => (vec![Piece::Bytes(usize::MAX)], Some(size)),
        };
        let got = self.inner.get_opts(location, options).await?;
        let mut meta = got.meta.clone();
        let (range, attributes, extensions) = (
            got.range.clone(),
            got.attributes.clone(),
            got.extensions.clone(),
        );
        let all = got.bytes().await?;
        if let Some(size) = declared {
            meta.size = size;
        }
        let body = stream::unfold(
            (pieces.into_iter(), all, 0usize),
            |(mut pieces, all, at)| async move {
                loop {
                    match pieces.next()? {
                        Piece::Bytes(n) => {
                            let end = at.saturating_add(n).min(all.len());
                            return Some((Ok(all.slice(at..end)), (pieces, all, end)));
                        }
                        Piece::Extra(n) => {
                            return Some((Ok(Bytes::from(vec![0u8; n])), (pieces, all, at)));
                        }
                        Piece::Wait(time) => tokio::time::sleep(time).await,
                        Piece::Break => return Some((Err(reset()), (pieces, all, at))),
                        Piece::Gone => return Some((Err(not_found()), (pieces, all, at))),
                        Piece::Hang => std::future::pending::<()>().await,
                    }
                }
            },
        );
        Ok(GetResult {
            payload: GetResultPayload::Stream(body.boxed()),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if !self.scripted(prefix) {
            return self.inner.list(prefix);
        }
        self.listed.fetch_add(1, SeqCst);
        let page = *self.page.lock().unwrap();
        let next = self.lists.lock().unwrap().pop_front();
        match next {
            None => match page {
                Some(page) => paged(self.inner.list(prefix), page, false),
                None => self.inner.list(prefix),
            },
            Some(List::Hang) => stream::pending().boxed(),
            Some(List::Fail) => stream::once(async { Err(reset()) }).boxed(),
            Some(List::HangAfter(n)) => {
                let listing = self.inner.list(prefix).take(n);
                let listing = match page {
                    Some(page) => paged(listing.boxed(), page, false),
                    None => listing.boxed(),
                };
                listing.chain(stream::pending()).boxed()
            }
            Some(List::Foreign(meta)) => stream::once(async move { Ok(*meta) })
                .chain(self.inner.list(prefix))
                .boxed(),
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let page = *self.page.lock().unwrap();
        let unscripted = self.lists.lock().unwrap().is_empty();
        if let (true, true, Some(page)) = (unscripted, self.scripted(prefix), page) {
            self.listed.fetch_add(1, SeqCst);
            let listing = self.inner.list_with_offset(prefix, offset);
            return paged(listing, page, self.unordered.load(SeqCst));
        }
        let offset = offset.clone();
        let after = move |meta: &object_store::Result<ObjectMeta>| {
            std::future::ready(meta.as_ref().map_or(true, |m| m.location > offset))
        };
        self.list(prefix).filter(after).boxed()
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

/// `listing`, page after page, each asked for once the one before was read.
fn paged(
    listing: BoxStream<'static, object_store::Result<ObjectMeta>>,
    page: Duration,
    unordered: bool,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    let pages = listing.chunks(wasmkeep_cluster::listing::PAGE);
    let answered = pages.then(move |mut keys| async move {
        tokio::time::sleep(page).await;
        if unordered && keys.len() > 1 {
            keys.swap(0, 1);
        }
        stream::iter(keys)
    });
    answered.flatten().boxed()
}

/// A bucket with one object of `len` bytes at the returned location.
async fn one_object(len: usize) -> (Arc<Scripted>, Arc<dyn ObjectStore>, StorePath, Vec<u8>) {
    let scripted = Scripted::new();
    let at = StorePath::from("actors/t/c/a/wal/object");
    let body: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    scripted.inner.put(&at, body.clone().into()).await.unwrap();
    let store = scripted.store();
    (scripted, store, at, body)
}

/// A read under a restore's rules, as a read-back makes it: the object's
/// listed size known, no place under the node's limits to give up.
async fn as_restore(
    store: &Arc<dyn ObjectStore>,
    at: &StorePath,
    listed: u64,
) -> Result<Bytes, ReplicaError> {
    bounded_get(
        store,
        at,
        listed,
        listed,
        Some(listed),
        &ReadTime::new(listed, None),
        None,
    )
    .await
}

/// A read under the history's rules, nothing listed: `cap` bounds it.
async fn as_history(
    store: &Arc<dyn ObjectStore>,
    at: &StorePath,
    cap: u64,
) -> Result<Bytes, Error> {
    history::get(store, at, None, cap).await
}

fn bucket_error<T: std::fmt::Debug>(result: Result<T, ReplicaError>) -> String {
    match result {
        Err(ReplicaError::Bucket(why)) => why,
        other => panic!("not a bucket error: {other:?}"),
    }
}

fn history_bucket_error<T: std::fmt::Debug>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Bucket(why)) => why,
        other => panic!("not a bucket error: {other:?}"),
    }
}

/// With no fault, both read the object whole, in one request; a restore's
/// is unconditional, whatever the listing knew.
#[tokio::test(start_paused = true)]
async fn both_read_an_object_in_one_request() {
    let (scripted, store, at, body) = one_object(3 * MIB).await;
    let size = body.len() as u64;
    let start = tokio::time::Instant::now();
    scripted.next_gets([]);
    assert_eq!(as_restore(&store, &at, size).await.unwrap(), body);
    assert_eq!(*scripted.asked.lock().unwrap(), [(None, None)]);
    scripted.next_gets([]);
    assert_eq!(as_history(&store, &at, size).await.unwrap(), body);
    assert_eq!(*scripted.asked.lock().unwrap(), [(None, None)]);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// The history's read of a listed object is conditional on the listed
/// ETag; a restore's never is (its listing keeps sizes only).
#[tokio::test(start_paused = true)]
async fn only_a_history_read_is_conditional_on_the_listing() {
    let (scripted, store, at, body) = one_object(64).await;
    let listed = history::list_objects(&store, "actors/t/c/a/")
        .await
        .unwrap();
    let meta = &listed["wal/object"];
    assert!(meta.e_tag.is_some());
    scripted.next_gets([]);
    let read = history::get(&store, &at, Some(meta), 1 << 20).await;
    assert_eq!(read.unwrap(), body);
    assert_eq!(
        *scripted.asked.lock().unwrap(),
        [(meta.e_tag.clone(), meta.version.clone())]
    );
    // Replaced since the listing, by other bytes of the same length: the
    // history's read is stale; a restore's read takes what is there.
    store.put(&at, vec![9u8; 64].into()).await.unwrap();
    scripted.next_gets([]);
    let read = history::get(&store, &at, Some(meta), 1 << 20).await;
    assert!(matches!(read, Err(Error::Stale(_))), "{read:?}");
    scripted.next_gets([]);
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), vec![9u8; 64]);
    assert_eq!(*scripted.asked.lock().unwrap(), [(None, None)]);
}

/// An object that is gone ends both reads at once: a bucket error for a
/// restore (its next try lists again), the typed `Missing` the history's
/// callers plan again on.
#[tokio::test(start_paused = true)]
async fn a_missing_object_ends_both_reads_at_once() {
    let (scripted, store, at, _) = one_object(64).await;
    let start = tokio::time::Instant::now();
    scripted.next_gets([Get::Fail(not_found())]);
    let why = bucket_error(as_restore(&store, &at, 64).await);
    assert!(why.contains("gone"), "{why}");
    assert_eq!(scripted.gets(), 1);
    scripted.next_gets([Get::Fail(not_found())]);
    let read = as_history(&store, &at, 64).await;
    assert!(
        matches!(&read, Err(Error::Missing(path)) if *path == at.to_string()),
        "{read:?}"
    );
    assert_eq!(scripted.gets(), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// A failed precondition ends both too: a bucket error for a restore,
/// `Stale` for the history.
#[tokio::test(start_paused = true)]
async fn a_failed_precondition_ends_both_reads_at_once() {
    let (scripted, store, at, _) = one_object(64).await;
    scripted.next_gets([Get::Fail(precondition())]);
    bucket_error(as_restore(&store, &at, 64).await);
    assert_eq!(scripted.gets(), 1);
    scripted.next_gets([Get::Fail(precondition())]);
    let read = as_history(&store, &at, 64).await;
    assert!(matches!(read, Err(Error::Stale(_))), "{read:?}");
    assert_eq!(scripted.gets(), 1);
}

/// A refusal no resend changes (a 403) ends a restore's read at once; the
/// history sends it again, and reads the object if the bucket relents.
#[tokio::test(start_paused = true)]
async fn only_a_restore_stops_at_a_refusal_no_resend_changes() {
    let (scripted, store, at, body) = one_object(64).await;
    let start = tokio::time::Instant::now();
    scripted.next_gets([Get::Fail(denied())]);
    bucket_error(as_restore(&store, &at, 64).await);
    assert_eq!(scripted.gets(), 1);
    scripted.next_gets([Get::Fail(denied())]);
    assert_eq!(as_history(&store, &at, 64).await.unwrap(), body);
    assert_eq!(scripted.gets(), 2);
    scripted.next_gets((0..READ_ATTEMPTS).map(|_| Get::Fail(denied())));
    let why = history_bucket_error(as_history(&store, &at, 64).await);
    assert!(why.starts_with(&format!("{at}: ")), "{why}");
    assert_eq!(scripted.gets(), READ_ATTEMPTS as usize);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// A refusal a resend may get past is sent again by both: a restore
/// pauses first, twice as long each time; the history does not pause.
/// Neither pauses after its last attempt.
#[tokio::test(start_paused = true)]
async fn only_a_restore_pauses_before_it_sends_a_refused_read_again() {
    let (scripted, store, at, body) = one_object(64).await;
    let resets = |n: u32| (0..n).map(|_| Get::Fail(reset()));

    let start = tokio::time::Instant::now();
    scripted.next_gets(resets(1));
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (2, READ_PAUSE));

    let start = tokio::time::Instant::now();
    scripted.next_gets(resets(2));
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (3, READ_PAUSE * 3));

    let start = tokio::time::Instant::now();
    scripted.next_gets(resets(READ_ATTEMPTS));
    let why = bucket_error(as_restore(&store, &at, 64).await);
    assert!(
        why.starts_with(&format!("{at}: ")) && why.ends_with(", 3 times"),
        "{why}"
    );
    assert!(why.contains("connection reset"), "{why}");
    assert_eq!((scripted.gets(), start.elapsed()), (3, READ_PAUSE * 3));

    let start = tokio::time::Instant::now();
    scripted.next_gets(resets(2));
    assert_eq!(as_history(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (3, Duration::ZERO));

    scripted.next_gets(resets(READ_ATTEMPTS));
    let why = history_bucket_error(as_history(&store, &at, 64).await);
    assert!(
        why.starts_with(&format!("{at}: ")) && why.contains("connection reset"),
        "{why}"
    );
    assert_eq!((scripted.gets(), start.elapsed()), (3, Duration::ZERO));
}

/// A body that breaks half-way is a refusal like another: all of the
/// object is read again, after a pause for a restore only.
#[tokio::test(start_paused = true)]
async fn a_body_that_breaks_is_read_again_from_its_start() {
    let (scripted, store, at, body) = one_object(64).await;
    let cut = || Get::Body(vec![Piece::Bytes(32), Piece::Break]);
    let start = tokio::time::Instant::now();
    scripted.next_gets([cut()]);
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (2, READ_PAUSE));
    let start = tokio::time::Instant::now();
    scripted.next_gets([cut()]);
    assert_eq!(as_history(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (2, Duration::ZERO));
}

/// A request the bucket does not answer is given up after the idle
/// limit by both, and sent again without a pause.
#[tokio::test(start_paused = true)]
async fn an_unanswered_read_is_given_up_after_the_idle_limit() {
    let (scripted, store, at, body) = one_object(64).await;
    let hangs = |n: u32| (0..n).map(|_| Get::Hang);

    let start = tokio::time::Instant::now();
    scripted.next_gets(hangs(1));
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (2, READ_IDLE));

    let start = tokio::time::Instant::now();
    scripted.next_gets(hangs(READ_ATTEMPTS));
    let why = bucket_error(as_restore(&store, &at, 64).await);
    assert_eq!(
        why,
        format!("{at}: no answer within {READ_IDLE:?}, 3 times")
    );
    assert_eq!((scripted.gets(), start.elapsed()), (3, READ_IDLE * 3));

    let start = tokio::time::Instant::now();
    scripted.next_gets(hangs(1));
    assert_eq!(as_history(&store, &at, 64).await.unwrap(), body);
    assert_eq!((scripted.gets(), start.elapsed()), (2, READ_IDLE));

    let start = tokio::time::Instant::now();
    scripted.next_gets(hangs(READ_ATTEMPTS));
    let why = history_bucket_error(as_history(&store, &at, 64).await);
    assert_eq!(why, format!("{at}: object headers stalled"));
    assert_eq!((scripted.gets(), start.elapsed()), (3, READ_IDLE * 3));
}

/// A body that goes silent is given up after the idle limit, short of the
/// attempt's whole time (the idle limit and a second per megabyte).
#[tokio::test(start_paused = true)]
async fn a_silent_body_is_given_up_after_the_idle_limit() {
    let (scripted, store, at, _) = one_object(2 * MIB).await;
    let size = 2 * MIB as u64;
    let stalls = || (0..READ_ATTEMPTS).map(|_| Get::Body(vec![Piece::Bytes(MIB), Piece::Hang]));

    let start = tokio::time::Instant::now();
    scripted.next_gets(stalls());
    let why = bucket_error(as_restore(&store, &at, size).await);
    assert_eq!(
        why,
        format!("{at}: body stalled after {MIB} of {size} bytes, 3 times")
    );
    assert_eq!((scripted.gets(), start.elapsed()), (3, READ_IDLE * 3));

    let start = tokio::time::Instant::now();
    scripted.next_gets(stalls());
    let why = history_bucket_error(as_history(&store, &at, size).await);
    assert_eq!(why, format!("{at}: object body stalled"));
    assert_eq!((scripted.gets(), start.elapsed()), (3, READ_IDLE * 3));
}

/// A body that keeps coming, but too slowly, is given up at the attempt's
/// whole time: the idle limit and a second per started megabyte, of the
/// bytes read alongside for a restore, of the listed size (or the cap,
/// with nothing listed) for the history.
#[tokio::test(start_paused = true)]
async fn a_slow_body_is_given_up_at_the_attempts_whole_time() {
    let (scripted, store, at, _) = one_object(2 * MIB).await;
    let size = 2 * MIB as u64;
    let whole = READ_IDLE + Duration::from_secs(2);
    let drip = || {
        (0..READ_ATTEMPTS).map(|_| {
            let mut pieces = Vec::new();
            for _ in 0..8 {
                pieces.push(Piece::Bytes(1));
                pieces.push(Piece::Wait(Duration::from_secs(4)));
            }
            Get::Body(pieces)
        })
    };

    let start = tokio::time::Instant::now();
    scripted.next_gets(drip());
    let why = bucket_error(as_restore(&store, &at, size).await);
    assert_eq!(
        why,
        format!("{at}: read too slowly (2 of {size} bytes in {whole:?}), 3 times")
    );
    assert_eq!((scripted.gets(), start.elapsed()), (3, whole * 3));

    let start = tokio::time::Instant::now();
    scripted.next_gets(drip());
    let why = history_bucket_error(as_history(&store, &at, size).await);
    assert_eq!(why, format!("{at}: object read deadline exceeded"));
    assert_eq!((scripted.gets(), start.elapsed()), (3, whole * 3));

    // With nothing listed, the history's whole time counts the cap.
    let start = tokio::time::Instant::now();
    scripted.next_gets(drip());
    let read = as_history(&store, &at, 8 * size).await;
    assert!(matches!(read, Err(Error::Bucket(_))), "{read:?}");
    assert_eq!(
        start.elapsed(),
        (READ_IDLE + Duration::from_secs(16)) * 3,
        "the cap, not the object, with nothing listed"
    );
}

/// Where the idle limit and the attempt's whole time end together (an
/// empty object), each keeps its own word for it.
#[tokio::test(start_paused = true)]
async fn the_two_limits_ending_together_keep_each_callers_wording() {
    let (scripted, store, at, _) = one_object(0).await;
    let stalls = || (0..READ_ATTEMPTS).map(|_| Get::Body(vec![Piece::Hang]));
    scripted.next_gets(stalls());
    let why = bucket_error(as_restore(&store, &at, 0).await);
    assert_eq!(
        why,
        format!("{at}: read too slowly (0 of 0 bytes in {READ_IDLE:?}), 3 times")
    );
    scripted.next_gets(stalls());
    let why = history_bucket_error(as_history(&store, &at, 0).await);
    assert_eq!(why, format!("{at}: object body stalled"));
}

/// An object of another size than the listing said, or larger than the
/// caller allows, is refused before its body is read, and not sent again.
#[tokio::test(start_paused = true)]
async fn sizes_are_checked_before_the_body_is_read() {
    let (scripted, store, at, _) = one_object(64).await;
    let unread = || Get::Body(vec![Piece::Hang]);

    scripted.next_gets([unread()]);
    let read = as_restore(&store, &at, 63).await;
    assert!(
        matches!(&read, Err(ReplicaError::Restore(why)) if why.ends_with("64 bytes, where the listing said 63")),
        "{read:?}"
    );
    assert_eq!(scripted.gets(), 1);

    scripted.next_gets([unread()]);
    let time = ReadTime::new(64, None);
    let read = bounded_get(&store, &at, 63, 60, None, &time, None).await;
    assert!(
        matches!(&read, Err(ReplicaError::Restore(why)) if why.contains("more than a database under the 60-byte cap can need")),
        "{read:?}"
    );
    assert_eq!(scripted.gets(), 1);

    scripted.next_gets([unread()]);
    let read = as_history(&store, &at, 63).await;
    assert!(
        matches!(&read, Err(Error::Corrupt(why)) if why.ends_with("object exceeds 63 byte cap")),
        "{read:?}"
    );
    assert_eq!(scripted.gets(), 1);

    // Listed with another size: stale for the history.
    let listed = history::list_objects(&store, "actors/t/c/a/")
        .await
        .unwrap();
    let mut meta = listed["wal/object"].clone();
    meta.e_tag = None;
    meta.size = 63;
    scripted.next_gets([unread()]);
    let read = history::get(&store, &at, Some(&meta), 1 << 20).await;
    assert!(matches!(read, Err(Error::Stale(_))), "{read:?}");
    assert_eq!(scripted.gets(), 1);
}

/// No more of a body is read once it passes the size its answer
/// declared. The history refuses the object; a restore's read is sent
/// again; a read-back takes it for other bytes.
#[tokio::test(start_paused = true)]
async fn a_body_longer_than_it_declared_is_refused() {
    let (scripted, store, at, body) = one_object(64).await;
    let long = || Get::Body(vec![Piece::Bytes(64), Piece::Extra(1), Piece::Hang]);

    scripted.next_gets([long()]);
    let read = as_history(&store, &at, 64).await;
    assert!(
        matches!(&read, Err(Error::Corrupt(why)) if why.ends_with("body exceeds declared size")),
        "{read:?}"
    );
    assert_eq!(scripted.gets(), 1);

    // A restore's read gives the attempt up and sends it again at once:
    // a broken transfer, not a history that cannot be restored.
    let start = tokio::time::Instant::now();
    scripted.next_gets([long()]);
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), body);
    assert_eq!(scripted.gets(), 2);
    scripted.next_gets((0..READ_ATTEMPTS).map(|_| long()));
    let why = bucket_error(as_restore(&store, &at, 64).await);
    assert_eq!(
        why,
        format!("{at}: a body longer than the 64 bytes it declared, 3 times")
    );
    assert_eq!((scripted.gets(), start.elapsed()), (3, Duration::ZERO));

    // A read-back expects the bytes its upload sent: more are other
    // bytes, however often they are read.
    scripted.next_gets([long()]);
    let read = get_expected(&store, &at, 64).await;
    assert!(
        matches!(&read, Err(ReplicaError::Restore(why)) if why.ends_with("a body longer than the 64 bytes it declared")),
        "{read:?}"
    );
    assert_eq!(scripted.gets(), 1);
}

/// A refusal no resend changes that comes while the body is read (the
/// object collected half-way) ends a restore's read as one before the
/// body does; the history sends the read again.
#[tokio::test(start_paused = true)]
async fn a_refusal_in_the_body_ends_only_a_restores_read() {
    let (scripted, store, at, body) = one_object(64).await;
    let gone = || Get::Body(vec![Piece::Bytes(32), Piece::Gone]);
    let start = tokio::time::Instant::now();

    scripted.next_gets([gone()]);
    let why = bucket_error(as_restore(&store, &at, 64).await);
    assert!(why.contains("gone"), "{why}");
    assert_eq!(scripted.gets(), 1);

    scripted.next_gets([gone()]);
    assert_eq!(as_history(&store, &at, 64).await.unwrap(), body);
    assert_eq!(scripted.gets(), 2);
    scripted.next_gets((0..READ_ATTEMPTS).map(|_| gone()));
    let read = as_history(&store, &at, 64).await;
    assert!(matches!(read, Err(Error::Bucket(_))), "{read:?}");
    assert_eq!((scripted.gets(), start.elapsed()), (3, Duration::ZERO));
}

/// A restore's read keeps its place under the node's limits through an
/// attempt given up without a pause (a body that ends short, here): only
/// the pause before a refused read is sent again gives it up.
#[tokio::test(start_paused = true)]
async fn a_read_sent_again_without_a_pause_keeps_its_place() {
    let (scripted, store, at, body) = one_object(64).await;
    for (fault, pauses) in [
        (Get::Body(vec![Piece::Bytes(40)]), false),
        (Get::Fail(reset()), true),
    ] {
        let own = OwnInFlight::default();
        let (has, mut has_turn) = tokio::sync::watch::channel(false);
        let mut turn = Turn::new(64, Arc::clone(&own), has, Arc::from("t/default"));
        turn.take().await.unwrap();
        assert!(*has_turn.borrow_and_update());
        let start = tokio::time::Instant::now();
        scripted.next_gets([fault]);
        let time = ReadTime::new(64, Some(own));
        let read = bounded_get(&store, &at, 64, 64, Some(64), &time, Some(&mut turn)).await;
        assert_eq!(read.unwrap(), body);
        assert_eq!(scripted.gets(), 2);
        // Its place is given up and taken again only around a pause.
        assert_eq!(has_turn.has_changed().unwrap(), pauses);
        let paused = if pauses { READ_PAUSE } else { Duration::ZERO };
        assert_eq!(start.elapsed(), paused);
    }
}

/// A replica on `scripted`, its next segment upload landing unanswered:
/// the resend is refused as existing, and the upload reads back what is
/// there (`UploadTarget::read_back`).
async fn read_back_replica(
    dir: &std::path::Path,
    scripted: &Arc<Scripted>,
) -> crate::replica::Replica {
    let mut r = super::replica(dir).await;
    r.store = scripted.store();
    r.upload_idle = Duration::from_millis(200);
    *scripted.puts.lock().unwrap() = [Put::LandsUnanswered].into();
    r
}

/// A read-back whose body ends short of its declared size is not other
/// bytes at the key: it is read again, and the upload that landed is
/// acknowledged once its bytes come back whole.
#[tokio::test]
async fn a_read_back_cut_short_is_read_again_and_the_upload_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let scripted = Scripted::new();
    let mut r = read_back_replica(dir.path(), &scripted).await;
    scripted.next_gets([Get::Body(vec![Piece::Bytes(8)])]);
    let shipped = tokio::time::timeout(
        Duration::from_secs(25),
        r.ship(&super::changes(DbChecksum::from_value(7))),
    )
    .await
    .expect("the upload waited past the event's limit");
    assert!(shipped.is_ok(), "{shipped:?}");
    assert_eq!(r.head.txid, 2);
    assert!(r.failed().is_none());
    assert_eq!(scripted.gets(), 2, "the short body, then the whole one");
    assert_eq!(list_with(&r.store, &r.prefix, None).await.unwrap().len(), 1);
}

/// A read-back whose body goes past its declared size is other bytes at
/// the key: a conflict, at the first read.
#[tokio::test]
async fn a_read_back_longer_than_declared_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let scripted = Scripted::new();
    let mut r = read_back_replica(dir.path(), &scripted).await;
    scripted.next_gets([Get::Body(vec![Piece::Bytes(usize::MAX), Piece::Extra(1)])]);
    let shipped = tokio::time::timeout(
        Duration::from_secs(25),
        r.ship(&super::changes(DbChecksum::from_value(7))),
    )
    .await
    .expect("the upload waited past the event's limit");
    assert!(matches!(shipped, Err(ReplicaError::Exists)), "{shipped:?}");
    assert!(r.failed().is_some());
    assert_eq!(scripted.gets(), 1);
}

/// A body that ends short of the size its answer declared is a failed
/// attempt for both, sent again without a pause.
#[tokio::test(start_paused = true)]
async fn a_body_shorter_than_it_declared_is_read_again() {
    let (scripted, store, at, body) = one_object(64).await;
    let short = |n: u32| (0..n).map(|_| Get::Body(vec![Piece::Bytes(40)]));
    let start = tokio::time::Instant::now();

    scripted.next_gets(short(1));
    assert_eq!(as_history(&store, &at, 64).await.unwrap(), body);
    assert_eq!(scripted.gets(), 2);
    scripted.next_gets(short(READ_ATTEMPTS));
    let why = history_bucket_error(as_history(&store, &at, 64).await);
    assert_eq!(why, format!("{at}: {at}: truncated object body"));

    scripted.next_gets(short(1));
    assert_eq!(as_restore(&store, &at, 64).await.unwrap(), body);
    assert_eq!(scripted.gets(), 2);
    scripted.next_gets(short(READ_ATTEMPTS));
    let why = bucket_error(as_restore(&store, &at, 64).await);
    assert_eq!(
        why,
        format!("{at}: body ended after 40 of 64 bytes, 3 times")
    );
    assert_eq!(start.elapsed(), Duration::ZERO);

    // An answer that declares less than the listing said is still
    // refused by its size, before its body.
    scripted.next_gets([Get::Declares(40)]);
    let read = as_restore(&store, &at, 64).await;
    assert!(matches!(read, Err(ReplicaError::Restore(_))), "{read:?}");
}

/// A bucket with three keys under a prefix that needs escaping, and one
/// under another prefix.
async fn listed_bucket() -> (Arc<Scripted>, Arc<dyn ObjectStore>, &'static str) {
    let scripted = Scripted::new();
    let prefix = "actors/t/c/a%2Fb/";
    for key in ["wal/1", "wal/2", "snapshots/1"] {
        let at = StorePath::from(format!("{prefix}{key}"));
        scripted.inner.put(&at, vec![1u8; 3].into()).await.unwrap();
    }
    let other = StorePath::from("actors/t/c/other/wal/1");
    scripted
        .inner
        .put(&other, vec![1u8; 3].into())
        .await
        .unwrap();
    let store = scripted.store();
    (scripted, store, prefix)
}

fn sorted(mut keys: Vec<String>) -> Vec<String> {
    keys.sort();
    keys
}

const KEYS: [&str; 3] = ["snapshots/1", "wal/1", "wal/2"];

/// Every caller's listing gives the keys under the prefix, relative to
/// it, compared in the store's encoding; the history's keeps each
/// object's listed identity.
#[tokio::test(start_paused = true)]
async fn every_listing_gives_the_keys_under_the_prefix() {
    let (scripted, store, prefix) = listed_bucket().await;
    scripted.next_lists([]);
    assert_eq!(sorted(list_with(&store, prefix, None).await.unwrap()), KEYS);
    let idle = Some(READ_IDLE);
    assert_eq!(sorted(list_with(&store, prefix, idle).await.unwrap()), KEYS);
    let objects = history::list_objects(&store, prefix).await.unwrap();
    assert_eq!(objects.keys().collect::<Vec<_>>(), KEYS);
    for (key, meta) in &objects {
        assert_eq!(meta.location, StorePath::from(format!("{prefix}{key}")));
        assert!(meta.e_tag.is_some() && meta.size == 3);
    }
    let bounded = history::list_objects_bounded(&store, prefix, 3).await;
    assert_eq!(bounded.unwrap().len(), 3);
    assert_eq!(scripted.lists(), 4, "one request each");
    // The history lists a whole bucket with an empty prefix; a restore's
    // and a collection pass's lister, nothing.
    assert!(list_with(&store, "", None).await.unwrap().is_empty());
    assert!(list_with(&store, "/", idle).await.unwrap().is_empty());
    let all = history::list_objects(&store, "").await.unwrap();
    assert_eq!(all.len(), 4);
    assert!(all.contains_key("actors/t/c/other/wal/1"));
}

/// A listing with an idle limit that goes silent is given up and made
/// again, from its start, up to three times: nothing of a listing given
/// up is kept.
#[tokio::test(start_paused = true)]
async fn a_silent_listing_is_made_again_from_its_start() {
    let (scripted, store, prefix) = listed_bucket().await;
    let idle = Some(READ_IDLE);

    let start = tokio::time::Instant::now();
    scripted.next_lists([List::Hang, List::HangAfter(2)]);
    assert_eq!(sorted(list_with(&store, prefix, idle).await.unwrap()), KEYS);
    assert_eq!((scripted.lists(), start.elapsed()), (3, READ_IDLE * 2));

    let start = tokio::time::Instant::now();
    scripted.next_lists([List::Hang, List::HangAfter(2)]);
    let objects = history::list_objects(&store, prefix).await.unwrap();
    assert_eq!(objects.keys().collect::<Vec<_>>(), KEYS);
    assert_eq!((scripted.lists(), start.elapsed()), (3, READ_IDLE * 2));

    let start = tokio::time::Instant::now();
    scripted.next_lists((0..READ_ATTEMPTS).map(|_| List::Hang));
    let why = bucket_error(list_with(&store, prefix, idle).await);
    assert_eq!(
        why,
        format!("{prefix}: the listing stalled ({READ_IDLE:?} without a key), 3 times")
    );
    assert_eq!((scripted.lists(), start.elapsed()), (3, READ_IDLE * 3));

    let start = tokio::time::Instant::now();
    scripted.next_lists((0..READ_ATTEMPTS).map(|_| List::Hang));
    let why = history_bucket_error(history::list_objects(&store, prefix).await);
    assert_eq!(why, "history listing kept stalling");
    assert_eq!((scripted.lists(), start.elapsed()), (3, READ_IDLE * 3));
}

/// An hour of an actor that writes much: 10,000 objects, its snapshots first.
async fn long_history() -> (Arc<Scripted>, Arc<dyn ObjectStore>, &'static str) {
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};
    let scripted = Scripted::new();
    let prefix = "actors/t/c/a%2Fb/";
    let id = |txid| SegmentId {
        generation: 1,
        txid,
    };
    let segments = (101..=9_946).map(|txid| {
        segment_key(&Segment {
            id: id(txid),
            parent_generation: 1,
        })
    });
    let snapshots = (1..=154).map(|n| snapshot_key(id(100 + n * 64 - 64)));
    for key in segments.chain(snapshots) {
        let at = StorePath::from(format!("{prefix}{key}"));
        scripted.inner.put(&at, "x".into()).await.unwrap();
    }
    let store = scripted.store();
    (scripted, store, prefix)
}

/// The listing of a long history for a restore is the serial one, key by key, in the
/// time of two pages, not of ten; and many at once take no longer than one after the
/// other's pages.
#[tokio::test(start_paused = true)]
async fn a_long_history_is_listed_side_by_side() {
    use crate::replica::restore::{list_listed, list_to_restore};
    const PAGE: Duration = Duration::from_millis(300);
    let (scripted, store, prefix) = long_history().await;
    *scripted.page.lock().unwrap() = Some(PAGE);
    let start = tokio::time::Instant::now();
    let serial = list_listed(&store, prefix, Some(READ_IDLE)).await.unwrap();
    assert_eq!((serial.len(), start.elapsed()), (10_000, PAGE * 10));

    let start = tokio::time::Instant::now();
    scripted.next_lists([]);
    let listed = list_to_restore(&store, prefix).await.unwrap();
    assert!(listed == serial, "another listing");
    assert_eq!(start.elapsed(), PAGE * 2);
    assert_eq!(scripted.lists(), 11, "one more page than serially");

    let start = tokio::time::Instant::now();
    let many = (0..100).map(|_| list_to_restore(&store, prefix));
    for listed in futures_util::future::join_all(many).await {
        assert!(listed.unwrap() == serial);
    }
    let took = start.elapsed();
    assert!(took <= PAGE * 11, "{took:?}");

    // A range ends at the first key past its end: in a bucket that does not list in
    // order that would lose some, so all is listed again, page after page.
    scripted.unordered.store(true, SeqCst);
    let listed = list_to_restore(&store, prefix).await.unwrap();
    assert!(listed == serial, "{} of {}", listed.len(), serial.len());
}

/// Near the bucket, where a page takes no time worth saving, the listing goes on page
/// after page: ranges would only ask a small store for more at once.
#[tokio::test(start_paused = true)]
async fn a_long_history_near_by_is_listed_page_after_page() {
    use crate::replica::restore::list_to_restore;
    let (scripted, store, prefix) = long_history().await;
    for (page, lists, pages) in [(99, 1, 10), (100, 11, 2)] {
        let page = Duration::from_millis(page);
        *scripted.page.lock().unwrap() = Some(page);
        scripted.next_lists([]);
        let start = tokio::time::Instant::now();
        let listed = list_to_restore(&store, prefix).await.unwrap();
        assert_eq!(listed.len(), 10_000);
        assert_eq!((scripted.lists(), start.elapsed()), (lists, page * pages));
    }
}

/// The parts are an attempt. If one of them goes silent or is refused, as by a bucket that
/// cannot answer so many requests at once, all is listed page after page, once: a restore
/// waits for one silence more than it would have without them, and never fails by them.
#[tokio::test(start_paused = true)]
async fn parts_that_a_bucket_does_not_answer_cost_one_silence() {
    use crate::replica::restore::{list_listed, list_to_restore};
    const PAGE: Duration = Duration::from_millis(300);
    let (scripted, store, prefix) = long_history().await;
    let serial = list_listed(&store, prefix, None).await.unwrap();
    *scripted.page.lock().unwrap() = Some(PAGE);
    let all_silent = || (0..10).map(|_| List::Hang).collect::<Vec<_>>();
    for (parts, waited) in [
        (all_silent(), READ_IDLE),
        (vec![List::Hang], READ_IDLE),
        (vec![List::Fail], Duration::ZERO),
    ] {
        // Long after the one before: what is remembered of it is over.
        tokio::time::sleep(Duration::from_secs(3_600)).await;
        let start = tokio::time::Instant::now();
        // The first page, then what becomes of the parts.
        scripted.next_lists(std::iter::once(List::HangAfter(1_000)).chain(parts));
        let listed = list_to_restore(&store, prefix).await.unwrap();
        assert!(listed == serial);
        assert_eq!(start.elapsed(), PAGE + waited + PAGE * 10);
        // The first page, the parts, one listing. A refusal ends the attempt at once.
        let parts = if waited.is_zero() { 1 } else { 10 };
        assert_eq!(scripted.lists(), 1 + parts + 1);
    }
    tokio::time::sleep(Duration::from_secs(3_600)).await;
    // The listing page after page then has its own tries, and says how it ends.
    scripted.next_lists(
        [List::HangAfter(1_000)]
            .into_iter()
            .chain(all_silent())
            .chain([List::Fail]),
    );
    let why = bucket_error(list_to_restore(&store, prefix).await);
    assert!(why.contains("connection reset"), "{why}");
}

/// A bucket that did not answer parts is asked for none for a while: a hundred actors of a
/// dead node do not each wait for it. Then it is tried again.
#[tokio::test(start_paused = true)]
async fn a_bucket_that_did_not_answer_parts_is_remembered() {
    use crate::replica::restore::list_to_restore;
    const PAGE: Duration = Duration::from_millis(300);
    let (scripted, store, prefix) = long_history().await;
    *scripted.page.lock().unwrap() = Some(PAGE);
    scripted.next_lists(
        [List::HangAfter(1_000)]
            .into_iter()
            .chain((0..10).map(|_| List::Hang)),
    );
    assert_eq!(list_to_restore(&store, prefix).await.unwrap().len(), 10_000);
    for (later, lists, pages) in [(0, 1, 10), (240, 1, 10), (120, 11, 2)] {
        tokio::time::sleep(Duration::from_secs(later)).await;
        let start = tokio::time::Instant::now();
        scripted.next_lists([]);
        assert_eq!(list_to_restore(&store, prefix).await.unwrap().len(), 10_000);
        assert_eq!(
            (scripted.lists(), start.elapsed()),
            (lists, PAGE * pages),
            "{later}"
        );
    }
}

/// What is read before it is known who takes the actor is found in two requests,
/// however long the history.
#[tokio::test(start_paused = true)]
async fn the_likely_part_of_a_long_history_is_listed_in_two_requests() {
    use crate::replica::restore::{list_likely, list_listed};
    use wasmkeep_cluster::replication::{Listing, plan_restore};
    let (scripted, store, prefix) = long_history().await;
    let plan = |listed: &[(String, ObjectMeta)]| {
        plan_restore(&Listing::from_keys(listed.iter().map(|(k, _)| k.as_str()))).unwrap()
    };
    let whole = plan(&list_listed(&store, prefix, None).await.unwrap());
    const PAGE: Duration = Duration::from_millis(300);
    *scripted.page.lock().unwrap() = Some(PAGE);
    scripted.next_lists([]);
    let start = tokio::time::Instant::now();
    let likely = list_likely(&store, prefix, 4_096).await.unwrap();
    assert_eq!(plan(&likely), whole);
    assert_eq!((scripted.lists(), start.elapsed()), (2, PAGE * 2));
    assert!(likely.len() < 300, "{}", likely.len());
    assert!(list_likely(&store, prefix, 100).await.is_err());
}

/// A listing without an idle limit (a collection pass's) waits as long as
/// the bucket takes.
#[tokio::test(start_paused = true)]
async fn a_listing_without_an_idle_limit_waits() {
    let (scripted, store, prefix) = listed_bucket().await;
    scripted.next_lists([List::Hang]);
    let waited = tokio::time::timeout(READ_IDLE * 100, list_with(&store, prefix, None)).await;
    assert!(waited.is_err(), "{waited:?}");
    assert_eq!(scripted.lists(), 1);
}

/// A listing the bucket refuses ends at once for every caller: it is not
/// made again.
#[tokio::test(start_paused = true)]
async fn a_refused_listing_is_not_made_again() {
    let (scripted, store, prefix) = listed_bucket().await;
    let start = tokio::time::Instant::now();
    for idle in [None, Some(READ_IDLE)] {
        scripted.next_lists([List::Fail]);
        let why = bucket_error(list_with(&store, prefix, idle).await);
        assert!(why.contains("connection reset"), "{why}");
        assert_eq!(scripted.lists(), 1);
    }
    scripted.next_lists([List::Fail]);
    let why = history_bucket_error(history::list_objects(&store, prefix).await);
    assert!(why.contains("connection reset"), "{why}");
    assert_eq!(scripted.lists(), 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// A bounded listing refuses more objects than its bound instead of
/// returning a part, and counts every object the bucket lists, before
/// the prefix is compared. No listing returns an object outside its
/// prefix.
#[tokio::test(start_paused = true)]
async fn a_bounded_listing_counts_what_the_bucket_lists() {
    let (scripted, store, prefix) = listed_bucket().await;
    let read = history::list_objects_bounded(&store, prefix, 2).await;
    assert_eq!(history_bucket_error(read), "listing exceeds 2 object limit");

    // An object the bucket lists though it is not under the prefix.
    let mut elsewhere = history::list_objects(&store, prefix).await.unwrap()["wal/1"].clone();
    elsewhere.location = StorePath::from("elsewhere/wal/9");
    let foreign = || List::Foreign(Box::new(elsewhere.clone()));
    scripted.next_lists([foreign()]);
    assert_eq!(sorted(list_with(&store, prefix, None).await.unwrap()), KEYS);
    scripted.next_lists([foreign()]);
    let objects = history::list_objects(&store, prefix).await.unwrap();
    assert_eq!(objects.keys().collect::<Vec<_>>(), KEYS);
    scripted.next_lists([foreign()]);
    let read = history::list_objects_bounded(&store, prefix, 3).await;
    assert_eq!(history_bucket_error(read), "listing exceeds 3 object limit");
}

/// Node `a` on `store`, with 100 ms heartbeats.
fn node(store: &Arc<dyn ObjectStore>) -> Arc<crate::cluster::Cluster> {
    use wasmkeep_cluster::lease::LeaseConfig;
    let mut config = crate::cluster::ClusterConfig::over_one_client(
        "a",
        "http://a-one-reader",
        Arc::clone(store),
    );
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "t", "default");
    crate::cluster::Cluster::new(&config, &root).unwrap()
}

/// The listing that seeds an actor's first generation
/// (`highest_generation_in_bucket`) is a restore's: given up when the
/// bucket is silent for the idle limit, made again, and refused after
/// three such attempts.
#[tokio::test(start_paused = true)]
async fn the_listing_that_seeds_a_first_generation_is_made_again_when_silent() {
    use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
    let scripted = Scripted::new();
    *scripted.only.lock().unwrap() = Some("/actors/c/x");
    let store = scripted.store();
    let node = node(&store);
    let x = wasmkeep_runtime::ActorAddress::new("t", "c", "x").unwrap();
    let prefix = node.history_key(&x);
    let id = SegmentId {
        generation: 7,
        txid: 3,
    };
    let at = StorePath::from(format!("{prefix}/{}", snapshot_key(id)));
    store.put(&at, vec![0u8; 8].into()).await.unwrap();

    let start = tokio::time::Instant::now();
    scripted.next_lists([List::Hang]);
    let highest = crate::replica::highest_generation_in_bucket(&node, &x).await;
    assert_eq!(highest.unwrap(), 7);
    assert_eq!((scripted.lists(), start.elapsed()), (2, READ_IDLE));

    scripted.next_lists((0..READ_ATTEMPTS).map(|_| List::Hang));
    let why = bucket_error(crate::replica::highest_generation_in_bucket(&node, &x).await);
    assert!(why.contains("the listing stalled"), "{why}");
    assert_eq!(scripted.lists(), 3);
}

/// A whole restore through the one lister and the one reader, on a real
/// hold: its listing goes silent once, one of its reads is refused once
/// and one's body ends short once. It lists again, reads both objects
/// again, and verifies the same head as the replica that wrote them.
// Keep the real lease renewing while synchronous SQLite setup runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_gets_past_a_silent_listing_a_refused_read_and_a_short_body() {
    use crate::cluster::LeaseHold;
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_storage::{Storage, StorageConfig};
    let scripted = Scripted::new();
    *scripted.only.lock().unwrap() = Some("/actors/c/x");
    let store = scripted.store();
    let node = node(&store);
    node.identity().await.unwrap();
    let started = std::time::Instant::now();
    while !node.node_lease_valid() {
        assert!(started.elapsed() < Duration::from_secs(3), "never valid");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let x = wasmkeep_runtime::ActorAddress::new("t", "c", "x").unwrap();
    let storage_in = |dir: &std::path::Path| {
        let root = wasmkeep_cluster::state_root::StateRoot::new("", "t", "default");
        Storage::new(StorageConfig::new(dir), crate::state_dir(&root))
    };
    let first = tempfile::tempdir().unwrap();
    let storage = storage_in(first.path());
    let hold = LeaseHold::acquire(&node, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let path = storage.db_path("c", "x");
    let mut replica = Replica::restore(&node, &x, hold.view(), generation, path, 1 << 30)
        .await
        .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    assert!(
        replica
            .ship_snapshot(&all, SnapshotKind::First)
            .await
            .unwrap()
    );
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let changes = db.take_changes().unwrap().unwrap();
    replica.ship(&changes).await.unwrap();
    let head = replica.verified_head();
    drop((db, replica));

    // Into an empty directory: the snapshot and the segment are read.
    let second = tempfile::tempdir().unwrap();
    let path = storage_in(second.path()).db_path("c", "x");
    scripted.next_lists([List::Hang]);
    scripted.next_gets([Get::Fail(reset()), Get::Body(vec![Piece::Bytes(8)])]);
    let restored = Replica::restore(&node, &x, hold.view(), generation, path, 1 << 30)
        .await
        .unwrap();
    assert_eq!(restored.verified_head(), head);
    assert_eq!(scripted.lists(), 2, "listed again after the silent one");
    let asked = scripted.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 4, "two objects, each read twice");
    assert!(
        asked.iter().all(|conditions| *conditions == (None, None)),
        "a restore's reads are unconditional: {asked:?}"
    );
}

/// A restore cancelled by its caller (a wall, a lease cut, a dropped
/// request) gives back every place it took under the node's limits on
/// reads, and its reads stop: cancelled while a read waits for a slot,
/// while a read hangs, while a refused read pauses before its resend, and
/// while the discovery of a recorded head pauses before listing again.
/// Each time the restore runs for real (the node's own hold, listing,
/// planner and reads) and is dropped at that point.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_restore_gives_back_its_places_and_its_reads_stop() {
    use crate::cluster::{LeaseHold, LeaseReturn};
    use crate::replica::{
        RESTORE_BYTE_SHARES, RESTORE_READ_BYTES, RESTORE_READ_IN_FLIGHT, RESTORE_READ_MIB,
        RESTORE_READ_SLOTS, RESTORE_READS, RESTORE_SLOT_SHARES, Replica, SnapshotKind,
    };
    use wasmkeep_cluster::app_format;
    use wasmkeep_storage::{Storage, StorageConfig};
    let scripted = Scripted::new();
    *scripted.only.lock().unwrap() = Some("/actors/c/x");
    let store = scripted.store();
    // Releases record their head (ADR 0035): a later hold has a floor.
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let node = node(&store);
    node.identity().await.unwrap();
    let started = std::time::Instant::now();
    while !node.node_lease_valid() {
        assert!(started.elapsed() < Duration::from_secs(3), "never valid");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let app = node.serves().to_owned();
    // The app's shares count its reads: a read waiting for a slot holds
    // its share already.
    let _shares = (
        RESTORE_SLOT_SHARES.join(&app),
        RESTORE_BYTE_SHARES.join(&app),
    );
    let x = wasmkeep_runtime::ActorAddress::new("t", "c", "x").unwrap();
    let storage_in = |dir: &std::path::Path| {
        let root = wasmkeep_cluster::state_root::StateRoot::new("", "t", "default");
        Storage::new(StorageConfig::new(dir), crate::state_dir(&root))
    };
    // A snapshot and a segment, released: the record requires that head.
    let first = tempfile::tempdir().unwrap();
    let storage = storage_in(first.path());
    let hold = LeaseHold::acquire(&node, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let mut replica = Replica::restore(
        &node,
        &x,
        hold.view(),
        generation,
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    assert!(
        replica
            .ship_snapshot(&all, SnapshotKind::First)
            .await
            .unwrap()
    );
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    let hold = LeaseHold::acquire(&node, &x).await.unwrap();
    assert!(hold.view().inherited().is_some(), "the record's floor");
    let generation = hold.generation().unwrap();

    let free = || {
        (
            RESTORE_READ_SLOTS.available_permits(),
            RESTORE_READ_BYTES.available_permits(),
            *RESTORE_READ_IN_FLIGHT.lock().unwrap(),
            RESTORE_SLOT_SHARES.used(&app),
            RESTORE_BYTE_SHARES.used(&app),
        )
    };
    let all_free = (RESTORE_READS, RESTORE_READ_MIB as usize, 0, 0, 0);
    assert_eq!(free(), all_free);
    let until = async |what: &str, cond: &dyn Fn() -> bool| {
        let started = std::time::Instant::now();
        while !cond() {
            assert!(started.elapsed() < Duration::from_secs(5), "never {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    // Every place back soon after the cancel, and no read after it.
    let after_cancel = async |stage: &str| {
        let started = std::time::Instant::now();
        while free() != all_free {
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "{stage}: places kept after the cancel: {:?}",
                free()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (gets, lists) = (scripted.gets(), scripted.lists());
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(
            (scripted.gets(), scripted.lists()),
            (gets, lists),
            "{stage}: the bucket was asked after the cancel"
        );
        assert_eq!(free(), all_free, "{stage}: a place taken after the cancel");
    };
    let restore = |dir: &tempfile::TempDir| {
        let (node, x, view) = (Arc::clone(&node), x.clone(), hold.view());
        let path = storage_in(dir.path()).db_path("c", "x");
        tokio::spawn(async move {
            Replica::restore(&node, &x, view, generation, path, 1 << 30)
                .await
                .map(|_| ())
        })
    };

    // 1. A read waiting for a slot: every slot is taken elsewhere.
    let dir = tempfile::tempdir().unwrap();
    let taken = RESTORE_READ_SLOTS
        .acquire_many(u32::try_from(RESTORE_READS).unwrap())
        .await
        .unwrap();
    scripted.next_gets([]);
    let task = restore(&dir);
    until("waiting for a slot", &|| RESTORE_SLOT_SHARES.used(&app) > 0).await;
    assert_eq!(scripted.gets(), 0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // The slots come back; a read left queued would now take one.
    drop(taken);
    after_cancel("waiting for a slot").await;

    // 2. A read the bucket leaves hanging (its idle limit is 5 s).
    let dir = tempfile::tempdir().unwrap();
    scripted.next_gets([Get::Hang, Get::Hang]);
    let task = restore(&dir);
    until("reading", &|| scripted.gets() > 0).await;
    assert!(free() != all_free, "a hung read holds its place");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    after_cancel("a hung read").await;

    // 3. Reads refused once, pausing before their resend: the pause holds
    // no place; the resend must not come after the cancel. The gate holds
    // the reads in their pause past its 500 ms, so the cancel comes while
    // they pause, however late this task runs.
    let dir = tempfile::tempdir().unwrap();
    scripted.next_gets([Get::Fail(reset()), Get::Fail(reset())]);
    PAUSE_GATE.close();
    let task = restore(&dir);
    until("pausing", &|| PAUSE_GATE.pausing() == 2).await;
    // Past the pause's own timer, as a late task would be: still pausing.
    tokio::time::sleep(READ_PAUSE * 2).await;
    assert_eq!(PAUSE_GATE.pausing(), 2, "the gate holds both reads");
    assert_eq!(scripted.gets(), 2, "both reads refused, neither resent");
    assert_eq!(free(), all_free, "pausing without a place");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // The reads' own tasks end soon after (an abort is not immediate).
    until("pauses ended by the cancel", &|| PAUSE_GATE.pausing() == 0).await;
    PAUSE_GATE.open();
    assert_eq!(scripted.gets(), 2, "no resend before the cancel");
    after_cancel("a read's pause").await;

    // 4. The discovery of the recorded head: the listing hides the
    // segment, so it lists again after a pause (100 ms, then 200 ms...).
    let segment = scripted
        .inner
        .list(Some(&StorePath::from(format!("{}/", node.history_key(&x)))))
        .map(|m| m.unwrap().location)
        .filter(|at| std::future::ready(at.as_ref().contains("/wal/")))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(segment.len(), 1, "{segment:?}");
    scripted.inner.delete(&segment[0]).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    scripted.next_lists([]);
    scripted.next_gets([]);
    let task = restore(&dir);
    until("listing again", &|| scripted.lists() >= 2).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    after_cancel("discovery's pause").await;
    drop(hold);
}

/// A node with many actors dies and all are asked for here: their histories are
/// listed 16 at a time, not all at once beside the restores, and none is listed
/// while the node has no room for what would be read.
#[tokio::test]
async fn early_reads_list_a_few_actors_at_once_and_none_without_room() {
    let bucket = Scripted::new();
    bucket.next_lists((0..200).map(|_| List::Hang));
    let early = crate::replica::EarlyReads::default();
    let ask = |n: usize| {
        let address = wasmkeep_runtime::ActorAddress::new("default", "t", format!("x{n}")).unwrap();
        early.read(&address, &bucket.store(), format!("actors/t/x{n}/"));
    };
    let room = super::super::early::take_all_room();
    (0..50).for_each(ask);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(bucket.lists(), 0, "no room");
    // Room again: those actors were not given up.
    drop(room);
    (0..200).for_each(ask);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(bucket.lists(), 16);
}

/// An actor read early is left alone for ten minutes, then may be read early again,
/// also when no other actor was asked for in between.
#[tokio::test(start_paused = true)]
async fn an_actor_is_read_early_again_after_ten_minutes() {
    let bucket = Scripted::new();
    let early = crate::replica::EarlyReads::default();
    let address = wasmkeep_runtime::ActorAddress::new("default", "t", "x").unwrap();
    // Two listings each time: the snapshots, and what follows the newest.
    let ask = async || {
        early.read(&address, &bucket.store(), "actors/t/x/".into());
        tokio::time::sleep(Duration::from_secs(1)).await;
        bucket.lists()
    };
    assert_eq!(ask().await, 2);
    tokio::time::sleep(Duration::from_secs(590)).await;
    assert_eq!(ask().await, 2);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(ask().await, 4);
}

/// What was read early keeps its room until it is applied, and the last segment,
/// asked for first, is one of the reads ahead. And nothing is read early of an actor
/// whose snapshots and last segments are too many to list; the rest of its history
/// does not count.
#[tokio::test]
async fn a_restore_keeps_the_bounds_of_what_was_read_early() {
    use crate::cluster::LeaseHold;
    use crate::replica::early::{ACTOR_OBJECTS, room_taken};
    use crate::replica::restore::READ_AHEAD;
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_storage::{Storage, StorageConfig};
    const SEGMENTS: usize = 24;
    let scripted = Scripted::new();
    *scripted.only.lock().unwrap() = Some("/actors/c/x");
    let store = scripted.store();
    let node = node(&store);
    node.identity().await.unwrap();
    let x = wasmkeep_runtime::ActorAddress::new("t", "c", "x").unwrap();
    let hold = LeaseHold::acquire(&node, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let storage_in = |dir: &std::path::Path| {
        let root = wasmkeep_cluster::state_root::StateRoot::new("", "t", "default");
        Storage::new(StorageConfig::new(dir), crate::state_dir(&root))
    };
    let storage = storage_in(first.path());
    let path = storage.db_path("c", "x");
    let mut replica = Replica::restore(&node, &x, hold.view(), generation, path, 1 << 30)
        .await
        .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    replica
        .ship_snapshot(&all, SnapshotKind::First)
        .await
        .unwrap();
    for _ in 0..SEGMENTS {
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        let changes = db.take_changes().unwrap().unwrap();
        replica.ship(&changes).await.unwrap();
    }
    drop((db, replica));
    let prefix = format!("{}/", node.history_key(&x));
    let listed = async || {
        let mut keys: Vec<StorePath> = scripted
            .inner
            .list(Some(&StorePath::from(prefix.as_str())))
            .map(|m| m.unwrap().location)
            .collect()
            .await;
        keys.sort();
        keys
    };
    let read_early = async || {
        scripted.next_gets([]);
        node.early_reads.read(&x, &store, prefix.clone());
        tokio::time::sleep(Duration::from_millis(500)).await;
        scripted.gets()
    };

    // One object too many of those listed: nothing of it is read.
    let real = listed().await;
    assert_eq!(real.len(), SEGMENTS + 1, "{real:?}");
    let extra = |n: usize| StorePath::from(format!("{prefix}snapshot/extra-{n}"));
    let extras = ACTOR_OBJECTS;
    for n in 0..extras {
        scripted.inner.put(&extra(n), "".into()).await.unwrap();
    }
    assert_eq!(read_early().await, 0);
    drop(node.early_reads.take(&x));
    for n in 0..extras {
        scripted.inner.delete(&extra(n)).await.unwrap();
    }

    // All but the last segment, and each keeps its room.
    assert_eq!(read_early().await, SEGMENTS);
    assert!(room_taken() >= SEGMENTS, "{}", room_taken());
    // Written again since, so another object: the snapshot, and the second half of
    // the segments.
    let again = |at: &&StorePath| {
        let name = at.as_ref();
        let mut place = real.iter().filter(|k| k.as_ref().contains("/wal/"));
        let place = place.position(|k| *k == **at);
        !name.contains("/wal/") || place.is_some_and(|n| n >= SEGMENTS / 2)
    };
    for at in real.iter().filter(again) {
        let bytes = scripted.inner.get(at).await.unwrap().bytes().await.unwrap();
        scripted.inner.put(at, bytes.into()).await.unwrap();
    }
    // The snapshot does not come: the first half waits behind it.
    scripted.next_gets((0..SEGMENTS * 2).map(|_| Get::Hang));
    let restore = {
        let (node, x, view) = (Arc::clone(&node), x.clone(), hold.view());
        let path = storage_in(second.path()).db_path("c", "x");
        tokio::spawn(async move {
            Replica::restore(&node, &x, view, generation, path, 1 << 30)
                .await
                .map(|_| ())
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        scripted.gets(),
        READ_AHEAD,
        "reads ahead, the last one included"
    );
    let taken = room_taken();
    assert!(taken >= SEGMENTS / 2, "only {taken} KiB still counted");
    restore.abort();
    assert!(restore.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(room_taken(), 0, "all given back");
    // And a restore through a mix of both ends as the database was.
    scripted.next_gets([]);
    assert_eq!(read_early().await, SEGMENTS);
    let path = storage_in(second.path()).db_path("c", "x");
    Replica::restore(&node, &x, hold.view(), generation, path, 1 << 30)
        .await
        .unwrap();
    let mut db = storage_in(second.path()).open("c", "x").unwrap();
    let rows = db.query("SELECT count(*) FROM t", &[]).unwrap();
    assert!(
        format!("{rows:?}").contains(&SEGMENTS.to_string()),
        "{rows:?}"
    );
    assert_eq!(room_taken(), 0);
}

/// Whether the bucket holds the file a restore replaces is asked last, and never as
/// one more read than the reads ahead: here they are all under way, and none ends.
#[tokio::test]
async fn the_proof_of_a_replaced_file_is_one_of_the_reads_ahead() {
    use crate::cluster::LeaseHold;
    use crate::replica::restore::READ_AHEAD;
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_storage::{ActorFiles, Storage, StorageConfig, files::WAL};
    let scripted = Scripted::new();
    *scripted.only.lock().unwrap() = Some("/actors/c/x");
    let store = scripted.store();
    let node = node(&store);
    node.identity().await.unwrap();
    let x = wasmkeep_runtime::ActorAddress::new("t", "c", "x").unwrap();
    let hold = LeaseHold::acquire(&node, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let storage_in = |dir: &std::path::Path| {
        let root = wasmkeep_cluster::state_root::StateRoot::new("", "t", "default");
        Storage::new(StorageConfig::new(dir), crate::state_dir(&root))
    };
    let (here, there) = (storage_in(first.path()), storage_in(second.path()));
    let mut replica = Replica::restore(
        &node,
        &x,
        hold.view(),
        generation,
        here.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = here.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    replica
        .ship_snapshot(&all, SnapshotKind::First)
        .await
        .unwrap();
    let write = async |replica: &mut Replica, db: &mut wasmkeep_storage::ActorDb| {
        db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
        let changes = db.take_changes().unwrap().unwrap();
        replica.ship(&changes).await.unwrap();
    };
    write(&mut replica, &mut db).await;
    // An earlier copy on another disk: below the snapshot that comes next.
    let (from, to) = (here.db_path("c", "x"), there.db_path("c", "x"));
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    for file in std::fs::read_dir(from.parent().unwrap()).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), to.with_file_name(file.file_name())).unwrap();
    }
    let _ = std::fs::remove_file(ActorFiles::new(&to).with(WAL));
    write(&mut replica, &mut db).await;
    let all = db.snapshot().unwrap();
    assert!(
        replica
            .ship_snapshot(&all, SnapshotKind::Periodic)
            .await
            .unwrap()
    );
    for _ in 1..READ_AHEAD {
        write(&mut replica, &mut db).await;
    }
    drop((db, replica));

    scripted.next_gets((0..READ_AHEAD * 2).map(|_| Get::Hang));
    let restore = {
        let (node, x, view, to) = (Arc::clone(&node), x.clone(), hold.view(), to.clone());
        tokio::spawn(async move {
            Replica::restore(&node, &x, view, generation, to, 1 << 30)
                .await
                .map(|_| ())
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(scripted.gets(), READ_AHEAD, "one read more than allowed");
    restore.abort();
    assert!(restore.await.unwrap_err().is_cancelled());
    // Let through, it is asked all the same.
    scripted.next_gets([]);
    Replica::restore(&node, &x, hold.view(), generation, to, 1 << 30)
        .await
        .unwrap();
    assert_eq!(scripted.gets(), READ_AHEAD + 1);
}

/// An object whose answer says another second than the listing did, or gives another
/// `ETag`, is not what the listing showed.
#[tokio::test]
async fn an_early_read_ends_on_an_object_modified_since_its_listing() {
    let bucket = Scripted::new();
    let store = bucket.store();
    let at = StorePath::from("actors/t/x/wal/1");
    store.put(&at, "bytes".into()).await.unwrap();
    let mut listed = store.head(&at).await.unwrap();
    let time = ReadTime::new(listed.size, None);
    let read = async |listed: &ObjectMeta| {
        crate::replica::restore::early_get(&store, &at, listed, &time).await
    };
    assert_eq!(read(&listed).await.unwrap(), "bytes");
    let same = listed.clone();
    listed.last_modified -= std::time::Duration::from_secs(1);
    assert!(matches!(read(&listed).await, Err(ReplicaError::Restore(_))));
    // As many other bytes within the same second.
    for tag in [Some("another"), Some(""), None] {
        let listed = ObjectMeta {
            e_tag: tag.map(str::to_owned),
            ..same.clone()
        };
        assert!(
            matches!(read(&listed).await, Err(ReplicaError::Restore(_))),
            "{tag:?}"
        );
    }
    let quoted = ObjectMeta {
        e_tag: same.e_tag.as_ref().map(|tag| format!("\"{tag}\"")),
        ..same
    };
    assert_eq!(read(&quoted).await.unwrap(), "bytes");
}

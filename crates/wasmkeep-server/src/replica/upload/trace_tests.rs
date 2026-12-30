//! An upload by `wasmkeep_cluster::tenure` against a copy of what it was here, both on one
//! script of a bucket and of a lease under a held clock: the same requests at the same times,
//! the same outcome, and the hold left the same.
#![allow(clippy::unwrap_used, clippy::expect_used)] // test code

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use tokio::time::Instant;

use super::*;

/// The upload as it was, unchanged.
struct Old<'t>(&'t UploadTarget);

impl std::ops::Deref for Old<'_> {
    type Target = UploadTarget;

    fn deref(&self) -> &UploadTarget {
        self.0
    }
}

#[allow(clippy::too_many_lines)]
impl Old<'_> {
    fn create<'a>(
        &'a self,
        location: &'a StorePath,
        object: &HistoryObject,
    ) -> Result<
        impl Future<Output = object_store::Result<object_store::PutResult>> + Send + use<'a>,
        ReplicaError,
    > {
        self.sealing.sends(object)?;
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        let payload = PutPayload::from(object.bytes().clone());
        let sent = self.store.put_opts(location, payload, opts);
        Ok(async move {
            let ended = || object_store::Error::Generic {
                store: "bucket",
                source: "the lease ran out before the answer".into(),
            };
            let answered = self.lease.while_valid(sent).await;
            answered.unwrap_or_else(|| Err(ended()))
        })
    }
    async fn other(&self, location: &StorePath, until: tokio::time::Instant) -> Result<(), String> {
        let looked = async {
            if self.sealing.looks_first() {
                self.sealing.takes(self.store.as_ref(), location).await
            } else {
                self.store.head(location).await.map(|_| true)
            }
        };
        match tokio::time::timeout_at(until, looked).await {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => {
                tracing::error!(object = %location, "an object that the app takes no more has this name: it landed after the end of a key rotation or of a conversion. Move it aside, under a name of its own outside of the app's state, and keep it: it may hold a write that was acknowledged");
                Err("an object that the app takes no more has its name".into())
            }
            Ok(Err(e)) => Err(format!("refused as existing, then: {e}")),
            Err(_) => Err("refused as existing, then no answer in time".into()),
        }
    }
    async fn put_once(
        &self,
        object: HistoryObject,
        bound: std::time::Duration,
    ) -> Result<(), ReplicaError> {
        use tokio::time::timeout_at;
        // As in `put_bounded_attempts`: the time first, then the lease.
        let until = tokio::time::Instant::now() + bound;
        if !self.lease.is_valid() {
            return Err(ReplicaError::Late);
        }
        let location = StorePath::from(format!("{}{}", self.prefix, object.key()));
        let sent = self.create(&location, &object)?;
        self.lease.sending();
        let reason = match timeout_at(until, sent).await {
            // A snapshot at the head: a check, never an advance.
            Ok(Ok(_)) => return self.acknowledged(None),
            Ok(Err(object_store::Error::AlreadyExists { .. })) => {
                match self.other(&location, until).await {
                    Ok(()) => {
                        // Nothing lands on a key that is taken.
                        self.lease.answered();
                        return Err(ReplicaError::Exists);
                    }
                    Err(why) => why,
                }
            }
            Ok(Err(e)) => e.to_string(),
            Err(_) => format!("no answer within {bound:?}"),
        };
        tracing::warn!(object = %location, what = "snapshot", %reason, "a periodic snapshot's upload was given up");
        Err(ReplicaError::Bucket(format!("{location}: {reason}")))
    }
    async fn put_bounded_attempts(
        &self,
        object: &HistoryObject,
        what: &'static str,
        advance: Option<Position>,
        cap: Option<tokio::time::Instant>,
        resends: &mut u64,
    ) -> Result<(), ReplicaError> {
        use tokio::time::{Instant, timeout_at};
        // Before the look at the lease: a process paused between the two would have
        // the whole time again from when it wakes.
        let began = Instant::now();
        // Nothing is sent by a hold that ended, the first time as at every
        // resend: a process frozen before this would land its upload
        // whenever it wakes (ADR 0030, section 5, counts on it). (A renewal
        // that read the clock just before the lease ran out, recorded just
        // after, can be refused here though it holds: nothing was
        // sent, and the write is not acknowledged.)
        if !self.lease.is_valid() {
            return Err(ReplicaError::Late);
        }
        let location = StorePath::from(format!("{}{}", self.prefix, object.key()));
        // Shared, not copied, by each attempt.
        let bytes = object.bytes();
        let megabytes = started_mib(bytes.len());
        let per_size = std::time::Duration::from_secs(1).saturating_mul(megabytes);
        let first = self.upload_idle.saturating_add(per_size);
        let budget = self.upload_idle.saturating_mul(UPLOAD_BUDGET_IDLES);
        let deadline = began + budget.saturating_add(per_size);
        let deadline = cap.map_or(deadline, |cap| deadline.min(cap));
        let mut last: String;
        // Attempts given up unanswered; a refusal with nothing there does
        // not count (the attempt it raced may be about to land), it is
        // sent again after a pause that grows, until the deadline.
        let mut stalled = 0;
        let mut pause = self.upload_idle / 10;
        let mut counted = false;
        loop {
            let until = if stalled + 1 >= UPLOAD_ATTEMPTS {
                deadline
            } else {
                deadline.min(Instant::now() + first.saturating_mul(1 << stalled))
            };
            let sent = self.create(&location, object)?;
            if !std::mem::replace(&mut counted, true) {
                self.lease.sending();
            }
            match timeout_at(until, sent).await {
                Ok(Ok(_)) => return self.acknowledged(advance),
                Ok(Err(object_store::Error::AlreadyExists { .. })) => {
                    match self.read_back(&location, bytes, deadline).await {
                        ReadBack::Ours => {
                            tracing::info!(object = %location, what, "an upload had landed unanswered; acknowledged");
                            return self.acknowledged(advance);
                        }
                        // As it says, whoever sent it: but of one that
                        // the app takes no more, that it is there says
                        // nothing.
                        ReadBack::Other if self.sealing.looks_first() => {
                            return Err(match self.other(&location, deadline).await {
                                Ok(()) => {
                                    self.lease.answered();
                                    ReplicaError::Exists
                                }
                                Err(why) => ReplicaError::Bucket(format!("{location}: {why}")),
                            });
                        }
                        ReadBack::Other => {
                            self.lease.answered();
                            return Err(ReplicaError::Exists);
                        }
                        ReadBack::Refused(e) => return Err(e),
                        ReadBack::Missing => {
                            last = "refused as existing, yet not there".into();
                            if !self.lease.is_valid() {
                                last = format!("{last}; the lease ran out meanwhile");
                                break;
                            }
                            *resends += 1;
                            tracing::info!(object = %location, what, reason = %last, "an upload raced an earlier attempt; sending it again");
                            let left = deadline.saturating_duration_since(Instant::now());
                            tokio::time::sleep(pause.min(left)).await;
                            pause = pause.saturating_mul(2).min(self.upload_idle);
                        }
                        // Maybe this upload's own: asked again until the
                        // deadline, as a refusal with nothing there is.
                        ReadBack::Failed(e) => {
                            last = format!("reading back an existing object: {e}");
                            if !self.lease.is_valid() {
                                last = format!("{last}; the lease ran out meanwhile");
                                break;
                            }
                            *resends += 1;
                            tracing::info!(object = %location, what, reason = %last, "an upload's read-back failed; trying again");
                            let left = deadline.saturating_duration_since(Instant::now());
                            tokio::time::sleep(pause.min(left)).await;
                            pause = pause.saturating_mul(2).min(self.upload_idle);
                        }
                        ReadBack::OutOfTime => {
                            last = "reading back an existing object ran out of time".into();
                            break;
                        }
                    }
                }
                Ok(Err(e)) if definite(&e) => {
                    // Refused, and no attempt before it may still land.
                    if stalled == 0 && *resends == 0 {
                        self.lease.answered();
                    }
                    return Err(ReplicaError::Bucket(e.to_string()));
                }
                // A failure a resend may get past (a reset connection, a
                // 5xx once the client's own retries are spent): an attempt
                // used, sent again after a pause; a resend that meets an
                // object it had landed reads it back.
                Ok(Err(e)) => {
                    stalled += 1;
                    last = e.to_string();
                    if stalled >= UPLOAD_ATTEMPTS {
                        break;
                    }
                    if !self.lease.is_valid() {
                        last = format!("{last}; the lease ran out meanwhile");
                        break;
                    }
                    *resends += 1;
                    tracing::info!(object = %location, what, reason = %last, "an upload failed; sending it again");
                    let left = deadline.saturating_duration_since(Instant::now());
                    tokio::time::sleep(pause.min(left)).await;
                    pause = pause.saturating_mul(2).min(self.upload_idle);
                }
                Err(_) => {
                    stalled += 1;
                    last = "no answer in time".into();
                    if stalled >= UPLOAD_ATTEMPTS {
                        break;
                    }
                    *resends += 1;
                    tracing::info!(object = %location, what, reason = %last, "an upload stalled; sending it again");
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            // No resend once the hold may not act: what lands then would
            // not be acknowledged anyway (`Late`), and the event ends.
            if !self.lease.is_valid() {
                last = format!("{last}; the lease ran out meanwhile");
                break;
            }
        }
        tracing::warn!(object = %location, what, reason = %last, "an upload kept failing");
        Err(ReplicaError::Bucket(format!("{location}: {last}")))
    }
    async fn read_back(
        &self,
        location: &StorePath,
        bytes: &[u8],
        deadline: tokio::time::Instant,
    ) -> ReadBack {
        use tokio::time::timeout_at;
        match timeout_at(deadline, self.store.head(location)).await {
            Err(_) => return ReadBack::OutOfTime,
            Ok(Err(object_store::Error::NotFound { .. })) => return ReadBack::Missing,
            Ok(Err(e)) if definite(&e) => {
                return ReadBack::Refused(ReplicaError::Bucket(e.to_string()));
            }
            Ok(Err(e)) => return ReadBack::Failed(ReplicaError::Bucket(e.to_string())),
            Ok(Ok(meta)) if meta.size != u64::try_from(bytes.len()).unwrap_or(u64::MAX) => {
                return ReadBack::Other;
            }
            Ok(Ok(_)) => {}
        }
        let max = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        match timeout_at(deadline, get_expected(&self.store, location, max)).await {
            Err(_) => ReadBack::OutOfTime,
            Ok(Ok(found)) if found.as_ref() == bytes => ReadBack::Ours,
            // Other bytes, or more of them than this upload sent.
            Ok(Ok(_) | Err(ReplicaError::Restore(_))) => ReadBack::Other,
            Ok(Err(e)) => ReadBack::Failed(e),
        }
    }
    fn acknowledged(&self, advance: Option<Position>) -> Result<(), ReplicaError> {
        let acknowledged = self.lease.acknowledge(advance);
        // After it, not before: between the two the hold has its own head.
        self.lease.answered();
        acknowledged.map_err(|_| ReplicaError::Late)
    }
}

enum ReadBack {
    Ours,
    Other,
    Missing,
    Failed(ReplicaError),
    Refused(ReplicaError),
    OutOfTime,
}

/// A number that depends on all of `of`.
fn mix(of: [u64; 3]) -> u64 {
    of.iter().fold(0x9e37_79b9_7f4a_7c15, |z, n| {
        let z = (z ^ n).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (z ^ (z >> 29)).wrapping_mul(0x94d0_49bb_1331_11eb) ^ (z >> 31)
    })
}

type Log = Arc<std::sync::Mutex<Vec<(u64, String)>>>;

/// A bucket in which the `n`th request meets what `seed` says, written down with its time.
#[derive(Debug)]
struct Scripted {
    inner: InMemory,
    seed: u64,
    began: Instant,
    asked: AtomicU64,
    log: Log,
}

impl std::fmt::Display for Scripted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scripted")
    }
}

fn broken() -> object_store::Error {
    object_store::Error::Generic {
        store: "scripted",
        source: "connection reset".into(),
    }
}

/// A request that is under way: written down as given up if it is dropped.
struct UnderWay<'a>(&'a Scripted, u64);

impl Drop for UnderWay<'_> {
    fn drop(&mut self) {
        self.0.note(format!("{} ends", self.1));
    }
}

impl Scripted {
    fn note(&self, what: String) {
        let at = u64::try_from(self.began.elapsed().as_millis()).unwrap();
        self.log.lock().unwrap().push((at, what));
    }

    /// The request's number, written down with `what`, and what it meets, of 100.
    async fn begin(&self, what: String) -> (UnderWay<'_>, u64) {
        let n = self.asked.fetch_add(1, Ordering::Relaxed);
        self.note(format!("{n} {what}"));
        let under_way = UnderWay(self, n);
        let slow = mix([self.seed, n, 1]).is_multiple_of(4);
        let most = if slow { 1_500 } else { 40 };
        tokio::time::sleep(Duration::from_millis(mix([self.seed, n, 2]) % most)).await;
        (under_way, mix([self.seed, n, 3]) % 100)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Scripted {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let len = payload.content_length();
        let mode = opts.mode.clone();
        let (_under_way, meets) = self.begin(format!("PUT {location} {len} {mode:?}")).await;
        let path = location.to_string();
        match meets {
            0..45 => self.inner.put_opts(location, payload, opts).await,
            45..60 => {
                let _ = self.inner.put_opts(location, payload, opts).await;
                std::future::pending().await
            }
            60..70 => std::future::pending().await,
            70..78 => Err(object_store::Error::AlreadyExists {
                path,
                source: "409".into(),
            }),
            78..90 => Err(broken()),
            90..96 => {
                let _ = self.inner.put_opts(location, payload, opts).await;
                Err(broken())
            }
            96..98 => Err(object_store::Error::NotFound {
                path,
                source: "no such bucket".into(),
            }),
            _ => Err(object_store::Error::PermissionDenied {
                path,
                source: "403".into(),
            }),
        }
    }

    async fn put_multipart_opts(
        &self,
        _: &StorePath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        Err(broken())
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let kind = if options.head { "HEAD" } else { "GET" };
        let (_under_way, meets) = self.begin(format!("{kind} {location}")).await;
        match meets {
            0..75 => self.inner.get_opts(location, options).await,
            75..85 => Err(broken()),
            85..92 => std::future::pending().await,
            92..96 => Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "404".into(),
            }),
            _ => Err(object_store::Error::PermissionDenied {
                path: location.to_string(),
                source: "403".into(),
            }),
        }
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
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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

/// What an upload did: its requests, how it ended and when, how often it was sent again, and
/// the hold after it.
#[derive(Debug, PartialEq, Eq)]
struct Trace {
    requests: Vec<(u64, String)>,
    ended: (u64, String),
    resends: u64,
    hold: String,
}

fn trace(seed: u64, old: bool) -> Trace {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let of = |n: u64, what: u64| mix([seed, 1_000, what]) % n;
    runtime.block_on(async {
        let began = Instant::now();
        let store = Arc::new(Scripted {
            inner: InMemory::new(),
            seed,
            began,
            asked: AtomicU64::new(0),
            log: Log::default(),
        });
        let location = StorePath::from("actors/t/c/a/wal/x");
        // Another's object at the key, now and then.
        let there: Option<&[u8]> = match of(12, 1) {
            0 => Some(b"another!"),
            1 => Some(b"longer than what is sent"),
            _ => None,
        };
        if let Some(bytes) = there {
            store.inner.put(&location, bytes.into()).await.unwrap();
        }
        let (lease, validity) = LeaseView::lapsable(1);
        wasmkeep_cluster::hold_cell::goes_by_record(&lease.cell, 0);
        let target = UploadTarget {
            store: Arc::clone(&store) as Arc<dyn ObjectStore>,
            sealing: Sealing::off(),
            address: ActorAddress::new("t", "c", "a").unwrap(),
            prefix: "actors/t/c/a/".into(),
            lease: lease.clone(),
            upload_idle: Duration::from_millis(200),
        };
        let object = target.pass_on("wal/x".into(), b"the same".to_vec());
        let object = object.unwrap();
        let ends = tokio::spawn({
            let lease = lease.clone();
            let (after, how) = (Duration::from_millis(of(2_500, 2)), of(6, 3));
            async move {
                tokio::time::sleep(after).await;
                match how {
                    0 => validity.invalidate(),
                    1 => validity.bump_epoch(),
                    2 => drop(wasmkeep_cluster::hold_cell::end(&lease.cell)),
                    _ => {}
                }
            }
        });
        let position = Position::Known {
            generation: 1,
            txid: 2,
            checksum: 9,
        };
        let advance = (of(4, 4) > 0).then_some(position);
        let cap = (of(3, 5) == 0).then(|| began + Duration::from_millis(of(2_500, 6)));
        let bound = (of(4, 7) == 0).then(|| Duration::from_millis(of(900, 8)));
        let cut = Duration::from_millis(if of(6, 9) == 0 {
            of(2_000, 10)
        } else {
            1 << 30
        });
        let mut resends = 0;
        {
            // What an event carries while it uploads is little larger.
            let (mut n, mut m) = (0, 0);
            let before = Old(&target);
            let before = before.put_bounded_attempts(&object, "tail", advance, cap, &mut n);
            let uploads = target.uploads();
            let now = uploads.put_bounded("tail", &location, &object, advance, cap, &mut m);
            let (before, now) = (size_of_val(&before), size_of_val(&now));
            assert!(now <= before + 1_024, "{now} bytes, {before} before");
        }
        let sent = async {
            match (bound, old) {
                (Some(bound), true) => Old(&target).put_once(object, bound).await,
                (Some(bound), false) => target.put_once(object, bound).await,
                (None, true) => {
                    let target = Old(&target);
                    let sent =
                        target.put_bounded_attempts(&object, "tail", advance, cap, &mut resends);
                    sent.await
                }
                (None, false) => {
                    let sent = target.uploads().put_bounded(
                        "tail",
                        &location,
                        &object,
                        advance,
                        cap,
                        &mut resends,
                    );
                    sent.await.map_err(ReplicaError::from)
                }
            }
        };
        let ended = match tokio::time::timeout(cut, sent).await {
            // Named by the client's error type before.
            Ok(sent) => format!("{sent:?}").replace("Generic bucket error: the lease", "the lease"),
            Err(_) => "cut".into(),
        };
        let at = u64::try_from(began.elapsed().as_millis()).unwrap();
        ends.abort();
        let requests = store.log.lock().unwrap().clone();
        Trace {
            requests,
            ended: (at, ended),
            resends,
            hold: format!("{:?}", lease.cell.lock().unwrap()),
        }
    })
}

#[test]
fn an_upload_goes_as_it_did() {
    let mut ends = std::collections::BTreeMap::<String, u32>::new();
    for seed in 0..6_000 {
        let (old, new) = (trace(seed, true), trace(seed, false));
        assert_eq!(old, new, "seed {seed}");
        let end = new.ended.1;
        let kind = [
            "Ok",
            "Exists",
            "Late",
            "cut",
            "ran out",
            "403",
            "connection reset",
            "no answer",
        ];
        let kind = kind.iter().find(|k| end.contains(**k)).copied();
        *ends.entry(kind.unwrap_or("other").into()).or_default() += 1;
    }
    // Every way to end was taken.
    assert!(
        ends.len() == 9 && ends.values().all(|n| *n > 10),
        "{ends:?}"
    );
}

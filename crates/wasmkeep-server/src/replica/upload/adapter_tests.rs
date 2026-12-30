//! The bucket as an upload sees it ([`HistoryStore`]): how each answer is sorted, which
//! decides whether an upload is sent again and what is then known of it; and when it is sent.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::time::Duration;

use object_store::Error;
use object_store::memory::InMemory;

use super::*;

const SENT: &[u8] = b"the same";

fn target() -> (UploadTarget, HistoryObject, StorePath) {
    let (lease, _validity) = LeaseView::lapsable(1);
    let target = UploadTarget {
        store: Arc::new(InMemory::new()),
        sealing: Sealing::off(),
        address: ActorAddress::new("t", "c", "a").unwrap(),
        prefix: "actors/t/c/a/".into(),
        lease,
        upload_idle: UPLOAD_IDLE,
    };
    let object = target.pass_on("wal/x".into(), SENT.to_vec()).unwrap();
    let location = target.location(&object);
    (target, object, location)
}

#[tokio::test]
async fn what_is_there_and_what_is_not_are_told_apart() {
    let (target, object, location) = target();
    let create = || HistoryStore::create(&target, &location, &object).unwrap();
    assert!(matches!(
        target.size(&location).await,
        Err(Failure::Missing(_))
    ));
    // Nothing to look at: nothing is said of it, and no upload counts on it.
    assert!(matches!(
        target.taken(&location).await,
        Err(Failure::Other(_))
    ));
    assert_eq!(create().await, Ok(()));
    assert_eq!(create().await, Err(Failure::Exists));
    let len = SENT.len() as u64;
    assert_eq!(target.size(&location).await, Ok(len));
    let found = target.read(&location, len).await.unwrap();
    assert_eq!(found.as_deref(), Some(SENT));
    // Longer than what was sent: another object, and no failure to read it.
    assert_eq!(target.read(&location, len - 1).await, Ok(None));
    assert_eq!(target.taken(&location).await, Ok(true));
}

#[test]
fn only_a_refusal_of_the_request_itself_is_definite() {
    let (path, source) = (|| "x".to_owned(), || "said".into());
    let exists = Error::AlreadyExists {
        path: path(),
        source: source(),
    };
    assert_eq!(failure(&exists), Failure::Exists);
    let missing = Error::NotFound {
        path: path(),
        source: source(),
    };
    assert!(matches!(failure(&missing), Failure::Missing(_)));
    for refused in [
        Error::PermissionDenied {
            path: path(),
            source: source(),
        },
        Error::Unauthenticated {
            path: path(),
            source: source(),
        },
        Error::Precondition {
            path: path(),
            source: source(),
        },
    ] {
        assert!(
            matches!(failure(&refused), Failure::Definite(_)),
            "{refused}"
        );
    }
    // It may have been done.
    let unanswered = Error::Generic {
        store: "S3",
        source: source(),
    };
    assert!(matches!(failure(&unanswered), Failure::Other(_)));
}

/// What a bucket makes of one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Meets {
    /// It is done, and answered.
    Done,
    /// It is done, and nothing answers.
    Unanswered,
    /// It is not done, and nothing answers.
    Hangs,
    /// It is not done: the connection is reset.
    Breaks,
    /// It is not done: a create races another one.
    Races,
    /// It is not done: this node may not.
    Refused,
}

/// A bucket that meets the requests of an upload as it was told, one after the other, those
/// after them as the last one, and writes down when each was made.
#[derive(Debug)]
struct Scripted {
    inner: InMemory,
    began: tokio::time::Instant,
    meets: Vec<Meets>,
    asked: std::sync::Mutex<Vec<String>>,
}

impl std::fmt::Display for Scripted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scripted")
    }
}

impl Scripted {
    /// Whether the request goes on to be done, and answered.
    async fn asked(&self, what: &str) -> object_store::Result<bool> {
        let meets = {
            let mut asked = self.asked.lock().unwrap();
            asked.push(format!("{what} {}", self.began.elapsed().as_millis()));
            self.meets[(asked.len() - 1).min(self.meets.len() - 1)]
        };
        let (path, source) = ("x".to_owned(), "said".into());
        match meets {
            Meets::Done => Ok(true),
            Meets::Unanswered => Ok(false),
            Meets::Hangs => std::future::pending().await,
            Meets::Breaks => Err(Error::Generic {
                store: "scripted",
                source,
            }),
            Meets::Races => Err(Error::AlreadyExists { path, source }),
            Meets::Refused => Err(Error::PermissionDenied { path, source }),
        }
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
        let answers = self.asked("PUT").await?;
        let done = self.inner.put_opts(location, payload, opts).await;
        if !answers {
            std::future::pending::<()>().await;
        }
        done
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
        self.asked(if options.head { "HEAD" } else { "GET" })
            .await?;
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

/// How an upload is sent.
#[derive(Debug, Clone, Copy)]
enum Sent {
    /// Again and again, until it is known.
    Bounded,
    /// The same, but it ends by then.
    By(Duration),
    /// Once, within that.
    Once(Duration),
}

/// The requests of an upload over a bucket that meets them as `meets` says, with `there` at
/// its key, each with its time in ms; then how it ended, and how many of the hold's uploads
/// may be there without that being known.
async fn upload(sent: Sent, there: Option<&[u8]>, meets: &[Meets]) -> String {
    let (mut target, object, location) = target();
    let began = tokio::time::Instant::now();
    let bucket = Arc::new(Scripted {
        inner: InMemory::new(),
        began,
        meets: meets.to_vec(),
        asked: std::sync::Mutex::default(),
    });
    if let Some(bytes) = there {
        let there = PutPayload::from(bytes.to_vec());
        bucket.inner.put(&location, there).await.unwrap();
    }
    target.store = Arc::clone(&bucket) as Arc<dyn ObjectStore>;
    let lease = target.lease.clone();
    lease.goes_by_record();
    let mut resends = 0;
    let cap = match sent {
        Sent::By(cap) => Some(began + cap),
        _ => None,
    };
    let ended = if let Sent::Once(bound) = sent {
        target.put_once(object, bound).await
    } else {
        let sent =
            target
                .uploads()
                .put_bounded("tail", &location, &object, None, cap, &mut resends);
        sent.await.map_err(ReplicaError::from)
    };
    let ended = match ended {
        Ok(()) => "acknowledged",
        Err(ReplicaError::Exists) => "exists",
        Err(ReplicaError::Bucket(_)) => "failed",
        Err(e) => panic!("{e}"),
    };
    let asked = bucket.asked.lock().unwrap();
    let hold = lease.cell.lock().unwrap();
    let unknown = hold.as_ref().unwrap().head.by_record.unconfirmed;
    let (asked, at) = (asked.join(", "), began.elapsed().as_millis());
    format!("{asked}; {ended} {at}, {unknown} unknown")
}

/// When an upload is sent, sent again and read back, when it ends, and what the hold then
/// knows of it: what is counted as unknown keeps its release from saying where its history
/// ends. An attempt has 5 s and one for the started megabyte, the next one twice as long, and
/// all of them 21 s.
#[tokio::test(start_paused = true)]
async fn an_upload_is_sent_again_at_these_times() {
    use Meets::{Breaks, Done, Hangs, Races, Refused, Unanswered};
    let secs = Duration::from_secs;
    let other: Option<&[u8]> = Some(b"another!");
    let longer: Option<&[u8]> = Some(b"longer than what is sent");
    for (sent, there, meets, expected) in [
        // No answer to any.
        (
            Sent::Bounded,
            None,
            &[Hangs][..],
            "PUT 0, PUT 6000, PUT 18000; failed 21000, 1 unknown",
        ),
        (
            Sent::By(secs(10)),
            None,
            &[Hangs],
            "PUT 0, PUT 6000; failed 10000, 1 unknown",
        ),
        // Three attempts, whatever time is left, after pauses that grow.
        (
            Sent::Bounded,
            None,
            &[Breaks],
            "PUT 0, PUT 500, PUT 1500; failed 1500, 1 unknown",
        ),
        // One that raced another is no attempt used: until the time is over.
        (
            Sent::Bounded,
            None,
            &[Races, Done, Races, Done, Races, Done, Done],
            "PUT 0, HEAD 0, PUT 500, HEAD 500, PUT 1500, HEAD 1500, PUT 3500; \
             acknowledged 3500, 0 unknown",
        ),
        (
            Sent::Bounded,
            None,
            &[
                Races, Done, Races, Done, Races, Done, Races, Done, Races, Done, Races, Done,
                Races, Done, Races,
            ],
            "PUT 0, HEAD 0, PUT 500, HEAD 500, PUT 1500, HEAD 1500, PUT 3500, HEAD 3500, \
             PUT 7500, HEAD 7500, PUT 12500, HEAD 12500, PUT 17500, HEAD 17500; \
             failed 21000, 1 unknown",
        ),
        // It had landed.
        (
            Sent::Bounded,
            None,
            &[Unanswered, Done],
            "PUT 0, PUT 6000, HEAD 6000, GET 6000; acknowledged 6000, 0 unknown",
        ),
        // Another object is there, which is known to stay.
        (
            Sent::Bounded,
            other,
            &[Done],
            "PUT 0, HEAD 0, GET 0; exists 0, 0 unknown",
        ),
        (
            Sent::Bounded,
            longer,
            &[Done],
            "PUT 0, HEAD 0; exists 0, 0 unknown",
        ),
        // A refusal says what became of the first attempt, and not of the one before it.
        (
            Sent::Bounded,
            None,
            &[Refused],
            "PUT 0; failed 0, 0 unknown",
        ),
        (
            Sent::Bounded,
            None,
            &[Breaks, Refused],
            "PUT 0, PUT 500; failed 500, 1 unknown",
        ),
        (
            Sent::Bounded,
            None,
            &[Unanswered, Done, Refused],
            "PUT 0, PUT 6000, HEAD 6000; failed 6000, 1 unknown",
        ),
        // Once is once.
        (
            Sent::Once(secs(8)),
            None,
            &[Hangs],
            "PUT 0; failed 8000, 1 unknown",
        ),
        (
            Sent::Once(secs(8)),
            None,
            &[Races, Done],
            "PUT 0, HEAD 0; failed 0, 1 unknown",
        ),
        (
            Sent::Once(secs(8)),
            other,
            &[Done],
            "PUT 0, HEAD 0; exists 0, 0 unknown",
        ),
    ] {
        let seen = upload(sent, there, meets).await;
        assert_eq!(seen, expected, "{sent:?} {meets:?}");
    }
}

/// An event carries the state of its upload while it waits for the bucket: it stays small.
#[tokio::test]
async fn the_state_of_an_upload_stays_small() {
    let (target, object, location) = target();
    let (uploads, mut resends) = (target.uploads(), 0);
    let upload = uploads.put_bounded("tail", &location, &object, None, None, &mut resends);
    let bytes = size_of_val(&upload);
    assert!(bytes <= 2_104 + 1_024, "{bytes} bytes");
}

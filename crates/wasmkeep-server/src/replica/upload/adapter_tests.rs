//! The bucket as an upload sees it ([`HistoryStore`]): how each answer is sorted, which
//! decides whether an upload is sent again and what is then known of it.
#![allow(clippy::unwrap_used, clippy::expect_used)] // test code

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

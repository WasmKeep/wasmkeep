//! Files that were there before, written back encrypted (ADR 0063, section 8), while the app
//! writes and deletes them: whatever comes first, nothing that the app did is undone.

use object_store::{Attribute, Attributes};
use wasmkeep_cluster::state_root::StateRoot;

use super::*;
use crate::blobs::sealed::again::Round;
use crate::blobs::sealed::{FileKeys, NoKey, Stand};
use crate::blobs::streams::Source;
use crate::blobs::{MAX_BUFFERED, Write};
use crate::sealed::{DataKey, DataKeyId};

const NUMBER: u64 = 7;
const LARGE: usize = MAX_BUFFERED as usize + 70_001;
const KIND: &str = "image/png";

struct Keys;

#[wasmtime_wasi::async_trait]
impl FileKeys for Keys {
    async fn stand(&self) -> std::result::Result<Stand, String> {
        Ok(Stand::Encrypted {
            only: false,
            oldest: NUMBER,
            number: NUMBER,
        })
    }
    async fn stand_anew(&self) -> std::result::Result<Stand, String> {
        self.stand().await
    }
    async fn key(&self, number: u64) -> std::result::Result<Arc<DataKey>, NoKey> {
        assert_eq!(number, NUMBER);
        Ok(Arc::new(DataKey::new(
            number,
            DataKeyId::new([1; 16]),
            &[2; 32],
        )))
    }
}

/// An app that began to encrypt its files, on one more node of it at each call.
fn encrypted(store: &Arc<Slow>) -> (tempfile::TempDir, Arc<Blobs>) {
    let tmp = tempfile::tempdir().unwrap();
    let blobs = Blobs::on_bucket_with(
        Arc::clone(store) as _,
        FileRequests::new(Arc::clone(store) as _, Arc::clone(store) as _),
        "p/",
        "state/acme/shop/",
        "00112233aabbccdd",
        tmp.path().join("spool"),
        DEFAULT_MAX_FILE,
    );
    blobs.reads_with(StateRoot::new("p", "acme", "shop"), Arc::new(Keys));
    (tmp, Arc::new(blobs))
}

fn ns() -> Namespace {
    Namespace::actor("photos", "alice", "0")
}

fn at(key: &str) -> StorePath {
    let root = "p/state/acme/shop/blobs/00112233aabbccdd";
    StorePath::parse(format!("{root}/{}/{key}", ns().rel())).unwrap()
}

/// `body` as the app wrote it before.
async fn before(store: &Slow, key: &str, body: &[u8]) {
    let options = object_store::PutOptions {
        attributes: Attributes::from_iter([(Attribute::ContentType, KIND)]),
        ..Default::default()
    };
    let body = PutPayload::from(body.to_vec());
    store.put_opts(&at(key), body, options).await.unwrap();
}

async fn is_sealed(store: &Slow, key: &str) -> bool {
    let got = store.inner.get(&at(key)).await.unwrap();
    got.bytes().await.unwrap().starts_with(b"WKSEAL\0\x02")
}

/// The file as an app has it: its content and its type.
async fn read(blobs: &Blobs, key: &str) -> Option<(Vec<u8>, String)> {
    let (info, source) = blobs.open_read(&ns(), key, None).await.unwrap()?;
    let mut out = Vec::new();
    if let Source::Bucket(mut stream) = source {
        while let Some(part) = stream.next().await {
            out.extend_from_slice(&part.unwrap());
        }
    }
    assert_eq!(info.size, out.len() as u64);
    Some((out, info.content_type))
}

async fn write(blobs: &Blobs, key: &str, body: &[u8]) {
    let write = Write {
        content_type: "text/plain".into(),
        condition: Condition::Any,
    };
    let ns = ns();
    let put = blobs.put(&ns, key, body.to_vec(), write, &Gate::Free);
    put.await.unwrap();
}

async fn round(blobs: &Blobs) -> Round {
    blobs.seal_old_files(|| true).await.unwrap()
}

fn content(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i * 31 + (i >> 8) * 7) as u8).collect()
}

/// Each file is as it was, with its type, and nothing of it is in the clear in the bucket. A
/// round that is cut leaves what it did, and the next one goes on from there.
#[tokio::test]
async fn files_from_before_are_encrypted_and_read_as_they_were() {
    let store = Arc::new(Slow::default());
    let (_tmp, blobs) = encrypted(&store);
    let files = [
        ("a/empty", 0),
        ("b/short", 3),
        ("c/~more", 200_000),
        ("d/large", LARGE),
    ];
    for (key, size) in files {
        before(&store, key, &content(size)).await;
    }
    write(&blobs, "new", b"encrypted already").await;
    // Of another life of the app, and none that anybody has.
    let other = StorePath::from("p/state/acme/shop/blobs/ffffffffffffffff/photos/x/0/k");
    store.put(&other, "old".into()).await.unwrap();

    let asked = std::cell::Cell::new(0);
    let cut = blobs.seal_old_files(|| {
        asked.set(asked.get() + 1);
        // Six objects and the end of the listing; then one is written.
        asked.get() <= 8
    });
    let cut = cut.await.unwrap();
    assert!(cut.cut && cut.sealed == 1 && cut.left == 0, "{cut:?}");

    let rest = round(&blobs).await;
    assert_eq!((rest.files, rest.plain, rest.sealed), (5, 3, 3), "{rest:?}");
    assert!(!rest.cut && rest.left == 0);
    for (key, size) in files {
        assert!(is_sealed(&store, key).await, "{key}");
        let file = read(&blobs, key).await;
        assert!(file == Some((content(size), KIND.into())), "{key}");
    }
    let there = store.inner.get(&other).await.unwrap().bytes().await;
    assert_eq!(there.unwrap(), "old");
    let again = round(&blobs).await;
    assert_eq!((again.files, again.plain), (5, 0));
}

/// The app writes the file again, or deletes it, after it was read to be encrypted and before
/// its sealed form lands: that is then refused, and what the app did stays.
#[tokio::test(start_paused = true)]
async fn what_the_app_does_meanwhile_stays() {
    for key in ["small", "large"] {
        for deletes in [false, true] {
            let store = Arc::new(Slow::default());
            let [(_a, node), (_b, other)] = [(); 2].map(|()| encrypted(&store));
            before(
                &store,
                key,
                &content(if key == "large" { LARGE } else { 9 }),
            )
            .await;
            // The bucket is asked what it honours before anything is slow.
            for blobs in [&node, &other] {
                assert!(blobs.bucket().unwrap().requests.proven().await.completion);
            }
            let act = async |blobs: &Blobs| match deletes {
                true => blobs.delete(&ns(), key, &Gate::Free).await.unwrap(),
                false => write(blobs, key, b"what the app wrote since").await,
            };
            let done = if key == "large" {
                store.slow(true);
                let pass = tokio::spawn(async move { round(&node).await });
                store.way.left.notified().await;
                store.slow(false);
                act(&other).await;
                store.land().await;
                pass.await.unwrap()
            } else {
                let takes = |ms| {
                    let ordering = std::sync::atomic::Ordering::SeqCst;
                    store.way.puts_take.store(ms, ordering);
                };
                takes(1_000);
                let pass = tokio::spawn(async move { round(&node).await });
                tokio::time::sleep(Duration::from_millis(500)).await;
                takes(0);
                act(&other).await;
                pass.await.unwrap()
            };
            assert_eq!((done.plain, done.sealed, done.left), (1, 0, 0), "{done:?}");
            let now = read(&other, key).await;
            let wrote = Some((b"what the app wrote since".to_vec(), "text/plain".into()));
            assert_eq!(now, if deletes { None } else { wrote }, "{key}");
        }
    }
}

/// Where the bucket takes no condition on the last request of a write in parts, a large file is
/// left as it is, and named: written back it could undo what the app writes.
#[tokio::test]
async fn a_large_file_is_left_where_it_could_undo_a_write() {
    let store = Arc::new(Slow::default());
    let ordering = std::sync::atomic::Ordering::SeqCst;
    store.way.deaf.store(true, ordering);
    let (_tmp, blobs) = encrypted(&store);
    before(&store, "large", &content(LARGE)).await;
    before(&store, "small", &content(9)).await;
    let done = round(&blobs).await;
    assert_eq!((done.plain, done.sealed, done.left), (2, 1, 1), "{done:?}");
    assert!(done.named[0].0.ends_with("/large") && done.named[0].1.contains("condition"));
    assert!(!is_sealed(&store, "large").await && is_sealed(&store, "small").await);
    assert_eq!(
        read(&blobs, "large").await,
        Some((content(LARGE), KIND.into()))
    );
}

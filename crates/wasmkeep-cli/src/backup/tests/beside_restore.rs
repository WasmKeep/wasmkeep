//! A backup made while the app is restored in place, or deleted and created
//! again: refused, or whole. Never one that lacks what was being replaced.
use super::*;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

const BASE: &str = "apps/acme/shop";

/// What another command does to the app's bucket.
#[derive(Debug, Clone)]
enum Act {
    Put(String, Vec<u8>),
    Delete(String),
}

/// A bucket in which another command goes on between two requests of this one:
/// before its `n`th read or listing (from 0), what `at` says.
#[derive(Debug)]
struct Beside {
    inner: object_store::memory::InMemory,
    asked: AtomicUsize,
    /// Each act, and the request before which it is done at the latest.
    left: Mutex<std::collections::VecDeque<(When, Act)>>,
}

#[derive(Debug, Clone)]
enum When {
    Request(usize),
    /// Before the `n`th read (from 1) of this key.
    Read(String, usize),
    /// At once with the act before it.
    With,
}

impl std::fmt::Display for Beside {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a bucket beside another command")
    }
}

impl Beside {
    fn new(
        inner: object_store::memory::InMemory,
        acts: impl IntoIterator<Item = (When, Act)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            asked: AtomicUsize::new(0),
            left: Mutex::new(acts.into_iter().collect()),
        })
    }

    async fn go_on(&self, key: Option<&str>) {
        let n = self.asked.fetch_add(1, Ordering::SeqCst);
        loop {
            let act = {
                let mut left = self.left.lock().unwrap();
                let due = match left.front_mut() {
                    Some((When::Request(at), _)) => *at <= n,
                    Some((When::Read(at, times), _)) if Some(at.as_str()) == key => {
                        *times -= 1;
                        *times == 0
                    }
                    _ => false,
                };
                if !due {
                    return;
                }
                let (_, act) = left.pop_front().unwrap();
                if let Some((next @ When::With, _)) = left.front_mut() {
                    *next = When::Request(0);
                }
                act
            };
            match act {
                Act::Put(key, body) => {
                    self.inner.put(&Key::from(key), body.into()).await.unwrap();
                }
                Act::Delete(key) => self.inner.delete(&Key::from(key)).await.unwrap(),
            }
        }
    }
}

#[async_trait::async_trait]
impl ObjectStore for Beside {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(key, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        key: &Key,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(key, opts).await
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.go_on(Some(key.as_ref())).await;
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(keys)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

fn put_marker(name: &str, body: &str) -> Act {
    Act::Put(format!("{BASE}/{name}"), body.into())
}

fn drop_marker(name: &str) -> Act {
    Act::Delete(format!("{BASE}/{name}"))
}

/// An in-place restore begins right after the backup saw that none was under way,
/// and ends before the backup looks again: with an actor missing in between.
#[tokio::test]
async fn a_backup_that_an_in_place_restore_began_beside_is_refused() {
    let f = Fixture::new().await;
    let source = object_store::memory::InMemory::new();
    let mut actor = None;
    for path in list_bounded(&f.source, "").await.unwrap().keys() {
        let body = read(&f.source, path, MAX).await.unwrap();
        source
            .put(&Key::from(path.as_str()), body.clone().into())
            .await
            .unwrap();
        if path.contains("/actors/") {
            assert!(actor.replace((path.clone(), body)).is_none());
        }
    }
    let (path, body) = actor.unwrap();
    // Read once the actors are copied.
    let current = format!("{BASE}/current");
    let deleted = format!("{BASE}/deleted");
    let source: Store = Beside::new(
        source,
        [
            (When::Read(deleted, 1), put_marker("restoring", "{}")),
            (When::With, put_marker("restored", "nonce")),
            (When::With, Act::Delete(path.clone())),
            (When::Read(current, 1), Act::Put(path, body)),
            (When::With, drop_marker("restoring")),
        ],
    );
    let made = create(&f.args(), &source, "", &f.dest, "").await;
    assert!(made.is_err(), "a backup without the app's actor");
    assert!(latest(&f.dest, "").await.unwrap().is_none());
}

/// Where the app's state is in the middle of being replaced.
const PARTLY: &str = "partly";

/// Every order of another command's writes and of a backup's two looks at the
/// markers, with its listing between them: accepted only if the listing saw the
/// state whole.
#[tokio::test]
async fn no_order_of_a_restore_or_a_delete_beside_a_backup_passes_a_partial_state() {
    let partly = || Act::Put(PARTLY.into(), Vec::new());
    let whole = || Act::Delete(PARTLY.into());
    let restore = |nonce: &str| {
        vec![
            put_marker("restoring", nonce),
            put_marker("restored", nonce),
            partly(),
            whole(),
            drop_marker("restoring"),
        ]
    };
    // Goes on after a crash: its marker is written again, the fence is there.
    let mut resumed = restore("n1");
    resumed.insert(3, put_marker("restored", "n1"));
    // Aborted before anything was replaced: its marker is put back.
    let aborted = vec![
        put_marker("restoring", "n1"),
        put_marker("restored", "n1"),
        put_marker("restored", "before"),
        drop_marker("restoring"),
    ];
    // Into an empty root, aborted while it copied: its marker stays.
    let emptied = restore("n1");
    let then = |first: &[Act], second: &[Act]| [first, second].concat();
    let twice = then(&restore("n1"), &restore("n2"));
    let recreated = vec![
        put_marker("deleted", "t1"),
        partly(),
        // Refused before everything is gone.
        whole(),
        put_marker("recreated", "t1"),
        drop_marker("deleted"),
    ];
    let aborted_then_restored = then(&aborted, &restore("n2"));
    // Requests: four of each look, one listing. An act falls before one of them,
    // or after the last.
    const REQUESTS: usize = 9;
    for (name, acts) in [
        ("a restore", restore("n1")),
        ("a restore resumed", resumed),
        ("a restore aborted", aborted),
        ("a restore into an empty root, aborted", emptied),
        ("a delete and a new life", recreated.clone()),
        ("an abort, then a restore", aborted_then_restored),
        ("two restores", twice),
        (
            "a new life, then a restore",
            then(&recreated, &restore("n1")),
        ),
        (
            "a restore, then a new life",
            then(&restore("n1"), &recreated),
        ),
    ] {
        let mut at = vec![0; acts.len()];
        let (mut orders, mut accepted) = (0, 0);
        'orders: loop {
            let inner = object_store::memory::InMemory::new();
            inner
                .put(&Key::from(format!("{BASE}/restored")), "before".into())
                .await
                .unwrap();
            let when = at.iter().map(|at| When::Request(*at));
            let store = Beside::new(inner, when.zip(acts.iter().cloned()));
            let seen: Store = store.clone();
            orders += 1;
            if let Ok(start) = incarnation(&seen, BASE).await {
                assert_eq!(store.asked.load(Ordering::SeqCst), 4);
                let partial = optional(&seen, PARTLY).await.unwrap().is_some();
                if incarnation(&seen, BASE).await.is_ok_and(|end| end == start) {
                    accepted += 1;
                    assert!(!partial, "{name}: accepted at {at:?}");
                }
            }
            // The next one: `at` never falls, each at most after the last request.
            for i in (0..at.len()).rev() {
                if at[i] < REQUESTS {
                    let next = at[i] + 1;
                    at[i..].fill(next);
                    continue 'orders;
                }
            }
            break;
        }
        assert!(
            accepted > 0 && accepted < orders,
            "{name}: {accepted} of {orders}"
        );
    }
}

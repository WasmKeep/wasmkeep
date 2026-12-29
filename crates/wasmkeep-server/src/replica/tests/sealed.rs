//! A sealed app's uploads (ADR 0051, section 5): the fault tests of the plain
//! ones, on objects that no two sealings make alike.
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::ltx::DbChecksum;

use super::{PutFaults, at_head, changes, faulty};
use crate::cluster::sealing::{Sealing, SealingConfig, Writer};
use crate::replica::{
    COLLECT_BATCH, IdleCollected, Replica, ReplicaError, SegmentId, SnapshotKind, UPLOAD_IDLE,
    snapshot_key,
};
use crate::sealed::{self, Accept, Form, Opened};
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, StateKeys, Use};

/// The app's data keys, in a bucket of their own, and this node's part.
struct Keys {
    store: Arc<dyn ObjectStore>,
    keys: StateKeys,
    secret: SecretsKey,
    sealing: Arc<Sealing>,
}

const fn line(number: u64, oldest: u64, used: Use) -> Current {
    Current {
        number,
        oldest,
        used,
        files: None,
        turn: wasmkeep_cluster::sealed_state::Turn {
            links: None,
            since: None,
        },
    }
}

impl Keys {
    /// Of an app that stands so, with data key 0.
    async fn new(used: Use) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let secret = SecretsKey::generate().unwrap();
        let keys = StateKeys::new(Arc::clone(&store), "", "t", "default");
        let keys = keys.with_floor().await;
        let config = SealingConfig {
            secrets: vec![secret.clone()],
            on: true,
            serves: true,
            ..SealingConfig::default()
        };
        let root = StateRoot::new("", "t", "default");
        let attempt = Duration::from_secs(1);
        let new = Self {
            sealing: Arc::new(Sealing::new(&store, &root, config, attempt)),
            store,
            keys,
            secret,
        };
        new.keys.first(new.secrets()).await.unwrap();
        if used > Use::Unused {
            new.advance(line(0, 0, Use::Unused), line(0, 0, used)).await;
        }
        new.epoch(1).await;
        new
    }

    fn secrets(&self) -> &[SecretsKey] {
        std::slice::from_ref(&self.secret)
    }

    async fn advance(&self, from: Current, to: Current) {
        self.keys.advance(self.secrets(), from, to).await.unwrap();
    }

    /// Takes away the copy of data key `number` under this node's secrets key.
    async fn take_copy(&self, number: u64) {
        let name = format!("{number:016x}.{}", self.secret.id());
        let at = StorePath::from(format!("formats/t/default/state-keys/{name}"));
        self.store.delete(&at).await.unwrap();
    }

    /// The node reads how the app stands.
    async fn epoch(&self, epoch: u64) {
        self.sealing.gate(epoch).await.unwrap();
    }

    fn seals(&self) -> Option<u64> {
        self.sealing.said().1.unwrap().seals
    }

    /// The LTX file in `body`, opened as the object `key` of the actor of `r`,
    /// and the number it is sealed under.
    async fn open(&self, r: &Replica, key: &str, body: &[u8]) -> (u64, Vec<u8>) {
        let Ok(Form::Sealed { number, .. }) = sealed::peek(body) else {
            panic!("{key} is not sealed");
        };
        let data_key = self.keys.read(self.secrets(), number).await.unwrap();
        let name = self.sealing.name_of(&r.address, key);
        let opened = sealed::open(
            [&data_key],
            &name,
            body.to_vec(),
            1 << 30,
            Accept::SealedOnly,
        );
        match opened.unwrap() {
            Opened::Sealed { ltx, .. } => (number, ltx),
            Opened::Plain(_) => panic!("{key} is plain"),
        }
    }
}

/// The objects of the actor's history, by key, with their bodies.
async fn objects(store: &InMemory, r: &Replica) -> Vec<(String, Vec<u8>)> {
    use futures_util::TryStreamExt as _;
    let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
    let mut all = Vec::new();
    for one in listed {
        let body = store.get(&one.location).await.unwrap();
        let body = body.bytes().await.unwrap().to_vec();
        let key = one.location.as_ref().strip_prefix(&r.prefix).unwrap();
        all.push((key.to_owned(), body));
    }
    all
}

async fn sealed(dir: &Path, keys: &Keys, hang: u32, land: u32) -> (Replica, Arc<PutFaults>) {
    let (mut r, store) = faulty(dir, hang, land).await;
    r.sealing = Arc::clone(&keys.sealing);
    (r, store)
}

/// An upload whose first try landed unanswered, or never did, is sent again with
/// the bytes of the first and acknowledged once: sealed again, it would be
/// another writer's.
#[tokio::test]
async fn a_retried_upload_is_the_object_that_landed() {
    let keys = Keys::new(Use::Sealed).await;
    for (hang, land) in [(0, 1), (1, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let (mut r, store) = sealed(dir.path(), &keys, hang, land).await;
        r.ship(&changes(DbChecksum::from_value(7))).await.unwrap();
        assert_eq!(r.head().txid, 2);
        assert!(store.puts.load(SeqCst) > 1, "sent again");
        let all = objects(&store.inner, &r).await;
        let [(key, body)] = all.as_slice() else {
            panic!("{} objects", all.len());
        };
        let (number, ltx) = keys.open(&r, key, body).await;
        assert_eq!(number, 0);
        assert!(ltx.starts_with(b"LTX1"));
    }
    assert_eq!(keys.seals(), Some(0), "nothing is on its way");
}

/// Another holder's object under the same name stays a conflict for a segment.
#[tokio::test]
async fn other_bytes_at_a_segments_name_stay_a_conflict() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut a, store) = sealed(dir.path(), &keys, 0, 0).await;
    a.ship(&changes(DbChecksum::from_value(7))).await.unwrap();
    let before = objects(&store.inner, &a).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut b, _) = sealed(dir.path(), &keys, 0, 0).await;
    b.store = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let shipped = b.ship(&changes(DbChecksum::from_value(7))).await;
    assert!(matches!(shipped, Err(ReplicaError::Exists)), "{shipped:?}");
    assert_eq!(objects(&store.inner, &b).await, before);
}

/// Two holders race for one snapshot name, with the same database and other
/// bytes: one lands, and the other counts it as there.
#[tokio::test]
async fn two_holders_race_for_one_snapshot_name() {
    let keys = Keys::new(Use::Sealed).await;
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let (mut a, store) = sealed(dirs[0].path(), &keys, 0, 0).await;
    let (mut b, _) = sealed(dirs[1].path(), &keys, 0, 0).await;
    b.store = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let (at_a, at_b) = (at_head(&a), at_head(&b));
    let (one, other) = tokio::join!(
        a.ship_snapshot(&at_a, SnapshotKind::Periodic),
        b.ship_snapshot(&at_b, SnapshotKind::Periodic),
    );
    let mut created = [one.unwrap(), other.unwrap()];
    created.sort_unstable();
    assert_eq!(created, [false, true]);
    let all = objects(&store.inner, &a).await;
    assert_eq!(all.len(), 1);
    keys.open(&a, &all[0].0, &all[0].1).await;
}

/// A snapshot that landed after the end of a rotation, or of a conversion, has
/// the name: the app takes it no more. It is not "already there", and an idle
/// pass deletes nothing for it.
#[tokio::test]
async fn a_name_that_an_unreadable_object_has_is_relied_on_by_nobody() {
    for late_is_plain in [false, true] {
        let keys = Keys::new(Use::Sealed).await;
        let dir = tempfile::tempdir().unwrap();
        let (mut r, store) = sealed(dir.path(), &keys, 0, 0).await;
        r.ship(&changes(DbChecksum::from_value(7))).await.unwrap();
        let ltx = at_head(&r).to_ltx(1, r.head().txid, 1).unwrap();
        let key = snapshot_key(r.head());
        let late = if late_is_plain {
            ltx
        } else {
            let old = keys.keys.read(keys.secrets(), 0).await.unwrap();
            sealed::seal(&old, &keys.sealing.name_of(&r.address, &key), ltx).unwrap()
        };
        keys.keys.rotate(keys.secrets(), 0).await.unwrap();
        keys.advance(line(1, 0, Use::Sealed), line(1, 1, Use::SealedOnly))
            .await;
        keys.epoch(2).await;
        let at = StorePath::from(format!("{}{key}", r.prefix));
        store.inner.put(&at, late.into()).await.unwrap();
        let before = objects(&store.inner, &r).await;

        let taken = r.ship_snapshot(&at_head(&r), SnapshotKind::Periodic).await;
        assert!(matches!(taken, Err(ReplicaError::Bucket(_))), "{taken:?}");
        let taken = r
            .ship_snapshot(&at_head(&r), SnapshotKind::AfterDelete)
            .await;
        assert!(matches!(taken, Err(ReplicaError::Bucket(_))), "{taken:?}");
        let pass = r
            .collector()
            .collect_idle(Duration::ZERO, COLLECT_BATCH, &|| false, &|| false)
            .await;
        assert_eq!(pass.unwrap(), IdleCollected::NoSnapshot);
        assert_eq!(objects(&store.inner, &r).await, before);
        // One that the app takes is relied on, as ever.
        store.inner.delete(&at).await.unwrap();
        assert!(
            r.ship_snapshot(&at_head(&r), SnapshotKind::Periodic)
                .await
                .unwrap()
        );
        assert!(
            !r.ship_snapshot(&at_head(&r), SnapshotKind::Periodic)
                .await
                .unwrap()
        );
        let pass = r
            .collector()
            .collect_idle(Duration::ZERO, COLLECT_BATCH, &|| false, &|| false)
            .await;
        assert!(matches!(pass.unwrap(), IdleCollected::Collected { .. }));
    }
}

/// A node reads a later number, or that the app is sealed, while an upload is
/// under way: what follows is sealed under it, and the node says so once the
/// upload has ended, not before.
#[tokio::test]
async fn a_node_says_a_number_once_nothing_older_is_on_its_way() {
    let keys = Keys::new(Use::Unused).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store) = sealed(dir.path(), &keys, 0, 0).await;
    r.upload_idle = UPLOAD_IDLE;
    assert_eq!(keys.seals(), None);
    let steps = [
        (line(0, 0, Use::Unused), line(0, 0, Use::Sealed), None),
        (line(0, 0, Use::Sealed), line(1, 0, Use::Sealed), Some(0)),
    ];
    for (n, (from, to, on_its_way)) in steps.into_iter().enumerate() {
        store.hold_segments(1);
        let sum = r.checksum;
        let change = super::Changes {
            post_apply: DbChecksum::from_value(sum.value() + 2),
            ..changes(sum)
        };
        let puts = store.puts.load(SeqCst);
        let mut shipping = Box::pin(r.ship(&change));
        while store.puts.load(SeqCst) == puts {
            let wait = tokio::time::timeout(Duration::from_millis(5), &mut shipping);
            assert!(wait.await.is_err(), "held");
        }
        if to.number > from.number {
            keys.keys.rotate(keys.secrets(), 0).await.unwrap();
        } else {
            keys.advance(from, to).await;
        }
        keys.epoch(2 + n as u64).await;
        assert_eq!(keys.seals(), on_its_way, "one is on its way");
        store.open_gate();
        shipping.await.unwrap();
        assert_eq!(keys.seals(), Some(to.number));
    }
    let all = objects(&store.inner, &r).await;
    let forms: Vec<_> = all.iter().map(|(_, body)| sealed::peek(body)).collect();
    assert!(matches!(
        forms[..],
        [Ok(Form::Plain), Ok(Form::Sealed { number: 0, .. })]
    ));
}

/// What a witness held goes up as it is, unless the app takes it no more: then
/// it stays where it can still be read.
#[tokio::test]
async fn a_witnesss_bytes_are_passed_on_unchanged_or_not_at_all() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, _) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
    let made = target.seal_now(Writer::Segment, "wal/x".into(), ltx.clone());
    let held = made.unwrap().bytes().to_vec();
    // Until it is sent, the node still has what it is sealed under to send.
    for (body, seals) in [(&held, Some(0)), (&ltx, None), (&vec![7; 32], None)] {
        let passed = target.pass_on("wal/x".into(), body.clone()).unwrap();
        assert_eq!(passed.bytes().as_ref(), body.as_slice());
        assert_eq!(keys.seals(), seals);
        drop(passed);
        assert_eq!(keys.seals(), Some(0));
    }
    keys.keys.rotate(keys.secrets(), 0).await.unwrap();
    keys.advance(line(1, 0, Use::Sealed), line(1, 1, Use::SealedOnly))
        .await;
    keys.epoch(2).await;
    for body in [held, ltx] {
        let passed = target.pass_on("wal/x".into(), body);
        assert!(matches!(passed, Err(ReplicaError::Keys(_))), "{passed:?}");
    }
}

/// An object made before the app took sealed ones only is not sent any more, at
/// whichever attempt: acknowledged, it could be read by nobody.
#[tokio::test]
async fn nothing_that_the_app_takes_no_more_is_sent() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, store) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
    let plain = target.pass_on("wal/plain".into(), ltx.clone()).unwrap();
    let old = target
        .seal_now(Writer::Segment, "wal/old".into(), ltx)
        .unwrap();
    keys.keys.rotate(keys.secrets(), 0).await.unwrap();
    keys.advance(line(1, 0, Use::Sealed), line(1, 1, Use::SealedOnly))
        .await;
    keys.epoch(2).await;
    for object in [plain, old] {
        let sent = target.put_bounded(object.clone(), "segment", None).await;
        assert!(matches!(sent, Err(ReplicaError::Keys(_))), "{sent:?}");
        let sent = target.put_once(object, Duration::from_secs(1)).await;
        assert!(matches!(sent, Err(ReplicaError::Keys(_))), "{sent:?}");
    }
    assert_eq!(store.puts.load(SeqCst), 0);
}

/// A writer's mistake: an object for which a data key was chosen, with the bytes
/// of its LTX file. No request is made of it, also while the app still reads
/// plain history.
#[tokio::test]
async fn an_object_that_is_not_sealed_as_it_was_made_to_be_is_not_sent() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, store) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
    let object = target
        .seal_now(Writer::Segment, "wal/x".into(), ltx.clone())
        .unwrap();
    let bare = object.clone().with_bytes(ltx);
    let sent = target.put_bounded(bare.clone(), "segment", None).await;
    let Err(ReplicaError::Keys(why)) = sent else {
        panic!("{sent:?}");
    };
    assert!(why.contains("wal/x"), "{why}");
    let sent = target.put_once(bare, Duration::from_secs(1)).await;
    assert!(matches!(sent, Err(ReplicaError::Keys(_))), "{sent:?}");
    assert_eq!(store.puts.load(SeqCst), 0);
    target.put_bounded(object, "segment", None).await.unwrap();
}

/// The app is sealed under a key that this node cannot open, found while it held
/// an actor: it writes nothing more, least of all in the clear.
#[tokio::test]
async fn a_node_that_may_not_write_an_app_sends_nothing() {
    let keys = Keys::new(Use::Unused).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store) = sealed(dir.path(), &keys, 0, 0).await;
    r.ship(&changes(DbChecksum::from_value(7))).await.unwrap();
    keys.advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    let other = SecretsKey::generate().unwrap();
    keys.keys.wrap_again(keys.secrets(), &other).await.unwrap();
    keys.take_copy(0).await;
    keys.sealing.gate(2).await.unwrap_err();
    let next = changes(r.checksum);
    let shipped = r.ship(&next).await;
    assert!(matches!(shipped, Err(ReplicaError::Keys(_))), "{shipped:?}");
    assert_eq!(objects(&store.inner, &r).await.len(), 1);
    // The local database is ahead of the bucket for good: this hold is over, as
    // after an upload that failed, whatever the node may do by then.
    assert!(r.failed.is_some());
    r.sealing = Arc::clone(&Keys::new(Use::Unused).await.sealing);
    let again = r.ship(&next).await;
    let Err(ReplicaError::Local(why)) = again else {
        panic!("{again:?}");
    };
    assert!(why.contains("replication stopped"), "{why}");
    assert_eq!(objects(&store.inner, &r).await.len(), 1);
}

/// What a witness holds of an owner that is gone is under the number of before a
/// rotation, or in the clear: the taker seals it again, also when it does not
/// know yet that the oldest number accepted went up. Under the number in use it
/// goes up as it is.
#[tokio::test]
async fn a_tail_goes_up_under_the_number_in_use() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, store) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
    let made = |key: &str| {
        let made = target.seal_now(Writer::Segment, key.into(), ltx.clone());
        made.unwrap().bytes().to_vec()
    };
    let held = made("wal/current");
    target
        .put_tail("wal/current".into(), held.clone())
        .await
        .unwrap();
    let all = objects(&store.inner, &r).await;
    assert_eq!(all, [("wal/current".to_owned(), held)], "as it is");

    let old = [made("wal/lags"), made("wal/after")];
    keys.keys.rotate(keys.secrets(), 0).await.unwrap();
    keys.epoch(2).await;
    let [lags, after] = old;
    target.put_tail("wal/lags".into(), lags).await.unwrap();
    keys.advance(line(1, 0, Use::Sealed), line(1, 1, Use::SealedOnly))
        .await;
    keys.epoch(3).await;
    target.put_tail("wal/after".into(), after).await.unwrap();
    target
        .put_tail("wal/plain".into(), ltx.clone())
        .await
        .unwrap();
    for (key, body) in objects(&store.inner, &r).await {
        let (number, opened) = keys.open(&r, &key, &body).await;
        assert_eq!(number, u64::from(key != "wal/current"), "{key}");
        assert_eq!(opened, ltx, "{key}");
    }
    assert_eq!(keys.seals(), Some(1), "nothing older is on its way");
}

/// The same segment, landed by a taker before this one with bytes of its own, is
/// there: known by its file. Another file under that name stays a conflict, and
/// one that was altered on the witness is not sent.
#[tokio::test]
async fn a_tail_that_landed_in_other_bytes_is_known_by_its_file() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, store) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
    let made = target.seal_now(Writer::Segment, "wal/x".into(), ltx.clone());
    let held = made.unwrap().bytes().to_vec();
    keys.keys.rotate(keys.secrets(), 0).await.unwrap();
    keys.epoch(2).await;
    for _ in 0..2 {
        target.put_tail("wal/x".into(), held.clone()).await.unwrap();
    }
    let before = objects(&store.inner, &r).await;
    assert_eq!(before.len(), 1);
    let other = at_head(&r).to_ltx(1, 1, 2).unwrap();
    let sent = target.put_tail("wal/x".into(), other).await;
    assert!(matches!(sent, Err(ReplicaError::Exists)), "{sent:?}");
    let mut altered = held;
    *altered.last_mut().unwrap() ^= 1;
    let sent = target.put_tail("wal/y".into(), altered).await;
    assert!(matches!(sent, Err(ReplicaError::Restore(_))), "{sent:?}");
    assert_eq!(objects(&store.inner, &r).await, before);
}

/// The same segment is in the bucket, but under a data key that the app takes no
/// more: no reader would open it there, so the tail does not count as landed.
#[tokio::test]
async fn a_tail_in_the_bucket_under_a_number_nobody_takes_has_not_landed() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, store) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
    let made = target.seal_now(Writer::Segment, "wal/x".into(), ltx);
    let held = made.unwrap().bytes().to_vec();
    target.put_tail("wal/x".into(), held.clone()).await.unwrap();
    let before = objects(&store.inner, &r).await;
    keys.keys.rotate(keys.secrets(), 0).await.unwrap();
    let ended = line(1, 1, Use::Sealed);
    keys.advance(line(1, 0, Use::Sealed), ended).await;
    keys.epoch(2).await;
    // Two places say so, one after the other, each in its own words.
    let sent = target.put_tail("wal/x".into(), held.clone()).await;
    assert!(
        matches!(&sent, Err(ReplicaError::Bucket(why)) if why.contains("takes no more")),
        "{sent:?}"
    );
    let same = target.holds("wal/x", held.into()).await;
    assert!(
        matches!(&same, Err(ReplicaError::Restore(why)) if why.contains("takes none below 1")),
        "{same:?}"
    );
    assert_eq!(objects(&store.inner, &r).await, before);
}

/// Every request that writes history is made in `UploadTarget::create`, which
/// refuses what the app does not take: nothing else here may send one. A search
/// of the sources, for what no type can hold.
#[test]
fn nothing_else_writes_to_the_bucket() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut left = vec![src.join("replica.rs"), src.join("replica")];
    let mut found = Vec::new();
    let mut read = 0;
    while let Some(path) = left.pop() {
        // The tests put what they like.
        let name = path.file_stem().unwrap().to_string_lossy();
        if name == "tests" || name.ends_with("_tests") {
            continue;
        }
        if path.is_dir() {
            let entries = std::fs::read_dir(&path).unwrap();
            left.extend(entries.map(|entry| entry.unwrap().path()));
            continue;
        }
        read += 1;
        let text = std::fs::read_to_string(&path).unwrap();
        for line in text.lines() {
            let code = line.split("//").next().unwrap_or_default();
            // However it is called, by a method or by its trait's name.
            let of_a_store = ["put_opts(", "put_multipart", "copy_opts(", "rename_opts("];
            let of_any = [
                "store.put(",
                "store.copy(",
                "store.rename(",
                "Ext::put(",
                "Store::put(",
            ];
            let sends = of_a_store.iter().chain(&of_any);
            if sends.clone().any(|send| code.contains(send)) {
                let file = path.strip_prefix(&src).unwrap().display().to_string();
                found.push((file, code.trim().to_owned()));
            }
        }
    }
    assert!(read > 10, "{read}");
    let one = "let sent = self.store.put_opts(location, payload, opts);";
    assert_eq!(found, [("replica/upload.rs".to_owned(), one.to_owned())]);
}

/// While the next data key is not there yet, the node goes on under the last one
/// it opened, and says that one.
#[tokio::test]
async fn a_node_that_waits_for_a_key_goes_on_under_the_one_before() {
    let keys = Keys::new(Use::Sealed).await;
    keys.keys.rotate(keys.secrets(), 0).await.unwrap();
    keys.take_copy(1).await;
    keys.sealing.read_again(1).await;
    assert!(!keys.sealing.blocked());
    assert_eq!(keys.seals(), Some(0));
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store) = sealed(dir.path(), &keys, 0, 0).await;
    r.ship(&changes(DbChecksum::from_value(7))).await.unwrap();
    let all = objects(&store.inner, &r).await;
    assert_eq!(keys.open(&r, &all[0].0, &all[0].1).await.0, 0);
}

/// An app that is not sealed: byte for byte what its encoder made, whatever this
/// node could do.
#[tokio::test]
async fn an_app_that_is_not_sealed_writes_what_its_encoder_made() {
    for keys in [None, Some(Keys::new(Use::Unused).await)] {
        let dir = tempfile::tempdir().unwrap();
        let (mut r, _) = faulty(dir.path(), 0, 0).await;
        if let Some(keys) = &keys {
            r.sealing = Arc::clone(&keys.sealing);
        }
        let target = r.target();
        assert_eq!(target.room(), 0);
        let ltx = at_head(&r).to_ltx(1, 1, 1).unwrap();
        let object = target
            .seal(Writer::Snapshot, "snapshot/x".into(), ltx.clone())
            .await
            .unwrap();
        assert_eq!(object.bytes().as_ref(), ltx.as_slice());
        assert_eq!(object.key(), "snapshot/x");
    }
}

/// A large file is not held twice: its encoder leaves the room, and it is sealed
/// where it is.
#[tokio::test]
async fn a_large_file_is_sealed_in_its_encoders_buffer() {
    let keys = Keys::new(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let (r, _) = sealed(dir.path(), &keys, 0, 0).await;
    let target = r.target();
    let mut x = 1_u32;
    let page = |n: u32| {
        let noise = (0..65_536).map(|_| {
            x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223 + n);
            (x >> 24) as u8
        });
        noise.collect()
    };
    let mut page = page;
    let all = super::Changes {
        commit: 64,
        page_size: 65_536,
        pages: (1..=64).map(|n| (n, page(n))).collect(),
        pre_apply: DbChecksum::from_value(0),
        post_apply: DbChecksum::from_value(9),
    };
    let ltx = all.to_ltx_with_room(1, 1, 1, target.room()).unwrap();
    assert!(ltx.len() > 4 << 20);
    assert_eq!(target.room(), sealed::OVERHEAD);
    assert!(ltx.capacity() >= ltx.len() + sealed::OVERHEAD);
    let at = ltx.as_ptr();
    let object = target
        .seal(Writer::Snapshot, "snapshot/x".into(), ltx)
        .await
        .unwrap();
    assert_eq!(object.bytes().as_ptr(), at, "copied");
    keys.open(&r, "snapshot/x", object.bytes()).await;
}

/// The name an object goes to is the one it was sealed as.
#[tokio::test]
async fn every_kind_of_snapshot_and_segment_opens_as_what_it_is() {
    let keys = Keys::new(Use::SealedOnly).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut r, store) = sealed(dir.path(), &keys, 0, 0).await;
    r.ship(&changes(DbChecksum::from_value(7))).await.unwrap();
    r.ship_snapshot(&at_head(&r), SnapshotKind::AfterDelete)
        .await
        .unwrap();
    let next = super::Changes {
        post_apply: DbChecksum::from_value(11),
        ..changes(r.checksum)
    };
    r.ship_reset(next).await.unwrap();
    let job = r.start_periodic_snapshot(at_head(&r), None).await.unwrap();
    job.run().await;
    let all = objects(&store.inner, &r).await;
    assert_eq!(all.len(), 4);
    for (key, body) in &all {
        keys.open(&r, key, body).await;
    }
    let head = SegmentId {
        generation: 1,
        txid: 3,
    };
    assert_eq!(r.head(), head);
}

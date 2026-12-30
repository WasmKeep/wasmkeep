//! A sealed app (ADR 0051) read without a lease: with its secrets key,
//! without one, and with another; whole, mixed, altered, and with what says
//! that it is sealed gone.
use super::*;
use crate::sealed::{self, ObjectName};
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, StateKeys, Use};
use std::sync::Mutex;

/// What the fixture's actor stores: in no error, whatever happens.
const MARKER: &str = "the-patients-name";
const ENCODED: &str = "a%25%20b";

fn segment(txid: u64) -> String {
    segment_key(&Segment {
        id: id(1, txid),
        parent_generation: 1,
    })
}

fn first() -> String {
    snapshot_key(id(1, 1))
}

/// The kinds of request that are refused, and the error they get.
type Refusal = (&'static [&'static str], fn() -> object_store::Error);

/// The bucket, and every request made of it: `GET key` or `LIST prefix`. A
/// reader makes no other.
#[derive(Debug)]
struct Log {
    inner: Arc<dyn ObjectStore>,
    /// For keys under `state-keys/`.
    refuses: Mutex<Option<Refusal>>,
    asked: Mutex<Vec<String>>,
}
impl Log {
    fn of(inner: &Arc<dyn ObjectStore>) -> (Arc<dyn ObjectStore>, Arc<Self>) {
        Self::refusing(inner, None)
    }
    fn refusing(
        inner: &Arc<dyn ObjectStore>,
        refuses: Option<Refusal>,
    ) -> (Arc<dyn ObjectStore>, Arc<Self>) {
        let log = Arc::new(Self {
            inner: Arc::clone(inner),
            refuses: Mutex::new(refuses),
            asked: Mutex::default(),
        });
        (log.clone(), log)
    }
    fn note(&self, what: &str, key: &str) {
        self.asked.lock().unwrap().push(format!("{what} {key}"));
    }
    fn refused(&self, what: &str, key: &str) -> Option<object_store::Error> {
        let (kinds, error) = (*self.refuses.lock().unwrap())?;
        (kinds.contains(&what) && key.contains("/state-keys")).then(error)
    }
    fn taken(&self) -> Vec<String> {
        let mut asked = std::mem::take(&mut *self.asked.lock().unwrap());
        asked.sort();
        asked
    }
}
impl std::fmt::Display for Log {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Log")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Log {
    async fn put_opts(
        &self,
        _: &StorePath,
        _: PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("a reader wrote")
    }
    async fn put_multipart_opts(
        &self,
        _: &StorePath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("a reader wrote")
    }
    async fn get_opts(
        &self,
        path: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.note("GET", path.as_ref());
        if let Some(e) = self.refused("GET", path.as_ref()) {
            return Err(e);
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        panic!("a reader deleted")
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        let at = prefix.map_or("", |p| p.as_ref());
        self.note("LIST", at);
        if let Some(e) = self.refused("LIST", at) {
            return futures_util::stream::iter([Err(e)]).boxed();
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        _: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        panic!("not a reader's listing")
    }
    async fn copy_opts(
        &self,
        _: &StorePath,
        _: &StorePath,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("a reader copied")
    }
}

/// An actor of three transactions, and its app's data keys.
struct App {
    f: Fixture,
    key: SecretsKey,
    keys: StateKeys,
}

impl App {
    /// Not sealed, and without a data key.
    async fn plain() -> Self {
        let mut f = Fixture::new().await;
        let marked = format!("CREATE TABLE marked AS SELECT '{MARKER}' AS v");
        f.db.exec(&marked, &[]).unwrap();
        f.increment(1, 2, 1, 200).await;
        f.increment(1, 3, 1, 300).await;
        let keys = StateKeys::new(Arc::clone(&f.store), "prefix", "acme", "shop");
        Self {
            f,
            key: SecretsKey::generate().unwrap(),
            keys: keys.with_floor().await,
        }
    }

    /// Every object sealed under data key 0, the app as `used` says.
    async fn sealed(used: Use) -> Self {
        let app = Self::plain().await;
        app.keys.first(&app.own()).await.unwrap();
        app.advance(0, 0, used).await;
        for object in [first(), segment(2), segment(3)] {
            app.seal(&object, 0).await;
        }
        app
    }

    fn own(&self) -> Vec<SecretsKey> {
        vec![self.key.clone()]
    }

    async fn advance(&self, number: u64, oldest: u64, used: Use) {
        let from = self.keys.current().await.unwrap().unwrap();
        let to = Current {
            number,
            oldest,
            used,
            files: None,
            turn: wasmkeep_cluster::sealed_state::Turn::default(),
        };
        self.keys.advance(&self.own(), from, to).await.unwrap();
    }

    fn name(&self, object: &str) -> ObjectName {
        ObjectName::history(&self.f.root, "c", ENCODED, object)
    }

    async fn body(&self, object: &str) -> Vec<u8> {
        let found = self.f.store.get(&self.f.key(object)).await.unwrap();
        found.bytes().await.unwrap().to_vec()
    }

    async fn seal(&self, object: &str, number: u64) {
        let key = self.keys.read(&self.own(), number).await.unwrap();
        let sealed = sealed::seal(&key, &self.name(object), self.body(object).await).unwrap();
        self.f.put(object, sealed).await;
    }

    /// Puts the plain file of an object sealed under data key 0 back.
    async fn unseal(&self, object: &str) {
        self.put_plain(object, 0).await;
    }

    async fn put_plain(&self, object: &str, number: u64) {
        let key = self.keys.read(&self.own(), number).await.unwrap();
        let body = self.body(object).await;
        let accept = sealed::Accept::SealedOnly;
        match sealed::open([&key], &self.name(object), body, 1 << 20, accept).unwrap() {
            Opened::Sealed { ltx, .. } => self.f.put(object, ltx).await,
            Opened::Plain(_) => panic!("was plain"),
        }
    }

    async fn flip(&self, object: &str, at: usize) {
        let mut body = self.body(object).await;
        body[at] ^= 1;
        self.f.put(object, body).await;
    }

    fn state_key(&self, name: &str) -> StorePath {
        StorePath::from(format!("prefix/formats/acme/shop/state-keys/{name}"))
    }

    async fn forget(&self, name: &str) {
        self.f.store.delete(&self.state_key(name)).await.unwrap();
    }

    async fn line(&self) -> bytes::Bytes {
        let line = self.f.store.get(&self.state_key("current")).await.unwrap();
        line.bytes().await.unwrap()
    }

    async fn put_line(&self, line: impl Into<bytes::Bytes>) {
        let at = self.state_key("current");
        let line: bytes::Bytes = line.into();
        self.f.store.put(&at, line.into()).await.unwrap();
    }

    async fn read_from(
        &self,
        store: &Arc<dyn ObjectStore>,
        secrets: &[SecretsKey],
        point: Point,
    ) -> Result<(i64, Export), Error> {
        let opener = Opener::new(store, &self.f.root, secrets.to_vec());
        self.read_with(store, &opener, point).await
    }

    /// An export: the count it holds, or its error, which left no file behind
    /// and shows nothing of what the actor stores.
    async fn read_with(
        &self,
        store: &Arc<dyn ObjectStore>,
        opener: &Opener,
        point: Point,
    ) -> Result<(i64, Export), Error> {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.db");
        let options = Options {
            max_bytes: 1 << 20,
            opener: Some(opener),
            ..Default::default()
        };
        let (root, actor) = (&self.f.root, &self.f.actor);
        let read = export_with_options(store, root, actor, point, &out, options).await;
        let left = std::fs::read_dir(dir.path()).unwrap().count();
        let read = read.inspect_err(|e| {
            assert_eq!(left, 0, "a file was left: {e}");
            let shown = format!("{e} {e:?} {opener:?}");
            assert!(!shown.contains(MARKER), "{shown}");
            assert!(!shown.contains("SQLite format"), "{shown}");
        })?;
        assert_eq!(left, 1);
        let rows = readonly::query(&out, "SELECT n FROM items").unwrap();
        let SqlValue::Integer(n) = rows.values[0][0] else {
            panic!("not integer")
        };
        Ok((n, read))
    }

    async fn head(&self, secrets: &[SecretsKey]) -> Result<i64, Error> {
        let read = self.read_from(&self.f.store, secrets, Point::Head).await;
        read.map(|(n, _)| n)
    }

    /// The head, through a bucket whose listing and reads differ in ETags,
    /// and the GETs it took.
    async fn copied(&self, secrets: &[SecretsKey]) -> (Result<i64, Error>, usize) {
        let store = Arc::new(CopiedTags::new(&self.f.store));
        let seen: Arc<dyn ObjectStore> = store.clone();
        let read = self.read_from(&seen, secrets, Point::Head).await;
        let gets = store.gets.load(std::sync::atomic::Ordering::SeqCst);
        (read.map(|(n, _)| n), gets)
    }
}

/// Corrupt, saying each of `words`.
#[track_caller]
fn corrupt(read: Result<i64, Error>, words: &[&str]) {
    let Err(Error::Corrupt(why)) = read else {
        panic!("not corrupt: {read:?}")
    };
    for word in words {
        assert!(why.contains(word), "{word}: {why}");
    }
}

/// The app refused, saying each of `words` and where its keys belong.
#[track_caller]
fn refused(read: Result<i64, Error>, words: &[&str]) {
    let Err(Error::Refused(why) | Error::Denied(why)) = read else {
        panic!("not refused: {read:?}")
    };
    for word in words
        .iter()
        .chain(&["prefix/formats/acme/shop/state-keys/"])
    {
        assert!(why.contains(word), "{word}: {why}");
    }
}

#[tokio::test]
async fn a_sealed_app_is_read_with_its_key_and_refused_naming_it_without() {
    for used in [Use::Sealed, Use::SealedOnly] {
        let app = App::sealed(used).await;
        let own = app.own();
        let store = &app.f.store;
        assert_eq!(app.head(&own).await.unwrap(), 3);
        let (n, at) = app.read_from(store, &own, Point::Txid(2)).await.unwrap();
        assert_eq!((n, at.timestamp_ms), (2, 200));
        let (n, _) = app.read_from(store, &own, Point::At(299)).await.unwrap();
        assert_eq!(n, 2);
        assert_eq!(app.copied(&own).await.0.unwrap(), 3);

        let other = SecretsKey::generate().unwrap();
        for given in [vec![], vec![other.clone()]] {
            for read in [app.head(&given).await, app.copied(&given).await.0] {
                let e = read.unwrap_err();
                assert!(matches!(e, Error::NeedsKey { .. }), "{e:?}");
                assert!(e.to_string().contains(app.key.id()), "{e}");
                let named = e.to_string().contains(other.id());
                assert_eq!(named, !given.is_empty(), "{e}");
            }
        }
        // Both files of a key change, in either order.
        for given in [[&other, &app.key], [&app.key, &other]] {
            let given = given.map(Clone::clone);
            assert_eq!(app.head(&given).await.unwrap(), 3);
        }
        // Without an opener at all: as without a key.
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.db");
        let read = export(store, &app.f.root, &app.f.actor, Point::Head, &out, 1 << 20).await;
        assert!(matches!(read, Err(Error::NeedsKey { .. })), "{read:?}");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

/// The feed's reader, and the one of capture times.
#[tokio::test]
async fn the_other_two_readers_open_with_the_same_opener() {
    let app = App::sealed(Use::SealedOnly).await;
    let store = &app.f.store;
    let at = format!("{}/", app.f.root.bucket_key(Family::History, "c/a%25%20b"));
    let listed = list_objects(store, &at).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let feed = async |opener: &Opener, file: &str| {
        let (out, listed) = (dir.path().join(file), listed.clone());
        let gate = &standing::Gate::Shut;
        export_from_listing(store, opener, "c", ENCODED, gate, listed, &out, 1 << 20).await
    };
    let opener = Opener::new(store, &app.f.root, app.own());
    let (read, _) = feed(&opener, "feed.db").await.unwrap();
    assert_eq!((read.position, read.timestamp_ms), (id(1, 3), 300));
    let keyless = Opener::new(store, &app.f.root, Vec::new());
    let read = feed(&keyless, "none.db").await;
    assert!(matches!(read, Err(Error::NeedsKey { .. })), "{read:?}");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

    let object = segment(2);
    let of = async |encoded: &str| {
        let of = ("c", encoded, object.as_str());
        read_object(store, &opener, of, &listed[&object], 1 << 20).await
    };
    let ltx = of(ENCODED).await.unwrap();
    check_object(&ltx, id(1, 2), false).unwrap();
    // The name is the caller's, not the one of the key it was read at.
    let other = of("someone-else").await;
    assert!(matches!(other, Err(Error::Corrupt(_))), "{other:?}");
}

/// Requests, one by one: an app that is not sealed costs one small read more
/// than before, and a listing only when a secrets key is given. The app's upgrade floor is
/// read beside that: whether it goes by its ownership records.
#[tokio::test]
async fn an_app_that_is_not_sealed_costs_one_small_read() {
    let app = App::plain().await;
    let history = |object: &str| format!("GET {}", app.f.key(object));
    // As before the opener.
    let mut asked = vec![
        "GET prefix/state/acme/shop/owners/c/a%2525%2520b".to_owned(),
        history(&first()),
        history(&segment(2)),
        history(&segment(3)),
        history(&segment(3)), // its capture stamp
        "LIST prefix/state/acme/shop/actors/c/a%2525%2520b".to_owned(),
    ];
    asked.push(format!("GET {}", app.state_key("current")));
    asked.push("GET prefix/formats/acme/shop/floor".to_owned());
    asked.sort();
    let (store, log) = Log::of(&app.f.store);
    let (n, _) = app.read_from(&store, &[], Point::Head).await.unwrap();
    assert_eq!((n, log.taken()), (3, asked.clone()));

    // With a key, `current` absent is checked: nothing beside it.
    let (n, _) = app
        .read_from(&store, &app.own(), Point::Head)
        .await
        .unwrap();
    let mut checked = asked.clone();
    checked.push("LIST prefix/formats/acme/shop/state-keys".into());
    checked.sort();
    assert_eq!((n, log.taken()), (3, checked));

    // Its first key being drawn, then there and not used: read as before,
    // without a key too.
    app.put_line("none\n").await;
    assert_eq!(app.head(&[]).await.unwrap(), 3);
    app.keys.first(&app.own()).await.unwrap();
    let (n, _) = app.read_from(&store, &[], Point::Head).await.unwrap();
    assert_eq!((n, log.taken()), (3, asked));
    assert_eq!(app.head(&app.own()).await.unwrap(), 3);
    // Another key cannot check the line, and does not take its word.
    let other = SecretsKey::generate().unwrap();
    let read = app.head(&[other]).await;
    assert!(matches!(read, Err(Error::NeedsKey { .. })), "{read:?}");
}

/// A sealed app: its line, its data key and the key's reservation, once each
/// however many objects are opened.
#[tokio::test]
async fn a_sealed_app_costs_three_small_reads() {
    let app = App::sealed(Use::Sealed).await;
    let (store, log) = Log::of(&app.f.store);
    app.read_from(&store, &app.own(), Point::Head)
        .await
        .unwrap();
    let asked = log.taken();
    let of_keys = asked.iter().filter(|r| r.contains("state-keys")).count();
    assert_eq!((of_keys, asked.len()), (3, 7 + 3), "{asked:?}");
    assert_eq!(asked.iter().filter(|r| r.starts_with("LIST")).count(), 1);

    // An older data key, for three objects: its copy and its reservation.
    app.keys.rotate(&app.own(), 0).await.unwrap();
    app.read_from(&store, &app.own(), Point::Head)
        .await
        .unwrap();
    let asked = log.taken();
    let of_keys = asked.iter().filter(|r| r.contains("state-keys")).count();
    assert_eq!((of_keys, asked.len()), (5, 7 + 5), "{asked:?}");
}

/// A refused app is refused first: where a file would have gone is not even
/// looked at.
#[tokio::test]
async fn a_refusal_comes_before_any_file() {
    let app = App::sealed(Use::Sealed).await;
    let (store, root, actor) = (&app.f.store, &app.f.root, &app.f.actor);
    let dir = tempfile::tempdir().unwrap();
    let nowhere = dir.path().join("nowhere");
    let out = dir.path().join("out.db");
    let options = Options {
        tmpdir: Some(&nowhere),
        ..Default::default()
    };
    let read = export_with_options(store, root, actor, Point::Head, &out, options).await;
    assert!(matches!(read, Err(Error::NeedsKey { .. })), "{read:?}");
    let keyless = Opener::new(store, root, Vec::new());
    let (listed, out) = (BTreeMap::new(), nowhere.join("out.db"));
    let gate = &standing::Gate::Shut;
    let read =
        export_from_listing(store, &keyless, "c", ENCODED, gate, listed, &out, 1 << 20).await;
    assert!(matches!(read, Err(Error::NeedsKey { .. })), "{read:?}");
}

/// Replaced since the listing, by one that does not open: stale, to be listed
/// again, and not corrupt on the word of an old listing.
#[tokio::test]
async fn a_replaced_object_is_stale_before_it_is_corrupt() {
    let app = App::sealed(Use::Sealed).await;
    let store: Arc<dyn ObjectStore> = Arc::new(CopiedTags::new(&app.f.store));
    let at = format!("{}/", app.f.root.bucket_key(Family::History, "c/a%25%20b"));
    let object = segment(2);
    let listed = list_objects(&store, &at).await.unwrap();
    app.flip(&object, 100).await;
    let opener = Opener::new(&store, &app.f.root, app.own());
    let of = ("c", ENCODED, object.as_str());
    let read = read_object(&store, &opener, of, &listed[&object], 1 << 20).await;
    assert!(matches!(read, Err(Error::Stale(_))), "{read:?}");
    let listed = list_objects(&store, &at).await.unwrap();
    let read = read_object(&store, &opener, of, &listed[&object], 1 << 20).await;
    assert!(matches!(read, Err(Error::Corrupt(_))), "{read:?}");
}

#[tokio::test]
async fn a_mixed_history_is_read_until_plain_objects_are_refused() {
    let app = App::sealed(Use::Sealed).await;
    let own = app.own();
    app.unseal(&first()).await;
    app.unseal(&segment(3)).await;
    assert_eq!(app.head(&own).await.unwrap(), 3);
    assert_eq!(app.copied(&own).await.0.unwrap(), 3);
    // Without a key, not even an actor that is all plain.
    app.unseal(&segment(2)).await;
    assert!(matches!(app.head(&[]).await, Err(Error::NeedsKey { .. })));
    app.seal(&segment(2), 0).await;

    app.advance(0, 0, Use::SealedOnly).await;
    corrupt(app.head(&own).await, &["plain LTX file"]);
    corrupt(app.copied(&own).await.0, &["plain LTX file"]);
    app.seal(&segment(3), 0).await;
    corrupt(app.head(&own).await, &["plain LTX file", &first()]);
    app.seal(&first(), 0).await;
    assert_eq!(app.head(&own).await.unwrap(), 3);
}

/// Said to be altered at the first read, and never missing, on a bucket whose
/// listing cannot be trusted for ETags too.
#[tokio::test]
async fn an_altered_object_is_altered_and_not_missing() {
    let object = segment(2);
    let parts = [
        ("the magic", 0),
        ("the form", 7),
        ("the data key number", 15),
        ("the data key id", 20),
        ("the salt", 40),
        ("the content", 100),
    ];
    for (what, at) in parts {
        let app = App::sealed(Use::Sealed).await;
        app.flip(&object, at).await;
        let read = app.head(&app.own()).await;
        println!("{what}: {}", read.as_ref().unwrap_err());
        corrupt(read, &[&object]);
        let (read, gets) = app.copied(&app.own()).await;
        corrupt(read, &[&object]);
        // Each object twice, the stamp's twice, and the small ones: it was
        // not read again and again.
        assert!(gets < 16, "{what}: {gets} GETs");
    }
    // In place of another object of the same actor.
    let app = App::sealed(Use::Sealed).await;
    app.f.put(&segment(3), app.body(&object).await).await;
    corrupt(app.head(&app.own()).await, &["does not open"]);
    // Cut short.
    let app = App::sealed(Use::Sealed).await;
    let cut = app.body(&object).await[..70].to_vec();
    app.f.put(&object, cut).await;
    corrupt(app.head(&app.own()).await, &["cut short"]);
    // Of an app that is not sealed.
    let app = App::plain().await;
    app.flip(&object, app.body(&object).await.len() - 1).await;
    corrupt(app.head(&[]).await, &[]);
    corrupt(app.copied(&[]).await.0, &[&object, "checksum"]);
}

/// What a reader of this version makes of a sealed object without the key:
/// the four decoders, and an app that nothing says is sealed.
#[tokio::test]
async fn a_sealed_object_where_nothing_says_so_refuses_the_app() {
    let mut looks = b"WKSEAL\x00\x01".to_vec();
    looks.extend((0..400).map(|i| (i * 31 % 251) as u8));
    assert!(ltx::decode(&looks).is_err());
    assert!(ltx::visit(&looks, |_| Ok::<_, ()>(()), |_, _| Ok(())).is_err());
    assert!(ltx::Header::decode(&looks[..ltx::HEADER_SIZE]).is_err());
    let checked = check_object(&looks, id(1, 3), false);
    assert!(matches!(checked, Err(Error::Corrupt(_))), "{checked:?}");

    // Never sealed, and one put there: whole, cut short, of a later form.
    let object = segment(3);
    let mut later = looks.clone();
    later[7] = 9;
    for body in [looks.clone(), looks[..20].to_vec(), later] {
        let app = App::plain().await;
        app.f.put(&object, body).await;
        for given in [vec![], app.own()] {
            refused(app.head(&given).await, &[&object, "is sealed"]);
            let (read, gets) = app.copied(&given).await;
            refused(read, &[&object]);
            assert!(gets < 16, "{gets} GETs");
        }
        // A point before it does not read it.
        let store = &app.f.store;
        let (n, _) = app.read_from(store, &[], Point::Txid(2)).await.unwrap();
        assert_eq!(n, 2);
    }
}

#[tokio::test]
async fn an_app_whose_keys_or_line_are_gone_is_refused() {
    // The line of before it was sealed, which is authentic.
    let app = App::plain().await;
    app.keys.first(&app.own()).await.unwrap();
    let unused = app.line().await;
    app.advance(0, 0, Use::SealedOnly).await;
    app.seal(&segment(3), 0).await;
    let whole = app.line().await;
    for line in ["none\n".into(), unused] {
        app.put_line(line).await;
        for given in [vec![], app.own()] {
            refused(app.head(&given).await, &["is sealed", &segment(3)]);
        }
    }
    // Altered: whoever holds the key sees it.
    let mut altered = whole.to_vec();
    altered[40] ^= 1;
    app.put_line(altered).await;
    let read = app.head(&app.own()).await;
    assert!(matches!(read, Err(Error::Refused(_))), "{read:?}");

    app.forget("current").await;
    let gone = "current is missing";
    refused(app.head(&[]).await, &[gone, "is sealed", &segment(3)]);
    refused(app.head(&app.own()).await, &[gone]);
    // With a key it is seen before any object, so an actor that is all plain
    // is refused too.
    app.unseal(&segment(3)).await;
    refused(app.head(&app.own()).await, &[gone]);

    let app = App::sealed(Use::SealedOnly).await;
    let number = format!("{:016x}", 0);
    app.forget(&format!("{number}.{}", app.key.id())).await;
    let read = app.head(&app.own()).await;
    assert!(matches!(read, Err(Error::Refused(_))), "{read:?}");
    let read = app.head(&[]).await;
    assert!(matches!(read, Err(Error::Refused(_))), "{read:?}");
    // All of them.
    app.forget("current").await;
    app.forget(&format!("{number}.id")).await;
    for given in [vec![], app.own()] {
        refused(app.head(&given).await, &["is sealed"]);
        refused(app.copied(&given).await.0, &["is sealed"]);
    }
}

#[tokio::test]
async fn data_keys_change_under_a_reader() {
    let app = App::sealed(Use::Sealed).await;
    let own = app.own();
    let store = &app.f.store;
    let opener = Opener::new(store, &app.f.root, own.clone());
    assert!(opener.look().await.unwrap());
    let old = app.line().await;
    // Drawn, and used, since the look.
    app.keys.rotate(&own, 0).await.unwrap();
    app.unseal(&segment(3)).await;
    app.seal(&segment(3), 1).await;
    let (n, _) = app.read_with(store, &opener, Point::Head).await.unwrap();
    assert_eq!(n, 3);

    // The line from before put back: what is sealed later says so.
    let now = app.line().await;
    app.put_line(old.clone()).await;
    refused(app.head(&own).await, &["an older one was put back"]);
    // Not on the word of an altered object.
    app.flip(&segment(3), 100).await;
    corrupt(app.head(&own).await, &["altered"]);
    app.flip(&segment(3), 100).await;
    app.put_line(now).await;
    assert_eq!(app.head(&own).await.unwrap(), 3);

    // An opener that saw the later line says that it went back.
    let opener = Opener::new(store, &app.f.root, own.clone());
    opener.look().await.unwrap();
    app.keys.rotate(&own, 1).await.unwrap();
    let last = app.line().await;
    let sealed = app.body(&segment(3)).await;
    app.put_plain(&segment(3), 1).await;
    app.seal(&segment(3), 2).await;
    app.put_line(old).await;
    let read = app.read_with(store, &opener, Point::Head).await;
    refused(read.map(|(n, _)| n), &["went back"]);
    app.put_line(last).await;
    app.f.put(&segment(3), sealed).await;

    // Retired: what is under the number before is refused.
    app.advance(2, 1, Use::Sealed).await;
    corrupt(app.head(&own).await, &["under data key 0", "none below 1"]);
}

/// Sealed since the look: read by whoever holds the key, refused to others.
#[tokio::test]
async fn an_app_sealed_under_a_reader() {
    let app = App::plain().await;
    let store = &app.f.store;
    let [with, without] = [app.own(), Vec::new()].map(|keys| Opener::new(store, &app.f.root, keys));
    assert!(!with.look().await.unwrap() && !without.look().await.unwrap());
    app.keys.first(&app.own()).await.unwrap();
    app.advance(0, 0, Use::Sealed).await;
    app.seal(&segment(3), 0).await;
    let (n, _) = app.read_with(store, &with, Point::Head).await.unwrap();
    assert_eq!(n, 3);
    let read = app.read_with(store, &without, Point::Head).await;
    assert!(matches!(read, Err(Error::NeedsKey { .. })), "{read:?}");
}

fn denied() -> object_store::Error {
    object_store::Error::PermissionDenied {
        path: "x".into(),
        source: "403".into(),
    }
}

/// Credentials for the history alone, as before there was anything else to
/// read: an app that is not sealed is read, with a warning; a sealed object
/// refuses the app, for both reasons; and with a key it is an error.
#[tokio::test]
async fn credentials_for_the_history_alone_read_an_app_that_is_not_sealed() {
    let folder = "prefix/formats/acme/shop/state-keys/";
    let both: &'static [&'static str] = &["GET", "LIST"];
    let plain = App::plain().await;
    let (store, log) = Log::refusing(&plain.f.store, Some((both, denied)));
    let opener = Opener::new(&store, &plain.f.root, Vec::new());
    let (n, _) = plain.read_with(&store, &opener, Point::Head).await.unwrap();
    assert_eq!(n, 3);
    let warning = opener.warning().await.unwrap();
    assert!(warning.contains(folder), "{warning}");
    assert!(warning.contains("was not checked"), "{warning}");
    let asked = log.taken();
    assert_eq!(asked.len(), 8, "one request more, as with them: {asked:?}");
    let read = plain.read_from(&store, &plain.own(), Point::Head).await;
    refused(read.map(|(n, _)| n), &["may not read"]);
    // They may read it: nothing to warn of, but of a key for nothing.
    for (given, words) in [
        (vec![], None),
        (plain.own(), Some("a secrets key was given")),
    ] {
        let opener = Opener::new(&plain.f.store, &plain.f.root, given);
        opener.look().await.unwrap();
        let warning = opener.warning().await;
        assert_eq!(warning.is_some(), words.is_some());
        assert!(
            warning
                .unwrap_or_default()
                .contains(words.unwrap_or_default())
        );
    }

    // Sealed-only, which nobody can tell: a plain part of it is read.
    let sealed = App::sealed(Use::SealedOnly).await;
    let (store, _) = Log::refusing(&sealed.f.store, Some((both, denied)));
    let read = sealed.read_from(&store, &[], Point::Head).await;
    let words = [
        &segment(3),
        "is sealed",
        "no secrets key was given",
        "may not read",
    ];
    refused(read.map(|(n, _)| n), &words);
    for object in [first(), segment(2), segment(3)] {
        sealed.unseal(&object).await;
    }
    let (n, _) = sealed.read_from(&store, &[], Point::Head).await.unwrap();
    assert_eq!(n, 3);

    // Only the listing denied: the line says that the app is sealed, or
    // nothing does and an object is.
    let list: &'static [&'static str] = &["LIST"];
    let (store, _) = Log::refusing(&sealed.f.store, Some((list, denied)));
    let read = sealed.read_from(&store, &[], Point::Head).await;
    let words = ["is encrypted in the bucket", "may not list"];
    refused(read.map(|(n, _)| n), &words);
    sealed.seal(&segment(3), 0).await;
    sealed.forget("current").await;
    let read = sealed.read_from(&store, &[], Point::Head).await;
    refused(read.map(|(n, _)| n), &["is sealed", "may not read"]);
}

/// Denied at the second look only, which a sealed object asks for: the app is
/// refused, with a key too, and not that object alone.
#[tokio::test]
async fn a_denial_at_the_second_look_refuses_the_app() {
    let app = App::plain().await;
    let (store, log) = Log::of(&app.f.store);
    for (sealed, given) in [(false, vec![]), (true, app.own())] {
        let opener = Opener::new(&store, &app.f.root, given);
        *log.refuses.lock().unwrap() = None;
        assert!(!opener.look().await.unwrap());
        if !sealed {
            app.keys.first(&app.own()).await.unwrap();
            app.advance(0, 0, Use::Sealed).await;
            app.seal(&segment(3), 0).await;
            app.forget("current").await;
            app.forget(&format!("{:016x}.id", 0)).await;
            app.forget(&format!("{:016x}.{}", 0, app.key.id())).await;
        }
        *log.refuses.lock().unwrap() = Some((&["GET", "LIST"], denied));
        let read = app.read_with(&store, &opener, Point::Head).await;
        refused(
            read.map(|(n, _)| n),
            &[&segment(3), "is sealed", "may not read"],
        );
    }
}

/// A number that was in use, and whose copies are gone, is a key that is lost
/// and not an altered object: every object under it would say the same.
#[tokio::test]
async fn a_lost_data_key_refuses_the_app() {
    let app = App::sealed(Use::Sealed).await;
    app.keys.rotate(&app.own(), 0).await.unwrap();
    app.forget(&format!("{:016x}.{}", 0, app.key.id())).await;
    let read = app.head(&app.own()).await;
    refused(read, &[&segment(3), "has no wrapped copy left"]);
    // Not even reserved: altered, for all this can tell.
    app.forget(&format!("{:016x}.id", 0)).await;
    corrupt(
        app.head(&app.own()).await,
        &[&segment(3), "data key 0 is missing"],
    );
}

/// Any other failure to read how the app stands is an error, not an app that
/// is not sealed.
#[tokio::test]
async fn only_a_denied_permission_passes() {
    let failures: [fn() -> object_store::Error; 2] = [
        || object_store::Error::Generic {
            store: "S3",
            source: "503".into(),
        },
        || object_store::Error::Unauthenticated {
            path: "x".into(),
            source: "401".into(),
        },
    ];
    let app = App::plain().await;
    for failure in failures {
        let (store, _) = Log::refusing(&app.f.store, Some((&["GET"], failure)));
        for given in [vec![], app.own()] {
            let read = app.read_from(&store, &given, Point::Head).await;
            assert!(matches!(read, Err(Error::Bucket(_))), "{read:?}");
        }
    }
}

/// The cap is the LTX file's, sealed or not.
#[tokio::test]
async fn a_sealed_object_may_be_longer_by_what_sealing_adds() {
    let app = App::sealed(Use::Sealed).await;
    let store = &app.f.store;
    let at = format!("{}/", app.f.root.bucket_key(Family::History, "c/a%25%20b"));
    let listed = list_objects(store, &at).await.unwrap();
    let object = segment(2);
    let sealed = listed[&object].size;
    let opener = Opener::new(store, &app.f.root, app.own());
    for (cap, fits) in [(sealed - 80, true), (sealed - 81, false)] {
        let of = ("c", ENCODED, object.as_str());
        match read_object(store, &opener, of, &listed[&object], cap).await {
            Ok(ltx) => assert!(fits && ltx.len() as u64 == cap),
            Err(e) => assert!(!fits && matches!(e, Error::Corrupt(_)), "{e}"),
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn an_export_is_for_its_owner_alone() {
    use std::os::unix::fs::PermissionsExt as _;
    let app = App::sealed(Use::Sealed).await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.db");
    let opener = Opener::new(&app.f.store, &app.f.root, app.own());
    let options = Options {
        opener: Some(&opener),
        ..Default::default()
    };
    let (root, actor) = (&app.f.root, &app.f.actor);
    export_with_options(&app.f.store, root, actor, Point::Head, &out, options)
        .await
        .unwrap();
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&out), 0o600);
    assert_eq!(mode(scratch_in(dir.path()).unwrap().path()), 0o700);
}

/// Objects a backup holds already, by what it says of them: what they are sealed
/// under must open, as if they were read again; in the live app a plain one,
/// or one below the oldest number, is refused as it is when it is read.
#[tokio::test]
async fn an_object_is_accounted_for_by_what_a_backup_says_of_it() {
    let app = App::sealed(Use::SealedOnly).await;
    let object = segment(3);
    let of = ("c", ENCODED, object.as_str());
    let form = async || sealed::peek(&app.body(&object).await).unwrap();
    let first = form().await;
    let opener = |keys| Opener::new(&app.f.store, &app.f.root, keys);
    for place in [Place::Live, Place::Archive] {
        let sealed = opener(app.own()).account(of, first, place).await;
        assert!(sealed.unwrap());
        let without = opener(Vec::new()).account(of, first, place).await;
        assert!(matches!(without, Err(Error::NeedsKey { .. })));
        // Another data key id.
        let sealed::Form::Sealed { number, .. } = first else {
            panic!("plain")
        };
        let id = sealed::DataKeyId::new([7; 16]);
        let other = sealed::Form::Sealed { number, id };
        let other = opener(app.own()).account(of, other, place).await;
        corrupt(other.map(i64::from), &["with id", &object]);
    }
    let plain = opener(app.own())
        .account(of, sealed::Form::Plain, Place::Live)
        .await;
    corrupt(plain.map(i64::from), &["plain", &object]);
    let plain = opener(app.own())
        .account(of, sealed::Form::Plain, Place::Archive)
        .await;
    assert!(!plain.unwrap());

    // A number retired since, which an archive may still name.
    let line = app.line().await;
    app.keys.rotate(&app.own(), 0).await.unwrap();
    app.unseal(&object).await;
    app.seal(&object, 1).await;
    app.advance(1, 1, Use::SealedOnly).await;
    let live = opener(app.own()).account(of, first, Place::Live).await;
    corrupt(live.map(i64::from), &["takes none below 1"]);
    let archived = opener(app.own()).account(of, first, Place::Archive).await;
    assert!(archived.unwrap());
    // The line of before, put back.
    app.put_line(line).await;
    let later = form().await;
    let later = opener(app.own()).account(of, later, Place::Archive).await;
    refused(later.map(i64::from), &["an older one was put back"]);
}

/// A denied read is not what a missing key is: nothing says that anything is
/// wrong with the app.
#[tokio::test]
async fn a_denied_read_is_an_error_of_its_own() {
    let app = App::sealed(Use::Sealed).await;
    let both: &'static [&'static str] = &["GET", "LIST"];
    let (store, _) = Log::refusing(&app.f.store, Some((both, denied)));
    for given in [vec![], app.own()] {
        let read = app.read_from(&store, &given, Point::Head).await;
        assert!(matches!(read, Err(Error::Denied(_))), "{read:?}");
    }
    app.forget("current").await;
    let read = app.head(&app.own()).await;
    assert!(matches!(read, Err(Error::Refused(_))), "{read:?}");
}

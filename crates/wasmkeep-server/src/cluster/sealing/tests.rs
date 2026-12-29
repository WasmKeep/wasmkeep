//! What a node asks of the bucket about an app's encryption, and what each
//! answer does. The nodes themselves are in `tests/cluster/sealed_state.rs`.
#![allow(clippy::unwrap_used, clippy::panic)] // test code

use super::*;
use crate::state_keys::MARK_BACK_WITHIN;
use object_store::memory::InMemory;
use object_store::{GetOptions, GetResult, PutPayload};

const PLAIN_FILE: &[u8] = b"LTX1 and what an actor stored";
const LIMIT: u64 = 1 << 20;
const STALE: Duration = Duration::from_millis(300);

#[derive(Debug, Clone, Copy)]
enum Fault {
    Denied,
    /// Nothing under `state-keys/` may be read, and all the rest may.
    NoRights,
    Down,
    Hangs,
    /// The folder may not be listed, and an absent object is said to be absent.
    NoList,
    /// Nothing there may be read, and nothing else answers.
    FloorDown,
    /// Answers each request, late: in under an attempt.
    Slow,
    /// The app's upgrade floor may not be read, and all the rest may.
    FloorDenied,
}

/// The record of the app's upgrade floor.
const FLOOR: &str = "p/formats/acme/shop/floor";

/// What live nodes saw, of which none serves the app by it.
fn saw(seen: Vec<(Current, String)>) -> Peers {
    Peers {
        seen,
        ..Peers::default()
    }
}

fn address() -> ActorAddress {
    ActorAddress::new("default", "t", "x").unwrap()
}

/// The bucket, what a node asked of it, and the faults it is given.
#[derive(Debug)]
struct Bucket {
    inner: Arc<dyn ObjectStore>,
    asked: Mutex<Vec<String>>,
    fault: Mutex<Option<Fault>>,
}

impl Bucket {
    async fn ask(&self, what: &str, key: &str) -> object_store::Result<()> {
        let theirs = key.contains("/state-keys");
        let key = key.rsplit_once("state-keys").map_or(key, |(_, tail)| {
            if tail.is_empty() { "folder" } else { tail }
        });
        // Its secrets key's id differs at each run.
        let key = match key.split_once('.') {
            Some((number, id)) if id.len() == 16 => format!("{number}.<key>"),
            _ => key.to_owned(),
        };
        self.asked.lock().unwrap().push(format!("{what} {key}"));
        let fault = *self.fault.lock().unwrap();
        match fault {
            None => Ok(()),
            Some(Fault::NoRights) if !theirs => Ok(()),
            Some(Fault::FloorDenied) if key != FLOOR => Ok(()),
            Some(Fault::NoList) if what != "LIST" => Ok(()),
            Some(Fault::Hangs) => std::future::pending().await,
            Some(Fault::Slow) => {
                tokio::time::sleep(Duration::from_millis(40)).await;
                Ok(())
            }
            Some(Fault::FloorDown) if !theirs => Err(object_store::Error::Generic {
                store: "test",
                source: "down".into(),
            }),
            Some(
                Fault::Denied
                | Fault::NoRights
                | Fault::NoList
                | Fault::FloorDown
                | Fault::FloorDenied,
            ) => Err(object_store::Error::PermissionDenied {
                path: key,
                source: "403".into(),
            }),
            Some(Fault::Down) => {
                // Not before those that ask together all have.
                tokio::task::yield_now().await;
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "down".into(),
                })
            }
        }
    }
}

impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Bucket")
    }
}

/// Its lease, and what it tries the bucket with when it starts: no part of this.
fn is_its_own(at: &StorePath) -> bool {
    ["p/nodes/", "p/probe/"]
        .iter()
        .any(|of| at.as_ref().starts_with(of))
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        at: &StorePath,
        body: PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        assert!(is_its_own(at), "a node wrote {at}");
        self.inner.put_opts(at, body, options).await
    }
    async fn put_multipart_opts(
        &self,
        _: &StorePath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("a node wrote")
    }
    async fn get_opts(
        &self,
        path: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let what = if options.head { "HEAD" } else { "GET" };
        self.ask(what, path.as_ref()).await?;
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        all: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        use futures_util::StreamExt as _;
        let own = |at: &object_store::Result<StorePath>| {
            assert!(at.as_ref().is_ok_and(is_its_own), "a node deleted {at:?}");
        };
        self.inner.delete_stream(all.inspect(own).boxed())
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        let at = prefix.map_or("", |p| p.as_ref());
        // `ask` hangs or answers at once: a listing is only polled here.
        if let Some(answer) = futures_util::FutureExt::now_or_never(self.ask("LIST", at)) {
            return match answer {
                Ok(()) => self.inner.list(prefix),
                Err(e) => futures_util::stream::iter([Err(e)]).boxed(),
            };
        }
        futures_util::stream::pending().boxed()
    }
    async fn list_with_delimiter(
        &self,
        _: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        panic!("not a listing a node makes")
    }
    async fn copy_opts(
        &self,
        _: &StorePath,
        _: &StorePath,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("a node copied")
    }
}

/// An app, its bucket, and the operator's hand in it.
struct App {
    inner: Arc<dyn ObjectStore>,
    bucket: Arc<Bucket>,
    root: StateRoot,
    keys: StateKeys,
    secret: SecretsKey,
    dir: tempfile::TempDir,
}

/// As a version before the release that seals state.
fn seals_nothing() -> SealingConfig {
    SealingConfig {
        on: false,
        serves: false,
        ..SealingConfig::default()
    }
}

/// What a node of this version is, if nobody says otherwise.
#[test]
fn this_version_seals_state_and_serves_an_app_that_is_sealed() {
    let built = SealingConfig::default();
    assert!(built.on && built.serves);
}

impl App {
    fn new() -> Self {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = StateRoot::new("p/", "acme", "shop");
        Self {
            bucket: Arc::new(Bucket {
                inner: Arc::clone(&inner),
                asked: Mutex::default(),
                fault: Mutex::default(),
            }),
            keys: StateKeys::new(Arc::clone(&inner), "p", "acme", "shop"),
            inner,
            root,
            secret: SecretsKey::generate().unwrap(),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    async fn sealed(used: Use) -> Self {
        let app = Self::new();
        app.unmark().await;
        app.keys.first(app.secrets()).await.unwrap();
        if used > Use::Unused {
            app.advance(line(0, 0, Use::Unused), line(0, 0, used)).await;
        }
        app
    }

    fn secrets(&self) -> &[SecretsKey] {
        std::slice::from_ref(&self.secret)
    }

    async fn advance(&self, from: Current, to: Current) {
        self.keys.advance(self.secrets(), from, to).await.unwrap();
    }

    /// A node's part, as a build that seals what it writes.
    fn node(&self) -> Sealing {
        self.node_as(SealingConfig {
            secrets: vec![self.secret.clone()],
            on: true,
            serves: true,
            stale_after: STALE,
            ..SealingConfig::default()
        })
    }

    fn node_as(&self, config: SealingConfig) -> Sealing {
        let store: Arc<dyn ObjectStore> = self.bucket.clone();
        let node = Sealing::new(&store, &self.root, config, Duration::from_millis(100));
        node.keep_in(self.dir.path(), &self.root, &self.app_folder());
        node
    }

    fn app_folder(&self) -> PathBuf {
        self.dir.path().join("the-apps-folder")
    }

    fn seen_file(&self) -> PathBuf {
        self.dir.path().join(SEEN_FOLDER).join("acme").join("shop")
    }

    fn fault(&self, fault: Option<Fault>) {
        *self.bucket.fault.lock().unwrap() = fault;
    }

    /// What was asked since the last time.
    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut *self.bucket.asked.lock().unwrap())
    }

    fn at(&self, name: &str) -> StorePath {
        StorePath::from(format!("p/formats/acme/shop/state-keys/{name}"))
    }

    /// Writes the record of the app's floor as it was before the app was sealed.
    async fn unmark(&self) {
        let floor = wasmkeep_cluster::app_format::floor::ABSENT;
        let body = wasmkeep_cluster::app_format::floor::encode(floor);
        let at = StorePath::from(FLOOR);
        self.inner.put(&at, body.into()).await.unwrap();
    }

    async fn object(&self, name: &str) -> Vec<u8> {
        let found = self.inner.get(&self.at(name)).await.unwrap();
        found.bytes().await.unwrap().to_vec()
    }

    async fn put(&self, name: &str, body: Vec<u8>) {
        self.inner.put(&self.at(name), body.into()).await.unwrap();
    }

    async fn delete(&self, name: &str) {
        self.inner.delete(&self.at(name)).await.unwrap();
    }

    fn copy(&self, number: u64) -> String {
        format!("{number:016x}.{}", self.secret.id())
    }

    fn name(&self, object: &str) -> ObjectName {
        ObjectName::history(&self.root, "cart", "78", object)
    }

    /// A history object sealed under `number`, and put in the bucket.
    async fn seal(&self, number: u64, object: &str) -> (StorePath, Vec<u8>) {
        let key = self.keys.read(self.secrets(), number).await.unwrap();
        let sealed = sealed::seal(&key, &self.name(object), PLAIN_FILE.to_vec()).unwrap();
        let path = StorePath::from(format!("p/state/acme/shop/actors/cart/78/{object}"));
        let body = PutPayload::from(sealed.clone());
        self.inner.put(&path, body).await.unwrap();
        (path, sealed)
    }

    /// [`Self::seal`] under data key 0, while `copy` of it is not in the bucket.
    async fn seal_with(&self, copy: &[u8], object: &str) -> (StorePath, Vec<u8>) {
        self.put(&self.copy(0), copy.to_vec()).await;
        let sealed = self.seal(0, object).await;
        self.delete(&self.copy(0)).await;
        sealed
    }

    /// Opens what a restore in `epoch` read at `path`.
    async fn open(
        &self,
        node: &Sealing,
        epoch: u64,
        (path, object): &(StorePath, Vec<u8>),
    ) -> Result<Vec<u8>, NotOpened> {
        let name = || self.name(path.filename().unwrap());
        let how = node.prepare(epoch, name, path, object, LIMIT).await?;
        let number = how.number();
        let (ltx, put_back) = how.open(object.clone().into())?;
        if put_back {
            return Err(node.put_back(path, number));
        }
        Ok(ltx.to_vec())
    }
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

fn refused(answer: Result<(), OwnershipError>) -> String {
    match answer {
        Err(OwnershipError::Refused(why)) => why,
        other => panic!("not refused: {other:?}"),
    }
}

fn unavailable(answer: Result<(), OwnershipError>) -> String {
    match answer {
        Err(OwnershipError::Unavailable(why)) => why,
        other => panic!("not unavailable: {other:?}"),
    }
}

fn word(node: &Sealing) -> Option<String> {
    node.said().1.and_then(|line| line.refused)
}

/// Another read of the same epoch, as the follower's: `later` than the last.
async fn again(node: &Sealing, epoch: u64) {
    node.read(epoch, Need::Since).await.unwrap();
}

/// The promise to every app of today: the bucket is asked nothing, and the
/// heartbeat says nothing.
#[tokio::test]
async fn a_build_that_seals_nothing_asks_nothing() {
    let app = App::new();
    let node = app.node_as(SealingConfig {
        secrets: vec![app.secret.clone()],
        ..seals_nothing()
    });
    for epoch in 0..3 {
        node.gate(epoch).await.unwrap();
    }
    let path = StorePath::from("p/state/acme/shop/actors/cart/78/wal");
    let plain = (path, PLAIN_FILE.to_vec());
    assert_eq!(app.open(&node, 2, &plain).await.unwrap(), PLAIN_FILE);
    assert_eq!(app.asked(), Vec::<String>::new());
    assert_eq!(node.said(), (false, None));
    assert!(!app.dir.path().join(SEEN_FOLDER).exists());
}

/// The cost once an app can be sealed: of one that is not, two GETs, the second of its upgrade
/// floor, and an empty listing at each epoch; of one that is, the line, its key and the
/// reservation. However many actors are acquired.
#[tokio::test]
async fn an_epoch_reads_once_whatever_is_acquired_in_it() {
    let plain = App::new();
    let node = plain.node();
    let all = (0..20).map(|_| node.gate(1));
    futures_util::future::try_join_all(all).await.unwrap();
    let floor = "GET p/formats/acme/shop/floor";
    assert_eq!(plain.asked(), ["GET /current", "LIST folder", floor]);
    node.gate(1).await.unwrap();
    assert_eq!(plain.asked(), Vec::<String>::new());
    node.gate(2).await.unwrap();
    assert_eq!(plain.asked(), ["GET /current", "LIST folder", floor]);
    // Between epochs, the line alone.
    again(&node, 2).await;
    assert_eq!(plain.asked(), ["GET /current"]);

    let sealed = App::sealed(Use::Sealed).await;
    let node = sealed.node();
    let reads = [
        "GET /current",
        "GET /0000000000000000.<key>",
        "GET /0000000000000000.id",
    ];
    node.gate(1).await.unwrap();
    assert_eq!(sealed.asked(), reads);
    again(&node, 1).await;
    assert_eq!(sealed.asked(), reads);
}

/// Without the secrets key, with none at all, or with another, the app is
/// refused at once, and the key it takes is named, in the log and in the
/// heartbeat. No key is.
#[tokio::test]
async fn an_app_whose_key_is_not_here_is_refused_by_the_name_of_that_key() {
    let app = App::sealed(Use::Sealed).await;
    let other = SecretsKey::generate().unwrap();
    for (secrets, given) in [
        (Vec::new(), "none was given to this node".to_owned()),
        (
            vec![other.clone()],
            format!("this node was given {}", other.id()),
        ),
    ] {
        let node = app.node_as(SealingConfig {
            secrets: secrets.clone(),
            on: true,
            serves: true,
            stale_after: STALE,
            ..SealingConfig::default()
        });
        let why = refused(node.gate(1).await);
        assert!(
            why.contains(app.secret.id()) && why.contains(&given),
            "{why}"
        );
        assert!(node.blocked());
        let (announces, line) = node.said();
        let line = line.unwrap();
        assert_eq!(announces, !secrets.is_empty());
        assert_eq!(line.lacks, [app.secret.id()]);
        assert_eq!(line.refused.as_deref(), Some("no-key"));
        assert_eq!((line.keys, line.seen), (vec![], None));
    }
    // With it, what it holds is said, by numbers and ids.
    let node = app.node();
    node.gate(1).await.unwrap();
    let mut said = node.said().1.unwrap();
    assert!(said.drawn.take().is_some_and(|ms| ms > 0));
    let said = said.line();
    let id = app.secret.id();
    assert_eq!(
        said,
        format!("sealed-state secrets={id} keys=0 seen=0:0:sealed seals=0")
    );
}

/// A version that is not to serve sealed apps, since it would write some of their
/// history in the clear or is from before the release that has them, refuses one,
/// whatever key it has.
#[tokio::test]
async fn a_version_that_does_not_seal_refuses_a_sealed_app() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node_as(SealingConfig {
        secrets: vec![app.secret.clone()],
        on: true,
        serves: false,
        ..SealingConfig::default()
    });
    let why = refused(node.gate(1).await);
    assert!(why.contains("does not serve such an app"), "{why}");
    let (announces, line) = node.said();
    assert!(!announces, "it would seal nothing");
    assert_eq!(line.unwrap().refused.as_deref(), Some("version"));
    // Off, it finds out from the history.
    let node = app.node_as(SealingConfig {
        secrets: vec![app.secret.clone()],
        ..seals_nothing()
    });
    node.gate(1).await.unwrap();
    let object = app.seal(0, "wal").await;
    let opened = app.open(&node, 1, &object).await;
    assert!(
        matches!(&opened, Err(NotOpened::Refused(why)) if why.contains("does not serve such an app"))
    );
    refused(node.gate(1).await);
}

/// An app whose first key was drawn is not sealed yet: it runs where no key is
/// configured. One that a key shows to be altered does not.
#[tokio::test]
async fn an_unused_key_stops_nobody_unless_its_line_is_false() {
    let app = App::sealed(Use::Unused).await;
    let without = app.node_as(SealingConfig {
        on: true,
        serves: true,
        ..SealingConfig::default()
    });
    without.gate(1).await.unwrap();
    let floor = "GET p/formats/acme/shop/floor";
    assert_eq!(app.asked(), ["GET /current", floor]);
    let node = app.node();
    node.gate(1).await.unwrap();
    let seen = node.said().1.unwrap().seen.unwrap();
    assert_eq!((seen.number, seen.used.as_str()), (0, "unused"));

    let mut body = app.object("current").await;
    let last = body.len() - 2;
    body[last] = if body[last] == b'0' { b'1' } else { b'0' };
    app.put("current", body).await;
    let why = refused(node.gate(2).await);
    assert!(why.contains("not authentic"), "{why}");
}

/// A bucket that hangs or fails refuses an acquisition for now, within a
/// bound, and nothing that runs; those that wait together fail together.
#[tokio::test]
async fn a_bucket_without_an_answer_stops_only_what_is_acquired() {
    for fault in [Fault::Hangs, Fault::Down] {
        let app = App::sealed(Use::Sealed).await;
        let node = app.node();
        app.fault(Some(fault));
        let started = Instant::now();
        let all = futures_util::future::join_all((0..20).map(|_| node.gate(1))).await;
        for answer in all {
            unavailable(answer);
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "one after another"
        );
        assert_eq!(app.asked().len(), 1, "one asked for all");
        app.fault(None);
        node.gate(1).await.unwrap();

        app.fault(Some(fault));
        assert!(node.read(1, Need::Since).await.is_err());
        tokio::time::sleep(STALE).await;
        assert!(node.read(1, Need::Since).await.is_err());
        assert!(!node.blocked(), "an outage is every node's");
        node.gate(1).await.unwrap();
        // But not an epoch that began meanwhile.
        unavailable(node.gate(2).await);
    }
}

/// A read that is denied never says "not sealed": nothing is acquired in an
/// epoch that begins with one, and the missing permission is named. A sealed
/// app that runs is refused if it lasts, and so is one that was not sealed.
#[tokio::test]
async fn a_denied_read_is_not_an_absent_line() {
    for sealed in [false, true] {
        let app = if sealed {
            App::sealed(Use::Sealed).await
        } else {
            App::new()
        };
        app.fault(Some(Fault::Denied));
        let node = app.node();
        let why = refused(node.gate(1).await);
        assert!(
            why.contains("permission denied") && why.contains("GET and LIST"),
            "{why}"
        );
        assert_eq!(word(&node).as_deref(), Some("denied"));

        app.fault(None);
        again(&node, 1).await;
        node.gate(1).await.unwrap();
        app.fault(Some(Fault::Denied));
        again(&node, 1).await;
        assert!(!node.blocked());
        tokio::time::sleep(STALE).await;
        // Of one that was not sealed too: nobody knows by then.
        again(&node, 1).await;
        assert!(node.blocked(), "sealed: {sealed}");
        // What a node that refuses the app would say of an object is no answer: nothing is
        // left out, relied on, or read because of it.
        let at = StorePath::from("x");
        let store = InMemory::new();
        let body = PLAIN_FILE.to_vec();
        store.put(&at, body.clone().into()).await.unwrap();
        let takes = node.takes(&store, &at).await;
        let no_more = node.takes_no_more(&store, &at, body.len() as u64).await;
        let opened = app.open(&node, 1, &(at, body)).await;
        let why = node.refusal().unwrap();
        assert_eq!(why.contains("This node saw before"), sealed, "{why}");
        assert!(takes.is_err() && no_more.is_err());
        assert!(matches!(opened, Err(NotOpened::Refused(_))), "{opened:?}");
        refused(node.gate(2).await);
    }
}

/// Credentials that may not read `state-keys/`, as those of before there was one:
/// an app that was never sealed is served as before, at the cost of one more GET,
/// and the node says so and does not announce the word.
#[tokio::test]
async fn a_node_without_the_rights_serves_an_app_that_was_never_sealed() {
    let floor = format!("GET {FLOOR}");
    for record in [false, true] {
        let app = App::new();
        if record {
            app.unmark().await;
        }
        app.fault(Some(Fault::NoRights));
        let node = app.node();
        assert!(!node.said().0, "not before it read");
        for epoch in 1..3 {
            node.gate(epoch).await.unwrap();
            assert_eq!(app.asked(), ["GET /current", &floor]);
            node.gate(epoch).await.unwrap();
            assert_eq!(app.asked(), Vec::<String>::new());
            let (announces, line) = node.said();
            assert!(!announces);
            assert_eq!(line.unwrap().unread.as_deref(), Some("denied"));
            assert_eq!(word(&node), None);
        }
        // However long that lasts.
        tokio::time::sleep(STALE).await;
        again(&node, 2).await;
        node.gate(2).await.unwrap();
        // Its rights are given: it says the word.
        app.fault(None);
        again(&node, 2).await;
        let (announces, line) = node.said();
        assert!(announces && line.unwrap().unread.is_none());
    }
}

/// Refused while nothing at all could be read, and served once the floor answers
/// that the app was never sealed: only what a line said would stand against it.
#[tokio::test]
async fn an_app_that_was_refused_for_want_of_its_floor_is_served_once_it_answers() {
    let app = App::new();
    app.fault(Some(Fault::Denied));
    let node = app.node();
    refused(node.gate(1).await);
    assert_eq!(word(&node).as_deref(), Some("denied"));
    app.fault(Some(Fault::NoRights));
    again(&node, 1).await;
    node.gate(1).await.unwrap();
    assert_eq!(word(&node), None);
}

/// The same node, and an app that was sealed: it is refused at a new epoch, and
/// in one that began before, by the mark in the floor alone. So is one that the
/// command was about to seal.
#[tokio::test]
async fn a_node_without_the_rights_refuses_an_app_that_the_floor_says_is_sealed() {
    let app = App::new();
    app.unmark().await;
    app.fault(Some(Fault::NoRights));
    let node = app.node();
    node.gate(1).await.unwrap();
    app.keys.first(app.secrets()).await.unwrap();
    again(&node, 1).await;
    assert!(!node.blocked(), "a key that is drawn seals nothing");
    app.advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    again(&node, 1).await;
    for node in [node, app.node()] {
        let why = refused(node.gate(1).await);
        for named in ["GET and LIST", "state-keys/", "upgrade floor"] {
            assert!(why.contains(named), "{named}: {why}");
        }
        let said = node.said().1.unwrap();
        assert_eq!(said.refused.as_deref(), Some("denied"));
        assert_eq!(said.unread.as_deref(), Some("denied"));
        // The mark is asked for each time: encrypting the app may have been given up.
        app.asked();
        again(&node, 1).await;
        assert_eq!(
            app.asked(),
            ["GET /current", "GET p/formats/acme/shop/floor"]
        );
    }
    let unused = App::sealed(Use::Unused).await;
    let before = unused.object("current").await;
    unused
        .advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    unused.put("current", before).await;
    unused.unmark().await;
    unused.node().gate(1).await.unwrap();
    unused.keys.mark_for_tests().await;
    refused(unused.node().gate(1).await);
    unused.fault(Some(Fault::NoRights));
    refused(unused.node().gate(1).await);
}

/// The floor says nothing, and this node saw the app sealed: what it saw counts.
/// While it runs, it is refused only if the denial lasts.
#[tokio::test]
async fn a_floor_that_says_nothing_does_not_undo_what_the_node_saw() {
    let app = App::sealed(Use::Sealed).await;
    app.unmark().await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.fault(Some(Fault::NoRights));
    again(&node, 1).await;
    assert!(!node.blocked());
    tokio::time::sleep(STALE).await;
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("denied"));
    refused(app.node().gate(1).await);
    // Nor does a floor that cannot be read say "never".
    std::fs::remove_file(app.seen_file()).unwrap();
    let at = StorePath::from(FLOOR);
    let later = PutPayload::from_static(b"wasmkeep-floor 2\n0.99\n");
    app.inner.put(&at, later).await.unwrap();
    refused(app.node().gate(1).await);
}

/// A line that said `sealed`, and that the node could not check: for want of its
/// key, or for another key under its number. The next reads are denied, and the
/// floor lost its mark: the line stands, in a new epoch too, and until its time
/// is up while it is only waited for.
#[tokio::test]
async fn a_line_that_was_read_stands_while_the_next_read_is_denied() {
    let app = App::sealed(Use::Sealed).await;
    app.unmark().await;
    let other = app.node_as(SealingConfig {
        secrets: vec![SecretsKey::generate().unwrap()],
        on: true,
        serves: true,
        stale_after: STALE,
        ..SealingConfig::default()
    });
    let broken = app.node();
    refused(other.gate(1).await);
    let whole = app.object("current").await;
    app.put("current", b"damaged".to_vec()).await;
    refused(broken.gate(1).await);
    app.put("current", whole).await;

    app.fault(Some(Fault::NoRights));
    for (node, why) in [(&other, "no-key"), (&broken, "keys-broken")] {
        for epoch in [1, 2] {
            again(node, epoch).await;
            assert_eq!(word(node).as_deref(), Some(why));
            refused(node.gate(epoch).await);
        }
    }
    app.fault(None);
    again(&broken, 2).await;
    assert!(!broken.blocked());

    // Sealed while the node runs, its key not there: it would go on in the clear, so it is
    // refused at once, and a denied read changes nothing of that.
    let app = App::sealed(Use::Unused).await;
    let node = app.node_as(SealingConfig {
        secrets: Vec::new(),
        on: true,
        serves: true,
        stale_after: STALE,
        ..SealingConfig::default()
    });
    node.gate(1).await.unwrap();
    app.advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    app.unmark().await;
    let copy = app.object(&app.copy(0)).await;
    app.delete(&app.copy(0)).await;
    let object = app.seal_with(&copy, "wal").await;
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("key-missing"));
    let opened = app.open(&node, 1, &object).await;
    assert!(matches!(opened, Err(NotOpened::Refused(_))), "{opened:?}");
    app.fault(Some(Fault::NoRights));
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("key-missing"));
}

/// An app that is served though its read is denied: a sealed object says that
/// the floor is wrong. It is not explained, and nothing is concluded from it.
#[tokio::test]
async fn a_sealed_object_is_not_explained_by_the_floor() {
    let app = App::sealed(Use::Sealed).await;
    let object = app.seal(0, "wal").await;
    app.unmark().await;
    app.fault(Some(Fault::NoRights));
    let node = app.node();
    node.gate(1).await.unwrap();
    let opened = app.open(&node, 1, &object).await;
    assert!(matches!(&opened, Err(NotOpened::Bucket(why)) if why.contains("denied")));
}

/// The floor as the node read it at its start says that the app is sealed, and
/// nothing is under `state-keys/`: an expiry rule, or a copy that is not whole.
/// The app is refused until they are back, by a build that seals nothing too.
#[tokio::test]
async fn a_marked_app_whose_keys_are_all_gone_is_refused() {
    let app = App::sealed(Use::Sealed).await;
    let names = ["current", "0000000000000000.id", &app.copy(0)];
    let mut kept = Vec::new();
    for name in names {
        kept.push((name, app.object(name).await));
        app.delete(name).await;
    }
    let without = app.node_as(SealingConfig {
        secrets: vec![app.secret.clone()],
        ..seals_nothing()
    });
    let nodes = [app.node(), without];
    for node in &nodes {
        node.marked_in_floor();
        let why = refused(node.gate(1).await);
        assert!(why.contains("p/formats/acme/shop/state-keys/"), "{why}");
        again(node, 1).await;
        assert_eq!(word(node).as_deref(), Some("keys-gone"));
    }
    assert!(!nodes[1].said().0);
    for (name, body) in kept {
        app.put(name, body).await;
    }
    again(&nodes[0], 1).await;
    assert!(!nodes[0].blocked());
}

/// A node that refuses the app half way says that it opened the key, which `state seal` waits
/// for, and is no witness of the line for another. Nor is one that starts and has only what
/// its disk kept. One that serves the app is.
#[tokio::test]
async fn a_node_bears_a_line_out_only_while_it_serves_the_app_by_it() {
    let unused = line(0, 0, Use::Unused);
    let app = App::sealed(Use::Unused).await;
    let runs = app.node();
    runs.gate(1).await.unwrap();
    let word = |node: &Sealing| node.said().1.unwrap();
    assert_eq!(word(&runs).serves_by(), Some(unused));

    app.keys.mark_for_tests().await;
    // On the same disk, which kept the line: it says so from its first heartbeat on.
    let begins = app.node();
    begins.marked_in_floor();
    assert_eq!(Current::seen(&word(&begins).seen.unwrap()), Some(unused));
    assert_eq!(word(&begins).serves_by(), None);
    refused(begins.gate(1).await);
    assert_eq!(word(&begins).keys, [0]);
    assert_eq!(word(&begins).serves_by(), None);
}

/// The table of every case ([`super::table`]) takes the steps of a node by itself, without a
/// bucket. Here a node takes them, and finds the same.
#[tokio::test]
async fn the_table_has_what_a_node_finds() {
    use super::table::{Anew, Look, There, errors};
    let errors = errors();
    let nth = |of: &dyn Fn(&StateKeyError) -> bool| errors.iter().position(of);
    let line_error = |e: &StateKeyError| matches!(e, StateKeyError::Corrupt(_));
    let denied = |e: &StateKeyError| matches!(e, StateKeyError::Bucket(NoAnswer::Denied { .. }));
    let cases = [
        (There::Nothing, None, false),
        (There::TheWordNone, None, false),
        (There::Unused, None, false),
        (There::Used, None, false),
        (There::Unused, nth(&line_error), true),
        (
            There::Unused,
            nth(&|e| *e == StateKeyError::CurrentGone),
            true,
        ),
        (There::Unused, nth(&denied), true),
        (
            There::Unused,
            nth(&|e| *e == StateKeyError::NoSecretsKey),
            false,
        ),
        (
            There::Unused,
            nth(&|e| *e == StateKeyError::Missing(0)),
            false,
        ),
        (
            There::Used,
            nth(&|e| *e == StateKeyError::Missing(0)),
            false,
        ),
    ];
    let floors = [
        None,
        Some(Marked::Never),
        Some(Marked::Sealed),
        Some(Marked::Unclear),
    ];
    // Without the words, which name places.
    let kind = |found: &Found<String>| match found {
        Found::Line(line, key) => {
            let key = key.as_ref().map_err(std::mem::discriminant);
            format!("{line:?} {key:?}")
        }
        other => format!("{:?}", std::mem::discriminant(other)),
    };
    for floor in floors {
        for (there, error, of_the_line) in cases {
            let look = Look {
                floor,
                there,
                error,
                of_the_line,
                others: Vec::new(),
                anew: Anew::Same,
                meanwhile: Vec::new(),
                after: Vec::new(),
                epoch: 1,
                at: 0,
            };
            let app = match there {
                There::Used => App::sealed(Use::Sealed).await,
                There::Unused => App::sealed(Use::Unused).await,
                _ => App::new(),
            };
            let at = StorePath::from(FLOOR);
            match floor {
                None => drop(app.inner.delete(&at).await),
                Some(Marked::Never) => app.unmark().await,
                Some(Marked::Sealed) => {
                    app.unmark().await;
                    app.keys.mark_for_tests().await;
                }
                Some(Marked::Unclear) => {
                    app.inner.put(&at, "x".into()).await.unwrap();
                }
            }
            let mut config = SealingConfig {
                secrets: vec![app.secret.clone()],
                on: true,
                serves: true,
                ..SealingConfig::default()
            };
            match (there, error.map(|n| &errors[n])) {
                (There::TheWordNone, _) => app.put("current", b"none\n".to_vec()).await,
                (_, None) => {}
                (_, Some(StateKeyError::Corrupt(_))) => {
                    app.put("current", b"x".to_vec()).await;
                }
                (_, Some(StateKeyError::CurrentGone)) => app.delete("current").await,
                (_, Some(StateKeyError::Bucket(_))) => app.fault(Some(Fault::NoRights)),
                (_, Some(StateKeyError::NoSecretsKey)) => config.secrets.clear(),
                (_, Some(StateKeyError::Missing(_))) => {
                    app.delete(&app.copy(0)).await;
                    app.delete("0000000000000000.id").await;
                }
                (_, Some(other)) => panic!("{other}"),
            }
            let node = app.node_as(config);
            // It reads the floor when it starts.
            if floor == Some(Marked::Sealed) {
                node.marked_in_floor();
            }
            let found = node.ask(1, true, None, Peers::default()).await;
            let table = look.said(&errors, false);
            let (Ok((found, _)), Some(table)) = (&found, &table) else {
                assert!(found.is_err() && table.is_none(), "{look:?}");
                continue;
            };
            assert_eq!(kind(&found.line), kind(&table.line), "{look:?}");
            assert_eq!(found.floor, table.floor, "{look:?}");
        }
    }
}

/// The mark goes. That it is gone counts only once it has been so for a while: the command
/// that takes it off puts it back at once if the app was encrypted meanwhile.
async fn given_up(app: &App, node: &Sealing) {
    let look = async || {
        tokio::time::advance(Duration::from_millis(1)).await;
        again(node, 1).await;
    };
    for _ in 0..2 {
        app.unmark().await;
        // As often as a marker that moves has it look: that is one moment.
        for _ in 0..3 {
            look().await;
            refused(node.gate(1).await);
        }
        app.keys.mark_for_tests().await;
        look().await;
        refused(node.gate(1).await);
        tokio::time::advance(UNMARKED_FOR).await;
    }
    app.unmark().await;
    look().await;
    // For as long as the command may take to put it back, and longer.
    for part in [MARK_BACK_WITHIN, UNMARKED_FOR - MARK_BACK_WITHIN - AGAIN] {
        tokio::time::advance(part).await;
        look().await;
        refused(node.gate(1).await);
    }
    tokio::time::advance(AGAIN).await;
    look().await;
    node.gate(1).await.unwrap();
}

/// Encrypting the app was given up: a node that refused it for the mark in its floor serves
/// it again, by itself. One that is told by more than that mark does not.
#[tokio::test(start_paused = true)]
async fn a_node_serves_an_app_again_that_is_encrypted_no_more() {
    for none in [false, true] {
        let app = App::sealed(Use::Unused).await;
        if none {
            app.put("current", b"none\n".to_vec()).await;
        }
        let node = app.node();
        node.marked_in_floor();
        app.keys.mark_for_tests().await;
        refused(node.gate(1).await);
        given_up(&app, &node).await;
        assert_eq!(node.encrypts(), Some(false), "none: {none}");
    }
    // One that may not read the line, and refused the app for the mark alone.
    let app = App::sealed(Use::Unused).await;
    app.fault(Some(Fault::NoRights));
    app.keys.mark_for_tests().await;
    let node = app.node();
    node.marked_in_floor();
    refused(node.gate(1).await);
    given_up(&app, &node).await;
    assert_eq!(node.encrypts(), Some(false));
    // All of the keys gone, and the mark with them: it saw the mark, and nothing explains it.
    let app = App::sealed(Use::Sealed).await;
    for name in ["current", "0000000000000000.id", &app.copy(0)] {
        app.delete(name).await;
    }
    let node = app.node();
    node.marked_in_floor();
    app.unmark().await;
    refused(node.gate(1).await);
}

/// It read the mark when it started, and may read nothing of the app now: that says no less
/// than before, so it refuses the app for the mark, at once.
#[tokio::test]
async fn a_floor_that_cannot_be_read_again_says_what_it_said() {
    let app = App::sealed(Use::Sealed).await;
    app.fault(Some(Fault::Denied));
    let node = app.node();
    node.marked_in_floor();
    let why = refused(node.gate(1).await);
    assert!(why.contains("Its upgrade floor says that it is"), "{why}");
}

/// The floor says that the app is encrypted, or was about to be, and its line that it is not.
/// A node that begins with that would write in the clear, and cannot know: it refuses the app
/// until the line says otherwise. One that ran the app before the mark goes on.
#[tokio::test]
async fn an_app_that_is_half_way_is_not_begun() {
    for none in [false, true] {
        let app = App::sealed(Use::Unused).await;
        if none {
            app.put("current", b"none\n".to_vec()).await;
        }
        let runs = app.node();
        runs.gate(1).await.unwrap();
        app.keys.mark_for_tests().await;
        // Read at its start, before anything else.
        let begins = app.node();
        begins.marked_in_floor();
        let why = refused(begins.gate(1).await);
        for part in [
            "`wasmkeep state seal`",
            "p/formats/acme/shop/state-keys/current",
        ] {
            assert!(why.contains(part), "{part}: {why}");
        }
        again(&begins, 1).await;
        assert_eq!(word(&begins).as_deref(), Some("half-way"));
        assert_eq!(begins.encrypts(), None);
        // It announces that it can: the command goes on beside it.
        assert!(begins.said().0);
        for epoch in [1, 2] {
            again(&runs, epoch).await;
            runs.gate(epoch).await.unwrap();
            assert_eq!(runs.encrypts(), Some(false), "none: {none}");
        }
        if none {
            continue;
        }
        // Beside a live node that sees the same line it begins.
        let beside = app.node();
        beside.marked_in_floor();
        let same = line(0, 0, Use::Unused);
        beside.ask_peers(Box::new(move || Peers {
            seen: vec![(same, "runs".to_owned())],
            serving: vec![same],
            ..Peers::default()
        }));
        beside.gate(1).await.unwrap();
        assert_eq!(beside.encrypts(), Some(false));

        app.advance(same, line(0, 0, Use::Sealed)).await;
        for node in [&runs, &begins, &beside] {
            again(node, 2).await;
            node.gate(2).await.unwrap();
            assert_eq!(node.encrypts(), Some(true));
        }
    }
}

/// Without LIST alone, on a bucket that says all the same that `current` is
/// absent: whether the app is sealed is as unknown, at every read.
#[tokio::test]
async fn a_node_that_may_not_list_does_not_learn_from_an_absent_line() {
    let app = App::new();
    app.fault(Some(Fault::NoList));
    let node = app.node();
    node.gate(1).await.unwrap();
    for _ in 0..3 {
        let (announces, line) = node.said();
        assert!(!announces);
        assert_eq!(line.unwrap().unread.as_deref(), Some("denied"));
        again(&node, 1).await;
    }
}

/// A floor that does not answer, asked because `state-keys/` is denied, says
/// nothing: what is acquired waits.
#[tokio::test]
async fn a_floor_without_an_answer_is_asked_again() {
    let app = App::new();
    app.fault(Some(Fault::FloorDown));
    let node = app.node();
    unavailable(node.gate(1).await);
    app.fault(Some(Fault::NoRights));
    node.gate(1).await.unwrap();
}

/// `current` names a key that is not there: the node goes on for the stale
/// time, then refuses the app, and takes the one before for current at no
/// moment. An epoch that begins so is refused at once.
#[tokio::test]
async fn a_key_that_disappears_refuses_the_app_after_the_stale_time() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let copy = app.object(&app.copy(1)).await;
    app.delete(&app.copy(1)).await;

    again(&node, 1).await;
    assert!(!node.blocked());
    let other = app.node();
    let why = refused(other.gate(1).await);
    assert!(why.contains("data key 1"), "{why}");
    tokio::time::sleep(STALE).await;
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("key-missing"));
    refused(node.gate(1).await);

    app.put(&app.copy(1), copy).await;
    again(&node, 1).await;
    assert!(!node.blocked());
    assert_eq!(node.current(), Some(line(1, 0, Use::Sealed)));
}

/// The key in use is deleted while a node holds it in memory: what the node
/// went on sealing under it could be read by nobody, so it stops.
#[tokio::test]
async fn a_key_that_only_this_node_still_has_is_not_used_for_long() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.delete(&app.copy(0)).await;
    again(&node, 1).await;
    assert!(!node.blocked());
    tokio::time::sleep(STALE).await;
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("key-missing"));
}

/// A line that is lower than one seen, in any field, or gone, refuses the app:
/// in the process, and after a restart by what is kept on disk.
#[tokio::test]
async fn an_app_that_went_back_is_refused_after_a_restart_too() {
    let app = App::sealed(Use::Sealed).await;
    let mut older = vec![app.object("current").await];
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    older.push(app.object("current").await);
    app.advance(line(1, 0, Use::Sealed), line(1, 1, Use::Sealed))
        .await;
    older.push(app.object("current").await);
    app.advance(line(1, 1, Use::Sealed), line(1, 1, Use::SealedOnly))
        .await;
    let last = app.object("current").await;
    let node = app.node();
    node.gate(1).await.unwrap();

    older.push(b"none\n".to_vec());
    for old in older {
        app.put("current", old).await;
        again(&node, 1).await;
        assert_eq!(word(&node).as_deref(), Some("went-back"));
        let why = refused(app.node().gate(1).await);
        assert!(
            why.contains("0000000000000001 0000000000000001 sealed-only"),
            "{why}"
        );
        assert!(why.contains(app.seen_file().to_str().unwrap()), "{why}");
        app.put("current", last.clone()).await;
        again(&node, 1).await;
        assert!(!node.blocked());
    }
    // Gone: with the keys beside it, then with everything.
    app.delete("current").await;
    again(&node, 1).await;
    assert!(node.blocked());
    refused(app.node().gate(1).await);
    for name in ["0000000000000000.id", "0000000000000001.id"] {
        app.delete(name).await;
    }
    for number in [0, 1] {
        app.delete(&app.copy(number)).await;
    }
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("went-back"));
    refused(app.node().gate(1).await);
    // Its floor says it still, until somebody takes that off too.
    app.unmark().await;
    // A node that never saw it cannot tell, until it meets a sealed object.
    std::fs::remove_file(app.seen_file()).unwrap();
    app.node().gate(1).await.unwrap();
}

/// A node that never saw the app holds the line against what live nodes saw: one
/// that says `unused` under a number that nobody can check, or an older one, or
/// none. Without such a node it cannot tell.
#[tokio::test]
async fn a_new_node_does_not_believe_less_than_a_live_one_saw() {
    let app = App::sealed(Use::Unused).await;
    let unused = app.object("current").await;
    let text = String::from_utf8(unused.clone()).unwrap();
    let unsigned = text.replacen("0000000000000000", "0000000000000007", 2);
    app.advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    let sealed = app.object("current").await;
    let seen = line(0, 0, Use::Sealed);
    // Nor does its floor say it any more.
    app.unmark().await;
    for lower in [unused, unsigned.into_bytes(), b"none\n".to_vec()] {
        app.put("current", lower).await;
        let node = app.node();
        std::fs::remove_dir_all(app.dir.path().join(SEEN_FOLDER)).ok();
        node.ask_peers(Box::new(move || saw(vec![(seen, "node-b".into())])));
        let why = refused(node.gate(1).await);
        for named in [
            "live node node-b saw",
            "(node-b): stop it",
            "state-keys-seen/acme/shop",
        ] {
            assert!(why.contains(named), "{named}: {why}");
        }
        // Nobody saw more: what is there is all there is to go by.
        app.node().gate(1).await.unwrap();
        std::fs::remove_dir_all(app.dir.path().join(SEEN_FOLDER)).ok();
    }
    // Several saw it, not all of them as far: each is named, whose memory it is.
    app.put("current", b"none\n".to_vec()).await;
    let node = app.node();
    let further = line(1, 0, Use::Sealed);
    let all = [(seen, "c"), (further, "b"), (seen, "a")];
    let all = all.map(|(line, node)| (line, node.to_owned())).to_vec();
    node.ask_peers(Box::new(move || saw(all.clone())));
    let why = refused(node.gate(1).await);
    assert!(why.contains("(a, b, c)"), "{why}");
    assert!(why.contains(&further.shown()), "{why}");
    // What is there is as far, or further: no reason to refuse.
    app.put("current", sealed).await;
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let node = app.node();
    node.ask_peers(Box::new(move || saw(vec![(seen, "node-b".into())])));
    node.gate(1).await.unwrap();

    // And a floor that lost its mark does not outweigh them, for a node that may
    // not read the line.
    std::fs::remove_dir_all(app.dir.path().join(SEEN_FOLDER)).unwrap();
    app.unmark().await;
    app.fault(Some(Fault::NoRights));
    let node = app.node();
    node.ask_peers(Box::new(move || saw(vec![(seen, "node-b".into())])));
    refused(node.gate(1).await);
    app.node().gate(1).await.unwrap();
}

/// The bucket did not answer while another node said that it saw the app encrypted. That node
/// is gone by the time it answers, with an older line that somebody put back: it was heard all
/// the same.
#[tokio::test]
async fn what_a_node_said_during_an_outage_was_said() {
    let app = App::sealed(Use::Unused).await;
    let node = app.node();
    let said = Arc::new(Mutex::new(Vec::new()));
    let says = Arc::clone(&said);
    node.ask_peers(Box::new(move || saw(says.lock().unwrap().clone())));
    node.gate(1).await.unwrap();
    assert_eq!(node.encrypts(), Some(false));

    app.fault(Some(Fault::Down));
    let later = (line(0, 0, Use::Sealed), "b".to_owned());
    *said.lock().unwrap() = vec![later];
    assert!(node.read(1, Need::Since).await.is_err());
    said.lock().unwrap().clear();
    app.fault(None);
    again(&node, 1).await;
    let why = refused(node.gate(1).await);
    assert!(why.contains("live node b saw"), "{why}");
    // Which of the two it is, nobody can tell from here.
    for part in ["state-keys-seen/acme/shop", "`backup restore`"] {
        assert!(why.contains(part), "{part}: {why}");
    }
}

/// The node ran the app before it was encrypted, stood still through that and beyond its lease,
/// and an older line was put back. What it knows of the others is of before: in its new lease
/// epoch it hears them anew, or refuses to say anything.
#[tokio::test]
async fn a_node_that_stood_still_hears_the_others_before_it_goes_on() {
    let app = App::sealed(Use::Unused).await;
    let older = app.object("current").await;
    let node = Arc::new(app.node());
    let said = Arc::new(Mutex::new(Vec::new()));
    let says = Arc::clone(&said);
    node.ask_peers(Box::new(move || saw(says.lock().unwrap().clone())));
    let (now, listed) = (Arc::clone(&said), Arc::new(Mutex::new(None)));
    let (later, lists) = (line(0, 0, Use::Sealed), Arc::clone(&listed));
    node.ask_peers_anew(Box::new(move |_| {
        // At its start they say nothing of it yet.
        let answer = *lists.lock().unwrap();
        if answer == Some(true) {
            *now.lock().unwrap() = vec![(later, "b".to_owned())];
        }
        Box::pin(std::future::ready(answer != Some(false)))
    }));
    node.gate(1).await.unwrap();
    assert_eq!(node.encrypts(), Some(false));
    *listed.lock().unwrap() = Some(false);
    app.keys.mark_for_tests().await;
    app.advance(line(0, 0, Use::Unused), later).await;
    app.put("current", older).await;

    // They cannot be read: that is no answer, and nothing is written.
    unavailable(node.gate(2).await);
    unavailable(node.gate(2).await);
    *listed.lock().unwrap() = Some(true);
    let why = refused(node.gate(2).await);
    assert!(why.contains("live node b saw"), "{why}");
}

/// An app that was never marked asks for a listing of all nodes once for each lease epoch, and not
/// for one of its own if there was one since. Nothing for each look.
#[tokio::test]
async fn an_app_that_was_never_marked_needs_one_listing_for_each_lease_epoch() {
    for read_since in [false, true] {
        let app = App::new();
        let node = app.node();
        let asked = Arc::new(Mutex::new(Vec::new()));
        let asks = Arc::clone(&asked);
        node.ask_peers_anew(Box::new(move |since| {
            asks.lock().unwrap().push(since);
            Box::pin(std::future::ready(true))
        }));
        if read_since {
            node.ask_peers(Box::new(|| Peers {
                since: Since::Lease,
                ..Peers::default()
            }));
        }
        for epoch in 1..4 {
            node.gate(epoch).await.unwrap();
            node.gate(epoch).await.unwrap();
            again(&node, epoch).await;
            assert_eq!(node.encrypts(), Some(false));
        }
        let expected = if read_since { 0 } else { 3 };
        assert_eq!(*asked.lock().unwrap(), vec![Since::Lease; expected]);
    }
}

/// The floor's mark was put back with the line, as a restore of the app's whole prefix does:
/// nothing says that the app is encrypted but the live nodes, and they are heard all the same.
#[tokio::test]
async fn a_mark_that_was_put_back_too_does_not_keep_the_others_from_being_heard() {
    let app = App::sealed(Use::Unused).await;
    let node = app.node();
    let later = Arc::new(Mutex::new(Vec::new()));
    let (says, answers) = (Arc::clone(&later), Arc::new(Mutex::new(true)));
    let answer = Arc::clone(&answers);
    // What the node knows is of before, until it asks.
    let read = Arc::new(Mutex::new(Vec::new()));
    let knows = Arc::clone(&read);
    node.ask_peers(Box::new(move || saw(knows.lock().unwrap().clone())));
    node.ask_peers_anew(Box::new(move |_| {
        read.lock().unwrap().clone_from(&says.lock().unwrap());
        Box::pin(std::future::ready(*answer.lock().unwrap()))
    }));
    node.gate(1).await.unwrap();
    assert_eq!(node.encrypts(), Some(false));
    // Neither the mark nor the line says anything of what happened meanwhile.
    *later.lock().unwrap() = vec![(line(0, 0, Use::Sealed), "b".to_owned())];
    let why = refused(node.gate(2).await);
    assert!(why.contains("live node b saw"), "{why}");

    let node = app.node();
    node.ask_peers_anew(Box::new(|_| Box::pin(std::future::ready(false))));
    unavailable(node.gate(1).await);
}

/// Somebody saw the app encrypted, and this node hears of it between two looks: from then on
/// it writes nothing in the clear. A write waits for the look, and does not fail.
#[tokio::test]
async fn a_node_that_hears_of_it_writes_nothing_before_it_looked() {
    let app = App::sealed(Use::Unused).await;
    let older = app.object("current").await;
    let later = line(0, 0, Use::Sealed);
    for put_back in [false, true] {
        app.put("current", older.clone()).await;
        app.unmark().await;
        std::fs::remove_dir_all(app.dir.path().join(SEEN_FOLDER)).ok();
        let node = Arc::new(app.node());
        let said = Arc::new(Mutex::new(Vec::new()));
        let says = Arc::clone(&said);
        node.ask_peers(Box::new(move || saw(says.lock().unwrap().clone())));
        node.gate(1).await.unwrap();
        let writes = |node: &Arc<Sealing>| {
            let address = address();
            let name = |key: &str| node.name_of(&address, key);
            node.seal(Writer::Segment, name, "x".into(), PLAIN_FILE.to_vec())
        };
        assert_eq!(writes(&node).unwrap().bytes(), PLAIN_FILE);

        if !put_back {
            app.advance(line(0, 0, Use::Unused), later).await;
        }
        *said.lock().unwrap() = vec![(later, "b".to_owned())];
        node.hears(&said.lock().unwrap());
        assert!(writes(&node).is_err(), "it did not look yet");
        node.catches_up().await;
        if put_back {
            assert!(node.blocked());
            assert!(writes(&node).is_err());
        } else {
            let object = writes(&node).unwrap();
            assert_eq!(Sealing::number_of(object.bytes()), Some(0));
        }
    }
}

/// `current` gone beside its keys is an error for a node that never saw it too,
/// and stays one between epochs, where it asks for the line alone.
#[tokio::test]
async fn a_line_gone_beside_its_keys_is_never_an_app_that_is_not_sealed() {
    let app = App::sealed(Use::Sealed).await;
    app.delete("current").await;
    let node = app.node();
    let why = refused(node.gate(1).await);
    assert!(why.contains("current is missing"), "{why}");
    again(&node, 1).await;
    assert!(node.blocked());
    refused(node.gate(1).await);
}

/// The whole app restored from a run of before a rotation, where it was lost:
/// `current` starts lower, and is right. The restore's marker, which the node
/// copies into its folder of the app, says so.
#[tokio::test]
async fn a_restore_of_the_whole_app_starts_again_from_its_line() {
    let app = App::sealed(Use::Sealed).await;
    let before = app.object("current").await;
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    app.node().gate(1).await.unwrap();
    app.put("current", before.clone()).await;
    refused(app.node().gate(1).await);

    std::fs::create_dir_all(app.app_folder()).unwrap();
    std::fs::write(app.app_folder().join(RESTORED), b"a-restore").unwrap();
    let node = app.node();
    node.gate(1).await.unwrap();
    assert_eq!(node.current(), Some(line(0, 0, Use::Sealed)));
    // Kept anew, for this restore.
    app.node().gate(1).await.unwrap();
    let kept = std::fs::read_to_string(app.seen_file()).unwrap();
    assert!(kept.ends_with(" 0000000000000000 sealed\n"), "{kept}");

    // Deleted, and created again: the marker went with the node's folder of the
    // app, the data keys did not. What was seen still counts.
    app.advance(line(0, 0, Use::Sealed), line(0, 0, Use::SealedOnly))
        .await;
    app.node().gate(1).await.unwrap();
    std::fs::remove_dir_all(app.app_folder()).unwrap();
    app.node().gate(1).await.unwrap();
    app.put("current", before).await;
    refused(app.node().gate(1).await);
}

/// The same data directory under another prefix of the bucket: another app.
#[tokio::test]
async fn a_line_seen_under_another_prefix_does_not_count() {
    let app = App::sealed(Use::SealedOnly).await;
    app.node().gate(1).await.unwrap();
    let kept = std::fs::read_to_string(app.seen_file()).unwrap();
    std::fs::write(app.seen_file(), kept.replace("\"p/\"", "\"q/\"")).unwrap();
    app.delete("current").await;
    app.delete("0000000000000000.id").await;
    app.delete(&app.copy(0)).await;
    app.unmark().await;
    app.node().gate(1).await.unwrap();
}

#[tokio::test]
async fn a_seen_line_of_a_later_form_refuses_the_app() {
    let app = App::sealed(Use::Sealed).await;
    app.node().gate(1).await.unwrap();
    let kept = std::fs::read_to_string(app.seen_file()).unwrap();
    for bad in [
        kept.replace("seen 1", "seen 2"),
        kept.replace("sealed", "sealed-more"),
        String::new(),
        "x".repeat(10_000),
    ] {
        std::fs::write(app.seen_file(), bad).unwrap();
        let node = app.node();
        let why = refused(node.gate(1).await);
        assert!(why.contains(app.seen_file().to_str().unwrap()), "{why}");
        assert_eq!(word(&node).as_deref(), Some("seen-unreadable"));
        std::fs::write(app.seen_file(), &kept).unwrap();
        again(&node, 1).await;
        assert!(!node.blocked());
    }
}

/// A node paused past its lease missed a rotation that finished, or a
/// conversion: what it acquires next, it acquires knowing.
#[tokio::test]
async fn a_new_epoch_knows_what_was_missed_before_it_acquires() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    app.advance(line(1, 0, Use::Sealed), line(1, 1, Use::SealedOnly))
        .await;
    node.gate(1).await.unwrap();
    assert_eq!(node.current().unwrap().number, 0, "the same epoch");
    node.gate(2).await.unwrap();
    assert_eq!(node.current(), Some(line(1, 1, Use::SealedOnly)));
}

/// What a restore opens: sealed objects as the object it asked for, plain ones
/// while the app may still have some.
#[tokio::test]
async fn a_restore_opens_what_its_app_may_hold_and_nothing_else() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    let (path, body) = app.seal(0, "wal").await;
    let object = (path.clone(), body.clone());
    assert_eq!(app.open(&node, 1, &object).await.unwrap(), PLAIN_FILE);
    let plain = (path.clone(), PLAIN_FILE.to_vec());
    assert_eq!(app.open(&node, 1, &plain).await.unwrap(), PLAIN_FILE);

    let wrong = |body: Vec<u8>| (path.clone(), body);
    let mut flipped = body.clone();
    *flipped.last_mut().unwrap() ^= 1;
    // Named by what was asked for: another's bytes at this path do not open.
    let elsewhere = app.seal(0, "wal2").await.1;
    let mut later = body.clone();
    later[7] = 9;
    let mut number = body.clone();
    number[15] = 7;
    for bad in [
        wrong(flipped),
        wrong(elsewhere),
        wrong(body[..60].to_vec()),
        wrong(body[..20].to_vec()),
        wrong(later),
        wrong(number),
    ] {
        let opened = app.open(&node, 1, &bad).await;
        let named = matches!(&opened, Err(NotOpened::Corrupt(why)) if why.contains(path.as_ref()));
        assert!(named, "{opened:?}");
        assert!(!node.blocked());
    }

    app.advance(line(0, 0, Use::Sealed), line(0, 0, Use::SealedOnly))
        .await;
    again(&node, 1).await;
    assert_eq!(app.open(&node, 1, &object).await.unwrap(), PLAIN_FILE);
    let opened = app.open(&node, 1, &plain).await;
    assert!(
        matches!(opened, Err(NotOpened::TakenNoMore(_))),
        "{opened:?}"
    );

    app.keys.rotate(app.secrets(), 0).await.unwrap();
    app.advance(line(1, 0, Use::SealedOnly), line(1, 1, Use::SealedOnly))
        .await;
    again(&node, 1).await;
    let opened = app.open(&node, 1, &object).await;
    assert!(matches!(&opened, Err(NotOpened::TakenNoMore(why)) if why.contains("none below 1")));
}

/// A node that starts, or runs, while a key is drawn: an object sealed under
/// the new number is met before the node knew of it.
#[tokio::test]
async fn an_object_under_a_number_drawn_since_is_opened() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let object = app.seal(1, "wal").await;
    assert_eq!(app.open(&node, 1, &object).await.unwrap(), PLAIN_FILE);
    assert_eq!(node.current().unwrap().number, 1);
}

/// It opens under a number that `current` does not name: an older line was put
/// back. The app is refused until one that names it is there.
#[tokio::test]
async fn an_object_above_the_current_number_refuses_the_app() {
    let app = App::sealed(Use::Sealed).await;
    let before = app.object("current").await;
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let object = app.seal(1, "wal").await;
    let after = app.object("current").await;
    app.put("current", before).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    let opened = app.open(&node, 1, &object).await;
    assert!(matches!(&opened, Err(NotOpened::Refused(why)) if why.contains("was put back")));
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("went-back"));
    app.put("current", after).await;
    again(&node, 1).await;
    assert!(!node.blocked());
}

/// A sealed object while nothing says that the app is sealed: the app is
/// refused, the object named, and the refusal ends with its cause: that one
/// object gone, or the app's data keys back.
#[tokio::test]
async fn a_sealed_object_that_nothing_explains_refuses_the_app_while_it_is_there() {
    let app = App::sealed(Use::Sealed).await;
    let object = app.seal(0, "wal").await;
    let names = ["current", "0000000000000000.id", &app.copy(0)];
    let mut kept = Vec::new();
    for name in names {
        kept.push((name, app.object(name).await));
        app.delete(name).await;
    }
    app.unmark().await;
    for back in [false, true] {
        let node = app.node();
        node.gate(1).await.unwrap();
        let opened = app.open(&node, 1, &object).await;
        let Err(NotOpened::Refused(why)) = opened else {
            panic!("{opened:?}");
        };
        for named in [
            object.0.as_ref(),
            "p/formats/acme/shop/state-keys/",
            "state status",
        ] {
            assert!(why.contains(named), "{named}: {why}");
        }
        again(&node, 1).await;
        assert!(node.blocked(), "the object is still there");
        assert_eq!(word(&node).as_deref(), Some("keys-gone"));
        refused(node.gate(1).await);
        if back {
            for (name, body) in &kept {
                app.put(name, body.clone()).await;
            }
        } else {
            app.inner.delete(&object.0).await.unwrap();
        }
        again(&node, 1).await;
        assert!(!node.blocked(), "back: {back}");
        let body = PutPayload::from(object.1.clone());
        app.inner.put(&object.0, body).await.unwrap();
    }
}

/// The read that a sealed object asks for is denied: nothing was learned, so it
/// says neither that the app's keys are gone, nor that its line went back.
#[tokio::test]
async fn a_denied_read_explains_no_object() {
    let app = App::sealed(Use::Sealed).await;
    let object = app.seal(0, "wal").await;
    let kept = app.object("current").await;
    app.put("current", b"none\n".to_vec()).await;
    app.unmark().await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.fault(Some(Fault::Denied));
    for _ in 0..2 {
        let opened = app.open(&node, 1, &object).await;
        assert!(matches!(&opened, Err(NotOpened::Bucket(why)) if why.contains("denied")));
        assert!(!node.blocked());
    }
    app.fault(None);
    app.put("current", kept).await;
    assert_eq!(app.open(&node, 1, &object).await.unwrap(), PLAIN_FILE);

    // The same for a number above the line that is known.
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let newer = app.seal(1, "wal2").await;
    app.fault(Some(Fault::Denied));
    let opened = app.open(&node, 1, &newer).await;
    assert!(matches!(&opened, Err(NotOpened::Bucket(why)) if why.contains("denied")));
    assert!(!node.blocked());
    app.fault(None);
    assert_eq!(app.open(&node, 1, &newer).await.unwrap(), PLAIN_FILE);
}

/// Every request has its time, one after the other: a slow bucket that answers
/// each is waited for, however many secrets keys there are.
#[tokio::test]
async fn a_read_has_time_for_each_request_it_makes() {
    let app = App::sealed(Use::Sealed).await;
    let mut secrets = vec![SecretsKey::generate().unwrap(); 3];
    secrets.push(app.secret.clone());
    app.fault(Some(Fault::Slow));
    let node = app.node_as(SealingConfig {
        secrets,
        on: true,
        serves: true,
        stale_after: STALE,
        ..SealingConfig::default()
    });
    node.gate(1).await.unwrap();
    assert_eq!(app.asked().len(), 6);

    // But not for longer than a lease is valid: those that acquire wait for it.
    let node = app.node_as(SealingConfig {
        secrets: (0..12).map(|_| SecretsKey::generate().unwrap()).collect(),
        on: true,
        serves: true,
        stale_after: STALE,
        ..SealingConfig::default()
    });
    let started = Instant::now();
    let all = futures_util::future::join_all((0..20).map(|_| node.gate(1))).await;
    for answer in all {
        let why = unavailable(answer);
        assert!(why.contains("the lease"), "{why}");
    }
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(300), "{took:?}");
    assert!(took < Duration::from_millis(480), "{took:?}");
}

/// An older data key under a secrets key that this node lacks: the actors whose
/// history needs it wait, by the name of that key, and the others run.
#[tokio::test]
async fn an_older_key_that_does_not_open_stops_only_who_needs_it() {
    let app = App::sealed(Use::Sealed).await;
    let object = app.seal(0, "wal").await;
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let newer = app.seal(1, "wal2").await;
    let other = SecretsKey::generate().unwrap();
    app.keys.wrap_again(app.secrets(), &other).await.unwrap();
    app.delete(&app.copy(0)).await;

    let node = app.node();
    node.gate(1).await.unwrap();
    assert_eq!(app.open(&node, 1, &newer).await.unwrap(), PLAIN_FILE);
    let opened = app.open(&node, 1, &object).await;
    assert!(matches!(&opened, Err(NotOpened::NoKey(why)) if why.contains(other.id())));
    assert!(!node.blocked());
    app.fault(Some(Fault::Hangs));
    let opened = app.open(&node, 1, &object).await;
    assert!(matches!(opened, Err(NotOpened::Bucket(_))), "{opened:?}");
}

/// Two apps whose names differ after a dot, and a write that nobody waits for,
/// each have a file of their own until it is whole.
#[test]
fn a_kept_line_is_written_whole_whoever_else_writes() {
    let dir = tempfile::tempdir().unwrap();
    let at = |app: &str| dir.path().join("acme").join(app);
    std::thread::scope(|scope| {
        for app in ["shop.v1", "shop.v2"] {
            for n in 0..8_usize {
                let at = at(app);
                scope.spawn(move || {
                    for _ in 0..20 {
                        write_file(&at, app.repeat(n + 1).as_bytes()).unwrap();
                    }
                });
            }
        }
    });
    for app in ["shop.v1", "shop.v2"] {
        let body = String::from_utf8(read_file(&at(app)).unwrap().unwrap()).unwrap();
        assert_eq!(body.replace(app, ""), "", "{body}");
    }
    let left = std::fs::read_dir(dir.path().join("acme")).unwrap().count();
    assert_eq!(left, 2, "nothing is left beside them");
}

/// Another key of the number that this node holds: neither is used.
#[tokio::test]
async fn another_key_under_the_same_number_refuses_the_app() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    for name in ["current", "0000000000000000.id", &app.copy(0)] {
        app.delete(name).await;
    }
    app.keys.first(app.secrets()).await.unwrap();
    app.advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    again(&node, 1).await;
    assert_eq!(word(&node).as_deref(), Some("keys-broken"));
}

/// What a witness held is opened under any number up to the one in use, by its
/// name, and only as that: the same bytes from the bucket are refused, and do not
/// count as having landed.
#[tokio::test]
async fn what_a_witness_held_is_opened_and_does_not_count_in_the_bucket() {
    let app = App::sealed(Use::Sealed).await;
    let (path, held) = app.seal(0, "wal").await;
    let node = app.node();
    assert!(!node.counts(&held), "nothing is known yet");
    node.gate(1).await.unwrap();
    assert!(node.counts(&held) && node.counts(PLAIN_FILE));
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    app.advance(line(1, 0, Use::Sealed), line(1, 1, Use::SealedOnly))
        .await;
    let late = app.node();
    for (node, epoch) in [(&node, 2), (&late, 1)] {
        node.gate(epoch).await.unwrap();
        let held = bytes::Bytes::from(held.clone());
        assert!(!node.counts(&held) && !node.counts(PLAIN_FILE));
        let opened = node.open_held(|| app.name("wal"), &path, held.clone());
        assert_eq!(opened.await.unwrap(), PLAIN_FILE);
        let other = node.open_held(|| app.name("wal2"), &path, held.clone());
        let Err(NotOpened::Corrupt(why)) = other.await else {
            panic!("it opened as another");
        };
        assert!(why.starts_with("the witness's copy of wal: "), "{why}");
        let stored = node.open_stored(|| app.name("wal"), &path, held, LIMIT);
        assert!(matches!(stored.await, Err(NotOpened::TakenNoMore(_))));
        assert!(!node.blocked());
    }
    // A node that thinks the app plain learns otherwise from the tail.
    let app = App::sealed(Use::Unused).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.advance(line(0, 0, Use::Unused), line(0, 0, Use::Sealed))
        .await;
    let (path, held) = app.seal(0, "wal").await;
    assert!(!node.counts(&held));
    let opened = node.open_held(|| app.name("wal"), &path, held.into());
    assert_eq!(opened.await.unwrap(), PLAIN_FILE);
    assert_eq!(node.number(), Some(0));
}

/// A tail under a number above the one that the app's line names, whose data key
/// is there: an older line was put back. It is not opened, the app stops, and
/// nothing in the bucket counts by that line.
#[tokio::test]
async fn a_tail_above_the_line_is_not_opened() {
    let app = App::sealed(Use::Sealed).await;
    let (_, first) = app.seal(0, "wal").await;
    let before = app.object("current").await;
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let (path, held) = app.seal(1, "wal").await;
    app.put("current", before).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    assert!(node.counts(&first));
    let opened = node.open_held(|| app.name("wal"), &path, held.into());
    let opened = opened.await;
    assert!(
        matches!(opened, Err(NotOpened::Refused(_))),
        "{:?}",
        opened.is_ok()
    );
    assert!(node.blocked());
    // The right line may say that nobody takes it.
    assert!(!node.counts(&first));
}

impl App {
    /// Opens `object` as what `actor restore` staged at `path`.
    async fn staged(
        &self,
        node: &Sealing,
        (path, object): &(StorePath, Vec<u8>),
    ) -> Result<bytes::Bytes, NotOpened> {
        let name = || self.name(path.filename().unwrap());
        node.open_staged(1, name, path, object.clone().into(), LIMIT)
            .await
    }
}

/// A staged object that is not opened because the node may not serve the app is
/// not refused for good, also when that trouble has passed by the time it is
/// asked; and one that no node will open is.
#[tokio::test]
async fn whether_a_staged_object_is_refused_for_good_is_said_by_its_error() {
    let app = App::sealed(Use::Sealed).await;
    let before = app.object("current").await;
    app.keys.rotate(app.secrets(), 0).await.unwrap();
    let after = app.object("current").await;
    let staged = app.seal(1, "a.ltx").await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.put("current", before).await;
    again(&node, 1).await;
    assert!(node.blocked());
    let not = app.staged(&node, &staged).await.unwrap_err();
    app.put("current", after).await;
    again(&node, 1).await;
    assert!(!node.blocked());
    assert_eq!(not.for_good(), None);
    assert_eq!(app.staged(&node, &staged).await.unwrap(), PLAIN_FILE);

    // Data key 0 was never read by this one, and may not be: another's may be.
    let old = app.seal(0, "b.ltx").await;
    let node = app.node();
    node.gate(1).await.unwrap();
    app.fault(Some(Fault::Denied));
    let not = app.staged(&node, &old).await.unwrap_err();
    assert!(
        matches!(&not, NotOpened::Refused(why) if why.contains("data key 0")),
        "{not:?}"
    );
    assert_eq!(not.for_good(), None);
    app.fault(None);
    // Its copy does not open.
    let mut copy = app.object(&app.copy(0)).await;
    *copy.last_mut().unwrap() ^= 1;
    app.put(&app.copy(0), copy).await;
    let not = app.staged(&node, &old).await.unwrap_err();
    assert!(not.for_good().is_some());
    assert!(!node.blocked());
}

/// A sealed object that was staged in an app without data keys ends its request.
/// The app is served as before, unlike beside such an object in its history.
#[tokio::test]
async fn a_staged_object_says_nothing_of_the_app() {
    let app = App::sealed(Use::Sealed).await;
    let object = app.seal(0, "a.ltx").await;
    let off = SealingConfig {
        on: false,
        ..SealingConfig::default()
    };
    // The app's own keys do: a node that did not look yet refuses it from then on.
    let node = app.node_as(off.clone());
    let not = app.staged(&node, &object).await.unwrap_err();
    assert_eq!(not.for_good(), None);
    refused(node.gate(1).await);
    for name in ["current", "0000000000000000.id", &app.copy(0)] {
        app.delete(name).await;
    }
    app.unmark().await;
    for (node, on) in [(app.node(), true), (app.node_as(off), false)] {
        node.gate(1).await.unwrap();
        let not = app.staged(&node, &object).await.unwrap_err();
        let why = not.for_good().unwrap();
        assert!(why.contains("and acme/shop is not"), "{why}");
        assert!(!node.blocked());
        assert_eq!(node.said().1.is_some(), on);
        node.gate(1).await.unwrap();
    }
    let node = app.node();
    node.gate(1).await.unwrap();
    app.open(&node, 1, &object).await.unwrap_err();
    assert!(node.blocked());
}

/// What a restore takes is counted in the LTX file, sealed or not.
#[tokio::test]
async fn a_file_over_the_limit_is_refused_in_either_form() {
    let app = App::sealed(Use::Sealed).await;
    let node = app.node();
    node.gate(1).await.unwrap();
    let (path, sealed) = app.seal(0, "wal").await;
    let name = || app.name("wal");
    let size = PLAIN_FILE.len() as u64;
    for object in [PLAIN_FILE.to_vec(), sealed] {
        for (limit, good) in [(size, true), (size - 1, false)] {
            let how = node.prepare(1, name, &path, &object, limit).await;
            let opened = how.and_then(|how| how.open(object.clone().into()));
            assert_eq!(opened.is_ok(), good, "{opened:?}");
        }
    }
}

/// A node has a new lease, and may not read the app's upgrade floor any more. It knows nothing, and
/// asks at rest once a minute, not each period; once it may, it knows again.
#[tokio::test(start_paused = true)]
async fn a_floor_that_is_denied_is_asked_for_once_a_minute_at_rest() {
    let app = App::new();
    let store: Arc<dyn ObjectStore> = app.bucket.clone();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.prefix = "p".into();
    config.lease =
        wasmkeep_cluster::lease::LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
    let node = Cluster::new(&config, &StateRoot::new("", "acme", "shop")).unwrap();
    let begins = || {
        node.validity.invalidate();
        let _ = node
            .validity
            .publish(Some(crate::cluster::now().plus(600_000)));
        *node.lease_since.lock().unwrap() =
            Some((node.validity.epoch(), std::time::Instant::now()));
    };
    let period = Duration::from_secs(3);
    let reads = Arc::<crate::apps::AppReads>::default();
    let follows = Arc::clone(&node).follow_state_keys(Arc::clone(&reads), period);
    let follows = tokio::spawn(follows);
    let looks = async || {
        app.asked();
        tokio::time::sleep(Duration::from_secs(600)).await;
        let asked = app.asked();
        asked.iter().filter(|one| *one == "GET /current").count()
    };
    // It starts.
    looks().await;
    begins();
    assert_eq!(looks().await, 1, "one for the epoch");
    assert_eq!(looks().await, 0, "and nothing at rest");

    app.fault(Some(Fault::FloorDenied));
    begins();
    let denied = looks().await;
    assert!((9..=11).contains(&denied), "{denied}");
    // The change marker has it look at once, and then as before.
    app.asked();
    reads.marker_moves_now(None);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        app.asked().first().map(String::as_str),
        Some("GET /current")
    );
    let denied = looks().await;
    assert!((9..=11).contains(&denied), "{denied}");
    assert_eq!(
        node.sealing().known().standing.epoch(),
        Some(node.validity.epoch() - 1)
    );
    app.fault(None);
    assert_eq!(looks().await, 1);
    assert_eq!(
        node.sealing().known().standing.epoch(),
        Some(node.validity.epoch())
    );
    follows.abort();
}

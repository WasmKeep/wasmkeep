#![allow(clippy::unwrap_used, clippy::panic)] // test code

use std::sync::{Mutex, MutexGuard, PoisonError};

use futures_util::StreamExt as _;
use object_store::memory::InMemory;
use object_store::{CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, PutResult};

use super::*;

mod asks;
mod carry;
mod commands;
mod files;
mod finish;

type Stream<T> = futures_util::stream::BoxStream<'static, object_store::Result<T>>;

const FOLDER: &str = "prod/formats/acme/shop/state-keys";

fn secrets_key(byte: &str) -> SecretsKey {
    SecretsKey::from_text(&byte.repeat(32), "k").unwrap()
}

fn two_keys() -> [SecretsKey; 2] {
    [secrets_key("11"), secrets_key("22")]
}

fn place() -> Place<'static> {
    Place::new("prod", "acme", "shop")
}

fn plain(byte: u8) -> Plain {
    Zeroizing::new([byte; PLAIN_LEN])
}

/// What goes wrong with one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// A write is refused, and does not land.
    Refused,
    /// A write lands, and its answer is lost.
    Lost,
    /// A write is given up unanswered, and lands before the next one.
    Late,
    /// A write is given up unanswered, and lands once the command is over.
    AfterAll,
    /// A write does not land and nothing answers any more: the command died.
    Down,
    /// A write lands and nothing answers any more.
    LostThenDown,
    /// A read is refused.
    Read,
}

const FAULTS: [Fault; 7] = [
    Fault::Refused,
    Fault::Lost,
    Fault::Late,
    Fault::AfterAll,
    Fault::Down,
    Fault::LostThenDown,
    Fault::Read,
];

#[derive(Debug, Default)]
struct Plan {
    /// The write (or the read) it hits, counted from 0.
    fault: Option<(usize, Fault)>,
    writes: usize,
    reads: usize,
    hit: bool,
    down: bool,
    /// Writes under way, and whether each waits for the command's end.
    under_way: Vec<(bool, StorePath, PutPayload, PutOptions)>,
}

/// A bucket that fails as told, and notes what no command may do to a data
/// key: a delete, a copy, a write without a condition, or a replacement of
/// anything but `current` and the app's floor. The probe and the change marker
/// are aside.
#[derive(Debug, Default)]
struct Bucket {
    inner: Arc<InMemory>,
    plan: Mutex<Plan>,
    broken: Arc<Mutex<Vec<String>>>,
    /// A command begins to draw a first key right after the next read that
    /// finds no `current`.
    appears: Mutex<bool>,
    /// Once an object of this name is written, another command writes these.
    follows: Mutex<Option<(String, Vec<Raw>)>>,
}

/// The record of the app's upgrade floor.
const FLOOR: &str = "prod/formats/acme/shop/floor";

/// The lock of a restore of the whole app.
const RESTORE_LOCK: &str = "prod/apps/acme/shop/restore-lock";

/// An object's name and body.
type Raw = (String, Vec<u8>);

fn failure() -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: "failed".into(),
    }
}

impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("test bucket")
    }
}

impl Bucket {
    fn plan(&self) -> MutexGuard<'_, Plan> {
        self.plan.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn land(&self, all: bool) {
        let landing: Vec<_> = {
            let mut plan = self.plan();
            let (now, later) = std::mem::take(&mut plan.under_way)
                .into_iter()
                .partition(|(wait, ..)| all || !wait);
            plan.under_way = later;
            now
        };
        for (_, at, payload, options) in landing {
            let _ = self.inner.put_opts(&at, payload, options).await;
        }
    }

    /// The command is over: what it left under way lands, and the bucket
    /// answers again. Whether the fault was met.
    async fn heal(&self) -> bool {
        self.land(true).await;
        std::mem::take(&mut *self.plan()).hit
    }

    fn note(&self, what: String) {
        self.broken.lock().unwrap().push(what);
    }
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        at: &StorePath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let allowed = match options.mode {
            PutMode::Create => true,
            PutMode::Update(_) => {
                at.as_ref().starts_with("prod/probe/")
                    || at.as_ref() == format!("{FOLDER}/current")
                    || at.as_ref() == FLOOR
                    || at.as_ref() == RESTORE_LOCK
            }
            PutMode::Overwrite => {
                // Its date is all that it says.
                let tried = format!("{FOLDER}-tried/");
                at.as_ref() == "prod/apps/acme/shop/changed" || at.as_ref().starts_with(&tried)
            }
        };
        if !allowed {
            self.note(format!("{:?} of {at}", options.mode));
        }
        self.land(false).await;
        let fault = {
            let mut plan = self.plan();
            if plan.down {
                return Err(failure());
            }
            let nth = plan.writes;
            plan.writes += 1;
            let fault = plan
                .fault
                .filter(|(n, fault)| *n == nth && *fault != Fault::Read)
                .map(|(_, fault)| fault);
            plan.hit |= fault.is_some();
            plan.down |= matches!(fault, Some(Fault::Down | Fault::LostThenDown));
            if matches!(fault, Some(Fault::Late | Fault::AfterAll)) {
                let wait = fault == Some(Fault::AfterAll);
                plan.under_way
                    .push((wait, at.clone(), payload.clone(), options.clone()));
            }
            fault
        };
        if matches!(fault, None | Some(Fault::Lost | Fault::LostThenDown)) {
            let answer = self.inner.put_opts(at, payload, options).await;
            let follows = {
                let mut follows = self.follows.lock().unwrap();
                let now = follows
                    .as_ref()
                    .is_some_and(|(name, _)| at.filename() == Some(name));
                now.then(|| follows.take()).flatten()
            };
            for (name, body) in follows.into_iter().flat_map(|(_, raw)| raw) {
                // A whole key, for one beside the folder.
                let name = match name.starts_with("prod/") {
                    true => StorePath::from(name),
                    false => StorePath::from(format!("{FOLDER}/{name}")),
                };
                self.inner.put(&name, body.into()).await?;
            }
            if fault.is_none() {
                return answer;
            }
        }
        Err(failure())
    }

    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.note(format!("multipart write of {at}"));
        self.inner.put_multipart_opts(at, options).await
    }

    async fn get_opts(
        &self,
        at: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        {
            let mut plan = self.plan();
            let nth = plan.reads;
            plan.reads += 1;
            let refused = plan.fault == Some((nth, Fault::Read));
            plan.hit |= refused;
            if refused || plan.down {
                return Err(failure());
            }
        }
        let found = self.inner.get_opts(at, options).await;
        if found.is_err() && std::mem::take(&mut *self.appears.lock().unwrap()) {
            for (name, body) in [("current", NONE), ("0000000000000000.id", b"x\n")] {
                let name = StorePath::from(format!("{FOLDER}/{name}"));
                self.inner.put(&name, body.to_vec().into()).await?;
            }
        }
        found
    }

    fn delete_stream(&self, locations: Stream<StorePath>) -> Stream<StorePath> {
        let (inner, broken) = (Arc::clone(&self.inner), Arc::clone(&self.broken));
        let noted = locations.inspect(move |at| {
            if let Ok(at) = at
                && !at.as_ref().starts_with("prod/probe/")
            {
                broken.lock().unwrap().push(format!("delete of {at}"));
            }
        });
        inner.delete_stream(noted.boxed())
    }

    fn list(&self, prefix: Option<&StorePath>) -> Stream<ObjectMeta> {
        if self.plan().down {
            return futures_util::stream::iter([Err(failure())]).boxed();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.note(format!("copy over {to}"));
        self.inner.copy_opts(from, to, options).await
    }
}

fn app_in(store: Arc<dyn ObjectStore>) -> StateKeys {
    StateKeys::new(store, "prod", "acme", "shop")
}

/// With a floor, as every app that a command gets to write to.
fn new_app() -> (Arc<Bucket>, StateKeys) {
    let bucket = Arc::new(Bucket::default());
    let body = floor::encode(floor::ABSENT);
    let floor = StorePath::from(FLOOR);
    let put = bucket.inner.put(&floor, body.into());
    futures_util::FutureExt::now_or_never(put).unwrap().unwrap();
    let app = app_in(bucket.clone());
    (bucket, app)
}

async fn put_raw(app: &StateKeys, name: &str, body: &[u8]) {
    let body = PutPayload::from(body.to_vec());
    app.store.put(&app.path(name), body).await.unwrap();
}

async fn body_of(app: &StateKeys, name: &str) -> Option<Vec<u8>> {
    app.fetch(name).await.unwrap().map(|(body, _)| body)
}

/// What must hold after anything: no number has two keys, every copy opens,
/// a number with a copy still has its reservation, `current` opens under
/// each of `keys`, every key given out is still the one its number gives,
/// and nothing was deleted or written over.
async fn check(bucket: &Bucket, keys: &[SecretsKey], given: &[(u64, Plain)], when: &str) {
    let app = app_in(bucket.inner.clone());
    if let Ok(Glance::Stands(line)) = app.glance().await
        && line.used > Use::Unused
    {
        assert_eq!(app.marked().await, Ok(Marked::Sealed), "{when}");
    }
    for (number, listed) in app.list().await.unwrap() {
        let mut copies = Vec::new();
        for id in &listed.under {
            let key = keys.iter().find(|k| k.id() == id).unwrap();
            let copy = app.open(std::slice::from_ref(key), number).await;
            copies.push(copy.unwrap_or_else(|e| panic!("{when}: {number}: {e}")));
        }
        assert!(copies.windows(2).all(|w| w[0] == w[1]), "{when}: {number}");
        assert!(listed.reserved, "{when}: {number} was never reserved");
    }
    if let Some(current) = app.current().await.unwrap() {
        for key in keys {
            let opened = app.open(std::slice::from_ref(key), current.number).await;
            assert!(opened.is_ok(), "{when}: {current:?}: {:?}", opened.err());
        }
    }
    for (number, plain) in given {
        let now = app.open(keys, *number).await;
        assert!(now.as_ref() == Ok(plain), "{when}: {number} is another key");
    }
    let broken = bucket.broken.lock().unwrap();
    assert!(broken.is_empty(), "{when}: {broken:?}");
}

#[test]
fn a_copy_opens_only_as_itself() {
    let key = secrets_key("11");
    let object = wrap(&key, &place(), 7, &plain(9)).unwrap();
    assert_eq!(object.len(), 208);
    assert!(unwrap_copy(&key, &place(), 7, &object).unwrap() == plain(9));
    // Two copies of one key differ, by their nonces.
    assert_ne!(object, wrap(&key, &place(), 7, &plain(9)).unwrap());

    let name = |n| StateKeyError::Tampered(copy_name(n, key.id()));
    for (other, number) in [
        (Place::new("elsewhere", "acme", "shop"), 7),
        (Place::new("prod", "acmes", "hop"), 7),
        (Place::new("prod", "acme", "blog"), 7),
        (place(), 8),
    ] {
        let opened = unwrap_copy(&key, &other, number, &object).map(drop);
        assert_eq!(opened, Err(name(number)), "{other:?} {number}");
    }
    let other = unwrap_copy(&secrets_key("22"), &place(), 7, &object).map(drop);
    assert!(matches!(other, Err(StateKeyError::Corrupt(_))), "{other:?}");
}

#[test]
fn an_altered_or_cut_copy_does_not_open() {
    let key = secrets_key("11");
    let object = wrap(&key, &place(), 7, &plain(9)).unwrap();
    for at in 0..object.len() {
        for bit in 0..8 {
            let mut altered = object.clone();
            altered[at] ^= 1 << bit;
            assert!(
                unwrap_copy(&key, &place(), 7, &altered).is_err(),
                "byte {at}, bit {bit}"
            );
        }
        assert!(unwrap_copy(&key, &place(), 7, &object[..at]).is_err());
    }
    let longer = [object.as_slice(), b"\n"].concat();
    assert!(unwrap_copy(&key, &place(), 7, &longer).is_err());
}

/// The gate table's test of an unknown form.
#[test]
fn a_wrapped_key_of_a_later_form_is_refused() {
    let key = secrets_key("11");
    let object = wrap(&key, &place(), 7, &plain(9)).unwrap();
    let text = String::from_utf8(object).unwrap();
    let later = text.replacen("key 1\n", "key 2\n", 1);
    let refused = unwrap_copy(&key, &place(), 7, later.as_bytes()).map(drop);
    let name = copy_name(7, key.id());
    assert_eq!(refused, Err(StateKeyError::LaterForm(name)));
}

/// One secrets key at one place gives another key to each use of it: what
/// one sealed, no other opens, with the same nonce and associated data.
#[test]
fn wrapping_shares_no_derived_key_with_secrets() {
    let key = secrets_key("11");
    let nonce = || Nonce::assume_unique_for_key([0; NONCE_LEN]);
    let mut sealed = Vec::new();
    for (salt, label) in [
        (SALT, FORMAT),
        (b"wasmkeep-secrets", "wasmkeep-secrets 1"),
        // The label alone is enough.
        (SALT, "wasmkeep-secrets 1"),
        (b"wasmkeep-secrets", FORMAT),
    ] {
        let mut data = [0; 32];
        let _tag = key
            .derive(salt, label, &place(), &AES_256_GCM)
            .unwrap()
            .seal_in_place_separate_tag(nonce(), Aad::empty(), &mut data)
            .unwrap();
        sealed.push(data);
    }
    sealed.sort_unstable();
    sealed.dedup();
    assert_eq!(sealed.len(), 4);
}

/// The format, pinned: `scripts/test_state_key.py` makes the same objects
/// on its own. Keys already in buckets must keep opening.
#[test]
fn the_known_copies_still_open_and_wrap_the_same() {
    let text = include_str!("../state_key_known_objects.txt");
    let mut count = 0;
    for block in text.split("\n\n").skip(1) {
        let field = |name: &str| {
            let line = block.lines().find_map(|l| l.strip_prefix(name)).unwrap();
            line.strip_prefix(' ').unwrap()
        };
        let key = SecretsKey::from_text(field("secrets-key"), "k").unwrap();
        let known = Place::new(field("prefix"), field("tenant"), field("app"));
        let number = field("number").parse().unwrap();
        let created: u64 = field("created").parse().unwrap();
        let created_hex = format!("{created:016x}");
        let bytes = [field("data-key"), field("id"), created_hex.as_str()].concat();
        let known_plain: Plain = Zeroizing::new(unhex(&bytes).unwrap().try_into().unwrap());
        let nonce = unhex(field("nonce")).unwrap().try_into().unwrap();
        let object = unhex(field("object")).unwrap();
        assert_eq!(copy_name(number, key.id()), field("name"));
        assert_eq!(
            wrap_with_nonce(&key, &known, number, &known_plain, nonce).unwrap(),
            object
        );
        assert!(unwrap_copy(&key, &known, number, &object).unwrap() == known_plain);
        assert_eq!(created_ms(&known_plain), created);
        let line = field("current");
        let read = Line::decode(format!("{line}\n").as_bytes()).unwrap();
        let data_key = data_key(number, &known_plain);
        assert_eq!(read.check(&data_key, &known), Ok(()));
        let made = read.current.sign(&data_key, &known).unwrap();
        assert_eq!(made.encode(), format!("{line}\n").into_bytes());
        count += 1;
    }
    assert_eq!(count, 2);
}

/// The names in the bucket: those the tests of `app delete`, `--recreate`,
/// the restores, their undo and prune keep through each.
#[tokio::test]
async fn a_first_key_is_reserved_wrapped_and_current() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    assert!(app.read_current(&keys).await.unwrap().is_none());
    let first = app.first(&keys).await.unwrap();
    assert_eq!(first.number(), 0);

    let mut names: Vec<String> = app
        .store
        .list(Some(&"prod/formats".into()))
        .map(|m| m.unwrap().location.to_string())
        .collect()
        .await;
    names.sort();
    let mut expected = vec![
        FLOOR.to_owned(),
        format!("{FOLDER}/0000000000000000.id"),
        format!("{FOLDER}/0000000000000000.{}", keys[0].id()),
        format!("{FOLDER}/0000000000000000.{}", keys[1].id()),
        format!("{FOLDER}/current"),
    ];
    expected.sort();
    assert_eq!(names, expected);
    let current = body_of(&app, CURRENT).await.unwrap();
    let start = b"0000000000000000 0000000000000000 unused ";
    assert!(current.starts_with(start) && current.len() == start.len() + 65);
    let id = body_of(&app, "0000000000000000.id").await.unwrap();
    assert_eq!(id, format!("{}\n", first.id()).into_bytes());
    // The app's nodes are told, and no probe is left.
    let marker = StorePath::from("prod/apps/acme/shop/changed");
    assert!(bucket.inner.head(&marker).await.is_ok());
    assert_eq!(
        bucket.inner.list(Some(&"prod/probe".into())).count().await,
        0
    );

    // Again: the same key, whichever secrets key opens it, and it is the
    // one in the bucket: what one sealed the other opens.
    let root = wasmkeep_cluster::state_root::StateRoot::new("prod", "acme", "shop");
    let name = crate::sealed::ObjectName::history(&root, "c", "a", "wal/x");
    let object = crate::sealed::seal(&first, &name, b"LTX1".to_vec()).unwrap();
    for key in &keys {
        let again = app.first(std::slice::from_ref(key)).await.unwrap();
        assert_eq!((again.number(), again.id()), (0, first.id()));
        let accept = crate::sealed::Accept::SealedOnly;
        assert!(crate::sealed::open([&again], &name, object.clone(), 4, accept).is_ok());
    }
    check(&bucket, &keys, &[], "a first key").await;
}

#[tokio::test]
async fn a_rotation_adds_a_number_and_keeps_the_ones_before() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let mut given = vec![(0, app.open(&keys, 0).await.unwrap())];
    for from in 0..3 {
        let next = app.rotate(&keys, from).await.unwrap();
        assert_eq!(next.number(), from + 1);
        given.push((from + 1, app.open(&keys, from + 1).await.unwrap()));
    }
    assert!(given.windows(2).all(|w| w[0].1 != w[1].1), "one key twice");
    assert_eq!(app.current().await.unwrap().unwrap().number, 3);
    // From a number that is not current any more: refused, nothing drawn.
    let late = app.rotate(&keys, 1).await.map(drop);
    assert_eq!(late, Err(StateKeyError::Moved(Some(3))));
    assert_eq!(app.list().await.unwrap().len(), 4);
    check(&bucket, &keys, &given, "rotations").await;
}

const fn current(number: u64, oldest: u64, used: Use) -> Current {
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

/// An app moves on by one write at a time and never back, and a rotation
/// carries what it finds. The keys below the oldest number accepted still
/// open here, for a backup that needs them.
#[tokio::test]
async fn an_app_only_moves_forward() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let steps = [
        current(0, 0, Use::Unused),
        current(0, 0, Use::Sealed),
        current(0, 0, Use::SealedOnly),
    ];
    for step in steps.windows(2) {
        app.advance(&keys, step[0], step[1]).await.unwrap();
        assert_eq!(app.current().await.unwrap(), Some(step[1]));
        // Run again: done already. And back: refused.
        app.advance(&keys, step[0], step[1]).await.unwrap();
        let back = app.advance(&keys, step[1], step[0]).await;
        assert_eq!(back, Err(StateKeyError::Backward));
    }
    let stale = app.advance(&keys, steps[0], steps[1]).await;
    assert_eq!(stale, Err(StateKeyError::Moved(Some(0))));

    app.rotate(&keys, 0).await.unwrap();
    let rotated = current(1, 0, Use::SealedOnly);
    assert_eq!(app.current().await.unwrap(), Some(rotated));
    let raised = current(1, 1, Use::SealedOnly);
    app.advance(&keys, rotated, raised).await.unwrap();
    for to in [
        rotated,
        current(1, 2, Use::SealedOnly),
        current(2, 1, Use::SealedOnly),
        current(1, 1, Use::Sealed),
    ] {
        let refused = app.advance(&keys, raised, to).await;
        assert_eq!(refused, Err(StateKeyError::Backward), "{to:?}");
    }
    app.rotate(&keys, 1).await.unwrap();
    let now = current(2, 1, Use::SealedOnly);
    assert_eq!(app.current().await.unwrap(), Some(now));
    assert!(app.read(&keys, 0).await.is_ok());
    check(&bucket, &keys, &[], "every step").await;
}

/// `current` gone, with a key beside it, is not an app without data keys,
/// and nothing draws another in its place. The keys can still be wrapped.
#[tokio::test]
async fn an_app_whose_current_is_gone_is_not_taken_for_a_new_one() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    assert_eq!(app.current().await, Ok(None));
    app.first(&keys[..1]).await.unwrap();
    bucket.inner.delete(&app.path(CURRENT)).await.unwrap();
    let gone = StateKeyError::CurrentGone;
    assert_eq!(app.current().await, Err(gone.clone()));
    assert_eq!(app.first(&keys).await.map(drop), Err(gone.clone()));
    assert_eq!(app.rotate(&keys, 0).await.map(drop), Err(gone.clone()));
    assert_eq!(app.read_current(&keys).await.map(drop), Err(gone));
    let done = app.wrap_again(&keys[..1], &keys[1]).await.unwrap();
    assert_eq!(done.wrapped, [0]);
}

/// A key's time is its own: wrapped again, it keeps it, whatever dates its
/// objects have.
#[tokio::test(start_paused = true)]
async fn a_key_keeps_the_time_it_was_drawn_at() {
    let (_, app) = new_app();
    let keys = two_keys();
    let before = crate::alarm::now_ms();
    app.first(&keys[..1]).await.unwrap();
    let created = app.created_ms(&keys, 0).await.unwrap();
    assert!((before..=crate::alarm::now_ms()).contains(&created));
    std::thread::sleep(Duration::from_millis(5));
    app.wrap_again(&keys[..1], &keys[1]).await.unwrap();
    assert_eq!(app.created_ms(&keys[1..], 0).await, Ok(created));
    app.rotate(&keys, 0).await.unwrap();
    assert!(app.created_ms(&keys, 1).await.unwrap() > created);
    assert_eq!(app.created_ms(&keys, 0).await, Ok(created));
}

/// A wrong clock gives an unknown age, or one rotation too early, and never a
/// loop: whoever rotates by age gives the new key its own time, which is not
/// old to it, and is unknown to whoever is behind.
#[test]
fn a_wrong_clock_never_rotates_in_a_loop() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let now = FIRST_MS + 100 * DAY;
    assert_eq!(age(now, now), Some(Duration::ZERO));
    assert_eq!(age(now - DAY, now), Some(Duration::from_millis(DAY)));
    for unknown in [now + 1, u64::MAX, FIRST_MS - 1, 0] {
        assert_eq!(age(unknown, now), None, "{unknown}");
    }
    assert_eq!(age(now, 0), None);

    // Nodes that rotate at 90 days, each by its own clock: right, ten years
    // ahead, twenty ahead, and at the epoch. Each looks at the key in turn.
    let clocks = [now, now + 3_650 * DAY, now + 7_300 * DAY, 0];
    let mut created = now - 91 * DAY;
    let mut rotations = 0;
    for round in 0..1000_u64 {
        for clock in clocks {
            let clock = clock + round * 1000;
            if age(created, clock).is_some_and(|age| age > Duration::from_millis(90 * DAY)) {
                created = clock;
                rotations += 1;
            }
        }
    }
    assert_eq!(rotations, 3, "one per clock that is ahead of the last");
}

/// A line is of its app, its prefix and its data key, whole: nobody without
/// that key makes one, and every command and reader that holds it refuses a
/// line that is not. An old one is authentic, and is seen to be behind.
#[tokio::test]
async fn an_altered_current_is_refused() {
    let (_, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let old = body_of(&app, CURRENT).await.unwrap();
    let (unused, sealed) = (current(0, 0, Use::Unused), current(0, 0, Use::Sealed));
    app.advance(&keys, unused, sealed).await.unwrap();
    app.rotate(&keys, 0).await.unwrap();
    let now = body_of(&app, CURRENT).await.unwrap();
    let stands = current(1, 0, Use::Sealed);
    assert_eq!(app.read_current(&keys).await.unwrap().unwrap().0, stands);

    let text = String::from_utf8(now.clone()).unwrap();
    let key = app.read(&keys, 1).await.unwrap();
    let line = |place: &Place<'_>, key: &DataKey| stands.sign(key, place).unwrap().encode();
    assert_eq!(line(&place(), &key), now);
    let mut forged = vec![
        // Back to plain, and another number, with the MAC as it was.
        text.replace("sealed", "unused").into_bytes(),
        text.replacen("0000000000000001", "0000000000000000", 1)
            .into_bytes(),
        text.replace("0000000000000000", "0000000000000001")
            .into_bytes(),
        format!("{} \n", stands.shown()).into_bytes(),
        // Another place's, and one made with the key of another number.
        line(&Place::new("elsewhere", "acme", "shop"), &key),
        line(&Place::new("prod", "acme", "blog"), &key),
        line(&place(), &app.read(&keys, 0).await.unwrap()),
    ];
    for at in stands.shown().len() + 1..now.len() - 1 {
        let mut altered = now.clone();
        altered[at] = if altered[at] == b'0' { b'1' } else { b'0' };
        forged.push(altered);
    }
    for body in forged {
        put_raw(&app, CURRENT, &body).await;
        let shown = String::from_utf8_lossy(&body).into_owned();
        let error = StateKeyError::Forged;
        let read = app.read_current(&keys).await.map(drop);
        assert_eq!(read, Err(error.clone()), "{shown}");
        let first = app.first(&keys).await.map(drop);
        assert_eq!(first, Err(error.clone()), "{shown}");
        for from in [0, 1] {
            let rotated = app.rotate(&keys, from).await.map(drop);
            assert_eq!(rotated, Err(error.clone()), "{shown}");
        }
        let to = current(1, 1, Use::Sealed);
        assert_eq!(app.advance(&keys, stands, to).await, Err(error), "{shown}");
        assert_eq!(body_of(&app, CURRENT).await.unwrap(), body);
    }

    put_raw(&app, CURRENT, &old).await;
    let (back, _) = app.read_current(&keys).await.unwrap().unwrap();
    assert!(back == unused && back.is_behind(&stands) && !stands.is_behind(&back));
    for (now, seen) in [
        (current(1, 0, Use::Sealed), current(2, 0, Use::Sealed)),
        (current(2, 0, Use::Sealed), current(2, 1, Use::Sealed)),
        (current(3, 1, Use::Sealed), current(2, 1, Use::SealedOnly)),
    ] {
        assert!(now.is_behind(&seen) && !seen.is_behind(&seen), "{now:?}");
    }
}

/// A first key drawn between a node's read of `current` and its listing: the
/// node reads again, and does not take the app for one that lost it.
#[tokio::test]
async fn a_current_that_appears_during_a_read_is_found() {
    let (bucket, app) = new_app();
    *bucket.appears.lock().unwrap() = true;
    assert_eq!(app.current().await, Ok(None));
    assert!(!*bucket.appears.lock().unwrap(), "it never appeared");
    assert_eq!(body_of(&app, CURRENT).await.unwrap(), NONE);
}

#[derive(Debug, Clone, Copy)]
enum Command {
    First,
    Rotate,
    Seal,
    WrapAgain,
}

async fn run(app: &StateKeys, command: Command, keys: &[SecretsKey]) -> Result<(), StateKeyError> {
    match command {
        Command::First => app.first(keys).await.map(drop),
        Command::Rotate => app.rotate(keys, 0).await.map(drop),
        Command::Seal => {
            let [unused, sealed] = [Use::Unused, Use::Sealed].map(|used| current(0, 0, used));
            app.advance(keys, unused, sealed).await
        }
        Command::WrapAgain => {
            let done = app.wrap_again(&keys[..1], &keys[1]).await?;
            match done.lacking.into_iter().next() {
                Some((_, e)) => Err(e),
                None => Ok(()),
            }
        }
    }
}

/// Every request of every command fails in every way, one at a time: refused,
/// landed unanswered, landed late, or the last one of a command that died.
/// Whatever it said, nothing is lost and no number has two keys; and the
/// command, run again, ends its work.
#[tokio::test(start_paused = true)]
async fn no_failure_loses_a_key_or_gives_a_number_two() {
    for command in [
        Command::First,
        Command::Rotate,
        Command::Seal,
        Command::WrapAgain,
    ] {
        for fault in FAULTS {
            let mut met = 0;
            for nth in 0.. {
                let when = format!("{command:?}, {fault:?} at {nth}");
                let (bucket, app) = new_app();
                let keys = two_keys();
                let mut given = Vec::new();
                // Before: nothing; or a key, under one secrets key or both.
                let before = match command {
                    Command::First => &keys[..0],
                    Command::Rotate | Command::Seal => &keys[..],
                    Command::WrapAgain => &keys[..1],
                };
                if !before.is_empty() {
                    app.first(before).await.unwrap();
                    given.push((0, app.open(before, 0).await.unwrap()));
                }
                *bucket.plan() = Plan {
                    fault: Some((nth, fault)),
                    ..Plan::default()
                };
                let said = run(&app, command, &keys).await;
                let met_it = bucket.heal().await;
                // Whatever became of it, the app can be read, and only the
                // command that seals it does.
                let stands = app.current().await.unwrap();
                let sealed = stands.is_some_and(|now| now.used != Use::Unused);
                assert!(
                    !sealed || matches!(command, Command::Seal),
                    "{when}: {stands:?}"
                );
                if !met_it {
                    assert!(said.is_ok(), "{when}: {said:?}");
                    break;
                }
                met += 1;
                let under = if matches!(command, Command::WrapAgain) {
                    &keys[..1]
                } else {
                    &keys[..]
                };
                if said.is_ok() {
                    let current = app.current().await.unwrap().unwrap().number;
                    // A number is not given up for an answer that was lost.
                    let next = u64::from(matches!(command, Command::Rotate));
                    assert_eq!(current, next, "{when}");
                    given.push((current, app.open(&keys, current).await.unwrap()));
                }
                // One given up can be read as damaged by no one: the copies
                // that are there all open.
                let app_keys = if said.is_ok() { &keys[..] } else { under };
                check_under(&bucket, &keys, app_keys, &given, &when).await;

                let again = run(&app, command, &keys).await;
                let moved = matches!(command, Command::Rotate)
                    && matches!(again, Err(StateKeyError::Moved(Some(_))));
                assert!(again.is_ok() || moved, "{when}, again: {again:?}");
                check(&bucket, &keys, &given, &format!("{when}, again")).await;
            }
            // A seal writes twice: `current` and the marker.
            let least = if matches!(command, Command::Seal) {
                2
            } else {
                3
            };
            assert!(met >= least, "{command:?}: {fault:?} was met {met} times");
        }
    }
}

/// [`check`], `current` being asked of `current_under` only.
async fn check_under(
    bucket: &Bucket,
    keys: &[SecretsKey],
    current_under: &[SecretsKey],
    given: &[(u64, Plain)],
    when: &str,
) {
    if current_under.len() == keys.len() {
        return check(bucket, keys, given, when).await;
    }
    let app = app_in(bucket.inner.clone());
    for (number, plain) in given {
        let now = app.open(current_under, *number).await;
        assert!(now.as_ref() == Ok(plain), "{when}: {number} is another key");
    }
    let broken = bucket.broken.lock().unwrap();
    assert!(broken.is_empty(), "{when}: {broken:?}");
}

/// Commands at once, each holding one of two secrets keys: a number has one
/// key, whoever drew it, and all of them get the same first key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_racing_for_a_number_never_give_it_two_keys() {
    for _ in 0..10 {
        let (bucket, app) = new_app();
        let keys = two_keys();
        let racing: Vec<_> = (0..8)
            .map(|_| {
                let (app, keys) = (app.clone(), keys.clone());
                tokio::spawn(async move { app.first(&keys).await.unwrap() })
            })
            .collect();
        let mut firsts = Vec::new();
        for one in racing {
            let one = one.await.unwrap();
            firsts.push((one.number(), one.id()));
        }
        assert!(firsts.windows(2).all(|w| w[0] == w[1]), "{firsts:?}");
        let current = firsts[0].0;
        let given = [(current, app.open(&keys, current).await.unwrap())];

        // Rotations from one number: one moves `current`, the others draw
        // nothing that is used.
        let racing: Vec<_> = (0..8)
            .map(|_| {
                let (app, keys) = (app.clone(), keys.clone());
                tokio::spawn(async move { app.rotate(&keys, current).await })
            })
            .collect();
        let mut moved = Vec::new();
        for one in racing {
            match one.await.unwrap() {
                Ok(key) => moved.push(key.number()),
                Err(StateKeyError::Moved(_)) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(moved.len(), 1, "{moved:?}");
        // One new number each time, not one per command.
        assert_eq!(app.list().await.unwrap().into_keys().max(), Some(1));
        assert_eq!((current, moved[0]), (0, 1));
        assert_eq!(app.current().await.unwrap().unwrap().number, moved[0]);
        check(&bucket, &keys, &given, "a race").await;
    }
}

/// A number whose command died before it wrapped anything is not used
/// again, and a name of an unknown shape holds its number too.
#[tokio::test(start_paused = true)]
async fn a_number_once_taken_is_never_taken_again() {
    let (_, app) = new_app();
    let keys = two_keys();
    put_raw(&app, CURRENT, NONE).await;
    put_raw(&app, &copy_name(0, RESERVATION), b"x\n").await;
    put_raw(&app, "0000000000000004.later", b"x").await;
    assert_eq!(app.current().await, Ok(None));
    assert_eq!(app.first(&keys).await.unwrap().number(), 5);
    assert_eq!(
        app.read(&keys, 0).await.map(drop),
        Err(StateKeyError::Unwrapped(0))
    );
    // None left: refused by name, not wrapped around to 0.
    put_raw(&app, "ffffffffffffffff.id", b"x\n").await;
    let none = app.rotate(&keys, 5).await.map(drop);
    let last = StateKeyError::LastNumber("ffffffffffffffff".into());
    assert_eq!(none, Err(last));
}

/// `current` whose key is gone is an error: not the number below, which
/// would seal under a key the operator replaced, and not a new key.
#[tokio::test]
async fn a_current_key_that_is_missing_is_an_error() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    app.rotate(&keys, 0).await.unwrap();
    for name in app.list().await.unwrap()[&1].under.iter() {
        let copy = app.path(&copy_name(1, name));
        bucket.inner.delete(&copy).await.unwrap();
    }
    let error = StateKeyError::Unwrapped(1);
    assert_eq!(app.read_current(&keys).await.map(drop), Err(error.clone()));
    assert_eq!(app.first(&keys).await.map(drop), Err(error.clone()));
    let reservation = app.path(&copy_name(1, RESERVATION));
    bucket.inner.delete(&reservation).await.unwrap();
    let error = StateKeyError::Missing(1);
    assert_eq!(app.read_current(&keys).await.map(drop), Err(error));
    // Unreadable: neither absent nor replaced. A field less or more, an
    // oldest number above it, another spelling, another use.
    for body in [
        &b"0000000000000001\n"[..],
        b"0000000000000001 0000000000000000\n",
        b"0000000000000001 0000000000000000 sealed\n",
        b"0000000000000001 0000000000000002 sealed 00\n",
        b"0000000000000001 0000000000000000 sealed 00",
        b"0000000000000001 0000000000000000 sealed 0\n",
        b"0000000000000001 0000000000000000 sealed 00 00\n",
        b"0000000000000001 0000000000000000 open 00\n",
        b"1 0 sealed 00\n",
        b"none",
        b"",
    ] {
        put_raw(&app, CURRENT, body).await;
        let error = StateKeyError::Corrupt(CURRENT.into());
        assert_eq!(app.first(&keys).await.map(drop), Err(error.clone()));
        assert_eq!(app.rotate(&keys, 1).await.map(drop), Err(error));
        assert_eq!(body_of(&app, CURRENT).await.unwrap(), body);
    }
}

#[tokio::test]
async fn a_reader_without_the_secrets_key_is_told_which_it_needs() {
    let (_, app) = new_app();
    let [one, two] = two_keys();
    app.first(std::slice::from_ref(&one)).await.unwrap();
    let refused = app.read(std::slice::from_ref(&two), 0).await.unwrap_err();
    assert!(refused.to_string().contains(one.id()), "{refused}");
    let under = vec![one.id().to_owned()];
    let expected = StateKeyError::OtherSecretsKeys { number: 0, under };
    assert_eq!(refused, expected);
    let none = app.rotate(&[], 0).await.map(drop);
    assert_eq!(none, Err(StateKeyError::NoSecretsKey));
}

/// A change of secrets key: every number is wrapped again, by opening it.
#[tokio::test(start_paused = true)]
async fn wrapping_again_covers_every_number_and_draws_none() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    app.first(old).await.unwrap();
    app.rotate(old, 0).await.unwrap();
    let mut given = Vec::new();
    for n in [0, 1] {
        given.push((n, app.open(old, n).await.unwrap()));
    }
    let done = app.wrap_again(old, &new[0]).await.unwrap();
    assert_eq!((done.wrapped, done.lacking), (vec![0, 1], vec![]));
    for (n, plain) in &given {
        // The new key alone opens them, once the old one is destroyed.
        assert!(app.open(new, *n).await.unwrap() == *plain);
    }
    let done = app.wrap_again(new, &new[0]).await.unwrap();
    assert_eq!((done.already, done.wrapped), (vec![0, 1], vec![]));
    check(&bucket, &keys, &given, "wrapping again").await;

    // What it cannot wrap, it names, and does the rest: a number under a
    // third key, one never wrapped, and a copy that is damaged.
    let third = secrets_key("33");
    let only_third = std::slice::from_ref(&third);
    // Nobody draws a key without opening the current one.
    let refused = app.rotate(only_third, 1).await.map(drop);
    assert!(matches!(
        refused,
        Err(StateKeyError::OtherSecretsKeys { number: 1, .. })
    ));
    let copy = wrap(&third, &place(), 2, &plain(9)).unwrap();
    put_raw(&app, &copy_name(2, third.id()), &copy).await;
    assert_eq!(app.rotate(&keys, 1).await.unwrap().number(), 3);
    put_raw(&app, &copy_name(4, RESERVATION), b"x\n").await;
    let damaged = copy_name(0, new[0].id());
    put_raw(&app, &damaged, b"damaged").await;
    let done = app.wrap_again(old, &new[0]).await.unwrap();
    assert_eq!((done.wrapped, done.already), (vec![], vec![1, 3]));
    let under = vec![third.id().to_owned()];
    assert_eq!(
        done.lacking,
        [
            (0, StateKeyError::Corrupt(damaged.clone())),
            (2, StateKeyError::OtherSecretsKeys { number: 2, under }),
            (4, StateKeyError::Unwrapped(4)),
        ]
    );
    // A damaged copy is left as it is, and another still opens the number.
    assert_eq!(body_of(&app, &damaged).await.unwrap(), b"damaged");
    assert!(app.open(&keys, 0).await.unwrap() == given[0].1);
}

/// The next number is never wrapped under fewer secrets keys than the one
/// before: whoever holds one of the others only would lose it.
#[tokio::test(start_paused = true)]
async fn a_rotation_needs_every_secrets_key_of_the_number_before() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    app.first(&keys).await.unwrap();
    let uncovered = |key: &SecretsKey| {
        Err(StateKeyError::Uncovered {
            number: 0,
            missing: vec![key.id().to_owned()],
        })
    };
    assert_eq!(app.rotate(old, 0).await.map(drop), uncovered(&new[0]));
    assert_eq!(app.rotate(new, 0).await.map(drop), uncovered(&old[0]));
    // Refused before a number is taken.
    assert_eq!(app.list().await.unwrap().len(), 1);
    assert_eq!(app.rotate(&keys, 0).await.unwrap().number(), 1);
    check(&bucket, &keys, &[], "a rotation").await;

    // A command that wraps every number again while a rotation is under way,
    // after its first look: seen before `current` moves.
    let (bucket, app) = new_app();
    app.first(old).await.unwrap();
    let first = app.open(old, 0).await.unwrap();
    let copy = wrap(&new[0], &place(), 0, &first).unwrap();
    let raw = (copy_name(0, new[0].id()), copy);
    *bucket.follows.lock().unwrap() = Some((copy_name(1, old[0].id()), vec![raw]));
    assert_eq!(app.rotate(old, 0).await.map(drop), uncovered(&new[0]));
    assert_eq!(app.current().await.unwrap().unwrap().number, 0);
    // With both, it goes past the number that was left.
    assert_eq!(app.rotate(&keys, 0).await.unwrap().number(), 2);
    check(&bucket, &keys, &[], "a rotation that was refused").await;

    // And the other way round: a number drawn after the wrapping looked is
    // wrapped too.
    let (bucket, app) = new_app();
    app.first(old).await.unwrap();
    let late = plain(7);
    let raw = vec![
        (copy_name(1, RESERVATION), format!("{}\n", id_of(&late))),
        (
            copy_name(1, old[0].id()),
            String::from_utf8(wrap(&old[0], &place(), 1, &late).unwrap()).unwrap(),
        ),
    ];
    let raw = raw.into_iter().map(|(n, b)| (n, b.into_bytes())).collect();
    *bucket.follows.lock().unwrap() = Some((copy_name(0, new[0].id()), raw));
    let done = app.wrap_again(old, &new[0]).await.unwrap();
    assert_eq!((done.wrapped, done.lacking), (vec![0, 1], vec![]));
    assert!(app.open(new, 1).await.unwrap() == late);
}

/// Random bytes that repeat repeat no nonce, unless the copy is the same.
#[test]
fn randomness_that_repeats_repeats_no_nonce() {
    let [one, two] = two_keys();
    let random = [4; 32];
    let nonce = |key: &SecretsKey, place: &Place<'_>, number, plain: &Plain, random| {
        let object = wrap_with_random(key, place, number, plain, random).unwrap();
        assert!(unwrap_copy(key, place, number, &object).unwrap() == *plain);
        let text = String::from_utf8(object).unwrap();
        text.lines().nth(2).unwrap().to_owned()
    };
    let blog = Place::new("prod", "acme", "blog");
    let mut later = plain(9);
    later[PLAIN_LEN - 1] ^= 1;
    let mut nonces = vec![
        nonce(&one, &place(), 7, &plain(9), &random),
        nonce(&two, &place(), 7, &plain(9), &random),
        nonce(&one, &blog, 7, &plain(9), &random),
        nonce(&one, &place(), 8, &plain(9), &random),
        nonce(&one, &place(), 7, &plain(8), &random),
        nonce(&one, &place(), 7, &later, &random),
        nonce(&one, &place(), 7, &plain(9), &[5; 32]),
    ];
    let all = nonces.len();
    nonces.sort_unstable();
    nonces.dedup();
    assert_eq!(nonces.len(), all);
}

/// One request, and no listing, whatever is there.
#[tokio::test]
async fn a_glance_is_one_read() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    let glance = async || {
        let before = bucket.plan().reads;
        let found = app.glance().await;
        assert_eq!(bucket.plan().reads, before + 1);
        found
    };
    assert_eq!(glance().await, Ok(Glance::Absent));
    put_raw(&app, CURRENT, NONE).await;
    assert_eq!(glance().await, Ok(Glance::NoKey));
    app.first(&keys).await.unwrap();
    let unused = current(0, 0, Use::Unused);
    assert_eq!(glance().await, Ok(Glance::Stands(unused)));
    // Gone beside its keys: absent to a glance, an error to a whole read.
    bucket.inner.delete(&app.path(CURRENT)).await.unwrap();
    assert_eq!(glance().await, Ok(Glance::Absent));
    assert_eq!(app.current().await, Err(StateKeyError::CurrentGone));
    put_raw(&app, CURRENT, b"later\n").await;
    assert_eq!(glance().await, Err(StateKeyError::Corrupt(CURRENT.into())));
}

/// Two keys for one number, which no command here writes: neither is used.
#[tokio::test]
async fn copies_of_one_number_that_differ_are_refused() {
    let (_, app) = new_app();
    let [one, two] = two_keys();
    let first = app.first(std::slice::from_ref(&one)).await.unwrap();
    let other = wrap(&two, &place(), 0, &plain(9)).unwrap();
    put_raw(&app, &copy_name(0, two.id()), &other).await;
    let both = [one, two];
    let differ = Err(StateKeyError::Differ(0));
    assert_eq!(app.read(&both, 0).await.map(drop), differ);
    // A reader that holds one secrets key sees one copy: the reservation
    // tells it which is right.
    let right = app.read(&both[..1], 0).await.unwrap();
    assert_eq!(right.id(), first.id());
    assert_eq!(app.read(&both[1..], 0).await.map(drop), differ);
    let done = app.wrap_again(&both[..1], &both[1]).await.unwrap();
    assert_eq!(done.lacking, [(0, StateKeyError::Differ(0))]);
}

/// A bucket copied under another prefix: the keys do not open as that
/// prefix's, and do as the one they come from.
#[tokio::test]
async fn a_key_copied_under_another_prefix_opens_as_its_own_prefix() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let there = StateKeys::new(bucket.inner.clone(), "moved", "acme", "shop");
    let name = copy_name(0, keys[0].id());
    let object = body_of(&app, &name).await.unwrap();
    put_raw(&there, &name, &object).await;
    let current = body_of(&app, CURRENT).await.unwrap();
    put_raw(&there, CURRENT, &current).await;
    let error = StateKeyError::Tampered(name);
    assert_eq!(there.read_current(&keys).await.map(drop), Err(error));
    let object = unwrap_copy(&keys[0], &app.place(), 0, &object).unwrap();
    assert!(object == app.open(&keys, 0).await.unwrap());
}

/// A bucket that ignores a write's condition would let one command write
/// over another's key: refused before anything is drawn.
#[tokio::test]
async fn a_bucket_without_conditional_writes_gets_no_data_key() {
    #[derive(Debug)]
    struct Lax(InMemory);
    impl std::fmt::Display for Lax {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("lax")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for Lax {
        async fn put_opts(
            &self,
            at: &StorePath,
            payload: PutPayload,
            _: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.0.put(at, payload).await
        }
        async fn put_multipart_opts(
            &self,
            at: &StorePath,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(at, options).await
        }
        async fn get_opts(
            &self,
            at: &StorePath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.0.get_opts(at, options).await
        }
        fn delete_stream(&self, locations: Stream<StorePath>) -> Stream<StorePath> {
            self.0.delete_stream(locations)
        }
        fn list(&self, prefix: Option<&StorePath>) -> Stream<ObjectMeta> {
            self.0.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<ListResult> {
            self.0.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }
    let store: Arc<dyn ObjectStore> = Arc::new(Lax(InMemory::new()));
    let app = app_in(store.clone());
    let refused = app.first(&two_keys()).await.map(drop);
    assert!(matches!(refused, Err(StateKeyError::Unsafe(_))));
    assert_eq!(store.list(None).count().await, 0, "something was written");
}

#[tokio::test]
async fn no_debug_and_no_error_shows_a_key() {
    let (_, app) = new_app();
    let keys = two_keys();
    let first = app.first(&keys).await.unwrap();
    let bytes = app.open(&keys, 0).await.unwrap();
    let mut shown = format!("{app:?} {first:?} {:?}", app.list().await.unwrap());
    let other = [secrets_key("33")];
    for error in [
        app.read(&other, 0).await.unwrap_err(),
        app.rotate(&keys, 9).await.unwrap_err(),
        unwrap_copy(&keys[0], &place(), 1, b"wasmkeep-state-key 1\n").unwrap_err(),
    ] {
        shown.push_str(&format!(" {error} {error:?}"));
    }
    // Eight bytes of a key in a row, in hex or as numbers: the random ids that
    // are shown cannot hold them by chance.
    let secrets = [&bytes[..KEY_LEN], &[0x11; KEY_LEN], &[0x22; KEY_LEN]];
    let leaks = |text: &str| {
        secrets.iter().flat_map(|key| key.windows(8)).any(|part| {
            let numbers = format!("{part:?}");
            text.contains(&hex(part)) || text.contains(numbers.trim_matches(['[', ']']))
        })
    };
    for key in secrets {
        assert!(leaks(&hex(key)) && leaks(&format!("{key:?}")));
    }
    assert!(!leaks(&shown), "{shown}");
}

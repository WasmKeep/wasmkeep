//! The witness's store ([ADR 0046]): the durable state machine behind the
//! three witness calls, over a serialized disk adapter ([`Disk`]).
//!
//! - [`Store::append`] holds one segment of an owner's tenure, answered
//!   "held" only once its file and directory are synced; "no room" past
//!   the store's bound; refused after a seal of that tenure.
//! - [`Store::landed`] drops what the bucket now holds.
//! - Both that and a seal are written on a full disk too, if the adapter kept
//!   room for them ([`Disk::stage_kept`]); while none is kept, no new segment
//!   is held.
//! - [`Store::seal`] fences a tenure for good (durable before it answers)
//!   and returns what it holds above the head given.
//! - The store's id is drawn once, when its directory is created, and is
//!   never replaced in place: every call names the id it expects, so a node
//!   back with an empty disk answers as another store, never "nothing held".
//!   A failed sync poisons the store until it is reopened.
//! - A tenure is over, as far as the store can know, once a later tenure of
//!   the same actor exists on it: that one named this store in its record,
//!   which a record does only when it carries no pointer to an earlier
//!   tenure (rule 4). The earlier tenure takes no append any more, and once
//!   it holds nothing [`Store::retire`] removes its files. The newest
//!   tenure of an actor is kept, sealed or not: it is what refuses a late
//!   append, and what tells a seal at a head behind its landings so.
//! - A tenure whose owner's last `landed` never came keeps its bytes until
//!   a sweep ([`Store::sweep`]) finds that the actor's ownership record
//!   shows the tenure over, or that the bucket shows them: its last
//!   segment read back from the actor's history with the same bytes, and
//!   every earlier one listed. What it holds up to that segment is
//!   then dropped as that landing would have dropped it, a bounded number
//!   of segments a call. When a sweep runs (a tenure no owner called about
//!   for an hour) is the node's; the store decides only on what the bucket
//!   showed.
//!
//! A node keeps one store per data directory (`<data_dir>/witness/`) and
//! answers the calls on its cluster port (the server's `cluster::witness`).
//! Owners append and tell landings (the server's `replica::peer`); a takeover
//! seals and uploads what it returns before it restores
//! ([`crate::takeover::resolve`]). The simulations drive this same module
//! over a crashable in-memory disk. [`codec`] is the body of the calls,
//! `wasmkeep-witness 1`.
//!
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::collections::BTreeMap;
use std::time::Duration;

#[path = "witness/beat.rs"]
pub mod beat;
#[path = "witness/codec.rs"]
pub mod codec;

pub const ACTOR_BYTES: usize = 4 * 1024 * 1024;
pub const STORE_BYTES: usize = 256 * 1024 * 1024;
/// What the store holds of one tenure at most: an append past either bound
/// is answered "no room" (the owner's write then waits for the bucket, and
/// the owner tells the store that segment landed before its next append).
/// So a seal's answer is bounded ([`codec::ANSWER_BYTES`]).
pub const TENURE_BYTES: usize = 2 * ACTOR_BYTES;
pub const TENURE_ENTRIES: usize = 8192;
/// The longest component of an actor's name on a store: a component is a
/// directory or file name on its disk, with `@` and 16 hex digits after the
/// last one, under the 255 bytes most file systems allow.
pub const COMPONENT_BYTES: usize = 200;
/// The directory of the tenures under the store's root: no actor's name can
/// meet the store's own files (`id`), whatever its tenant is called.
const TENURES: &str = "tenures/";
pub const BACKLOG_AGE: Duration = Duration::from_secs(2);
pub const ANSWER_WAIT: Duration = Duration::from_secs(1);

const STORE_HEADER: &[u8] = b"wasmkeep-witness-store 1\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreId(pub [u8; 16]);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub generation: u64,
    pub txid: u64,
}

impl Position {
    pub fn valid(self) -> bool {
        (self.generation == 0) == (self.txid == 0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Append {
    pub actor: String,
    pub generation: u64,
    pub segment: Position,
    pub parent: Position,
    pub bytes: Vec<u8>,
}

impl Append {
    pub fn valid(&self) -> bool {
        actor_valid(&self.actor)
            && self.generation > 0
            && self.segment.generation == self.generation
            && self.segment.valid()
            && self.parent.valid()
            && self.parent.generation <= self.generation
            && self.parent.txid.checked_add(1) == Some(self.segment.txid)
            && !self.bytes.is_empty()
    }
}

pub fn actor_valid(actor: &str) -> bool {
    !actor.is_empty()
        && actor.len() <= 512
        && actor.split('/').all(|s| {
            !s.is_empty()
                && s.len() <= COMPONENT_BYTES
                && s != "."
                && s != ".."
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The disk refused: what was done, to which path, and the system's
    /// error, for this node's own log. A call is answered `Failed`, never
    /// with this text.
    Disk(String),
    Poisoned,
    Corrupt,
    Invalid,
    WrongStore,
    Sealed,
    Conflict,
    Gap,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Disk(why) => why,
            Self::Poisoned => "an earlier disk error left it refusing work until it is reopened",
            Self::Corrupt => "it holds something this version cannot read",
            Self::Invalid => "an invalid request",
            Self::WrongStore => "another store was asked for",
            Self::Sealed => "the tenure is sealed",
            Self::Conflict => "it holds other bytes there",
            Self::Gap => "the position does not follow what it holds",
        })
    }
}

/// A serialized adapter for one directory. `stage` creates a replacement
/// file, never overwriting a committed inode. `sync_file` fsyncs that file.
/// `sync_directory` installs it atomically and fsyncs the directory (and any
/// newly created ancestors). After a crash, an installation is either absent
/// or complete, never torn. Removal is likewise staged until directory sync.
/// `files` includes committed installations only; temporary files are ignored.
/// The adapter must retain the old inode until replacement is safe. An error
/// from `sync_file`, `sync_directory` or `remove` may mean an operation
/// landed; the store then refuses work until reopened. An error from `stage`
/// installs nothing (a key the disk cannot hold, a full disk): that call
/// fails, and the store goes on.
pub trait Disk {
    fn files(&mut self) -> Result<BTreeMap<String, Vec<u8>>, Error>;
    fn stage(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error>;
    fn sync_file(&mut self, key: &str) -> Result<(), Error>;
    fn sync_directory(&mut self) -> Result<(), Error>;
    fn remove(&mut self, key: &str) -> Result<(), Error>;

    /// [`Self::stage`] for a landing or a seal, the two writes that a full disk must not
    /// refuse: what is held can go only after the one, and a takeover goes on only after the
    /// other. An adapter that keeps some room for them gives it back here.
    fn stage_kept(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.stage(key, bytes)
    }

    /// Whether room is kept for those two, asked before a segment is held that was not held
    /// before, and when a store that holds some is opened. An adapter may take the room aside
    /// now, if there is any.
    fn keeps_room(&mut self) -> bool {
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    Held,
    NoRoom,
}

#[derive(Debug, Clone, Default)]
struct Tenure {
    base: Position,
    landed: Position,
    sealed: bool,
    entries: BTreeMap<u64, Append>,
    /// Which tenure of this name this is, in this process: drawn when the
    /// store first knows it, never written. A tenure forgotten and known
    /// again (an app created again, whose generations start over) is
    /// another one, which a sweep judged on the first never touches.
    serial: u64,
}

impl Tenure {
    fn head(&self) -> Position {
        self.entries
            .last_key_value()
            .map_or(self.landed, |(_, a)| a.segment)
    }

    /// Whether one more segment of `len` bytes stays within what the store
    /// holds of one tenure.
    fn room(&self, len: usize) -> bool {
        let held: usize = self.entries.values().map(|a| a.bytes.len()).sum();
        self.entries.len() < TENURE_ENTRIES && held.saturating_add(len) <= TENURE_BYTES
    }
}

#[derive(Debug)]
pub struct Store<D> {
    disk: D,
    id: StoreId,
    tenures: BTreeMap<(String, u64), Tenure>,
    /// Tenures to retire: each holds nothing and is below a later tenure of
    /// its actor ([`Store::retire`]).
    passed: std::collections::BTreeSet<(String, u64)>,
    bytes: usize,
    capacity: usize,
    poisoned: bool,
    /// Tenures whose `landed` file was at their base's txid, as a 0.12.0
    /// node could store it (see [`Store::open`]).
    landings_at_base: Vec<(String, u64)>,
    /// The next [`Tenure::serial`].
    serials: u64,
    #[cfg(test)]
    mutation: Mutation,
}

/// A tenure the store holds bytes of, as a sweep judges it: the last
/// segment it holds, which the sweep reads back from the actor's history
/// under [`Held::key`], and which tenure of its name it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub actor: String,
    pub generation: u64,
    /// The last segment held.
    pub segment: Position,
    /// Its parent: with the segment, its key in the bucket.
    pub parent: Position,
    /// Its length in bytes.
    pub len: usize,
    /// What the tenure holds in all, in bytes.
    pub bytes: usize,
    /// The first segment held: a sweep lists the history from its key on.
    pub first: Position,
    serial: u64,
}

impl Held {
    /// The segment's key under the actor's history: the key its owner's
    /// upload, or a takeover's, names it by (`replication::segment_key`).
    pub fn key(&self) -> String {
        format!(
            "wal/{:016x}-{:016x}-{:016x}.ltx",
            self.segment.txid, self.segment.generation, self.parent.generation
        )
    }

    /// Which tenure of its name this is, among those the store has known
    /// since it was opened: one known again after it was forgotten (an app
    /// created again) has another.
    pub fn serial(&self) -> u64 {
        self.serial
    }

    /// Where a sweep's listing of the history's segments starts: the
    /// first held segment's transaction, as its key begins (every key of
    /// that transaction or a later one sorts after it).
    pub fn first_key(&self) -> String {
        format!("wal/{:016x}", self.first.txid)
    }
}

/// What the bucket shows of a tenure's history, read by a sweep with the
/// store's lock free ([`Store::sweep`]).
#[derive(Debug, Clone, Copy)]
pub struct Shown<'a> {
    /// What the bucket returned under [`Held::key`]: `None` for no such
    /// object, or one not read (another length).
    pub last: Option<&'a [u8]>,
    /// The segment keys listed under the actor's history, relative to it
    /// (`wal/...`), from [`Held::first_key`] up to the last held segment,
    /// as far as the listing went. A key missing here is a key not shown,
    /// never a key shown absent: a listing cut short keeps bytes, it drops
    /// none.
    pub keys: &'a std::collections::BTreeSet<String>,
    /// The actor's ownership record, read after the judgment, showed the
    /// tenure over (`takeover::over`), or was gone with the app's
    /// generation floor above it (`takeover::removed_over`): no takeover
    /// asks for what it holds any more, whatever the bucket still lists.
    /// `false` for a record not read, or unreadable.
    pub over: bool,
}

/// What [`Store::sweep`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Swept {
    /// The bucket shows the tenure's segments up to the one judged: this
    /// many bytes held up to it were dropped, and nothing is left there.
    Dropped(usize),
    /// As [`Swept::Dropped`], but the call dropped only as many segments
    /// as it was allowed, up to an intermediate one, with a landing mark
    /// there: the rest up to the segment judged is for another call.
    More(usize),
    /// The record does not show the tenure over, and the bucket did not
    /// return that segment with those bytes: kept.
    NotCovered,
    /// The tenure no longer holds that segment (it landed, or the tenure
    /// was forgotten): nothing to do.
    Gone,
}

impl<D: Disk> Store<D> {
    /// `fresh_id` must be newly generated by the future adapter, not derived
    /// from a node name. It is used only for a genuinely empty directory.
    pub fn open(mut disk: D, fresh_id: StoreId, capacity: usize) -> Result<Self, Error> {
        let files = disk.files()?;
        let id = match files.get("id") {
            Some(bytes) => StoreId(
                bytes
                    .strip_prefix(STORE_HEADER)
                    .ok_or(Error::Corrupt)?
                    .try_into()
                    .map_err(|_| Error::Corrupt)?,
            ),
            None if files.is_empty() => {
                let mut bytes = STORE_HEADER.to_vec();
                bytes.extend(fresh_id.0);
                disk.stage("id", &bytes)?;
                disk.sync_file("id")?;
                disk.sync_directory()?;
                fresh_id
            }
            None => return Err(Error::Corrupt),
        };
        let mut store = Self {
            disk,
            id,
            tenures: BTreeMap::new(),
            passed: std::collections::BTreeSet::new(),
            bytes: 0,
            capacity,
            poisoned: false,
            landings_at_base: Vec::new(),
            serials: 0,
            #[cfg(test)]
            mutation: Mutation::None,
        };
        // A `landed` file at the txid of a base of an earlier generation, as
        // 0.12.0 stored it (`landed` stores none now), by its key.
        let mut at_base = Vec::new();
        // Base records precede segments logically, regardless of listing order.
        for (key, bytes) in &files {
            if key == "id" {
                continue;
            }
            let (actor, generation, suffix) = split_key(key)?;
            if suffix == "base" {
                let base = decode_position(bytes)?;
                if base.generation > generation {
                    return Err(Error::Corrupt);
                }
                store.serials += 1;
                store.tenures.insert(
                    (actor.into(), generation),
                    Tenure {
                        base,
                        landed: base,
                        serial: store.serials,
                        ..Tenure::default()
                    },
                );
            }
        }
        for (key, bytes) in &files {
            if key == "id" {
                continue;
            }
            let (actor, generation, suffix) = split_key(key)?;
            let tenure = store
                .tenures
                .get_mut(&(actor.into(), generation))
                .ok_or(Error::Corrupt)?;
            match suffix {
                "base" => {}
                "landed" => {
                    let at = decode_position(bytes)?;
                    if at.generation != generation {
                        return Err(Error::Corrupt);
                    }
                    if at.txid == tenure.base.txid && tenure.base.generation < generation {
                        at_base.push((key, actor, generation, at));
                        continue;
                    }
                    if at.txid <= tenure.base.txid {
                        return Err(Error::Corrupt);
                    }
                    tenure.landed = at;
                }
                "sealed" if bytes.is_empty() => tenure.sealed = true,
                s if s.starts_with("wal/") => {
                    let (segment, parent) = parse_segment(s)?;
                    let a = Append {
                        actor: actor.into(),
                        generation,
                        segment,
                        parent,
                        bytes: bytes.clone(),
                    };
                    if !a.valid() || tenure.entries.insert(segment.txid, a).is_some() {
                        return Err(Error::Corrupt);
                    }
                }
                _ => return Err(Error::Corrupt),
            }
        }
        // Such a landing dropped nothing, so the base stays the watermark and
        // the file is removed below, unless what is held chains on it: a
        // seal whose base was durable and its mark not left the tenure open,
        // and the owner appended on the landing it told. It is then kept as
        // the start of that chain, as 0.12.0 held it.
        let mut stale = Vec::new();
        for (key, actor, generation, at) in at_base {
            let tenure = store
                .tenures
                .get_mut(&(actor.into(), generation))
                .ok_or(Error::Corrupt)?;
            if tenure
                .entries
                .values()
                .next()
                .is_some_and(|a| a.parent == at)
            {
                tenure.landed = at;
            } else {
                stale.push(key);
            }
            store.landings_at_base.push((actor.into(), generation));
        }
        for tenure in store.tenures.values_mut() {
            // A crash during deletion can leave files covered by the durable
            // watermark. They are never returned as an unresolved tail.
            tenure.entries.retain(|txid, _| *txid > tenure.landed.txid);
            let mut head = tenure.landed;
            for a in tenure.entries.values() {
                if a.parent != head {
                    return Err(Error::Corrupt);
                }
                head = a.segment;
                store.bytes = store
                    .bytes
                    .checked_add(a.bytes.len())
                    .ok_or(Error::Corrupt)?;
            }
        }
        for key in stale {
            store.disk.remove(key)?;
            store.disk.sync_directory()?;
        }
        // Complete interrupted deletions before making their space available.
        for key in files.keys() {
            if key == "id" {
                continue;
            }
            let (actor, generation, suffix) = split_key(key)?;
            if suffix.starts_with("wal/") {
                let (segment, _) = parse_segment(suffix)?;
                if segment.txid <= store.tenures[&(actor.into(), generation)].landed.txid {
                    store.disk.remove(key)?;
                    store.disk.sync_directory()?;
                }
            }
        }
        // Tenures a later one of their actor passed, left by an earlier
        // process or by a retirement cut short.
        let mut newest: Option<(&str, u64)> = None;
        for ((actor, generation), tenure) in store.tenures.iter().rev() {
            match newest {
                Some((a, n)) if a == actor => {
                    if *generation < n && tenure.entries.is_empty() {
                        store.passed.insert((actor.clone(), *generation));
                    }
                }
                _ => newest = Some((actor, *generation)),
            }
        }
        // What is held needs its landing: whoever looks learns now, not at the next append,
        // that there is no room for it. A store on a full disk opens all the same.
        if store.bytes > 0 {
            store.disk.keeps_room();
        }
        Ok(store)
    }

    #[cfg(test)]
    pub fn mutate(&mut self, mutation: Mutation) {
        self.mutation = mutation;
    }

    /// Takes the place of `before` in a process that goes on: no tenure of this
    /// store is taken for one that a sweep knows of that one.
    pub fn follows(&mut self, before: &Self) {
        self.serials = self.serials.max(before.serials);
    }

    /// Refuses all work from now on: its directory is not where it was.
    pub fn close(&mut self) {
        self.poisoned = true;
    }

    pub fn id(&self) -> StoreId {
        self.id
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    /// Held entries, for the node adapter's byte accounting after restart.
    pub fn entries(&self) -> impl Iterator<Item = &Append> {
        self.tenures.values().flat_map(|t| t.entries.values())
    }

    /// Tenures whose stored landing was at their base's txid, as 0.12.0
    /// could store it, when the store opened (the node logs them): removed,
    /// or kept as the start of what is held.
    pub fn landings_at_base(&self) -> &[(String, u64)] {
        &self.landings_at_base
    }

    pub fn into_disk(self) -> D {
        self.disk
    }

    /// Whether the store holds exactly this segment: the replay of an
    /// append it answered "held".
    pub fn holds(&self, a: &Append) -> bool {
        self.tenures
            .get(&(a.actor.clone(), a.generation))
            .and_then(|t| t.entries.get(&a.segment.txid))
            == Some(a)
    }

    /// The tenures on the store, the retired ones not counted.
    pub fn tenures(&self) -> usize {
        self.tenures.len()
    }

    /// The generation of the newest tenure of `actor` on the store.
    fn newest(&self, actor: &str) -> Option<u64> {
        self.tenures
            .range((actor.to_owned(), 0)..=(actor.to_owned(), u64::MAX))
            .next_back()
            .map(|((_, generation), _)| *generation)
    }

    /// Whether a later tenure of `actor` than `generation` is on the store:
    /// `generation` is over then (see the module's documentation).
    fn is_passed(&self, actor: &str, generation: u64) -> bool {
        self.newest(actor).is_some_and(|n| n > generation)
    }

    /// Queues for retirement the tenures of `actor` that hold nothing and
    /// are below its newest.
    fn pass(&mut self, actor: &str) {
        let Some(newest) = self.newest(actor) else {
            return;
        };
        let passed: Vec<u64> = self
            .tenures
            .range((actor.to_owned(), 0)..(actor.to_owned(), newest))
            .filter(|(_, t)| t.entries.is_empty())
            .map(|((_, generation), _)| *generation)
            .collect();
        for generation in passed {
            self.passed.insert((actor.to_owned(), generation));
        }
    }

    /// How many tenures wait for [`Store::retire`].
    pub fn retirable(&self) -> usize {
        self.passed.len()
    }

    /// Removes the files of one tenure that is over and holds nothing, and
    /// forgets it: its actor and generation, or `None` if none waits. The
    /// base goes last, so a retirement cut short leaves a tenure the store
    /// opens and retires again. No answer waits for this: the caller runs
    /// it between calls.
    ///
    /// A removal that fails does not poison the store: a tenure that is
    /// over and holds nothing takes no write any more (no append, no seal,
    /// and a landing told to it stores nothing), so whichever of its files
    /// are left, the store's other tenures are as they were. The tenure
    /// stays known, is not tried again by this process, and the next start
    /// retires it.
    pub fn retire(&mut self) -> Result<Option<(String, u64)>, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        #[cfg(test)]
        if self.mutation == Mutation::RetireNewest {
            let empty = self.tenures.iter().filter(|(_, t)| t.entries.is_empty());
            self.passed.extend(empty.map(|(key, _)| key.clone()));
        }
        while let Some(key) = self.passed.pop_first() {
            let passed = self.is_passed(&key.0, key.1);
            #[cfg(test)]
            let passed = passed || self.mutation == Mutation::RetireNewest;
            let Some(t) = self.tenures.get(&key).filter(|t| t.entries.is_empty()) else {
                continue;
            };
            if !passed {
                continue;
            }
            let prefix = prefix(&key.0, key.1);
            let mut files = Vec::new();
            if t.landed != t.base {
                files.push("landed");
            }
            if t.sealed {
                files.push("sealed");
            }
            files.push("base");
            for file in files {
                // Not poisoned on a failure: see above.
                self.disk.remove(&format!("{prefix}/{file}"))?;
                self.disk.sync_directory()?;
            }
            self.tenures.remove(&key);
            return Ok(Some(key));
        }
        Ok(None)
    }

    /// Removes one tenure of an actor whose name starts with `prefix`,
    /// with what it holds, and forgets it: its actor and generation, or
    /// `None` when none is left. For an app that was deleted, or created
    /// again since the store held these: its generations start over, and
    /// nothing a record of the new app names is among them. Segments go
    /// newest first, so what is left after a cut is still one chain.
    pub fn forget(&mut self, prefix: &str) -> Result<Option<(String, u64)>, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        #[cfg(test)]
        if self.mutation == Mutation::ForgetKeeps {
            return Ok(None);
        }
        let Some(key) = self
            .tenures
            .range((prefix.to_owned(), 0)..)
            .next()
            .map(|(key, _)| key.clone())
            .filter(|(actor, _)| actor.starts_with(prefix))
        else {
            return Ok(None);
        };
        let t = &self.tenures[&key];
        let dir = self::prefix(&key.0, key.1);
        let mut files: Vec<(String, Option<u64>)> = t
            .entries
            .iter()
            .rev()
            .map(|(txid, a)| (segment_key(a), Some(*txid)))
            .collect();
        if t.landed != t.base {
            files.push(("landed".into(), None));
        }
        if t.sealed {
            files.push(("sealed".into(), None));
        }
        files.push(("base".into(), None));
        for (file, txid) in files {
            let result = self
                .disk
                .remove(&format!("{dir}/{file}"))
                .and_then(|()| self.disk.sync_directory());
            if let Err(e) = result {
                self.poisoned = true;
                return Err(e);
            }
            if let Some(a) = txid.and_then(|txid| self.tenures.get_mut(&key)?.entries.remove(&txid))
            {
                self.bytes -= a.bytes.len();
            }
        }
        self.tenures.remove(&key);
        self.passed.remove(&key);
        Ok(Some(key))
    }

    /// Reject a wrong store identity or a poisoned disk before admission.
    pub fn ready(&self, expected: StoreId) -> Result<(), Error> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else if expected != self.id {
            Err(Error::WrongStore)
        } else {
            Ok(())
        }
    }

    fn persist(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.persist_as(key, bytes, false)
    }

    /// [`Self::persist`] of a landing or a seal ([`Disk::stage_kept`]).
    fn persist_kept(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.persist_as(key, bytes, true)
    }

    fn persist_as(&mut self, key: &str, bytes: &[u8], kept: bool) -> Result<(), Error> {
        #[cfg(test)]
        if self.mutation == Mutation::HeldBeforeSync && key.contains("/wal/") {
            return self.disk.stage(key, bytes);
        }
        // A key the disk cannot stage installs nothing: that call fails, and
        // the store, which may hold other actors' writes, goes on.
        if kept {
            self.disk.stage_kept(key, bytes)?;
        } else {
            self.disk.stage(key, bytes)?;
        }
        let result = self
            .disk
            .sync_file(key)
            .and_then(|()| self.disk.sync_directory());
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    pub fn append(&mut self, expected: StoreId, a: Append) -> Result<Answer, Error> {
        self.ready(expected)?;
        if !a.valid() {
            return Err(Error::Invalid);
        }
        let key = (a.actor.clone(), a.generation);
        // A tenure below a later one of its actor is over, whether its
        // files are still here or retired: nothing more is held for it.
        let passed = self.is_passed(&a.actor, a.generation);
        #[cfg(test)]
        let passed = passed && self.mutation != Mutation::AppendToPassed;
        if passed {
            return Err(Error::Sealed);
        }
        if let Some(t) = self.tenures.get(&key) {
            let sealed = t.sealed;
            #[cfg(test)]
            let sealed = sealed && self.mutation != Mutation::AppendAfterSeal;
            if sealed {
                return Err(Error::Sealed);
            }
            if let Some(old) = t.entries.get(&a.segment.txid) {
                return if old == &a {
                    Ok(Answer::Held)
                } else {
                    Err(Error::Conflict)
                };
            }
            // The exact bytes of a retired segment are no longer available
            // for comparison. Refuse a replay rather than claiming to hold it.
            if a.segment.txid <= t.landed.txid {
                return Err(Error::Conflict);
            }
            if a.parent != t.head() {
                return Err(Error::Gap);
            }
            let room = t.room(a.bytes.len());
            #[cfg(test)]
            let room = room || self.mutation == Mutation::NoTenureCap;
            if !room {
                return Ok(Answer::NoRoom);
            }
        }
        if a.bytes.len() > ACTOR_BYTES || a.bytes.len() > self.capacity.saturating_sub(self.bytes) {
            return Ok(Answer::NoRoom);
        }
        // Not on a disk that could not take its landing then.
        if !self.disk.keeps_room() {
            return Ok(Answer::NoRoom);
        }
        let prefix = prefix(&a.actor, a.generation);
        if !self.tenures.contains_key(&key) {
            self.persist(&format!("{prefix}/base"), &encode_position(a.parent))?;
            self.serials += 1;
            self.tenures.insert(
                key.clone(),
                Tenure {
                    base: a.parent,
                    landed: a.parent,
                    serial: self.serials,
                    ..Tenure::default()
                },
            );
            self.pass(&a.actor);
        }
        self.persist(&format!("{prefix}/{}", segment_key(&a)), &a.bytes)?;
        self.bytes += a.bytes.len();
        if let Some(t) = self.tenures.get_mut(&key) {
            t.entries.insert(a.segment.txid, a);
        }
        Ok(Answer::Held)
    }

    /// The caller supplies verified bucket progress on this exact chain.
    /// A later generation's numeric position alone is not such evidence.
    pub fn landed(
        &mut self,
        expected: StoreId,
        actor: &str,
        generation: u64,
        at: Position,
    ) -> Result<(), Error> {
        self.ready(expected)?;
        if !actor_valid(actor) || generation == 0 || !at.valid() || at.generation > generation {
            return Err(Error::Invalid);
        }
        let key = (actor.to_owned(), generation);
        // A store learns of a tenure only by an append (or a seal): being
        // told where the bucket is creates nothing. A hold asks this of a
        // store before its record names it, and a tenure here would pass
        // the actor's earlier ones while a record may still carry a tail
        // to one of them.
        #[cfg(test)]
        if self.mutation == Mutation::LandedCreates && !self.tenures.contains_key(&key) {
            let prefix = prefix(actor, generation);
            self.persist(&format!("{prefix}/base"), &encode_position(at))?;
            self.serials += 1;
            self.tenures.insert(
                key.clone(),
                Tenure {
                    base: at,
                    landed: at,
                    serial: self.serials,
                    ..Tenure::default()
                },
            );
            self.pass(actor);
            return Ok(());
        }
        let Some(t) = self.tenures.get(&key) else {
            return Ok(());
        };
        // A position of an earlier generation: a hold that has landed
        // nothing of its own generation yet says where the bucket is.
        // Answered as done, nothing stored, while the store holds no
        // segment of the tenure; with one, it is not a position of this
        // tenure's chain.
        if at.generation != generation {
            return if t.entries.is_empty() {
                Ok(())
            } else {
                Err(Error::Invalid)
            };
        }
        // Over and holding nothing: there is nothing to drop, and nothing
        // is written to a tenure that waits to be retired.
        if t.entries.is_empty() && self.is_passed(actor, generation) {
            return Ok(());
        }
        // Nothing held is at or below the base, which already covers such a
        // landing: answered as done, and not stored (a `landed` file there
        // is not a watermark above the base). A takeover can seal the
        // tenure at a late segment of an earlier generation, which becomes
        // its base, before the lapsed owner tells a landing it owes there.
        if at == t.landed || at.txid <= t.base.txid {
            return Ok(());
        }
        if at.txid < t.landed.txid {
            return Err(Error::Invalid);
        }
        let removed: Vec<_> = t
            .entries
            .range(..=at.txid)
            .map(|(_, a)| a.clone())
            .collect();
        let prefix = prefix(actor, generation);
        self.persist_kept(&format!("{prefix}/landed"), &encode_position(at))?;
        for a in &removed {
            let result = self
                .disk
                .remove(&format!("{prefix}/{}", segment_key(a)))
                .and_then(|()| self.disk.sync_directory());
            if result.is_err() {
                self.poisoned = true;
                return result;
            }
        }
        if let Some(t) = self.tenures.get_mut(&key) {
            t.landed = at;
            for a in removed {
                t.entries.remove(&a.segment.txid);
                self.bytes -= a.bytes.len();
            }
        }
        // A tenure already passed that this landing emptied.
        self.pass(actor);
        Ok(())
    }

    /// The tenures that hold something, each with its last segment: what
    /// a sweep judges.
    pub fn held(&self) -> impl Iterator<Item = Held> + '_ {
        self.tenures.iter().filter_map(|((actor, generation), t)| {
            let (_, last) = t.entries.last_key_value()?;
            Some(Held {
                actor: actor.clone(),
                generation: *generation,
                segment: last.segment,
                parent: last.parent,
                len: last.bytes.len(),
                bytes: t.entries.values().map(|a| a.bytes.len()).sum(),
                first: t
                    .entries
                    .first_key_value()
                    .map_or(last.segment, |(_, a)| a.segment),
                serial: t.serial,
            })
        })
    }

    /// Drops what the tenure `judged` holds up to the segment it was
    /// judged on, if the actor's ownership record shows the tenure over
    /// ([`Shown::over`]: the bucket held its writes, or an operator gave
    /// them up, and no takeover asks for them), or if the bucket shows
    /// every segment held up to there: the landing its owner owed, told by
    /// the bucket instead.
    ///
    /// Shown by the history, segment by segment (ADR 0046, amendments of 2026-12-12 and
    /// 2026-12-15), so that the landing mark never passes a segment the
    /// bucket did not hold:
    /// - the segment judged: the bucket returned its very bytes under
    ///   [`Held::key`];
    /// - each earlier one: its key is listed. The last segment alone would
    ///   rest on every writer landing a tenure's segments in order; this
    ///   does not.
    ///
    /// Nothing else in the history shows a segment: not a snapshot above it (an archive
    /// restored under the app's keys can hold one of another lineage with
    /// the same generation), and not a later generation (it also follows an
    /// accepted loss, where the bucket never held what the store holds).
    ///
    /// At most `most` segments a call (at least one): with more held up to
    /// the segment judged, the call drops that many, up to an intermediate
    /// segment, and answers [`Swept::More`]; the caller lets the store go
    /// and calls again with the same judgment. Between two calls the
    /// tenure is what a landing told at that segment leaves, which the
    /// store and every caller already handle; each call judges again.
    ///
    /// Only up to the segment judged, whatever was appended since the
    /// judgment (an owner that came back); only while the tenure still
    /// holds it, and is still the tenure judged ([`Tenure::serial`]). It
    /// goes the way of [`Store::landed`]: the landing mark first, then the
    /// segments, so a sweep cut short leaves a tenure the store opens
    /// with less held, never more. The tenure itself stays: its actor's
    /// newest is what refuses a late append and answers a seal behind
    /// its landing mark "behind"; an earlier one, emptied, is retired by
    /// [`Store::retire`].
    pub fn sweep(&mut self, judged: &Held, shown: Shown<'_>, most: usize) -> Result<Swept, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        #[cfg(test)]
        let unchecked = self.mutation == Mutation::SweepUnchecked;
        #[cfg(not(test))]
        let unchecked = false;
        let key = (judged.actor.clone(), judged.generation);
        let Some(t) = self
            .tenures
            .get(&key)
            .filter(|t| unchecked || t.serial == judged.serial)
        else {
            return Ok(Swept::Gone);
        };
        if !t.entries.get(&judged.segment.txid).is_some_and(|a| {
            unchecked || (a.segment == judged.segment && a.parent == judged.parent)
        }) {
            return Ok(Swept::Gone);
        }
        #[cfg(test)]
        let rule = Rule {
            last_only: self.mutation == Mutation::SweepUnlisted,
            later_generation: self.mutation == Mutation::SweepLaterGeneration,
        };
        #[cfg(not(test))]
        let rule = Rule::default();
        let covered = shown.over || shows(&t.entries, judged, shown, rule);
        #[cfg(test)]
        let covered = covered || self.mutation == Mutation::SweepWithoutBucket;
        if !covered {
            return Ok(Swept::NotCovered);
        }
        let at = judged.segment;
        #[cfg(test)]
        let at = if self.mutation == Mutation::SweepAll {
            t.head()
        } else {
            at
        };
        let mut up_to = t.entries.range(..=at.txid).map(|(_, a)| a.segment);
        let step = up_to.nth(most.max(1) - 1);
        let more = up_to.next().is_some();
        let at = if more { step.unwrap_or(at) } else { at };
        let before = self.bytes;
        self.landed(self.id, &judged.actor, judged.generation, at)?;
        let dropped = before - self.bytes;
        Ok(if more {
            Swept::More(dropped)
        } else {
            Swept::Dropped(dropped)
        })
    }

    /// Seal even an empty tenure: a delayed first append must be fenced too.
    /// `head` must be a verified point on this tenure's chain, not a listing
    /// maximum. The caller uploads the returned tail before restoring.
    ///
    /// A head of an earlier generation than the tenure's, while nothing of
    /// the tenure is known landed, need not be its base: an earlier owner's
    /// late segment can land on the position the tenure was restored from
    /// after it, and the chain a restore selects then ends there. Everything
    /// held is returned, the first segment naming the base as its parent;
    /// the caller checks the base is on the listed chain before it uploads.
    /// Once a segment of the tenure is known landed, a head of an earlier
    /// generation is a listing behind the bucket ([`Error::Gap`]).
    pub fn seal(
        &mut self,
        expected: StoreId,
        actor: &str,
        generation: u64,
        head: Position,
    ) -> Result<Vec<Append>, Error> {
        self.ready(expected)?;
        if !actor_valid(actor) || generation == 0 || !head.valid() || head.generation > generation {
            return Err(Error::Invalid);
        }
        let key = (actor.to_owned(), generation);
        let prefix = prefix(actor, generation);
        // A tenure below a later one of the actor that holds nothing: its
        // files are retired, on their way out (the landing mark may be gone
        // already), or were never here. What it landed is not to be read
        // from them, so no head is answered "nothing above it": the caller
        // is behind (its record carried no pointer to this tenure by the
        // time the later one named this store).
        if self.is_passed(actor, generation)
            && self.tenures.get(&key).is_none_or(|t| t.entries.is_empty())
        {
            return Err(Error::Gap);
        }
        if !self.tenures.contains_key(&key) {
            self.persist_kept(&format!("{prefix}/base"), &encode_position(head))?;
            self.serials += 1;
            self.tenures.insert(
                key.clone(),
                Tenure {
                    base: head,
                    landed: head,
                    serial: self.serials,
                    ..Tenure::default()
                },
            );
            self.pass(actor);
        }
        let t = &self.tenures[&key];
        let earlier = head.generation < generation && t.landed == t.base;
        #[cfg(test)]
        let earlier = earlier && self.mutation != Mutation::EarlierHeadIsBehind;
        if !earlier {
            if head != t.base
                && head != t.landed
                && t.entries.get(&head.txid).is_none_or(|a| a.segment != head)
                && !(head.generation == generation && head.txid >= t.head().txid)
            {
                return Err(Error::Gap);
            }
            // A caller behind an already retired head must refresh its bucket
            // evidence. An empty answer would incorrectly authorize a stale restore.
            if head.txid < t.landed.txid {
                return Err(Error::Gap);
            }
        }
        let above = if earlier { t.base.txid } else { head.txid };
        if !t.sealed {
            self.persist_kept(&format!("{prefix}/sealed"), &[])?;
            if let Some(t) = self.tenures.get_mut(&key) {
                t.sealed = true;
            }
        }
        Ok(self.tenures[&key]
            .entries
            .range((std::ops::Bound::Excluded(above), std::ops::Bound::Unbounded))
            .map(|(_, a)| a.clone())
            .collect())
    }
}

/// How [`shows`] judges: the store's rule, or a mutant's.
#[derive(Debug, Default, Clone, Copy)]
struct Rule {
    /// The last segment alone ([`Mutation::SweepUnlisted`]).
    last_only: bool,
    /// A later generation's segment listed shows everything
    /// ([`Mutation::SweepLaterGeneration`]).
    later_generation: bool,
}

/// Whether `shown` shows every segment `entries` holds up to the one
/// `judged` on ([`Store::sweep`]): the last one returned with its very
/// bytes, each earlier one listed.
///
/// The listing is of keys only: a history written by another lineage
/// under the same keys (a whole-app restore of an archive keeps their
/// generations) can list earlier segments the store's tenure never
/// landed. That alone drops nothing: the last segment still needs equal
/// bytes, and the chain below it is one owner's.
fn shows(entries: &BTreeMap<u64, Append>, judged: &Held, shown: Shown<'_>, rule: Rule) -> bool {
    if rule.later_generation
        && shown.keys.iter().any(|k| {
            parse_segment(k).is_ok_and(|(segment, _)| segment.generation > judged.generation)
        })
    {
        return true;
    }
    entries.range(..=judged.segment.txid).all(|(txid, a)| {
        if *txid == judged.segment.txid {
            shown.last == Some(a.bytes.as_slice())
        } else {
            rule.last_only || shown.keys.contains(&segment_key(a))
        }
    })
}

/// Common prefix of the files of all tenures of one actor.
pub fn actor_prefix(actor: &str) -> String {
    format!("{TENURES}{actor}@")
}

fn prefix(actor: &str, generation: u64) -> String {
    format!("{}{generation:016x}", actor_prefix(actor))
}
fn split_key(key: &str) -> Result<(&str, u64, &str), Error> {
    let key = key.strip_prefix(TENURES).ok_or(Error::Corrupt)?;
    let (actor, rest) = key.split_once('@').ok_or(Error::Corrupt)?;
    let (generation, suffix) = rest.split_once('/').ok_or(Error::Corrupt)?;
    let generation = hex(generation)?;
    if !actor_valid(actor) || generation == 0 {
        return Err(Error::Corrupt);
    }
    Ok((actor, generation, suffix))
}
fn encode_position(p: Position) -> Vec<u8> {
    format!("{:016x} {:016x}\n", p.generation, p.txid).into_bytes()
}
fn decode_position(bytes: &[u8]) -> Result<Position, Error> {
    let s = std::str::from_utf8(bytes).map_err(|_| Error::Corrupt)?;
    let (g, t) = s
        .strip_suffix('\n')
        .and_then(|s| s.split_once(' '))
        .ok_or(Error::Corrupt)?;
    let p = Position {
        generation: hex(g)?,
        txid: hex(t)?,
    };
    if !p.valid() {
        return Err(Error::Corrupt);
    }
    Ok(p)
}
fn hex(s: &str) -> Result<u64, Error> {
    if s.len() != 16
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error::Corrupt);
    }
    u64::from_str_radix(s, 16).map_err(|_| Error::Corrupt)
}
fn segment_key(a: &Append) -> String {
    format!(
        "wal/{:016x}-{:016x}-{:016x}.ltx",
        a.segment.txid, a.generation, a.parent.generation
    )
}
fn parse_segment(s: &str) -> Result<(Position, Position), Error> {
    let s = s
        .strip_prefix("wal/")
        .and_then(|s| s.strip_suffix(".ltx"))
        .ok_or(Error::Corrupt)?;
    let mut parts = s.split('-');
    let txid = hex(parts.next().ok_or(Error::Corrupt)?)?;
    let generation = hex(parts.next().ok_or(Error::Corrupt)?)?;
    let parent_generation = hex(parts.next().ok_or(Error::Corrupt)?)?;
    if parts.next().is_some() || txid == 0 {
        return Err(Error::Corrupt);
    }
    Ok((
        Position { generation, txid },
        Position {
            generation: parent_generation,
            txid: txid - 1,
        },
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WitnessReply {
    Pending,
    Held,
    NoRoom,
    Failed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    PeerHeld,
    Bucket,
    Wait,
    Invalid,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backlog {
    pub bytes: usize,
    pub oldest_age: Duration,
}
impl Backlog {
    /// Includes the segment whose acknowledgement is being decided.
    pub fn within_bounds(self, patience: Patience) -> bool {
        self.bytes <= ACTOR_BYTES && self.oldest_age <= patience.backlog
    }
}
/// How long an owner waits for its witness's answer before it writes to the
/// bucket alone, and how far behind the bucket may be: [`ANSWER_WAIT`] and
/// [`BACKLOG_AGE`]. How fast a write is answered and how much one lost node costs
/// hang on them, never whether an acknowledgement is true. Longer in tests that are
/// not about them, on a machine that may stand still for a second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Patience {
    pub answer: Duration,
    pub backlog: Duration,
}
impl Default for Patience {
    fn default() -> Self {
        Self {
            answer: ANSWER_WAIT,
            backlog: BACKLOG_AGE,
        }
    }
}
#[derive(Debug, Default)]
pub struct Owner {
    ended: bool,
    patience: Patience,
}
impl Owner {
    pub fn new(patience: Patience) -> Self {
        Self {
            ended: false,
            patience,
        }
    }
    /// The level starts anew, as patient as before.
    pub fn restart(&mut self) {
        self.ended = false;
    }
    pub fn ended(&self) -> bool {
        self.ended
    }
    /// Ends the level without an answer that does: its witness is leaving.
    pub fn end(&mut self) {
        self.ended = true;
    }
    /// Called after the reply, under the future hold-cell lock. `valid` is
    /// checked now, never cached from before the witness round trip.
    pub fn decide(
        &mut self,
        reply: WitnessReply,
        elapsed: Duration,
        valid: bool,
        backlog: Backlog,
        landed: bool,
    ) -> Decision {
        if reply == WitnessReply::Failed
            || elapsed > self.patience.answer
            || (reply == WitnessReply::Pending && elapsed >= self.patience.answer)
        {
            self.ended = true;
        }
        if !valid {
            Decision::Invalid
        } else if landed {
            Decision::Bucket
        } else if !self.ended && reply == WitnessReply::Held && backlog.within_bounds(self.patience)
        {
            Decision::PeerHeld
        } else {
            Decision::Wait
        }
    }
}

/// Test-only violations of the actual store transitions.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    None,
    AppendAfterSeal,
    HeldBeforeSync,
    /// A head of an earlier generation is always behind (the seal before
    /// a late segment of an earlier generation was handled).
    EarlierHeadIsBehind,
    /// A tenure is held without bound.
    NoTenureCap,
    /// A tenure that holds nothing is retired even when it is its actor's
    /// newest: nothing is left to refuse a late append, or a seal at a head
    /// behind what landed.
    RetireNewest,
    /// A tenure below a later one of its actor still takes appends.
    AppendToPassed,
    /// Forgetting an app's tenures removes none.
    ForgetKeeps,
    /// A landing told for a tenure the store does not know creates it.
    LandedCreates,
    /// A sweep drops a tenure's bytes without the bucket returning its
    /// segment (a history not read, or empty, taken as covering it).
    SweepWithoutBucket,
    /// A sweep drops everything the tenure holds when it drops, not only
    /// up to the segment judged: an append that came since goes too.
    SweepAll,
    /// A sweep looks at the last segment only: an earlier one the bucket
    /// does not list (a writer that landed a later one first) goes too.
    SweepUnlisted,
    /// A later generation's segment listed covers everything a tenure
    /// holds (rule 6's head taken as coverage): it also follows an
    /// accepted loss, where the bucket never held those bytes.
    SweepLaterGeneration,
    /// A sweep drops what the tenure holds up to the segment judged without
    /// checking it is still the tenure judged and still holds that segment:
    /// a chunk after a forget and a tenure of the same name drops the new
    /// one's bytes.
    SweepUnchecked,
}

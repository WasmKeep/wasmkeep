//! A witness's beat (ADR 0046, amendment of 2026-12-27): how a store whose disk
//! was put back from an older copy of itself is found out before it answers.
//!
//! A copy has the store's id, so the id tells nothing. The store therefore
//! counts its changes in a file beside it, and each app's lease of the node
//! carries the number that this file has for the app. The file is always first:
//! a number is on disk, synced, before a lease says it. So a lease that says a
//! higher number than the disk was written after the disk's state was left: the
//! disk is an older copy.
//!
//! Several apps share a store, and each has only its own lease as evidence. So the
//! store answers for none before every app that it has a number for was compared,
//! and no number is drawn before that ([`Beat::settle`]): what the process did on
//! an older copy would otherwise pass for a change that the right disk lacks.
//!
//! Pure rules, driven by the server and by the simulation: the caller does the
//! disk's and the bucket's work, in the order each function says.

use std::collections::{BTreeMap, BTreeSet};

use super::{Error, StoreId};

const HEADER: &str = "wasmkeep-witness-beat 1";

/// The most earlier stores a lease goes on naming ([`Says::past`]): the newest.
pub const PAST: usize = 8;

/// A store and a number of its beat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Said {
    pub store: StoreId,
    pub beat: u64,
}

/// What a node's lease says of its witness's disk, beside the store's id: words
/// that a version without them skips.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Says {
    /// The number of the store the lease names; none from a version without a
    /// beat, or before the first one is on disk.
    pub beat: Option<u64>,
    /// The stores this node had before under this lease, each with the highest
    /// number that the lease said of it: one of them may be put back.
    pub past: Vec<Said>,
    /// The stores set aside as older copies that are still in the node's data
    /// directory.
    pub older: Vec<StoreId>,
}

/// A store id as the words and the files' names have it: 32 lowercase hex digits.
pub fn hex(id: StoreId) -> String {
    use std::fmt::Write as _;
    id.0.iter().fold(String::with_capacity(32), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// The id that [`hex`] writes as `text`.
pub fn unhex(text: &str) -> Option<StoreId> {
    let digit = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    let bytes = text.as_bytes();
    if bytes.len() != 32 {
        return None;
    }
    let mut id = [0; 16];
    for (to, pair) in id.iter_mut().zip(bytes.as_chunks::<2>().0) {
        *to = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(StoreId(id))
}

impl Says {
    /// The lease's words for this.
    pub fn words(&self) -> Vec<String> {
        let beat = self.beat.map(|n| format!("witness-beat={n}"));
        let past = self
            .past
            .iter()
            .map(|s| format!("witness-past={}:{}", hex(s.store), s.beat));
        let older = self
            .older
            .iter()
            .map(|id| format!("witness-older={}", hex(*id)));
        beat.into_iter().chain(past).chain(older).collect()
    }

    /// What the words of a lease say; one that cannot be read is skipped, as a
    /// word that is not known.
    pub fn of<'a>(words: impl Iterator<Item = &'a str>) -> Self {
        let mut says = Self::default();
        for word in words {
            if let Some(n) = word.strip_prefix("witness-beat=") {
                says.beat = n.parse().ok();
            } else if let Some(said) = word.strip_prefix("witness-past=") {
                let said = said.split_once(':').and_then(|(id, n)| {
                    Some(Said {
                        store: unhex(id)?,
                        beat: n.parse().ok()?,
                    })
                });
                says.past.extend(said);
            } else if let Some(id) = word.strip_prefix("witness-older=") {
                says.older.extend(unhex(id));
            }
        }
        says
    }

    /// Every store a lease that names `store` says a number of.
    pub fn all(&self, store: Option<StoreId>) -> Vec<Said> {
        let now = store
            .zip(self.beat)
            .map(|(store, beat)| Said { store, beat });
        self.past.iter().copied().chain(now).collect()
    }
}

/// The highest number of each store in `said`, the [`PAST`] last of them.
fn newest(said: impl IntoIterator<Item = Said>) -> Vec<Said> {
    let mut out: Vec<Said> = Vec::new();
    for mut s in said {
        if let Some(at) = out.iter().position(|o| o.store == s.store) {
            s.beat = s.beat.max(out.remove(at).beat);
        }
        out.push(s);
    }
    out.drain(..out.len().saturating_sub(PAST));
    out
}

/// A lease that this node wrote says more of the store than its disk knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Older {
    /// The number in the lease.
    pub lease: u64,
    /// The one the disk has for that app; 0 for none.
    pub disk: u64,
}

/// What [`Beat::raise`] asks to be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raised {
    store: StoreId,
    number: u64,
    apps: BTreeSet<String>,
    /// The file's new contents.
    pub bytes: Vec<u8>,
}

/// The beat of one open store.
#[derive(Debug, Clone)]
pub struct Beat {
    store: StoreId,
    /// The highest number on disk.
    number: u64,
    /// By app, the number on disk that its lease may say. An app that is not
    /// served any more keeps its line: its lease may still be there.
    said: BTreeMap<String, u64>,
    /// `said` as it was when the store was opened.
    opened: BTreeMap<String, u64>,
    /// Whether the store changed since `number` was drawn.
    moved: bool,
    /// The apps for which it changed since it was opened.
    changed: BTreeSet<String>,
    /// Whether the store answers and counts: [`Self::settle`].
    settled: bool,
    /// The apps whose lease was compared since the store was opened: only these
    /// are raised. The line of another one is still the evidence.
    compared: BTreeMap<String, Vec<Said>>,
}

impl Beat {
    /// The beat of `store`, just opened, from what its file has (`None`: there is
    /// none). It counts as changed: the process before may have died between a
    /// change and the next number.
    pub fn open(store: StoreId, file: Option<&[u8]>) -> Result<Self, Error> {
        let mut beat = Self {
            store,
            number: 0,
            said: BTreeMap::new(),
            opened: BTreeMap::new(),
            moved: true,
            changed: BTreeSet::new(),
            settled: false,
            compared: BTreeMap::new(),
        };
        let Some(file) = file else {
            return Ok(beat);
        };
        let text = std::str::from_utf8(file).map_err(|_| Error::Corrupt)?;
        let mut lines = text.strip_suffix('\n').ok_or(Error::Corrupt)?.split('\n');
        if lines.next() != Some(HEADER) || lines.next() != Some(&*hex(store)) {
            return Err(Error::Corrupt);
        }
        let number = |text: Option<&str>| text.and_then(|n| n.parse().ok()).ok_or(Error::Corrupt);
        beat.number = number(lines.next())?;
        for line in lines {
            let (n, app) = line.split_once(' ').ok_or(Error::Corrupt)?;
            let n = number(Some(n))?;
            if n > beat.number || beat.said.insert(app.to_owned(), n).is_some() {
                return Err(Error::Corrupt);
            }
        }
        beat.opened.clone_from(&beat.said);
        Ok(beat)
    }

    pub fn store(&self) -> StoreId {
        self.store
    }

    /// Whether `app`'s lease, as the node before left it, says that this disk is
    /// an older copy: `lease` is every store it says a number of
    /// ([`Says::all`]). Asked before the node writes that lease again, which
    /// destroys the evidence, and before the store answers for `app`.
    pub fn compare(&self, app: &str, lease: &[Said]) -> Result<(), Older> {
        let disk = self.said.get(app).copied().unwrap_or(0);
        let said = lease.iter().filter(|s| s.store == self.store);
        match said.map(|s| s.beat).max() {
            Some(lease) if lease > disk => Err(Older { lease, disk }),
            _ => Ok(()),
        }
    }

    /// `app`'s lease was compared, and does not speak against this store (which
    /// replaced the one it spoke against, if it did): `app` counts from now on.
    pub fn compared(&mut self, app: &str, lease: &[Said]) {
        let past = lease.iter().copied().filter(|s| s.store != self.store);
        self.compared.insert(app.to_owned(), newest(past));
    }

    /// Whether every app that the store has a number for was compared.
    pub fn heard_all(&self) -> bool {
        let mut said = self.said.keys();
        said.all(|app| self.compared.contains_key(app))
    }

    /// From now on the store answers, and its changes count: every app was heard, or
    /// was waited for long enough (one may not be served here any more).
    pub fn settle(&mut self) {
        self.settled = true;
    }

    pub fn settled(&self) -> bool {
        self.settled
    }

    /// The store has changed on disk, for `app`. Called once the change is there and before
    /// it is answered: called before the change, the number could be drawn, and
    /// copied, without it.
    pub fn moved(&mut self, app: &str) {
        self.moved = true;
        if !self.changed.contains(app) {
            self.changed.insert(app.to_owned());
        }
    }

    /// What is to be written before `app`'s lease is: `None` if the number it may
    /// say already stands for all that the store has. The caller writes and syncs
    /// it, then says so ([`Self::written`]) or not ([`Self::failed`]), one at a
    /// time.
    pub fn raise(&mut self, app: &str) -> Option<Raised> {
        if !self.settled || !self.compared.contains_key(app) {
            return None;
        }
        if !self.moved && self.said.get(app) == Some(&self.number) {
            return None;
        }
        let number = self.number + u64::from(self.moved);
        self.moved = false;
        let apps: BTreeSet<String> = self.compared.keys().cloned().collect();
        let mut text = format!("{HEADER}\n{}\n{number}\n", hex(self.store));
        let kept = self.said.iter().filter(|(app, _)| !apps.contains(*app));
        for (app, n) in kept.chain(apps.iter().map(|app| (app, &number))) {
            text.push_str(&format!("{n} {app}\n"));
        }
        Some(Raised {
            store: self.store,
            number,
            apps,
            bytes: text.into_bytes(),
        })
    }

    /// `raised` is on disk, synced.
    pub fn written(&mut self, raised: Raised) {
        if raised.store == self.store {
            self.number = raised.number;
            let said = raised.apps.into_iter().map(|app| (app, raised.number));
            self.said.extend(said);
        }
    }

    /// `raised` may be on disk or not: nothing says its number, and the next one
    /// is above it.
    pub fn failed(&mut self, raised: Raised) {
        if raised.store == self.store {
            self.number = raised.number;
            self.moved = true;
        }
    }

    /// What `app`'s next lease says: only what is on disk. The stores set aside
    /// are the caller's to add.
    pub fn says(&self, app: &str) -> Says {
        let past = self.compared.get(app);
        Says {
            beat: past.and_then(|_| self.said.get(app).copied()),
            past: past.cloned().unwrap_or_default(),
            older: Vec::new(),
        }
    }

    /// The store was set aside as an older copy, and `store`, new and empty, is in
    /// its place, for every app: each lease goes on naming the old one.
    ///
    /// With the number that the disk had when it was opened, for an app that changed
    /// nothing since: one drawn on the older copy is not on the right disk, which
    /// would be taken for older when it comes back. An app that was heard late may
    /// have come after changes for another. That one keeps its new number: each disk
    /// has something then that the other lacks, and neither may answer for it
    /// without a word.
    pub fn replaced(&mut self, store: StoreId) {
        let old = self.store;
        for (app, past) in &mut self.compared {
            let changed = self.changed.contains(app);
            let said = if changed { &self.said } else { &self.opened };
            if let Some(beat) = said.get(app).copied() {
                *past = newest(past.drain(..).chain([Said { store: old, beat }]));
            }
        }
        self.store = store;
        self.number = 0;
        self.said.clear();
        self.opened.clear();
        self.changed.clear();
        self.moved = true;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const X: StoreId = StoreId([0xab; 16]);
    const Y: StoreId = StoreId([2; 16]);

    /// Raises for `app` as a node does, and gives what its lease then says and the
    /// file.
    fn beat(b: &mut Beat, app: &str, file: &mut Option<Vec<u8>>) -> Says {
        if let Some(raised) = b.raise(app) {
            *file = Some(raised.bytes.clone());
            b.written(raised);
        }
        b.says(app)
    }

    fn opened(file: &Option<Vec<u8>>) -> Beat {
        let mut b = Beat::open(X, file.as_deref()).unwrap();
        b.settle();
        b
    }

    /// Nothing is counted before the apps that the store has a number for were
    /// heard, so that the right disk is known when it comes back.
    #[test]
    fn no_number_is_drawn_on_an_older_copy_before_every_app_was_heard() {
        let mut file = None;
        let mut b = opened(&file);
        b.compared("t/a", &[]);
        b.compared("t/b", &[]);
        beat(&mut b, "t/a", &mut file);
        let a_lease = b.says("t/a").all(Some(X));
        let copy = file.clone();
        b.moved("t/b");
        let b_lease = beat(&mut b, "t/b", &mut file).all(Some(X));

        let mut b = Beat::open(X, copy.as_deref()).unwrap();
        b.compared("t/a", &a_lease);
        assert!(!b.heard_all());
        assert_eq!(b.raise("t/a"), None);
        assert_eq!(b.says("t/a").all(Some(X)), a_lease, "as it was");
        assert!(b.compare("t/b", &b_lease).is_err());
        b.replaced(Y);
        b.compared("t/b", &b_lease);
        assert!(b.heard_all());
        b.settle();
        let mut other = None;
        for (app, was) in [("t/a", &a_lease), ("t/b", &b_lease)] {
            let lease = beat(&mut b, app, &mut other).all(Some(Y));
            assert_eq!(lease[0], was[0]);
            assert_eq!(opened(&file).compare(app, &lease), Ok(()));
        }
    }

    /// The other app was heard too late: what the first one did on the older copy
    /// meanwhile is on no other disk, and is not hidden either.
    #[test]
    fn a_change_on_an_older_copy_is_known_to_be_missing_on_the_right_disk() {
        for changed in [false, true] {
            let mut file = None;
            let mut b = opened(&file);
            b.compared("t/a", &[]);
            beat(&mut b, "t/a", &mut file);
            let lease = b.says("t/a").all(Some(X));
            let mut copied = file.clone();
            let mut b = opened(&copied);
            b.compared("t/a", &lease);
            if changed {
                b.moved("t/a");
            }
            beat(&mut b, "t/a", &mut copied);
            b.replaced(Y);
            let lease = b.says("t/a").all(Some(Y));
            let right = opened(&file).compare("t/a", &lease);
            assert_eq!(right.is_err(), changed, "{lease:?}");
        }
    }

    #[test]
    fn the_words_are_read_as_written_and_others_are_skipped() {
        let says = Says {
            beat: Some(7),
            past: vec![Said { store: Y, beat: 3 }],
            older: vec![X],
        };
        let words = says.words();
        assert_eq!(words[0], "witness-beat=7");
        assert_eq!(words[2], format!("witness-older={}", "ab".repeat(16)));
        assert_eq!(Says::of(words.iter().map(String::as_str)), says);
        let odd = [
            "witness",
            "witness-beat=-1",
            "witness-past=02:3",
            "witness-older=XY",
        ];
        assert_eq!(Says::of(odd.into_iter()), Says::default());
        assert_eq!(Says::default().words(), Vec::<String>::new());
        assert_eq!(unhex(&hex(Y)), Some(Y));
        assert_eq!(unhex(&"AB".repeat(16)), None);
    }

    #[test]
    fn a_copy_is_older_once_the_lease_said_a_later_change() {
        let mut file = None;
        let mut b = opened(&file);
        b.compared("t/a", &[]);
        assert_eq!(beat(&mut b, "t/a", &mut file).beat, Some(1));
        let copy = file.clone();
        // At rest nothing is written, and the copy is as good as the disk.
        assert_eq!(b.raise("t/a"), None);
        let lease = b.says("t/a").all(Some(X));
        assert_eq!(opened(&copy).compare("t/a", &lease), Ok(()));
        b.moved("t/a");
        let lease = beat(&mut b, "t/a", &mut file).all(Some(X));
        assert_eq!(opened(&file).compare("t/a", &lease), Ok(()));
        let older = Err(Older { lease: 2, disk: 1 });
        assert_eq!(opened(&copy).compare("t/a", &lease), older);
        let none = Err(Older { lease: 2, disk: 0 });
        assert_eq!(opened(&None).compare("t/a", &lease), none);
        // A lease of another store, or of a version without a beat.
        assert_eq!(Beat::open(Y, None).unwrap().compare("t/a", &lease), Ok(()));
        assert_eq!(opened(&copy).compare("t/a", &[]), Ok(()));
    }

    /// Killed between a change and the next number: the next process counts it,
    /// though nothing changed since.
    #[test]
    fn a_change_the_process_before_did_not_count_is_counted_at_the_start() {
        let mut file = None;
        let mut b = opened(&file);
        b.compared("t/a", &[]);
        beat(&mut b, "t/a", &mut file);
        let copy = file.clone();
        b.moved("t/a");
        let lease = b.says("t/a").all(Some(X));
        let mut b = opened(&file);
        assert_eq!(b.compare("t/a", &lease), Ok(()));
        b.compared("t/a", &lease);
        let lease = beat(&mut b, "t/a", &mut file).all(Some(X));
        assert!(opened(&copy).compare("t/a", &lease).is_err());
    }

    /// Two apps in one process, the second started long after the first, and in a
    /// later process: what the first one counted meanwhile hides nothing.
    #[test]
    fn an_app_that_starts_late_is_compared_with_its_own_number() {
        let mut file = None;
        let mut b = opened(&file);
        b.compared("t/a", &[]);
        b.compared("t/b", &[]);
        beat(&mut b, "t/a", &mut file);
        let copy = file.clone();
        b.moved("t/a");
        beat(&mut b, "t/a", &mut file);
        // Nothing left to write for b: a's number stood for both.
        assert_eq!(b.raise("t/b"), None);
        let b_lease = b.says("t/b").all(Some(X));
        let mut file = copy;
        for _ in 0..3 {
            let mut b = opened(&file);
            b.compared("t/a", &[]);
            for _ in 0..5 {
                b.moved("t/a");
                beat(&mut b, "t/a", &mut file);
            }
            let found = b.compare("t/b", &b_lease);
            assert_eq!(found, Err(Older { lease: 2, disk: 1 }));
            assert_eq!(b.raise("t/b"), None, "not before it was compared");
            assert_eq!(b.says("t/b"), Says::default());
        }
    }

    /// Put back a second time, or another copy of the same store: the lease still
    /// says what it said, though it names the store that replaced it.
    #[test]
    fn a_store_that_was_replaced_is_still_known_by_its_number() {
        let mut file = None;
        let mut b = opened(&file);
        b.compared("t/a", &[]);
        b.compared("t/b", &[]);
        beat(&mut b, "t/a", &mut file);
        let copy = file.clone();
        b.moved("t/a");
        let lease = beat(&mut b, "t/a", &mut file).all(Some(X));
        let right = file.clone();
        let mut b = opened(&copy);
        b.compared("t/b", &[]);
        assert!(b.compare("t/a", &lease).is_err());
        b.replaced(Y);
        b.compared("t/a", &lease);
        let mut other = None;
        let says = beat(&mut b, "t/a", &mut other);
        assert_eq!((says.beat, b.store()), (Some(1), Y));
        let past = |beat| vec![Said { store: X, beat }];
        assert_eq!(says.past, past(2));
        assert_eq!(b.says("t/b").past, past(1), "what its own lease said");
        let lease = says.all(Some(Y));
        assert!(opened(&copy).compare("t/a", &lease).is_err());
        assert_eq!(opened(&right).compare("t/a", &lease), Ok(()));
    }

    #[test]
    fn a_number_that_may_not_be_on_disk_is_never_said_nor_drawn_again() {
        let mut file = None;
        let mut b = opened(&file);
        b.compared("t/a", &[]);
        beat(&mut b, "t/a", &mut file);
        b.moved("t/a");
        let raised = b.raise("t/a").unwrap();
        // Changed while it is written: not what this number stands for.
        b.moved("t/a");
        b.failed(raised);
        assert_eq!(b.says("t/a").beat, Some(1));
        assert_eq!(beat(&mut b, "t/a", &mut file).beat, Some(3));
        b.moved("t/a");
        let raised = b.raise("t/a").unwrap();
        b.moved("t/a");
        b.written(raised);
        assert_eq!(beat(&mut b, "t/a", &mut file).beat, Some(5));
    }

    #[test]
    fn a_file_that_is_not_a_beat_of_this_store_is_refused() {
        let good = format!("{HEADER}\n{}\n4\n3 t/a\n4 t/b\n", hex(X));
        let b = Beat::open(X, Some(good.as_bytes())).unwrap();
        assert_eq!((b.number, b.said["t/a"]), (4, 3));
        for bad in [
            String::new(),
            good.replace("beat 1", "beat 2"),
            good.replace("4 t/b", "5 t/b"),
            good.replace("4 t/b", "4 t/a"),
            good.replace("\n4\n", "\n\n"),
            good[..good.len() - 1].to_owned(),
            good.replace("ab", "ac"),
        ] {
            let found = Beat::open(X, Some(bad.as_bytes())).map(|_| ());
            assert_eq!(found, Err(Error::Corrupt), "{bad:?}");
        }
    }

    #[test]
    fn a_lease_names_no_more_stores_than_it_has_room_for() {
        let said = |n: u8| Said {
            store: StoreId([n; 16]),
            beat: u64::from(n),
        };
        let kept = newest((0..20).map(said).chain([said(15)]));
        assert_eq!(kept.len(), PAST);
        assert_eq!(kept.last(), Some(&said(15)));
        assert!(!kept.contains(&said(11)) && kept.contains(&said(12)));
    }
}

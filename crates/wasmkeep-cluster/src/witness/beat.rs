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
//! An older copy that nothing tells goes on, and draws numbers of its own: each of
//! the two disks then has what the other lacks. So each start of a process has a
//! **run**, drawn at random, beside its numbers. A disk that did not go through the
//! run a lease names is older for it too, whatever its number.
//!
//! A lease write of a process that is gone can still land, until the next process's
//! first one did: each is conditional on the version before. So a process draws no
//! number of its own run for an app before that first write is acknowledged
//! ([`Beat::began`]). The lease in the bucket then names one of two runs, and the
//! app's line has both: its own, and the one that the lease named before.
//!
//! Several apps share a store, and each has only its own lease as evidence. So the
//! store answers for none before every app that this process serves from it was
//! compared, and draws no number before that ([`Beat::settle`]): the right disk
//! would not know that one when it comes back.
//!
//! Pure rules, driven by the server and by the simulation: the caller does the
//! disk's and the bucket's work, in the order each function says.

use std::collections::{BTreeMap, BTreeSet};

use super::{Error, StoreId};

/// Still 1, though its lines have a run since: no release wrote the form before.
const HEADER: &str = "wasmkeep-witness-beat 1";

/// The most earlier stores a lease goes on naming ([`Says::past`]): the newest.
pub const PAST: usize = 8;

/// A number of a store's beat, and the run that drew it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    pub number: u64,
    pub run: u64,
}

impl std::fmt::Display for Mark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{:016x}", self.number, self.run)
    }
}

impl std::str::FromStr for Mark {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        let (number, run) = text.split_once(':').ok_or(Error::Corrupt)?;
        Ok(Self {
            number: number.parse().map_err(|_| Error::Corrupt)?,
            run: run_of(run)?,
        })
    }
}

/// A run as it is written: 16 hex digits.
fn run_of(text: &str) -> Result<u64, Error> {
    let digits = text.len() == 16 && text.bytes().all(|b| b.is_ascii_hexdigit());
    let run = digits.then(|| u64::from_str_radix(text, 16).ok()).flatten();
    run.ok_or(Error::Corrupt)
}

/// A store and a number of its beat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Said {
    pub store: StoreId,
    pub beat: Mark,
}

/// What a node's lease says of its witness's disk, beside the store's id: words
/// that a version without them skips.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Says {
    /// The number of the store the lease names; none from a version without a
    /// beat, or before the first one is on disk.
    pub beat: Option<Mark>,
    /// The stores this node had before under this lease, each with the last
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

/// The last number of each store in `said`, the [`PAST`] last of them.
fn newest(said: impl IntoIterator<Item = Said>) -> Vec<Said> {
    let mut out: Vec<Said> = Vec::new();
    for s in said {
        out.retain(|o| o.store != s.store);
        out.push(s);
    }
    out.drain(..out.len().saturating_sub(PAST));
    out
}

/// A lease that this node wrote says a number that its disk does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Older {
    /// The number in the lease.
    pub lease: Mark,
    /// The one the disk has for that app.
    pub disk: Option<Mark>,
}

/// What the disk has for an app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Line {
    /// The number that its lease may say.
    now: Mark,
    /// The run that its lease named when the process of `now` began. That process may
    /// have died before the lease named its own.
    before: Option<u64>,
}

impl Line {
    /// Whether a lease that says `mark` was written of this disk, now or before.
    fn has(&self, mark: Mark) -> bool {
        mark.number <= self.now.number
            && (mark.run == self.now.run || Some(mark.run) == self.before)
    }
}

/// What [`Beat::raise`] asks to be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raised {
    store: StoreId,
    number: u64,
    lines: BTreeMap<String, Line>,
    /// The file's new contents.
    pub bytes: Vec<u8>,
}

/// What an app's lease said when it was compared.
#[derive(Debug, Clone, Default)]
struct Compared {
    /// Of this store.
    lease: Option<Mark>,
    /// Of others.
    past: Vec<Said>,
    /// Whether this process has written that lease since.
    began: bool,
}

/// The beat of one open store.
#[derive(Debug, Clone)]
pub struct Beat {
    store: StoreId,
    /// This process's, for as long as it has the store open.
    run: u64,
    /// The apps that this process serves from the store's data directory.
    serves: BTreeSet<String>,
    /// The highest number on disk.
    number: u64,
    /// What the disk has. An app that is not served any more keeps its line: its
    /// lease may still be there, and says its number.
    lines: BTreeMap<String, Line>,
    /// Whether the store changed since `number` was drawn.
    moved: bool,
    /// The apps for which it changed since it was opened.
    changed: BTreeSet<String>,
    /// Whether the store answers and counts: [`Self::settle`].
    settled: bool,
    /// The apps whose lease was compared since the store was opened: only these
    /// are raised, once they began. The line of another one is still the evidence.
    compared: BTreeMap<String, Compared>,
}

impl Beat {
    /// The beat of `store`, just opened, from what its file has (`None`: there is
    /// none), in a process that serves `serves` from it. `run` is drawn at random.
    /// It counts as changed: the process before may have died between a change and
    /// the next number.
    pub fn open(
        store: StoreId,
        file: Option<&[u8]>,
        run: u64,
        serves: BTreeSet<String>,
    ) -> Result<Self, Error> {
        let mut beat = Self {
            store,
            run,
            serves,
            number: 0,
            lines: BTreeMap::new(),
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
        let number = lines.next().and_then(|n| n.parse().ok());
        beat.number = number.ok_or(Error::Corrupt)?;
        for line in lines {
            let mut parts = line.splitn(3, ' ');
            let mut part = || parts.next().ok_or(Error::Corrupt);
            let now: Mark = part()?.parse()?;
            let before = match part()? {
                "-" => None,
                run => Some(run_of(run)?),
            };
            let app = part()?.to_owned();
            let line = Line { now, before };
            if now.number > beat.number || beat.lines.insert(app, line).is_some() {
                return Err(Error::Corrupt);
            }
        }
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
        let line = self.lines.get(app);
        match self.said_of_this(lease) {
            Some(lease) if !line.is_some_and(|line| line.has(lease)) => Err(Older {
                lease,
                disk: line.map(|line| line.now),
            }),
            _ => Ok(()),
        }
    }

    /// What `lease` says of this store.
    fn said_of_this(&self, lease: &[Said]) -> Option<Mark> {
        let said = lease.iter().rfind(|s| s.store == self.store);
        said.map(|s| s.beat)
    }

    /// `app`'s lease was compared, and does not speak against this store (which
    /// replaced the one it spoke against, if it did): `app` counts from now on.
    pub fn compared(&mut self, app: &str, lease: &[Said]) {
        let past = lease.iter().copied().filter(|s| s.store != self.store);
        let compared = Compared {
            lease: self.said_of_this(lease),
            past: newest(past),
            began: false,
        };
        self.compared.insert(app.to_owned(), compared);
    }

    /// The first write of `app`'s lease since it was compared was acknowledged: no
    /// write of a process before this one lands any more, and `app` is raised from
    /// now on.
    pub fn began(&mut self, app: &str) {
        if let Some(compared) = self.compared.get_mut(app) {
            compared.began = true;
        }
    }

    /// Whether every app that this process serves from the store was compared. One
    /// that it does not serve any more has a line, and is not waited for: nobody
    /// writes its lease.
    pub fn heard_all(&self) -> bool {
        let mut serves = self.serves.iter();
        serves.all(|app| self.compared.contains_key(app))
    }

    /// From now on the store answers, and its changes count: every app was heard, or
    /// was waited for long enough.
    pub fn settle(&mut self) {
        self.settled = true;
    }

    pub fn settled(&self) -> bool {
        self.settled
    }

    /// The store has changed on disk, for `app`. Called once the change is there and
    /// before it is answered: called before the change, the number could be drawn,
    /// and copied, without it.
    pub fn moved(&mut self, app: &str) {
        self.moved = true;
        if !self.changed.contains(app) {
            self.changed.insert(app.to_owned());
        }
    }

    /// What is to be written before `app`'s lease is: `None` if the number it may
    /// say already stands for all that the store has, or it did not begin. The caller writes and syncs
    /// it, then says so ([`Self::written`]) or not ([`Self::failed`]), one at a
    /// time.
    pub fn raise(&mut self, app: &str) -> Option<Raised> {
        if !self.settled || !self.compared.get(app).is_some_and(|c| c.began) {
            return None;
        }
        let now = Mark {
            number: self.number + u64::from(self.moved),
            run: self.run,
        };
        if self.lines.get(app).is_some_and(|line| line.now == now) {
            return None;
        }
        self.moved = false;
        let mut lines = self.lines.clone();
        for (app, compared) in self.compared.iter().filter(|(_, c)| c.began) {
            let before = compared.lease.map(|mark| mark.run);
            let before = before.filter(|run| *run != self.run);
            lines.insert(app.clone(), Line { now, before });
        }
        let mut text = format!("{HEADER}\n{}\n{}\n", hex(self.store), now.number);
        for (app, line) in &lines {
            let before = line.before.map(|run| format!("{run:016x}"));
            let before = before.as_deref().unwrap_or("-");
            text.push_str(&format!("{} {before} {app}\n", line.now));
        }
        Some(Raised {
            store: self.store,
            number: now.number,
            lines,
            bytes: text.into_bytes(),
        })
    }

    /// `raised` is on disk, synced.
    pub fn written(&mut self, raised: Raised) {
        if raised.store == self.store {
            self.number = raised.number;
            self.lines = raised.lines;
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

    /// What `app`'s next lease says: a number of this run only once it is on disk,
    /// and until then what it said before. The stores set aside are the caller's to
    /// add.
    pub fn says(&self, app: &str) -> Says {
        let Some(compared) = self.compared.get(app) else {
            return Says::default();
        };
        let line = self.lines.get(app).map(|line| line.now);
        Says {
            beat: line.filter(|now| now.run == self.run).or(compared.lease),
            past: compared.past.clone(),
            older: Vec::new(),
        }
    }

    /// The store was set aside as an older copy, and `store`, new and empty, is in
    /// its place, for every app: each lease goes on naming the old one.
    ///
    /// As it did when it was compared, for an app that changed nothing since: the
    /// right disk knows that number when it comes back. An app that was heard late
    /// may have come after changes for another. That one's lease names this run,
    /// which only the disk set aside went through: each disk has something then that
    /// the other lacks, and neither may answer for it without a word.
    pub fn replaced(&mut self, store: StoreId) {
        let old = self.store;
        let this = Mark {
            number: self.number,
            run: self.run,
        };
        for (app, compared) in &mut self.compared {
            let changed = self.changed.contains(app).then_some(this);
            if let Some(beat) = changed.or(compared.lease.take()) {
                let said = Said { store: old, beat };
                compared.past = newest(compared.past.drain(..).chain([said]));
            }
            compared.lease = None;
        }
        self.store = store;
        self.number = 0;
        self.lines.clear();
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
    const A: &str = "t/a";
    const B: &str = "t/b";

    fn mark(number: u64, run: u64) -> Mark {
        Mark { number, run }
    }

    /// Raises for `app` as a node does, and gives what its lease then says of every
    /// store.
    fn beat(b: &mut Beat, app: &str, file: &mut Option<Vec<u8>>) -> Vec<Said> {
        if let Some(raised) = b.raise(app) {
            *file = Some(raised.bytes.clone());
            b.written(raised);
        }
        b.says(app).all(Some(b.store()))
    }

    /// Opened by a process of run `run` that serves nothing it waits for.
    fn opened(file: &Option<Vec<u8>>, run: u64) -> Beat {
        let mut b = Beat::open(X, file.as_deref(), run, BTreeSet::new()).unwrap();
        b.settle();
        b
    }

    /// `app`'s lease compared, and written once.
    fn begun(b: &mut Beat, app: &str, lease: &[Said]) {
        b.compared(app, lease);
        b.began(app);
    }

    fn older(b: &Beat, app: &str, lease: &[Said]) -> bool {
        b.compare(app, lease).is_err()
    }

    #[test]
    fn the_words_are_read_as_written_and_others_are_skipped() {
        let says = Says {
            beat: Some(mark(7, 0xbeef)),
            past: vec![Said {
                store: Y,
                beat: mark(3, u64::MAX),
            }],
            older: vec![X],
        };
        let words = says.words();
        assert_eq!(words[0], "witness-beat=7:000000000000beef");
        assert_eq!(words[2], format!("witness-older={}", "ab".repeat(16)));
        assert_eq!(Says::of(words.iter().map(String::as_str)), says);
        let odd = [
            "witness",
            "witness-beat=7",
            "witness-beat=-1:000000000000beef",
            "witness-beat=7:+00000000000beef",
            "witness-past=02:3:000000000000beef",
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
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        let lease = beat(&mut b, A, &mut file);
        assert_eq!(lease[0].beat, mark(1, 1));
        let copy = file.clone();
        // At rest nothing is written, and the copy is as good as the disk.
        assert_eq!(b.raise(A), None);
        assert!(!older(&opened(&copy, 2), A, &lease));
        b.moved(A);
        let lease = beat(&mut b, A, &mut file);
        assert!(!older(&opened(&file, 2), A, &lease));
        let found = opened(&copy, 2).compare(A, &lease);
        let disk = Some(mark(1, 1));
        let lease_said = mark(2, 1);
        assert_eq!(
            found,
            Err(Older {
                lease: lease_said,
                disk
            })
        );
        assert!(older(&opened(&None, 2), A, &lease), "its file is gone");
        // A lease of another store, or of a version without a beat.
        let other = Beat::open(Y, None, 2, BTreeSet::new()).unwrap();
        assert!(!older(&other, A, &lease));
        assert!(!older(&opened(&copy, 2), A, &[]));
    }

    /// Killed between a change and the next number: the next process counts it,
    /// though nothing changed since. And killed again and again before a lease says
    /// a number of its own run: the disk is still known.
    #[test]
    fn a_start_counts_and_its_disk_is_known_before_its_lease_is_written() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        let lease = beat(&mut b, A, &mut file);
        let copy = file.clone();
        for run in 2..6 {
            let mut b = opened(&file, run);
            assert!(!older(&b, A, &lease));
            begun(&mut b, A, &lease);
            assert_eq!(b.says(A).all(Some(X)), lease, "as before");
            let next = beat(&mut b, A, &mut file);
            assert_eq!(next[0].beat, mark(run, run));
            assert!(older(&opened(&copy, 9), A, &next));
        }
    }

    /// Two apps in one process, the second started long after the first, and in a
    /// later process: what the first one counted meanwhile hides nothing.
    #[test]
    fn an_app_that_starts_late_is_compared_with_its_own_number() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        begun(&mut b, B, &[]);
        beat(&mut b, A, &mut file);
        let copy = file.clone();
        b.moved(A);
        beat(&mut b, A, &mut file);
        // Nothing left to write for b: a's number stood for both.
        assert_eq!(b.raise(B), None);
        let b_lease = b.says(B).all(Some(X));
        let mut file = copy;
        for run in 2..5 {
            let mut b = opened(&file, run);
            begun(&mut b, A, &[]);
            for _ in 0..5 {
                b.moved(A);
                beat(&mut b, A, &mut file);
            }
            assert!(older(&b, B, &b_lease));
            assert_eq!(b.raise(B), None, "not before it was compared");
            assert_eq!(b.says(B), Says::default());
        }
    }

    /// Put back a second time, or another copy of the same store: the lease still
    /// says what it said, though it names the store that replaced it.
    #[test]
    fn a_store_that_was_replaced_is_still_known_by_its_number() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        beat(&mut b, A, &mut file);
        let copy = file.clone();
        b.moved(A);
        let lease = beat(&mut b, A, &mut file);
        let right = file.clone();
        let mut b = opened(&copy, 2);
        assert!(older(&b, A, &lease));
        b.replaced(Y);
        begun(&mut b, A, &lease);
        let said = beat(&mut b, A, &mut None);
        assert_eq!(said[0], lease[0]);
        assert_eq!((said[1].store, said[1].beat), (Y, mark(1, 2)));
        assert!(older(&opened(&copy, 3), A, &said));
        assert!(!older(&opened(&right, 3), A, &said));
    }

    #[test]
    fn a_number_that_may_not_be_on_disk_is_never_said_nor_drawn_again() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        beat(&mut b, A, &mut file);
        b.moved(A);
        let raised = b.raise(A).unwrap();
        // Changed while it is written: not what this number stands for.
        b.moved(A);
        b.failed(raised);
        assert_eq!(b.says(A).beat, Some(mark(1, 1)));
        assert_eq!(beat(&mut b, A, &mut file)[0].beat, mark(3, 1));
        b.moved(A);
        let raised = b.raise(A).unwrap();
        b.moved(A);
        b.written(raised);
        assert_eq!(beat(&mut b, A, &mut file)[0].beat, mark(5, 1));
    }

    #[test]
    fn a_file_that_is_not_a_beat_of_this_store_is_refused() {
        let run = "000000000000beef";
        let good = format!(
            "{HEADER}\n{}\n4\n3:{run} - t/a\n4:{run} {run} t/b\n",
            hex(X)
        );
        let open = |text: &str| Beat::open(X, Some(text.as_bytes()), 1, BTreeSet::new());
        let b = open(&good).unwrap();
        assert_eq!((b.number, b.lines[A].now), (4, mark(3, 0xbeef)));
        assert_eq!(b.lines[B].before, Some(0xbeef));
        for bad in [
            String::new(),
            good.replace("beat 1", "beat 2"),
            good.replace("4:", "5:"),
            good.replace("t/b", "t/a"),
            good.replace("\n4\n", "\n\n"),
            good.replace(" - ", " "),
            good.replace("beef", "bee"),
            good[..good.len() - 1].to_owned(),
            good.replace("abab", "abac"),
        ] {
            let found = open(&bad).map(|_| ());
            assert_eq!(found, Err(Error::Corrupt), "{bad:?}");
        }
    }

    /// The process waits for the apps it serves from this store and no others. The
    /// line of one that it serves no more stays: its lease says its number still.
    #[test]
    fn only_the_apps_that_are_served_are_waited_for_and_every_line_stays() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        begun(&mut b, B, &[]);
        beat(&mut b, A, &mut file);
        let b_lease = b.says(B).all(Some(X));
        // b is not served any more; c is, and has no line.
        let serves = BTreeSet::from([A.to_owned(), "t/c".to_owned()]);
        let mut b = Beat::open(X, file.as_deref(), 2, serves).unwrap();
        begun(&mut b, A, &[]);
        assert!(!b.heard_all());
        begun(&mut b, "t/c", &[]);
        assert!(b.heard_all());
        b.settle();
        beat(&mut b, A, &mut file);
        assert!(!older(&opened(&file, 3), B, &b_lease));
    }

    /// Nothing is counted before the apps that are served were heard, so that the
    /// right disk is known when it comes back.
    #[test]
    fn no_number_is_drawn_on_an_older_copy_before_every_app_was_heard() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        begun(&mut b, B, &[]);
        beat(&mut b, A, &mut file);
        let a_lease = b.says(A).all(Some(X));
        let copy = file.clone();
        b.moved(B);
        let b_lease = beat(&mut b, B, &mut file);

        let serves = BTreeSet::from([A.to_owned(), B.to_owned()]);
        let mut b = Beat::open(X, copy.as_deref(), 2, serves).unwrap();
        begun(&mut b, A, &a_lease);
        assert!(!b.heard_all());
        assert_eq!(b.raise(A), None);
        assert_eq!(b.says(A).all(Some(X)), a_lease, "as it was");
        assert!(older(&b, B, &b_lease));
        b.replaced(Y);
        begun(&mut b, B, &b_lease);
        assert!(b.heard_all());
        b.settle();
        let mut other = None;
        for (app, was) in [(A, &a_lease), (B, &b_lease)] {
            let lease = beat(&mut b, app, &mut other);
            assert_eq!(lease[0], was[0]);
            assert!(!older(&opened(&file, 3), app, &lease));
        }
    }

    /// The other app was heard too late: what the first one did on the older copy
    /// meanwhile is on no other disk, and the right one does not answer without it.
    /// Its number for that app is higher: the lines of all apps rise together.
    #[test]
    fn a_change_on_an_older_copy_is_known_to_be_missing_on_the_right_disk() {
        for (changed, replaced) in [(false, true), (true, true), (true, false)] {
            let mut file = None;
            let mut b = opened(&file, 1);
            begun(&mut b, A, &[]);
            begun(&mut b, B, &[]);
            beat(&mut b, A, &mut file);
            let lease = b.says(B).all(Some(X));
            let mut copied = file.clone();
            for _ in 0..8 {
                b.moved(A);
                beat(&mut b, A, &mut file);
            }

            let mut b = opened(&copied, 2);
            assert!(!older(&b, B, &lease));
            begun(&mut b, B, &lease);
            if changed {
                b.moved(B);
            }
            let mut lease = beat(&mut b, B, &mut copied);
            // Or the process died before the late app came.
            if replaced {
                b.replaced(Y);
                lease = b.says(B).all(Some(Y));
            }
            assert_eq!(older(&opened(&file, 3), B, &lease), changed, "{lease:?}");
        }
    }

    /// The lease write of a process that is gone lands after the next one compared:
    /// the disk has the run of that write, since the next one drew none of its own.
    #[test]
    fn a_lease_write_that_lands_late_leaves_the_right_disk_known() {
        let mut file = None;
        let mut b = opened(&file, 1);
        begun(&mut b, A, &[]);
        let first = beat(&mut b, A, &mut file);
        // Run 2 dies with its second lease write, of a number of its own, on the way.
        let mut b = opened(&file, 2);
        begun(&mut b, A, &first);
        let sent = beat(&mut b, A, &mut file);
        assert_eq!(sent[0].beat.run, 2);
        let mut b = opened(&file, 3);
        assert!(!older(&b, A, &first));
        b.compared(A, &first);
        b.moved(A);
        assert_eq!(b.raise(A), None, "no number before its first lease landed");
        assert_eq!(b.says(A).all(Some(X)), first);
        // Another app of the process counts: not for this one.
        begun(&mut b, B, &[]);
        beat(&mut b, B, &mut file);
        // Its first write finds the other one, and it compares again.
        assert!(!older(&b, A, &sent));
        assert!(!older(&opened(&file, 4), A, &sent));
        begun(&mut b, A, &sent);
        let own = beat(&mut b, A, &mut file);
        assert_eq!(own[0].beat.run, 3);
        for lease in [&sent, &own] {
            assert!(!older(&opened(&file, 4), A, lease));
        }
    }

    #[test]
    fn a_lease_names_no_more_stores_than_it_has_room_for() {
        let said = |n: u8| Said {
            store: StoreId([n; 16]),
            beat: mark(u64::from(n), 1),
        };
        let kept = newest((0..20).map(said).chain([said(15)]));
        assert_eq!(kept.len(), PAST);
        assert_eq!(kept.last(), Some(&said(15)));
        assert!(!kept.contains(&said(11)) && kept.contains(&said(12)));
    }
}

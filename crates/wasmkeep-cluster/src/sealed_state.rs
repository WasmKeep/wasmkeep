//! What a node says of an app's encryption in its heartbeat ([ADR 0051],
//! section 9): a line after the load, which only a node that can serve an
//! encrypted app writes.
//!
//! ```text
//! sealed-state secrets=<id>,<id> keys=<n>,<n> seen=<n>:<oldest>:<use> files=<use>:<oldest> seals=<n> lacks=<id>,<id> refused=<word> unread=<word> window=<seconds> idle=kept pass=<word> left=<n> stuck=<n> drawn=<ms>
//! ```
//!
//! `seals=<n>` is what the end of a rotation, or of a conversion, waits for:
//! see [`Writing`].
//!
//! Ids and numbers only, never a key. Like the rest of a heartbeat's own
//! fields it is advisory: whoever can write to the bucket can write one.
//! Readers of before pass over it, and this one passes over a field it does
//! not know.
//!
//! [ADR 0051]: ../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::collections::BTreeMap;
use std::fmt::Write as _;

pub mod files;
mod line;
mod quiet;
pub mod standing;
pub use line::{Current, FilesUse, OfFiles, Turn, Use};
pub use quiet::{FILES_QUIET_MS, Follows, LATE_MS, LeaseSeen, NotQuiet, Quiet};

/// The capability word of a node that opens and seals the history of an
/// encrypted app, and has a secrets key to do it with. Also the first word of
/// the line.
pub const WORD: &str = "sealed-state";

/// Most ids or numbers in one field: a heartbeat stays small whatever a node
/// opened. Of the data key numbers, the highest are kept.
pub const MOST: usize = 16;

/// The word of [`SealedState::keeps_idle`].
const KEPT: &str = "kept";

/// Where a node is with sealing the app's old history again (`actor/resealing.rs` in the
/// server crate).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pass {
    /// It takes no part (`--no-resealing`).
    Off,
    /// Something older may still come from a node.
    Waits,
    /// It is at it.
    Runs,
    /// It is the one that looks at the whole history, and its last round found nothing.
    Clean,
}

impl Pass {
    const ALL: [Self; 4] = [Self::Off, Self::Waits, Self::Runs, Self::Clean];

    const fn word(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Waits => "waits",
            Self::Runs => "runs",
            Self::Clean => "clean",
        }
    }
}

impl SealedState {
    /// The line by which the node serves the app: one that it checked since it started, which
    /// the data key says that it holds, and not one that it only kept on its disk. `None` if it
    /// refuses the app, or may not read the line any more.
    #[must_use]
    pub fn serves_by(&self) -> Option<Current> {
        let line = Current::seen(self.seen.as_ref()?)?;
        let serves = self.refused.is_none() && self.unread.is_none();
        (serves && self.keys.contains(&line.number)).then_some(line)
    }
}

/// What a node says that refuses the app since its floor says that it is encrypted, or was
/// about to be, and its line that it is not ([`standing::Reason::HalfWay`]).
pub const HALF_WAY: &str = "half-way";

/// The furthest `state-keys/current` a node checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    /// The data key number new objects are sealed under.
    pub number: u64,
    /// The oldest number accepted.
    pub oldest: u64,
    /// The use, as `current` spells it.
    pub used: String,
    /// What it says of files, `<use>:<oldest>` or `links`, in a field of its own (`files=`): a reader of
    /// before passes over it, and hears the rest.
    pub files: Option<String>,
}

/// The line of one node, for the app it serves.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SealedState {
    /// The ids of the secrets keys the node was given.
    pub secrets: Vec<String>,
    /// The numbers of the app's data keys it opened, ascending.
    pub keys: Vec<u64>,
    /// The furthest `current` whose MAC it checked.
    pub seen: Option<Seen>,
    /// [`Writing::seals`].
    pub seals: Option<u64>,
    /// The ids of the secrets keys, any one of which would do, that it lacks.
    pub lacks: Vec<String>,
    /// Why it refuses the app, in one word; `None`: it does not.
    pub refused: Option<String>,
    /// Why it cannot tell how the app is encrypted, in one word (`denied`: its
    /// credentials may not read `state-keys/`); `None`: it can. It does not
    /// announce [`WORD`] then, whether it serves the app or not.
    pub unread: Option<String>,
    /// For how long the node keeps history that is not needed any more, in
    /// seconds: how long the end of a conversion or of a rotation takes at least.
    pub window: Option<u64>,
    /// It keeps all of an idle actor's history (`idle=kept`).
    pub keeps_idle: bool,
    /// Where it is with sealing old history again; `None`: there is nothing to do.
    pub pass: Option<Pass>,
    /// The actors that it knows of whose old history is still there, but for the next.
    pub left: Option<u64>,
    /// Those that it cannot do.
    pub stuck: Option<u64>,
    /// When the data key that [`Self::seen`] names was drawn (Unix ms, by the clock of the
    /// machine that did).
    pub drawn: Option<u64>,
}

impl SealedState {
    /// The line, without its end.
    #[must_use]
    pub fn line(&self) -> String {
        let mut line = WORD.to_owned();
        let highest = &self.keys[self.keys.len().saturating_sub(MOST)..];
        let numbers: Vec<String> = highest.iter().map(u64::to_string).collect();
        let ids = |ids: &[String]| ids.iter().take(MOST).cloned().collect::<Vec<_>>().join(",");
        for (name, value) in [
            ("secrets", ids(&self.secrets)),
            ("keys", numbers.join(",")),
            (
                "seen",
                self.seen
                    .as_ref()
                    .map(|s| format!("{}:{}:{}", s.number, s.oldest, s.used))
                    .unwrap_or_default(),
            ),
            (
                "files",
                self.seen
                    .as_ref()
                    .and_then(|s| s.files.clone())
                    .unwrap_or_default(),
            ),
            (
                "seals",
                self.seals.map(|n| n.to_string()).unwrap_or_default(),
            ),
            ("lacks", ids(&self.lacks)),
            ("refused", self.refused.clone().unwrap_or_default()),
            ("unread", self.unread.clone().unwrap_or_default()),
            (
                "window",
                self.window.map(|s| s.to_string()).unwrap_or_default(),
            ),
            ("idle", if self.keeps_idle { KEPT } else { "" }.to_owned()),
            (
                "pass",
                self.pass.map(|p| p.word().to_owned()).unwrap_or_default(),
            ),
            ("left", self.left.map(|n| n.to_string()).unwrap_or_default()),
            (
                "stuck",
                self.stuck.map(|n| n.to_string()).unwrap_or_default(),
            ),
            (
                "drawn",
                self.drawn.map(|n| n.to_string()).unwrap_or_default(),
            ),
        ] {
            if !value.is_empty() {
                let _ = write!(line, " {name}={value}");
            }
        }
        line
    }

    /// Reads the line. `None` if it is another, or if a field it knows is
    /// there twice or is not what one holds: nothing is guessed. A node whose line is not read
    /// is not heard, and nobody is told: a later version adds words, and changes none of these.
    #[must_use]
    pub fn parse(line: &str) -> Option<Self> {
        let mut words = line.split_whitespace();
        if words.next()? != WORD {
            return None;
        }
        let mut out = Self::default();
        let mut known = Vec::new();
        let mut files = None;
        for (name, value) in words.filter_map(|word| word.split_once('=')) {
            match name {
                "secrets" => out.secrets = ids(value)?,
                "keys" => out.keys = value.split(',').map(number).collect::<Option<_>>()?,
                "seen" => out.seen = Some(seen(value)?),
                "files" => files = Some(value.to_owned()),
                "seals" => out.seals = Some(number(value)?),
                "lacks" => out.lacks = ids(value)?,
                "refused" => out.refused = Some(word(value)?),
                "unread" => out.unread = Some(word(value)?),
                "window" => out.window = Some(number(value)?),
                // Another word is a later version's.
                "idle" => out.keeps_idle = word(value)? == KEPT,
                "pass" => {
                    let word = word(value)?;
                    out.pass = Pass::ALL.into_iter().find(|pass| pass.word() == word);
                }
                "left" => out.left = Some(number(value)?),
                "stuck" => out.stuck = Some(number(value)?),
                "drawn" => out.drawn = Some(number(value)?),
                _ => continue,
            }
            if known.contains(&name) {
                return None;
            }
            known.push(name);
        }
        if let Some(seen) = &mut out.seen {
            seen.files = files;
        }
        (out.keys.len() <= MOST).then_some(out)
    }
}

/// What a node writes an app's history under, and what of it is not sent yet.
///
/// A number, or that the app is not sealed, is chosen for each object as it is
/// made ([`Self::begin`]), and stays that object's however long it is on its
/// way: its attempts send the same bytes, a large one takes minutes, and a
/// backlog waits its turn. So that a node reads a later number says nothing of
/// what may still land under an earlier one. [`Self::seals`] does: whoever
/// waits until every node seals under `n` or later, and then as long as a
/// request that was given up may still land, meets no late object below `n`
/// but one that a witness holds.
#[derive(Debug, Clone, Default)]
pub struct Writing {
    /// `None`: in the clear.
    now: Option<u64>,
    unsent: BTreeMap<Option<u64>, usize>,
}

impl Writing {
    /// What objects are made under from now on: a data key number, or in the
    /// clear.
    pub fn set(&mut self, now: Option<u64>) {
        self.now = now;
    }

    /// An object is about to be made, under what this returns, for
    /// [`Self::end`].
    pub fn begin(&mut self) -> Option<u64> {
        self.pass_on(self.now)
    }

    /// The same for an object that was made before, under `under`: one that a
    /// witness held.
    pub fn pass_on(&mut self, under: Option<u64>) -> Option<u64> {
        *self.unsent.entry(under).or_default() += 1;
        under
    }

    /// An object begun under `under` is sent, or given up: no request of it
    /// starts any more.
    pub fn end(&mut self, under: Option<u64>) {
        if let Some(n) = self.unsent.get_mut(&under) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.unsent.remove(&under);
            }
        }
    }

    /// The number that everything the node still has to send, or makes from now
    /// on, is sealed under, or a later one. `None`: some of it is in the clear.
    #[must_use]
    pub fn seals(&self) -> Option<u64> {
        // `None` is below every number.
        let unsent = self.unsent.keys().next().copied();
        unsent.map_or(self.now, |lowest| lowest.min(self.now))
    }
}

fn seen(value: &str) -> Option<Seen> {
    let mut parts = value.split(':');
    let seen = Seen {
        number: number(parts.next()?)?,
        oldest: number(parts.next()?)?,
        used: word(parts.next()?)?,
        files: None,
    };
    let whole = parts.next().is_none() && seen.oldest <= seen.number;
    whole.then_some(seen)
}

/// Ids of secrets keys: 16 lowercase hex digits each.
fn ids(value: &str) -> Option<Vec<String>> {
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    let ids: Vec<String> = value.split(',').map(str::to_owned).collect();
    let good = ids.len() <= MOST && ids.iter().all(|id| id.len() == 16 && id.bytes().all(hex));
    good.then_some(ids)
}

fn number(value: &str) -> Option<u64> {
    let digits = !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    if digits { value.parse().ok() } else { None }
}

/// A word of this line: one that a later version adds is read as it is.
fn word(value: &str) -> Option<String> {
    let good = (1..=32).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_lowercase() || b == b'-');
    good.then(|| value.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn whole() -> SealedState {
        SealedState {
            secrets: vec!["00112233445566aa".into(), "ffeeddccbbaa9988".into()],
            keys: vec![0, 3],
            seen: Some(Seen {
                number: 3,
                oldest: 1,
                used: "sealed-only".into(),
                files: Some("sealed:1".into()),
            }),
            seals: Some(2),
            lacks: vec!["0123456789abcdef".into()],
            refused: Some("no-key".into()),
            unread: Some("denied".into()),
            window: Some(3600),
            keeps_idle: true,
            pass: Some(Pass::Runs),
            left: Some(12),
            stuck: Some(0),
            drawn: Some(1_796_083_200_000),
        }
    }

    #[test]
    fn a_line_reads_back_and_later_fields_are_passed_over() {
        let line = "sealed-state secrets=00112233445566aa,ffeeddccbbaa9988 keys=0,3 \
                    seen=3:1:sealed-only files=sealed:1 seals=2 lacks=0123456789abcdef refused=no-key unread=denied \
                    window=3600 idle=kept pass=runs left=12 stuck=0 drawn=1796083200000";
        assert_eq!(whole().line(), line);
        assert_eq!(SealedState::parse(line), Some(whole()));
        assert_eq!(
            SealedState::parse(&format!("{line} later=3 word")),
            Some(whole())
        );
        assert_eq!(SealedState::default().line(), WORD);
        assert_eq!(SealedState::parse(WORD), Some(SealedState::default()));
    }

    #[test]
    fn a_line_that_is_not_one_reads_as_none() {
        for bad in [
            "",
            "load actors=0 sockets=0",
            "sealed-state secrets=",
            "sealed-state secrets=00112233445566AA",
            "sealed-state secrets=0011",
            "sealed-state keys=1,",
            "sealed-state keys=+1",
            "sealed-state keys=1 keys=2",
            "sealed-state seen=1:2:sealed",
            "sealed-state seen=2:1",
            "sealed-state seen=2:1:sealed:0",
            "sealed-state seen=2:1:SEALED",
            "sealed-state refused=",
            "sealed-state seals=",
            "sealed-state seals=1,2",
        ] {
            assert_eq!(SealedState::parse(bad), None, "{bad}");
        }
    }

    /// A node reads a later number while objects are on their way: it says so
    /// once the last of them is sent, whichever ends first.
    #[test]
    fn a_node_seals_under_a_number_once_nothing_older_is_unsent() {
        let mut writing = Writing::default();
        let plain = [writing.begin(), writing.begin()];
        assert_eq!((plain, writing.seals()), ([None, None], None));
        writing.set(Some(0));
        assert_eq!(writing.seals(), None, "two are on their way in the clear");
        let first = writing.begin();
        writing.end(plain[0]);
        assert_eq!(writing.seals(), None);
        writing.end(plain[1]);
        assert_eq!((first, writing.seals()), (Some(0), Some(0)));
        writing.set(Some(1));
        let second = writing.begin();
        assert_eq!(writing.seals(), Some(0));
        writing.end(second);
        assert_eq!(writing.seals(), Some(0));
        writing.end(first);
        assert_eq!(writing.seals(), Some(1));
        // What a witness held is as old as it was made.
        let held = writing.pass_on(Some(0));
        assert_eq!(writing.seals(), Some(0));
        writing.end(held);
        assert_eq!(writing.seals(), Some(1));
    }

    /// However many keys a node opened, its line stays small, and names the
    /// ones in use.
    #[test]
    fn the_highest_numbers_are_the_ones_said() {
        let many = SealedState {
            keys: (0..100).collect(),
            ..SealedState::default()
        };
        let read = SealedState::parse(&many.line()).unwrap();
        assert_eq!(read.keys, (84..100).collect::<Vec<_>>());
    }
}

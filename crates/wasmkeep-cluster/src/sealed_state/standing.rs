//! Whether an app is encrypted, as one node knows it, and whether the node refuses it
//! ([ADR 0051], sections 8 and 9): the one place that says so.
//!
//! [`Standing`] asks nothing and keeps no key. Whoever has it tells it what was found
//! ([`Answer`]: one read of the bucket, whole or not at all; [`Standing::meets`]: a sealed
//! object in the history), in the order the bucket was asked, and does what it answers:
//! what new history is made under ([`Standing::writes`]), what is taken
//! ([`Standing::takes`]), and why the app is not served ([`Standing::reason`]). The node
//! (`cluster::sealing` in the server crate) and the simulation (`madsim_sealed_standing`)
//! have the same.
//!
//! What must hold, whatever comes in whatever order:
//!
//! - once a node was told that the app is encrypted, or that it may be, it makes nothing in
//!   the clear: what lets it is said in one place, `may_write_in_the_clear`;
//! - it serves nothing beside a line that is behind the furthest that it, or a node that was
//!   live while it ran, saw;
//! - an app that never was encrypted is refused for no longer than something is wrong with
//!   its keys, and never for a read that is denied;
//! - a read without an answer changes nothing.
//!
//! [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use super::{Current, HALF_WAY, OfFiles, SealedState, Seen, Use};

/// What the record of the app's upgrade floor says of its encryption, for a node that may
/// not read its data keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Marked {
    /// The app is encrypted, or a command was about to encrypt it.
    Sealed,
    /// It never was.
    Never,
    /// That record may not be read either, or is not one that this version reads.
    Unclear,
}

/// Why the data key that a line names does not open. `W` has the words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyFault<W> {
    /// The key opens, and shows that the line is not of it.
    Forged(W),
    /// It is wrapped under none of the secrets keys that the node was given.
    OtherSecrets {
        /// The number.
        number: u64,
        /// The ids of those it is under.
        under: Vec<String>,
    },
    /// The node was given no secrets key.
    NoSecrets(W),
    /// There is no copy of it.
    Missing(W),
    /// Anything else that is wrong with it.
    Broken(W),
}

/// What one read of the app's line found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found<W> {
    /// There is none.
    Absent,
    /// It says that there is no data key: one is being drawn, or was about to be.
    NoKey,
    /// A line, and whether its key opens, which proves it.
    Line(Current, Result<(), KeyFault<W>>),
    /// The credentials may not read it.
    Denied(W),
    /// What is there is no line, or it is gone beside its keys.
    Broken(W),
}

/// All that one read of the bucket found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer<W> {
    /// The line.
    pub line: Found<W>,
    /// What the app's upgrade floor says: of a line that was read, whether the node had
    /// read a mark before it; of one that is denied, what it says now. What says that the app
    /// is not encrypted, in a lease epoch in which nothing did yet: what it says now
    /// ([`Standing::given_in`]).
    pub floor: Marked,
    /// What live nodes said, from before the bucket was asked.
    pub peers: Peers,
    /// Whether the object that was [met](Standing::meets) is still there. `None`: none had
    /// been met when the bucket was asked.
    pub there: Option<bool>,
}

/// What live nodes say of the line, each in its heartbeat ([`SealedState`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Peers {
    /// The furthest line that each checked, since whenever, with the node's id.
    pub seen: Vec<(Current, String)>,
    /// The lines by which nodes serve the app now ([`SealedState::serves_by`]).
    pub serving: Vec<Current>,
    /// Since when they say so.
    pub since: Since,
}

/// How old at the most the heartbeats are that [`Peers`] are made of. What was read before
/// this node's lease epoch began may be from before a conversion that did not wait for it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Since {
    /// Nobody can say.
    #[default]
    Unknown,
    /// All nodes that there are were listed since this one had its lease again.
    Lease,
    /// They were listed for this answer.
    Asked,
}

impl Peers {
    /// Of the live nodes: each with its id, what it says, and whether its process was seen
    /// to live ([`is_renewed`]). What a node saw counts at once. That it serves the app
    /// counts only of a process that lives.
    pub fn of<'a>(live: impl Iterator<Item = (&'a str, &'a SealedState, bool)>) -> Self {
        let mut said = Self::default();
        for (id, state, renewed) in live {
            said.serving.extend(state.serves_by().filter(|_| renewed));
            let line = state.seen.as_ref().and_then(Current::seen);
            said.seen.extend(line.map(|line| (line, id.to_owned())));
        }
        said
    }
}

/// Whether the process that wrote a node's heartbeat was seen to live, by the heartbeat read
/// before (`None`: there was none) and this one: each with the process's token, when it was
/// written, by whatever clock, and what this said of the one before. One heartbeat outlives
/// its process, and another process under the same id begins anew.
#[must_use]
pub fn is_renewed(before: Option<(Option<&str>, u64, bool)>, now: (Option<&str>, u64)) -> bool {
    before.is_some_and(|(process, written, renewed)| {
        process == now.0 && (renewed || written != now.1)
    })
}

/// Why the node refuses the app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason<W> {
    /// The line is behind the furthest one that was seen.
    WentBack {
        /// What is there; `None`: nothing.
        line: Option<Current>,
        /// The furthest.
        seen: Current,
        /// The nodes that saw it, sorted, live or not any more; none: this node did.
        by: Vec<String>,
    },
    /// The app's floor says that it is encrypted, and there is no line.
    KeysGone,
    /// The floor says so, and the line says that it is not. Either the command that encrypts
    /// the app was stopped between the two, or an older line was put back. Nothing tells them
    /// apart to a node that has not run the app in the clear in this process, and hears of no
    /// live one that serves it by the same line: it would write in the clear into an encrypted
    /// app.
    HalfWay,
    /// The line may not be read.
    Denied {
        /// The bucket's words.
        why: W,
        /// Who says that the app is encrypted, or may be.
        by: Told,
    },
    /// The data key in use opens with another secrets key.
    NoKey {
        /// Its number.
        number: u64,
        /// The ids of the secrets keys it is under.
        under: Vec<String>,
    },
    /// The data key in use is gone.
    KeyMissing(W),
    /// Something is wrong with the line or its key.
    Broken(W),
    /// This version does not serve an encrypted app.
    Version,
    /// How far this node saw the app's encryption go cannot be read.
    SeenUnreadable(W),
    /// A sealed object of the history that the line does not explain.
    Met {
        /// Where it is.
        path: String,
        /// The data key number that it names.
        number: u64,
        /// The id of that key.
        id: String,
        /// It opened, under a number above the line's: an older line was put back. Else
        /// nothing says that the app is encrypted at all.
        above: bool,
    },
}

/// Who says that an app is encrypted whose line may not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Told {
    /// Nobody, as far as the node knows.
    Nobody,
    /// The app's upgrade floor.
    Floor,
    /// These nodes, live, that checked a line that says so; none: this one did.
    Nodes(Vec<String>),
}

/// How the app stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stands {
    /// No app can be encrypted by this version, and nothing says that this one is: nobody
    /// asked.
    NotAsked,
    /// It has to be asked.
    Unread,
    /// Not encrypted: it runs in the clear, or did until it was refused.
    Plain,
    Sealed(Current),
}

/// What new history is made under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Writes<'a, W> {
    /// In the clear: the app is not encrypted.
    Plain,
    /// Under the data key of this number. Also while the node refuses the app: what is
    /// written while it hands its actors over is read by the next.
    Under(u64),
    /// Not at all, for this reason; `None`: how the app stands was not read yet.
    Not(Option<&'a Reason<W>>),
}

/// What a node is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Node {
    /// An app can be encrypted by its version: so it asks.
    pub asks: bool,
    /// It serves such an app.
    pub serves: bool,
    /// Also one whose files are encrypted.
    pub serves_files: bool,
    /// For how long it goes on once the data key in use cannot be read, or the line may
    /// not be (ms).
    pub stale_ms: u64,
}

/// What one answer means: [`Standing::judge`], for [`Standing::settle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict<W> {
    kind: Kind<W>,
    /// [`Standing::heard`] from now on; `None`: as it was.
    heard: Option<Vec<(Current, String)>>,
    /// The line was read, and is what decides.
    read: bool,
    denied: Option<Marked>,
    there: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind<W> {
    /// The app stands so. With the line whose MAC was checked.
    Fine(Stands, Option<Current>),
    /// It is not encrypted, by the permission that this has.
    Clear(Clear),
    Refuse(Reason<W>),
    /// Refused if this lasts, and at once by a node that begins an epoch. Until then the
    /// node goes on as it knew the app.
    IfItLasts(Reason<W>),
    /// It would write in the clear, by what the others said before its lease epoch began: they
    /// are heard anew, at least so, and the bucket is asked again. Until then nothing is known.
    Unheard(Since),
    /// The line may not be read, and the app never was encrypted: it is served.
    NeverSealed(Clear),
}

/// [`Standing::may_write_in_the_clear`]: `None`, it may not; else with the line whose MAC was
/// checked, if one was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Clear(Option<Option<Current>>);

impl Clear {
    const fn is_given(self) -> bool {
        self.0.is_some()
    }

    fn checked(self, line: Current) -> Self {
        Self(self.0.map(|_| Some(line)))
    }

    /// The node serves the app in the clear, or refuses it for `reason`.
    fn or<W>(self, reason: Reason<W>) -> Kind<W> {
        if self.is_given() {
            Kind::Clear(self)
        } else {
            Kind::Refuse(reason)
        }
    }
}

impl<W> Verdict<W> {
    /// The line that was checked. It is kept on the disk before [`Standing::settle`], and
    /// so before anything relies on it.
    #[must_use]
    pub fn checked(&self) -> Option<Current> {
        match self.kind {
            Kind::Fine(_, checked) => checked,
            Kind::Clear(Clear(given)) => given.flatten(),
            Kind::NeverSealed(_) | Kind::Refuse(_) | Kind::IfItLasts(_) | Kind::Unheard(_) => None,
        }
    }

    /// The app is refused since its floor and its line say two things.
    #[must_use]
    pub fn is_half_way(&self) -> bool {
        matches!(self.kind, Kind::Refuse(Reason::HalfWay))
    }

    /// The bucket denied the read, and nobody says that the app is encrypted: a node that
    /// serves it goes on for a while.
    #[must_use]
    pub fn keeps(&self) -> bool {
        let nobody = Told::Nobody;
        matches!(&self.kind, Kind::IfItLasts(Reason::Denied { by, .. }) if *by == nobody)
    }

    /// The same of an app that never was encrypted: it is served.
    #[must_use]
    pub fn never_sealed(&self) -> bool {
        matches!(self.kind, Kind::NeverSealed(_))
    }

    /// Nothing is known before the other nodes are heard anew, with [`Peers::since`] at least
    /// this.
    #[must_use]
    pub fn unheard(&self) -> Option<Since> {
        match self.kind {
            Kind::Unheard(since) => Some(since),
            _ => None,
        }
    }

    /// This node cannot read how far it saw the app's encryption go.
    #[must_use]
    pub fn seen_unreadable(why: W) -> Self {
        Self {
            kind: Kind::Refuse(Reason::SeenUnreadable(why)),
            heard: None,
            read: false,
            denied: None,
            there: None,
        }
    }
}

/// Nodes whose words are remembered at the most.
const REMEMBERED: usize = 64;

/// See the module's documentation. `W`: how the reasons are worded.
#[derive(Debug, Clone)]
pub struct Standing<W> {
    node: Node,
    stands: Stands,
    /// The furthest line whose MAC was checked, by this node on this data directory.
    furthest: Option<Current>,
    /// The furthest line that each other node said that it saw, while this process ran. It
    /// counts like its own: that node may be gone, or have started again, and not say it any
    /// more.
    heard: Vec<(Current, String)>,
    /// What the line gave as a reason when it was last read. A read that is denied does not
    /// undo it.
    line_said: Option<Reason<W>>,
    /// The lease epoch in which it was last let write in the clear. Whoever encrypts the app
    /// waits for each node that has its lease, so that holds for as long as the epoch does.
    /// Before the next one the app may have been encrypted without this node.
    given: Option<u64>,
    /// This process had a sign that somebody encrypted the app, or began to: a mark, or a reason
    /// to refuse it, a denied read among them. Whoever puts things back may take the sign away
    /// again, so this stays for as long as the process runs.
    suspects: bool,
    /// The app's floor says that it is, or was about to be, encrypted. That stays true, but
    /// for [`Self::unmark`].
    marked: bool,
    /// Why the last answer that said something refuses it.
    reason: Option<Reason<W>>,
    /// The sealed object that was met, a [`Reason::Met`]: it stays one whatever else
    /// refuses the app meanwhile.
    met: Option<Reason<W>>,
    /// Since when the app would be refused, and why.
    waiting: Option<(u64, Reason<W>)>,
    /// The lease epoch of the last answer.
    epoch: Option<u64>,
    /// Whether that one said how the app stands: one that was denied did not.
    learned: bool,
    /// Whether it was denied, and what the floor said then.
    denied: Option<Marked>,
}

impl<W: Clone + PartialEq> Standing<W> {
    /// Of a process that begins.
    #[must_use]
    pub const fn new(node: Node) -> Self {
        Self {
            stands: if node.asks {
                Stands::Unread
            } else {
                Stands::NotAsked
            },
            node,
            furthest: None,
            heard: Vec::new(),
            line_said: None,
            given: None,
            suspects: false,
            marked: false,
            reason: None,
            met: None,
            waiting: None,
            epoch: None,
            learned: false,
            denied: None,
        }
    }

    /// What this node saw before it was started, `line`, if the data directory kept it.
    pub fn saw_before(&mut self, line: Option<Current>) {
        self.furthest = self.furthest.or(line);
    }

    /// The app's floor says that it is encrypted, or was about to be: a node asks from then
    /// on, whatever its version.
    pub fn mark(&mut self) {
        self.marked = true;
        self.suspects = true;
        self.must_ask();
    }

    /// The floor does not say so any more, and the line says that the app is not encrypted:
    /// that was given up. The node goes on asking, as of any app that has a data key.
    pub fn unmark(&mut self) {
        self.marked = false;
    }

    /// Something says that the app may be encrypted.
    pub fn must_ask(&mut self) {
        if self.stands == Stands::NotAsked {
            self.stands = Stands::Unread;
        }
    }

    /// Whether the app's floor said so.
    #[must_use]
    pub const fn marked(&self) -> bool {
        self.marked
    }

    /// Whether there is anything to ask. Not of an app that no version can have encrypted:
    /// it costs no request and no look at an object.
    #[must_use]
    pub fn asks(&self) -> bool {
        self.stands != Stands::NotAsked
    }

    /// The line, of an app that is encrypted.
    #[must_use]
    pub const fn line(&self) -> Option<Current> {
        match self.stands {
            Stands::Sealed(line) => Some(line),
            Stands::NotAsked | Stands::Unread | Stands::Plain => None,
        }
    }

    /// How the app's files are encrypted; `Some(None)`: they are in the clear. `None`: this
    /// node has to look first. An app gets encrypted files at its first deploy alone, before a
    /// node runs it, so one that is known to run without stays so.
    #[must_use]
    pub fn files(&self) -> Option<Option<OfFiles>> {
        match self.stands {
            Stands::NotAsked => Some(None),
            Stands::Plain if !self.must_look() => Some(None),
            Stands::Sealed(line) => Some(line.files),
            Stands::Plain | Stands::Unread => None,
        }
    }

    /// The furthest line that was checked.
    #[must_use]
    pub const fn furthest(&self) -> Option<Current> {
        self.furthest
    }

    /// Why the app is not served. `None`: it is.
    #[must_use]
    pub const fn reason(&self) -> Option<&Reason<W>> {
        match &self.reason {
            Some(reason) => Some(reason),
            None => self.met.as_ref(),
        }
    }

    /// The object that was met: whoever asks the bucket asks for it too
    /// ([`Answer::there`]).
    #[must_use]
    pub const fn met(&self) -> Option<&Reason<W>> {
        self.met.as_ref()
    }

    /// Why it will not be, if what the last answer found lasts.
    #[must_use]
    pub fn waiting(&self) -> Option<&Reason<W>> {
        self.waiting.as_ref().map(|(_, reason)| reason)
    }

    /// Whether the last answer was a denial, and what the floor said then.
    #[must_use]
    pub const fn denied(&self) -> Option<Marked> {
        self.denied
    }

    /// The lease epoch of the last answer.
    #[must_use]
    pub const fn epoch(&self) -> Option<u64> {
        self.epoch
    }

    /// Whether the last answer said how the app stands.
    #[must_use]
    pub const fn learned(&self) -> bool {
        self.learned
    }

    /// Whether everything is known, and nothing is wrong.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        matches!(self.stands, Stands::Plain | Stands::Sealed(_))
            && self.reason().is_none()
            && self.waiting.is_none()
            && self.denied.is_none()
            && !self.must_look()
    }

    /// Whether an actor may be acquired in lease epoch `epoch` by what is known, or the
    /// bucket is asked first: what a node knew before a lapse does not count.
    #[must_use]
    pub fn is_of(&self, epoch: u64) -> bool {
        !self.asks() || self.epoch == Some(epoch)
    }

    /// What new history is made under now.
    #[must_use]
    pub fn writes(&self) -> Writes<'_, W> {
        match (self.stands, self.reason()) {
            (Stands::Plain, None) if self.must_look() => Writes::Not(None),
            (Stands::Sealed(line), _) => Writes::Under(line.number),
            (Stands::NotAsked, _) | (Stands::Plain, None) => Writes::Plain,
            (Stands::Unread | Stands::Plain, reason) => Writes::Not(reason),
        }
    }

    /// Whether an object of the history that was made under `under` is one that the app
    /// takes. `None`: this node cannot tell.
    #[must_use]
    pub fn takes(&self, under: Option<u64>) -> Option<bool> {
        match self.stands {
            Stands::NotAsked => Some(true),
            _ if self.reason().is_some() => None,
            Stands::Plain => Some(under.is_none()),
            Stands::Sealed(line) => Some(line.takes(under)),
            Stands::Unread => None,
        }
    }

    /// Whether the node was let write in the clear in lease epoch `epoch`. If not, whoever
    /// asks the bucket in it reads the app's floor then too, also if it had no mark before.
    #[must_use]
    pub fn given_in(&self, epoch: u64) -> bool {
        self.given == Some(epoch)
    }

    /// Whether a live node said, since this one looked, that it saw the app encrypted: then
    /// this one writes nothing in the clear before it looked again.
    #[must_use]
    pub fn must_look(&self) -> bool {
        self.stands == Stands::Plain && self.reason().is_none() && self.knows_encrypted(&self.heard)
    }

    /// What `answer`, of a read in lease epoch `epoch`, means, given what is known.
    #[must_use]
    pub fn judge(&self, epoch: u64, answer: Answer<W>) -> Verdict<W> {
        let heard = self.has_heard(&answer.peers.seen);
        let clear = self.may_write_in_the_clear(&answer, &heard);
        // Mark or no mark: it may have been put back with the line. Where there is, or was, a
        // sign that somebody encrypts the app, what the others say has to be of this moment.
        let needs = match answer.floor {
            Marked::Never if !self.suspects => Since::Lease,
            Marked::Never | Marked::Sealed | Marked::Unclear => Since::Asked,
        };
        if clear.is_given() && !self.given_in(epoch) && answer.peers.since < needs {
            return Verdict {
                kind: Kind::Unheard(needs),
                heard: Some(heard),
                read: false,
                denied: None,
                there: None,
            };
        }
        let Answer {
            line, floor, there, ..
        } = answer;
        let denied = matches!(line, Found::Denied(_));
        let read = !denied;
        let denied = denied.then_some(floor);
        // A line explains the object once its key proves it, not by what it says.
        let explains = match (&line, &self.met) {
            (Found::Line(line, Ok(())), Some(Reason::Met { number, .. })) => {
                line.used > Use::Unused && line.number >= *number
            }
            _ => false,
        };
        let there = there.map(|there| there && !explains);
        let shown = match &line {
            Found::Absent | Found::NoKey => Some(None),
            Found::Line(line, _) => Some(Some(*line)),
            Found::Denied(_) | Found::Broken(_) => None,
        };
        let kind = match shown.and_then(|line| self.went_back(line, &heard)) {
            Some(back) => Kind::Refuse(back),
            None => match line {
                Found::Absent => clear.or(Reason::KeysGone),
                Found::NoKey => clear.or(Reason::HalfWay),
                Found::Denied(why) => self.denies(clear, floor, why, &heard),
                Found::Broken(why) => Kind::Refuse(Reason::Broken(why)),
                Found::Line(line, key) if line.used == Use::Unused => match key {
                    // Whoever wrote it had not the key that it names.
                    Err(KeyFault::Forged(why)) => Kind::Refuse(Reason::Broken(why)),
                    Ok(()) => clear.checked(line).or(Reason::HalfWay),
                    // Nothing is sealed under an unused key: the app runs where no key is
                    // configured. That is all that a fault of the key is here.
                    Err(
                        KeyFault::OtherSecrets { .. }
                        | KeyFault::NoSecrets(_)
                        | KeyFault::Missing(_)
                        | KeyFault::Broken(_),
                    ) => clear.or(Reason::HalfWay),
                },
                Found::Line(line, key) => match key {
                    Ok(()) => Kind::Fine(Stands::Sealed(line), Some(line)),
                    Err(KeyFault::OtherSecrets { number, under }) => {
                        Kind::Refuse(Reason::NoKey { number, under })
                    }
                    Err(KeyFault::Missing(why)) if self.line().is_some() => {
                        Kind::IfItLasts(Reason::KeyMissing(why))
                    }
                    // It would go on in the clear meanwhile.
                    Err(KeyFault::Missing(why)) => Kind::Refuse(Reason::KeyMissing(why)),
                    Err(
                        KeyFault::Forged(why) | KeyFault::NoSecrets(why) | KeyFault::Broken(why),
                    ) => Kind::Refuse(Reason::Broken(why)),
                },
            },
        };
        Verdict {
            kind,
            heard: Some(heard),
            read,
            denied,
            there,
        }
    }

    /// What live nodes say that they saw. As soon as it is known: from then on nothing is
    /// written in the clear beside it ([`Self::must_look`]), whatever a read says that is under
    /// way.
    pub fn hears(&mut self, seen: &[(Current, String)]) {
        self.heard = self.has_heard(seen);
    }

    /// [`Self::heard`], and what live nodes say now.
    fn has_heard(&self, seen: &[(Current, String)]) -> Vec<(Current, String)> {
        let mut heard = self.heard.clone();
        for (line, node) in seen {
            match heard.iter_mut().find(|(_, known)| known == node) {
                Some((known, _)) if known.is_behind(line) => *known = *line,
                Some(_) => {}
                None => heard.push((*line, node.clone())),
            }
        }
        // Nodes come and go. One that saw less than another is no loss.
        while heard.len() > REMEMBERED {
            let less = |(line, _): &(Current, String)| heard.iter().any(|(l, _)| line.is_behind(l));
            let _ = heard.remove(heard.iter().position(less).unwrap_or_default());
        }
        heard
    }

    /// **The one permission to write in the clear.** A node has it only if
    ///
    /// - the app's floor is not marked; or
    /// - the line says "unused", and that is borne out: a live node serves the app by that very
    ///   line, or this process ran the app in the clear before.
    ///
    /// It never has it where somebody saw more than the line says, nor where the line says
    /// that the app is encrypted, or nothing that anybody can go by. What is wrong with a key
    /// is no part of it: that can only be another reason to refuse.
    ///
    /// Nothing else lets a node write in the clear: only what this gives makes
    /// [`Stands::Plain`].
    fn may_write_in_the_clear(&self, answer: &Answer<W>, heard: &[(Current, String)]) -> Clear {
        let ran = self.stands == Stands::Plain;
        let marked = match answer.floor {
            Marked::Never => false,
            Marked::Sealed | Marked::Unclear => true,
        };
        let may = match &answer.line {
            Found::Absent => !marked && self.went_back(None, heard).is_none(),
            Found::NoKey => (!marked || ran) && self.went_back(None, heard).is_none(),
            Found::Line(line, _) => {
                let borne_out = ran || answer.peers.serving.contains(line);
                line.used == Use::Unused
                    && (!marked || borne_out)
                    && self.went_back(Some(*line), heard).is_none()
            }
            // The floor says that it never was encrypted. That does not undo what the line
            // said when it could be read.
            Found::Denied(_) => !marked && !self.knows_encrypted(heard) && self.line_said.is_none(),
            Found::Broken(_) => false,
        };
        Clear(may.then_some(None))
    }

    /// Whether this node, or a live one, ever checked a line that says that the app is
    /// encrypted.
    fn knows_encrypted(&self, heard: &[(Current, String)]) -> bool {
        let heard = heard.iter().map(|(line, _)| *line);
        let mut seen = self.furthest.into_iter().chain(heard);
        seen.any(|line| line.used > Use::Unused)
    }

    /// Why what is there (`None`: no line) is behind what was seen of it, if it is. Checked or
    /// not, a line does not go back: whoever lacks its key cannot tell a real one from
    /// another.
    fn went_back(&self, line: Option<Current>, heard: &[(Current, String)]) -> Option<Reason<W>> {
        let behind = |seen: &Current| line.is_none_or(|line| line.is_behind(seen));
        // Its own first: of the two, it is the one that nobody else wrote.
        if let Some(seen) = self.furthest.filter(|seen| behind(seen)) {
            let by = Vec::new();
            return Some(Reason::WentBack { line, seen, by });
        }
        let later: Vec<_> = heard.iter().filter(|(seen, _)| behind(seen)).collect();
        // Fields only go up, and a line that is not behind another is as good to name.
        let seen = later.iter().map(|(line, _)| *line);
        let seen = seen.reduce(|a, b| if a.is_behind(&b) { b } else { a })?;
        let mut by: Vec<String> = later.iter().map(|(_, node)| node.clone()).collect();
        by.sort_unstable();
        Some(Reason::WentBack { line, seen, by })
    }

    /// Nothing is said of what is there: never taken for "absent".
    fn denies(&self, clear: Clear, floor: Marked, why: W, heard: &[(Current, String)]) -> Kind<W> {
        if clear.is_given() {
            return Kind::NeverSealed(clear);
        }
        if floor == Marked::Never
            && let Some(said) = &self.line_said
        {
            return Kind::IfItLasts(said.clone());
        }
        let encrypted = self.line().is_some();
        let by = if floor == Marked::Sealed {
            Told::Floor
        } else if self.knows_encrypted(heard) {
            let says = heard.iter().filter(|(line, _)| line.used > Use::Unused);
            let mut by: Vec<String> = says.map(|(_, node)| node.clone()).collect();
            by.sort_unstable();
            Told::Nodes(by)
        } else {
            Told::Nobody
        };
        // Nothing more goes out in the clear from here.
        if !encrypted && by != Told::Nobody {
            return Kind::Refuse(Reason::Denied { why, by });
        }
        let by = match encrypted {
            // Of what it knows itself: the others may come and go meanwhile.
            true => Told::Nodes(Vec::new()),
            false => Told::Nobody,
        };
        // This says nothing, so what the last look gave stands for a while.
        Kind::IfItLasts(Reason::Denied { why, by })
    }

    /// Records `verdict`, of a read that began at `began_ms` in lease epoch `epoch`.
    /// `now_ms`: of the same clock, which is the node's own and only goes forward.
    pub fn settle(&mut self, epoch: u64, began_ms: u64, now_ms: u64, verdict: Verdict<W>) {
        let Verdict {
            kind,
            heard,
            read,
            denied,
            there,
        } = verdict;
        // What was said meanwhile stays said.
        if let Some(heard) = heard {
            self.hears(&heard);
        }
        self.suspects |= match &kind {
            Kind::Refuse(_) | Kind::IfItLasts(_) | Kind::Unheard(Since::Asked) => true,
            Kind::Unheard(_) | Kind::Fine(..) | Kind::Clear(_) | Kind::NeverSealed(_) => false,
        };
        if matches!(kind, Kind::Unheard(_)) {
            self.learned = false;
            return;
        }
        let fresh = self.epoch != Some(epoch);
        let asked = self.asks();
        self.learned = matches!(kind, Kind::Fine(..) | Kind::Clear(_) | Kind::Refuse(_));
        // It stays while it is there, and if it was met since the bucket was asked.
        if there == Some(false) {
            self.met = None;
        }
        if read {
            self.line_said = match &kind {
                Kind::Refuse(reason) | Kind::IfItLasts(reason) => Some(reason.clone()),
                Kind::Fine(..) | Kind::Clear(_) | Kind::NeverSealed(_) | Kind::Unheard(_) => None,
            };
        }
        match kind {
            // Only of a permission that was given: see `may_write_in_the_clear`.
            Kind::NeverSealed(Clear(given)) | Kind::Clear(Clear(given)) => {
                self.waiting = None;
                if let Some(checked) = given {
                    self.given = Some(epoch);
                    self.stands = Stands::Plain;
                    self.reason = None;
                    self.furthest = checked.or(self.furthest);
                }
            }
            Kind::Fine(stands, checked) => {
                self.waiting = None;
                self.stands = stands;
                self.furthest = checked.or(self.furthest);
                let unserved = match stands {
                    Stands::Sealed(line) => {
                        !self.node.serves || (line.files.is_some() && !self.node.serves_files)
                    }
                    Stands::NotAsked | Stands::Unread | Stands::Plain => false,
                };
                self.reason = unserved.then_some(Reason::Version);
            }
            Kind::Refuse(reason) => {
                self.waiting = None;
                self.reason = Some(reason);
            }
            Kind::IfItLasts(reason) => {
                let since = self.waiting.as_ref().map_or(began_ms, |(since, _)| *since);
                if fresh || now_ms.saturating_sub(since) >= self.node.stale_ms {
                    self.reason = Some(reason.clone());
                }
                self.waiting = Some((since, reason));
            }
            Kind::Unheard(_) => {}
        }
        self.denied = denied;
        self.epoch = Some(epoch);
        // Somebody asked all the same, for an object that is not the app's own: nothing is
        // known now that costs a question, unless something is.
        if !asked && self.stands == Stands::Plain && self.reason().is_none() {
            self.stands = Stands::NotAsked;
        } else if self.reason().is_some() {
            self.must_ask();
        }
    }

    /// A sealed object of the app's history that the line does not explain, once it was
    /// read since the object was: the app is refused while it is there. The reason that it
    /// is refused for, which may be an earlier one.
    pub fn meets(&mut self, met: Reason<W>) -> &Reason<W> {
        self.must_ask();
        // The first one stays: each is as good a reason.
        let met = self.met.get_or_insert(met);
        self.reason.as_ref().unwrap_or(met)
    }
}

impl<W: Clone + PartialEq> Standing<W> {
    /// What the node's heartbeat says of this, `held` being the numbers of the data keys that
    /// it opened since it started, and `epoch` the lease epoch it is in (`None`: it has no
    /// lease). The rest of the line is the node's own.
    ///
    /// A node that writes in the clear and has to look first bears no line out for another
    /// ([`SealedState::serves_by`]): it says so by not naming its keys, which is what every
    /// version reads. Its word may outlive it.
    #[must_use]
    pub fn says(&self, held: Vec<u64>, epoch: Option<u64>) -> SealedState {
        let reason = self.reason.as_ref().or(self.met.as_ref());
        let looked = epoch.is_some() && self.epoch == epoch && !self.must_look();
        let first = self.stands == Stands::Plain && !looked;
        SealedState {
            keys: if first { Vec::new() } else { held },
            seen: self.furthest.map(|line| Seen {
                number: line.number,
                oldest: line.oldest,
                used: line.used.word().into(),
                files: line.files.map(OfFiles::said),
            }),
            refused: reason.map(|reason| reason.word().to_owned()),
            lacks: match reason {
                Some(Reason::NoKey { under, .. }) => under.clone(),
                _ => Vec::new(),
            },
            unread: self.denied.map(|_| "denied".to_owned()),
            ..SealedState::default()
        }
    }
}

impl<W> Reason<W> {
    /// The one word for it in a heartbeat.
    #[must_use]
    pub const fn word(&self) -> &'static str {
        match self {
            Self::WentBack { .. } | Self::Met { above: true, .. } => "went-back",
            Self::KeysGone | Self::Met { above: false, .. } => "keys-gone",
            Self::HalfWay => HALF_WAY,
            Self::Denied { .. } => "denied",
            Self::NoKey { .. } => "no-key",
            Self::KeyMissing(_) => "key-missing",
            Self::Broken(_) => "keys-broken",
            Self::Version => "version",
            Self::SeenUnreadable(_) => "seen-unreadable",
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const NODE: Node = Node {
        asks: true,
        serves: true,
        serves_files: true,
        stale_ms: 10,
    };

    fn line(number: u64, used: Use) -> Current {
        Current {
            number,
            oldest: 0,
            used,
            files: None,
        }
    }

    fn answer(line: Found<&'static str>) -> Answer<&'static str> {
        Answer {
            line,
            floor: Marked::Never,
            peers: saw(Vec::new()),
            there: None,
        }
    }

    /// What live nodes saw, of which none serves the app by it.
    fn saw(seen: Vec<(Current, String)>) -> Peers {
        Peers {
            seen,
            serving: Vec::new(),
            since: Since::Asked,
        }
    }

    fn told(standing: &mut Standing<&'static str>, answer: Answer<&'static str>) {
        let verdict = standing.judge(1, answer);
        standing.settle(1, 0, 0, verdict);
    }

    /// A node that runs in the clear, of an app that is not encrypted as far as it knows.
    fn plain() -> Standing<&'static str> {
        let mut standing = Standing::new(NODE);
        assert_eq!(standing.writes(), Writes::Not(None), "not read yet");
        told(
            &mut standing,
            answer(Found::Line(line(0, Use::Unused), Ok(()))),
        );
        assert_eq!(standing.writes(), Writes::Plain);
        standing
    }

    /// The words of a refusal that comes once the denial has lasted: the node knows that the
    /// app is encrypted, and by itself, whoever else is there.
    #[test]
    fn a_node_that_is_denied_for_too_long_says_that_it_saw_the_app_encrypted() {
        let mut standing = Standing::new(NODE);
        told(
            &mut standing,
            answer(Found::Line(line(0, Use::Sealed), Ok(()))),
        );
        for (now, peers) in [(1, vec![]), (12, vec![(line(0, Use::Sealed), "b".into())])] {
            let denied = Answer {
                floor: Marked::Unclear,
                peers: saw(peers),
                ..answer(Found::Denied("denied"))
            };
            assert_eq!(standing.reason(), None);
            let verdict = standing.judge(1, denied);
            standing.settle(1, now, now, verdict);
        }
        let by = Told::Nodes(Vec::new());
        let why = "denied";
        assert_eq!(standing.reason(), Some(&Reason::Denied { why, by }));
        assert_eq!(standing.takes(None), None, "it cannot tell any more");
    }

    /// The floor says that the app is encrypted, or was about to be, and the line that it is
    /// not. Who begins then does not believe the line by itself.
    #[test]
    fn a_line_that_the_floor_contradicts_is_believed_by_who_runs_and_with_a_witness() {
        let unused = line(0, Use::Unused);
        let half = |found, seen| Answer {
            floor: Marked::Sealed,
            peers: saw(seen),
            ..answer(found)
        };
        let fault = Err(KeyFault::Missing("gone"));
        for found in [
            Found::Line(unused, Ok(())),
            Found::Line(unused, fault),
            Found::NoKey,
        ] {
            let mut fresh = Standing::new(NODE);
            told(&mut fresh, half(found.clone(), Vec::new()));
            assert_eq!(fresh.reason(), Some(&Reason::HalfWay), "{found:?}");
            assert_eq!(fresh.writes(), Writes::Not(Some(&Reason::HalfWay)));
            // The command goes on from there.
            told(
                &mut fresh,
                answer(Found::Line(line(0, Use::Sealed), Ok(()))),
            );
            assert_eq!(fresh.writes(), Writes::Under(0));

            // `none` is behind the line that it checked.
            if found != Found::NoKey {
                let mut runs = plain();
                told(&mut runs, half(found, Vec::new()));
                assert_eq!(runs.writes(), Writes::Plain, "it goes on as before");
            }
        }
        let witness = |line| vec![(line, "b".to_owned())];
        let mut fresh = Standing::new(NODE);
        // That one saw the line, once, is no word for it: it may stand here as this one does.
        told(
            &mut fresh,
            half(Found::Line(unused, Ok(())), witness(unused)),
        );
        assert_eq!(fresh.reason(), Some(&Reason::HalfWay));
        let served = |seen| Answer {
            peers: Peers {
                serving: vec![unused],
                ..saw(seen)
            },
            ..half(Found::Line(unused, Ok(())), Vec::new())
        };
        told(&mut fresh, served(Vec::new()));
        assert_eq!(fresh.writes(), Writes::Plain);
        // A later line that another saw, or that this one kept, is above every word.
        let mut fresh = Standing::new(NODE);
        told(&mut fresh, served(witness(line(0, Use::Sealed))));
        assert!(matches!(fresh.reason(), Some(Reason::WentBack { .. })));
        let mut kept = Standing::new(NODE);
        kept.saw_before(Some(line(0, Use::Sealed)));
        told(&mut kept, served(Vec::new()));
        assert!(matches!(kept.reason(), Some(Reason::WentBack { .. })));
        let mut fresh = Standing::new(NODE);
        let later = witness(line(0, Use::Sealed));
        told(&mut fresh, half(Found::Line(unused, Ok(())), later));
        assert!(matches!(fresh.reason(), Some(Reason::WentBack { .. })));
    }

    /// Whoever puts the line back may put back the floor too. A node that never had a sign of the
    /// app's encryption goes by what was read of the others since it has its lease. One that had
    /// one asks all of them for this look.
    #[test]
    fn a_node_that_had_a_sign_once_asks_all_others_also_when_it_is_gone() {
        let unused = line(0, Use::Unused);
        let clear = |since| Answer {
            peers: Peers {
                since,
                ..Peers::default()
            },
            ..answer(Found::Line(unused, Ok(())))
        };
        let marked = Answer {
            floor: Marked::Sealed,
            ..clear(Since::Asked)
        };
        let mut never = Standing::new(NODE);
        assert_eq!(
            never.judge(1, clear(Since::Unknown)).unheard(),
            Some(Since::Lease)
        );
        assert_eq!(never.judge(1, clear(Since::Lease)).unheard(), None);
        told(&mut never, clear(Since::Lease));
        assert_eq!(never.writes(), Writes::Plain);

        let mut refused = Standing::new(NODE);
        told(&mut refused, marked);
        assert_eq!(refused.reason(), Some(&Reason::HalfWay));
        assert_eq!(
            refused.judge(1, clear(Since::Lease)).unheard(),
            Some(Since::Asked)
        );
        assert_eq!(refused.judge(1, clear(Since::Asked)).unheard(), None);
        // Or it read the mark when it started, and that is all that it knows.
        let mut began = Standing::new(NODE);
        began.mark();
        began.unmark();
        assert_eq!(
            began.judge(1, clear(Since::Lease)).unheard(),
            Some(Since::Asked)
        );
    }

    /// What it says is believed for longer than it may live. So it says that it serves the app
    /// only in a lease epoch in which it was let to, and not once it heard that somebody saw
    /// more.
    #[test]
    fn a_node_bears_a_line_out_only_in_an_epoch_in_which_it_looked() {
        let unused = line(0, Use::Unused);
        let mut standing = plain();
        let serves = |standing: &Standing<_>, epoch| standing.says(vec![0], epoch).serves_by();
        assert_eq!(serves(&standing, Some(1)), Some(unused));
        assert_eq!(serves(&standing, Some(2)), None, "a new epoch");
        assert_eq!(serves(&standing, None), None, "no lease");
        standing.hears(&[(line(0, Use::Sealed), "b".to_owned())]);
        assert_eq!(serves(&standing, Some(1)), None, "it has to look");
    }

    /// Nodes come and go for as long as a process runs. What it forgets of them is never the
    /// furthest line.
    #[test]
    fn the_furthest_that_anybody_said_is_never_forgotten() {
        let mut standing = plain();
        let unused = line(0, Use::Unused);
        standing.hears(&[(line(0, Use::Sealed), "first".to_owned())]);
        for n in 0..3 * REMEMBERED {
            standing.hears(&[(unused, format!("n{n}"))]);
        }
        told(&mut standing, answer(Found::Line(unused, Ok(()))));
        assert!(matches!(standing.reason(), Some(Reason::WentBack { by, .. }) if by == &["first"]));
    }

    /// Found by the simulation. In the middle of an epoch the line may not be read any
    /// more, the floor says nothing, and a live node says that the app is encrypted: the
    /// node went on in the clear until its next epoch.
    #[test]
    fn a_live_node_that_says_encrypted_ends_the_clear_beside_a_denied_read() {
        let mut standing = plain();
        let denied = |seen| Answer {
            floor: Marked::Unclear,
            peers: saw(seen),
            ..answer(Found::Denied("denied"))
        };
        told(&mut standing, denied(Vec::new()));
        assert_eq!(standing.writes(), Writes::Plain, "until its next epoch");
        let peers = vec![(line(0, Use::Sealed), "b".to_owned())];
        told(&mut standing, denied(peers));
        let by = Told::Nodes(vec!["b".into()]);
        let why = "denied";
        assert_eq!(standing.reason(), Some(&Reason::Denied { why, by }));
    }

    /// Found by the simulation. An object that was met stays one while another reason
    /// refuses the app, and beside a line that names its number and that no key proves.
    #[test]
    fn an_object_that_was_met_is_forgotten_only_once_it_is_gone_or_explained() {
        let mut standing = plain();
        standing.meets(Reason::Met {
            path: "wal/1".into(),
            number: 2,
            id: "a".into(),
            above: false,
        });
        let beside = |line| Answer {
            there: Some(true),
            ..answer(line)
        };
        let unused = || Found::Line(line(0, Use::Unused), Ok(()));
        let forged = Err(KeyFault::Forged("forged"));
        let forged = Found::Line(line(2, Use::Sealed), forged);
        for other in [Found::Broken("corrupt"), forged] {
            told(&mut standing, beside(other));
            assert!(matches!(standing.reason(), Some(Reason::Broken(_))));
            told(&mut standing, beside(unused()));
            assert!(matches!(standing.reason(), Some(Reason::Met { .. })));
        }
        // Nobody had met one when the bucket was asked: that says nothing of it.
        told(&mut standing, answer(unused()));
        assert!(standing.met().is_some());
        let mut explained = standing.clone();
        let proven = Found::Line(line(2, Use::Sealed), Ok(()));
        told(&mut explained, beside(proven));
        assert_eq!(explained.writes(), Writes::Under(2));
        assert_eq!(explained.reason(), None);
        let gone = Answer {
            there: Some(false),
            ..answer(unused())
        };
        told(&mut standing, gone);
        assert_eq!(standing.writes(), Writes::Plain);
    }

    /// Of an app that no version can have encrypted nothing is asked, until something says
    /// that it may be.
    #[test]
    fn nothing_is_asked_until_something_says_so() {
        let node = Node {
            asks: false,
            serves: false,
            serves_files: false,
            ..NODE
        };
        let mut standing: Standing<&'static str> = Standing::new(node);
        assert!(!standing.asks() && standing.is_of(7));
        assert_eq!(standing.takes(Some(3)), Some(true));
        // Somebody asked for an object that is not the app's own.
        told(&mut standing, answer(Found::Absent));
        assert!(!standing.asks());
        standing.mark();
        assert!(standing.asks() && !standing.is_of(7));
        let sealed = Found::Line(line(0, Use::Sealed), Ok(()));
        told(&mut standing, answer(sealed));
        assert_eq!(standing.reason(), Some(&Reason::Version));
        assert_eq!(standing.writes(), Writes::Under(0));
        assert_eq!(standing.takes(None), None);
    }
}

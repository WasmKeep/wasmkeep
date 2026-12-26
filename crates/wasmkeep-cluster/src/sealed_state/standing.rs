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
//!   the clear;
//! - it serves nothing beside a line that is behind the furthest that it, or a live node,
//!   saw;
//! - an app that never was encrypted is refused for no longer than something is wrong with
//!   its keys, and never for a read that is denied;
//! - a read without an answer changes nothing.
//!
//! [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use super::{Current, Use};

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
    /// What the app's upgrade floor says, if it was asked: it is where the line is absent
    /// or denied, or says that the app is not encrypted. Of all but a denied one
    /// [`Marked::Sealed`] counts only if the mark was read before the line was.
    pub floor: Option<Marked>,
    /// The lines that live nodes say they checked, from before the bucket was asked, each
    /// with the node's id.
    pub peers: Vec<(Current, String)>,
    /// The lines by which live nodes serve the app now: each read and checked in the node's
    /// own process, and not one that it only kept on its disk.
    pub serving: Vec<Current>,
    /// Whether the object that was [met](Standing::meets) is still there. `None`: none had
    /// been met when the bucket was asked.
    pub there: Option<bool>,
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
        /// The live nodes that saw it, sorted; none: this node did.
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
    /// Not encrypted.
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
    /// For how long it goes on once the data key in use cannot be read, or the line may
    /// not be (ms).
    pub stale_ms: u64,
}

/// What one answer means: [`Standing::judge`], for [`Standing::settle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict<W> {
    kind: Kind<W>,
    denied: Option<Marked>,
    there: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind<W> {
    /// The app stands so. With the line whose MAC was checked.
    Fine(Stands, Option<Current>),
    Refuse(Reason<W>),
    /// Refused if this lasts, and at once by a node that begins an epoch. Until then the
    /// node goes on as it knew the app.
    IfItLasts(Reason<W>),
    /// Nothing changes: it runs in the clear until its next epoch.
    Keep,
    /// The line may not be read, and the app never was encrypted: it is served.
    NeverSealed,
}

impl<W> Verdict<W> {
    /// The line that was checked. It is kept on the disk before [`Standing::settle`], and
    /// so before anything relies on it.
    #[must_use]
    pub fn checked(&self) -> Option<Current> {
        match self.kind {
            Kind::Fine(_, checked) => checked,
            _ => None,
        }
    }

    /// The app is refused since its floor and its line say two things.
    #[must_use]
    pub fn is_half_way(&self) -> bool {
        matches!(self.kind, Kind::Refuse(Reason::HalfWay))
    }

    /// The bucket denied the read, and the node goes on in the clear until its next epoch.
    #[must_use]
    pub fn keeps(&self) -> bool {
        matches!(self.kind, Kind::Keep)
    }

    /// The same of an app that never was encrypted: it is served.
    #[must_use]
    pub fn never_sealed(&self) -> bool {
        matches!(self.kind, Kind::NeverSealed)
    }

    /// This node cannot read how far it saw the app's encryption go.
    #[must_use]
    pub fn seen_unreadable(why: W) -> Self {
        Self {
            kind: Kind::Refuse(Reason::SeenUnreadable(why)),
            denied: None,
            there: None,
        }
    }
}

/// See the module's documentation. `W`: how the reasons are worded.
#[derive(Debug, Clone)]
pub struct Standing<W> {
    node: Node,
    stands: Stands,
    /// The furthest line whose MAC was checked, by this node on this data directory.
    furthest: Option<Current>,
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
    }

    /// Whether an actor may be acquired in lease epoch `epoch` by what is known, or the
    /// bucket is asked first: what a node knew before a lapse does not count.
    #[must_use]
    pub fn is_of(&self, epoch: u64) -> bool {
        !self.asks() || self.epoch == Some(epoch)
    }

    /// What new history is made under now.
    #[must_use]
    pub const fn writes(&self) -> Writes<'_, W> {
        match (self.stands, self.reason()) {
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

    /// What `answer` means, given what is known, for a node in lease epoch `epoch`.
    #[must_use]
    pub fn judge(&self, epoch: u64, answer: Answer<W>) -> Verdict<W> {
        let Answer {
            line,
            floor,
            peers,
            serving,
            there,
        } = answer;
        let denied = matches!(line, Found::Denied(_));
        let denied = denied.then(|| floor.unwrap_or(Marked::Unclear));
        // A line explains the object once its key proves it, not by what it says.
        let explains = match (&line, &self.met) {
            (Found::Line(line, Ok(())), Some(Reason::Met { number, .. })) => {
                line.used > Use::Unused && line.number >= *number
            }
            _ => false,
        };
        let there = there.map(|there| there && !explains);
        let kind = match line {
            Found::Absent => self.absent(floor, &peers),
            // It is behind whatever was seen, as an absent one.
            Found::NoKey => match self.absent(None, &peers) {
                Kind::Fine(..) if self.is_half_way(floor) => Kind::Refuse(Reason::HalfWay),
                kind => kind,
            },
            Found::Denied(why) => self.denies(epoch, floor, why, &peers),
            Found::Broken(why) => Kind::Refuse(Reason::Broken(why)),
            Found::Line(line, key) => {
                let alike = serving.contains(&line);
                self.reads(line, key, floor, peers, alike)
            }
        };
        Verdict {
            kind,
            denied,
            there,
        }
    }

    /// Not encrypted, unless it was: a line never goes away.
    fn absent(&self, floor: Option<Marked>, peers: &[(Current, String)]) -> Kind<W> {
        // Its own first: of the two, it is the one that nobody else wrote.
        if let Some(seen) = self.furthest {
            return Kind::Refuse(went_back(None, seen, &[]));
        }
        if let Some(seen) = furthest(peers) {
            return Kind::Refuse(went_back(None, seen, peers));
        }
        if floor == Some(Marked::Sealed) {
            return Kind::Refuse(Reason::KeysGone);
        }
        Kind::Fine(Stands::Plain, None)
    }

    /// Nothing is said of what is there: never taken for "absent".
    fn denies(
        &self,
        epoch: u64,
        floor: Option<Marked>,
        why: W,
        peers: &[(Current, String)],
    ) -> Kind<W> {
        let sealed = matches!(self.stands, Stands::Sealed(_));
        let says = |line: &Current| line.used > Use::Unused;
        let here = self.furthest.is_some_and(|line| says(&line));
        let nodes = peers.iter().filter(|(line, _)| says(line));
        let mut nodes: Vec<String> = nodes.map(|(_, node)| node.clone()).collect();
        nodes.sort_unstable();
        let saw = here || !nodes.is_empty();
        if floor == Some(Marked::Never) {
            // A line that was read said `sealed`, though this node could not check it:
            // that stands until the next one.
            let of_the_line = self.reason.iter().chain(self.waiting());
            if let Some(said) = of_the_line.into_iter().find(|r| r.is_of_the_line()) {
                return Kind::IfItLasts(said.clone());
            }
            if !saw {
                return Kind::NeverSealed;
            }
        }
        let by = if floor == Some(Marked::Sealed) {
            Told::Floor
        } else if saw {
            Told::Nodes(nodes)
        } else {
            Told::Nobody
        };
        if !sealed {
            // Nothing more goes out in the clear from here.
            if by != Told::Nobody {
                return Kind::Refuse(Reason::Denied { why, by });
            }
            if self.epoch == Some(epoch) {
                return Kind::Keep;
            }
        }
        let by = match sealed {
            // Of what it knows itself: the others may come and go meanwhile.
            true => Told::Nodes(Vec::new()),
            false => Told::Nobody,
        };
        Kind::IfItLasts(Reason::Denied { why, by })
    }

    /// `alike`: a live node serves the app by that very line.
    ///
    /// Checked or not, a line does not go back: whoever lacks its key cannot tell a real one
    /// from another.
    fn reads(
        &self,
        line: Current,
        key: Result<(), KeyFault<W>>,
        floor: Option<Marked>,
        mut peers: Vec<(Current, String)>,
        alike: bool,
    ) -> Kind<W> {
        if let Some(seen) = self.furthest.filter(|seen| line.is_behind(seen)) {
            return Kind::Refuse(went_back(Some(line), seen, &[]));
        }
        peers.retain(|(seen, _)| line.is_behind(seen));
        if let Some(seen) = furthest(&peers) {
            return Kind::Refuse(went_back(Some(line), seen, &peers));
        }
        let sealed = line.used > Use::Unused;
        let stands = if sealed {
            Stands::Sealed(line)
        } else {
            Stands::Plain
        };
        let half_way = !sealed && !alike && self.is_half_way(floor);
        match key {
            Ok(()) | Err(KeyFault::OtherSecrets { .. } | KeyFault::Missing(_)) if half_way => {
                Kind::Refuse(Reason::HalfWay)
            }
            Ok(()) => Kind::Fine(stands, Some(line)),
            Err(KeyFault::Forged(why)) => Kind::Refuse(Reason::Broken(why)),
            // Nothing is sealed under an unused key: the app runs where no key is configured.
            Err(_) if !sealed => Kind::Fine(Stands::Plain, None),
            Err(KeyFault::OtherSecrets { number, under }) => {
                Kind::Refuse(Reason::NoKey { number, under })
            }
            Err(KeyFault::Missing(why)) => match self.stands {
                Stands::Sealed(_) => Kind::IfItLasts(Reason::KeyMissing(why)),
                // It would go on in the clear meanwhile.
                _ => Kind::Refuse(Reason::KeyMissing(why)),
            },
            Err(KeyFault::Broken(why)) => Kind::Refuse(Reason::Broken(why)),
        }
    }

    /// Whether a line that says "not encrypted" is not to be believed: see
    /// [`Reason::HalfWay`]. A node that runs the app in the clear already goes on: it did so
    /// before the floor was marked, or a live node bore the line out.
    fn is_half_way(&self, floor: Option<Marked>) -> bool {
        floor == Some(Marked::Sealed) && self.stands != Stands::Plain
    }

    /// Records `verdict`, of a read that began at `began_ms` in lease epoch `epoch`.
    /// `now_ms`: of the same clock, which is the node's own and only goes forward.
    pub fn settle(&mut self, epoch: u64, began_ms: u64, now_ms: u64, verdict: Verdict<W>) {
        let Verdict {
            kind,
            denied,
            there,
        } = verdict;
        let fresh = self.epoch != Some(epoch);
        let asked = self.asks();
        self.learned = matches!(kind, Kind::Fine(..) | Kind::Refuse(_));
        // It stays while it is there, and if it was met since the bucket was asked.
        if there == Some(false) {
            self.met = None;
        }
        match kind {
            Kind::Keep => {}
            Kind::NeverSealed => {
                self.waiting = None;
                self.stands = Stands::Plain;
                self.reason = None;
            }
            Kind::Fine(stands, checked) => {
                self.waiting = None;
                self.stands = stands;
                self.furthest = checked.or(self.furthest);
                let unserved = matches!(stands, Stands::Sealed(_)) && !self.node.serves;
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

impl<W> Reason<W> {
    /// What a line, or its absence, said is why, and not that nothing could be read, nor
    /// the object that was met: a floor that says nothing does not undo it.
    fn is_of_the_line(&self) -> bool {
        !matches!(
            self,
            Self::Met { .. } | Self::Denied { .. } | Self::SeenUnreadable(_)
        )
    }
}

/// The furthest of `seen`: fields only go up, and a line that is not behind another is as
/// good to name.
fn furthest(seen: &[(Current, String)]) -> Option<Current> {
    let lines = seen.iter().map(|(line, _)| *line);
    lines.reduce(|a, b| if a.is_behind(&b) { b } else { a })
}

fn went_back<W>(line: Option<Current>, seen: Current, peers: &[(Current, String)]) -> Reason<W> {
    let mut by: Vec<String> = peers.iter().map(|(_, node)| node.clone()).collect();
    by.sort_unstable();
    Reason::WentBack { line, seen, by }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const NODE: Node = Node {
        asks: true,
        serves: true,
        stale_ms: 10,
    };

    fn line(number: u64, used: Use) -> Current {
        Current {
            number,
            oldest: 0,
            used,
        }
    }

    fn answer(line: Found<&'static str>) -> Answer<&'static str> {
        Answer {
            line,
            floor: None,
            peers: Vec::new(),
            serving: Vec::new(),
            there: None,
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
                floor: Some(Marked::Unclear),
                peers,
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
        let half = |found, peers| Answer {
            floor: Some(Marked::Sealed),
            peers,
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
        let served = Answer {
            serving: vec![unused],
            ..half(Found::Line(unused, Ok(())), Vec::new())
        };
        told(&mut fresh, served);
        assert_eq!(fresh.writes(), Writes::Plain);
        // A later line that another saw, or that this one kept, is above every word.
        let served = |peers| Answer {
            serving: vec![unused],
            ..half(Found::Line(unused, Ok(())), peers)
        };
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

    /// Found by the simulation. In the middle of an epoch the line may not be read any
    /// more, the floor says nothing, and a live node says that the app is encrypted: the
    /// node went on in the clear until its next epoch.
    #[test]
    fn a_live_node_that_says_encrypted_ends_the_clear_beside_a_denied_read() {
        let mut standing = plain();
        let denied = |peers| Answer {
            floor: Some(Marked::Unclear),
            peers,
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

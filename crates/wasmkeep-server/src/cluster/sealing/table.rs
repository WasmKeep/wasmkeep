//! When a node may write in the clear (ADR 0051, section 9), over every case there is: what
//! the app's floor says, what its line says, what each error of its keys is, what each live
//! node says, and what the node itself went through. The answer that is expected is not that of
//! the code: [`Life::looks`] is written from the sentence in the ADR, in the words of whoever
//! watches the node from outside, and it goes through more than one look.
#![allow(clippy::unwrap_used)]

use wasmkeep_cluster::sealed_state::standing::{
    Answer, Found, KeyFault, Marked, Node, Peers, Since, Standing, Writes, is_renewed,
};
use wasmkeep_cluster::sealed_state::{Current, SealedState, Use};

use super::{Glance, Stand, said_of};
use crate::sealed::DataKey;
use crate::state_keys::{NoAnswer, StateKeyError};

const NODE: Node = Node {
    asks: true,
    serves: true,
    serves_files: true,
    stale_ms: 10,
};

const fn line(number: u64, used: Use) -> Current {
    Current {
        number,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_cluster::sealed_state::Turn {
            links: None,
            since: None,
        },
    }
}
const UNUSED: Current = line(0, Use::Unused);
const USED: Current = line(0, Use::Sealed);

/// How long a look that says nothing leaves things as they are.
const A_WHILE: u64 = NODE.stale_ms;

/// Every error of the app's keys. The match is there so that a new one is missed by the
/// compiler, and not by this test.
pub(super) fn errors() -> Vec<StateKeyError> {
    use StateKeyError as E;
    let denied = || NoAnswer::Denied {
        doing: "read",
        at: "p/".into(),
    };
    let all = vec![
        E::Bucket(denied()),
        E::Bucket(NoAnswer::Failed("no answer".into())),
        E::Unsafe("x".into()),
        E::Corrupt("x".into()),
        E::LaterForm("x".into()),
        E::Tampered("x".into()),
        E::CurrentGone,
        E::Forged,
        E::Backward,
        E::Missing(0),
        E::Unwrapped(0),
        E::OtherSecretsKeys {
            number: 0,
            under: vec!["0123456789abcdef".into()],
        },
        E::Differ(0),
        E::Moved(None),
        E::Uncovered {
            number: 0,
            missing: Vec::new(),
        },
        E::LastNumber("x".into()),
        E::Taken(0),
        E::Retired("x".into()),
        E::RetiredMeanwhile("x".into()),
        E::Stopped {
            why: denied(),
            given_up: Vec::new(),
            deleted: 0,
        },
        E::StillThere("x".into()),
        E::NoSecretsKey,
        E::Busy,
        E::Random,
        E::Cipher,
    ];
    let mut kinds: Vec<_> = all.iter().map(std::mem::discriminant).collect();
    for e in &all {
        match e {
            E::Bucket(_)
            | E::Unsafe(_)
            | E::Corrupt(_)
            | E::LaterForm(_)
            | E::Tampered(_)
            | E::CurrentGone
            | E::Forged
            | E::Backward
            | E::Missing(_)
            | E::Unwrapped(_)
            | E::OtherSecretsKeys { .. }
            | E::Differ(_)
            | E::Moved(_)
            | E::Uncovered { .. }
            | E::LastNumber(_)
            | E::Taken(_)
            | E::Retired(_)
            | E::RetiredMeanwhile(_)
            | E::Stopped { .. }
            | E::StillThere(_)
            | E::NoSecretsKey
            | E::Busy
            | E::Random
            | E::Cipher => {}
        }
    }
    kinds.dedup();
    assert_eq!(kinds.len(), 24, "one of each, and the bucket's two");
    all
}

/// What stands in the bucket where the app's line should be.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum There {
    Nothing,
    /// `none`: a data key is being drawn.
    TheWordNone,
    Unused,
    Used,
    /// `unused`, where the node or a live one saw `sealed`.
    PutBack,
}

/// What the only other live node is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Other {
    None,
    /// It started, and has only what its disk kept.
    Starting,
    /// It serves the app in the clear.
    Serving,
    /// The same words, and its process may be gone: nobody saw it write twice.
    PerhapsGone,
    /// Another process under its id wrote since.
    StartedAgain,
    Refusing,
    Denied,
    /// It knows that the app is encrypted.
    KnowsBetter,
}

const OTHERS: [Other; 8] = [
    Other::None,
    Other::Starting,
    Other::Serving,
    Other::PerhapsGone,
    Other::StartedAgain,
    Other::Refusing,
    Other::Denied,
    Other::KnowsBetter,
];

/// What the node went through before.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Past {
    /// Nothing: a new process on an empty disk.
    None,
    /// A new process, whose disk kept `unused`.
    DiskUnused,
    /// Whose disk kept `sealed`.
    DiskUsed,
    /// It ran the app in the clear, by an unused line that it checked.
    RanChecked,
    /// The same without a secrets key: it checked nothing.
    RanWithoutAKey,
    /// The same of an app that had no line.
    RanWithoutALine,
    /// The same, denied its keys, by a floor that was never marked.
    RanDenied,
    /// It ran so, and then what stood there could not be read.
    RanThenBroken,
    /// It serves the app encrypted.
    Encrypts,
    /// It refuses the app half way.
    HalfWay,
    /// It ran nothing, and may not read the line.
    Denied,
}

const PASTS: [Past; 11] = [
    Past::None,
    Past::DiskUnused,
    Past::DiskUsed,
    Past::RanChecked,
    Past::RanWithoutAKey,
    Past::RanWithoutALine,
    Past::RanDenied,
    Past::RanThenBroken,
    Past::Encrypts,
    Past::HalfWay,
    Past::Denied,
];

type Said = Answer<String>;

fn say(line: Found<String>, floor: Marked, peers: Peers) -> Said {
    Answer {
        line,
        floor,
        peers,
        there: None,
    }
}

fn tell(standing: &mut Standing<String>, epoch: u64, now: u64, mut said: Said) {
    said.peers.since = Since::Asked;
    let verdict = standing.judge(epoch, said);
    standing.settle(epoch, now, now, verdict);
}

impl Past {
    /// Its process, up to lease epoch 1.
    fn standing(self) -> Standing<String> {
        let mut standing = Standing::new(NODE);
        let found = |line, key| Found::Line(line, key);
        let none = Peers::default;
        let w = || "w".to_owned();
        let ran = say(found(UNUSED, Ok(())), Marked::Never, none());
        let told = match self {
            Self::None => return standing,
            Self::DiskUnused => {
                standing.saw_before(Some(UNUSED));
                return standing;
            }
            Self::DiskUsed => {
                standing.saw_before(Some(USED));
                return standing;
            }
            Self::RanChecked => vec![ran],
            Self::RanWithoutAKey => {
                let key = Err(KeyFault::NoSecrets(w()));
                vec![say(found(UNUSED, key), Marked::Never, none())]
            }
            Self::RanWithoutALine => vec![say(Found::Absent, Marked::Never, none())],
            Self::RanDenied => {
                let floor = Marked::Never;
                vec![say(Found::Denied(w()), floor, none())]
            }
            Self::RanThenBroken => {
                vec![ran, say(Found::Broken(w()), Marked::Never, none())]
            }
            Self::Encrypts => vec![say(found(USED, Ok(())), Marked::Never, none())],
            Self::HalfWay => {
                let floor = Marked::Sealed;
                vec![say(found(UNUSED, Ok(())), floor, none())]
            }
            Self::Denied => {
                let floor = Marked::Unclear;
                vec![say(Found::Denied(w()), floor, none())]
            }
        };
        for said in told {
            tell(&mut standing, 1, 0, said);
        }
        standing
    }

    /// Its process wrote the app's history in the clear, and was right to.
    fn ran(self) -> bool {
        matches!(
            self,
            Self::RanChecked
                | Self::RanWithoutAKey
                | Self::RanWithoutALine
                | Self::RanDenied
                | Self::RanThenBroken
        )
    }

    /// It, or its disk, saw the app encrypted.
    fn knows_better(self) -> bool {
        matches!(self, Self::DiskUsed | Self::Encrypts)
    }

    /// It, or its disk, checked a line: so there was one.
    fn saw_a_line(self) -> bool {
        self.knows_better()
            || matches!(
                self,
                Self::DiskUnused | Self::RanChecked | Self::RanThenBroken
            )
    }

    /// The last that it could read was a reason not to serve the app.
    fn was_told_no(self) -> bool {
        matches!(self, Self::RanThenBroken | Self::HalfWay)
    }

    fn life(self) -> Life {
        let runs = self.ran() && self != Self::RanThenBroken;
        Life {
            ran: self.ran(),
            knows_better: self.knows_better(),
            saw_a_line: self.saw_a_line(),
            was_told_no: self.was_told_no(),
            runs_in: runs.then_some(1),
            ran_in: self.ran().then_some(1),
            in_doubt_since: (self == Self::Denied).then_some(0),
        }
    }
}

impl Other {
    /// Its heartbeats as this node reads them: the text, through the real parser.
    fn peers(self) -> Peers {
        let told = |past: Past, keys: Vec<u64>| {
            let text = past.standing().says(keys, Some(1)).line();
            SealedState::parse(&text).unwrap()
        };
        let state = match self {
            Self::None => return Peers::default(),
            Self::Starting => told(Past::DiskUnused, Vec::new()),
            Self::Serving | Self::PerhapsGone | Self::StartedAgain => {
                told(Past::RanChecked, vec![0])
            }
            Self::Refusing => {
                // It checked the line, and refuses the app since.
                told(Past::RanThenBroken, vec![0])
            }
            Self::Denied => {
                let mut standing = Past::RanChecked.standing();
                let floor = Marked::Unclear;
                let said = say(Found::Denied("w".into()), floor, Peers::default());
                tell(&mut standing, 1, 0, said);
                SealedState::parse(&standing.says(vec![0], Some(1)).line()).unwrap()
            }
            Self::KnowsBetter => told(Past::Encrypts, vec![0]),
        };
        let (process, first) = (Some("one"), 1);
        let seen_to_live = match self {
            Self::PerhapsGone => is_renewed(None, (process, first)),
            Self::StartedAgain => is_renewed(Some((Some("before"), first, true)), (process, 2)),
            _ => is_renewed(Some((process, first, false)), (process, 2)),
        };
        Peers::of([("b", &state, seen_to_live)].into_iter())
    }

    /// It, or its disk, checked a line.
    fn saw_a_line(self) -> bool {
        self != Self::None
    }
}

/// One look of a node at the app.
#[derive(Debug, Clone)]
pub(super) struct Look {
    pub(super) floor: Option<Marked>,
    pub(super) there: There,
    /// What reading it, or its key, gave: one of [`errors`].
    pub(super) error: Option<usize>,
    /// It is the line that could not be read, and not its key.
    pub(super) of_the_line: bool,
    /// What the node knows of the others, by the heartbeats that it read last.
    pub(super) others: Vec<Other>,
    /// What they say if it reads them anew.
    pub(super) anew: Anew,
    /// What it reads of them while the bucket's answer is on its way.
    pub(super) meanwhile: Vec<Other>,
    /// And after it settled that, before it writes.
    pub(super) after: Vec<Other>,
    pub(super) epoch: u64,
    pub(super) at: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Anew {
    /// Nothing else.
    Same,
    Others(Vec<Other>),
    /// They cannot be read.
    Fails,
}

/// A node, as somebody sees it who watches it from outside.
#[derive(Debug, Clone)]
struct Life {
    /// Its process wrote in the clear once, and was right to.
    ran: bool,
    /// It, its disk or any node that it heard of, ever, saw the app encrypted.
    knows_better: bool,
    /// One of them saw a line.
    saw_a_line: bool,
    /// The last look that could read something gave a reason not to serve the app.
    was_told_no: bool,
    /// It writes in the clear, since a look of this lease epoch.
    runs_in: Option<u64>,
    /// The last lease epoch in which it did. Nobody encrypts the app behind its back while it
    /// lasts, and before the next one somebody may have.
    ran_in: Option<u64>,
    /// Since when looks have said nothing.
    in_doubt_since: Option<u64>,
}

impl Life {
    fn hears(&mut self, others: &[Other]) {
        self.knows_better |= others.contains(&Other::KnowsBetter);
        self.saw_a_line |= others.iter().any(|other| other.saw_a_line());
    }

    /// Whether the node writes in the clear after `look`. In a new lease epoch it does so only by
    /// what the others say in that epoch, whatever the floor says: a mark may have been taken
    /// back with the line. And from the moment
    /// on at which somebody says that the app is encrypted it does not.
    fn lives(&mut self, look: &Look, errors: &[StateKeyError]) -> bool {
        self.hears(&look.others);
        let before = self.clone();
        let mut clear = self.looks(&look.others, look, errors);
        let new = before.ran_in != Some(look.epoch);
        if clear && new {
            *self = before;
            clear = match &look.anew {
                Anew::Fails => false,
                Anew::Same => self.looks(&look.others, look, errors),
                Anew::Others(others) => {
                    self.hears(others);
                    self.looks(others, look, errors)
                }
            };
        }
        self.hears(&look.meanwhile);
        self.hears(&look.after);
        if self.knows_better {
            self.runs_in = None;
        }
        clear && !self.knows_better
    }

    /// After `look`: whether the node writes in the clear, by the one sentence. It may only
    /// if the floor is not marked; or if the line says "unused" and that is borne out, by a
    /// live node that serves the app by that line, or by its own process, which ran the app in
    /// the clear before.
    ///
    /// And never where somebody saw more than what is there, or where what is there is nothing
    /// that anybody can go by.
    fn looks(&mut self, others: &[Other], look: &Look, errors: &[StateKeyError]) -> bool {
        let marked = look.floor == Some(Marked::Sealed);
        let borne_out = self.ran || others.contains(&Other::Serving);
        let error = look.error.map(|n| &errors[n]);
        let may_not_look = matches!(error, Some(StateKeyError::Bucket(_)));
        let clear = if may_not_look {
            // A floor that says "never" is as good as a look, unless the last look that saw
            // something showed that it was wrong.
            match look.floor {
                None | Some(Marked::Never) => !self.knows_better && !self.was_told_no,
                Some(Marked::Sealed) => false,
                // Nothing is known now. That leaves all as it is, for a while, and no longer
                // than the lease of the last look.
                Some(Marked::Unclear) => {
                    let since = *self.in_doubt_since.get_or_insert(look.at);
                    self.runs_in == Some(look.epoch)
                        && look.at - since < A_WHILE
                        && !self.knows_better
                }
            }
        } else if look.of_the_line || self.knows_better {
            false
        } else {
            match look.there {
                There::Nothing => !self.saw_a_line && !marked,
                There::TheWordNone => !self.saw_a_line && (!marked || self.ran),
                There::Unused | There::PutBack => {
                    error != Some(&StateKeyError::Forged) && (!marked || borne_out)
                }
                There::Used => false,
            }
        };
        if !may_not_look {
            self.was_told_no = !clear && !(look.there == There::Used && error.is_none());
        }
        if !may_not_look || look.floor != Some(Marked::Unclear) {
            self.in_doubt_since = None;
        }
        // What it checked it remembers: a line whose key opened, and that it goes by.
        let checked = error.is_none() && !look.of_the_line;
        let used = look.there == There::Used && checked;
        self.saw_a_line |= used || (look.there == There::Unused && checked && clear);
        self.knows_better |= used;
        self.ran |= clear;
        self.runs_in = clear.then_some(look.epoch);
        self.ran_in = self.runs_in.or(self.ran_in);
        clear
    }
}

impl Look {
    /// What the node has of it, by the steps of `Sealing::ask`, without a bucket. A test holds
    /// the two against each other. `given`: it was let write in the clear in this lease epoch.
    /// `None`: the bucket did not answer.
    pub(super) fn said(&self, errors: &[StateKeyError], given: bool) -> Option<Said> {
        let error = self.error.map(|n| &errors[n]);
        let of = |line| -> Stand {
            let key = error.map_or_else(|| Ok(key()), |e| Err(same(e)));
            (line, key)
        };
        let found = match (self.there, error) {
            (_, Some(e)) if self.of_the_line => Err(same(e)),
            (There::Nothing | There::TheWordNone, _) => Ok(None),
            (There::Unused | There::PutBack, _) => Ok(Some(of(UNUSED))),
            (There::Used, _) => Ok(Some(of(USED))),
        };
        let unused = match &found {
            Ok(line) => line.as_ref().is_none_or(|(line, _)| *line == UNUSED),
            Err(_) => false,
        };
        if unused && !given && self.floor == Some(Marked::Unclear) {
            return None;
        }
        let at_start = match self.floor {
            Some(Marked::Sealed) => Marked::Sealed,
            // One that cannot be read stops the start.
            None | Some(Marked::Never | Marked::Unclear) => Marked::Never,
        };
        let glance = match (&found, at_start) {
            (Ok(None), Marked::Sealed) if self.there == There::TheWordNone => Some(Glance::NoKey),
            (Ok(None), Marked::Sealed) => Some(Glance::Absent),
            _ => None,
        };
        let (line, _) = said_of(found, glance, |_| None).ok()?;
        let floor = match &line {
            Found::Denied(_) => self.floor.unwrap_or(Marked::Never),
            _ => at_start,
        };
        Some(say(line, floor, peers(&self.others)))
    }
}

fn peers(others: &[Other]) -> Peers {
    let mut peers = Peers::default();
    for (n, other) in others.iter().enumerate() {
        let one = other.peers();
        let named = |(line, _)| (line, format!("n{n}"));
        peers.seen.extend(one.seen.into_iter().map(named));
        peers.serving.extend(one.serving);
    }
    peers
}

/// The same error once more: they are no `Clone`.
fn same(e: &StateKeyError) -> StateKeyError {
    errors().into_iter().find(|other| other == e).unwrap()
}

fn key() -> DataKey {
    DataKey::new(0, crate::sealed::DataKeyId::new([7; 16]), &[7; 32])
}

/// A node that lives through these looks, against what the sentence says after each. `None`:
/// as it should. A node that does not write in the clear writes under the line's key, or
/// nothing, and has a reason to give, or looks first.
fn goes_wrong(past: Past, looks: &[Look], errors: &[StateKeyError]) -> Option<String> {
    let (mut standing, mut life) = (past.standing(), past.life());
    for (n, look) in looks.iter().enumerate() {
        // What the others say does not wait for the bucket.
        standing.hears(&peers(&look.others).seen);
        let given = standing.given_in(look.epoch);
        let expected = match look.said(errors, given) {
            None => {
                for others in [&look.others, &look.meanwhile, &look.after] {
                    life.hears(others);
                }
                let runs = life.runs_in == Some(look.epoch) && !life.knows_better;
                life.runs_in = life.runs_in.filter(|_| !life.knows_better);
                standing.hears(&peers(&look.meanwhile).seen);
                runs
            }
            Some(said) => {
                // As `Sealing::read`.
                let mut verdict = Some(standing.judge(look.epoch, said.clone()));
                if verdict.as_ref().is_some_and(|v| v.unheard().is_some()) {
                    let others = match &look.anew {
                        Anew::Same => Some(&look.others),
                        Anew::Others(others) => Some(others),
                        Anew::Fails => None,
                    };
                    verdict = others.map(|others| {
                        let since = Since::Asked;
                        let peers = Peers {
                            since,
                            ..peers(others)
                        };
                        standing.hears(&peers.seen);
                        standing.judge(look.epoch, Answer { peers, ..said })
                    });
                }
                standing.hears(&peers(&look.meanwhile).seen);
                if let Some(verdict) = verdict {
                    standing.settle(look.epoch, look.at, look.at, verdict);
                }
                life.lives(look, errors)
            }
        };
        standing.hears(&peers(&look.after).seen);
        let looks_first = standing.must_look() || !standing.is_of(look.epoch);
        let writes = standing.writes();
        let plain = writes == Writes::Plain && standing.is_of(look.epoch);
        if plain != expected || (writes == Writes::Not(None) && !looks_first) {
            return Some(format!(
                "{past:?}, look {n} of {looks:?}: {writes:?}, not {expected}"
            ));
        }
    }
    None
}

const FLOORS: [Option<Marked>; 4] = [
    None,
    Some(Marked::Never),
    Some(Marked::Sealed),
    Some(Marked::Unclear),
];

/// Each case of one look, with every error there is.
#[test]
fn a_node_writes_in_the_clear_where_the_one_sentence_says_so_and_nowhere_else() {
    let errors = errors();
    let mut theres = Vec::new();
    for there in [
        There::Nothing,
        There::TheWordNone,
        There::Unused,
        There::Used,
        There::PutBack,
    ] {
        theres.push((there, None, false));
        for error in 0..errors.len() {
            theres.push((there, Some(error), true));
            if !matches!(there, There::Nothing | There::TheWordNone) {
                theres.push((there, Some(error), false));
            }
        }
    }
    let (mut cases, mut wrong) = (0, Vec::new());
    for floor in FLOORS {
        for (there, error, of_the_line) in &theres {
            for other in OTHERS {
                for past in PASTS {
                    // `PutBack` is `Unused` where somebody saw more.
                    let more = past.knows_better() || other == Other::KnowsBetter;
                    if (*there == There::PutBack && !more) || (*there == There::Unused && more) {
                        continue;
                    }
                    for epoch in [1, 2] {
                        let look = Look {
                            floor,
                            there: *there,
                            error: *error,
                            of_the_line: *of_the_line,
                            others: vec![other],
                            anew: Anew::Same,
                            meanwhile: Vec::new(),
                            after: Vec::new(),
                            epoch,
                            at: 0,
                        };
                        cases += 1;
                        wrong.extend(goes_wrong(past, &[look], &errors));
                    }
                }
            }
        }
    }
    let first: Vec<_> = wrong.iter().take(8).collect();
    assert!(wrong.is_empty(), "{} of {cases}: {first:#?}", wrong.len());
    assert!(cases > 50_000, "{cases}");
}

/// The looks that sequences are made of, with two other nodes.
fn some_looks(errors: &[StateKeyError]) -> Vec<Look> {
    let nth = |error: StateKeyError| errors.iter().position(|e| *e == error);
    let denied = errors
        .iter()
        .position(|e| matches!(e, StateKeyError::Bucket(NoAnswer::Denied { .. })));
    let no_answer = |e: &StateKeyError| matches!(e, StateKeyError::Bucket(NoAnswer::Failed(_)));
    let no_answer = errors.iter().position(no_answer);
    let theres = [
        (There::Unused, no_answer, true),
        (There::Nothing, None, false),
        (There::TheWordNone, None, false),
        (There::Unused, None, false),
        (There::Unused, nth(StateKeyError::NoSecretsKey), false),
        (There::Unused, denied, true),
        (There::Unused, nth(StateKeyError::CurrentGone), true),
        (There::Used, None, false),
        (There::Used, nth(StateKeyError::Missing(0)), false),
    ];
    let others = [
        vec![],
        vec![Other::Starting],
        vec![Other::Serving],
        vec![Other::KnowsBetter],
        vec![Other::Serving, Other::KnowsBetter],
        vec![Other::Starting, Other::Refusing],
    ];
    let mut looks = Vec::new();
    for floor in [
        Some(Marked::Never),
        Some(Marked::Sealed),
        Some(Marked::Unclear),
    ] {
        for (there, error, of_the_line) in theres {
            for others in &others {
                looks.push(Look {
                    floor,
                    there,
                    error,
                    of_the_line,
                    others: others.clone(),
                    anew: Anew::Same,
                    meanwhile: Vec::new(),
                    after: Vec::new(),
                    epoch: 1,
                    at: 0,
                });
            }
        }
    }
    looks
}

/// The table of two looks, in as many tests: one alone took two minutes on a slow machine.
const PARTS: usize = 6;

macro_rules! parts {
    ($($name:ident $part:literal)*) => {
        const _: () = assert!([$($part),*].len() == PARTS);
        $(
            #[test]
            fn $name() {
                what_was_said_once_counts_at_the_next_look_too($part);
            }
        )*
    };
}
parts! { two_looks_0 0 two_looks_1 1 two_looks_2 2 two_looks_3 3 two_looks_4 4 two_looks_5 5 }

/// Two looks, with two other nodes that may say something else at the second: gone, started
/// again on another disk, or at last found out.
fn what_was_said_once_counts_at_the_next_look_too(part: usize) {
    let errors = errors();
    let looks = some_looks(&errors);
    let (mut cases, mut wrong) = (0, Vec::new());
    for past in PASTS.into_iter().skip(part).step_by(PARTS) {
        for first in &looks {
            for second in &looks {
                let others = [
                    (1, 1, Anew::Same),
                    (1, A_WHILE, Anew::Same),
                    (2, 1, Anew::Same),
                    (2, 1, Anew::Others(vec![Other::KnowsBetter])),
                    (2, 1, Anew::Fails),
                ];
                for (epoch, at, anew) in others {
                    let second = Look {
                        anew,
                        epoch,
                        at,
                        ..second.clone()
                    };
                    cases += 1;
                    wrong.extend(goes_wrong(past, &[first.clone(), second], &errors));
                }
            }
        }
    }
    let first: Vec<_> = wrong.iter().take(8).collect();
    assert!(wrong.is_empty(), "{} of {cases}: {first:#?}", wrong.len());
}

/// Words of another node that come while the bucket's answer is on its way, or after it,
/// before the node writes: they count from the moment on at which they are read.
#[test]
fn what_is_said_counts_when_it_is_heard() {
    let errors = errors();
    let (mut cases, mut wrong) = (0, Vec::new());
    let says = [vec![], vec![Other::Serving], vec![Other::KnowsBetter]];
    for past in PASTS {
        for look in some_looks(&errors) {
            for (meanwhile, after) in says.iter().flat_map(|a| says.iter().map(move |b| (a, b))) {
                for anew in [Anew::Same, Anew::Others(says[2].clone()), Anew::Fails] {
                    for epoch in [1, 2] {
                        let look = Look {
                            anew: anew.clone(),
                            meanwhile: meanwhile.clone(),
                            after: after.clone(),
                            epoch,
                            ..look.clone()
                        };
                        // And it looks once more, with what it knows by then.
                        let again = Look {
                            at: 1,
                            ..look.clone()
                        };
                        cases += 1;
                        wrong.extend(goes_wrong(past, &[look, again], &errors));
                    }
                }
            }
        }
    }
    let first: Vec<_> = wrong.iter().take(8).collect();
    assert!(wrong.is_empty(), "{} of {cases}: {first:#?}", wrong.len());
}

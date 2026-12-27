//! When a node may write in the clear (ADR 0051, section 9), over every case there is: what
//! the app's floor says, what its line says, what each error of its keys is, what each live
//! node says, and what the node itself went through. The answer that is expected is not that of
//! the code: [`Case::is_rightly_in_the_clear`] is written from the sentence in the ADR, in the
//! words of whoever looks at the app from outside.
#![allow(clippy::unwrap_used)]

use wasmkeep_cluster::sealed_state::standing::{
    Answer, Found, KeyFault, Marked, Node, Peers, Standing, Writes, is_renewed,
};
use wasmkeep_cluster::sealed_state::{Current, SealedState, Use};

use super::{Stand, said_of};
use crate::sealed::DataKey;
use crate::state_keys::{NoAnswer, StateKeyError};

const NODE: Node = Node {
    asks: true,
    serves: true,
    stale_ms: 10,
};

const fn line(number: u64, used: Use) -> Current {
    Current {
        number,
        oldest: 0,
        used,
    }
}
const UNUSED: Current = line(0, Use::Unused);
const USED: Current = line(0, Use::Sealed);

/// Every error of the app's keys. The match is there so that a new one is missed by the
/// compiler, and not by this test.
fn errors() -> Vec<StateKeyError> {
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
enum There {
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
enum Other {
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

fn say(line: Found<String>, floor: Option<Marked>, peers: Peers) -> Said {
    Answer {
        line,
        floor,
        peers,
        there: None,
    }
}

fn tell(standing: &mut Standing<String>, epoch: u64, said: Said) {
    let verdict = standing.judge(epoch, said);
    standing.settle(epoch, 0, 0, verdict);
}

impl Past {
    /// Its process, up to lease epoch 1.
    fn standing(self) -> Standing<String> {
        let mut standing = Standing::new(NODE);
        let found = |line, key| Found::Line(line, key);
        let none = Peers::default;
        let w = || "w".to_owned();
        let ran = say(found(UNUSED, Ok(())), None, none());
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
                vec![say(found(UNUSED, key), None, none())]
            }
            Self::RanWithoutALine => vec![say(Found::Absent, None, none())],
            Self::RanDenied => {
                let floor = Some(Marked::Never);
                vec![say(Found::Denied(w()), floor, none())]
            }
            Self::RanThenBroken => {
                vec![ran, say(Found::Broken(w()), None, none())]
            }
            Self::Encrypts => vec![say(found(USED, Ok(())), None, none())],
            Self::HalfWay => {
                let floor = Some(Marked::Sealed);
                vec![say(found(UNUSED, Ok(())), floor, none())]
            }
            Self::Denied => {
                let floor = Some(Marked::Unclear);
                vec![say(Found::Denied(w()), floor, none())]
            }
        };
        for said in told {
            tell(&mut standing, 1, said);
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
    fn refuses_by_what_it_read(self) -> bool {
        matches!(self, Self::RanThenBroken | Self::HalfWay)
    }
}

impl Other {
    /// Its heartbeats as this node reads them: the text, through the real parser.
    fn peers(self) -> Peers {
        let told = |past: Past, keys: Vec<u64>| {
            let text = past.standing().says(keys).line();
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
                let floor = Some(Marked::Unclear);
                let said = say(Found::Denied("w".into()), floor, Peers::default());
                tell(&mut standing, 1, said);
                SealedState::parse(&standing.says(vec![0]).line()).unwrap()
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

#[derive(Debug)]
struct Case {
    floor: Option<Marked>,
    there: There,
    /// What reading it, or its key, gave.
    error: Option<StateKeyError>,
    /// It is the line that could not be read, and not its key.
    of_the_line: bool,
    other: Other,
    past: Past,
    /// The node read before in this lease epoch.
    same_epoch: bool,
}

impl Case {
    /// The sentence: a node may write in the clear only if the floor is not marked; or if the
    /// line says "unused" and that is borne out, by a live node that serves the app by that
    /// line, or by its own process, which ran the app in the clear before.
    ///
    /// And never where somebody saw more than what is there, or where what is there is
    /// nothing that anybody can go by.
    fn is_rightly_in_the_clear(&self) -> bool {
        let somebody_knows_better = self.past.knows_better() || self.other == Other::KnowsBetter;
        let somebody_saw_a_line = self.past.saw_a_line() || self.other.saw_a_line();
        let marked = self.floor == Some(Marked::Sealed);
        let borne_out = self.past.ran() || self.other == Other::Serving;
        if somebody_knows_better {
            return false;
        }
        if let Some(StateKeyError::Bucket(_)) = self.error {
            // It may not look. A floor that says "never" is as good as a look, unless the last
            // look showed something wrong. One that says nothing leaves all as it is, for as
            // long as the lease lasts.
            return match self.floor {
                None | Some(Marked::Never) => !self.past.refuses_by_what_it_read(),
                Some(Marked::Sealed) => false,
                Some(Marked::Unclear) => {
                    self.same_epoch && self.past.ran() && !self.past.refuses_by_what_it_read()
                }
            };
        }
        if self.of_the_line {
            return false;
        }
        match self.there {
            There::Nothing => !somebody_saw_a_line && !marked,
            There::TheWordNone => !somebody_saw_a_line && (!marked || self.past.ran()),
            There::Unused | There::PutBack => {
                let of_another_key = self.error == Some(StateKeyError::Forged);
                !of_another_key && (!marked || borne_out)
            }
            There::Used => false,
        }
    }

    /// What the node has of it: the same steps as `Sealing::ask`, without a bucket.
    /// `None`: the bucket did not answer.
    fn said(&self) -> Option<Said> {
        let of = |line| -> Stand {
            let key = self
                .error
                .as_ref()
                .map_or_else(|| Ok(key()), |e| Err(same(e)));
            (line, key)
        };
        let found = match (self.there, &self.error) {
            (_, Some(e)) if self.of_the_line => Err(same(e)),
            (There::Nothing | There::TheWordNone, _) => Ok(None),
            (There::Unused | There::PutBack, _) => Ok(Some(of(UNUSED))),
            (There::Used, _) => Ok(Some(of(USED))),
        };
        let (mut line, _) = said_of(found, |_| None).ok()?;
        if line == Found::Absent && self.there == There::TheWordNone {
            line = Found::NoKey;
        }
        let floor = match &line {
            // It is read then.
            Found::Denied(_) => Some(self.floor.unwrap_or(Marked::Never)),
            // Otherwise the mark counts that the node read at its start. One that cannot be
            // read stops the start.
            _ => self.floor.filter(|floor| *floor == Marked::Sealed),
        };
        Some(say(line, floor, self.other.peers()))
    }
}

/// The same error once more: they are no `Clone`.
fn same(e: &StateKeyError) -> StateKeyError {
    errors().into_iter().find(|other| other == e).unwrap()
}

fn key() -> DataKey {
    DataKey::new(0, crate::sealed::DataKeyId::new([7; 16]), &[7; 32])
}

/// Each case: whether the node writes in the clear afterwards is what the sentence says. A
/// node that does not writes under the line's key, or nothing, and has a reason to give.
#[test]
fn a_node_writes_in_the_clear_where_the_one_sentence_says_so_and_nowhere_else() {
    let floors = [
        None,
        Some(Marked::Never),
        Some(Marked::Sealed),
        Some(Marked::Unclear),
    ];
    let mut theres = Vec::new();
    for there in [
        There::Nothing,
        There::TheWordNone,
        There::Unused,
        There::Used,
        There::PutBack,
    ] {
        theres.push((there, None, false));
        for error in errors() {
            theres.push((there, Some(same(&error)), true));
            if !matches!(there, There::Nothing | There::TheWordNone) {
                theres.push((there, Some(error), false));
            }
        }
    }
    let (mut cases, mut clear, mut wrong) = (0, 0, Vec::new());
    for floor in floors {
        for (there, error, of_the_line) in &theres {
            for other in OTHERS {
                for past in PASTS {
                    for same_epoch in [false, true] {
                        let case = Case {
                            floor,
                            there: *there,
                            error: error.as_ref().map(same),
                            of_the_line: *of_the_line,
                            other,
                            past,
                            same_epoch,
                        };
                        // `PutBack` is `Unused` where somebody saw more.
                        let more = past.knows_better() || other == Other::KnowsBetter;
                        if (*there == There::PutBack && !more) || (*there == There::Unused && more)
                        {
                            continue;
                        }
                        let mut standing = past.standing();
                        let before = standing.writes() == Writes::Plain;
                        let Some(said) = case.said() else {
                            continue;
                        };
                        tell(&mut standing, if same_epoch { 1 } else { 2 }, said);
                        cases += 1;
                        let writes = standing.writes();
                        let expected = case.is_rightly_in_the_clear();
                        clear += usize::from(expected);
                        if (writes == Writes::Plain) != expected {
                            wrong.push(format!("{case:?}: {writes:?}, before: {before}"));
                        }
                        if !expected && matches!(writes, Writes::Not(None)) {
                            wrong.push(format!("{case:?}: no reason"));
                        }
                    }
                }
            }
        }
    }
    let first: Vec<_> = wrong.iter().take(12).collect();
    assert!(wrong.is_empty(), "{} of {cases}: {first:#?}", wrong.len());
    assert!(cases > 20_000 && clear > 1_000, "{cases}, {clear}");
}

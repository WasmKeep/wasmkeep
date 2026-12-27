//! POST /wasmkeep-steps/v1/run. See wire-vectors.txt.
use super::{After, MAX_BYTES, MAX_DELAY, Move, Next, Signal, Step};
use crate::wire::{Reader, Writer};

pub(super) const RUN: &str = "/wasmkeep-steps/v1/run";
pub(super) const DELETE: &str = "/wasmkeep-steps/v1/delete";
// These are the handler's request limits. A new engine can have different ones.
pub(super) const HEADER: &str = "x-wasmkeep-steps";
pub(super) const MAX_FRAME: usize = 133_120;
const NAME: usize = 128;
const KEY: usize = 128;
const INPUT: usize = 65_536;
const EVENT: usize = 4096;

pub(super) fn limits() -> String {
    format!("1;frame={MAX_FRAME};name={NAME};key={KEY};input={INPUT};event={EVENT}")
}

pub(super) fn marked(headers: &[(String, String)]) -> bool {
    let mut values = headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(HEADER));
    matches!(values.next(), Some((_, v)) if v.split(';').next() == Some("1"))
        && values.next().is_none()
}

pub(super) fn handler_run_id(s: &str) -> bool {
    // Leave room in the key for "-0".
    valid_text(s, KEY - 2)
}

fn valid_text(s: &str, limit: usize) -> bool {
    !s.is_empty() && s.len() <= limit && !s.contains(['\n', '\0'])
}

pub(super) fn name(s: &str) -> bool {
    valid_text(s, 128)
}

pub(super) fn id(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn read_text(r: &mut Reader<'_>, limit: usize) -> Option<String> {
    let s = std::str::from_utf8(r.bytes()?).ok()?;
    valid_text(s, limit).then(|| s.to_owned())
}

pub(super) fn text(r: &mut Reader<'_>) -> Option<String> {
    read_text(r, 128)
}

fn read_data(r: &mut Reader<'_>, limit: usize) -> Option<Vec<u8>> {
    let b = r.bytes()?;
    (b.len() <= limit).then(|| b.to_vec())
}

pub(super) fn data(r: &mut Reader<'_>) -> Option<Vec<u8>> {
    read_data(r, MAX_BYTES)
}

pub(super) fn reason(r: &mut Reader<'_>) -> Option<String> {
    let b = r.bytes()?;
    if b.is_empty() || b.len() > 1024 {
        return None;
    }
    std::str::from_utf8(b).ok().map(str::to_owned)
}

impl Next {
    pub(super) fn write(&self, w: &mut Writer) {
        w.bytes(self.name.as_bytes()).bytes(&self.input);
    }

    pub(super) fn read(r: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            name: text(r)?,
            input: data(r)?,
        })
    }
}

impl Signal {
    pub(super) fn write(&self, w: &mut Writer) {
        match self {
            Self::None => w.u64(0),
            Self::Event(b) => w.u64(1).bytes(b),
            Self::Timeout => w.u64(2),
        };
    }

    pub(super) fn read(r: &mut Reader<'_>, event_limit: usize) -> Option<Self> {
        match r.u64()? {
            0 => Some(Self::None),
            1 => Some(Self::Event(read_data(r, event_limit)?)),
            2 => Some(Self::Timeout),
            _ => None,
        }
    }
}

impl Step {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.bytes(self.definition.as_bytes())
            .u64(self.position)
            .bytes(self.name.as_bytes())
            .bytes(self.key.as_bytes())
            .bytes(&self.input);
        self.signal.write(&mut w);
        w.finish()
    }

    pub(super) fn decode(bytes: &[u8]) -> Option<Self> {
        let mut r = Reader::new(bytes);
        let step = Self {
            definition: read_text(&mut r, NAME)?,
            position: r.u64()?,
            name: read_text(&mut r, NAME)?,
            key: read_text(&mut r, KEY)?,
            input: read_data(&mut r, INPUT)?,
            signal: Signal::read(&mut r, EVENT)?,
        };
        let (run, pos) = step.key.rsplit_once('-')?;
        // Unknown fields could change the effect. Refuse before calling work.
        (r.is_empty() && !run.is_empty() && pos == step.position.to_string()).then_some(step)
    }
}

impl Move {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        match self {
            Self::Next {
                result,
                next,
                after,
            } => {
                let tag = match after {
                    After::Now => "next",
                    After::Sleep(_) => "sleep",
                    After::Wait { .. } => "wait",
                };
                w.bytes(tag.as_bytes()).bytes(result);
                next.write(&mut w);
                match after {
                    After::Now => {}
                    After::Sleep(ms) => {
                        w.u64(*ms);
                    }
                    After::Wait { event, timeout_ms } => {
                        w.bytes(event.as_bytes()).u64(*timeout_ms);
                    }
                }
            }
            Self::Done(b) => {
                w.bytes(b"done").bytes(b);
            }
            Self::Retry { error, exhausted } => {
                w.bytes(b"retry")
                    .bytes(error.as_bytes())
                    .u64(u64::from(exhausted.is_some()));
                if let Some(next) = exhausted {
                    next.write(&mut w);
                }
            }
            Self::Fail(s) => {
                w.bytes(b"fail").bytes(s.as_bytes());
            }
        }
        w.finish()
    }

    pub(super) fn decode(bytes: &[u8]) -> Option<Self> {
        let mut r = Reader::new(bytes);
        let delay = |r: &mut Reader<'_>| r.u64().filter(|n| *n <= MAX_DELAY);
        let answer = match r.bytes()? {
            tag @ (b"next" | b"sleep" | b"wait") => {
                let result = data(&mut r)?;
                let next = Next::read(&mut r)?;
                let after = match tag {
                    b"sleep" => After::Sleep(delay(&mut r)?),
                    b"wait" => After::Wait {
                        event: text(&mut r)?,
                        timeout_ms: delay(&mut r)?,
                    },
                    _ => After::Now,
                };
                Self::Next {
                    result,
                    next,
                    after,
                }
            }
            b"done" => Self::Done(data(&mut r)?),
            b"retry" => Self::Retry {
                error: reason(&mut r)?,
                exhausted: match r.u64()? {
                    0 => None,
                    1 => Some(Next::read(&mut r)?),
                    _ => return None,
                },
            },
            b"fail" => Self::Fail(reason(&mut r)?),
            _ => return None,
        };
        r.is_empty().then_some(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::unhex;

    fn next() -> Next {
        Next {
            name: "loop".into(),
            input: vec![0, 255],
        }
    }

    fn reply(case: &str) -> Move {
        let after = match case {
            "next" => After::Now,
            "sleep-500" => After::Sleep(500),
            "wait-500" => After::Wait {
                event: "ok".into(),
                timeout_ms: 500,
            },
            "done-empty" => return Move::Done(vec![]),
            "done-ff" => return Move::Done(vec![255]),
            "retry-busy" | "retry-busy-loop" => {
                return Move::Retry {
                    error: "busy".into(),
                    exhausted: case.ends_with("-loop").then(next),
                };
            }
            "fail-stop" => return Move::Fail("stop".into()),
            _ => panic!("{case}"),
        };
        Move::Next {
            result: vec![],
            next: next(),
            after,
        }
    }

    #[test]
    fn shared_frames_and_deadlines() {
        for line in include_str!("wire-vectors.txt")
            .lines()
            .filter(|l| !l.starts_with('#'))
        {
            let fields: Vec<_> = line.split('|').collect();
            if let ["deadline", received, deadline, yes] = fields[..] {
                assert_eq!(
                    super::super::in_time(received.parse().unwrap(), deadline.parse().unwrap()),
                    yes == "yes"
                );
                continue;
            }
            let [kind, case, hex] = fields[..] else {
                panic!("{line}")
            };
            if kind == "header" {
                assert_eq!(case, HEADER);
                assert_eq!(hex, limits());
                continue;
            }
            let bytes = unhex(hex).unwrap();
            match kind {
                "request" if case.starts_with("bad-") => {
                    assert!(Step::decode(&bytes).is_none(), "{case}")
                }
                "reply" if case.starts_with("bad-") => {
                    assert!(Move::decode(&bytes).is_none(), "{case}")
                }
                "request" => {
                    let signal = match case {
                        "none" | "later" => Signal::None,
                        "timeout" => Signal::Timeout,
                        "event-empty" => Signal::Event(vec![]),
                        "event-ff" => Signal::Event(vec![255]),
                        _ => panic!("{case}"),
                    };
                    let (position, key) = if case == "later" {
                        (u64::MAX, "shop-42-18446744073709551615")
                    } else {
                        (2, "0123456789abcdef0123456789abcdef-2")
                    };
                    let step = Step {
                        definition: "v1".into(),
                        position,
                        name: next().name,
                        key: key.into(),
                        input: next().input,
                        signal,
                    };
                    assert_eq!(step.encode(), bytes);
                    assert_eq!(Step::decode(&bytes), Some(step));
                    for i in 0..bytes.len() {
                        assert!(Step::decode(&bytes[..i]).is_none());
                    }
                }
                "reply" => {
                    let m = reply(case);
                    assert_eq!(m.encode(), bytes);
                    assert_eq!(Move::decode(&bytes), Some(m));
                    for i in 0..bytes.len() {
                        assert!(Move::decode(&bytes[..i]).is_none());
                    }
                }
                _ => panic!("{line}"),
            }
        }
    }
}

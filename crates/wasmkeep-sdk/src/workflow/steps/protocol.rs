//! POST /wasmkeep-steps/v1/run. See wire-vectors.txt.
use super::{After, MAX_BYTES, MAX_DELAY, MAX_EVENT, MAX_STEPS, Move, Next, Signal, Step};
use crate::wire::{Reader, Writer};

pub(super) const RUN: &str = "/wasmkeep-steps/v1/run";
pub(super) const DELETE: &str = "/wasmkeep-steps/v1/delete";
pub(super) const MAX_FRAME: usize = 2 * MAX_BYTES + 2048;

pub(super) fn name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && !s.contains(['\n', '\0'])
}

pub(super) fn id(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn text(r: &mut Reader<'_>) -> Option<String> {
    let s = std::str::from_utf8(r.bytes()?).ok()?;
    name(s).then(|| s.to_owned())
}

pub(super) fn data(r: &mut Reader<'_>) -> Option<Vec<u8>> {
    let b = r.bytes()?;
    (b.len() <= MAX_BYTES).then(|| b.to_vec())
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

    pub(super) fn read(r: &mut Reader<'_>) -> Option<Self> {
        match r.u64()? {
            0 => Some(Self::None),
            1 => Some(Self::Event(data(r).filter(|b| b.len() <= MAX_EVENT)?)),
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
            definition: text(&mut r)?,
            position: r.u64()?,
            name: text(&mut r)?,
            key: text(&mut r)?,
            input: data(&mut r)?,
            signal: Signal::read(&mut r)?,
        };
        let (run, pos) = step.key.split_once('-')?;
        (r.is_empty() && step.position < MAX_STEPS && id(run) && pos == step.position.to_string())
            .then_some(step)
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
                        "none" => Signal::None,
                        "timeout" => Signal::Timeout,
                        "event-empty" => Signal::Event(vec![]),
                        "event-ff" => Signal::Event(vec![255]),
                        _ => panic!("{case}"),
                    };
                    let step = Step {
                        definition: "v1".into(),
                        position: 2,
                        name: next().name,
                        key: "0123456789abcdef0123456789abcdef-2".into(),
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

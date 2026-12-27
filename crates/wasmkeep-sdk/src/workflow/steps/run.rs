//! One clock reading per transition. No calls, storage or wall clock here.
use super::{
    After, MAX_BYTES, MAX_DELAY, MAX_EVENT, MAX_EVENTS, MAX_STEPS, Move, Next, Signal, Step,
    in_time, protocol,
};
use crate::wire::{Reader, Writer};
use crate::workflow::{State, Status};

const FAILURES: u64 = 12;
// The default event wall is 30 s. actors.call gives up 5 s early.
// Allow 25 s for delivery and another 30 s for the handler to finish.
const MIN_RETENTION_MS: u64 = 60_000;
// The alarm index has 15 decimal digits.
const LAST: u64 = 999_999_999_999_999;

fn later(now: u64, ms: u64) -> u64 {
    now.saturating_add(ms).min(LAST)
}

fn backoff(n: u64) -> u64 {
    (1000 << n.saturating_sub(1).min(9)).min(300_000)
}

#[derive(Debug, PartialEq, Eq)]
struct Event {
    name: String,
    received: u64,
    payload: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
enum Phase {
    Ready(Next, Signal),
    Wait(Next, String),
    Done(Vec<u8>),
    Failed(String),
    Cancelled,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Run {
    pub(super) id: String,
    pub(super) class: String,
    definition: String,
    retention: u64,
    pub(super) position: u64,
    attempts: u64,
    failures: u64,
    pub(super) at: u64,
    phase: Phase,
    events: Vec<Event>,
}

fn valid_class(s: &str) -> bool {
    s.len() <= 64
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Run {
    pub(super) fn start(
        id: String,
        class: String,
        definition: String,
        first: Next,
        retention: u64,
        now: u64,
    ) -> Result<Self, String> {
        if retention < MIN_RETENTION_MS {
            return Err(format!(
                "RETENTION_MS must be at least {MIN_RETENTION_MS} so calls in flight expire before cleanup"
            ));
        }
        if !protocol::id(&id)
            || !valid_class(&class)
            || !protocol::name(&definition)
            || !protocol::name(&first.name)
            || first.input.len() > MAX_BYTES
            || retention > MAX_DELAY
        {
            return Err("invalid workflow start settings".into());
        }
        Ok(Self {
            id,
            class,
            definition,
            retention,
            position: 0,
            attempts: 0,
            failures: 0,
            at: now,
            phase: Phase::Ready(first, Signal::None),
            events: Vec::new(),
        })
    }

    pub(super) fn finished(&self) -> bool {
        !matches!(self.phase, Phase::Ready(..) | Phase::Wait(..))
    }

    pub(super) fn status(&self, now: u64) -> Status {
        let mut s = Status {
            state: State::Running,
            wake_at: None,
            waiting_for: vec![],
            output: None,
            error: None,
            positions: self.position,
        };
        match &self.phase {
            Phase::Ready(..) if self.at <= now => {}
            Phase::Ready(..) | Phase::Wait(..) => {
                s.state = State::Waiting;
                s.wake_at = Some(self.at);
                if let Phase::Wait(_, name) = &self.phase {
                    s.waiting_for.push(name.clone());
                }
            }
            Phase::Done(output) => {
                s.state = State::Completed;
                s.output = Some(output.clone());
            }
            Phase::Failed(reason) => {
                s.state = State::Failed;
                s.error = Some(reason.clone());
            }
            Phase::Cancelled => s.state = State::Cancelled,
        }
        s
    }

    fn end(&mut self, phase: Phase, now: u64) {
        self.phase = phase;
        self.at = later(now, self.retention);
        self.events.clear();
    }

    pub(super) fn cancel(&mut self, now: u64) {
        if !self.finished() {
            self.end(Phase::Cancelled, now);
        }
    }

    // A matching delivery goes straight to the next input, even with a full queue.
    pub(super) fn event(&mut self, name: String, payload: Vec<u8>, now: u64) -> Result<(), u16> {
        if !protocol::name(&name) {
            return Err(400);
        }
        if payload.len() > MAX_EVENT {
            return Err(413);
        }
        if self.finished() {
            return Err(409);
        }
        if let Phase::Wait(next, wanted) = &self.phase
            && name == *wanted
            && in_time(now, self.at)
        {
            self.phase = Phase::Ready(next.clone(), Signal::Event(payload));
            self.at = now;
            return Ok(());
        }
        if self.events.len() == MAX_EVENTS {
            return Err(429);
        }
        self.events.push(Event {
            name,
            received: now,
            payload,
        });
        Ok(())
    }

    // Save the exact work and its watchdog before sending it. A lost attempt
    // changes the delay but never spends the last confirmed failure.
    pub(super) fn begin(&mut self, now: u64) -> Option<Step> {
        if now < self.at {
            return None;
        }
        if let Phase::Wait(next, _) = &self.phase {
            self.phase = Phase::Ready(next.clone(), Signal::Timeout);
        }
        let Phase::Ready(next, signal) = &self.phase else {
            return None;
        };
        self.attempts = self.attempts.saturating_add(1);
        self.at = later(now, backoff(self.attempts));
        Some(Step {
            definition: self.definition.clone(),
            position: self.position,
            name: next.name.clone(),
            key: format!("{}-{}", self.id, self.position),
            input: next.input.clone(),
            signal: signal.clone(),
        })
    }

    // True when this answer settles a position and must go into the history.
    pub(super) fn answer(&mut self, answer: Move, now: u64) -> bool {
        let (next, after) = match answer {
            Move::Retry { error, exhausted } => {
                self.failures += 1;
                if self.failures < FAILURES {
                    self.at = later(now, backoff(self.attempts));
                    return false;
                }
                let Some(next) = exhausted else {
                    self.position += 1;
                    self.end(Phase::Failed(error), now);
                    return true;
                };
                (next, After::Now)
            }
            Move::Next { next, after, .. } => (next, after),
            Move::Done(result) => {
                self.position += 1;
                self.end(Phase::Done(result), now);
                return true;
            }
            Move::Fail(error) => {
                self.position += 1;
                self.end(Phase::Failed(error), now);
                return true;
            }
        };
        self.position += 1;
        if self.position == MAX_STEPS {
            self.end(
                Phase::Failed(format!("workflow limit of {MAX_STEPS} steps reached")),
                now,
            );
            return true;
        }
        self.attempts = 0;
        self.failures = 0;
        self.at = now;
        self.phase = match after {
            After::Now => Phase::Ready(next, Signal::None),
            After::Sleep(ms) => {
                self.at = later(now, ms);
                Phase::Ready(next, Signal::None)
            }
            After::Wait { event, timeout_ms } => {
                let deadline = later(now, timeout_ms);
                let found = self
                    .events
                    .iter()
                    .position(|e| e.name == event && in_time(e.received, deadline));
                if let Some(i) = found {
                    Phase::Ready(next, Signal::Event(self.events.remove(i).payload))
                } else {
                    self.at = deadline;
                    Phase::Wait(next, event)
                }
            }
        };
        true
    }

    // The row has a separate form column. This is the body of form 1.
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.bytes(self.id.as_bytes())
            .bytes(self.class.as_bytes())
            .bytes(self.definition.as_bytes())
            .u64(self.retention)
            .u64(self.position)
            .u64(self.attempts)
            .u64(self.failures)
            .u64(self.at);
        match &self.phase {
            Phase::Ready(next, signal) => {
                w.bytes(b"ready");
                next.write(&mut w);
                signal.write(&mut w);
            }
            Phase::Wait(next, name) => {
                w.bytes(b"wait");
                next.write(&mut w);
                w.bytes(name.as_bytes());
            }
            Phase::Done(b) => {
                w.bytes(b"done").bytes(b);
            }
            Phase::Failed(s) => {
                w.bytes(b"failed").bytes(s.as_bytes());
            }
            Phase::Cancelled => {
                w.bytes(b"cancelled");
            }
        }
        w.u64(self.events.len() as u64);
        for e in &self.events {
            w.bytes(e.name.as_bytes()).u64(e.received).bytes(&e.payload);
        }
        w.finish()
    }

    pub(super) fn decode(b: &[u8]) -> Option<Self> {
        use protocol::{data, reason, text};
        let mut r = Reader::new(b);
        let id = text(&mut r).filter(|s| protocol::id(s))?;
        let class = text(&mut r).filter(|s| valid_class(s))?;
        let definition = text(&mut r)?;
        let retention = r
            .u64()
            .filter(|ms| (MIN_RETENTION_MS..=MAX_DELAY).contains(ms))?;
        let position = r.u64().filter(|n| *n <= MAX_STEPS)?;
        let attempts = r.u64()?;
        let failures = r.u64().filter(|n| *n <= FAILURES && *n <= attempts)?;
        let at = r.u64().filter(|n| *n <= LAST)?;
        let phase = match r.bytes()? {
            b"ready" if position < MAX_STEPS && failures < FAILURES => {
                Phase::Ready(Next::read(&mut r)?, Signal::read(&mut r, MAX_EVENT)?)
            }
            b"wait" if position < MAX_STEPS && attempts == 0 => {
                Phase::Wait(Next::read(&mut r)?, text(&mut r)?)
            }
            b"done" => Phase::Done(data(&mut r)?),
            b"failed" => Phase::Failed(reason(&mut r)?),
            b"cancelled" => Phase::Cancelled,
            _ => return None,
        };
        let mut events = vec![];
        for _ in 0..r.u64().filter(|n| *n <= MAX_EVENTS as u64)? {
            events.push(Event {
                name: text(&mut r)?,
                received: r.u64()?,
                payload: data(&mut r).filter(|b| b.len() <= MAX_EVENT)?,
            });
        }
        r.is_empty().then_some(Self {
            id,
            class,
            definition,
            retention,
            position,
            attempts,
            failures,
            at,
            phase,
            events,
        })
    }
}

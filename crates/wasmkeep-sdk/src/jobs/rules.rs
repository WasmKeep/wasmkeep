//! A decision for one job at a time. No alarms, writes or calls here.
//! Save the returned state before acting on a dispatch. On recovery,
//! replay an unanswered attempt with the same id and attempt number.

use super::{Cron, Zone};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

fn identity(tenant: &str, app: &str, job: &str) -> Sha256 {
    let mut hash = Sha256::new();
    for part in [tenant, app, job] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hash
}

/// Delay in whole seconds. Use the same bytes on all targets.
pub fn spread(tenant: &str, app: &str, job: &str, planned_ms: i64) -> u8 {
    let hash = identity(tenant, app, job)
        .chain_update(planned_ms.to_be_bytes())
        .finalize();
    (u16::from_be_bytes([hash[0], hash[1]]) % 60) as u8
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Schedule {
    pub cron: Cron,
    pub zone: Zone,
    pub attempts: u8,
}

/// The id identifies the work. The revision and attempt fence replies.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Run {
    pub id: [u8; 32],
    pub revision: u64,
    pub scheduled_ms: i64,
    pub attempt: u8,
    pub manual: bool,
}

#[derive(Debug)]
pub enum Event {
    Wake,
    /// The caller knows that the previous scheduler is gone.
    Recover,
    /// None covers a trap, timeout or call failure.
    Reply {
        run: Run,
        status: Option<u16>,
    },
    Pause,
    Resume,
    Manual {
        request: String,
    },
    /// Keep the same revision for an unchanged definition. A new
    /// revision replaces it. None removes it.
    Change {
        revision: u64,
        schedule: Option<Schedule>,
    },
    /// Admission has closed and the old target has drained.
    Drained(Run),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Idle,
    Dispatch(Run),
    Drain(Run),
    Done(Run),
    Failed(Run),
    Refused,
    Duplicate,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct State {
    tenant: String,
    app: String,
    job: String,
    revision: u64,
    schedule: Option<Schedule>,
    paused: bool,
    next: Option<i64>,
    active: Option<Run>,
    retry: Option<i64>,
    // The model remembers every manual request it accepts. In storage,
    // keep completed keys for the retry window and cap bytes per job.
    // Refuse new requests at the cap until keys expire.
    accepted: BTreeSet<String>,
}

impl State {
    pub fn new(
        tenant: &str,
        app: &str,
        job: &str,
        revision: u64,
        schedule: Schedule,
        now: i64,
    ) -> Self {
        Self {
            tenant: tenant.to_owned(),
            app: app.to_owned(),
            job: job.to_owned(),
            revision,
            next: schedule.cron.next(&schedule.zone, now),
            schedule: Some(schedule),
            paused: false,
            active: None,
            retry: None,
            accepted: BTreeSet::new(),
        }
    }

    pub fn active(&self) -> Option<Run> {
        self.active
    }

    /// Regular time, before the spread. A manual start does not move it.
    pub fn next_ms(&self) -> Option<i64> {
        self.next
    }

    fn wake_time(&self, planned: i64) -> i64 {
        planned
            .saturating_add(1000 * i64::from(spread(&self.tenant, &self.app, &self.job, planned)))
    }

    /// Time for a new start or retry. Recovery of an unanswered dispatch
    /// uses Recover, even if the job has since been paused.
    pub fn wake_ms(&self) -> Option<i64> {
        if self.active.is_some() {
            self.retry
        } else {
            self.next.map(|t| self.wake_time(t))
        }
    }

    fn advance(&mut self, now: i64) {
        self.next = self
            .schedule
            .as_ref()
            .filter(|_| !self.paused)
            .and_then(|s| s.cron.next(&s.zone, now));
    }

    fn start(&mut self, scheduled_ms: i64, request: Option<&str>) -> Action {
        let hash = identity(&self.tenant, &self.app, &self.job);
        let hash = match request {
            Some(key) => hash.chain_update(b"manual").chain_update(key.as_bytes()),
            None => hash
                .chain_update(b"scheduled")
                .chain_update(scheduled_ms.to_be_bytes()),
        };
        let run = Run {
            id: hash.finalize().into(),
            revision: self.revision,
            scheduled_ms,
            attempt: 1,
            manual: request.is_some(),
        };
        self.active = Some(run);
        Action::Dispatch(run)
    }

    fn wake(&mut self, now: i64, recovering: bool) -> Action {
        if let Some(run) = self.active {
            if run.revision != self.revision {
                return Action::Drain(run);
            }
            if self.retry.is_some_and(|at| now >= at) || (recovering && self.retry.is_none()) {
                self.retry = None;
                return Action::Dispatch(run);
            }
            return Action::Idle;
        }
        let (Some(schedule), Some(next)) = (&self.schedule, self.next) else {
            return Action::Idle;
        };
        if now < next {
            return Action::Idle;
        }
        // Do not enqueue the intervening dates. If the newest one is
        // still waiting for its spread, wait for that one alone.
        let planned = schedule
            .cron
            .latest(&schedule.zone, next, now)
            .unwrap_or(next);
        self.next = Some(planned);
        if now < self.wake_time(planned) {
            return Action::Idle;
        }
        self.start(planned, None)
    }

    fn reply(&mut self, now: i64, run: Run, status: Option<u16>) -> Action {
        if self.active != Some(run) || self.retry.is_some() || run.revision != self.revision {
            return Action::Idle;
        }
        let success = status.is_some_and(|s| (200..300).contains(&s));
        if !success
            && self
                .schedule
                .as_ref()
                .is_some_and(|job| run.attempt < job.attempts)
        {
            // From attempt ten on, the next delay is already at the cap.
            let delay = if run.attempt >= 10 {
                300_000
            } else {
                1000_i64 << (run.attempt - 1)
            };
            self.retry = Some(now.saturating_add(delay));
            self.active = Some(Run {
                attempt: run.attempt + 1,
                ..run
            });
            return Action::Idle;
        }
        self.active = None;
        self.advance(now.max(run.scheduled_ms));
        if success {
            Action::Done(run)
        } else {
            Action::Failed(run)
        }
    }

    /// Pure transition. A wake cannot start a second run. A revised
    /// definition cannot dispatch until any admitted call has drained.
    pub fn step(mut self, now: i64, event: Event) -> (Self, Action) {
        let action = match event {
            Event::Wake => self.wake(now, false),
            Event::Recover => self.wake(now, true),
            Event::Reply { run, status } => self.reply(now, run, status),
            Event::Manual { request } => {
                if self.accepted.contains(&request) {
                    Action::Duplicate
                } else if self.paused
                    || self.active.is_some()
                    || self.schedule.is_none()
                    || request.is_empty()
                {
                    Action::Refused
                } else {
                    self.accepted.insert(request.clone());
                    self.start(now, Some(&request))
                }
            }
            Event::Pause => {
                self.paused = true;
                self.next = None;
                Action::Idle
            }
            Event::Resume if self.paused => {
                self.paused = false;
                self.advance(now);
                Action::Idle
            }
            Event::Change { revision, schedule } if revision > self.revision => {
                self.revision = revision;
                if self.schedule.is_none() {
                    self.paused = false;
                }
                self.schedule = schedule;
                self.advance(now);
                if self.retry.take().is_some() {
                    self.active = None;
                }
                self.active.map_or(Action::Idle, Action::Drain)
            }
            Event::Drained(run) if self.active == Some(run) && run.revision != self.revision => {
                self.active = None;
                self.advance(now);
                Action::Idle
            }
            _ => Action::Idle,
        };
        (self, action)
    }
}

//! ADR 0067. A position counts commits of this hold, never statements of
//! an open transaction. A capture is a copy, so it can land even inside
//! the next transaction. Only the bucket survives a takeover.
use super::*;
use std::cell::OnceCell;
use std::collections::VecDeque;
use std::rc::Rc;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Mode {
    #[default]
    Ordinary,
    Gated,
    EarlyAnswer,
    NoCallFlush,
    NoFenceFlush,
}

#[derive(Default, Debug)]
struct Orders {
    closing_with_answers: u64,
    closing_with_reads: u64,
    killed_with_answers: u64,
    several_events: u64,
    during_event: u64,
    skipped_fences: u64,
}

thread_local! {
    static MODE: Cell<Mode> = const { Cell::new(Mode::Ordinary) };
    static ORDERS: RefCell<Orders> = RefCell::default();
}

pub(super) fn enabled() -> bool {
    MODE.get() != Mode::Ordinary
}

pub(super) fn run(mode: Mode, test: impl FnOnce()) {
    let old = MODE.replace(mode);
    test();
    MODE.set(old);
}

pub(super) type Reply = Result<(u16, Vec<u8>), String>;
pub(super) type Receipt = Rc<OnceCell<Reply>>;
pub(super) const UNKNOWN: &str = "unknown outcome";

struct HeldAnswer {
    position: u64,
    reply: Reply,
    read: Option<u64>,
    receipt: Receipt,
    // The version check sees only what the caller was told.
    observed: Option<(Vec<u8>, u64, Vec<u8>)>,
    deleted: Option<(Vec<u8>, u64)>,
}

impl HeldAnswer {
    fn tell(self, w: &World, name: &str) {
        if let Some((key, version, value)) = self.observed {
            w.remember(name, &key, version, value, true);
        }
        if let Some((key, version)) = self.deleted {
            let mut deletes = w.deletes.borrow_mut();
            let old = deletes.entry(key).or_default();
            *old = (*old).max(version);
        }
        self.receipt.set(self.reply).unwrap();
    }
}

struct Capture {
    position: u64,
    copy: Snapshot,
    several: bool,
}

#[derive(Default)]
pub(super) struct Gate {
    mode: Mode,
    committed: u64,
    durable: u64,
    held: VecDeque<HeldAnswer>,
    flight: Option<Capture>,
    event: u64,
    first_writer: Option<u64>,
    last_writer: u64,
    fence: bool,
}

impl Gate {
    pub(super) fn new(name: &str) -> Self {
        Self {
            mode: if name == KEEPER {
                Mode::Ordinary
            } else {
                MODE.get()
            },
            ..Self::default()
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.mode != Mode::Ordinary
    }

    pub(super) fn in_flight(&self) -> bool {
        self.flight.is_some()
    }

    pub(super) fn must_flush(&self) -> bool {
        self.committed > self.durable && self.mode != Mode::NoCallFlush
    }

    pub(super) fn begin(&mut self) {
        self.event += 1;
    }

    pub(super) fn commit(&mut self) {
        self.committed += 1;
        self.first_writer.get_or_insert(self.event);
        self.last_writer = self.event;
    }

    pub(super) fn ranges(&mut self, before: &[Range], after: &[Range]) {
        self.fence = after
            .iter()
            .any(|r| r.state == State::Closed && check_state(before, r.lo) == Some(State::Serving));
        if self.fence && !self.held.is_empty() {
            let read = self.held.iter().any(|h| {
                h.read.is_some_and(|p| {
                    check_state(before, p) == Some(State::Serving)
                        && check_state(after, p) == Some(State::Closed)
                })
            });
            ORDERS.with_borrow_mut(|o| {
                o.closing_with_answers += 1;
                o.closing_with_reads += u64::from(read);
            });
        }
    }

    pub(super) fn skip_fence(&mut self) -> bool {
        if std::mem::take(&mut self.fence) && self.mode == Mode::NoFenceFlush {
            ORDERS.with_borrow_mut(|o| o.skipped_fences += 1);
            return true;
        }
        false
    }

    pub(super) fn end_hold(&mut self) {
        if !self.held.is_empty() {
            ORDERS.with_borrow_mut(|o| o.killed_with_answers += 1);
        }
        for answer in self.held.drain(..) {
            assert!(answer.position > self.durable);
            answer.receipt.set(Err(UNKNOWN.into())).unwrap();
        }
        *self = Self {
            mode: self.mode,
            ..Self::default()
        };
    }

    fn capture(&mut self, conn: &Connection) -> Capture {
        assert!(conn.is_autocommit());
        Capture {
            position: self.committed,
            copy: snapshot(conn),
            several: self
                .first_writer
                .take()
                .is_some_and(|first| first != self.last_writer),
        }
    }
}

impl World {
    pub(super) fn gated(&self, name: &str) -> bool {
        self.actors[name].borrow().gate.enabled()
    }

    // A background capture at an event boundary. The two extremes of
    // sweep (never upload / upload every commit) need no extra draw.
    pub(super) fn capture(&self, name: &str) {
        let mut a = self.actors[name].borrow_mut();
        let Actor { gate, conn, .. } = &mut *a;
        if gate.enabled() && gate.flight.is_none() && gate.first_writer.is_some() {
            let f = self.f.borrow();
            if f.on && f.p.upload > 0.0 && f.p.upload < 1.0 {
                gate.flight = Some(gate.capture(conn));
            }
        }
    }

    pub(super) fn background(&self, name: &str) {
        let mut f = self.f.borrow_mut();
        let p = f.p.upload;
        if f.on && f.rng.chance(p) {
            drop(f);
            ORDERS.with_borrow_mut(|o| o.during_event += 1);
            self.land(name);
        }
    }

    fn land(&self, name: &str) {
        let mut a = self.actors[name].borrow_mut();
        let Actor {
            gate,
            bucket,
            uploads,
            ..
        } = &mut *a;
        let cap = gate.flight.take().unwrap();
        if cap.several {
            ORDERS.with_borrow_mut(|o| o.several_events += 1);
        }
        *bucket = cap.copy;
        *uploads += 1;
        gate.durable = cap.position;
        while gate
            .held
            .front()
            .is_some_and(|h| h.position <= gate.durable)
        {
            gate.held.pop_front().unwrap().tell(self, name);
        }
    }

    // A barrier lands an older capture first, then any newer commits.
    pub(super) fn upload(&self, name: &str) {
        if !self.gated(name) {
            let mut a = self.actors[name].borrow_mut();
            a.bucket = snapshot(&a.conn);
            a.uploads += 1;
            return;
        }
        if self.actors[name].borrow().gate.in_flight() {
            self.land(name);
        }
        let mut a = self.actors[name].borrow_mut();
        let Actor { conn, gate, .. } = &mut *a;
        if gate.durable < gate.committed {
            gate.flight = Some(gate.capture(conn));
            drop(a);
            self.land(name);
        }
    }

    pub(super) fn answer(
        &self,
        name: &str,
        reply: Reply,
        key_op: Option<(&[u8], &KeyOp, Option<u64>)>,
    ) -> Receipt {
        let receipt = Receipt::default();
        if !self.gated(name) || reply.as_ref().err().map(String::as_str) == Some(UNKNOWN) {
            if let (Some((key, KeyOp::Put { value, options }, _)), Ok((200, body))) =
                (key_op, &reply)
            {
                self.remember(
                    name,
                    key,
                    Reader::new(body).u64().unwrap(),
                    value.clone(),
                    options.durable,
                );
            }
            receipt.set(reply).unwrap();
            return receipt;
        }
        let observed = match (key_op, &reply) {
            (Some((key, KeyOp::Put { value, .. }, _)), Ok((200, body))) => Some((
                key.to_vec(),
                Reader::new(body).u64().unwrap(),
                value.clone(),
            )),
            (Some((key, KeyOp::Get, _)), Ok((200, body))) => {
                let e = crate::kv::decode_entry(body).unwrap();
                Some((key.to_vec(), e.version, e.value))
            }
            _ => None,
        };
        let mut a = self.actors[name].borrow_mut();
        let g = &mut a.gate;
        let read = match (key_op, &reply) {
            (Some((key, KeyOp::Get, _)), Ok((200 | 404, _))) => Some(directory::point(key)),
            _ => None,
        };
        let deleted = match (key_op, &reply) {
            (Some((key, KeyOp::Delete { .. }, Some(v))), Ok((200, _))) => Some((key.to_vec(), v)),
            _ => None,
        };
        let h = HeldAnswer {
            deleted,
            read,
            position: g.committed,
            receipt: receipt.clone(),
            reply,
            observed,
        };
        if g.committed == g.durable || g.mode == Mode::EarlyAnswer {
            drop(a);
            h.tell(self, name);
        } else {
            g.held.push_back(h);
        }
        receipt
    }

    pub(super) fn wait(&self, name: &str, receipt: Receipt) -> Reply {
        if receipt.get().is_none() {
            self.upload(name);
            self.note_copy(name);
            self.record_upload(name, false);
        }
        Rc::try_unwrap(receipt).unwrap().into_inner().unwrap()
    }

    // Observe the state at dispatch independently of the host barrier.
    // In particular a call that times out may already have told a peer.
    pub(super) fn check_send(&self, name: &str, op: &str) {
        let a = self.actors[name].borrow();
        let g = &a.gate;
        assert_eq!(g.committed, g.durable, "call ahead of bucket: {name} {op}");
    }
}

fn put(value: &[u8]) -> KeyOp {
    KeyOp::Put {
        value: value.to_vec(),
        options: PutOptions {
            durable: true,
            ..PutOptions::default()
        },
    }
}

#[test]
#[should_panic(expected = "holds None, known")]
fn early_answer_loses_an_acknowledged_write() {
    run(Mode::EarlyAnswer, || {
        let w = World::new(small(), 42);
        w.set_up().unwrap();
        let mut c = Clients::new(42);
        c.send(&w, shard(0), c.keys[0].clone(), put(b"lost"));
        w.kill(&shard(0));
        settled(&w, &mut c, "seed 42");
    });
}

#[test]
#[should_panic(expected = "call ahead of bucket")]
fn a_call_without_its_flush_breaks_g1() {
    run(Mode::NoCallFlush, || {
        let mut r = Run::new(43, small());
        split_half(&mut r);
        r.finish("seed 43");
    });
}

// Skipping ONLY P4's flush leaves last(), send_delta() and the host's
// pre-call barrier. Keep the ordinary checks and verify we hit the fault.
#[test]
fn the_fence_without_its_flush_is_covered_by_later_barriers() {
    run(Mode::NoFenceFlush, || {
        let mut r = Run::new(44, small());
        split_half(&mut r);
        r.finish("seed 44");
        assert_eq!(r.w.map().entries.len(), 2);
        ORDERS.with_borrow(|o| assert_eq!(o.skipped_fences, 1));
        // Also try every source kill point with background uploads off.
        sweep("split", "kv/m.0", 0.0);
    });
}

pub(super) fn coverage() {
    if MODE.get() == Mode::Gated {
        ORDERS.with_borrow(|o| {
            eprintln!("gated schedules: {o:?}");
            assert!(o.closing_with_answers > 0);
            assert!(o.closing_with_reads > 0);
            assert!(o.killed_with_answers > 0);
            assert!(o.several_events > 0);
            assert!(o.during_event > 0);
        });
    }
}

#[test]
fn only_the_covered_prefix_is_told_when_the_hold_is_lost() {
    run(Mode::Gated, || {
        let r = two(45);
        let w = &r.w;
        let s = shard(0);
        let key =
            r.c.keys
                .iter()
                .find(|k| directory::point(k) < HALF)
                .unwrap();
        let moved =
            r.c.keys
                .iter()
                .find(|k| directory::point(k) >= HALF)
                .unwrap();

        let first = w.issue(&s, key, put(b"first"));
        let read = w.issue(&s, key, KeyOp::Get);
        let refusal = w.issue(&s, moved, KeyOp::Get);
        assert!(first.get().is_none() && read.get().is_none() && refusal.get().is_none());
        // Start an upload, then commit again before it lands.
        w.faults(true);
        w.f.borrow_mut().p.upload = 0.5;
        w.capture(&s);
        w.faults(false);
        let second = w.issue(&s, key, put(b"second"));
        let later = w.issue(&s, key, KeyOp::Get);
        let again = w.issue(&s, moved, KeyOp::Get);
        w.land(&s);
        let entry = |r: &Receipt| {
            let (status, body) = r.get().unwrap().as_ref().unwrap();
            assert_eq!(*status, 200);
            crate::kv::decode_entry(body).unwrap()
        };
        assert_eq!(first.get().unwrap().as_ref().unwrap().0, 200);
        assert_eq!(entry(&read).value, b"first");
        let (status, body) = refusal.get().unwrap().as_ref().unwrap();
        assert!(parse_refusal(*status, body).is_some());
        assert!(second.get().is_none() && later.get().is_none() && again.get().is_none());

        // Losing the hold has the same takeover as a kill. Lose an
        // in-flight copy too. No upload in a new hold can free these.
        w.faults(true);
        w.capture(&s);
        w.faults(false);
        assert!(w.actors[&s].borrow().gate.in_flight());
        w.kill(&s);
        for receipt in [&second, &later, &again] {
            assert_eq!(receipt.get(), Some(&Err(UNKNOWN.into())));
        }
        let restored = w.client(&s, key, KeyOp::Get).unwrap();
        assert_eq!(crate::kv::decode_entry(&restored.1).unwrap(), entry(&read));
        let third = w.issue(&s, key, put(b"third"));
        let latest = w.issue(&s, key, KeyOp::Get);
        w.ctx(&s, false).flush().unwrap();
        assert_eq!(third.get().unwrap().as_ref().unwrap().0, 200);
        assert_eq!(entry(&latest).value, b"third");
        assert_eq!(second.get(), Some(&Err(UNKNOWN.into())));
    });
}

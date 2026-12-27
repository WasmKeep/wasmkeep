use super::*;
use crate::schema::{Pattern, Sql, tests::Db};
use crate::workflow::{State, decode_status};
use crate::{Value, params};
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};

const ID: &str = "0102030405060708090a0b0c0d0e0f10";
const NEW: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn response((status, body): (u16, Vec<u8>)) -> actors::Response {
    actors::Response {
        status,
        headers: vec![],
        body,
    }
}

fn marked(answer: (u16, Vec<u8>)) -> actors::Response {
    let mut reply = response(answer);
    reply.headers = vec![(protocol::HEADER.into(), protocol::limits())];
    reply
}

fn next(name: &str, input: &[u8]) -> Next {
    Next {
        name: name.into(),
        input: input.to_vec(),
    }
}

fn new(id: &str, input: Vec<u8>, now: u64) -> Result<Run, String> {
    Run::start(
        id.into(),
        "handlers".into(),
        "v1".into(),
        Next {
            name: "first".into(),
            input,
        },
        60_000,
        now,
    )
}

fn fresh() -> Run {
    new(ID, vec![], 100).unwrap()
}

fn retry(exhausted: Option<Next>) -> Move {
    Move::Retry {
        error: "busy".into(),
        exhausted,
    }
}

fn wait() -> Move {
    Move::Next {
        result: vec![],
        next: next("loop", b"input"),
        after: After::Wait {
            event: "ok".into(),
            timeout_ms: 100,
        },
    }
}

fn saved(run: &Run) -> Run {
    let read = Run::decode(&run.encode()).unwrap();
    assert_eq!(run, &read);
    read
}

#[test]
fn form_one_keeps_the_wait_and_the_unmatched_event() {
    // An existing row must still open if the writer and reader change together.
    let body = wire::unhex(concat!(
        "000000203031303230333034303530363037303830393061306230633064306530663130",
        "0000000868616e646c657273000000027631",
        "000000000000ea6000000000000000010000000000000000000000000000000000000000000000c8",
        "0000000477616974000000046c6f6f7000000005696e707574000000026f6b",
        "0000000000000001000000056f74686572000000000000006400000001ff",
    ))
    .unwrap();
    let mut run = fresh();
    run.event("other".into(), vec![255], 100).unwrap();
    run.begin(100).unwrap();
    run.answer(wait(), 100);
    assert_eq!(run.encode(), body);
    assert_eq!(Run::decode(&body), Some(run));
}

#[test]
fn early_events_are_fifo_and_one_wait_takes_one() {
    let mut run = fresh();
    for (name, value) in [("unrelated", 0), ("ok", 1), ("ok", 2)] {
        run.event(name.into(), vec![value], 100).unwrap();
    }
    run.begin(110).unwrap();
    for n in 1..=3 {
        run.answer(wait(), 110 + (u64::from(n) - 1) * 390);
        run = saved(&run);
        let step = run.begin(110 + u64::from(n) * 390).unwrap();
        assert_eq!(step.name, "loop");
        assert_eq!(step.key, format!("{ID}-{n}"));
        assert_eq!(step.input, b"input");
        assert_eq!(
            step.signal,
            if n == 3 {
                Signal::Timeout
            } else {
                Signal::Event(vec![n])
            }
        );
    }
}

#[test]
fn an_event_exactly_due_belongs_to_the_next_wait_in_either_mailbox_order() {
    for event_first in [false, true] {
        let mut run = fresh();
        run.begin(100).unwrap();
        run.answer(wait(), 100);
        assert_eq!(run.status(199).waiting_for, ["ok"]);
        if event_first {
            run.event("ok".into(), vec![], 200).unwrap();
        }
        let expired = run.begin(200).unwrap();
        assert_eq!(expired.signal, Signal::Timeout);
        run.answer(wait(), 200);
        if !event_first {
            run.event("ok".into(), vec![], 200).unwrap();
        }
        run = saved(&run);
        let event = run.begin(200).unwrap();
        assert_eq!(event.signal, Signal::Event(vec![]));
        run.answer(retry(None), 201);
        run = saved(&run);
        assert_eq!(run.begin(run.at).unwrap(), event);
        run.answer(wait(), 1201);
        assert_eq!(run.begin(1301).unwrap().signal, Signal::Timeout);
    }
}

#[test]
fn missing_until_the_last_try_and_an_interrupted_attempt() {
    let mut run = fresh();
    let original = run.begin(100).unwrap();
    // The first attempt never got as far as the handler.
    for seconds in [2, 4, 8, 16, 32, 64, 128, 256, 300, 300, 300] {
        let now = run.at;
        assert_eq!(run.begin(now).unwrap(), original);
        assert!(!run.answer(outcome(Ok(response((404, vec![])))), now));
        assert_eq!(run.at, now + seconds * 1000);
        run.event("news".into(), vec![], now).unwrap();
        assert!(run.begin(run.at - 1).is_none());
        run = saved(&run);
    }
    for (last, state) in [
        (outcome(Ok(response((404, vec![])))), State::Failed),
        (Move::Done(vec![]), State::Completed),
        (retry(Some(next("undo", b"why"))), State::Running),
    ] {
        let mut r = saved(&run);
        let now = r.at;
        assert_eq!(r.begin(now).unwrap(), original);
        assert!(r.answer(last, now));
        assert_eq!(saved(&r).status(now).state, state);
        if state == State::Running {
            let undo = r.begin(now).unwrap();
            assert_eq!((&*undo.name, undo.position), ("undo", 1));
            assert_eq!(undo.input, b"why");
        }
    }
}

#[test]
fn frame_queue_and_run_limits_have_explicit_outcomes() {
    for size in [MAX_BYTES, MAX_BYTES + 1] {
        assert_eq!(new(ID, vec![0; size], 0).is_ok(), size == MAX_BYTES);
        for answer in [
            Move::Done(vec![0; size]),
            Move::Next {
                result: vec![0; size],
                next: next("ok", b""),
                after: After::Now,
            },
            Move::Next {
                result: vec![],
                next: next("ok", &vec![0; size]),
                after: After::Now,
            },
        ] {
            let decoded = outcome(Ok(marked((200, answer.encode()))));
            if size == MAX_BYTES {
                assert_eq!(decoded, answer);
            } else {
                assert!(matches!(decoded, Move::Fail(_)));
            }
        }
    }
    assert!(matches!(
        outcome(Ok(marked((200, b"broken".to_vec())))),
        Move::Fail(_)
    ));
    let mut run = fresh();
    assert_eq!(run.event("x".into(), vec![0; MAX_EVENT + 1], 100), Err(413));
    for _ in 0..MAX_EVENTS {
        run.event("x".into(), vec![0; MAX_EVENT], 100).unwrap();
    }
    assert_eq!(run.event("x".into(), vec![], 100), Err(429));
    run = saved(&run);
    run.begin(100).unwrap();
    run.answer(wait(), 100);
    run.event("ok".into(), vec![], 101).unwrap();
    assert_eq!(run.at, 101);
    for pos in 1..MAX_STEPS {
        assert_eq!(run.begin(101).unwrap().position, pos);
        run.answer(
            Move::Next {
                result: vec![],
                next: next("again", b""),
                after: After::Now,
            },
            101,
        );
    }
    assert!(run.begin(101).is_none());
    let status = saved(&run).status(101);
    assert_eq!(status.positions, MAX_STEPS);
    assert!(status.error.unwrap().contains("1024"));
    assert_eq!(run.event("ok".into(), vec![], 102), Err(409));
}

// Use the SDK's SQLite adapter. The alarm is a row in this very database.
// The two actors share a crash schedule but never a transaction.
#[derive(Default)]
struct Schedule {
    boundary: Cell<usize>,
    die: usize,
    saves: RefCell<Vec<String>>,
}

#[derive(Debug)]
struct Death;

impl Schedule {
    fn point(&self) {
        self.boundary.set(self.boundary.get() + 1);
        if self.die == self.boundary.get() {
            std::panic::panic_any(Death);
        }
    }
}

struct Disk<'a> {
    db: Db,
    pattern: &'static Pattern,
    schedule: &'a Schedule,
}

impl<'a> Disk<'a> {
    fn open(schedule: &'a Schedule, pattern: &'static Pattern) -> Self {
        let mut db = Db::new();
        store::init(&mut db, pattern).unwrap();
        db.exec(
            "CREATE TABLE alarm (id INTEGER PRIMARY KEY, at INTEGER)",
            &[],
        )
        .unwrap();
        db.exec("CREATE TABLE effects (key TEXT PRIMARY KEY)", &[])
            .unwrap();
        Self {
            db,
            pattern,
            schedule,
        }
    }

    fn run(&mut self) -> Option<Run> {
        let run = store::load(self).unwrap();
        let alarm = self.query("SELECT at FROM alarm", &[]).unwrap();
        assert_eq!(
            alarm.first().and_then(|r| r[0].as_i64()),
            run.as_ref().map(|r| r.at as i64)
        );
        let results = self
            .query("SELECT pos FROM wasmkeep_steps_result ORDER BY pos", &[])
            .unwrap();
        assert_eq!(results.len() as u64, run.as_ref().map_or(0, |r| r.position));
        for (i, row) in results.iter().enumerate() {
            assert_eq!(row[0].as_i64(), Some(i as i64));
        }
        run
    }
}

impl Sql for Disk<'_> {
    fn exec(&mut self, sql: &str, args: &[Value]) -> Result<(), String> {
        self.db.exec(sql, args)
    }
    fn query(&mut self, sql: &str, args: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        self.db.query(sql, args)
    }
}

impl Durable for Disk<'_> {
    fn alarm(&mut self, at: u64) -> Result<(), String> {
        self.exec(
            "INSERT OR REPLACE INTO alarm VALUES (1, ?)",
            &params![at as i64],
        )
    }
    fn commit(&mut self) -> Result<(), String> {
        self.schedule.point();
        self.exec("COMMIT", &[])?;
        let line = if self.pattern.name == ENGINE.name {
            let run = self.run().unwrap();
            format!("engine {} {}", run.position, run.at)
        } else {
            let rows = self.query("SELECT count(*) FROM wasmkeep_step_reply", &[])?;
            format!("handler {}", rows[0][0].as_i64().unwrap())
        };
        self.schedule.saves.borrow_mut().push(line);
        self.schedule.point();
        Ok(())
    }
    fn delete(&mut self) -> Result<(), String> {
        self.schedule.point();
        let role = if self.pattern.name == ENGINE.name {
            "engine"
        } else {
            "handler"
        };
        self.schedule
            .saves
            .borrow_mut()
            .push(format!("delete {role}"));
        *self = Disk::open(self.schedule, self.pattern);
        self.schedule.point();
        Ok(())
    }
}

#[test]
fn future_forms_and_bad_rows_are_refused_without_writing() {
    let schedule = Schedule::default();
    let mut engine = Disk::open(&schedule, &ENGINE);
    store::save(&mut engine, &fresh(), None).unwrap();
    engine
        .exec("UPDATE wasmkeep_steps SET form=2, body=x'ff'", &[])
        .unwrap();
    for cmd in [
        Command::Status,
        Command::Start(vec![]),
        Command::Cancel,
        Command::Event("ok".into(), vec![]),
    ] {
        let e = apply(&mut engine, cmd, 100, |_, _| unreachable!()).unwrap_err();
        assert!(e.contains("form") && e.contains('2'), "{e}");
    }
    assert!(wake(&mut engine, || 100, |_, _, _| unreachable!()).is_err());
    engine
        .exec("UPDATE wasmkeep_steps SET form=1", &[])
        .unwrap();
    assert!(store::load(&mut engine).unwrap_err().contains("invalid"));
    for p in [&ENGINE, &HANDLER] {
        let mut db = Disk::open(&schedule, p);
        db.exec("UPDATE wasmkeep_schema SET version = 2", &[])
            .unwrap();
        assert!(store::init(&mut db, p).unwrap_err().contains("form 2"));
    }
    let raw = fresh().encode();
    for i in 0..raw.len() {
        assert!(Run::decode(&raw[..i]).is_none());
    }
    assert!(Run::decode(&[raw.as_slice(), &[1]].concat()).is_none());
    assert_eq!(schedule.boundary.get(), 2);
}

#[test]
fn handler_repeats_the_exact_reply_or_refuses_changed_work() {
    let schedule = Schedule::default();
    let mut handler = Disk::open(&schedule, &HANDLER);
    let mut step = fresh().begin(100).unwrap();
    let body = step.encode();
    for (answer, status) in [
        (None, 404),
        (Some(retry(None)), 200),
        (Some(Move::Done(vec![0; MAX_BYTES + 1])), 422),
        (Some(wait()), 200),
    ] {
        let result = store::handle(&mut handler, &body, |db, s| {
            db.exec("INSERT INTO effects VALUES (?)", &params![s.key.as_str()])?;
            Ok(answer)
        })
        .unwrap();
        assert_eq!(result.0, status);
    }
    assert_eq!(
        store::handle(&mut handler, &body, |_, _| unreachable!()).unwrap(),
        (200, wait().encode())
    );
    step.input.push(1);
    assert_eq!(
        store::handle(&mut handler, &step.encode(), |_, _| unreachable!())
            .unwrap()
            .0,
        409
    );
    handler
        .exec("UPDATE wasmkeep_step_reply SET form=2", &[])
        .unwrap();
    assert_eq!(
        store::handle(&mut handler, &body, |_, _| unreachable!()).unwrap_err(),
        "unknown workflow row form"
    );
    assert_eq!(
        store::forget(&mut handler, ID.as_bytes()).unwrap_err(),
        "unknown workflow row form"
    );
    assert_eq!(schedule.boundary.get(), 2);
}

// Try a single death at each side of every commit, including the handler
// log and both deletes. Reopen only what was saved. The provider stays up.
fn story(die: usize, cancel: bool) -> Vec<String> {
    let schedule = Schedule {
        die,
        ..Default::default()
    };
    let mut engine = Disk::open(&schedule, &ENGINE);
    let mut handler = Disk::open(&schedule, &HANDLER);
    let mut effects = BTreeSet::new();
    let mut charges = Vec::new();
    let mut delivered: Vec<(Step, Move)> = Vec::new();
    let mut died = false;
    let mut started = false;
    let mut sent = false;
    let mut ended = false;
    let mut now = 100;
    for _ in 0..30 {
        let current = engine.run();
        if ended && current.is_none() {
            break;
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            if !started {
                let (_, status) = apply(
                    &mut engine,
                    Command::Start(b"order".to_vec()),
                    now,
                    |input, now| new(ID, input, now),
                )
                .unwrap();
                assert_eq!(decode_status(&status).unwrap().state, State::Running);
                started = true;
                return;
            }
            let run = current.unwrap();
            if run.finished() && !ended {
                let (code, body) = apply(
                    &mut engine,
                    Command::Start(vec![9]),
                    now,
                    |_, _| unreachable!(),
                )
                .unwrap();
                assert_eq!(code, 200);
                let status = decode_status(&body).unwrap();
                assert_eq!(status, run.status(now));
                if cancel {
                    assert_eq!(status.state, State::Cancelled);
                    assert_eq!(status.positions, 1);
                    assert!(charges.is_empty());
                } else {
                    assert_eq!(status.output, Some(b"sent".to_vec()));
                    assert_eq!(status.positions, 4);
                    assert!(charges.len() >= 2);
                    assert!(charges.iter().all(|k| *k == format!("{ID}-2")));
                    assert_eq!(effects.len(), 1);
                }
                let rows = engine
                    .query(
                        "SELECT name, reply FROM wasmkeep_steps_result ORDER BY pos",
                        &[],
                    )
                    .unwrap();
                let local = handler.query("SELECT key FROM effects", &[]).unwrap();
                assert_eq!(local.len(), rows.len());
                for (i, row) in rows.iter().enumerate() {
                    assert_eq!(row[0].as_str(), Some(["first", "listen", "pay", "ship"][i]));
                    let reply = Move::decode(row[1].as_bytes().unwrap()).unwrap();
                    assert_eq!(reply, delivered[i].1);
                }
                assert_eq!(run.at, now + 60_000);
                ended = true;
                return;
            }
            if cancel && !run.finished() && run.position == 1 {
                apply(&mut engine, Command::Cancel, now, |_, _| unreachable!()).unwrap();
                return;
            }
            if !sent && run.position == 2 && !run.finished() {
                let event = Command::Event("ok".into(), b"yes".to_vec());
                assert_eq!(
                    apply(&mut engine, event, now, |_, _| unreachable!())
                        .unwrap()
                        .0,
                    200
                );
                sent = true;
                return;
            }
            if !ended && run.position == 1 && die == 0 {
                assert_eq!(run.at, 150);
            }
            now = run.at;
            wake(
                &mut engine,
                || now,
                |class, path, body| {
                    assert_eq!(class, "handlers");
                    if path == protocol::DELETE {
                        assert!(ended);
                        return store::forget(&mut handler, &body).map(marked);
                    }
                    assert_eq!(path, protocol::RUN);
                    let work = Step::decode(&body).unwrap();
                    assert_eq!(work.definition, "v1");
                    assert_eq!(work.position, run.position);
                    let i = work.position as usize;
                    assert_eq!(work.name, ["first", "listen", "pay", "ship"][i]);
                    assert_eq!(work.key, format!("{ID}-{i}"));
                    if i < delivered.len() {
                        assert_eq!(work, delivered[i].0);
                    }
                    assert!(i <= delivered.len());
                    store::handle(&mut handler, &body, |db, step| {
                        db.exec(
                            "INSERT INTO effects VALUES (?)",
                            &params![step.key.as_str()],
                        )?;
                        let m = match i {
                            0 => {
                                assert_eq!(step.input, b"order");
                                Move::Next {
                                    result: b"booked".to_vec(),
                                    next: next("listen", b"ticket"),
                                    after: After::Sleep(50),
                                }
                            }
                            1 => {
                                assert_eq!(step.input, b"ticket");
                                Move::Next {
                                    result: vec![],
                                    next: next("pay", b"charge"),
                                    after: After::Wait {
                                        event: "ok".into(),
                                        timeout_ms: 5000,
                                    },
                                }
                            }
                            2 => {
                                assert_eq!(step.signal, Signal::Event(b"yes".to_vec()));
                                assert_eq!(step.input, b"charge");
                                charges.push(step.key.clone());
                                if effects.insert(step.key.clone()) {
                                    // The provider applied it but its reply never arrived.
                                    return Ok(Some(retry(None)));
                                }
                                Move::Next {
                                    result: b"paid".to_vec(),
                                    next: next("ship", b"parcel"),
                                    after: After::Now,
                                }
                            }
                            3 => {
                                assert_eq!(step.input, b"parcel");
                                Move::Done(b"sent".to_vec())
                            }
                            _ => unreachable!(),
                        };
                        if i == delivered.len() {
                            delivered.push((step.clone(), m.clone()));
                        }
                        Ok(Some(m))
                    })
                    .map(marked)
                },
            )
            .unwrap();
        }));
        if let Err(cause) = result {
            if !cause.is::<Death>() {
                std::panic::resume_unwind(cause);
            }
            assert!(!died);
            died = true;
            let _ = engine.exec("ROLLBACK", &[]);
            let _ = handler.exec("ROLLBACK", &[]);
        }
    }
    assert!(ended && engine.run().is_none());
    assert!(
        handler
            .query("SELECT * FROM effects", &[])
            .unwrap()
            .is_empty()
    );
    assert_eq!(died, die > 0);
    let trace = schedule.saves.take();
    let (_, _) = apply(&mut engine, Command::Start(vec![]), now, |input, now| {
        new(NEW, input, now)
    })
    .unwrap();
    assert_eq!(
        engine.run().unwrap().begin(now).unwrap().key,
        format!("{NEW}-0")
    );
    trace
}

#[test]
fn restart_before_and_after_each_save() {
    let scenarios = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../sim/workflow.txt"
    ))
    .unwrap();
    for (title, cancel) in [("[complete]", false), ("[cancel]", true)] {
        let expected = scenarios.split_once(title).unwrap().1.trim_start();
        let saves: Vec<_> = expected
            .lines()
            .take_while(|line| !line.is_empty())
            .collect();
        assert_eq!(story(0, cancel), saves);
        for die in 1..=2 * saves.len() {
            let trace = story(die, cancel);
            assert_eq!(trace[..die / 2], saves[..die / 2]);
        }
    }
}

#[test]
fn a_cancel_that_arrives_during_a_call_runs_after_its_save() {
    for answer in [wait(), Move::Done(vec![])] {
        let schedule = Schedule::default();
        let mut engine = Disk::open(&schedule, &ENGINE);
        store::save(&mut engine, &fresh(), None).unwrap();
        let mut mailbox = None;
        let clock = Cell::new(100);
        wake(
            &mut engine,
            || clock.get(),
            |_, _, _| {
                clock.set(101);
                mailbox = Some(Command::Cancel);
                clock.set(102);
                Ok(marked((200, answer.encode())))
            },
        )
        .unwrap();
        let before = engine.run().unwrap();
        assert_eq!(before.position, 1);
        let (_, answer) = apply(&mut engine, mailbox.unwrap(), 103, |_, _| unreachable!()).unwrap();
        let status = decode_status(&answer).unwrap();
        let cancelled = engine.run().unwrap();
        if before.finished() {
            assert_eq!(status.state, State::Completed);
            assert_eq!(before, cancelled);
        } else {
            assert_eq!(status.state, State::Cancelled);
            assert_eq!(cancelled.at, 60_103);
        }
        // An old delivery cannot start more work or delete it early.
        wake(&mut engine, || 202, |_, _, _| unreachable!()).unwrap();
        assert_eq!(engine.run().unwrap(), cancelled);
    }
}

#[test]
fn a_lost_handler_answer_is_recovered_from_its_log() {
    let schedule = Schedule::default();
    let mut engine = Disk::open(&schedule, &ENGINE);
    let mut handler = Disk::open(&schedule, &HANDLER);
    store::save(&mut engine, &fresh(), None).unwrap();
    let mut requests = vec![];
    for now in [100, 1100] {
        wake(
            &mut engine,
            || now,
            |_, _, body| {
                requests.push(body.clone());
                let reply = store::handle(&mut handler, &body, |_, _| {
                    assert_eq!(now, 100);
                    Ok(Some(Move::Done(vec![])))
                })?;
                if now == 100 {
                    return Err("answer lost".into());
                }
                Ok(marked(reply))
            },
        )
        .unwrap();
    }
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(engine.run().unwrap().status(1100).output, Some(vec![]));
    // A delayed delete for another run leaves this reply alone.
    store::forget(&mut handler, NEW.as_bytes()).unwrap();
    assert_eq!(
        store::handle(&mut handler, &requests[0], |_, _| unreachable!())
            .unwrap()
            .0,
        200
    );
}

#[test]
fn a_replay_database_cannot_be_opened_as_a_named_run() {
    let mut db = Db::new();
    let replay = &crate::workflow::PATTERN;
    crate::schema::ensure(&mut db, replay).unwrap();
    for t in replay.tables {
        db.exec(t.ddl, &[]).unwrap();
    }
    for p in [&ENGINE, &HANDLER] {
        assert!(store::init(&mut db, p).unwrap_err().contains("replay"));
    }
    let rows = db
        .query("SELECT pattern FROM wasmkeep_schema", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_str(), Some("workflow"));
}

#[test]
fn start_is_idempotent_during_a_rollout_and_cleanup_waits_for_both_actors() {
    let schedule = Schedule::default();
    let mut engine = Disk::open(&schedule, &ENGINE);
    apply(
        &mut engine,
        Command::Start(b"original".to_vec()),
        10,
        |input, now| new(ID, input, now),
    )
    .unwrap();
    wake(
        &mut engine,
        || 10,
        |_, _, _| Err("no such actor class".into()),
    )
    .unwrap();
    apply(
        &mut engine,
        Command::Start(b"replacement".to_vec()),
        100,
        |_, _| unreachable!(),
    )
    .unwrap();
    wake(
        &mut engine,
        || 1010,
        |class, _, body| {
            let step = Step::decode(&body).unwrap();
            assert_eq!(class, "handlers");
            assert_eq!(step.definition, "v1");
            assert_eq!(step.input, b"original");
            assert_eq!(step.key, format!("{ID}-0"));
            Ok(marked((200, Move::Done(vec![]).encode())))
        },
    )
    .unwrap();
    assert!(
        wake(
            &mut engine,
            || 61_010,
            |_, _, _| Ok(response((503, vec![])))
        )
        .is_err()
    );
    assert_eq!(engine.run().unwrap().status(61_100).state, State::Completed);
    wake(
        &mut engine,
        || 62_000,
        |_, path, body| {
            assert_eq!(path, protocol::DELETE);
            assert_eq!(body, ID.as_bytes());
            Ok(marked((200, vec![])))
        },
    )
    .unwrap();
    assert!(engine.run().is_none());
}

#[test]
fn callback_panics_and_errors_roll_back_with_their_reason() {
    let schedule = Schedule::default();
    let mut handler = Disk::open(&schedule, &HANDLER);
    let body = fresh().begin(100).unwrap().encode();
    for panic in [true, false] {
        let (status, reply) = store::handle(&mut handler, &body, |db, s| {
            db.exec("INSERT INTO effects VALUES (?)", &params![s.key.as_str()])?;
            if panic {
                panic!("provider busy");
            }
            Err("provider busy".into())
        })
        .unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            Move::decode(&reply),
            Some(Move::Retry {
                error: "provider busy".into(),
                exhausted: None
            })
        );
    }
    assert!(
        handler
            .query("SELECT * FROM effects", &[])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_reply_of_a_later_handler_is_asked_for_again() {
    let done = Move::Done(b"paid".to_vec());
    let mut reply = marked((200, done.encode()));
    assert_eq!(outcome(Ok(reply.clone())), done);
    for body in [done.encode(), b"a later form".to_vec()] {
        reply.body = body;
        for headers in [vec![], vec![(protocol::HEADER.into(), "2;input=1".into())]] {
            reply.headers = headers;
            assert!(matches!(outcome(Ok(reply.clone())), Move::Retry { .. }));
        }
    }
}

#[test]
fn only_marked_refusals_are_final() {
    for status in [400, 409, 413, 422] {
        let mut reply = response((status, vec![]));
        assert!(
            matches!(outcome(Ok(reply.clone())), Move::Retry { .. }),
            "{status}"
        );
        for marker in ["1", &protocol::limits(), "1;extra=2"] {
            reply.headers = vec![("X-WasmKeep-Steps".into(), marker.into())];
            assert!(
                matches!(outcome(Ok(reply.clone())), Move::Fail(_)),
                "{status}"
            );
        }
        reply.headers.push((protocol::HEADER.into(), "1".into()));
        assert!(matches!(outcome(Ok(reply.clone())), Move::Retry { .. }));
        for marker in ["", "10", "2;input=1"] {
            reply.headers = vec![(protocol::HEADER.into(), marker.into())];
            assert!(
                matches!(outcome(Ok(reply.clone())), Move::Retry { .. }),
                "{status}"
            );
        }
    }
}

#[test]
fn a_new_key_cannot_write_beside_a_later_form() {
    let schedule = Schedule::default();
    let mut handler = Disk::open(&schedule, &HANDLER);
    handler
        .exec(
            "INSERT INTO wasmkeep_step_reply VALUES ('old-0', 2, x'', x'')",
            &[],
        )
        .unwrap();
    let body = fresh().begin(100).unwrap().encode();
    let reply = store::handle(&mut handler, &body, |_, _| panic!("called handler"));
    assert!(reply.unwrap_err().contains("form"));
    assert_eq!(schedule.boundary.get(), 0);
}

#[test]
fn forget_matches_the_whole_run_before_the_last_hyphen() {
    let schedule = Schedule::default();
    let mut handler = Disk::open(&schedule, &HANDLER);
    let mut step = fresh().begin(100).unwrap();
    step.key = "shop-42-0".into();
    let body = step.encode();
    assert_eq!(
        store::handle(&mut handler, &body, |_, _| Ok(Some(wait())))
            .unwrap()
            .0,
        200
    );
    for other in ["shop", "shop-4", "shop-42-0"] {
        assert_eq!(
            store::forget(&mut handler, other.as_bytes()).unwrap().0,
            200
        );
        assert_eq!(schedule.boundary.get(), 2);
    }
    assert_eq!(store::forget(&mut handler, b"shop-42").unwrap().0, 200);
    assert_eq!(schedule.boundary.get(), 4);
}

#[test]
fn retention_must_outlast_an_in_flight_call() {
    for ms in [59_999, 1, 0] {
        let reason = Run::start(
            ID.into(),
            "handlers".into(),
            "v1".into(),
            next("pay", b""),
            ms,
            100,
        )
        .unwrap_err();
        assert!(
            reason.contains("RETENTION_MS") && reason.contains("60000") && reason.contains("call"),
            "{reason}"
        );
    }
}

#[test]
fn a_call_sent_before_a_crash_cannot_arrive_after_cleanup() {
    let schedule = Schedule::default();
    let mut engine = Disk::open(&schedule, &ENGINE);
    let mut handler = Disk::open(&schedule, &HANDLER);
    store::save(&mut engine, &fresh(), None).unwrap();
    let mut in_flight = None;
    let death = catch_unwind(AssertUnwindSafe(|| {
        wake(
            &mut engine,
            || 100,
            |_, _, body| {
                in_flight = Some(body);
                std::panic::panic_any(Death);
            },
        )
        .unwrap();
    }));
    assert!(death.unwrap_err().is::<Death>());
    assert_eq!(engine.run().unwrap().at, 1100);
    apply(&mut engine, Command::Cancel, 101, |_, _| unreachable!()).unwrap();
    let deliver = |_: &str, path: &str, body: Vec<u8>| {
        assert_eq!(path, protocol::DELETE);
        store::forget(&mut handler, &body).map(marked)
    };
    wake(&mut engine, || 25_100, deliver).unwrap();
    assert!(
        engine.run().is_some(),
        "deleted while the request could still arrive"
    );
    assert!(
        schedule
            .saves
            .borrow()
            .iter()
            .all(|s| !s.starts_with("delete"))
    );
    let body = in_flight.unwrap();
    assert_eq!(
        store::handle(&mut handler, &body, |_, _| Ok(Some(Move::Done(
            b"paid".to_vec()
        ))))
        .unwrap()
        .0,
        200
    );
    wake(&mut engine, || 60_100, |_, _, _| unreachable!()).unwrap();
    assert_eq!(engine.run().unwrap().at, 60_101);
    wake(
        &mut engine,
        || 60_101,
        |_, _, body| store::forget(&mut handler, &body).map(marked),
    )
    .unwrap();
    assert!(engine.run().is_none());
    assert!(
        handler
            .query("SELECT * FROM wasmkeep_step_reply", &[])
            .unwrap()
            .is_empty()
    );
}

//! The gate of a gated hold (ADR 0067) on a real `ActorState`: what waits at
//! it leaves when its segment is in the bucket, whatever the mailbox does;
//! what was restored is told once settled (G8); a hold that ends shuts it
//! (G4, G5); each answer is carried head first and its frames in order (G9),
//! and settled once (G3).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body::Frame;
use http_body_util::BodyExt as _;
use tokio::sync::oneshot;

use super::batched_state_tests::restored_as;
use super::gated::Carried;
use super::gated::answer::{AnswerRoom, EventRoom, head_bytes};
use super::routing::Ended;
use super::state::Outcome;
use super::upload_task_tests::{Fixture, capture, fixture, write};
use super::uploads::{Left, NoPlace};
use super::*;
use crate::apps::Writes;
use crate::replica::{BODY_BYTES, Gate, GatePosition as Position, PLACE_BYTES, Room};

type NoBody = http_body_util::Empty<Bytes>;

/// Runs `job` on a gated hold's state, in its mailbox.
pub(super) async fn on_gated<F>(f: &Fixture, name: &str, job: F)
where
    F: for<'a> FnOnce(&'a mut ActorState, Gate) -> futures_util::future::BoxFuture<'a, ()>
        + Send
        + 'static,
{
    let address = ActorAddress::new("t", "c", name).unwrap();
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored_as(s, Writes::Gated).await;
                let gate = s.held.as_ref().unwrap().gate().expect("a gated hold");
                job(s, gate).await;
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// Whether `wait` is still waiting after a moment in which everything that
/// could wake it has run.
pub(super) async fn waits<T>(wait: &mut (impl Future<Output = T> + Unpin)) -> bool {
    tokio::time::timeout(Duration::from_millis(150), wait)
        .await
        .is_err()
}

/// How often `wait` is polled in a moment, all of which it waits.
async fn polls<T>(wait: &mut (impl Future<Output = T> + Unpin)) -> usize {
    let mut polls = 0;
    let counted = std::future::poll_fn(|cx| {
        polls += 1;
        std::pin::Pin::new(&mut *wait).poll(cx)
    });
    let waited = tokio::time::timeout(Duration::from_millis(600), counted).await;
    assert!(waited.is_err(), "it did not wait");
    polls
}

/// Far above what a wait that is woken, or looks at the lease now and then, is
/// polled in that moment, and far below what one that never parks is.
const A_FEW: usize = 40;

fn at(b: wasmkeep_storage::wal::WalBoundary) -> Position {
    Position::At(Some((b.session, b.sequence)))
}

/// A boundary and the gate told of it, as the mark at an event's end does.
pub(super) async fn write_settled(s: &mut ActorState) -> Position {
    let b = write(s).await;
    s.batched_replica()
        .unwrap()
        .lock()
        .await
        .settle_gate(Some(b));
    at(b)
}

/// G1, G2 and section 4: what stands at a boundary leaves when the segment
/// that covers it is in the bucket, said by the upload task, while the
/// mailbox does nothing. A read behind it has the same position.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_gate_opens_where_the_upload_ends_while_the_mailbox_is_busy() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "opens", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            let first = write_settled(s).await;
            assert_eq!(gate.position(), first);
            capture(s).await;
            gated.upload_at_the_gate().await;
            let second = write_settled(s).await;
            let mut wrote = Box::pin(gate.wait(first));
            let mut read = Box::pin(gate.wait(gate.position()));
            assert!(waits(&mut wrote).await, "told before the bucket had it");
            // One upload passes: the first segment. The second is captured
            // by the task that saw it land, and waits at the bucket.
            gated.passes.send_replace(1);
            wrote.await.unwrap();
            assert!(waits(&mut read).await, "a read told before its segment");
            assert_eq!(gate.position(), second);
            gated.open.send_replace(true);
            read.await.unwrap();
            // Nothing of it was applied by the mailbox.
            let slot = s.batched_replica().unwrap();
            assert!(!slot.lock().await.nothing_pending());
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// A wait in the mailbox outside an event (the outcome of a socket's open):
/// a boundary marked behind a segment in flight, with a periodic snapshot
/// due when that segment lands, is left to the mailbox by the upload task.
/// The mailbox is the one that waits, so it captures while it waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_in_the_mailbox_captures_what_was_left_to_it() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "pumps", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            let second = write_settled(s).await;
            // Due as soon as the segment in flight is acknowledged.
            s.batched_replica()
                .unwrap()
                .lock()
                .await
                .set_snapshot_bytes(1);
            gated.open.send_replace(true);
            // Nobody but the mailbox takes the second boundary.
            let mut plain = Box::pin(gate.wait(second));
            assert!(
                waits(&mut plain).await,
                "the upload task took the boundary: this shows nothing"
            );
            drop(plain);
            tokio::time::timeout(Duration::from_secs(10), s.wait_at_gate(&gate, second))
                .await
                .expect("the mailbox stood at the gate and captured nothing")
                .unwrap();
        })
    })
    .await;
}

/// Section 1: while the guest's database may hold what no boundary covers,
/// what is taken has the next boundary as its position, whichever that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_taken_while_the_database_is_ahead_waits_for_the_next_boundary() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "ahead", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            assert_eq!(gate.position(), Position::At(None));
            gate.wait(gate.position()).await.unwrap();
            // A statement ran, as inside a transaction: nothing marked.
            gate.touched();
            let taken = gate.position();
            assert!(matches!(taken, Position::Next(_)), "{taken:?}");
            let mut wait = Box::pin(gate.wait(taken));
            assert!(waits(&mut wait).await, "told with rows nothing covers");
            gated.open.send_replace(false);
            let end = write_settled(s).await;
            assert_eq!(gate.position(), end);
            capture(s).await;
            assert!(
                waits(&mut wait).await,
                "told at the mark, not at the upload"
            );
            gated.open.send_replace(true);
            wait.await.unwrap();
            // Nothing committed since: the next settlement is the last
            // boundary, which the bucket has.
            gate.touched();
            let taken = gate.position();
            s.batched_replica().unwrap().lock().await.settle_gate(None);
            gate.wait(taken).await.unwrap();
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// G8: what the hold restored is told only once it is settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_was_restored_is_told_only_once_it_is_settled() {
    let f = fixture().await;
    on_gated(&f, "restored", move |_, gate| {
        Box::pin(async move {
            let mut read = Box::pin(gate.wait(Position::At(None)));
            assert!(waits(&mut read).await, "a restored row told unsettled");
            gate.base_settled();
            read.await.unwrap();
        })
    })
    .await;
}

/// G8, the other half: a hold that did not find its app going by the
/// ownership records cannot settle what it restored, and runs strict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_whose_app_does_not_go_by_the_record_runs_strict() {
    let f = fixture().await;
    let address = ActorAddress::new("t", "c", "strict").unwrap();
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                // Just acquired: it has not found how its app decides.
                let cluster = s.cluster.clone().unwrap();
                let other = ActorAddress::new("t", "c", "strict-other").unwrap();
                let hold = LeaseHold::acquire(&cluster, &other).await.unwrap();
                let held = Held::new(hold, Writes::Gated);
                assert!(held.gate().is_none(), "nothing restored, nothing to hold");
                assert_eq!(held.mode_for(Writes::Gated), Writes::Strict);
                assert_eq!(held.mode_for(Writes::Batched), Writes::Batched);
                held.drop_now_with(Dropped::Failure, 0);
                // Restored in an app that goes by its records: it may gate,
                // and a batched hold has nobody at its gate.
                restored_as(s, Writes::Batched).await;
                let held = s.held.as_mut().unwrap();
                assert!(held.gate().is_none());
                assert_eq!(held.mode_for(Writes::Gated), Writes::Gated);
                assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// G4 and G5: a hold that ends shuts its gate. What the bucket has under it
/// still goes; what is above fails, once, and stays failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_that_ends_shuts_its_gate_and_what_the_bucket_has_still_goes() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "ends", move |s, gate| {
        Box::pin(async move {
            let first = write_settled(s).await;
            capture(s).await;
            gate.wait(first).await.unwrap();
            gated.open.send_replace(false);
            let second = write_settled(s).await;
            let mut above = Box::pin(gate.wait(second));
            assert!(waits(&mut above).await);
            s.drop_hold(Dropped::Failure);
            let why = above.await.unwrap_err().to_string();
            assert!(why.contains("the hold ended"), "{why}");
            gate.wait(first).await.unwrap();
            // An upload that ends after the hold did opens nothing.
            gated.open.send_replace(true);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(gate.wait(second).await.is_err());
            assert!(gate.is_stopped());
            s.db = None;
        })
    })
    .await;
}

/// A change of mode (the class was deployed strict): the hold flushes to
/// its barrier first, so what it held goes out, and only then it runs the
/// new mode, with no gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_of_mode_lets_what_is_held_go_before_the_hold_runs_strict() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "mode", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            let held = write_settled(s).await;
            capture(s).await;
            let mut answer = Box::pin(gate.wait(held));
            assert!(waits(&mut answer).await);
            let mut class = (*s.class).clone();
            class.writes = Writes::Strict;
            s.class = Arc::new(class);
            {
                let mut switch = Box::pin(s.switch_writes());
                assert!(
                    waits(&mut switch).await,
                    "the mode changed with a write not in the bucket"
                );
                gated.open.send_replace(true);
                switch.await.unwrap();
            }
            answer.await.unwrap();
            let hold = s.held.as_ref().unwrap();
            assert_eq!(hold.writes(), Writes::Strict);
            assert!(hold.gate().is_none());
            assert_eq!(gated.segments("mode").await.len(), 1);
        })
    })
    .await;
}

/// A class deployed as `gated` while its hold is batched, and the flush before the
/// change does not end in one upload's time: the event is not run. In the old mode its
/// answer would tell of a plain write that the bucket may never have, and the class
/// says that none does. The next event tries again, and runs gated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_event_runs_without_a_gate_once_its_class_is_gated() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "into", move |s, _| {
        Box::pin(async move {
            let hold = s.held.as_mut().unwrap();
            assert!(hold.switch_writes(Writes::Batched, Barrier::Flushed));
            assert!(hold.gate().is_none());
            let mut class = (*s.class).clone();
            class.writes = Writes::Gated;
            s.class = Arc::new(class);
            gated.open.send_replace(false);
            write(s).await;
            capture(s).await;
            let soon = tokio::time::Instant::now() + Duration::from_millis(200);
            let refused = s.switch_writes_by(Some(soon)).await;
            assert!(refused.is_err(), "the event runs, with no gate");
            assert!(s.activation_interrupted, "told to come back");
            assert_eq!(s.held.as_ref().unwrap().writes(), Writes::Batched);
            gated.open.send_replace(true);
            s.switch_writes().await.unwrap();
            assert!(s.held.as_ref().unwrap().gate().is_some());
        })
    })
    .await;
}

/// The same under a hold from before the app went by its ownership records, which cannot
/// gate and is to run strict meanwhile: batched, it would promise less than either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_event_of_a_gated_class_runs_batched_under_a_hold_that_cannot_gate() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    let address = ActorAddress::new("t", "c", "cannot").unwrap();
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                restored_as(s, Writes::Batched).await;
                s.held.as_mut().unwrap().cannot_gate();
                let mut class = (*s.class).clone();
                class.writes = Writes::Gated;
                s.class = Arc::new(class);
                gated.open.send_replace(false);
                write(s).await;
                capture(s).await;
                let soon = tokio::time::Instant::now() + Duration::from_millis(200);
                let refused = s.switch_writes_by(Some(soon)).await;
                assert!(refused.is_err(), "the event runs batched");
                assert!(s.activation_interrupted, "told to come back");
                gated.open.send_replace(true);
                s.switch_writes().await.unwrap();
                assert_eq!(s.held.as_ref().unwrap().writes(), Writes::Strict);
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// A delete that fails before its reset is written: what waits for the reset would wait for
/// as long as the hold lives, so the actor is given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_that_cannot_begin_leaves_nobody_waiting_for_its_reset() {
    let f = fixture().await;
    on_gated(&f, "undeleted", move |s, gate| {
        Box::pin(async move {
            let db = s.db.as_mut().unwrap();
            db.set_meta(super::BLOB_INCARNATION_KEY, "no id of ours")
                .unwrap();
            gate.deleting();
            let mut told = Box::pin(gate.wait(gate.position()));
            assert!(s.delete_recorded(None, None, false).await.is_err());
            let told = tokio::time::timeout(Duration::from_secs(5), &mut told).await;
            assert!(
                told.expect("it waits for a reset that never comes")
                    .is_err()
            );
            assert!(s.held.is_none() && s.db.is_none());
        })
    })
    .await;
}

/// The other way the hold keeps its gate for that event, which promises more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_keeps_its_gate_when_the_flush_before_another_mode_is_slow() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "out-of", move |s, _| {
        Box::pin(async move {
            let mut class = (*s.class).clone();
            class.writes = Writes::Batched;
            s.class = Arc::new(class);
            gated.open.send_replace(false);
            write(s).await;
            capture(s).await;
            let soon = tokio::time::Instant::now() + Duration::from_millis(200);
            s.switch_writes_by(Some(soon)).await.unwrap();
            assert!(s.held.as_ref().unwrap().gate().is_some());
            gated.open.send_replace(true);
            s.switch_writes().await.unwrap();
            assert_eq!(s.held.as_ref().unwrap().writes(), Writes::Batched);
        })
    })
    .await;
}

/// Rule 8 of the amendment of 2027-01-01: the end of an event waits for no
/// room, that of one that deletes its actor least of all. The reset comes
/// after it, and lets go what the event answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deletes_end_does_not_wait_for_the_room_that_its_own_answer_takes() {
    let f = fixture().await;
    on_gated(&f, "deletes", move |s, gate| {
        Box::pin(async move {
            for deletes in [false, true] {
                if deletes {
                    gate.deleting();
                }
                let full = all_of(&gate);
                tokio::time::timeout(Duration::from_secs(5), s.replicate())
                    .await
                    .expect("it waits for its own answer");
                assert!(s.held.is_some());
                drop(full);
            }
        })
    })
    .await;
}

/// Rule 2: an event that can answer waits for its place in its actor's
/// mailbox, with nothing on its way to the bucket as well, until some is
/// given back, its caller leaves, or the gate stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_waits_for_its_place_and_parks() {
    let f = fixture().await;
    on_gated(&f, "parks", move |s, gate| {
        Box::pin(async move {
            let (mut to, _caller) = oneshot::channel::<()>();
            let free = s.place_at_gate(&gate, "start", &mut to).await.unwrap();
            assert_eq!(gate.taken(), (1, PLACE_BYTES));
            drop(free);
            let slot = s.batched_replica().unwrap();
            assert!(slot.lock().await.uploader_idle());
            for ends in ["room", "caller", "gate"] {
                let full = all_of(&gate);
                let (mut to, caller) = oneshot::channel::<()>();
                let mut place = Box::pin(s.place_at_gate(&gate, "start", &mut to));
                let polled = polls(&mut place).await;
                assert!(polled < A_FEW, "polled {polled} times: it does not park");
                let mut full = Some(full);
                match ends {
                    "room" => full = None,
                    "caller" => drop(caller),
                    _ => gate.shut("the test shuts it"),
                }
                let got = tokio::time::timeout(Duration::from_secs(5), place)
                    .await
                    .expect("not woken");
                match ends {
                    "room" => assert_eq!(got.unwrap().bytes(), PLACE_BYTES),
                    "caller" => assert!(matches!(got, Err(NoPlace::CallerLeft))),
                    _ => assert!(matches!(got, Err(NoPlace::Shut(_)))),
                }
                drop(full);
                assert_eq!(gate.taken(), (0, 0), "{ends}");
                assert_eq!(Room::process().waiting(), 0, "{ends}");
            }
        })
    })
    .await;
}

/// The same wait captures what is left to the mailbox, each time an upload
/// moves: nothing else would free the room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_for_a_place_captures_what_was_left_to_it() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "room-pumps", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            let second = write_settled(s).await;
            // Due as soon as the segment in flight is acknowledged: the
            // upload task then leaves the second boundary to the mailbox.
            s.batched_replica()
                .unwrap()
                .lock()
                .await
                .set_snapshot_bytes(1);
            let full = all_of(&gate);
            let (mut to, _caller) = oneshot::channel::<()>();
            let mut place = Box::pin(s.place_at_gate(&gate, "start", &mut to));
            let polled = polls(&mut place).await;
            assert!(polled < A_FEW, "polled {polled} times: it does not park");
            gated.open.send_replace(true);
            let told = async {
                tokio::select! {
                    _ = &mut place => panic!("there was no room"),
                    opened = gate.wait(second) => opened.unwrap(),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), told)
                .await
                .expect("the mailbox waited for room and captured nothing");
            drop(full);
            tokio::time::timeout(Duration::from_secs(5), place)
                .await
                .expect("not woken")
                .unwrap();
        })
    })
    .await;
}

/// A wait in the mailbox for a boundary that is not marked yet, with
/// nothing on its way: it parks until the gate says something.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_in_the_mailbox_with_nothing_on_its_way_parks() {
    let f = fixture().await;
    on_gated(&f, "mailbox-parks", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            gate.touched();
            let next = gate.position();
            let slot = s.batched_replica().unwrap();
            let mut wait = Box::pin(s.wait_at_gate(&gate, next));
            let polled = polls(&mut wait).await;
            assert!(polled < A_FEW, "polled {polled} times: it does not park");
            slot.lock().await.settle_gate(None);
            tokio::time::timeout(Duration::from_secs(5), wait)
                .await
                .expect("not woken")
                .unwrap();
        })
    })
    .await;
}

/// A clean stop that begins while the mailbox waits ends the wait at its
/// deadline, as one that had begun before: before an event for its place at
/// the gate, at an event's end for the segment in flight, and outside an
/// event for a boundary to be in the bucket. What the step before the drop then counts
/// and gives up would otherwise wait behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_stop_that_begins_during_a_wait_ends_it() {
    for name in ["room", "upload", "gate"] {
        // Its own node: a stop is for good.
        let f = fixture().await;
        let gated = Arc::clone(&f.gated);
        on_gated(&f, name, move |s, gate| {
            Box::pin(async move {
                let cluster = s.cluster.clone().unwrap();
                assert!(cluster.stop_deadline().is_none());
                let slot = s.batched_replica().unwrap();
                let mut full = None;
                let mut held = None;
                if name == "room" {
                    full = Some(all_of(&gate));
                } else {
                    gated.open.send_replace(false);
                    write_settled(s).await;
                    capture(s).await;
                    gated.upload_at_the_gate().await;
                    held = Some(write_settled(s).await);
                    tokio::time::sleep(s.limits.max_unsent_age).await;
                }
                let mut wait: futures_util::future::BoxFuture<'_, bool> = match (name, held) {
                    ("gate", Some(held)) => {
                        let gate = &gate;
                        Box::pin(async move { s.wait_at_gate(gate, held).await.is_err() })
                    }
                    ("room", _) => {
                        let gate = &gate;
                        Box::pin(async move {
                            let (mut to, _caller) = oneshot::channel::<()>();
                            let place = s.place_at_gate(gate, "start", &mut to).await;
                            matches!(place, Err(NoPlace::Stopped(_)))
                        })
                    }
                    _ => Box::pin(async move {
                        s.replicate_batched(slot).await;
                        s.held.is_some()
                    }),
                };
                assert!(
                    waits(&mut wait).await,
                    "{name}: there was nothing to wait for"
                );
                cluster.stop_by(tokio::time::Instant::now() + Duration::from_millis(200));
                let ended = tokio::time::timeout(Duration::from_secs(5), wait)
                    .await
                    .unwrap_or_else(|_| panic!("{name}: the wait did not see the stop"));
                assert!(ended, "{name}");
                gated.open.send_replace(true);
                drop(full);
            })
        })
        .await;
    }
}

/// A response whose body the test writes frame by frame.
pub(super) fn answer_of_frames() -> (
    tokio::sync::mpsc::Sender<Result<Frame<Bytes>, wasmtime_wasi_http::Error>>,
    hyper::Response<wasmtime_wasi_http::p2::body::HyperOutgoingBody>,
) {
    let (frames, body) = tokio::sync::mpsc::channel(4);
    let body = http_body_util::StreamBody::new(futures_util::stream::unfold(
        body,
        |mut body| async move { body.recv().await.map(|frame| (frame, body)) },
    ));
    let mut response = hyper::Response::new(body.boxed_unsync());
    *response.status_mut() = hyper::StatusCode::CREATED;
    (frames, response)
}

/// An event of a gated hold that has its place, and the task that carries
/// its answer. Dropping `room` ends the event.
pub(super) struct Carrying<B> {
    pub(super) room: EventRoom,
    pub(super) answer: oneshot::Sender<Outcome<B>>,
    pub(super) ended: oneshot::Sender<Option<Ended>>,
}

pub(super) fn carry<B: Send + 'static>(
    gate: &Gate,
    left: Option<Left>,
    to: oneshot::Sender<Outcome<B>>,
) -> Carrying<B> {
    let place = gate.try_place(PLACE_BYTES).expect("room for a place");
    let room = AnswerRoom::new(gate.clone(), place);
    let Carried { answer, ended } = super::gated::carry(room.clone(), left, to);
    Carrying {
        room: EventRoom(room),
        answer,
        ended,
    }
}

impl<B> Carrying<B> {
    /// The guest answers, as `response-outparam.set` does. What is left is
    /// the event, which runs on.
    pub(super) async fn serves(
        self,
        response: hyper::Response<wasmtime_wasi_http::p2::body::HyperOutgoingBody>,
    ) -> (EventRoom, oneshot::Sender<Option<Ended>>) {
        let head = head_bytes(response.headers().iter());
        self.room.0.room_to_answer(Some(head), || {}).await;
        assert!(self.answer.send(Outcome::Served(response)).is_ok());
        (self.room, self.ended)
    }
}

/// Waits until `is` holds.
pub(super) async fn until(what: &str, is: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !is() {
        assert!(started.elapsed() < Duration::from_secs(10), "never: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// All the room of one actor, taken.
fn all_of(gate: &Gate) -> crate::replica::Place {
    gate.try_place(Room::process().limits().actor)
        .expect("nothing is taken")
}

fn data(text: &'static str) -> Result<Frame<Bytes>, wasmtime_wasi_http::Error> {
    Ok(Frame::data(Bytes::from_static(text.as_bytes())))
}

/// Sections 1 and 2, G9: the head waits for its position, and each frame
/// for its own, in order; the event's end is not waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_is_carried_head_first_and_each_frame_at_its_position() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "carried", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            let (to, mut answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            let carried = carried.serves(response).await;
            // The first frame is written at the head's position, the
            // second after a later commit.
            frames.send(data("one ")).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            write_settled(s).await;
            frames.send(data("two")).await.unwrap();
            drop(frames);
            assert!(waits(&mut answer).await, "the head left before its write");
            gated.passes.send_replace(1);
            let Ok(Outcome::Served(response)) = answer.await else {
                panic!("the head was not sent")
            };
            assert_eq!(response.status(), hyper::StatusCode::CREATED);
            let mut body = response.into_body();
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(&first[..], b"one ");
            let mut second = Box::pin(body.frame());
            assert!(
                waits(&mut second).await,
                "a frame left at the head's position"
            );
            gated.open.send_replace(true);
            let second = second.await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(&second[..], b"two");
            assert!(body.frame().await.is_none());
            let _ = carried.1.send(None);
            drop(carried.0);
            until("all of it is given back", || gate.taken() == (0, 0)).await;
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// A wait that looks late finds the first boundary settled after its
/// position, not the last one there is by then: that one may never come.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_look_finds_the_first_boundary_after_its_position() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "late-look", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            gate.touched();
            let taken = gate.position();
            assert!(matches!(taken, Position::Next(_)), "{taken:?}");
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            // Nothing committed, and then two more commits: none of them is
            // in the segment under way.
            s.batched_replica().unwrap().lock().await.settle_gate(None);
            let second = write_settled(s).await;
            let third = write_settled(s).await;
            gated.passes.send_replace(1);
            tokio::time::timeout(Duration::from_secs(5), gate.wait(taken))
                .await
                .expect("it waits for a later boundary than its own")
                .unwrap();
            let mut later = Box::pin(gate.wait(second));
            assert!(
                waits(&mut later).await,
                "the second is in the bucket: this shows nothing"
            );
            drop(later);
            gated.open.send_replace(true);
            gate.wait(third).await.unwrap();
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// What an answer's carrier reads once the event ended is as old as the
/// event's end, however late it reads. Else a head went, and its body waited
/// for the writes of events after it: when those never reached the bucket,
/// the body broke off (found under a bucket in trouble).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_read_late_waits_for_its_own_event_alone() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "late-body", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            gate.touched();
            let (event, _ended) = carried.serves(response).await;
            // The event ends here, and its boundary is marked after it.
            drop(event);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            // The actor's next event. Only now the carrier finds the body.
            write_settled(s).await;
            frames.send(data("whole")).await.unwrap();
            drop(frames);
            gated.passes.send_replace(1);
            let Ok(Ok(Outcome::Served(response))) =
                tokio::time::timeout(Duration::from_secs(5), answer).await
            else {
                panic!("the head was not sent")
            };
            let body = tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
                .await
                .expect("the body waits for the writes of a later event")
                .unwrap();
            assert_eq!(&body.to_bytes()[..], b"whole");
            gated.open.send_replace(true);
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// Two answers of two events, the second behind a later commit: each is
/// told when its own segment is in the bucket, not the second with the
/// first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_answer_is_told_at_its_own_segment_not_at_the_first() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "later", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            let (to, mut first) = oneshot::channel::<Outcome<NoBody>>();
            let one = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            drop(frames);
            let one = one.serves(response).await;
            // The carrier has taken the first answer at its position.
            tokio::time::sleep(Duration::from_millis(50)).await;
            write_settled(s).await;
            let (to, mut second) = oneshot::channel::<Outcome<NoBody>>();
            let two = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            drop(frames);
            let two = two.serves(response).await;
            assert!(waits(&mut first).await, "told before its write");
            // The first segment lands; the second is captured and held.
            gated.passes.send_replace(1);
            assert!(matches!(first.await, Ok(Outcome::Served(_))));
            assert!(
                waits(&mut second).await,
                "the later answer was told when the first segment landed"
            );
            gated.open.send_replace(true);
            assert!(matches!(second.await, Ok(Outcome::Served(_))));
            let _ = one.1.send(None);
            let _ = two.1.send(None);
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// A body that fills its room at the gate while the guest only writes it:
/// the event does not end, so the mailbox captures nothing, and the upload
/// task left the head's boundary to the mailbox (a periodic snapshot is
/// due). The task that carries the answer asks for the capture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_stands_full_is_captured_for_while_the_mailbox_is_busy() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "full", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            write_settled(s).await;
            let (to, mut answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, s.left(), to);
            let (frames, response) = answer_of_frames();
            let carried = carried.serves(response).await;
            // Over the body's room, and more to come: the guest waits.
            let piece = || Ok(Frame::data(Bytes::from(vec![b'a'; 32 << 10])));
            for _ in 0..32 {
                frames.send(piece()).await.unwrap();
            }
            until("the body stands full", || {
                gate.taken().1 == BODY_BYTES + head_bytes(std::iter::empty())
            })
            .await;
            for _ in 0..4 {
                frames.send(piece()).await.unwrap();
            }
            assert_eq!(frames.capacity(), 0, "one more was read");
            assert!(waits(&mut answer).await, "the head left before its write");
            // Due as soon as the segment in flight is acknowledged: the
            // upload task then takes nothing.
            s.batched_replica()
                .unwrap()
                .lock()
                .await
                .set_snapshot_bytes(1);
            gated.open.send_replace(true);
            let told = tokio::time::timeout(Duration::from_secs(10), answer)
                .await
                .expect("a full body stood at the gate and nobody captured for it");
            let Ok(Outcome::Served(response)) = told else {
                panic!("the head was not sent")
            };
            let mut body = response.into_body();
            for _ in 0..36 {
                let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
                assert_eq!(frame.len(), 32 << 10);
            }
            drop(frames);
            assert!(body.frame().await.is_none());
            let _ = carried.1.send(None);
        })
    })
    .await;
}

/// G3, G7 and G9: with the hold lost, a head that waited is answered once,
/// by the host's `503` that says "unknown"; a body that had begun breaks
/// off after the frames that went.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_hold_answers_unknown_once_and_breaks_a_body_off() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "lost", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            // One answer whose head may go and whose second frame may not.
            let (to, begun) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            let _carried = carried.serves(response).await;
            frames.send(data("kept")).await.unwrap();
            let Ok(Outcome::Served(response)) = begun.await else {
                panic!("the head was not sent")
            };
            let mut body = response.into_body();
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(&first[..], b"kept");
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            frames.send(data("lost")).await.unwrap();
            // Another whose head waits for that write.
            let (to, mut held) = oneshot::channel::<Outcome<NoBody>>();
            let second = carry(&gate, None, to);
            let (_frames, response) = answer_of_frames();
            let _second = second.serves(response).await;
            // And an event that trapped after it wrote: the host's words.
            let (to, mut trapped) = oneshot::channel::<Outcome<NoBody>>();
            let third = carry(&gate, None, to);
            drop(third.answer);
            assert!(
                third
                    .ended
                    .send(Some(Ended::Trapped("guest words".into())))
                    .is_ok()
            );
            assert!(waits(&mut held).await && waits(&mut trapped).await);
            s.drop_hold(Dropped::Failure);
            for answer in [held, trapped] {
                let Ok(Outcome::Unknown) = answer.await else {
                    panic!("not told as unknown")
                };
                let response = super::gated::unknown_answer();
                assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(response.headers()[crate::cluster::OUTCOME], "unknown");
            }
            assert!(body.frame().await.unwrap().is_err(), "the body went on");
            assert!(body.frame().await.is_none());
            gated.open.send_replace(true);
            s.db = None;
        })
    })
    .await;
}

/// The host's error for an event that ran and answered nothing is held
/// behind the event's writes, and is then the one a caller gets today.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_hosts_error_for_an_event_that_ran_waits_for_its_writes() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "trap", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            let (to, mut answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            drop(carried.answer);
            write_settled(s).await;
            capture(s).await;
            assert!(carried.ended.send(Some(Ended::NoResponse)).is_ok());
            assert!(waits(&mut answer).await, "told before the event's write");
            gated.open.send_replace(true);
            // Not a refusal: a sender would take that for "not run".
            assert!(matches!(
                answer.await,
                Ok(Outcome::Ended(Ended::NoResponse))
            ));
            // What the host says before guest code ran goes at once.
            gated.open.send_replace(false);
            write_settled(s).await;
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let refused = NotNow::new(crate::metrics::Unavailable::Deploy, "a newer deploy");
            assert!(carried.answer.send(Outcome::Refused(refused)).is_ok());
            assert!(matches!(answer.await, Ok(Outcome::Refused(_))));
            gated.open.send_replace(true);
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// ADR 0034, section 8: no queued event starts on a hold whose upload failed. The upload
/// task says so at once, and the mailbox applies it in a job of its own: an event that is
/// already queued comes first, and would run on what the bucket never got. Its writes were
/// refused, and an event that nobody sends again (a socket's end) was lost with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_queued_when_the_upload_failed_does_not_start_on_that_hold() {
    let f = fixture().await;
    for (name, writes) in [("gated", Writes::Gated), ("batched", Writes::Batched)] {
        let gated = Arc::clone(&f.gated);
        let address = ActorAddress::new("t", "c", name).unwrap();
        f.mailboxes
            .submit(&address, move |s: &mut ActorState| {
                Box::pin(async move {
                    restored_as(s, writes).await;
                    gated.fails.store(true, std::sync::atomic::Ordering::SeqCst);
                    write(s).await;
                    let slot = s.batched_replica().unwrap();
                    let mut failure = slot.lock().await.failure_flag();
                    capture(s).await;
                    let failed = failure.wait_for(Option::is_some);
                    tokio::time::timeout(Duration::from_secs(30), failed)
                        .await
                        .expect("the upload did not fail")
                        .unwrap();
                    gated
                        .fails
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                    // The next event, before the mailbox saw that outcome.
                    assert!(s.ensure_owner().await.is_ok(), "{name}");
                    assert!(
                        s.live.is_none() && s.db.is_none(),
                        "{name}: the event would run on what the bucket never got"
                    );
                    let held = s.held.as_ref().expect("a new hold");
                    assert!(held.is_valid(), "{name}");
                    if let Some(now) = held.replica() {
                        assert!(!Arc::ptr_eq(now, &slot), "{name}: the same hold");
                    }
                })
            })
            .await
            .unwrap();
        f.mailboxes.hibernate(&address);
    }
}

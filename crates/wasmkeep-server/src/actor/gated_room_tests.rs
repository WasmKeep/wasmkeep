//! Room for what a gated hold holds of its answers (ADR 0067, the amendment
//! of 2027-01-01) on a real `ActorState`: nothing is held without room, who
//! waits has none, and all of it is given back, once, however an event, its
//! answer or its caller ends. Each test has the process's room to itself: a
//! test runs in a process of its own.

#![allow(clippy::unwrap_used, clippy::panic)] // test code

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use http_body::Frame;
use http_body_util::BodyExt as _;
use tokio::sync::oneshot;
use wasmkeep_wit::ways_out::{TABLE, Way};
use wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;

use super::gate_tests::{answer_of_frames, carry, on_gated, until, waits, write_settled};
use super::gated::answer::{AnswerRoom, EventRoom, HEAD_BYTES, WORDS, cut_code};
use super::routing::Ended;
use super::state::Outcome;
use super::upload_task_tests::{capture, fixture};
use super::ways_out_tests::{host_of, sql, starts_with};
use super::*;
use crate::replica::{BODY_BYTES, FRAME_BYTES, GatedRoomLimits, PLACE_BYTES, Place, Room};

type NoBody = http_body_util::Empty<Bytes>;
type Piece = Result<Frame<Bytes>, wasmtime_wasi_http::Error>;

const KIB: u64 = 1 << 10;

fn frame(bytes: u64) -> Piece {
    Ok(Frame::data(Bytes::from(vec![
        b'a';
        usize::try_from(bytes)
            .unwrap()
    ])))
}

/// This process's room, `process` bytes of it, before anything is gated.
fn limits(process: u64) -> GatedRoomLimits {
    GatedRoomLimits {
        process,
        ..GatedRoomLimits::default()
    }
}

/// Another actor's answers: all the room that is free but `leaves`.
fn others(leaves: u64) -> Place {
    let room = Room::process();
    let free = room.limits().process - room.taken();
    room.try_place(&Arc::default(), free - leaves)
        .expect("free, and nobody waits")
}

/// Nothing is taken, held or waited for.
async fn nothing_left(what: &str) {
    until(what, || {
        let room = Room::process();
        (room.taken(), room.held(), room.waiting()) == (0, (0, 0), 0)
    })
    .await;
}

fn cut(reason: &'static str) -> u64 {
    crate::metrics::METRICS
        .gated_bodies_cut
        .get(&[("reason", reason)])
        .load(Ordering::Relaxed)
}

/// Rule 4: a frame is read only into room it has. Until then the guest
/// waits in its write, whoever else has the room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_is_read_only_into_room_it_has() {
    Room::limit_process(limits(128 * KIB));
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "room-first", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, s.left(), to);
            let (frames, response) = answer_of_frames();
            let (event, _ended) = carried.serves(response).await;
            // One byte too little for a frame, whose size nobody knows yet.
            let full = others(FRAME_BYTES - (PLACE_BYTES - HEAD_BYTES) - 1);
            frames.send(frame(FRAME_BYTES)).await.unwrap();
            let mut read = Box::pin(until("the frame is read", || {
                frames.capacity() == frames.max_capacity()
            }));
            assert!(waits(&mut read).await, "a frame was read without room");
            assert_eq!(gate.taken(), (1, PLACE_BYTES), "it took some for nothing");
            drop(full);
            read.await;
            until("what is held is counted", || {
                gate.taken() == (1, HEAD_BYTES + FRAME_BYTES)
            })
            .await;
            assert_eq!(Room::process().held(), (1, HEAD_BYTES + FRAME_BYTES));
            drop((answer, event));
            nothing_left("the caller left").await;
            gated.open.send_replace(true);
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// Rules 4 and 5: a frame counts until the caller's body takes it, not until
/// it may go, and what the caller took is given back piece by piece.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_counts_until_the_callers_body_takes_it() {
    let f = fixture().await;
    on_gated(&f, "counted", move |_, gate| {
        Box::pin(async move {
            gate.base_settled();
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            let (event, _ended) = carried.serves(response).await;
            let Ok(Outcome::Served(response)) = answer.await else {
                panic!("the head was not sent")
            };
            for _ in 0..3 {
                frames.send(frame(FRAME_BYTES)).await.unwrap();
            }
            drop((frames, event));
            let held = |n: u64| move || Room::process().held() == (1, n * FRAME_BYTES);
            until("three frames are held", held(3)).await;
            assert_eq!(gate.taken(), (1, 3 * FRAME_BYTES));
            let mut body = response.into_body();
            for left in [2, 1] {
                body.frame().await.unwrap().unwrap();
                until("the frame that was taken is given back", held(left)).await;
                assert_eq!(gate.taken(), (1, left * FRAME_BYTES));
            }
            drop(body);
            nothing_left("the caller left with one frame to take").await;
        })
    })
    .await;
}

/// Rule 11: the words of an error are counted by their length, and end at
/// 3,840 bytes, in the middle of no letter. So they fit a place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_errors_words_are_counted_and_end_where_a_place_does() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "words", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            for (words, bytes) in [
                ("x".repeat(40), 40),
                ("x".to_owned() + &"é".repeat(9_000), WORDS - 1),
            ] {
                for guests in [true, false] {
                    let (to, mut answer) = oneshot::channel::<Outcome<NoBody>>();
                    let carried = carry(&gate, None, to);
                    if guests {
                        let words = words.clone();
                        assert!(carried.answer.send(Outcome::Failed(words)).is_ok());
                    } else {
                        drop(carried.answer);
                        let trapped = Ended::Trapped(words.clone());
                        assert!(carried.ended.send(Some(trapped)).is_ok());
                    }
                    drop(carried.room);
                    until("the words are counted", || {
                        gate.taken() == (1, HEAD_BYTES + bytes as u64)
                    })
                    .await;
                    assert!(waits(&mut answer).await, "told before the write");
                    gated.open.send_replace(true);
                    let told = match answer.await {
                        Ok(Outcome::Failed(told) | Outcome::Ended(Ended::Trapped(told))) => told,
                        _ => panic!("not the error"),
                    };
                    assert_eq!(told.len(), bytes);
                    assert!(words.starts_with(&told));
                    nothing_left("the words were told").await;
                    gated.open.send_replace(false);
                    write_settled(s).await;
                    capture(s).await;
                }
            }
            // What the guest puts into its error is cut before it waits.
            let long = || Some("y".repeat(60_000));
            let ErrorCode::InternalError(Some(cut)) = cut_code(ErrorCode::InternalError(long()))
            else {
                panic!("another error")
            };
            assert_eq!(cut.len(), WORDS);
            gated.open.send_replace(true);
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// An error that finds no room for its words waits for it in the line, with
/// nothing of its own, in the actor's name: the next event stands behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_without_a_place_stands_in_the_line_before_the_next_event() {
    Room::limit_process(limits(128 * KIB));
    let f = fixture().await;
    on_gated(&f, "words-wait", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let (to, mut answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, s.left(), to);
            carried.room.0.leaves();
            let full = others(0);
            // It called out, and traps when that returns.
            carried.room.0.ended_without(5);
            drop((carried.room, carried.answer));
            assert!(
                carried
                    .ended
                    .send(Some(Ended::Trapped("words".into())))
                    .is_ok()
            );
            assert_eq!(Room::process().waiting(), 1);
            assert!(waits(&mut answer).await, "told without room");
            let (mut to, _caller) = oneshot::channel::<()>();
            let mut next = Box::pin(s.place_at_gate(&gate, "start", &mut to));
            assert!(waits(&mut next).await);
            assert_eq!(Room::process().waiting(), 2);
            drop(full);
            assert!(matches!(
                answer.await,
                Ok(Outcome::Ended(Ended::Trapped(_)))
            ));
            drop(next.await.unwrap());
            nothing_left("both had their room").await;

            // One in the line when its hold ends does not wait for others.
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            carried.room.0.leaves();
            let full = others(0);
            write_settled(s).await;
            carried.room.0.ended_without(0);
            drop((carried.room, carried.answer));
            assert!(carried.ended.send(Some(Ended::NoResponse)).is_ok());
            s.drop_hold(Dropped::Failure);
            let told = tokio::time::timeout(Duration::from_secs(5), answer)
                .await
                .expect("it waits for the room of others");
            assert!(matches!(told, Ok(Outcome::Unknown)));
            drop(full);
            nothing_left("the hold ended").await;
            s.db = None;
        })
    })
    .await;
}

/// Rule 9: a body that waits for the end of its own event (it deleted its
/// actor, or stands in a transaction) is refused as soon as it finds no room
/// for its next frame, or has its 1 MiB: nothing else would end that wait.
/// What fits is held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_waits_for_its_own_events_end_is_refused_without_room() {
    Room::limit_process(limits(2 << 20));
    let f = fixture().await;
    on_gated(&f, "behind", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate.clone()));
            for reason in ["transaction", "delete"] {
                if reason == "transaction" {
                    sql(&mut host, "BEGIN").await;
                    sql(&mut host, "INSERT INTO t VALUES (1)").await;
                } else {
                    gate.deleting();
                }
                for full in [false, true] {
                    let before = cut(reason);
                    let (to, mut answer) = oneshot::channel::<Outcome<NoBody>>();
                    let carried = carry(&gate, None, to);
                    let (frames, response) = answer_of_frames();
                    let (event, _ended) = carried.serves(response).await;
                    // Room for one small frame, or for its 1 MiB and more.
                    let taken = full.then(|| others(KIB));
                    frames.send(frame(2 * KIB)).await.unwrap();
                    until("a frame that fits is read", || {
                        Room::process().held() == (1, HEAD_BYTES + 2 * KIB)
                    })
                    .await;
                    let writes = async { while frames.send(frame(FRAME_BYTES)).await.is_ok() {} };
                    tokio::time::timeout(Duration::from_secs(5), writes)
                        .await
                        .expect("the body stands, and its event with it");
                    assert_eq!(cut(reason), before + 1);
                    let (_, most) = Room::process().most();
                    assert!(most <= 2 << 20, "{most}");
                    if !full {
                        assert!(Room::process().most().0 > BODY_BYTES - FRAME_BYTES);
                    }
                    assert!(waits(&mut answer).await, "told before the event's end");
                    drop((answer, event, taken));
                    nothing_left("the caller left").await;
                }
                if reason == "transaction" {
                    sql(&mut host, "COMMIT").await;
                }
            }
            s.db = host.db.take();
        })
    })
    .await;
}

/// The same with the head gone before the delete was asked for: the body
/// breaks off, and the error says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_began_before_its_own_delete_breaks_off_without_room() {
    Room::limit_process(limits(128 * KIB));
    let f = fixture().await;
    on_gated(&f, "began", move |_, gate| {
        Box::pin(async move {
            gate.base_settled();
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            let (event, _ended) = carried.serves(response).await;
            let Ok(Outcome::Served(response)) = answer.await else {
                panic!("the head was not sent")
            };
            gate.deleting();
            let full = others(0);
            let writes = async { while frames.send(frame(FRAME_BYTES)).await.is_ok() {} };
            tokio::time::timeout(Duration::from_secs(5), writes)
                .await
                .expect("the body stands, and its event with it");
            let mut body = response.into_body();
            let said = format!("{:?}", body.frame().await.unwrap().unwrap_err());
            assert!(said.contains("its actor's delete"), "{said}");
            assert!(body.frame().await.is_none());
            drop((event, full));
            nothing_left("the body broke off").await;
        })
    })
    .await;
}

/// Rule 10: a body that may go and that nobody takes breaks off after its
/// time. One whose reader is slow but reads does not, and neither does one
/// that waits for the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_may_go_and_is_not_taken_in_time_breaks_off() {
    Room::limit_process(GatedRoomLimits {
        reader: Duration::from_millis(400),
        ..GatedRoomLimits::default()
    });
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "reader", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let begins = async || {
                let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
                let carried = carry(&gate, None, to);
                let (frames, response) = answer_of_frames();
                let (event, _ended) = carried.serves(response).await;
                let Ok(Outcome::Served(response)) = answer.await else {
                    panic!("the head was not sent")
                };
                (event, frames, response.into_body())
            };
            let (event, frames, mut body) = begins().await;
            // It reads, each time well in time, for longer than that time.
            for _ in 0..8 {
                frames.send(frame(KIB)).await.unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
                body.frame().await.unwrap().unwrap();
            }
            // Nothing is there for it: no time runs.
            tokio::time::sleep(Duration::from_millis(600)).await;
            // What waits for the bucket cannot be taken: none runs either.
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            frames.send(frame(KIB)).await.unwrap();
            assert!(
                !waits(&mut Box::pin(until("held", || {
                    Room::process().held().1 == KIB
                })))
                .await
            );
            tokio::time::sleep(Duration::from_millis(600)).await;
            assert_eq!(cut("reader"), 0);
            gated.open.send_replace(true);
            body.frame().await.unwrap().unwrap();
            // And now the caller stands.
            frames.send(frame(FRAME_BYTES)).await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), frames.closed())
                .await
                .expect("it is held for as long as the caller stays");
            assert_eq!(cut("reader"), 1);
            assert!(body.frame().await.unwrap().is_err(), "the body looks whole");
            assert!(body.frame().await.is_none());
            drop(event);
            nothing_left("the body broke off").await;
            assert_eq!(s.flush_to_barrier(None).await, Some(Barrier::Flushed));
        })
    })
    .await;
}

/// Rule 10: nor does a body whose reader takes piece after piece, however far
/// behind the guest it stays: there is always something that waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_that_never_catches_up_but_reads_on_keeps_its_body() {
    Room::limit_process(GatedRoomLimits {
        reader: Duration::from_millis(400),
        ..GatedRoomLimits::default()
    });
    let f = fixture().await;
    on_gated(&f, "behind", move |_, gate| {
        Box::pin(async move {
            gate.base_settled();
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, None, to);
            let (frames, response) = answer_of_frames();
            let (event, _ended) = carried.serves(response).await;
            let Ok(Outcome::Served(response)) = answer.await else {
                panic!("the head was not sent")
            };
            let mut body = response.into_body();
            let guest =
                tokio::spawn(async move { while frames.send(frame(FRAME_BYTES)).await.is_ok() {} });
            for n in 0..30 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let piece = body.frame().await.unwrap();
                assert!(piece.is_ok(), "cut after {n} pieces, each taken in time");
            }
            assert_eq!(cut("reader"), 0);
            // Once it takes nothing more, its time runs out as anybody's.
            tokio::time::timeout(Duration::from_secs(5), guest)
                .await
                .expect("it is held for as long as the caller stays")
                .unwrap();
            assert_eq!(cut("reader"), 1);
            drop((body, event));
            nothing_left("the body broke off").await;
        })
    })
    .await;
}

/// Rule 7: an actor at its number of answers, whose next event waits for one
/// of them to end, lets them end: a body needs room to be read to its end, and
/// the event that waits must not keep it from that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_end_while_their_actors_next_event_waits_for_one_of_them() {
    Room::limit_process(GatedRoomLimits {
        process: 256 * KIB,
        answers: 2,
        ..GatedRoomLimits::default()
    });
    let f = fixture().await;
    on_gated(&f, "at-its-number", move |_, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut answers = Vec::new();
            for _ in 0..2 {
                let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
                let carried = carry(&gate, None, to);
                let (frames, response) = answer_of_frames();
                let (event, _ended) = carried.serves(response).await;
                let Ok(Outcome::Served(response)) = answer.await else {
                    panic!("the head was not sent")
                };
                answers.push((event, frames, response.into_body()));
            }
            // Too little for a piece, so no end is read.
            let full = others(12 * KIB);
            let mut bodies = Vec::new();
            for (event, frames, body) in answers {
                drop((event, frames));
                bodies.push(body);
            }
            let mut next = Box::pin(gate.ask_place(PLACE_BYTES, "start"));
            assert!(waits(&mut next).await, "a third answer of two");
            drop(full);
            let place = tokio::time::timeout(Duration::from_secs(5), next)
                .await
                .expect("the event waits for answers that wait for it");
            for body in &mut bodies {
                assert!(body.frame().await.is_none(), "the body is whole");
            }
            drop((place, bodies));
            nothing_left("all of it ended").await;
        })
    })
    .await;
}

/// The guest's response, as it stands in its event's table.
fn response_of(
    host: &mut ActorHost,
    header: usize,
) -> Result<
    wasmtime::component::Resource<wasmtime_wasi_http::p2::types::HostOutgoingResponse>,
    ErrorCode,
> {
    let mut map = hyper::HeaderMap::new();
    map.insert("x-large", "h".repeat(header).parse().unwrap());
    let mut headers = wasmtime_wasi_http::FieldMap::new_mutable(1 << 20);
    for (name, value) in &map {
        let set = headers.append_raw(name.clone(), value.clone());
        assert!(set.is_ok());
    }
    Ok(host
        .table
        .push(wasmtime_wasi_http::p2::types::HostOutgoingResponse {
            status: hyper::StatusCode::OK,
            headers,
            body: None,
        })
        .unwrap())
}

/// Gives the event of `host` the room of `event`.
fn has_room(host: &mut ActorHost, event: &EventRoom) {
    host.batched.as_mut().unwrap().room = Some(event.0.clone());
}

/// Rule 3: a head larger than its place waits in `response-outparam.set`
/// for all of it, if it is not free, and has nothing meanwhile. What is on
/// its way to the bucket is captured for while it waits, in an open
/// transaction too, or the room it waits for might never come.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_larger_than_its_place_waits_without_one() {
    Room::limit_process(limits(128 * KIB));
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "large-head", move |s, gate| {
        Box::pin(async move {
            gated.open.send_replace(false);
            write_settled(s).await;
            capture(s).await;
            gated.upload_at_the_gate().await;
            let second = write_settled(s).await;
            s.batched_replica()
                .unwrap()
                .lock()
                .await
                .set_snapshot_bytes(1);
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let event = carry(&gate, s.left(), to);
            let mut host = host_of(s, Some(gate.clone()));
            has_room(&mut host, &event.room);
            // Free: it grows, and waits for nothing.
            let small = response_of(&mut host, 8 * 1024);
            host.room_to_answer(small).await.unwrap();
            let head = HEAD_BYTES + 7 + 8 * KIB;
            assert_eq!(gate.taken(), (1, head));
            drop((event.answer, event.ended, event.room, answer));
            nothing_left("its event was cut before it was sent").await;

            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let event = carry(&gate, None, to);
            has_room(&mut host, &event.room);
            sql(&mut host, "BEGIN").await;
            sql(&mut host, "INSERT INTO t VALUES (1)").await;
            let full = others(KIB);
            let large = response_of(&mut host, 8 * 1024);
            {
                let mut set = Box::pin(host.room_to_answer(large));
                assert!(waits(&mut set).await, "there was no room");
                assert_eq!(gate.taken(), (0, 0), "it waits with its place");
                gated.open.send_replace(true);
                let told = async {
                    tokio::select! {
                        _ = &mut set => panic!("there was no room"),
                        opened = gate.wait(second) => opened.unwrap(),
                    }
                };
                tokio::time::timeout(Duration::from_secs(10), told)
                    .await
                    .expect("nobody captured what was left to the mailbox");
                drop(full);
                tokio::time::timeout(Duration::from_secs(5), set)
                    .await
                    .expect("not woken")
                    .unwrap();
            }
            assert_eq!(gate.taken(), (1, head));
            assert_eq!(Room::process().held(), (1, head));
            sql(&mut host, "COMMIT").await;
            drop((event.room, event.answer, event.ended, answer));
            nothing_left("the caller left").await;
            s.db = host.db.take();
        })
    })
    .await;
}

/// Rule 6, at every function of the waiting side, a call to an actor or
/// not: once the bucket has the commits before it the event has no place,
/// and has one again where it answers. One that is refused (in a
/// transaction) left nothing, and keeps its place until it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_way_out_gives_the_place_back_and_the_answer_takes_one() {
    let f = fixture().await;
    on_gated(&f, "ways-room", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate.clone()));
            let mut outs = 0;
            for &(interface, function, way) in TABLE {
                if !Way::waits(way) || function == wasmkeep_wit::ways_out::ALL {
                    continue;
                }
                outs += 1;
                let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
                let event = carry(&gate, None, to);
                has_room(&mut host, &event.room);
                sql(&mut host, "BEGIN").await;
                assert!(host.leaving(interface, function).await.is_err());
                assert_eq!(gate.taken(), (1, PLACE_BYTES), "{interface} {function}");
                sql(&mut host, "INSERT INTO t VALUES (1)").await;
                sql(&mut host, "COMMIT").await;
                host.leaving(interface, function).await.unwrap();
                assert_eq!(gate.taken(), (0, 0), "{interface} {function}");
                // A second one, without any.
                host.leaving(interface, function).await.unwrap();
                assert_eq!(gate.taken(), (0, 0), "{interface} {function}");
                let response = response_of(&mut host, 10);
                host.room_to_answer(response).await.unwrap();
                assert_eq!(gate.taken(), (1, PLACE_BYTES), "{interface} {function}");
                // And one after the answer leaves what is held.
                host.leaving(interface, function).await.unwrap();
                assert_eq!(gate.taken(), (1, HEAD_BYTES + 17), "{interface} {function}");
                drop((event.room, event.answer, event.ended, answer));
                nothing_left(function).await;
            }
            assert!(outs > 3, "{outs} ways out: this shows nothing");
            s.db = host.db.take();
        })
    })
    .await;
}

/// A place leaks nowhere and is given back once, in whatever order the
/// event, its answer, its caller and its hold end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn however_an_answer_ends_all_its_room_is_given_back_once() {
    Room::limit_process(limits(256 * KIB));
    for how in [
        "not started",
        "cut before its answer",
        "trapped with its head counted",
        "its caller left before it answered",
        "its caller left before the head went",
        "its caller left with the body",
        "the event ended after the caller left",
        "the upload failed",
        "the hold ended",
        "the hold ended with the body begun",
        "nobody told how it ended",
        "cut while it waited for room",
    ] {
        let f = fixture().await;
        let gated = Arc::clone(&f.gated);
        on_gated(&f, "ends", move |s, gate| {
            Box::pin(async move {
                gate.base_settled();
                if how == "not started" {
                    let place = gate.try_place(PLACE_BYTES).unwrap();
                    let room = AnswerRoom::new(gate.clone(), place);
                    drop(EventRoom(room.clone()));
                    assert_eq!(gate.taken(), (0, 0), "{how}");
                    drop(room);
                    return nothing_left(how).await;
                }
                let begun = how == "the hold ended with the body begun"
                    || how == "its caller left with the body";
                if !begun {
                    gated
                        .fails
                        .store(how == "the upload failed", Ordering::SeqCst);
                    gated.open.send_replace(false);
                    write_settled(s).await;
                    capture(s).await;
                }
                let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
                let carried = carry(&gate, s.left(), to);
                match how {
                    "cut before its answer" => {
                        carried.room.0.ended_without(0);
                        drop((carried.room, carried.answer));
                        assert!(carried.ended.send(Some(Ended::NoResponse)).is_ok());
                        gated.open.send_replace(true);
                        assert!(answer.await.is_ok());
                    }
                    "nobody told how it ended" => {
                        drop((carried.room, carried.answer, carried.ended));
                        assert!(answer.await.is_err());
                    }
                    "trapped with its head counted" => {
                        carried.room.0.room_to_answer(Some(70 * KIB), || {}).await;
                        assert_eq!(gate.taken(), (1, 70 * KIB));
                        carried.room.0.ended_without(3);
                        assert_eq!(gate.taken(), (1, PLACE_BYTES));
                        drop((carried.room, carried.answer));
                        assert_eq!(gate.taken(), (1, HEAD_BYTES + 3));
                        let ended = Ended::Trapped("abc".into());
                        assert!(carried.ended.send(Some(ended)).is_ok());
                        gated.open.send_replace(true);
                        assert!(answer.await.is_ok());
                    }
                    "its caller left before it answered" => {
                        drop(answer);
                        until("the carrier ended", || gate.taken() == (0, 0)).await;
                        carried.room.0.room_to_answer(Some(70 * KIB), || {}).await;
                        assert_eq!(gate.taken(), (0, 0));
                        drop(carried);
                    }
                    "cut while it waited for room" => {
                        let full = others(0);
                        {
                            let mut set =
                                Box::pin(carried.room.0.room_to_answer(Some(70 * KIB), || {}));
                            assert!(waits(&mut set).await);
                            assert_eq!(Room::process().waiting(), 1);
                        }
                        assert_eq!(Room::process().waiting(), 0);
                        drop((full, carried, answer));
                    }
                    _ => {
                        let (frames, response) = answer_of_frames();
                        let (event, _ended) = carried.serves(response).await;
                        frames.send(frame(9 * KIB)).await.unwrap();
                        let held = if begun { 0 } else { HEAD_BYTES } + 9 * KIB;
                        until("the body is held", || Room::process().held().1 == held).await;
                        match how {
                            "its caller left before the head went" => {
                                drop((event, answer));
                            }
                            "the event ended after the caller left" => {
                                drop(answer);
                                until("the carrier ended", || gate.taken() == (0, 0)).await;
                                drop(event);
                            }
                            "its caller left with the body" => {
                                let body = answer.await;
                                drop((body, event));
                            }
                            "the hold ended with the body begun" => {
                                let Ok(Outcome::Served(response)) = answer.await else {
                                    panic!("the head was not sent")
                                };
                                gated.open.send_replace(false);
                                write_settled(s).await;
                                frames.send(frame(KIB)).await.unwrap();
                                until("both are held", || Room::process().held().1 == 10 * KIB)
                                    .await;
                                drop(event);
                                s.drop_hold(Dropped::Failure);
                                let mut body = response.into_body();
                                assert!(body.frame().await.unwrap().is_ok());
                                assert!(body.frame().await.unwrap().is_err());
                            }
                            how => {
                                drop(event);
                                if how == "the hold ended" {
                                    s.drop_hold(Dropped::Failure);
                                }
                                gated.open.send_replace(true);
                                let told = tokio::time::timeout(Duration::from_secs(30), answer);
                                assert!(matches!(told.await.unwrap(), Ok(Outcome::Unknown)));
                            }
                        }
                    }
                }
                nothing_left(how).await;
                assert_eq!(gate.taken(), (0, 0), "{how}");
                gated.open.send_replace(true);
                s.db = None;
            })
        })
        .await;
    }
}

/// A clean stop whose time is over as an event's turn comes: nothing of the
/// guest runs any more, a start function neither, and the caller is told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_whose_turn_comes_after_a_stops_end_is_told_as_not_run() {
    let f = fixture().await;
    on_gated(&f, "stops", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let ran = Arc::clone(&started);
            starts_with(s, move |_| {
                ran.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            });
            let cluster = s.cluster.as_ref().unwrap();
            cluster.stop_by(tokio::time::Instant::now());
            let (to, answer) = oneshot::channel::<Outcome<NoBody>>();
            let request = hyper::Request::new(NoBody::new());
            let ended = Box::pin(s.request(request, to, Arc::from(Vec::new()))).await;
            assert!(ended.is_none());
            let told = match answer.await.unwrap() {
                Outcome::Refused(why) => why.cause.label().to_owned(),
                Outcome::Failed(why) => format!("failed: {why}"),
                Outcome::Unknown => "unknown".to_owned(),
                _ => "another answer".to_owned(),
            };
            assert_eq!(told, "stopping");
            assert!(!started.load(Ordering::SeqCst), "a start function ran");
        })
    })
    .await;
    nothing_left("the event did not run").await;
}

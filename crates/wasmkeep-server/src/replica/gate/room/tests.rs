//! The books of the room (ADR 0067, amendment of 2027-01-01, rules 1, 5
//! and 7).

#![allow(clippy::unwrap_used)] // test code

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;

use super::{Limits, Own, Place, PlaceAsked, Room};

const KIB: u64 = 1 << 10;

fn room(process: u64, actor: u64, answers: usize) -> Arc<Room> {
    Room::new(Limits {
        process: process * KIB,
        actor: actor * KIB,
        answers,
        ..Limits::default()
    })
}

fn asks(room: &Arc<Room>, own: &Arc<Own>, kib: u64) -> PlaceAsked {
    room.ask(own, kib * KIB, "head")
}

fn given(asked: &mut PlaceAsked) -> Option<Place> {
    asked.now_or_never()
}

/// Many at once, each of which takes, grows, settles, waits, leaves its
/// wait and gives back: neither the process nor any actor is ever over, and
/// at the end nothing is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn what_is_taken_is_never_over_whatever_takes_it() {
    let room = room(256, 64, 9);
    let owns: Vec<Arc<Own>> = (0..8).map(|_| Arc::default()).collect();
    let mut all = tokio::task::JoinSet::new();
    for taker in 0..64_usize {
        let (room, own) = (Arc::clone(&room), Arc::clone(&owns[taker % 8]));
        all.spawn(async move {
            for round in 0..300_u64 {
                let n = (taker as u64 * 31 + round * 17) % 50 + 1;
                let place = match room.try_place(&own, n * KIB) {
                    Some(place) => Some(place),
                    None if round % 3 == 0 => {
                        // Some of these waits are dropped, as an event that
                        // is cut drops them, granted or not.
                        let asked = asks(&room, &own, n);
                        tokio::time::timeout(Duration::from_micros(n * 10), asked)
                            .await
                            .ok()
                    }
                    None => Some(asks(&room, &own, n).await),
                };
                let (answers, bytes) = own.taken();
                assert!(bytes <= 64 * KIB && answers <= 9, "{answers} {bytes}");
                let Some(mut place) = place else { continue };
                if place.grow(60 * KIB) {
                    assert_eq!(place.bytes(), 60 * KIB);
                }
                tokio::task::yield_now().await;
                place.settle(n * KIB / 2);
                tokio::task::yield_now().await;
            }
        });
    }
    let all = async {
        while let Some(done) = all.join_next().await {
            done.unwrap()
        }
    };
    tokio::time::timeout(Duration::from_secs(60), all)
        .await
        .expect("some wait never ended");
    let (_, most) = room.most();
    assert!(most <= 256 * KIB, "{most} bytes were taken");
    assert!(most > 192 * KIB, "{most} bytes at most: this shows nothing");
    assert_eq!((room.taken(), room.waiting()), (0, 0));
    for own in &owns {
        assert_eq!(own.taken(), (0, 0));
    }
}

/// Who asked first is served first, a large one too, and one that waits for
/// its own actor's room holds up that actor alone.
#[test]
fn room_is_given_in_the_order_asked() {
    let room = room(64, 40, 100);
    let (a, b, c) = (Arc::default(), Arc::default(), Arc::default());
    let held = room.try_place(&a, 40 * KIB).unwrap();
    let other = room.try_place(&b, 24 * KIB).unwrap();
    let mut own_full = asks(&room, &a, 4);
    let mut large = asks(&room, &c, 30);
    let mut small = asks(&room, &b, 4);
    let mut later = asks(&room, &a, 1);
    // 24 KiB free: too little for the large one, which is next, since the
    // first waits for its own actor.
    drop(other);
    assert!(given(&mut own_full).is_none());
    assert!(given(&mut large).is_none());
    assert!(given(&mut small).is_none(), "it passed the one before it");
    drop(held);
    let first = given(&mut own_full).expect("the first is first");
    let second = given(&mut large).expect("then the large one");
    let third = given(&mut small).expect("then the small one");
    let last = given(&mut later).expect("and the last");
    assert_eq!(room.taken(), (4 + 30 + 4 + 1) * KIB);
    drop((first, second, third, last));
    assert_eq!(room.taken(), 0);

    // An actor that is full of its own, and its second waiter, hold up
    // nobody else.
    let held = room.try_place(&a, 39 * KIB).unwrap();
    let mut first = asks(&room, &a, 4);
    let mut second = asks(&room, &a, 1);
    let mut other = asks(&room, &b, 4);
    assert!(given(&mut other).is_some(), "another actor's room is free");
    assert!(given(&mut first).is_none());
    assert!(
        given(&mut second).is_none(),
        "it passed its own actor's first"
    );
    drop(held);
    assert!(given(&mut first).is_some() && given(&mut second).is_some());
}

/// What is free now is not taken by a try while somebody waits for it: a
/// new event's place, and a body that grows, stand behind.
#[test]
fn a_try_passes_nobody_who_waits() {
    let room = room(64, 64, 100);
    let (a, b, c) = (Arc::default(), Arc::default(), Arc::default());
    let mut held = room.try_place(&a, 40 * KIB).unwrap();
    let mut waits = asks(&room, &b, 30);
    assert!(given(&mut waits).is_none());
    assert!(room.try_place(&c, KIB).is_none(), "a try passed a waiter");
    assert!(!held.grow(41 * KIB), "a body passed a waiter");
    assert_eq!(held.bytes(), 40 * KIB);
    held.settle(30 * KIB);
    let place = given(&mut waits).expect("there is room");
    assert!(held.grow(31 * KIB) && room.try_place(&c, KIB).is_some());
    drop(place);

    // One that waits for its own actor's: that actor's new places alone
    // stand.
    held.settle(0);
    assert!(held.grow(64 * KIB - 2 * KIB));
    let mut waits = asks(&room, &a, 4);
    assert!(given(&mut waits).is_none());
    assert!(room.try_place(&a, KIB).is_none(), "passed its own actor's");
    assert!(room.try_place(&b, KIB).is_some(), "another actor's may");
}

/// But an answer that is there grows past one that waits for its own actor's:
/// that one may wait for this answer's end.
#[test]
fn an_answer_grows_past_its_own_actors_next() {
    let room = room(64, 64, 1);
    let a = Arc::default();
    let mut held = room.try_place(&a, 0).unwrap();
    let mut next = asks(&room, &a, 4);
    assert!(given(&mut next).is_none(), "a second answer of one");
    assert!(held.grow(32 * KIB), "it waits for what waits for it");
    held.settle(0);
    assert!(given(&mut next).is_none());
    drop(held);
    assert!(given(&mut next).is_some());
    assert_eq!((room.taken(), room.waiting()), (0, 0));
}

/// A wait that is dropped leaves the line to those behind it, and gives
/// back what it was granted and never took.
#[test]
fn a_wait_that_is_dropped_loses_nothing_and_wakes_the_next() {
    for granted in [false, true] {
        let room = room(64, 200, 100);
        let (a, b): (Arc<Own>, Arc<Own>) = (Arc::default(), Arc::default());
        let held = room.try_place(&a, 64 * KIB).unwrap();
        let large = asks(&room, &a, 60);
        let mut next = asks(&room, &b, 10);
        let woken = Arc::new(Woken::default());
        let waker = std::task::Waker::from(Arc::clone(&woken));
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(std::pin::Pin::new(&mut next).poll(&mut cx).is_pending());
        let mut held = Some(held);
        if granted {
            // The large one has its room now, and was not polled since.
            held = None;
            assert_eq!(room.taken(), 60 * KIB);
        } else {
            held.as_mut().unwrap().settle(50 * KIB);
        }
        assert!(!woken.0.load(std::sync::atomic::Ordering::SeqCst));
        drop(large);
        assert!(
            woken.0.load(std::sync::atomic::Ordering::SeqCst),
            "granted {granted}: the next was not woken"
        );
        let place = given(&mut next).expect("its turn");
        assert_eq!(a.taken().0, usize::from(held.is_some()));
        drop((place, held));
        assert_eq!((room.taken(), room.waiting()), (0, 0), "granted {granted}");
        assert_eq!((a.taken(), b.taken()), ((0, 0), (0, 0)));
    }
}

#[derive(Default)]
struct Woken(std::sync::atomic::AtomicBool);

impl std::task::Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Both or neither: an actor that is full takes nothing of the process's
/// room, and the other way round. A place's drop gives back all of it, its
/// answer too, whatever it settled to before.
#[test]
fn a_place_is_in_both_or_in_neither_and_its_drop_gives_all_back() {
    let room = room(64, 40, 2);
    let (a, b): (Arc<Own>, Arc<Own>) = (Arc::default(), Arc::default());
    let mut one = room.try_place(&a, 30 * KIB).unwrap();
    assert!(!one.grow(41 * KIB), "over its actor's");
    assert_eq!((room.taken(), a.taken()), (30 * KIB, (1, 30 * KIB)));
    let mut two = room.try_place(&b, 30 * KIB).unwrap();
    assert!(!two.grow(35 * KIB), "over the process's");
    assert_eq!((room.taken(), b.taken()), (60 * KIB, (1, 30 * KIB)));
    let more = room.try_place(&a, 0).unwrap();
    assert!(room.try_place(&a, 0).is_none(), "a third answer of two");
    one.settle(7 * KIB);
    assert_eq!((room.taken(), a.taken()), (37 * KIB, (2, 7 * KIB)));
    one.settle(9 * KIB);
    assert_eq!(one.bytes(), 7 * KIB, "a settlement takes nothing");
    drop((one, more));
    assert_eq!((room.taken(), a.taken()), (30 * KIB, (0, 0)));
    drop(two);
    assert_eq!((room.taken(), b.taken()), (0, (0, 0)));
}

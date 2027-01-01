//! A pinned actor ([`Mailboxes::pin`]) stays resident: its idle timeout
//! does not drop its state, an eviction never chooses it (a waiter for a
//! slot goes on to another actor, in its own mailbox set or in another
//! member of a shared pool), and its events still run. Once the pin goes,
//! the idle timeout drops it as before.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::time::Duration;

use wasmkeep_runtime::{ActorAddress, BoxError, MailboxConfig, Mailboxes, ResidentPool};

fn addr(name: &str) -> ActorAddress {
    ActorAddress::new("t", "c", name).unwrap()
}

/// A state that counts itself live, by name.
struct Live(Arc<std::sync::Mutex<Vec<String>>>, String);

impl Drop for Live {
    fn drop(&mut self) {
        let mut live = self.0.lock().unwrap();
        let at = live.iter().position(|n| *n == self.1).unwrap();
        live.remove(at);
    }
}

type Names = Arc<std::sync::Mutex<Vec<String>>>;

fn mailboxes(idle: Duration, max_resident: usize) -> (Mailboxes<Live>, Names) {
    let live: Names = Arc::default();
    let l = Arc::clone(&live);
    let m = Mailboxes::new(
        MailboxConfig {
            idle_timeout: idle,
            max_resident,
            ..MailboxConfig::default()
        },
        move |address: ActorAddress| {
            let l = Arc::clone(&l);
            async move {
                l.lock().unwrap().push(address.name().to_owned());
                Ok::<_, BoxError>(Live(l, address.name().to_owned()))
            }
        },
    );
    (m, live)
}

fn touch(_: &mut Live) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
    Box::pin(async {})
}

/// A job that says it runs, then holds its actor busy until `held`.
fn hold(
    running: tokio::sync::oneshot::Sender<()>,
    held: tokio::sync::oneshot::Receiver<()>,
) -> impl for<'a> FnOnce(
    &'a mut Live,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    move |_| {
        Box::pin(async move {
            let _ = running.send(());
            let _ = held.await;
        })
    }
}

fn is_live(live: &Names, name: &str) -> bool {
    live.lock().unwrap().iter().any(|n| n == name)
}

/// Waits until a drop step has started (`steps` counts them), 10 s at
/// most: the step itself says so, no sleep stands for it.
async fn in_step(steps: &mut tokio::sync::watch::Receiver<u32>) {
    tokio::time::timeout(Duration::from_secs(10), steps.wait_for(|n| *n > 0))
        .await
        .expect("the drop step never started")
        .unwrap();
}

/// Waits until `cond` holds, 10 s at most.
async fn within(what: &str, cond: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !cond() {
        assert!(started.elapsed() < Duration::from_secs(10), "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_actor_outlives_its_idle_timeout_and_runs_events() {
    let (m, live) = mailboxes(Duration::from_millis(50), 16);
    m.submit(&addr("a"), touch).await.unwrap();
    let pin = m.pin(&addr("a")).expect("resident");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(is_live(&live, "a"), "dropped while pinned");
    // Its events run on the same state.
    m.submit_if_resident(&addr("a"), touch).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_live(&live, "a"));
    drop(pin);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!is_live(&live, "a"), "kept after the pin went");
    assert!(m.pin(&addr("a")).is_none(), "nothing to pin once gone");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiter_evicts_another_actor_than_the_pinned_one() {
    let (m, live) = mailboxes(Duration::from_secs(60), 2);
    m.submit(&addr("old"), touch).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    m.submit(&addr("new"), touch).await.unwrap();
    // The least recently active, but pinned.
    let _pin = m.pin(&addr("old")).expect("resident");
    let started = std::time::Instant::now();
    m.submit_wait(&addr("x"), Duration::from_secs(5), touch)
        .await
        .expect("a slot");
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "waited {:?}",
        started.elapsed()
    );
    assert!(is_live(&live, "old"), "the pinned one evicted");
    assert!(!is_live(&live, "new"));
    assert!(is_live(&live, "x"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_actor_is_not_evicted_when_it_is_the_only_one() {
    let (m, live) = mailboxes(Duration::from_secs(60), 1);
    m.submit(&addr("a"), touch).await.unwrap();
    let pin = m.pin(&addr("a")).expect("resident");
    let waited = m
        .submit_wait(&addr("x"), Duration::from_millis(300), touch)
        .await;
    assert!(waited.is_err(), "refused while the only resident is pinned");
    assert!(is_live(&live, "a"));
    // Unpinned, the next waiter evicts it.
    drop(pin);
    m.submit_wait(&addr("x"), Duration::from_secs(5), touch)
        .await
        .expect("a slot once unpinned");
    assert!(!is_live(&live, "a"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pools_waiter_goes_on_to_another_members_actor() {
    let pool = ResidentPool::new(2);
    let (a, a_live) = mailboxes(Duration::from_secs(60), 16);
    let (b, b_live) = mailboxes(Duration::from_secs(60), 16);
    a.join_pool(&pool, Some(0));
    b.join_pool(&pool, Some(0));
    a.submit(&addr("old"), touch).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    b.submit(&addr("new"), touch).await.unwrap();
    let _pin = a.pin(&addr("old")).expect("resident");
    let started = std::time::Instant::now();
    a.submit_wait(&addr("x"), Duration::from_secs(5), touch)
        .await
        .expect("a slot");
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "waited {:?}",
        started.elapsed()
    );
    assert!(is_live(&a_live, "old"), "the pinned one evicted");
    assert!(!is_live(&b_live, "new"));
}

/// The other member's only candidate is busy with an event when the
/// waiter finds the pool full (`submit` answers before its actor is idle
/// again, so this is what the test above can meet on a slow runner): the
/// event's end must wake the waiter, which then evicts that actor, well
/// before its own limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pools_waiter_is_woken_when_another_members_actor_goes_idle() {
    let pool = ResidentPool::new(2);
    let (a, a_live) = mailboxes(Duration::from_secs(60), 16);
    let (b, b_live) = mailboxes(Duration::from_secs(60), 16);
    a.join_pool(&pool, Some(0));
    b.join_pool(&pool, Some(0));
    a.submit(&addr("old"), touch).await.unwrap();
    let _pin = a.pin(&addr("old")).expect("resident");
    // "new" runs an event until `release` is sent.
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let (running, started) = tokio::sync::oneshot::channel::<()>();
    let busy = tokio::spawn(b.submit(&addr("new"), hold(running, held)));
    started.await.unwrap();
    let tried = a.tries();
    let waiter = {
        let a = a.clone();
        tokio::spawn(async move {
            a.submit_wait(&addr("x"), Duration::from_secs(10), touch)
                .await
                .expect("a slot before the limit");
            std::time::Instant::now()
        })
    };
    // Parked: it found the pool full and nothing idle to evict.
    within("the waiter tried", || a.tries() > tried).await;
    assert!(!waiter.is_finished(), "admitted while the pool is full");
    let released = std::time::Instant::now();
    release.send(()).unwrap();
    busy.await.unwrap().unwrap();
    let admitted = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("woken by the other member's actor going idle")
        .unwrap();
    assert!(admitted - released < Duration::from_secs(1));
    assert!(is_live(&a_live, "old") && is_live(&a_live, "x"));
    assert!(!is_live(&b_live, "new"));
}

/// A caller waiting for the slot of the one resident, pinned and idle.
async fn waiter_parked(m: &Mailboxes<Live>) -> tokio::task::JoinHandle<std::time::Instant> {
    let waiter = {
        let m = m.clone();
        tokio::spawn(async move {
            m.submit_wait(&addr("b"), Duration::from_secs(10), touch)
                .await
                .expect("a slot before the limit");
            std::time::Instant::now()
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiter.is_finished(),
        "admitted while the only resident is pinned"
    );
    waiter
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_pin_going_wakes_a_waiter_parked_in_its_set() {
    // The idle timeout is past the waiter's limit: only the pin's drop can
    // wake it in time.
    let (m, live) = mailboxes(Duration::from_secs(60), 1);
    m.submit(&addr("a"), touch).await.unwrap();
    let pin = m.pin(&addr("a")).expect("resident");
    let waiter = waiter_parked(&m).await;
    let unpinned = std::time::Instant::now();
    drop(pin);
    let admitted = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("woken by the pin's drop")
        .unwrap();
    assert!(admitted - unpinned < Duration::from_secs(1));
    assert!(!is_live(&live, "a") && is_live(&live, "b"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_pin_going_wakes_a_waiter_parked_in_another_member_of_the_pool() {
    let pool = ResidentPool::new(1);
    let (a, a_live) = mailboxes(Duration::from_secs(60), 16);
    let (b, b_live) = mailboxes(Duration::from_secs(60), 16);
    a.join_pool(&pool, Some(0));
    b.join_pool(&pool, Some(0));
    a.submit(&addr("a"), touch).await.unwrap();
    let pin = a.pin(&addr("a")).expect("resident");
    let waiter = waiter_parked(&b).await;
    let unpinned = std::time::Instant::now();
    drop(pin);
    let admitted = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("woken by the pin's drop")
        .unwrap();
    assert!(admitted - unpinned < Duration::from_secs(1));
    assert!(!is_live(&a_live, "a") && is_live(&b_live, "b"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_last_of_two_pins_going_lets_the_actor_be_evicted() {
    let (m, live) = mailboxes(Duration::from_secs(60), 1);
    m.submit(&addr("a"), touch).await.unwrap();
    let (first, second) = (m.pin(&addr("a")).unwrap(), m.pin(&addr("a")).unwrap());
    let waiter = waiter_parked(&m).await;
    drop(first);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiter.is_finished(), "admitted with a pin still held");
    assert!(is_live(&live, "a"));
    drop(second);
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("woken by the last pin's drop")
        .unwrap();
    assert!(!is_live(&live, "a"));
}

/// The actor's task does not run between these calls (one thread): an
/// event, the eviction and the hibernation all land before it sees any.
/// It runs the event first, and the two wake-ups of its `evict` coalesce
/// into one: the hibernation must not be taken for the eviction.
#[tokio::test(flavor = "current_thread")]
async fn a_hibernation_asked_with_an_eviction_is_kept_until_the_pin_goes() {
    let (m, live) = mailboxes(Duration::from_secs(60), 1);
    m.submit(&addr("a"), touch).await.unwrap();
    let event = m.submit_if_resident(&addr("a"), touch);
    // Queued at once: the full set evicts "a" (idle, not pinned yet).
    let waiter = m.submit_wait(&addr("b"), Duration::from_millis(300), touch);
    m.hibernate(&addr("a"));
    let pin = m.pin(&addr("a")).expect("resident");
    event.await.unwrap();
    assert!(waiter.await.is_err(), "admitted while pinned");
    assert!(is_live(&live, "a"));
    drop(pin);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!is_live(&live, "a"), "the hibernation was lost");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hibernation_asked_while_pinned_runs_when_the_last_pin_goes() {
    let (m, live) = mailboxes(Duration::from_secs(60), 16);
    m.submit(&addr("a"), touch).await.unwrap();
    let pin = m.pin(&addr("a")).expect("resident");
    m.hibernate(&addr("a"));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_live(&live, "a"), "dropped while pinned");
    drop(pin);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!is_live(&live, "a"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_set_pins_nothing_and_its_stop_drops_a_pinned_actor() {
    let (m, live) = mailboxes(Duration::from_secs(60), 16);
    m.submit(&addr("a"), touch).await.unwrap();
    m.submit(&addr("b"), touch).await.unwrap();
    let pin = m.pin(&addr("a")).expect("resident");
    m.close();
    assert!(m.pin(&addr("b")).is_none(), "pinned after the close");
    assert!(
        m.drained(Duration::from_secs(5)).await,
        "a pinned actor kept"
    );
    assert!(live.lock().unwrap().is_empty());
    drop(pin);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiter_does_not_spin_while_the_only_idle_actor_is_pinned() {
    let (m, _live) = mailboxes(Duration::from_secs(60), 1);
    m.submit(&addr("a"), touch).await.unwrap();
    let _pin = m.pin(&addr("a")).expect("resident");
    let before = m.tries();
    let waited = m
        .submit_wait(&addr("b"), Duration::from_millis(500), touch)
        .await;
    assert!(waited.is_err());
    let tries = m.tries() - before;
    assert!(tries <= 3, "{tries} tries in 500 ms");
}

/// A hibernation asked while unpinned starts the actor's drop step; a pin
/// taken and an event queued then cancel that step. The hibernation is
/// still asked for: once the last pin goes, the state is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hibernation_whose_step_an_event_cancels_is_kept_for_the_last_pin() {
    let live: Names = Arc::default();
    let l = Arc::clone(&live);
    let (open, gate) = tokio::sync::watch::channel(false);
    // How many times the drop step started.
    let (entered, mut steps) = tokio::sync::watch::channel(0u32);
    let m = Mailboxes::new_with_step(
        MailboxConfig {
            idle_timeout: Duration::from_secs(60),
            ..MailboxConfig::default()
        },
        move |address: ActorAddress, _residency| {
            let l = Arc::clone(&l);
            async move {
                l.lock().unwrap().push(address.name().to_owned());
                Ok::<_, BoxError>(Live(l, address.name().to_owned()))
            }
        },
        move |_: &mut Live,
              _cause|
              -> wasmkeep_runtime::BoxFuture<'_, wasmkeep_runtime::StepOutcome> {
            let mut gate = gate.clone();
            let entered = entered.clone();
            Box::pin(async move {
                entered.send_modify(|n| *n += 1);
                let _ = gate.wait_for(|open| *open).await;
                wasmkeep_runtime::StepOutcome::Ready
            })
        },
    );
    m.submit(&addr("a"), touch).await.unwrap();
    m.hibernate(&addr("a"));
    // In its step now, which waits for the gate.
    in_step(&mut steps).await;
    assert!(is_live(&live, "a"));
    let pin = m.pin(&addr("a")).expect("resident");
    // The event wins over the step, on the same state.
    m.submit_if_resident(&addr("a"), touch).await.unwrap();
    open.send_replace(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_live(&live, "a"), "dropped while pinned");
    drop(pin);
    within("the hibernation was lost", || !is_live(&live, "a")).await;
}

/// A hibernation asked of a state that an event's panic then drops is done
/// with it: the replacement state the next event builds is not dropped by
/// that old request when the last pin goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hibernation_asked_of_a_state_a_panic_dropped_does_not_drop_its_replacement() {
    let live: Names = Arc::default();
    let l = Arc::clone(&live);
    let (open, gate) = tokio::sync::watch::channel(false);
    // How many times the drop step started.
    let (entered, mut steps) = tokio::sync::watch::channel(0u32);
    let m = Mailboxes::new_with_step(
        MailboxConfig {
            idle_timeout: Duration::from_secs(60),
            ..MailboxConfig::default()
        },
        move |address: ActorAddress, _residency| {
            let l = Arc::clone(&l);
            async move {
                l.lock().unwrap().push(address.name().to_owned());
                Ok::<_, BoxError>(Live(l, address.name().to_owned()))
            }
        },
        move |_: &mut Live,
              _cause|
              -> wasmkeep_runtime::BoxFuture<'_, wasmkeep_runtime::StepOutcome> {
            let mut gate = gate.clone();
            let entered = entered.clone();
            Box::pin(async move {
                entered.send_modify(|n| *n += 1);
                let _ = gate.wait_for(|open| *open).await;
                wasmkeep_runtime::StepOutcome::Ready
            })
        },
    );
    m.submit(&addr("a"), touch).await.unwrap();
    m.hibernate(&addr("a"));
    // In its step now, which waits for the gate.
    in_step(&mut steps).await;
    let pin = m.pin(&addr("a")).expect("resident");
    // An event cancels the step, then panics: its state is dropped.
    let panicked = m
        .submit_if_resident(
            &addr("a"),
            |_: &mut Live| -> wasmkeep_runtime::BoxFuture<'_, ()> {
                Box::pin(async { panic!("an event that panics") })
            },
        )
        .await;
    assert!(panicked.is_err());
    // The event's reply goes with its unwinding, just before the actor's
    // task drops the state: wait for that drop.
    within("the panicked state kept", || !is_live(&live, "a")).await;
    open.send_replace(true);
    // The next event builds a new state.
    m.submit(&addr("a"), touch).await.unwrap();
    assert!(is_live(&live, "a"));
    drop(pin);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        is_live(&live, "a"),
        "dropped by the old state's hibernation"
    );
}

/// A job that adds `name` to `order`.
fn says(
    order: &Names,
    name: &'static str,
) -> impl for<'a> FnOnce(
    &'a mut (),
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>
+ use<> {
    let order = Arc::clone(order);
    move |_| {
        Box::pin(async move {
            order.lock().unwrap().push(name.to_owned());
        })
    }
}

/// An actor whose queue is full each time somebody looks: a job that may wait for a place
/// gets the next one, before those that come later and would take it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_that_waits_for_a_place_is_next_in_a_queue_that_never_empties() {
    let order: Names = Arc::default();
    let m = Mailboxes::new(
        MailboxConfig {
            queue_capacity: 1,
            ..MailboxConfig::default()
        },
        |_: ActorAddress| async { Ok::<_, BoxError>(()) },
    );
    let a = addr("a");
    let (said, runs) = tokio::sync::oneshot::channel();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let first = m.submit(&a, move |_: &mut ()| {
        Box::pin(async move {
            let _ = said.send(());
            let _ = held.await;
        })
    });
    runs.await.unwrap();
    let job = |name| says(&order, name);
    let queued = m.submit(&a, job("queued"));
    assert!(m.submit_if_resident(&a, job("refused")).await.is_err());
    let soon = Duration::from_millis(50);
    let late = m.submit_if_resident_within(&a, soon, job("too late")).await;
    assert!(late.is_err(), "no place in time");
    let mut waiting =
        Box::pin(m.submit_if_resident_within(&a, Duration::from_secs(10), job("waited")));
    let yet = tokio::time::timeout(Duration::from_millis(50), &mut waiting).await;
    assert!(yet.is_err(), "the queue was full");
    release.send(()).unwrap();
    first.await.unwrap();
    queued.await.unwrap();
    // The place that came free is not another's.
    let later = m.submit_if_resident(&a, job("later")).await;
    waiting.await.unwrap();
    let order = order.lock().unwrap().clone();
    assert_eq!(order[..2], ["queued", "waited"], "{order:?}, {later:?}");
}

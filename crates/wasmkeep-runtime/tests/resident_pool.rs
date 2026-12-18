//! A resident limit shared by the mailboxes of several apps (ADR 0038,
//! section 8): residents of every app count against one pool; when it is
//! full, a wake-up evicts the least recently active idle resident of an
//! app above its floor, else one of its own app's idle residents, and
//! waits only when neither exists.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use wasmkeep_runtime::{ActorAddress, BoxError, MailboxConfig, Mailboxes, ResidentPool, WaitClass};

fn addr(name: &str) -> ActorAddress {
    ActorAddress::new("t", "c", name).unwrap()
}

struct Live(Arc<AtomicUsize>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// An app's mailboxes in `pool` with `floor`; their live states counted.
fn app(pool: &Arc<ResidentPool>, floor: Option<usize>) -> (Mailboxes<Live>, Arc<AtomicUsize>) {
    let live = Arc::new(AtomicUsize::new(0));
    let l = Arc::clone(&live);
    let m = Mailboxes::new(
        MailboxConfig {
            idle_timeout: Duration::from_secs(60),
            ..MailboxConfig::default()
        },
        move |_| {
            let l = Arc::clone(&l);
            async move {
                l.fetch_add(1, Ordering::SeqCst);
                Ok::<_, BoxError>(Live(l))
            }
        },
    );
    m.join_pool(pool, floor);
    (m, live)
}

fn touch(_: &mut Live) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
    Box::pin(async {})
}

async fn fill(m: &Mailboxes<Live>, names: &[&str]) {
    for n in names {
        m.submit(&addr(n), touch).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_pool_of_one_apps_idle_residents_makes_room_for_anothers_wake_up() {
    let pool = ResidentPool::new(4);
    let (a, a_live) = app(&pool, None);
    let (b, b_live) = app(&pool, None);
    fill(&a, &["1", "2", "3", "4"]).await;
    assert_eq!((a_live.load(Ordering::SeqCst), pool.used()), (4, 4));
    // B's wake-up evicts A's least recently active idle resident.
    b.submit_wait(&addr("x"), Duration::from_secs(5), touch)
        .await
        .expect("B got a slot");
    assert_eq!(a_live.load(Ordering::SeqCst), 3);
    assert_eq!(b_live.load(Ordering::SeqCst), 1);
    assert_eq!(pool.used(), 4);
    // The one evicted was A's oldest: "1" starts again, the others kept.
    for n in ["2", "3", "4"] {
        a.submit(&addr(n), touch).await.unwrap();
    }
    assert_eq!(a_live.load(Ordering::SeqCst), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_app_at_its_floor_keeps_its_residents_and_the_other_waits_when_nothing_else_is_idle() {
    let pool = ResidentPool::new(4);
    // A's floor is the whole pool: it is never above it.
    let (a, a_live) = app(&pool, Some(4));
    let (b, _b_live) = app(&pool, Some(0));
    fill(&a, &["1", "2", "3", "4"]).await;
    let waited = b
        .submit_wait(&addr("x"), Duration::from_millis(300), touch)
        .await;
    assert!(waited.is_err(), "B waited, then was refused");
    assert_eq!(a_live.load(Ordering::SeqCst), 4, "A kept its floor");
    // A's residents going make room: B gets in.
    a.close();
    assert!(a.drained(Duration::from_secs(5)).await);
    b.submit_wait(&addr("x"), Duration::from_secs(5), touch)
        .await
        .expect("B got the slot A gave back");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn residents_of_every_app_count_against_one_pool() {
    let pool = ResidentPool::new(3);
    let (a, _) = app(&pool, Some(3));
    let (b, b_live) = app(&pool, Some(3));
    fill(&a, &["1", "2"]).await;
    fill(&b, &["1"]).await;
    assert_eq!(pool.used(), 3);
    // Both at their floor: A is never evicted for B, and B trades its own
    // idle resident for the new name.
    b.submit_wait(&addr("2"), Duration::from_secs(5), touch)
        .await
        .expect("B evicted its own idle resident");
    assert_eq!(b_live.load(Ordering::SeqCst), 1);
    assert_eq!(pool.used(), 3);
    for n in ["1", "2"] {
        a.submit(&addr(n), touch).await.unwrap();
    }
    assert_eq!(pool.used(), 3, "A kept both of its residents");
}

/// Every member at its floor and the pool full: a wake-up evicts its own
/// member's least recently active idle resident at once, rather than wait
/// for an idle timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_at_its_floor_in_a_full_pool_evicts_its_own_oldest_idle_resident() {
    let pool = ResidentPool::new(4);
    let (a, a_live) = app(&pool, Some(2));
    let (b, b_live) = app(&pool, Some(2));
    fill(&a, &["1", "2"]).await;
    fill(&b, &["1", "2"]).await;
    assert_eq!(pool.used(), 4);
    a.submit_wait(&addr("3"), Duration::from_secs(5), touch)
        .await
        .expect("A got a slot without waiting for an idle timeout");
    assert_eq!(a_live.load(Ordering::SeqCst), 2);
    assert_eq!(b_live.load(Ordering::SeqCst), 2, "B kept its floor");
    // The one A evicted was its oldest: "2" and "3" stay resident.
    for n in ["2", "3"] {
        a.submit(&addr(n), touch).await.unwrap();
    }
    assert_eq!(a_live.load(Ordering::SeqCst), 2);
}

/// Default floors share what the explicit floors leave of the limit: the
/// floors never add up to more than the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_floors_share_what_explicit_floors_leave() {
    let pool = ResidentPool::new(100);
    let (a, _) = app(&pool, Some(80));
    let (b, _) = app(&pool, None);
    let (c, _) = app(&pool, None);
    let floors: Vec<usize> = [&a, &b, &c]
        .iter()
        .map(|m| m.resident_share().floor)
        .collect();
    assert_eq!(floors, vec![80, 5, 5]);
    assert!(floors.iter().sum::<usize>() <= pool.limit());
}

/// An app at its own `max-resident` under a larger pool: a waiting wake-up
/// is woken by slots coming back, not by its own failed tries (no spin).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiter_at_its_own_cap_does_not_spin() {
    let pool = ResidentPool::new(10);
    let live = Arc::new(AtomicUsize::new(0));
    let l = Arc::clone(&live);
    let m = Mailboxes::new(
        MailboxConfig {
            idle_timeout: Duration::from_secs(60),
            max_resident: 1,
            ..MailboxConfig::default()
        },
        move |_| {
            let l = Arc::clone(&l);
            async move {
                l.fetch_add(1, Ordering::SeqCst);
                Ok::<_, BoxError>(Live(l))
            }
        },
    );
    m.join_pool(&pool, None);
    // One resident, busy.
    let gate = Arc::new(tokio::sync::Notify::new());
    let g = Arc::clone(&gate);
    let busy = m.submit(&addr("a"), move |_: &mut Live| {
        Box::pin(async move { g.notified().await })
    });
    let busy = tokio::spawn(busy);
    while live.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let before = m.tries();
    let waited = m
        .submit_wait(&addr("b"), Duration::from_millis(300), touch)
        .await;
    assert!(waited.is_err());
    let tries = m.tries() - before;
    assert!(tries < 20, "the waiter spun: {tries} tries in 300 ms");
    gate.notify_one();
    busy.await.unwrap().unwrap();
}

/// ADR 0041, section 2: what each app's resident room is computed from,
/// per app and bounded by the process. One app filling the pool leaves
/// the other its floor; each has its own cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_app_reads_its_own_share_of_the_pool() {
    use wasmkeep_runtime::ResidentShare;
    let pool = ResidentPool::new(8);
    let (a, _) = app(&pool, None);
    let (b, _) = app(&pool, Some(3));
    fill(&a, &["1", "2", "3", "4", "5", "6", "7", "8"]).await;
    assert_eq!(
        a.resident_share(),
        ResidentShare {
            residents: 8,
            cap: usize::MAX,
            // The default floor: 8 / (2 * 2).
            floor: 2,
            limit: 8,
            process: 8,
        }
    );
    assert_eq!(
        b.resident_share(),
        ResidentShare {
            residents: 0,
            cap: usize::MAX,
            floor: 3,
            limit: 8,
            process: 8,
        }
    );
    // A mailbox in no pool: its cap is its limit, its residents the process.
    let alone = Mailboxes::new(
        MailboxConfig {
            max_resident: 5,
            ..MailboxConfig::default()
        },
        |_| async { Ok::<_, BoxError>(Live(Arc::new(AtomicUsize::new(1)))) },
    );
    alone.submit(&addr("1"), touch).await.unwrap();
    assert_eq!(
        alone.resident_share(),
        ResidentShare {
            residents: 1,
            cap: 5,
            floor: 0,
            limit: 5,
            process: 1,
        }
    );
}

/// A state whose drop waits for its gate, if it has one: a slot whose
/// resources take a while to close.
struct Gated {
    gate: Option<Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>>,
    entered: Arc<AtomicUsize>,
}

impl Drop for Gated {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let (lock, wake) = &**gate;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = wake.wait(open).unwrap();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_freed_pool_slot_goes_to_the_longest_waiting_admission_of_any_app() {
    // A pool of one, held by app A's `held`, slow to close. App B's
    // `older` waits and has it evicted; then A's `newer` waits. When the
    // slot comes back it goes to `older`, though `newer`'s own app has
    // room (#714).
    for round in 0..40 {
        let pool = ResidentPool::new(1);
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let entered = Arc::new(AtomicUsize::new(0));
        let app = |gated: bool| {
            let (gate, entered) = (Arc::clone(&gate), Arc::clone(&entered));
            let m = Mailboxes::new(MailboxConfig::default(), move |address: ActorAddress| {
                let state = Gated {
                    gate: (gated && address.name() == "held").then(|| Arc::clone(&gate)),
                    entered: Arc::clone(&entered),
                };
                async move { Ok::<_, BoxError>(state) }
            });
            m.join_pool(&pool, None);
            m
        };
        let (a, b) = (app(true), app(false));
        a.submit(&addr("held"), |_| Box::pin(async {}))
            .await
            .unwrap();
        let admitted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let wait = |m: &Mailboxes<Gated>, name: &'static str| {
            let admitted = Arc::clone(&admitted);
            tokio::spawn(
                m.submit_wait(&addr(name), Duration::from_secs(5), move |_| {
                    admitted.lock().unwrap().push(name);
                    Box::pin(async {})
                }),
            )
        };
        let older = wait(&b, "older");
        let started = std::time::Instant::now();
        while entered.load(Ordering::SeqCst) == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "never evicted");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let tries = a.tries();
        let newer = wait(&a, "newer");
        while a.tries() == tries {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        {
            let (lock, wake) = &*gate;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
        older.await.unwrap().unwrap();
        newer.await.unwrap().unwrap();
        assert_eq!(
            *admitted.lock().unwrap(),
            ["older", "newer"],
            "round {round}: the pool slot went to the newer waiter"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_freed_pool_slot_goes_to_a_prompt_waiter_of_another_app_before_patient_ones() {
    // A pool of one, held by app A's `held`, slow to close. Three patient
    // waiters of A queue (socket wakes), then a prompt waiter of B (a
    // request or an alarm). The slot that comes back is B's: the classes
    // hold across the apps of a pool, as the order within one does (#716).
    for round in 0..20 {
        let pool = ResidentPool::new(1);
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let entered = Arc::new(AtomicUsize::new(0));
        let app = |gated: bool| {
            let (gate, entered) = (Arc::clone(&gate), Arc::clone(&entered));
            let m = Mailboxes::new(MailboxConfig::default(), move |address: ActorAddress| {
                let state = Gated {
                    gate: (gated && address.name() == "held").then(|| Arc::clone(&gate)),
                    entered: Arc::clone(&entered),
                };
                async move { Ok::<_, BoxError>(state) }
            });
            m.join_pool(&pool, None);
            m
        };
        let (a, b) = (app(true), app(false));
        a.submit(&addr("held"), |_| Box::pin(async {}))
            .await
            .unwrap();
        let admitted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let wait = |m: &Mailboxes<Gated>, name: &'static str, class: WaitClass| {
            let admitted = Arc::clone(&admitted);
            tokio::spawn(
                m.submit_wait_as(&addr(name), Duration::from_secs(5), class, move |_| {
                    admitted.lock().unwrap().push(name);
                    Box::pin(async {})
                }),
            )
        };
        let tries = a.tries();
        let mut waiters = vec![wait(&a, "patient0", WaitClass::Patient)];
        let started = std::time::Instant::now();
        while entered.load(Ordering::SeqCst) == 0 {
            assert!(started.elapsed() < Duration::from_secs(5), "never evicted");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        waiters.push(wait(&a, "patient1", WaitClass::Patient));
        waiters.push(wait(&a, "patient2", WaitClass::Patient));
        while a.tries() < tries + 3 {
            assert!(started.elapsed() < Duration::from_secs(5), "never tried");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let tries = b.tries();
        waiters.push(wait(&b, "prompt", WaitClass::Prompt));
        while b.tries() == tries {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        {
            let (lock, wake) = &*gate;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
        for waiter in waiters {
            waiter.await.unwrap().unwrap();
        }
        let admitted = admitted.lock().unwrap().clone();
        assert_eq!(
            admitted.first().copied(),
            Some("prompt"),
            "round {round}: the pool slot went to a patient waiter first: {admitted:?}"
        );
    }
}

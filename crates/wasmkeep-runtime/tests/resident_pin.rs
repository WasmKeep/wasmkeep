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

fn is_live(live: &Names, name: &str) -> bool {
    live.lock().unwrap().iter().any(|n| n == name)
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

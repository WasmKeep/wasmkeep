//! The shared code of a hold (`wasmkeep_cluster::tenure`) under a lease that is renewed late,
//! runs out and comes back, on a process that is paused where it may be, with its requests
//! given up at any moment.
//!
//! A request under a lease: every part of it (a client sends a request again by itself) goes
//! out while the lease is valid in the epoch it began in, and what was given up sends nothing
//! more.
#![cfg(madsim)]
#![allow(clippy::unwrap_used)] // test code

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use madsim::time::{Instant, sleep, timeout};
use wasmkeep_cluster::lease::Clock;
use wasmkeep_cluster::tenure::{NodeValidity, ValidityFault};
use wasmkeep_sim::driver::{SimTimer, stall_by};

#[path = "support/runtime.rs"]
mod runtime;

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

fn below(n: u64) -> u64 {
    madsim::rand::random::<u64>() % n
}

#[derive(Clone, Copy)]
struct Global(Instant);

impl Clock for Global {
    fn now_ms(&self) -> u64 {
        1_000_000 + u64::try_from(self.0.elapsed().as_millis()).unwrap()
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms()
    }
}

/// What the runs did: a simulation in which nothing happens proves nothing.
#[derive(Debug, Default)]
struct Counts {
    done: u64,
    refused: u64,
    cut: u64,
    /// Of those refused, the lease was valid again, in a later epoch.
    in_a_later_epoch: u64,
}

fn run(seed: u64, fault: ValidityFault, counts: &Rc<RefCell<Counts>>) -> Result<(), String> {
    let runtime = runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
    let counts = Rc::clone(counts);
    runtime.block_on(async move {
        let clock = Global(Instant::now());
        // The lease as a node keeps it, beside the one under test: until when, and its epoch.
        let truth = Rc::new(Cell::new((u64::MAX, 0u64)));
        let validity = Arc::new(NodeValidity::with(clock, SimTimer).with_fault(fault));
        let _stalls = stall_by(|_| if below(6) == 0 { below(400) } else { 0 });
        let publish = {
            let (validity, truth) = (Arc::clone(&validity), Rc::clone(&truth));
            move |for_ms: u64| {
                let (until, epoch) = truth.get();
                let lapsed = until <= clock.now_ms();
                truth.set((clock.now_ms() + for_ms, epoch + u64::from(lapsed)));
                let _ = validity.publish(Some(clock.now().plus(for_ms)));
            }
        };
        publish(300);
        let renewing = madsim::task::spawn_local(async move {
            loop {
                sleep(Duration::from_millis(50 + below(300))).await;
                publish(200 + below(200));
            }
        });
        let mut wrong = None;
        for _ in 0..20 {
            sleep(Duration::from_millis(below(50))).await;
            let epoch = validity.epoch();
            let (over, bad) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(None)));
            let request = {
                let (truth, over, bad) = (Rc::clone(&truth), Rc::clone(&over), Rc::clone(&bad));
                async move {
                    for part in 0..=below(4) {
                        let (until, now_in) = truth.get();
                        let now = clock.now_ms();
                        if over.get() || now >= until || epoch != now_in {
                            bad.set(Some((part, now, until, now_in)));
                        }
                        sleep(Duration::from_millis(below(150))).await;
                    }
                }
            };
            let limit = if below(4) == 0 { below(300) } else { 60_000 };
            let end = timeout(
                Duration::from_millis(limit),
                validity.while_valid(epoch, request),
            )
            .await;
            over.set(true);
            let mut counts = counts.borrow_mut();
            match end {
                Ok(Some(())) => counts.done += 1,
                Ok(None) => {
                    counts.refused += 1;
                    counts.in_a_later_epoch +=
                        u64::from(validity.valid() && validity.epoch() != epoch);
                }
                Err(_) => counts.cut += 1,
            }
            wrong = wrong.or(bad.get());
        }
        renewing.abort();
        match wrong {
            None => Ok(()),
            Some(sent) => Err(format!("sent after its lease ended: {sent:?}")),
        }
    })
}

#[test]
fn a_request_goes_on_only_under_its_lease() {
    let counts = Rc::default();
    for seed in 0..seeds() {
        run(seed, ValidityFault::None, &counts).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
    let counts = counts.take();
    let enough = |n: u64| n > seeds();
    assert!(
        enough(counts.done) && enough(counts.refused) && enough(counts.cut),
        "{counts:?}"
    );
    assert!(counts.in_a_later_epoch > seeds() / 4, "{counts:?}");
}

fn is_caught(fault: ValidityFault) {
    let caught = (0..seeds().max(200)).any(|seed| run(seed, fault, &Rc::default()).is_err());
    assert!(caught, "{fault:?} was not caught");
}

#[test]
fn a_request_that_asks_only_at_first_is_caught() {
    is_caught(ValidityFault::LooksOnce);
}

#[test]
fn a_hold_that_acts_in_a_later_epoch_is_caught() {
    is_caught(ValidityFault::EpochIgnored);
}

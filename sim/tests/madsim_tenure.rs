//! The shared code of a hold (`wasmkeep_cluster::tenure`) under a lease that is renewed late,
//! runs out and comes back, on a process that is paused where it may be, with its requests
//! given up at any moment.
//!
//! A request under a lease: every part of it (a client sends a request again by itself) goes
//! out while the lease is valid in the epoch it began in, and what was given up sends nothing
//! more.
//!
//! An upload (`Uploads`), to a bucket that is slow, answers late or not at all:
//!
//! - nothing arrives that was sent after its sender's lease ended, or sent again after the
//!   time that the upload has;
//! - what is acknowledged is in the bucket as it was sent, and its hold could still act;
//! - a hold let go of under its lease, with all its objects known, has its last one as its
//!   head: nothing of it that lies beyond is in the bucket, or lands later.
//!
//! A hold that starts its actor (`activate`, `Anchors`), while a rival takes its record as
//! soon as it may:
//!
//! - when the actor's own code runs, what the hold restored is settled, or its record carries
//!   the hold's own stamp and the hold may still act;
//! - a hold that ran nothing, and whose anchor never landed, says no more of the history in
//!   its release than its record did, and no stamp is ever taken back.
//!
//! A hold that is given up (`Releases`), sent once or until that is known, with the same rival:
//!
//! - nothing is sent any more once another writer replaced the node's lease;
//! - the node is told of each release that was not given up what became of it, once: that it
//!   landed only if the record names nobody at the hold's generation by then, that it was
//!   superseded only if somebody took it;
//! - one that landed is counted as after a lapse if the lease was not valid when it was sent.
//!
//! Each broken variant of the shared code itself has to be caught.
#![cfg(madsim)]
#![allow(clippy::unwrap_used)] // test code

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::time::{Instant, sleep, timeout};
use wasmkeep_cluster::hold_cell::{self, HoldHead};
use wasmkeep_cluster::lease::{Clock, Version};
use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::tenure::{
    ActivateFault, LeaseView, NodeValidity, NotUploaded, ReleaseFault, UploadFault, Uploads,
    ValidityFault, budget_for,
};
use wasmkeep_sim::driver::{SimTimer, stall_by};

use bucket::{EpBucket, Faults, Store, bucket_node_with, take_sent_too_late};
use uploads::History;

#[path = "support/activations.rs"]
mod activations;
#[path = "support/bucket.rs"]
mod bucket;
#[path = "support/releases.rs"]
mod releases;
#[path = "support/runtime.rs"]
mod runtime;
#[path = "support/uploads.rs"]
mod uploads;

fn seeds() -> u64 {
    wasmkeep_sim::seeds()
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

/// The base bound of an attempt.
const IDLE: Duration = Duration::from_millis(100);

type View = LeaseView<Global, SimTimer>;

/// What the uploads did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Did {
    Acknowledged,
    /// Of those, by an attempt that had not been answered.
    ReadBack,
    Late,
    GivenUp,
    /// Of those not acknowledged, the lease had run out.
    Lapsed,
    Cut,
    SentAgain,
    /// Another object had its name.
    Taken,
    /// Refused for good after an attempt that was not answered.
    RefusedLater,
    /// Holds that ended with all their objects known.
    KnewAll,
}

type Uploaded = std::collections::BTreeMap<Did, u64>;

fn count(counts: &Rc<RefCell<Uploaded>>, did: Did, n: u64) {
    *counts.borrow_mut().entry(did).or_default() += n;
}

/// The holds as they ended, those whose lease was still valid: only of them does a release
/// say what their history is (`HoldHead::took`).
type Ended = Rc<RefCell<Vec<Hold>>>;

fn end(view: &View, ended: &Ended) {
    let stands = view.validity.valid_in(view.epoch);
    let hold = hold_cell::end(&view.cell).filter(|_| stands);
    ended.borrow_mut().extend(hold);
}

fn hold(generation: u64, validity: &Arc<NodeValidity<Global, SimTimer>>) -> View {
    let view = LeaseView {
        cell: Arc::new(Mutex::new(Some(Hold {
            key: "owners/t/c/a".into(),
            generation,
            version: Version(String::new()),
            previous: None,
            died_at_ms: None,
            head: HoldHead {
                acknowledged: Some(Position::Empty),
                ..HoldHead::default()
            },
        }))),
        epoch: validity.epoch(),
        validity: Arc::clone(validity),
    };
    hold_cell::goes_by_record(&view.cell, view.epoch);
    view
}

fn key_of(generation: u64, txid: u64) -> String {
    format!("wal/{generation:04}-{txid:04}")
}

fn body_of(generation: u64, txid: u64) -> Vec<u8> {
    format!("{generation:04}{txid:04}").into_bytes()
}

/// One actor's holds in turn on a node: each writes until it fails or is let go of.
async fn holds(
    fault: UploadFault,
    clock: Global,
    validity: Arc<NodeValidity<Global, SimTimer>>,
    ended: Ended,
    counts: Rc<RefCell<Uploaded>>,
    wrong: Rc<RefCell<Vec<String>>>,
    store: Store,
) {
    let bucket = EpBucket::connect_with_timeout(Duration::from_millis(1_600)).await;
    let mut generation = 0;
    while clock.0.elapsed() < Duration::from_secs(40) {
        sleep(Duration::from_millis(20)).await;
        if !validity.valid() {
            continue;
        }
        generation += 1;
        let view = hold(generation, &validity);
        let mut txid = 0;
        while view.is_valid() {
            sleep(Duration::from_millis(below(40))).await;
            // Let go of beside an upload, now and then: by an operator, or a drain.
            let let_go = (below(12) == 0).then(|| {
                let (view, ended) = (view.clone(), Rc::clone(&ended));
                madsim::task::spawn_local(async move {
                    sleep(Duration::from_millis(below(300))).await;
                    end(&view, &ended);
                })
            });
            // A periodic snapshot, at the head, or the next segment.
            let snapshot = below(5) == 0;
            let (key, bound) = if snapshot {
                (format!("snapshot/{generation:04}-{txid:04}"), IDLE * 5)
            } else {
                txid += 1;
                (key_of(generation, txid), budget_for(IDLE, 8))
            };
            let body = body_of(generation, txid);
            if below(40) == 0 {
                // Another's, of the same length or not.
                let other = if below(2) == 0 {
                    &b"another!"[..]
                } else {
                    b"longer than it"
                };
                let mut store = store.lock().unwrap();
                store.entry(key.clone()).or_insert((other.to_vec(), 1));
            }
            let to = History::new(&bucket, &view, bound);
            to.refuses_one_in.set(15);
            let upload = Uploads::new(&to, &view, IDLE).with_fault(fault);
            let mut resends = 0;
            let sent = async {
                if snapshot {
                    return upload.put_once("snapshot", &key, &body, bound).await;
                }
                let advance = Position::Known {
                    generation,
                    txid,
                    checksum: txid,
                };
                upload
                    .put_bounded("segment", &key, &body, Some(advance), None, &mut resends)
                    .await
            };
            // An event is cut at any moment.
            let limit = if below(15) == 0 { below(400) } else { 60_000 };
            let sent = timeout(Duration::from_millis(limit), Box::pin(sent)).await;
            let count = |did, n| count(&counts, did, n);
            count(Did::SentAgain, resends);
            match sent {
                Ok(Ok(())) => {
                    count(Did::Acknowledged, 1);
                    count(Did::ReadBack, u64::from(to.read_back.get()));
                    let there = store.lock().unwrap().get(&key).map(|(b, _)| b.clone());
                    if there.as_ref() != Some(&body) {
                        wrong
                            .borrow_mut()
                            .push(format!("{key} acknowledged, there: {there:?}"));
                    }
                    if !validity.get().valid_in(view.epoch, clock.now())
                        || view.cell.lock().unwrap().is_none()
                    {
                        let why = format!("{key} acknowledged by a hold that may not act");
                        wrong.borrow_mut().push(why);
                    }
                }
                // What a server does after a snapshot that failed: it goes on.
                Ok(Err(_)) if snapshot => {}
                Ok(Err(e)) => {
                    match e {
                        NotUploaded::Late => count(Did::Late, 1),
                        NotUploaded::Exists => count(Did::Taken, 1),
                        NotUploaded::Bucket(why) => {
                            count(Did::GivenUp, 1);
                            count(Did::RefusedLater, u64::from(why == "403" && resends > 0));
                        }
                        NotUploaded::Refused(never) => match never {},
                    }
                    count(Did::Lapsed, u64::from(!validity.valid_in(view.epoch)));
                    end(&view, &ended);
                }
                Err(_) => {
                    count(Did::Cut, 1);
                    end(&view, &ended);
                }
            }
            drop(let_go);
        }
        end(&view, &ended);
    }
}

/// The node's life: its lease renewed late now and then, and one hold after the other.
async fn node(fault: UploadFault, counts: &Rc<RefCell<Uploaded>>, store: &Store) -> Vec<String> {
    let clock = Global(Instant::now());
    let validity = Arc::new(NodeValidity::with(clock, SimTimer));
    let _stalls = stall_by(|_| if below(12) == 0 { below(1_500) } else { 0 });
    let renewing = madsim::task::spawn_local({
        let validity = Arc::clone(&validity);
        async move {
            loop {
                let _ = validity.publish(Some(clock.now().plus(800 + below(400))));
                // Late by a little more than that, now and then.
                let late = if below(8) == 0 { 700 + below(600) } else { 0 };
                sleep(Duration::from_millis(300 + late)).await;
            }
        }
    });
    let (ended, wrong) = (Ended::default(), Rc::<RefCell<Vec<String>>>::default());
    holds(
        fault,
        clock,
        validity,
        Rc::clone(&ended),
        Rc::clone(counts),
        Rc::clone(&wrong),
        Arc::clone(store),
    )
    .await;
    renewing.abort();
    // What is on its way lands.
    sleep(Duration::from_secs(5)).await;
    let mut wrong = wrong.take();
    wrong.extend(take_sent_too_late());
    for hold in ended.take() {
        if hold.head.by_record.unconfirmed > 0 {
            continue;
        }
        count(counts, Did::KnewAll, 1);
        let head = match hold.head.acknowledged {
            Some(Position::Known { txid, .. }) => txid,
            _ => 0,
        };
        let beyond = key_of(hold.generation, head + 1);
        let there = store.lock().unwrap().get(&beyond).map(|(b, _)| b.clone());
        if there == Some(body_of(hold.generation, head + 1)) {
            wrong.push(format!(
                "{beyond} is beyond the head of a hold that knows all"
            ));
        }
    }
    wrong
}

/// What `life` comes to on a node of its own, beside a bucket that is slow and answers late.
async fn on_a_node<R, F>(life: impl Fn(Store) -> F + Send + Sync + 'static) -> R
where
    R: Send + 'static,
    F: Future<Output = R> + 'static,
{
    let handle = madsim::runtime::Handle::current();
    let store = Store::default();
    let bucket = Arc::clone(&store);
    handle
        .create_node()
        .name("bucket")
        .ip("10.0.0.1".parse().unwrap())
        .init(move || {
            let faults = Faults {
                slow_one_in: 8,
                late_reply_one_in: 6,
            };
            bucket_node_with(Arc::clone(&bucket), faults)
        })
        .build();
    sleep(Duration::from_millis(10)).await;
    let done: Arc<Mutex<Option<R>>> = Arc::default();
    let came = Arc::clone(&done);
    handle
        .create_node()
        .name("node")
        .ip("10.0.0.2".parse().unwrap())
        .init(move || {
            let (life, done) = (life(Arc::clone(&store)), Arc::clone(&done));
            async move {
                let end = life.await;
                *done.lock().unwrap() = Some(end);
            }
        })
        .build();
    loop {
        sleep(Duration::from_secs(1)).await;
        if let Some(did) = came.lock().unwrap().take() {
            return did;
        }
    }
}

fn upload(seed: u64, fault: UploadFault, counts: &mut Uploaded) -> Result<(), String> {
    take_sent_too_late();
    let runtime = runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
    let (wrong, did) = runtime.block_on(on_a_node(move |store| async move {
        let counts = Rc::default();
        let wrong = node(fault, &counts, &store).await;
        (wrong, counts.take())
    }));
    for (did, n) in did {
        *counts.entry(did).or_default() += n;
    }
    wrong.into_iter().next().map_or(Ok(()), Err)
}

#[test]
fn an_upload_is_sent_and_acknowledged_only_under_its_lease() {
    let mut did = Uploaded::new();
    for seed in 0..seeds() {
        upload(seed, UploadFault::None, &mut did).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
    eprintln!("{} seeds: {did:?}", seeds());
    assert_eq!(did.len(), 10, "{did:?}");
    assert!(did.values().all(|n| *n > seeds() / 4), "{did:?}");
}

/// That `fault` is caught, on many seeds and for `why`.
fn upload_is_caught(fault: UploadFault, why: &str) {
    let failed = (0..seeds()).filter_map(|seed| upload(seed, fault, &mut Uploaded::new()).err());
    let caught = failed.filter(|e| e.contains(why)).count();
    eprintln!("{} seeds: {fault:?} caught on {caught}", seeds());
    assert!(caught as u64 > seeds() / 20, "{fault:?}: {caught}");
}

#[test]
fn an_acknowledgement_without_a_look_at_the_hold_is_caught() {
    upload_is_caught(UploadFault::Unchecked, "may not act");
}

#[test]
fn a_resend_after_the_lease_is_caught() {
    upload_is_caught(UploadFault::ResendsLate, "after its sender's lease ended");
}

#[test]
fn an_object_known_before_it_is_acknowledged_is_caught() {
    upload_is_caught(UploadFault::AnsweredFirst, "beyond the head");
}

#[test]
fn a_refusal_that_says_nothing_of_the_attempts_before_it_is_caught() {
    upload_is_caught(UploadFault::RefusedForAll, "beyond the head");
}

#[test]
fn an_upload_whose_time_begins_after_the_look_is_caught() {
    upload_is_caught(UploadFault::BeginsLate, "after its time was over");
}

#[test]
fn an_actor_runs_only_once_its_hold_is_anchored() {
    let mut did = activations::Counts::new();
    for seed in 0..seeds() {
        let ran = activations::run(seed, ActivateFault::None, &mut did);
        ran.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
    eprintln!("{} seeds: {did:?}", seeds());
    assert_eq!(did.len(), 9, "{did:?}");
    assert!(did.values().all(|n| *n > seeds() / 10), "{did:?}");
}

/// That `fault` is caught, on many seeds and for `why`.
fn start_is_caught(fault: ActivateFault, why: &str) {
    let failed = (0..seeds())
        .filter_map(|seed| activations::run(seed, fault, &mut activations::Counts::new()).err());
    let caught = failed.filter(|e| e.contains(why)).count();
    eprintln!("{} seeds: {fault:?} caught on {caught}", seeds());
    assert!(caught as u64 > seeds() / 20, "{fault:?}: {caught}");
}

#[test]
fn an_actor_that_runs_before_its_anchor_is_caught() {
    start_is_caught(ActivateFault::RunsFirst, "ran before its anchor");
}

#[test]
fn a_hold_that_says_that_it_ran_before_its_anchor_is_answered_is_caught() {
    start_is_caught(ActivateFault::SaysSoFirst, "ran nothing, and says");
}

#[test]
fn a_hold_that_is_not_asked_after_its_anchor_is_caught() {
    start_is_caught(ActivateFault::OpensUnasked, "may not act");
}

#[test]
fn a_release_is_sent_and_told_as_it_landed() {
    let mut did = releases::Counts::new();
    for seed in 0..seeds() {
        let ran = releases::run(seed, ReleaseFault::None, &mut did);
        ran.unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    }
    eprintln!("{} seeds: {did:?}", seeds());
    assert_eq!(did.len(), 7, "{did:?}");
    assert!(did.values().all(|n| *n > seeds() / 10), "{did:?}");
}

/// That `fault` is caught, on many seeds and for `why`.
fn release_is_caught(fault: ReleaseFault, why: &str) {
    let failed = (0..seeds())
        .filter_map(|seed| releases::run(seed, fault, &mut releases::Counts::new()).err());
    let caught = failed.filter(|e| e.contains(why)).count();
    eprintln!("{} seeds: {fault:?} caught on {caught}", seeds());
    assert!(caught as u64 > seeds() / 20, "{fault:?}: {caught}");
}

#[test]
fn a_release_by_a_node_that_lost_its_lease_is_caught() {
    release_is_caught(
        ReleaseFault::IdentityUnasked,
        "after the node's lease was replaced",
    );
}

#[test]
fn a_node_that_asks_for_its_lease_before_the_gate_is_caught() {
    release_is_caught(
        ReleaseFault::IdentityAskedEarly,
        "after the node's lease was replaced",
    );
}

#[test]
fn a_superseded_release_that_is_taken_for_one_that_landed_is_caught() {
    release_is_caught(ReleaseFault::SupersededLanded, "and it is not there");
}

#[test]
fn a_lapse_that_is_looked_for_after_the_answer_is_caught() {
    release_is_caught(ReleaseFault::LapseAskedLate, "and it was sent otherwise");
}

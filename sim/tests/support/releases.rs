//! Holds given up in turn (`tenure::Releases`), at a bucket that is slow and answers late,
//! under a lease that runs out or is replaced by another writer meanwhile, with a rival that
//! takes the record as soon as it may.

use std::collections::BTreeMap;

use wasmkeep_cluster::lease::{Bucket, BucketError, LeaseConfig};
use wasmkeep_cluster::node_lease::{OwnerRecord, Owners};
use wasmkeep_cluster::recorded_head::{Completeness, RecordedHead};
use wasmkeep_cluster::tenure::{Landed, LeaseReturn, ReleaseFault, Releases, Releasing};

use super::*;
use crate::bucket::{Replaced, watch_key, writes_watched};

/// How the releases ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Did {
    Landed,
    /// A try before that one had landed, its answer lost.
    ReadBack,
    /// It was sent while the lease was not valid.
    AfterLapse,
    Superseded,
    /// Nothing was sent, or no more: the lease was replaced.
    Kept,
    /// Every try went without an answer.
    GaveUp,
    /// Given up at any of its waits.
    Cut,
}

pub(crate) type Counts = BTreeMap<Did, u64>;

/// What the node was told of a hold, and when.
#[derive(Debug)]
enum Told {
    Landed(Landed),
    Superseded,
    Pending { gave_up: bool },
}

struct Node {
    /// Another writer replaced the node's lease.
    taken: Cell<bool>,
    told: RefCell<Vec<(Instant, Told)>>,
    /// Whether the lease was valid as each release was sent, and what was wrong with that.
    sent: RefCell<Vec<bool>>,
    wrong: RefCell<Vec<String>>,
}

impl Node {
    fn tells(&self, what: Told) {
        self.told.borrow_mut().push((Instant::now(), what));
    }
}

impl Releasing for Node {
    fn identity_taken(&self) -> bool {
        self.taken.get()
    }

    fn attempt(&self) -> Duration {
        Duration::from_millis(250)
    }

    async fn gate(&self, _hold: &Hold) {
        if below(3) == 0 {
            sleep(Duration::from_millis(below(400))).await;
        }
    }

    fn landed(&self, _hold: &Hold, landed: Landed) {
        self.tells(Told::Landed(landed));
    }

    fn superseded(&self, _hold: &Hold) {
        self.tells(Told::Superseded);
    }

    fn pending(&self, _hold: Hold, gave_up: bool) {
        self.tells(Told::Pending { gave_up });
    }
}

/// The bucket, and what the node is as it sends to it.
struct Sends {
    to: EpBucket,
    node: Rc<Node>,
    validity: Arc<NodeValidity<Global, SimTimer>>,
}

impl Bucket for Sends {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.to.get(key).await
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        self.to.create(key, body).await
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.node.sent.borrow_mut().push(self.validity.valid());
        if self.node.taken.get() {
            let why = format!("{key} was released after the node's lease was replaced");
            self.node.wrong.borrow_mut().push(why);
        }
        self.to.replace(key, body, expected).await
    }
}

const GENERATION: u64 = 4;

fn record(holder: Option<&str>, generation: u64) -> OwnerRecord {
    OwnerRecord {
        holder: holder.map(|who| (who.to_owned(), "i".to_owned())),
        generation,
        recorded: Some(RecordedHead {
            completeness: Completeness::LowerBound,
            ..RecordedHead::UNKNOWN
        }),
    }
}

/// Takes the record at `key` once the lease that its hold is of is over.
async fn rival(key: String, node: Rc<Node>, validity: Arc<NodeValidity<Global, SimTimer>>) {
    let bucket = EpBucket::connect().await;
    let epoch = validity.epoch();
    while validity.valid_in(epoch) && !node.taken.get() {
        sleep(Duration::from_millis(20)).await;
    }
    for _ in 0..20 {
        sleep(Duration::from_millis(below(400))).await;
        let Ok(Some((body, version))) = bucket.get(&key).await else {
            continue;
        };
        if OwnerRecord::decode(&body).unwrap().generation > GENERATION {
            return;
        }
        let taken = record(Some("rival"), GENERATION + 1).encode();
        let _ = bucket.replace(&key, taken, &version).await;
    }
}

/// What is wrong with what the node was told of the hold on `key`.
fn judge(key: &str, node: &Node, returned: Option<LeaseReturn>, did: &mut Counts) -> Vec<String> {
    let mut did = |what| *did.entry(what).or_default() += 1;
    let mut wrong = node.wrong.take();
    let told = node.told.take();
    let writes = writes_watched();
    let by = |then: Instant, is: &dyn Fn(&OwnerRecord) -> bool| {
        let before = |write: &&Replaced| write.at <= then;
        let mut records = writes.iter().filter(before);
        records.any(|write| is(&OwnerRecord::decode(&write.now).unwrap()))
    };
    let Some(returned) = returned else {
        did(Did::Cut);
        if !told.is_empty() {
            wrong.push(format!("{key}: {told:?} of a release that was given up"));
        }
        return wrong;
    };
    let [(at, what)] = told.as_slice() else {
        wrong.push(format!("{key}: told {told:?}"));
        return wrong;
    };
    let as_told = match what {
        Told::Landed(landed) => {
            did(if landed.read_back {
                Did::ReadBack
            } else {
                Did::Landed
            });
            if landed.after_lapse {
                did(Did::AfterLapse);
            }
            if landed.after_lapse == *node.sent.borrow().last().unwrap() {
                wrong.push(format!("{key}: {landed:?}, and it was sent otherwise"));
            }
            let released = |r: &OwnerRecord| r.holder.is_none() && r.generation == GENERATION;
            if !by(*at, &released) {
                wrong.push(format!("{key}: {landed:?}, and it is not there"));
            }
            LeaseReturn::Released
        }
        Told::Superseded => {
            did(Did::Superseded);
            if !by(*at, &|r| r.generation > GENERATION) {
                wrong.push(format!("{key}: superseded, and nobody took it"));
            }
            LeaseReturn::Superseded
        }
        Told::Pending { gave_up } => {
            did(if *gave_up { Did::GaveUp } else { Did::Kept });
            LeaseReturn::Pending
        }
    };
    if as_told != returned {
        wrong.push(format!("{key}: {returned:?}, and told {what:?}"));
    }
    wrong
}

async fn node(fault: ReleaseFault, store: &Store) -> (Vec<String>, Counts) {
    let clock = Global(Instant::now());
    let validity = Arc::new(NodeValidity::with(clock, SimTimer));
    let _stalls = stall_by(|_| if below(8) == 0 { below(900) } else { 0 });
    let renewing = madsim::task::spawn_local({
        let validity = Arc::clone(&validity);
        async move {
            loop {
                let _ = validity.publish(Some(clock.now().plus(800 + below(400))));
                let late = if below(4) == 0 { 700 + below(900) } else { 0 };
                sleep(Duration::from_millis(300 + late)).await;
            }
        }
    });
    let (mut wrong, mut counts) = (Vec::new(), Counts::new());
    for n in 0..12 {
        sleep(Duration::from_millis(below(1_000))).await;
        let node = Rc::new(Node {
            taken: Cell::new(false),
            told: RefCell::default(),
            sent: RefCell::default(),
            wrong: RefCell::default(),
        });
        let key = format!("owners/t/c/{n}");
        watch_key(&key);
        let version = 1_000_000 + n;
        let first = (record(Some("n"), GENERATION).encode(), version);
        store.lock().unwrap().insert(key.clone(), first);
        let view = hold(GENERATION, &validity);
        let mut ended = hold_cell::end(&view.cell).unwrap();
        ended.key.clone_from(&key);
        ended.version = Version(version.to_string());
        ended.head.recorded = true;
        let rival = rival(key.clone(), Rc::clone(&node), Arc::clone(&validity));
        let rival = madsim::task::spawn_local(rival);
        let taking = madsim::task::spawn_local({
            let node = Rc::clone(&node);
            let after = if below(3) == 0 { below(800) } else { 1 << 30 };
            async move {
                sleep(Duration::from_millis(after)).await;
                node.taken.set(true);
            }
        });
        let bucket = Sends {
            to: EpBucket::connect().await,
            node: Rc::clone(&node),
            validity: Arc::clone(&validity),
        };
        let config = LeaseConfig::default_safe();
        let owners = Owners::new(bucket, clock, "n", "i", "nodes/", config);
        owners.set_recorded_head(true);
        let releases = Releases::new(&*node, &owners, &validity).with_fault(fault);
        let limit = Duration::from_millis(if below(4) == 0 { below(900) } else { 60_000 });
        let returned = if below(2) == 0 {
            timeout(limit, releases.once_or_keep(ended)).await
        } else {
            timeout(limit, releases.tried(ended)).await
        };
        let judged = judge(&key, &node, returned.ok(), &mut counts);
        wrong.extend(judged);
        taking.abort();
        // Whatever is on its way lands.
        sleep(Duration::from_secs(3)).await;
        rival.abort();
    }
    renewing.abort();
    (wrong, counts)
}

pub(crate) fn run(seed: u64, fault: ReleaseFault, counts: &mut Counts) -> Result<(), String> {
    let runtime = runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
    let (wrong, did) =
        runtime.block_on(on_a_node(
            move |store| async move { node(fault, &store).await },
        ));
    for (did, n) in did {
        *counts.entry(did).or_default() += n;
    }
    wrong.into_iter().next().map_or(Ok(()), Err)
}

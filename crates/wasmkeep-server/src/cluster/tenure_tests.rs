//! What the shared code of a hold (`wasmkeep_cluster::tenure`) sends for this node and when,
//! under a clock that stands still but for its timers: an anchor, a release, and any request
//! under the node's lease.
#![allow(clippy::unwrap_used)] // test code

use wasmkeep_cluster::hold_cell::{self, HoldHead};
use wasmkeep_cluster::lease::{Bucket, BucketError};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::node_lease::{Hold, OwnerRecord};
use wasmkeep_cluster::recorded_head::{Completeness, NodeName, Position, StoreId, Witness};
use wasmkeep_cluster::tenure::{self, Alone, Anchors, Landed, NodeValidity, Releases, Releasing};

use super::*;

type View = tenure::LeaseView<Held, RuntimeTimer>;

/// Both clocks of a node, by the runtime's.
#[derive(Debug, Clone, Copy)]
struct Held(tokio::time::Instant);

impl Held {
    fn ms(self) -> u128 {
        self.0.elapsed().as_millis()
    }
}

impl Clock for Held {
    fn now_ms(&self) -> u64 {
        1_000_000 + u64::try_from(self.ms()).unwrap()
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms() + 500_000
    }
}

/// What a bucket makes of one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Meets {
    /// It is done, and answered.
    Done,
    /// The same, 10 ms later.
    Late,
    /// It is done, and nothing answers.
    Unanswered,
    /// It is not done, and nothing answers.
    Hangs,
    /// It is not done: the connection is reset.
    Breaks,
    /// Another node took the actor just before it.
    Rival,
    /// Something that is no record was put there just before it.
    NoRecord,
}

const GENERATION: u64 = 7;

/// A bucket with one ownership record, which meets the requests as it was told, those after
/// them as the last one, and writes down when each was made.
struct Record {
    clock: Held,
    meets: Vec<Meets>,
    record: Mutex<(Vec<u8>, u64)>,
    asked: Mutex<Vec<String>>,
}

impl Record {
    fn say(&self, what: &str) {
        let line = format!("{what} {}", self.clock.ms());
        self.asked.lock().unwrap().push(line);
    }

    async fn request<R>(
        &self,
        what: &str,
        does: impl FnOnce(&mut (Vec<u8>, u64)) -> Result<R, BucketError>,
    ) -> Result<R, BucketError> {
        let requests = |asked: &[String]| {
            let is = |line: &&String| line.starts_with("PUT") || line.starts_with("GET");
            asked.iter().filter(is).count()
        };
        let n = requests(&self.asked.lock().unwrap());
        let meets = self.meets[n.min(self.meets.len() - 1)];
        self.say(what);
        let foreign = match meets {
            Meets::Hangs => return std::future::pending().await,
            Meets::Breaks => return Err(BucketError::Unavailable("reset".into())),
            Meets::Rival => Some(record_of("rival", GENERATION + 1).encode()),
            Meets::NoRecord => Some(b"moved".to_vec()),
            Meets::Done | Meets::Late | Meets::Unanswered => None,
        };
        let done = {
            let mut record = self.record.lock().unwrap();
            if let Some(body) = foreign {
                *record = (body, record.1 + 1);
            }
            does(&mut record)
        };
        match meets {
            Meets::Unanswered => std::future::pending().await,
            Meets::Late => tokio::time::sleep(Duration::from_millis(10)).await,
            _ => {}
        }
        done
    }
}

impl Bucket for &Record {
    async fn get(&self, _key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.request("GET", |(body, version)| {
            Ok(Some((body.clone(), Version(version.to_string()))))
        })
        .await
    }

    async fn create(&self, _key: &str, _body: Vec<u8>) -> Result<Version, BucketError> {
        unreachable!("there is a record")
    }

    async fn replace(
        &self,
        _key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        self.request("PUT", |record| {
            if record.1.to_string() != expected.0 {
                return Err(BucketError::Conflict);
            }
            *record = (body, record.1 + 1);
            Ok(Version(record.1.to_string()))
        })
        .await
    }
}

const FOUND: Requirement = Requirement {
    head: Position::Known {
        generation: 5,
        txid: 3,
        checksum: 11,
    },
    set_at: 5,
    completeness: Completeness::LowerBound,
    in_bucket: None,
};

fn record_of(node: &str, generation: u64) -> OwnerRecord {
    OwnerRecord {
        holder: Some((node.into(), "i".into())),
        generation,
        recorded: Some(Requirement::stored(Some(FOUND), true, None)),
    }
}

/// A node of an app that goes by its ownership records, and what it is asked and told.
struct Node<'a> {
    record: &'a Record,
    owners: Owners<&'a Record, Held>,
    validity: Arc<NodeValidity<Held, RuntimeTimer>>,
    /// Another writer replaces its lease then.
    taken_at: u128,
}

fn bucket(meets: &[Meets]) -> Record {
    Record {
        clock: Held(tokio::time::Instant::now()),
        meets: meets.to_vec(),
        record: Mutex::new((record_of("n", GENERATION).encode(), 1)),
        asked: Mutex::default(),
    }
}

impl<'a> Node<'a> {
    fn over(record: &'a Record) -> Self {
        let clock = record.clock;
        let lease = LeaseConfig::default_safe();
        let owners = Owners::new(record, clock, "n", "i", "nodes/", lease);
        owners.set_recorded_head(true);
        owners.set_witness_format(true);
        let validity = Arc::new(NodeValidity::with(clock, RuntimeTimer));
        let _ = validity.publish(Some(clock.now().plus(1_000_000)));
        Self {
            record,
            owners,
            validity,
            taken_at: u128::MAX,
        }
    }

    /// The hold, once it verified what it found.
    fn holds(&self) -> View {
        let head = HoldHead {
            inherited: Some(FOUND),
            recorded: true,
            ..HoldHead::default()
        };
        let hold = Hold {
            key: "owners/t/c/a".into(),
            generation: GENERATION,
            version: Version("1".into()),
            previous: None,
            died_at_ms: None,
            head,
        };
        let view = View {
            cell: Arc::new(Mutex::new(Some(hold))),
            epoch: self.validity.epoch(),
            validity: Arc::clone(&self.validity),
        };
        view.goes_by_record();
        view.verify(FOUND.head).unwrap();
        view
    }

    /// What was asked and told, and how it ended.
    fn seen(&self, end: &str) -> String {
        let asked = self.record.asked.lock().unwrap().join(", ");
        format!("{asked}; {end} {}", self.record.clock.ms())
    }

    async fn anchors(&self, view: &View) -> String {
        let anchors = Anchors::new(&self.owners, Duration::from_millis(60));
        match anchors.anchor(view, Alone::by(&())).await {
            Ok(()) => self.seen("anchored"),
            Err(why) => self.seen(&why),
        }
    }
}

impl Releasing for Node<'_> {
    fn identity_taken(&self) -> bool {
        self.record.clock.ms() >= self.taken_at
    }

    fn attempt(&self) -> Duration {
        Duration::from_millis(400)
    }

    async fn gate(&self, _hold: &Hold) {
        self.record.say("gate");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    fn landed(&self, _hold: &Hold, landed: Landed) {
        let how = if landed.read_back {
            "read back"
        } else {
            "landed"
        };
        self.record.say(how);
    }

    fn superseded(&self, _hold: &Hold) {
        self.record.say("superseded");
    }

    fn pending(&self, _hold: Hold, gave_up: bool) {
        self.record.say(if gave_up { "gave up" } else { "kept" });
    }
}

/// The write that anchors a hold has 60 ms and is sent once more, the same. Whoever holds the
/// actor by then ends it, and so does the end of the hold, before it or while it is written.
#[tokio::test(start_paused = true)]
async fn an_anchor_is_sent_at_most_twice() {
    use Meets::{Done, Hangs, Rival, Unanswered};
    for (meets, expected) in [
        (&[Done][..], "PUT 0; anchored 0"),
        (&[Hangs, Done], "PUT 0, PUT 60; anchored 60"),
        (&[Unanswered, Done], "PUT 0, PUT 60, GET 60; anchored 60"),
        (
            &[Hangs],
            "PUT 0, PUT 60; its record was not written: Unresolved 120",
        ),
        (
            &[Rival, Done],
            "PUT 0, GET 0; another node holds the actor 0",
        ),
    ] {
        let record = bucket(meets);
        let node = Node::over(&record);
        assert_eq!(node.anchors(&node.holds()).await, expected, "{meets:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_anchor_goes_by_what_the_hold_is_then() {
    // It ended before.
    let record = bucket(&[Meets::Done]);
    let node = Node::over(&record);
    let view = node.holds();
    hold_cell::end(&view.cell);
    assert_eq!(node.anchors(&view).await, "; the hold ended 0");
    // It ends while a write is on its way, which lands.
    for (meets, ends_at, expected) in [
        (&[Meets::Late][..], 5, "PUT 0; the hold ended 10"),
        (
            &[Meets::Hangs, Meets::Late],
            65,
            "PUT 0, PUT 60; its record was not written: Written 70",
        ),
    ] {
        let record = bucket(meets);
        let node = Node::over(&record);
        let view = node.holds();
        let ends = async {
            tokio::time::sleep(Duration::from_millis(ends_at)).await;
            hold_cell::end(&view.cell);
        };
        let (seen, ()) = tokio::join!(node.anchors(&view), ends);
        assert_eq!(seen, expected);
    }
    // This node may write nothing any more.
    let record = bucket(&[Meets::Done]);
    let node = Node::over(&record);
    let view = node.holds();
    let _ = node.validity.publish(Some(record.clock.now().plus(1)));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        node.anchors(&view).await,
        "; its record cannot be written now: Late 1"
    );
}

/// A second write of the record that was planned and never sent may name a store that nobody
/// asked: the anchor goes without it.
#[tokio::test(start_paused = true)]
async fn an_anchor_names_no_store_of_a_write_that_was_not_sent() {
    let record = bucket(&[Meets::Done]);
    let node = Node::over(&record);
    let view = node.holds();
    let witness = Witness {
        node: NodeName::new("w").unwrap(),
        store: StoreId([7; 16]),
    };
    let valid = || true;
    node.owners
        .rewriting(&view.cell, valid, Some(witness))
        .unwrap();
    assert_eq!(node.anchors(&view).await, "PUT 0; anchored 0");
    let written = OwnerRecord::decode(&record.record.lock().unwrap().0).unwrap();
    let head = written.recorded.unwrap();
    assert_eq!((head.witness, head.set_at), (None, GENERATION));
}

/// A release reads the gate first, and whether this node's lease was replaced after that. It
/// is tried for a second, each try within 400 ms and the last one within what is left, with
/// 250 ms between two; or sent once. What was found instead of its record is told if it can
/// be read, and the release kept if not.
#[tokio::test(start_paused = true)]
async fn a_release_is_tried_for_a_second_after_the_gate() {
    use Meets::{Breaks, Done, Hangs, NoRecord, Rival, Unanswered};
    for (tried, taken_at, meets, expected) in [
        (
            true,
            None,
            &[Done][..],
            "gate 0, PUT 100, landed 100; Released 100",
        ),
        (
            true,
            None,
            &[Hangs],
            "gate 0, PUT 100, PUT 750, gave up 1100; Pending 1100",
        ),
        (
            true,
            None,
            &[Breaks],
            "gate 0, PUT 100, PUT 350, PUT 600, PUT 850, PUT 1100, gave up 1100; Pending 1100",
        ),
        (
            true,
            None,
            &[Unanswered, Done],
            "gate 0, PUT 100, PUT 750, GET 750, read back 750; Released 750",
        ),
        (
            true,
            None,
            &[Rival, Done],
            "gate 0, PUT 100, GET 100, superseded 100; Superseded 100",
        ),
        (
            true,
            None,
            &[NoRecord, Done],
            "gate 0, PUT 100, GET 100, kept 100; Pending 100",
        ),
        (true, Some(50), &[Done], "gate 0, kept 100; Pending 100"),
        (
            false,
            None,
            &[Done],
            "gate 0, PUT 100, landed 100; Released 100",
        ),
        (
            false,
            None,
            &[Hangs],
            "gate 0, PUT 100, kept 500; Pending 500",
        ),
        (false, Some(50), &[Done], "gate 0, kept 100; Pending 100"),
    ] {
        let record = bucket(meets);
        let mut node = Node::over(&record);
        node.taken_at = taken_at.unwrap_or(u128::MAX);
        let hold = hold_cell::end(&node.holds().cell).unwrap();
        let releases = Releases::new(&node, &node.owners, &*node.validity);
        let end = if tried {
            releases.tried(hold).await
        } else {
            releases.once_or_keep(hold).await
        };
        assert_eq!(node.seen(&format!("{end:?}")), expected, "{meets:?}");
    }
}

/// A request that nothing answers is given up when the lease ends that it is sent under,
/// renewed or not, and at once if that is lost.
#[tokio::test(start_paused = true)]
async fn a_hung_request_is_given_up_with_the_lease() {
    for (renewed, lost, ends) in [(false, false, 60), (true, false, 90), (true, true, 50)] {
        let clock = Held(tokio::time::Instant::now());
        let validity = NodeValidity::with(clock, RuntimeTimer);
        let _ = validity.publish(Some(clock.now().plus(60)));
        let changes = async {
            tokio::time::sleep(Duration::from_millis(40)).await;
            if renewed {
                let _ = validity.publish(Some(clock.now().plus(50)));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            if lost {
                validity.invalidate();
            }
        };
        let hangs = std::future::pending::<()>();
        let request = async {
            let answer = validity.while_valid(validity.epoch(), hangs).await;
            (answer, clock.ms())
        };
        let (seen, ()) = tokio::join!(request, changes);
        assert_eq!(seen, (None, ends));
    }
}

/// A task that used up its turn sees all the same that a time is over: what it was given in
/// the same turn is not taken for an answer in time.
#[tokio::test(start_paused = true)]
async fn a_time_that_is_over_is_seen_at_the_end_of_a_turn() {
    use wasmkeep_cluster::tenure::Timer as _;
    let mut until = std::pin::pin!(RuntimeTimer.sleep_until(tokio::time::Instant::now()));
    let mut after = std::pin::pin!(RuntimeTimer.sleep(Duration::from_secs(1)));
    tokio::time::advance(Duration::from_secs(2)).await;
    std::future::poll_fn(|cx| {
        while std::pin::pin!(tokio::task::consume_budget())
            .poll(cx)
            .is_ready()
        {}
        assert!(until.as_mut().poll(cx).is_ready());
        assert!(after.as_mut().poll(cx).is_ready());
        std::task::Poll::Ready(())
    })
    .await;
}

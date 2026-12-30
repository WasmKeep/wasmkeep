//! The start and the release of a hold in `settled.rs`, by the server's own code
//! (`wasmkeep_cluster::tenure::activate`, `Anchors`, `Owners`): its ownership record in a
//! bucket of its own, whose answers are the step's. No time passes, so nothing here waits.

use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use wasmkeep_cluster::ancestry::Stamp;
use wasmkeep_cluster::hold_cell::{self, HoldHead};
use wasmkeep_cluster::lease::{Bucket, BucketError, Clock, LeaseConfig, Version};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::node_lease::{Hold, OwnerRecord, Owners, Released};
use wasmkeep_cluster::recorded_head::{NodeName, Position, RecordedHead, StoreId, Tail};
use wasmkeep_cluster::tenure::{ActivateFault, Alone, Anchors, LeaseView, NodeValidity, Timer};

use super::{Upload, known};
use wasmkeep_cluster::replication::SegmentId;

/// What `run` comes to: nothing in it waits.
pub(crate) fn at_once<R>(run: impl Future<Output = R>) -> R {
    let mut context = Context::from_waker(Waker::noop());
    match pin!(run).poll(&mut context) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("something waits"),
    }
}

/// Clock and timer of a node on which no time passes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Still;

impl Clock for Still {
    fn now_ms(&self) -> u64 {
        1_000_000
    }

    fn steady_ms(&self) -> u64 {
        self.now_ms()
    }
}

impl Timer for Still {
    type Moment = Duration;
    type Sleep = std::future::Pending<()>;

    fn now(&self) -> Duration {
        Duration::ZERO
    }

    fn left(&self, then: Duration) -> Duration {
        then
    }

    fn sleep_until(&self, _then: Duration) -> Self::Sleep {
        std::future::pending()
    }

    fn sleep(&self, _duration: Duration) -> Self::Sleep {
        std::future::pending()
    }
}

/// The bucket, with the one record.
#[derive(Debug)]
struct OneRecord {
    body: RefCell<(Vec<u8>, u64)>,
    /// What becomes of the writes, and of the reads after them.
    how: Cell<Upload>,
}

impl OneRecord {
    fn version(&self) -> Version {
        Version(self.body.borrow().1.to_string())
    }
}

fn no_answer() -> BucketError {
    BucketError::Unavailable("no answer".into())
}

impl Bucket for &OneRecord {
    async fn get(&self, _key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        match self.how.get() {
            Upload::OnItsWay => Err(no_answer()),
            _ => Ok(Some((self.body.borrow().0.clone(), self.version()))),
        }
    }

    async fn create(&self, _key: &str, _body: Vec<u8>) -> Result<Version, BucketError> {
        Err(BucketError::Conflict)
    }

    async fn replace(
        &self,
        _key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        if self.how.get() == Upload::Refused {
            return Err(no_answer());
        }
        if self.version() != *expected {
            return Err(BucketError::Conflict);
        }
        let next = self.body.borrow().1 + 1;
        *self.body.borrow_mut() = (body, next);
        match self.how.get() {
            Upload::OnItsWay => Err(no_answer()),
            _ => Ok(self.version()),
        }
    }
}

/// What a record says of the history.
pub(crate) type Said = Option<(Requirement, Stamp)>;

/// A hold that verified what it restored, and its record.
pub(crate) struct Verified {
    record: OneRecord,
    pub(crate) lease: LeaseView<Still, Still>,
    fault: ActivateFault,
}

const KEY: &str = "owners/t/c/x";

impl Verified {
    /// The hold of `generation` on a record that said `before`, with a tail that it resolved
    /// or without, which restored a history that ends at `end`.
    pub(crate) fn new(
        generation: u64,
        before: Option<Requirement>,
        tail: bool,
        had_record: bool,
        end: SegmentId,
        fault: ActivateFault,
    ) -> Self {
        let tail = tail.then(|| Tail {
            node: NodeName::new("w").unwrap(),
            store: StoreId([7; 16]),
            generation: generation - 1,
        });
        let body = OwnerRecord {
            holder: Some(("n".into(), "i".into())),
            generation,
            recorded: Some(RecordedHead {
                tail,
                ..Requirement::stored(before, true, None)
            }),
        };
        let record = OneRecord {
            body: RefCell::new((body.encode(), 1)),
            how: Cell::new(Upload::Answered),
        };
        let mut head = HoldHead {
            inherited: before,
            recorded: true,
            first_record: !had_record,
            ..HoldHead::default()
        };
        head.peers.tail = tail;
        let validity = NodeValidity::with(Still, Still);
        let _ = validity.publish(Some(Clock::now(&Still).plus(60_000)));
        let lease = LeaseView {
            cell: Arc::new(Mutex::new(Some(Hold {
                key: KEY.into(),
                generation,
                version: record.version(),
                previous: None,
                died_at_ms: None,
                head,
            }))),
            epoch: validity.epoch(),
            validity: Arc::new(validity),
        };
        lease.goes_by_record();
        lease.verify(known(end)).unwrap();
        lease.tail_resolved().unwrap();
        Self {
            record,
            lease,
            fault,
        }
    }

    fn owners(&self) -> Owners<&OneRecord, Still> {
        let config = LeaseConfig::default_safe();
        let owners = Owners::new(&self.record, Still, "n", "i", "nodes/", config);
        owners.set_recorded_head(true);
        owners.set_witness_format(true);
        owners
    }

    /// The hold's anchor, whose writes end as `how` says.
    pub(crate) async fn anchor(&self, how: Upload) -> Result<(), String> {
        if how == Upload::Lost {
            self.lease.validity.invalidate();
        }
        self.record.how.set(how);
        let owners = self.owners();
        let anchors = Anchors::new(&owners, Duration::from_secs(1)).with_fault(self.fault);
        anchors.anchor(&self.lease, Alone::by(&())).await
    }

    /// What the record says now.
    pub(crate) fn said(&self) -> Said {
        let record = OwnerRecord::decode(&self.record.body.borrow().0).unwrap();
        let recorded = record.recorded.unwrap();
        let requirement = Requirement {
            head: recorded.head,
            set_at: recorded.set_at,
            completeness: recorded.completeness,
            in_bucket: recorded.in_bucket,
        };
        let known = recorded.head != Position::Unknown;
        known.then(|| (requirement, Stamp::of(&requirement).unwrap()))
    }

    /// The hold releases, and is answered: what the record says then.
    pub(crate) async fn release(self) -> Said {
        self.record.how.set(Upload::Answered);
        let hold = hold_cell::end(&self.lease.cell).unwrap();
        let stands = || self.lease.validity.valid_in(self.lease.epoch);
        let answer = self.owners().release_answer_if(&hold, stands).await;
        assert_eq!(answer.released, Released::Released);
        self.said()
    }
}

//! What the shared restore ([`Restores`]) asks of a node and in which order, where no
//! simulation comes: a tail that was resolved, a database on this node that does not prove
//! the history, a link that is missing where some objects may not be taken any more, and what
//! the ownership record leaves out.
#![allow(clippy::unwrap_used)] // test code

use std::time::Duration;

use wasmkeep_cluster::recorded_head::{Completeness, NodeName, StoreId, Tail};
use wasmkeep_cluster::replication::snapshot_key;
use wasmkeep_cluster::tenure::{Discovery, NotRestored, RestoreNote, Restoring};
use wasmkeep_cluster::witness;

use super::*;

type Fail = NotRestored<()>;

/// A node on which everything is as it is told, and which writes down what it is asked.
struct OnPaper {
    began: tokio::time::Instant,
    /// What each listing shows; the last one again after that.
    lists: Vec<Vec<SegmentId>>,
    listed: usize,
    /// The checksum of the database on this node, which is at the end of any plan.
    here: Option<u64>,
    /// What the history has at transaction 2; at any other, ten times its number.
    second: u64,
    /// The tail was resolved, and the history then reaches this.
    reach: Option<SegmentId>,
    /// An object that the app takes no more, if it may have such.
    taken_no_more: Option<SegmentId>,
    asked: Vec<String>,
}

impl OnPaper {
    fn new(lists: &[&[SegmentId]]) -> Self {
        Self {
            began: tokio::time::Instant::now(),
            lists: lists.iter().map(|list| list.to_vec()).collect(),
            listed: 0,
            here: None,
            second: 20,
            reach: None,
            taken_no_more: None,
            asked: Vec::new(),
        }
    }

    fn sum(&self, id: SegmentId) -> u64 {
        if id.txid == 2 {
            self.second
        } else {
            id.txid * 10
        }
    }
}

const fn at(generation: u64, txid: u64) -> SegmentId {
    SegmentId { generation, txid }
}

fn named(id: SegmentId) -> String {
    format!("{}-{}", id.generation, id.txid)
}

/// A snapshot at transaction 1 of generation 1, and a segment for any other place.
fn listing(ids: &[SegmentId]) -> Listing {
    let keys: Vec<String> = ids
        .iter()
        .map(|&id| {
            if id == at(1, 1) {
                return snapshot_key(id);
            }
            segment_key(&Segment {
                id,
                parent_generation: 1,
            })
        })
        .collect();
    Listing::from_keys(keys.iter().map(String::as_str))
}

impl Restoring for OnPaper {
    type Actor = ();
    type Built = ();
    type Error = ();

    async fn by_record(&mut self, now: bool) -> Result<bool, Fail> {
        let again = if now { " again" } else { "" };
        self.asked.push(format!("gate{again}"));
        Ok(true)
    }

    async fn resolve_tail(
        &mut self,
        _recorded: Option<Requirement>,
    ) -> Result<Option<witness::Position>, Fail> {
        let reach = self.reach.map(|top| witness::Position {
            generation: top.generation,
            txid: top.txid,
        });
        if reach.is_some() {
            self.asked.push("tail".into());
        }
        Ok(reach)
    }

    async fn list(&mut self) -> Result<Listing, Fail> {
        let ms = self.began.elapsed().as_millis();
        self.asked.push(format!("list {ms}"));
        let shows = &self.lists[self.listed.min(self.lists.len() - 1)];
        self.listed += 1;
        Ok(listing(shows))
    }

    fn leave_out(&mut self, kept: &Listing) {
        let head = plan_restore(kept).map(|plan| named(plan.head()));
        self.asked
            .push(format!("leave out, up to {}", head.unwrap()));
    }

    fn looks_first(&self) -> bool {
        self.taken_no_more.is_some()
    }

    async fn again_without(&mut self, from: &mut Listing) -> Result<Without, Fail> {
        self.asked.push("look".into());
        let gone = self.taken_no_more.unwrap();
        from.segments.retain(|s| s.id != gone);
        Ok(Without::of(segment_key(&Segment {
            id: gone,
            parent_generation: gone.generation,
        })))
    }

    fn planned(&mut self, _plan: &Plan) {}

    async fn adopt_empty(&mut self, _actor: &mut ()) -> Result<(), Fail> {
        self.asked.push("adopt".into());
        Ok(())
    }

    async fn local_sum(&mut self, _actor: &mut (), _plan: &Plan) -> Option<u64> {
        self.here
    }

    async fn replay(
        &mut self,
        _actor: &mut (),
        plan: &Plan,
        _listing: &Listing,
    ) -> Result<((), Chain), Fail> {
        self.asked.push(format!("replay to {}", named(plan.head())));
        let ids = plan.snapshot.into_iter().chain(plan.segments.clone());
        Ok(((), ids.map(|id| (id, Some(self.sum(id)))).collect()))
    }

    async fn install(
        &mut self,
        _actor: &mut (),
        plan: &Plan,
        _built: (),
        _chain: Chain,
    ) -> Result<u64, Fail> {
        self.asked.push("install".into());
        Ok(self.sum(plan.head()))
    }

    fn jittered(&mut self, pause: Duration) -> Duration {
        pause
    }

    fn found(&mut self, _actor: &(), _discovery: &Discovery<'_>) {
        self.asked.push("found".into());
    }

    fn not_found(&mut self, why: Fail, _discovery: &Discovery<'_>) -> Fail {
        why
    }

    fn note(&mut self, note: RestoreNote) {
        if note == RestoreNote::LocalDiffers {
            self.asked.push("differs".into());
        }
    }
}

/// Restores on `node` in a hold of generation 5 whose record names `head`, if any, with its
/// checksum, set by the hold `set_at`: what the node was asked, and what the hold then says.
async fn restored(
    mut node: OnPaper,
    head: impl Into<Option<(SegmentId, u64)>>,
    set_at: u64,
) -> String {
    let (lease, _validity) = LeaseView::lapsable(5);
    {
        let mut cell = lease.cell.lock().unwrap();
        let hold = &mut cell.as_mut().unwrap().head;
        hold.acknowledged = None;
        hold.recorded = true;
        hold.inherited = head.into().map(|(head, sum)| Requirement {
            head: Position::Known {
                generation: head.generation,
                txid: head.txid,
                checksum: sum,
            },
            set_at,
            completeness: Completeness::Complete,
            in_bucket: None,
        });
        hold.peers.tail = node.reach.map(|_| Tail {
            node: NodeName::new("w").unwrap(),
            store: StoreId([7; 16]),
            generation: 1,
        });
    }
    let end = match Restores::of(&lease).restore(&mut node).await {
        Ok(_) => "opens".into(),
        Err(NotRestored::Incomplete(why)) => why.split(',').next().unwrap().to_owned(),
        Err(why) => format!("{why:?}"),
    };
    let cell = lease.cell.lock().unwrap();
    let hold = &cell.as_ref().unwrap().head;
    let knows = match hold.acknowledged {
        Some(Position::Known {
            generation,
            txid,
            checksum,
        }) => format!("{generation}-{txid} with {checksum}"),
        other => format!("{other:?}"),
    };
    let tail = if hold.peers.tail_resolved {
        ", without its tail"
    } else {
        ""
    };
    format!("{}; {end} at {knows}{tail}", node.asked.join(", "))
}

const WHOLE: &[SegmentId] = &[at(1, 1), at(1, 2), at(1, 3)];

/// The database on this node is taken if it is the one that the record names, and nothing is
/// read then. With another checksum there, or where the recorded head lies below its end, only
/// the history says what it is, and that is proven before anything is put in its place.
#[tokio::test(start_paused = true)]
async fn a_database_on_this_node_is_taken_only_where_it_proves_the_history() {
    let node = |here| OnPaper {
        here: Some(here),
        ..OnPaper::new(&[WHOLE])
    };
    assert_eq!(
        restored(node(30), (at(1, 3), 30), 1).await,
        "gate, list 0, found; opens at 1-3 with 30"
    );
    assert_eq!(
        restored(node(31), (at(1, 3), 30), 1).await,
        "gate, list 0, differs, replay to 1-3, install, found; opens at 1-3 with 30"
    );
    assert_eq!(
        restored(node(30), (at(1, 2), 20), 1).await,
        "gate, list 0, replay to 1-3, install, found; opens at 1-3 with 30"
    );
    let another = OnPaper {
        second: 21,
        ..node(30)
    };
    assert_eq!(
        restored(another, (at(1, 2), 20), 1).await,
        "gate, list 0, replay to 1-3; the history at the recorded head has another checksum \
         at None"
    );
}

/// The tail is resolved before anything is listed. The history is listed until it has what
/// that brought to the bucket, and only then the hold gives its tail up.
#[tokio::test(start_paused = true)]
async fn a_history_is_listed_until_it_has_what_a_tail_brought() {
    let node = OnPaper {
        reach: Some(at(1, 3)),
        ..OnPaper::new(&[&WHOLE[..2], &WHOLE[..2], WHOLE])
    };
    assert_eq!(
        restored(node, (at(1, 2), 20), 1).await,
        "gate, tail, list 0, list 100, list 300, replay to 1-3, install, found; \
         opens at 1-3 with 30, without its tail"
    );
}

/// A segment without its parent, where the app may have objects that it takes no more: they
/// are looked at, without a pause, and the rest is opened, or it is said why not.
#[tokio::test(start_paused = true)]
async fn a_missing_link_is_looked_into_where_objects_may_be_taken_no_more() {
    let stray = at(4, 9);
    let node = || OnPaper {
        taken_no_more: Some(stray),
        ..OnPaper::new(&[&[at(1, 1), at(1, 2), at(1, 3), stray]])
    };
    assert_eq!(
        restored(node(), (at(1, 3), 30), 1).await,
        "gate, list 0, list 0, look, replay to 1-3, install, found; opens at 1-3 with 30"
    );
    assert_eq!(
        restored(node(), None, 1).await,
        "gate, list 0, list 0, look; it is the last of its history at None"
    );
}

/// A stamp above the head it names: this node's reading of the gate may be older than it, so
/// it is read again. And what a hold below that stamp left behind is told to the node as not
/// of the history, before anything is planned.
#[tokio::test(start_paused = true)]
async fn a_stamp_above_its_head_has_the_gate_read_again_and_leaves_out_what_came_late() {
    let node = OnPaper::new(&[WHOLE]);
    assert_eq!(
        restored(node, (at(1, 2), 20), 3).await,
        "gate again, list 0, leave out, up to 1-2, replay to 1-2, install, found; \
         opens at 1-2 with 20"
    );
}

//! The anchor of a hold (`tenure::Anchors`) against a copy of what it was, as
//! `tenure_traces.rs` does it: both on one script of answers, on one hold.
#![allow(clippy::unwrap_used)] // test code

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;

use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::lease::{Bucket, BucketError};
use wasmkeep_cluster::node_lease::{Hold, OwnerRecord, Rewritten};
use wasmkeep_cluster::recorded_head::{NodeName, Position, RecordedHead, StoreId, Witness};
use wasmkeep_cluster::tenure::{self, Alone, Anchors, NodeValidity};

use super::tenure_traces::{Held, Numbers, held};
use super::*;

pub(super) type View = tenure::LeaseView<Held, RuntimeTimer>;

/// `Cluster::anchor_hold` as it was, under the actor's lock.
async fn before<B: Bucket>(
    owners: &Owners<B, Held>,
    lease_attempt: Duration,
    lease: &View,
) -> Result<(), String> {
    let valid = || lease.validity.valid_in(lease.epoch);
    let mut last = Rewritten::NotSent;
    for _ in 0..2 {
        match lease.anchored() {
            None => return Err("the hold ended".into()),
            Some(true) => break,
            Some(false) => {}
        }
        hold_cell::rewrite_dropped(&lease.cell);
        match owners.anchoring(&lease.cell, valid) {
            Ok(_) | Err(hold_cell::NoRewrite::Unresolved) => {}
            Err(why) => return Err(format!("its record cannot be written now: {why:?}")),
        }
        let sent = owners.rewrite(&lease.cell, valid);
        last = tokio::time::timeout(lease_attempt, sent)
            .await
            .unwrap_or(Rewritten::Unresolved);
        match last {
            Rewritten::Written | Rewritten::Unresolved => {}
            Rewritten::Superseded => return Err("another node holds the actor".into()),
            Rewritten::NotSent => {
                hold_cell::rewrite_dropped(&lease.cell);
                return Err("nothing was sent: this node may not write it now".into());
            }
        }
    }
    if lease.anchored() != Some(true) {
        return Err(format!("its record was not written: {last:?}"));
    }
    lease
        .acknowledge(None)
        .map_err(|_| "the hold ended while its record was written".to_owned())
}

/// What becomes of a request.
#[derive(Debug, Clone, Copy)]
pub(super) enum Fate {
    Answered,
    /// It did what it asks for, and its answer is lost.
    AnswerLost,
    /// It did nothing, and nothing answers.
    Lost,
    /// A rival wrote the record just before it.
    Rival,
    /// Something wrote it that is no record.
    NoRecord,
}

/// One record, and a script of what each request takes and comes to.
pub(super) struct Scripted {
    clock: Held,
    fates: Vec<(u64, Fate)>,
    record: Mutex<(Vec<u8>, u64)>,
    log: Mutex<Vec<(u64, String)>>,
}

impl Scripted {
    pub(super) fn new(clock: Held, fates: &[(u64, Fate)]) -> Self {
        Self {
            clock,
            fates: fates.to_vec(),
            record: Mutex::new((record_at("n", GENERATION).encode(), 1)),
            log: Mutex::default(),
        }
    }

    pub(super) fn log(&self) -> Vec<(u64, String)> {
        self.log.lock().unwrap().clone()
    }

    /// The record's bytes and version, as text.
    pub(super) fn record(&self) -> String {
        format!("{:?}", self.record.lock().unwrap())
    }

    async fn request(&self, what: String) -> Fate {
        let (takes, fate) = {
            let mut log = self.log.lock().unwrap();
            log.push((self.clock.now_ms(), what));
            self.fates[log.len() - 1]
        };
        tokio::time::sleep(Duration::from_millis(takes / 2)).await;
        let foreign = match fate {
            Fate::Rival => Some(record_at("rival", 9).encode()),
            Fate::NoRecord => Some(b"moved".to_vec()),
            _ => None,
        };
        if let Some(body) = foreign {
            let mut record = self.record.lock().unwrap();
            *record = (body, record.1 + 1);
        }
        fate
    }

    async fn answer<R>(
        &self,
        fate: Fate,
        answer: Result<R, BucketError>,
    ) -> Result<R, BucketError> {
        tokio::time::sleep(Duration::from_millis(3)).await;
        if matches!(fate, Fate::AnswerLost | Fate::Lost) {
            tokio::time::sleep(Duration::from_millis(40)).await;
            return Err(BucketError::Unavailable("no answer".into()));
        }
        answer
    }
}

impl Bucket for &Scripted {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        let fate = self.request(format!("GET {key}")).await;
        let (body, version) = self.record.lock().unwrap().clone();
        let found = Some((body, Version(version.to_string())));
        self.answer(fate, Ok(found)).await
    }

    async fn create(&self, _key: &str, _body: Vec<u8>) -> Result<Version, BucketError> {
        unreachable!("an anchor replaces a record")
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        let text = String::from_utf8_lossy(&body).into_owned();
        let fate = self
            .request(format!("PUT {key} if {}: {text}", expected.0))
            .await;
        let answer = {
            let mut record = self.record.lock().unwrap();
            if matches!(fate, Fate::Lost) || record.1.to_string() != expected.0 {
                Err(BucketError::Conflict)
            } else {
                *record = (body, record.1 + 1);
                Ok(Version(record.1.to_string()))
            }
        };
        self.answer(fate, answer).await
    }
}

const GENERATION: u64 = 7;

fn found() -> wasmkeep_cluster::local_heads::Requirement {
    wasmkeep_cluster::local_heads::Requirement {
        head: Position::Known {
            generation: 5,
            txid: 3,
            checksum: 11,
        },
        set_at: 5,
        completeness: wasmkeep_cluster::recorded_head::Completeness::LowerBound,
        in_bucket: None,
    }
}

fn record_at(node: &str, generation: u64) -> OwnerRecord {
    OwnerRecord {
        holder: Some((node.into(), "i".into())),
        generation,
        recorded: Some(RecordedHead {
            ..wasmkeep_cluster::local_heads::Requirement::stored(Some(found()), true, None)
        }),
    }
}

/// What becomes of `requests`, each within `most` ms.
pub(super) fn fates(n: &Numbers, requests: u64, most: u64) -> Vec<(u64, Fate)> {
    let fate = |_| {
        let fate = match n.below(12) {
            0..=4 => Fate::Answered,
            5..=7 => Fate::AnswerLost,
            8..=9 => Fate::Lost,
            10 => Fate::Rival,
            _ => Fate::NoRecord,
        };
        (n.below(most), fate)
    };
    (0..requests).map(fate).collect()
}

/// A hold of an app that goes by its records, which verified what it found. `earlier`: which
/// write of a call cut before this one there is, or second write of the record that names a
/// witness, sent or not (5: it did not even verify).
pub(super) fn view_on(
    owners: &Owners<&Scripted, Held>,
    validity: &Arc<NodeValidity<Held, RuntimeTimer>>,
    earlier: u64,
) -> View {
    owners.set_recorded_head(true);
    owners.set_witness_format(true);
    let view = View {
        cell: Arc::new(Mutex::new(Some(Hold {
            key: "owners/t/c/a".into(),
            generation: GENERATION,
            version: Version("1".into()),
            previous: None,
            died_at_ms: None,
            head: hold_cell::HoldHead {
                inherited: Some(found()),
                recorded: true,
                ..hold_cell::HoldHead::default()
            },
        }))),
        epoch: validity.epoch(),
        validity: Arc::clone(validity),
    };
    view.goes_by_record();
    if earlier != 5 {
        let _ = view.verify(found().head);
    }
    let valid = || validity.valid_in(view.epoch);
    match earlier {
        1 => drop(owners.anchoring(&view.cell, valid)),
        2 => {
            let _ = owners.anchoring(&view.cell, valid);
            let _ = hold_cell::rewrite_sending(&view.cell, valid);
        }
        3 | 6 | 7 => {
            let witness = Witness {
                node: NodeName::new("w").unwrap(),
                store: StoreId([7; 16]),
            };
            let _ = owners.rewriting(&view.cell, valid, Some(witness));
            if earlier > 3 {
                let _ = hold_cell::rewrite_sending(&view.cell, valid);
            }
        }
        4 => {
            let _ = owners.anchoring(&view.cell, valid);
            let _ = hold_cell::renamed(&view.cell, Version("1".into()));
        }
        _ => {}
    }
    view
}

/// What a hold went through before its anchor, and what happens to it meanwhile.
#[derive(Debug, Clone, Copy)]
struct Script {
    /// The node may write such a record.
    format: bool,
    /// As [`view_on`] has it (7: and it may not be sent again).
    earlier: u64,
    lease_for: u64,
    /// The hold ends then.
    ends_at: u64,
    cut_at: u64,
}

type Trace = (String, Vec<(u64, String)>, String, String, u64);

async fn run(clock: Held, script: Script, fates: &[(u64, Fate)], old: bool) -> Trace {
    let store = Scripted::new(clock, fates);
    let owners = Owners::new(
        &store,
        clock,
        "n",
        "i",
        "nodes/",
        LeaseConfig::default_safe(),
    );
    let validity = Arc::new(NodeValidity::with(clock, RuntimeTimer));
    let _ = validity.publish(Some(clock.now().plus(script.lease_for)));
    let view = view_on(&owners, &validity, script.earlier);
    owners.set_recorded_head(script.format);
    owners.set_witness_format(script.earlier != 7);
    let ends = async {
        tokio::time::sleep(Duration::from_millis(script.ends_at)).await;
        hold_cell::end(&view.cell);
        std::future::pending::<()>().await;
    };
    let anchoring = async {
        let attempt = Duration::from_millis(60);
        if old {
            return before(&owners, attempt, &view).await;
        }
        let anchors = Anchors::new(&owners, attempt);
        anchors.anchor(&view, Alone::by(&())).await
    };
    let end = tokio::select! {
        biased;
        () = tokio::time::sleep(Duration::from_millis(script.cut_at)) => "cut".into(),
        () = ends => unreachable!(),
        end = anchoring => format!("{end:?}"),
    };
    let cell = format!("{:?}", view.cell.lock().unwrap());
    (end, store.log(), cell, store.record(), clock.now_ms())
}

/// An anchor whose requests are answered late, twice or not at all, in a hold that ends or
/// whose node loses its lease, given up at any moment, and after a call that was: the same
/// requests at the same times, and the same end, hold and record.
#[test]
fn an_anchor_is_written_as_it_was() {
    let mut ends = BTreeMap::<String, u64>::new();
    for seed in 1..=4_000 {
        let n = Numbers(AtomicU64::new(seed * 0x9e37_79b9));
        n.below(2);
        let rare = |usual: u64| if n.below(4) == 0 { n.below(150) } else { usual };
        let script = Script {
            format: n.below(25) > 0,
            earlier: n.below(12),
            lease_for: rare(10_000),
            ends_at: rare(10_000),
            cut_at: rare(10_000),
        };
        let fates = fates(&n, 8, 70);
        let old = held(async |clock| run(clock, script, &fates, true).await);
        let new = held(async |clock| run(clock, script, &fates, false).await);
        assert_eq!(old, new, "seed {seed}: {script:?} {fates:?}");
        *ends.entry(new.0).or_default() += 1;
    }
    println!("{ends:#?}");
    for (end, least) in [
        ("Ok(())", 500),
        ("cut", 200),
        ("the hold ended\"", 20),
        ("written now: Gate", 20),
        ("written now: Late", 40),
        ("written now: NotReady", 100),
        ("nothing was sent", 100),
        ("another node", 200),
        ("was not written: Unresolved", 200),
        ("was not written: Written", 5),
        ("ended while its record was written", 10),
    ] {
        let seen: u64 = ends
            .iter()
            .filter(|(e, _)| e.contains(end))
            .map(|(_, n)| n)
            .sum();
        assert!(seen >= least, "{end}: {seen}");
    }
}

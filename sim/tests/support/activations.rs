//! Holds in turn that start their actor (`tenure::activate`) and anchor it (`Anchors`) at a
//! bucket that is slow and answers late, under a lease that runs out while they do, with a
//! rival that takes the record as soon as it may. What did not start is released.

use std::collections::BTreeMap;

use wasmkeep_cluster::ancestry::Stamp;
use wasmkeep_cluster::lease::{Bucket as _, LeaseConfig};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::node_lease::{OwnerRecord, Owners, Released};
use wasmkeep_cluster::recorded_head::{Completeness, RecordedHead};
use wasmkeep_cluster::tenure::{
    self, ActivateFault, Activating, Alone, Anchors, NotActivated, Verified,
};

use super::*;
use crate::bucket::{watch_key, writes_watched};

/// How the holds ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Did {
    /// Its actor ran, with nothing to anchor.
    Settled,
    /// It ran, behind an anchor.
    Ran,
    /// Failed before its anchor.
    Failed,
    /// Its anchor was answered, and it did not run: it could not act any more.
    AnsweredLate,
    NotAnchored,
    /// Given up at any of its waits.
    Cut,
    /// Started again after that.
    Again,
    /// It ran nothing, and its anchor is in the bucket.
    LandedAnyway,
    /// A rival had the record before it was released.
    Taken,
}

pub(crate) type Counts = BTreeMap<Did, u64>;

struct Start<'a> {
    view: &'a View,
    owners: &'a Owners<EpBucket, Global>,
    fault: ActivateFault,
    /// Of an empty history: its first snapshot is the hold's own.
    empty: bool,
    waits: bool,
}

impl Activating for Start<'_> {
    type Clock = Global;
    type Timer = SimTimer;
    type Error = &'static str;

    async fn replicate(&mut self) -> Result<(), &'static str> {
        sleep(Duration::from_millis(below(100))).await;
        if self.empty {
            let generation = self.view.cell.lock().unwrap().as_ref().unwrap().generation;
            let first = at(generation, 1);
            let known = self.view.acknowledge(Some(first));
            return known.map_err(|_| "its first snapshot came too late");
        }
        Ok(())
    }

    async fn learn(&mut self) -> Result<(), &'static str> {
        sleep(Duration::from_millis(below(50))).await;
        if below(12) == 0 {
            return Err("nothing is known");
        }
        Ok(())
    }

    async fn hold(&mut self) -> Option<Verified<Global, SimTimer>> {
        Some(Verified {
            lease: self.view.clone(),
            waits: self.waits,
        })
    }

    async fn anchor(&mut self, lease: &View) -> Result<(), String> {
        let anchors = Anchors::new(self.owners, Duration::from_millis(700));
        let anchors = anchors.with_fault(self.fault);
        anchors.anchor(lease, Alone::by(&())).await
    }
}

fn at(generation: u64, txid: u64) -> Position {
    Position::Known {
        generation,
        txid,
        checksum: generation << 32 | txid,
    }
}

fn record_of(who: &str, generation: u64, said: Requirement) -> Vec<u8> {
    let recorded = Requirement::stored(Some(said), true, None);
    OwnerRecord {
        holder: Some((who.into(), "i".into())),
        generation,
        recorded: Some(recorded),
    }
    .encode()
}

fn stamp_in(body: &[u8]) -> Option<Stamp> {
    let recorded = OwnerRecord::decode(body)?.recorded?;
    Some(Stamp {
        hold: recorded.set_at,
        end: wasmkeep_cluster::ancestry::end_of(recorded.head)?,
    })
}

/// One hold on a record of its own, from its restore to its release. What is wrong with it.
async fn one(
    n: u64,
    fault: ActivateFault,
    validity: &Arc<NodeValidity<Global, SimTimer>>,
    owners: &Owners<EpBucket, Global>,
    counts: &mut Counts,
    store: &Store,
) -> Option<String> {
    let mut did = |what| *counts.entry(what).or_default() += 1;
    let key = format!("owners/t/c/{n}");
    watch_key(&key);
    let generation = 4;
    let empty = below(4) == 0;
    // A history whose end the hold before did not say itself, or did, or none.
    let (end, set_at) = if empty {
        (Position::Empty, 2)
    } else {
        (at(2, 1 + below(3)), 2 + below(2))
    };
    let before = Requirement {
        head: end,
        set_at,
        completeness: Completeness::LowerBound,
        in_bucket: None,
    };
    let first = record_of("n", generation, before);
    let version = 1_000_000 + n;
    store
        .lock()
        .unwrap()
        .insert(key.clone(), (first.clone(), version));
    let view = hold(generation, validity);
    {
        let mut cell = view.cell.lock().unwrap();
        let hold = cell.as_mut().unwrap();
        hold.key.clone_from(&key);
        hold.version = Version(version.to_string());
        hold.head.inherited = Some(before);
        hold.head.acknowledged = Some(end);
        hold.head.recorded = true;
    }
    if view.verify(end).is_err() {
        return None;
    }
    let settled = !empty && set_at == generation - 1 && below(2) == 0;
    // Takes the record once this node's lease is over, as a server does.
    let rival = madsim::task::spawn_local({
        let (validity, epoch, key) = (Arc::clone(validity), view.epoch, key.clone());
        async move {
            let bucket = EpBucket::connect().await;
            while validity.valid_in(epoch) {
                sleep(Duration::from_millis(20)).await;
            }
            for _ in 0..20 {
                sleep(Duration::from_millis(below(300))).await;
                let Ok(Some((body, version))) = bucket.get(&key).await else {
                    continue;
                };
                let found = OwnerRecord::decode(&body).unwrap();
                if found.generation > generation {
                    return;
                }
                let said = OwnerRecord {
                    holder: Some(("rival".into(), "i".into())),
                    generation: generation + 1,
                    recorded: found.recorded.map(|said| RecordedHead {
                        completeness: Completeness::LowerBound,
                        ..said
                    }),
                };
                let _ = bucket.replace(&key, said.encode(), &version).await;
            }
        }
    });
    let mut wrong = None;
    let mut ran = false;
    for again in 0..2 {
        let mut start = Start {
            view: &view,
            owners,
            fault,
            empty: empty && again == 0,
            waits: !settled,
        };
        let limit = if below(3) == 0 { below(900) } else { 60_000 };
        let started = tenure::activate_with(&mut start, fault);
        match timeout(Duration::from_millis(limit), started).await {
            Ok(Ok(_)) => {
                ran = true;
                did(if settled { Did::Settled } else { Did::Ran });
                // The actor's own code: from here on others are told what it found.
                let may = view.validity.valid_in(view.epoch) && view.cell.lock().unwrap().is_some();
                let body = store.lock().unwrap().get(&key).unwrap().0.clone();
                let stamp = stamp_in(&body).unwrap();
                // A settled one is not asked: each of its events is, before it is answered.
                if !may && !settled {
                    wrong = Some(format!("{key}: ran in a hold that may not act"));
                } else if !settled && stamp.hold != generation {
                    wrong = Some(format!("{key}: ran before its anchor: {stamp:?}"));
                }
            }
            Ok(Err(NotActivated::Failed(_))) => did(Did::Failed),
            Ok(Err(NotActivated::NotAnchored(_))) => {
                let anchored = view.anchored() == Some(true);
                did(if anchored {
                    Did::AnsweredLate
                } else {
                    Did::NotAnchored
                });
            }
            Err(_) => {
                did(Did::Cut);
                if again == 0 && below(2) == 0 {
                    did(Did::Again);
                    continue;
                }
            }
        }
        break;
    }
    // Let go of, and released until it is known what became of that.
    let stands = || view.validity.valid_in(view.epoch);
    let had = hold_cell::end(&view.cell).unwrap();
    loop {
        match owners.release_answer_if(&had, stands).await.released {
            Released::Pending => sleep(Duration::from_millis(100)).await,
            Released::Superseded => {
                did(Did::Taken);
                break;
            }
            _ => break,
        }
    }
    // Whatever is on its way lands.
    sleep(Duration::from_secs(4)).await;
    rival.abort();
    let stamps: Vec<_> = writes_watched()
        .iter()
        .filter_map(|write| Some((stamp_in(&write.now)?, OwnerRecord::decode(&write.now)?)))
        .collect();
    let anchored = |(stamp, record): &(Stamp, OwnerRecord)| {
        stamp.hold == generation && record.holder.is_some() && record.generation == generation
    };
    let landed = stamps.iter().any(anchored);
    if landed && !ran {
        did(Did::LandedAnyway);
    }
    // It may say it of an end that the hold just before stamped, or that is its own.
    let may_say = |stamp: &Stamp| set_at == generation - 1 || stamp.end.generation == generation;
    let said_more = |(stamp, _): &&(Stamp, OwnerRecord)| stamp.hold > set_at && !may_say(stamp);
    if let Some((stamp, _)) = stamps.iter().find(said_more)
        && !ran
        && !landed
    {
        wrong.get_or_insert(format!("{key}: ran nothing, and says {stamp:?}"));
    }
    if let Some(pair) = stamps.windows(2).find(|w| w[1].0.hold < w[0].0.hold) {
        wrong.get_or_insert(format!("{key}: a stamp was taken back: {pair:?}"));
    }
    wrong
}

async fn node(fault: ActivateFault, store: &Store) -> (Vec<String>, Counts) {
    let clock = Global(Instant::now());
    let validity = Arc::new(NodeValidity::with(clock, SimTimer));
    let _stalls = stall_by(|_| if below(8) == 0 { below(900) } else { 0 });
    let renewing = madsim::task::spawn_local({
        let validity = Arc::clone(&validity);
        async move {
            loop {
                let _ = validity.publish(Some(clock.now().plus(800 + below(400))));
                let late = if below(6) == 0 { 700 + below(600) } else { 0 };
                sleep(Duration::from_millis(300 + late)).await;
            }
        }
    });
    let bucket = EpBucket::connect().await;
    let owners = Owners::new(
        bucket,
        clock,
        "n",
        "i",
        "nodes/",
        LeaseConfig::default_safe(),
    );
    owners.set_recorded_head(true);
    let (mut wrong, mut counts) = (Vec::new(), Counts::new());
    for n in 0..12 {
        while !validity.valid_in(validity.epoch()) {
            sleep(Duration::from_millis(20)).await;
        }
        owners.set_witness_format(true);
        wrong.extend(one(n, fault, &validity, &owners, &mut counts, store).await);
    }
    renewing.abort();
    (wrong, counts)
}

pub(crate) fn run(seed: u64, fault: ActivateFault, counts: &mut Counts) -> Result<(), String> {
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

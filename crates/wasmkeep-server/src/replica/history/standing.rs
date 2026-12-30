//! What a reader that holds nothing may say of an actor's history ([ADR 0068], section 5):
//! [`look`] reads the ownership record, lists, and reads the record again. The history that
//! comes out is what the one decision gives ([`wasmkeep_cluster::ancestry`]), as a node's
//! restore has it, and [`Standing`] says how far that is certain.
//!
//! [ADR 0068]: ../../../../../docs/adr/0068-which-history-is-an-actors.md

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use object_store::path::Path as StorePath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::ancestry::{self, Stamp};
use wasmkeep_cluster::app_format::{self, AppFormat, floor};
use wasmkeep_cluster::local_heads::Requirement;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::{Completeness, NodeName, Position};
use wasmkeep_cluster::replication::{Listing, SegmentId, segment_key, snapshot_key};
use wasmkeep_cluster::restored_to::{self, RestoredTo};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_cluster::upgrade;

use super::{Error, Export, get};

/// The most an ownership record, or a setting of an app, has.
const RECORD_MAX: u64 = 16 * 1024;
/// How often the record and the listing are read while the record changes between.
const LOOKS: usize = 4;

/// Whether an app goes by its records ([`upgrade::history_by_record`]), as a reader finds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    /// It does not: its history is what the listing says.
    Shut,
    /// It does. With what the last restore of the whole app brought back, if there was one:
    /// an actor that has no record since is as that restore left it.
    Open {
        /// Where that is said.
        at: String,
        /// What it says.
        restored: Option<RestoredTo>,
    },
    /// Not known, and why: the listing is read alone, and nothing certifies it.
    Unknown(String),
}

impl Gate {
    /// The gate of the app of `root`, as a node of it has it: by the app's upgrade floor, by
    /// whether its records carry a head, and by its live nodes. It writes nothing, and asks
    /// for no more than the floor where that says no. Live nodes go by this machine's clock:
    /// with the floor there no older node comes up, so the nodes answer the same for good
    /// soon after.
    pub async fn of(store: &Arc<dyn ObjectStore>, root: &StateRoot) -> Self {
        Self::read(store, root).await.unwrap_or_else(Self::Unknown)
    }

    async fn read(store: &Arc<dyn ObjectStore>, root: &StateRoot) -> Result<Self, String> {
        if !will_go_by_records(store, root).await? {
            return Ok(Self::Shut);
        }
        let (prefix, tenant, app) = (root.prefix(), root.tenant(), root.app());
        let readers =
            crate::apps::Readers::read_on_own_clock(Arc::clone(store), prefix, tenant, app);
        let readers = readers.await.map_err(|e| e.to_string())?;
        if upgrade::history_by_record(readers.floor().clone(), readers.live()).is_err() {
            return Ok(Self::Shut);
        }
        let at = root.whole(&restored_to::key(root));
        // One that cannot be read says nothing: the actors without a record are provisional.
        let restored = brought_back(store, &at).await.ok().flatten();
        Ok(Self::Open { at, restored })
    }

    /// Whether the app goes by its records, or may.
    pub const fn is_shut(&self) -> bool {
        matches!(self, Self::Shut)
    }
}

/// Whether the app of `root` goes by its records once no older node is live: its upgrade
/// floor is there, and its records carry a head. For whoever knows that no node of it is
/// live, as a restore of the whole app does.
///
/// # Errors
/// One of the two was not read, and why.
pub async fn will_go_by_records(
    store: &Arc<dyn ObjectStore>,
    root: &StateRoot,
) -> Result<bool, String> {
    let unreadable = |what: &str, len| format!("{what} is unreadable ({len} bytes)");
    let floor = setting(store, &floor::key_of(root)).await?;
    let floor =
        floor::decode(floor.as_deref()).map_err(|e| unreadable("the upgrade floor", e.len))?;
    if upgrade::history_by_record(Ok(floor), []).is_err() {
        return Ok(false);
    }
    let format = setting(store, &app_format::key_of(root)).await?;
    let format = app_format::decode(format.as_deref())
        .map_err(|e| unreadable("the format of the ownership records", e.len))?;
    Ok(format == AppFormat::RecordedHead)
}

/// A small object that may not be there.
async fn setting(store: &Arc<dyn ObjectStore>, key: &str) -> Result<Option<bytes::Bytes>, String> {
    match get(store, &StorePath::from(key), None, RECORD_MAX).await {
        Ok(body) => Ok(Some(body)),
        Err(Error::Missing(_)) => Ok(None),
        Err(why) => Err(why.to_string()),
    }
}

async fn brought_back(
    store: &Arc<dyn ObjectStore>,
    at: &str,
) -> Result<Option<RestoredTo>, String> {
    match setting(store, at).await? {
        None => Ok(None),
        Some(body) => restored_to::decode(&body)
            .map(Some)
            .ok_or_else(|| format!("{at} is unreadable")),
    }
}

/// How far the end of a history that was read is certain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing {
    /// The app does not go by its records: the listing alone was read, as ever.
    ByListing,
    /// The ownership record says that this is the actor's history.
    Certified,
    /// Nothing says so, and why. It may be shown, not kept and not written back.
    Provisional(Why),
}

impl Standing {
    /// In one word, as commands print it; `None` for an app that does not go by its records.
    pub const fn name(&self) -> Option<&'static str> {
        match self {
            Self::ByListing => None,
            Self::Certified => Some("certified"),
            Self::Provisional(_) => Some("provisional"),
        }
    }

    /// Why it is provisional, if it is.
    pub const fn why(&self) -> Option<&Why> {
        match self {
            Self::Provisional(why) => Some(why),
            Self::ByListing | Self::Certified => None,
        }
    }

    /// Writes it into `out`, a JSON object that a command prints, with how many objects were
    /// `left_out`. Nothing is written for an app that does not go by its records.
    pub fn say(&self, left_out: usize, out: &mut serde_json::Value) {
        let Some(name) = self.name() else { return };
        out["standing"] = name.into();
        out["left_out"] = left_out.into();
        if let Some(why) = self.why() {
            out["provisional_because"] = why.to_string().into();
        }
    }
}

/// Why a history is provisional.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Why {
    /// Whether the app goes by its records is not known.
    #[error("whether the app goes by its ownership records was not read ({0})")]
    Gate(String),
    /// There is no record.
    #[error("the actor has no ownership record")]
    NoRecord,
    /// The record was not read, or cannot be.
    #[error("the actor's ownership record was not read ({0})")]
    Unread(String),
    /// It changed at each look.
    #[error("the actor's ownership record changed while its history was listed")]
    Changed,
    /// It names another end, or none.
    #[error("the actor's ownership record does not say yet that its history ends here")]
    NotSaid,
}

/// What a history is certified by.
#[derive(Debug, Clone)]
enum By {
    Listing,
    /// The restore of the whole app, which nothing has touched the actor since.
    Restore,
    /// The record: by its stamp and its generation, for each end asked for.
    Record,
    Nothing(Why),
}

/// An actor's history as a reader found it.
#[derive(Debug, Clone)]
pub struct Looked {
    /// The objects that count.
    pub objects: BTreeMap<String, ObjectMeta>,
    /// Those left out: of holds that nobody built on.
    pub left_out: BTreeMap<String, ObjectMeta>,
    /// The record, if the app goes by it and it was read.
    pub record: Option<OwnerRecord>,
    /// The record's ETag, for whoever looks later whether it is still the same.
    pub record_etag: Option<String>,
    by: By,
}

impl Looked {
    /// The listing of an app that does not go by its records.
    pub fn by_listing(objects: BTreeMap<String, ObjectMeta>) -> Self {
        Self::with(objects, By::Listing)
    }

    const fn with(objects: BTreeMap<String, ObjectMeta>, by: By) -> Self {
        Self {
            objects,
            left_out: BTreeMap::new(),
            record: None,
            record_etag: None,
            by,
        }
    }

    /// Everything that was listed, with what was left out.
    pub fn listed(&self) -> impl Iterator<Item = (&String, &ObjectMeta)> {
        self.objects.iter().chain(&self.left_out)
    }

    /// What was listed of the object `name`, left out or not.
    pub fn meta(&self, name: &str) -> Option<&ObjectMeta> {
        self.objects.get(name).or_else(|| self.left_out.get(name))
    }

    /// Whether nothing says that the actor is still there: it has no record, or that of a
    /// removal; or its app does not go by its records, and nobody asked. An actor without any
    /// history that has one lost it.
    pub const fn may_be_removed(&self) -> bool {
        matches!(
            self.by,
            By::Listing | By::Restore | By::Nothing(Why::NoRecord)
        )
    }

    /// The head and the stamp by which objects were left out, if the record has them.
    pub fn stamp(&self) -> Option<Stamp> {
        let recorded = self.record.as_ref().and_then(Requirement::of_record);
        recorded.as_ref().and_then(Stamp::of)
    }

    /// Says in `result`, an export of [`Looked::objects`], how it stands.
    pub(super) fn tell(&self, result: &mut Export) {
        result.standing = self.standing(result.listed_head);
        result.left_out = self.left_out.len();
    }

    /// How certain it is that the history ends at `end`, where a plan of
    /// [`Looked::objects`] does.
    pub fn standing(&self, end: SegmentId) -> Standing {
        let generation = match &self.by {
            By::Listing => return Standing::ByListing,
            By::Restore => return Standing::Certified,
            By::Nothing(why) => return Standing::Provisional(why.clone()),
            By::Record => self.record.as_ref().map(|r| r.generation),
        };
        if generation.is_some_and(|g| ancestry::is_certified(end, g, self.stamp())) {
            Standing::Certified
        } else {
            Standing::Provisional(Why::NotSaid)
        }
    }

    /// The witness that may have acknowledged writes of the actor which the bucket lacks,
    /// where a plan of [`Looked::objects`] ends at `end`: an earlier hold left them with it,
    /// and no hold has fetched them since. None if the record says that `end` has them.
    ///
    /// Not the witness of a hold that goes on: how far behind that one's history is, nothing
    /// in the bucket tells.
    pub fn on_witness(&self, end: SegmentId) -> Option<NodeName> {
        let recorded = self.record.as_ref()?.recorded.as_ref()?;
        let tail = recorded.tail?;
        // A lower bound is no more than what that hold began from.
        let all = recorded.completeness == Completeness::Complete;
        let reached = matches!(
            recorded.head,
            Position::Known { generation, txid, .. }
                if (end.generation, end.txid) >= (generation, txid)
        );
        (!(all && reached)).then_some(tail.node)
    }
}

/// An ownership record as read once.
enum Read {
    Body(bytes::Bytes, Option<String>),
    Absent,
    Failed(String),
}

async fn record(store: &Arc<dyn ObjectStore>, at: &StorePath) -> Read {
    let mut last = String::new();
    for _ in 0..super::super::READ_ATTEMPTS {
        let read = async {
            let found = store.get(at).await?;
            if found.meta.size > RECORD_MAX {
                return Ok(None);
            }
            let etag = found.meta.e_tag.clone();
            Ok::<_, object_store::Error>(Some((found.bytes().await?, etag)))
        };
        match tokio::time::timeout(super::super::READ_IDLE, read).await {
            Ok(Ok(Some((body, etag)))) => return Read::Body(body, etag),
            Ok(Ok(None)) => return Read::Failed("it is too large".into()),
            Ok(Err(object_store::Error::NotFound { .. })) => return Read::Absent,
            Ok(Err(e)) => last = e.to_string(),
            Err(_) => last = "no answer".into(),
        }
    }
    Read::Failed(last)
}

/// Reads the history of the actor whose ownership record is at `owner`, in an app whose gate
/// is `gate`; `list` gives the objects of its history, by their names in its folder.
///
/// Without a record that can be read the listing is still given, as provisional: whoever may
/// not read `owners/` can look.
///
/// # Errors
/// The history could not be listed.
pub async fn look<E, F>(
    store: &Arc<dyn ObjectStore>,
    owner: &StorePath,
    gate: &Gate,
    list: impl Fn() -> F,
) -> Result<Looked, E>
where
    F: Future<Output = Result<BTreeMap<String, ObjectMeta>, E>>,
{
    let without = |objects, why| Looked::with(objects, By::Nothing(why));
    let (marker, restored) = match gate {
        Gate::Shut => return Ok(Looked::by_listing(list().await?)),
        Gate::Unknown(why) => return Ok(without(list().await?, Why::Gate(why.clone()))),
        Gate::Open { at, restored } => (at, restored),
    };
    // The first read before the listing: a hold that takes the actor after it is seen by the
    // second. A record never has the same bytes twice, since its generation or stamp rises.
    let mut before = record(store, owner).await;
    let mut looks = 1;
    loop {
        let objects = list().await?;
        let after = record(store, owner).await;
        match (&before, &after) {
            (_, Read::Failed(why)) => return Ok(without(objects, Why::Unread(why.clone()))),
            (Read::Body(was, _), Read::Body(is, etag)) if was == is => {
                return Ok(by_record(objects, is, etag.clone()));
            }
            (Read::Absent, Read::Absent) => {
                let as_restored = restored.as_ref().is_some_and(|restored| {
                    let listing = Listing::from_keys(objects.keys().map(String::as_str));
                    restored.left(listing.highest_generation())
                });
                // Read again after the listing: another restore would have removed it, with
                // all that was listed.
                let still =
                    as_restored && brought_back(store, marker).await == Ok(restored.clone());
                let by = if still {
                    By::Restore
                } else {
                    By::Nothing(Why::NoRecord)
                };
                return Ok(Looked::with(objects, by));
            }
            _ if looks == LOOKS => return Ok(without(objects, Why::Changed)),
            _ => before = after,
        }
        looks += 1;
    }
}

/// The ownership record's key of the actor at `tail` (`<class>/<encoded name>`, as written).
pub fn owner_of(root: &StateRoot, tail: &str) -> StorePath {
    StorePath::from(root.bucket_key(Family::Owners, tail))
}

/// Leaves out of `objects` what the record `body` says is not of the history.
fn by_record(
    mut objects: BTreeMap<String, ObjectMeta>,
    body: &bytes::Bytes,
    etag: Option<String>,
) -> Looked {
    let Some(record) = OwnerRecord::decode(body) else {
        let why = if wasmkeep_cluster::removal::Mark::decode(body).is_some() {
            Why::NoRecord
        } else {
            Why::Unread("it does not decode".into())
        };
        return Looked::with(objects, By::Nothing(why));
    };
    let names = |listing: &Listing| -> HashSet<String> {
        let segments = listing.segments.iter().map(segment_key);
        let snapshots = listing.snapshots.iter().map(|id| snapshot_key(*id));
        segments.chain(snapshots).collect()
    };
    let mut listing = Listing::from_keys(objects.keys().map(String::as_str));
    let mut gone = names(&listing);
    let recorded = Requirement::of_record(&record);
    let mut left_out = BTreeMap::new();
    if ancestry::leave_out(&mut listing, recorded.as_ref()) > 0 {
        for kept in names(&listing) {
            gone.remove(&kept);
        }
        for name in gone {
            left_out.extend(objects.remove_entry(&name));
        }
    }
    Looked {
        left_out,
        record: Some(record),
        record_etag: etag,
        ..Looked::with(objects, By::Record)
    }
}

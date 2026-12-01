//! The generation floor of an app
//! ([ADR 0045](../../../docs/adr/0045-the-generation-floor-of-a-restored-app.md)):
//! one object per app, `state/<tenant>/<app>/generation-floor`, below
//! which no actor of the app gets a first ownership record. A whole-app
//! restore writes it once the app's upgrade floor is `0.10`, where it
//! wrote one per-actor lease marker before; `wasmkeep cluster markers
//! clean` moves the markers that exist into it and deletes them.
//!
//! - [`GenerationFloor`], [`decode`] and [`raise`]: the object, exact,
//!   written only upward by conditional writes.
//! - [`seed`]: an actor's first generation at its first acquisition
//!   (section 2, as built in 0.11): the keys and the generation floor,
//!   and only under a floor that says `markers none`. No per-actor
//!   marker is read or written by a node any more.
//! - [`create_if_empty`]: the floor of an app that holds nothing,
//!   `markers none`, written by a starting node.
//! - [`plan_clean`] and [`clean`]: the cleanup (section 4), which raises
//!   the floor before it deletes a marker that is the only carrier of a
//!   seed.

use crate::app_format::floor::Minor;
use crate::lease::{Bucket, BucketError, Clock, LeaseConfig, LeaseRecord, Version};
use crate::node_lease::decode_marker;
#[cfg(test)]
use crate::node_lease::encode_marker;
use crate::state_root::{Family, StateRoot};

/// The object's first line.
pub const HEADER: &str = "wasmkeep-generation-floor 1";

/// The object's name under the app's state root.
pub const NAME: &str = "generation-floor";

/// The minor version whose tree writes the object, and from whose floor
/// the per-actor marker is no longer written (ADR 0045, section 5).
pub const SINCE: Minor = Minor {
    major: 0,
    minor: 10,
};

/// The capability word every node that reads the object announces.
pub const WORD: &str = "genfloor";

/// The object's key under the bucket prefix: `state/<tenant>/<app>/generation-floor`.
pub fn key(root: &StateRoot) -> String {
    format!("{}{NAME}", root.bucket())
}

/// Whether per-actor markers may be left under the app.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Markers {
    /// Some may be: a node reads the actor's marker at a first
    /// acquisition.
    Kept,
    /// Readers may ignore any marker left: none carries a generation its
    /// actor's keys, record or the floor does not, and a node skips the
    /// marker's read. Not a promise that none exists: an acquisition that
    /// read the upgrade floor just before the finalize may land its marker
    /// (its actor's keys alone) after this is written.
    None,
}

/// What the object says (absent: [`GenerationFloor::ABSENT`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationFloor {
    /// No actor of the app gets a first ownership record at or below it.
    pub generation: u64,
    /// Whether markers may be left.
    pub markers: Markers,
}

impl GenerationFloor {
    /// What an absent object reads as: generation 0, markers kept.
    pub const ABSENT: Self = Self {
        generation: 0,
        markers: Markers::Kept,
    };

    /// The object's body, exactly.
    pub fn encode(&self) -> Vec<u8> {
        let markers = match self.markers {
            Markers::Kept => "kept",
            Markers::None => "none",
        };
        format!("{HEADER}\n{}\nmarkers {markers}\n", self.generation).into_bytes()
    }

    /// The higher of both: the generation upward, `kept` to `none` only.
    #[must_use]
    pub fn max(self, other: Self) -> Self {
        Self {
            generation: self.generation.max(other.generation),
            markers: self.markers.max(other.markers),
        }
    }
}

/// The object holds something this version cannot read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the app's generation floor is unreadable ({len} bytes)")]
pub struct Unreadable {
    /// Its length.
    pub len: usize,
}

/// What a read of the object gives: only the exact form
/// [`GenerationFloor::encode`] writes is read; absent is
/// [`GenerationFloor::ABSENT`].
///
/// # Errors
/// Anything else.
pub fn decode(body: Option<&[u8]>) -> Result<GenerationFloor, Unreadable> {
    let Some(body) = body else {
        return Ok(GenerationFloor::ABSENT);
    };
    let unreadable = Unreadable { len: body.len() };
    let text = std::str::from_utf8(body).map_err(|_| unreadable.clone())?;
    let rest = text
        .strip_prefix(HEADER)
        .and_then(|t| t.strip_prefix('\n'))
        .ok_or_else(|| unreadable.clone())?;
    let (number, rest) = rest.split_once('\n').ok_or_else(|| unreadable.clone())?;
    let generation = crate::recorded_head::number(number).ok_or_else(|| unreadable.clone())?;
    let markers = match rest {
        "markers kept\n" => Markers::Kept,
        "markers none\n" => Markers::None,
        _ => return Err(unreadable),
    };
    let floor = GenerationFloor {
        generation,
        markers,
    };
    if floor.encode() != body {
        return Err(unreadable);
    }
    Ok(floor)
}

/// Why the object could not be read or written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FloorError {
    /// Its body is not one this version reads: nothing is written over it.
    #[error(
        "the app's generation floor `{key}` is unreadable ({len} bytes); refusing to write. \
         It has no repair command: rewrite it by hand"
    )]
    Unreadable {
        /// The key.
        key: String,
        /// Its length.
        len: usize,
    },
    /// The bucket did not answer, or other writers won every race.
    #[error("the bucket: {0}")]
    Bucket(String),
}

/// Reads the object at `key`.
///
/// # Errors
/// Unreadable (naming the key), or the bucket did not answer.
pub async fn read<B: Bucket>(
    bucket: &B,
    key: &str,
) -> Result<(GenerationFloor, Option<Version>), FloorError> {
    let read = bucket
        .get(key)
        .await
        .map_err(|e| FloorError::Bucket(e.to_string()))?;
    let floor = decode(read.as_ref().map(|(body, _)| body.as_slice())).map_err(|e| {
        FloorError::Unreadable {
            key: key.to_owned(),
            len: e.len,
        }
    })?;
    Ok((floor, read.map(|(_, version)| version)))
}

/// Raises the object at `key` to at least `to` (its generation upward,
/// `kept` to `none`), by conditional writes only: created when absent,
/// replaced only at the version read. One already at or above `to` is
/// kept and nothing is written. A lost race is read again. Gives the
/// object as it is after.
///
/// # Errors
/// Unreadable (nothing written over it), or the bucket did not answer.
pub async fn raise<B: Bucket>(
    bucket: &B,
    key: &str,
    to: GenerationFloor,
) -> Result<GenerationFloor, FloorError> {
    for _ in 0..8 {
        let (found, version) = read(bucket, key).await?;
        let wanted = found.max(to);
        if version.is_some() && wanted == found {
            return Ok(found);
        }
        let written = match &version {
            Some(version) => bucket.replace(key, wanted.encode(), version).await,
            None => bucket.create(key, wanted.encode()).await,
        };
        match written {
            Ok(_) => return Ok(wanted),
            Err(BucketError::Conflict) => {}
            Err(e) => return Err(FloorError::Bucket(e.to_string())),
        }
    }
    Err(FloorError::Bucket(
        "other writers changed it on every try".to_owned(),
    ))
}

/// What an actor's per-actor lease key holds (ADR 0020, section 6), as
/// the cleanup reads it. No node reads these keys from 0.11 on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkerRead {
    /// Nothing.
    Absent,
    /// A marker (`wasmkeep-lease 2`) and the generation it carries.
    Marker(u64),
    /// A per-actor lease from before node leases (`wasmkeep-lease 1`),
    /// and the version read.
    Old(LeaseRecord, Version),
}

impl MarkerRead {
    /// The generation it carries (0 for nothing).
    pub fn generation(&self) -> u64 {
        match self {
            Self::Absent => 0,
            Self::Marker(n) => *n,
            Self::Old(old, _) => old.generation,
        }
    }
}

/// Whether a lease from before node leases is live by the old rules at
/// `now_ms`.
pub fn old_live(old: &LeaseRecord, now_ms: u64, config: &LeaseConfig) -> bool {
    old.expires_at_ms != 0 && now_ms <= old.expires_at_ms.saturating_add(config.grace_ms())
}

/// What `body` at a per-actor lease key is; `None` for neither form.
pub fn decode_lease_key(body: &[u8], version: Version) -> Option<MarkerRead> {
    if let Some(n) = decode_marker(body) {
        return Some(MarkerRead::Marker(n));
    }
    LeaseRecord::decode(body).map(|old| MarkerRead::Old(old, version))
}

/// The minor version from which a node refuses, at start, an app whose
/// generation floor does not say `markers none` (ADR 0045, section 6, as
/// built in 0.11): it no longer reads per-actor markers, so one left
/// under the app could carry a generation nothing else does.
pub const NONE_REQUIRED_SINCE: Minor = Minor {
    major: 0,
    minor: 11,
};

/// Whether `floor` lets a node that reads no per-actor marker seed the
/// app's actors: it says `markers none`. The one rule the node's start
/// check, its seed and `cluster upgrade status` share.
pub fn markers_cleaned(floor: GenerationFloor) -> bool {
    floor.markers == Markers::None
}

/// Why an actor's first generation could not be given.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SeedError {
    /// The bucket did not answer.
    #[error("the bucket: {0}")]
    Unavailable(String),
    /// The generation floor is unreadable.
    #[error("the app's generation floor `{key}` is unreadable ({len} bytes)")]
    Unreadable {
        /// The key.
        key: String,
        /// Its length.
        len: usize,
    },
    /// The generation floor does not say `markers none`: a per-actor
    /// marker left under the app may carry a generation this version no
    /// longer reads.
    #[error(
        "the app's generation floor `{key}` does not say `markers none`: per-actor markers may \
         be left, and this version no longer reads them. Run `wasmkeep cluster markers clean` \
         for the app"
    )]
    MarkersKept {
        /// The key.
        key: String,
    },
}

impl From<FloorError> for SeedError {
    fn from(e: FloorError) -> Self {
        match e {
            FloorError::Unreadable { key, len } => Self::Unreadable { key, len },
            FloorError::Bucket(why) => Self::Unavailable(why),
        }
    }
}

/// The seed of an actor's first ownership record (ADR 0045, section 2, as
/// built in 0.11): the record goes at that + 1. `keys_generation` is the
/// highest generation the actor's history keys carry. One read, the
/// app's generation floor at `floor_key` (never cached: a restore may
/// raise it); nothing is written, and no per-actor marker is read.
///
/// With `require_none` (a node of [`NONE_REQUIRED_SINCE`] or later) it
/// fails closed: a floor that does not say `markers none` gives no seed,
/// since a marker the cleanup has not folded yet could carry a generation
/// above the keys and the floor. Without it (a build that reports an
/// earlier version: this tree before its version is raised), the keys and
/// the floor alone.
///
/// # Errors
/// The bucket did not answer, the floor is unreadable, or, with
/// `require_none`, it does not say `markers none`.
pub async fn seed<B: Bucket>(
    bucket: &B,
    floor_key: &str,
    keys_generation: u64,
    require_none: bool,
) -> Result<u64, SeedError> {
    let (floor, _) = read(bucket, floor_key).await?;
    if !require_none {
        return Ok(keys_generation.max(floor.generation));
    }
    seed_from(floor, keys_generation).ok_or_else(|| SeedError::MarkersKept {
        key: floor_key.to_owned(),
    })
}

/// [`seed`]'s decision from what it read: the higher of `keys_generation`
/// and the floor's generation, or `None` for a floor that does not say
/// `markers none`.
pub fn seed_from(floor: GenerationFloor, keys_generation: u64) -> Option<u64> {
    markers_cleaned(floor).then(|| keys_generation.max(floor.generation))
}

/// The floor an app that holds nothing is given (generation 0, `markers
/// none`): with nothing under its state, no marker can be left.
pub const EMPTY: GenerationFloor = GenerationFloor {
    generation: 0,
    markers: Markers::None,
};

/// What [`create_if_empty`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Empty {
    /// The object exists: as read (or as another writer left it).
    Found(GenerationFloor),
    /// It was absent and the app holds nothing: created as [`EMPTY`].
    Created(GenerationFloor),
    /// It is absent and the app holds something under its state: nothing
    /// written.
    HasState,
    /// It is absent, the app holds nothing, and it was deleted (its
    /// tombstone, `apps/<tenant>/<app>/deleted`): nothing written, so that
    /// `deploy --recreate` finds the app's prefixes empty.
    Deleted,
    /// It is absent, the app holds nothing, and the gate is closed (the
    /// upgrade floor below [`SINCE`], or a live node without [`WORD`]):
    /// nothing written.
    Gated,
}

/// Gives an app that holds nothing its generation floor, `markers none`
/// (ADR 0045, as built in 0.11): when the object at `root`'s
/// [`key`] is absent and no object lives under `state/<tenant>/<app>/`
/// (one listing, read no further than its first key; it is not sent when
/// the object exists), and the app has no tombstone (one GET, only then).
/// Created by conditional write ([`raise`]), so two
/// writers agree and an interrupted one is done again by the next. This
/// is not the cleanup: with nothing under the state there is no marker to
/// fold or delete. `gate` is asked last, right before the write: whether
/// the object's gate is open (the upgrade floor at [`SINCE`], every live
/// node of the app announcing [`WORD`]).
///
/// # Errors
/// The object is unreadable, or the bucket did not answer.
#[cfg(feature = "object-store")]
pub async fn create_if_empty(
    bucket: &crate::object_store::ObjectStoreBucket,
    root: &StateRoot,
    gate: impl AsyncFnOnce() -> bool,
) -> Result<Empty, FloorError> {
    let floor_key = key(root);
    let (found, version) = read(bucket, &floor_key).await?;
    if version.is_some() {
        return Ok(Empty::Found(found));
    }
    if bucket
        .any_key(&root.bucket())
        .await
        .map_err(|e| FloorError::Bucket(e.to_string()))?
    {
        return Ok(Empty::HasState);
    }
    let tombstone = format!("apps/{}/{}/deleted", root.tenant(), root.app());
    if bucket
        .get(&tombstone)
        .await
        .map_err(|e| FloorError::Bucket(e.to_string()))?
        .is_some()
    {
        return Ok(Empty::Deleted);
    }
    if !gate().await {
        return Ok(Empty::Gated);
    }
    raise(bucket, &floor_key, EMPTY).await.map(Empty::Created)
}

/// One app's generation floor as `cluster upgrade status` reads it (the
/// check before nodes of [`NONE_REQUIRED_SINCE`] start): whether such a
/// node would start on it, read from the bucket alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppMarkers {
    /// The app, `tenant/app`.
    pub app: String,
    /// Its upgrade floor record: `Ok(None)` without one, `Err` with the
    /// length of a body this version cannot read.
    pub upgrade_floor: Result<Option<Minor>, usize>,
    /// Its generation floor: `Ok(None)` without one, `Err` with the length
    /// of a body this version cannot read.
    pub floor: Result<Option<GenerationFloor>, usize>,
    /// Whether anything lives under its state; read only when the floor
    /// does not say `markers none`.
    pub has_state: Option<bool>,
    /// Its tombstone (`apps/<tenant>/<app>/deleted`) exists; read only
    /// when its state is empty and its floor does not say `none`.
    pub deleted: bool,
}

impl AppMarkers {
    /// Whether a node of [`NONE_REQUIRED_SINCE`] starts on it: the floor
    /// says `markers none`; or the app holds nothing and either it was
    /// deleted (nothing to serve), or its upgrade floor lets a starting
    /// node create the floor ([`create_if_empty`]), or it has no upgrade
    /// floor record yet (a starting node creates both: the first at its own
    /// version).
    pub fn ready(&self) -> bool {
        match self.floor {
            Ok(Some(f)) if markers_cleaned(f) => true,
            Err(_) => false,
            Ok(_) => {
                self.has_state == Some(false)
                    && (self.deleted
                        || self.upgrade_floor == Ok(None)
                        || self.upgrade_floor_in_force().is_some_and(|f| f >= SINCE))
            }
        }
    }

    fn upgrade_floor_in_force(&self) -> Option<Minor> {
        self.upgrade_floor
            .ok()
            .map(crate::app_format::floor::in_force)
    }

    /// One word for the text and the JSON: `cleaned`, `empty`, `deleted`,
    /// `not cleaned` or `unreadable`.
    pub fn state(&self) -> &'static str {
        match (&self.floor, self.ready()) {
            (Ok(Some(f)), _) if markers_cleaned(*f) => "cleaned",
            (Err(_), _) => "unreadable",
            (_, true) if self.deleted => "deleted",
            (_, true) => "empty",
            (_, false) => "not cleaned",
        }
    }

    /// What it means, and what to do, in one sentence; `bucket` is the URL
    /// the operator gave.
    pub fn detail(&self, bucket: &str) -> String {
        let floor = self.upgrade_floor_in_force();
        let clean = format!(
            "`wasmkeep cluster markers clean --bucket {bucket} --app {} --yes`",
            self.app
        );
        match self.state() {
            "cleaned" => "the generation floor says `markers none`: nodes of 0.11 start".to_owned(),
            "unreadable" => format!(
                "the generation floor is unreadable ({} bytes): no node of 0.11 starts until it \
                 is rewritten by hand",
                self.floor.err().unwrap_or_default()
            ),
            "deleted" => "deleted, nothing under its state: nothing to clean".to_owned(),
            "empty" => "nothing under its state: a node of 0.11 gives it `markers none` at start"
                .to_owned(),
            _ => match floor {
                Some(f) if f >= SINCE => format!(
                    "per-actor markers may be left, and nodes of 0.11 refuse the app: run {clean}"
                ),
                Some(f) => format!(
                    "the upgrade floor is {f}: finish the upgrade to {SINCE} (`wasmkeep cluster \
                     upgrade finalize`), then run {clean}; nodes of 0.11 refuse the app until \
                     then"
                ),
                None => format!(
                    "the upgrade floor is unreadable ({} bytes); nodes of 0.11 refuse the app",
                    self.upgrade_floor.err().unwrap_or_default()
                ),
            },
        }
    }
}

/// Every app under the bucket prefix that has state
/// (`state/<tenant>/<app>/`) or a deploy folder (`apps/<tenant>/<app>/`),
/// sorted: with the apps that have registered nodes, what `cluster
/// upgrade status` checks, dormant apps included. Two listings per
/// tenant, no body read.
///
/// # Errors
/// The bucket did not answer.
pub async fn apps_in_bucket<B: crate::store::Store>(
    bucket: &B,
) -> Result<Vec<String>, BucketError> {
    let mut apps = Vec::new();
    for root in ["state/", "apps/"] {
        for tenant in bucket.list_dirs(root).await? {
            for app in bucket.list_dirs(&format!("{root}{tenant}/")).await? {
                apps.push(format!("{tenant}/{app}"));
            }
        }
    }
    apps.sort();
    apps.dedup();
    Ok(apps)
}

/// Reads [`AppMarkers`] for `app` (`tenant/app`): its upgrade floor and
/// generation floor, and, unless the latter says `markers none`, whether
/// anything lives under its state (a listing read no further than its
/// first key) and, when nothing does, its tombstone. Writes nothing.
///
/// # Errors
/// The bucket did not answer.
#[cfg(feature = "object-store")]
pub async fn read_app_markers(
    bucket: &crate::object_store::ObjectStoreBucket,
    app: &str,
) -> Result<AppMarkers, BucketError> {
    let (tenant, name) = app.split_once('/').unwrap_or((app, ""));
    let root = StateRoot::new("", tenant, name);
    let upgrade_floor = bucket
        .get(&crate::app_format::floor::relative_key(tenant, name))
        .await?;
    let upgrade_floor =
        crate::app_format::floor::decode(upgrade_floor.as_ref().map(|(b, _)| b.as_slice()))
            .map_err(|e| e.len);
    let floor = match read(bucket, &key(&root)).await {
        Ok((f, Some(_))) => Ok(Some(f)),
        Ok((_, None)) => Ok(None),
        Err(FloorError::Unreadable { len, .. }) => Err(len),
        Err(FloorError::Bucket(e)) => return Err(BucketError::Unavailable(e)),
    };
    let mut out = AppMarkers {
        app: app.to_owned(),
        upgrade_floor,
        floor,
        has_state: None,
        deleted: false,
    };
    if !matches!(out.floor, Ok(Some(f)) if markers_cleaned(f)) {
        let has = bucket.any_key(&root.bucket()).await?;
        out.has_state = Some(has);
        if !has {
            out.deleted = bucket
                .get(&format!("apps/{tenant}/{name}/deleted"))
                .await?
                .is_some();
        }
    }
    Ok(out)
}

/// One key under the app's `leases/` and what the cleanup does with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Leftover {
    /// The actor's ownership record is at or above the marker's number:
    /// the record carries it. Deleted.
    Carried {
        /// The key, under the bucket prefix.
        key: String,
        /// The marker's number.
        generation: u64,
    },
    /// The marker (or an old lease that is not live) is the only carrier:
    /// its number is folded into the floor first, then it is deleted.
    Folded {
        /// The key, under the bucket prefix.
        key: String,
        /// The generation it carries.
        generation: u64,
    },
}

impl Leftover {
    /// The key.
    pub fn key(&self) -> &str {
        match self {
            Self::Carried { key, .. } | Self::Folded { key, .. } => key,
        }
    }
}

/// The per-marker rule of the cleanup (ADR 0045, section 4): `record`
/// the actor's ownership record's generation, if it has one.
pub fn judge(key: String, generation: u64, record: Option<u64>) -> Leftover {
    if record.is_some_and(|r| r >= generation) {
        Leftover::Carried { key, generation }
    } else {
        Leftover::Folded { key, generation }
    }
}

/// What the cleanup found, before it writes anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanPlan {
    /// The generation floor's key.
    pub floor_key: String,
    /// The generation floor as read.
    pub floor: GenerationFloor,
    /// Every key under `leases/`, judged.
    pub leftovers: Vec<Leftover>,
}

impl CleanPlan {
    /// The floor the run raises to before any delete: the highest folded
    /// generation, or `None` when the floor already covers every one.
    pub fn raise_to(&self) -> Option<u64> {
        self.leftovers
            .iter()
            .filter_map(|l| match l {
                Leftover::Folded { generation, .. } => Some(*generation),
                Leftover::Carried { .. } => None,
            })
            .max()
            .filter(|g| *g > self.floor.generation)
    }

    /// How many the record carries, and how many are folded.
    pub fn counts(&self) -> (usize, usize) {
        let carried = self
            .leftovers
            .iter()
            .filter(|l| matches!(l, Leftover::Carried { .. }))
            .count();
        (carried, self.leftovers.len() - carried)
    }
}

/// Why the cleanup stopped.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CleanError {
    /// A per-actor lease from before node leases is live by the old rules.
    #[error(
        "`{key}` is a per-actor lease from before node leases, held by `{node}` and live by \
         the old rules: a binary older than 0.4 may run against this bucket. Stop it; nothing \
         was deleted"
    )]
    Live {
        /// The key.
        key: String,
        /// The node it names.
        node: String,
    },
    /// A key under `leases/` or an ownership record this version cannot
    /// read.
    #[error("`{key}` is not a marker, an old lease or an ownership record this version reads")]
    Unknown {
        /// The key.
        key: String,
    },
    /// The generation floor.
    #[error(transparent)]
    Floor(#[from] FloorError),
}

/// Reads what the cleanup of `root`'s app works on (ADR 0045, section 4):
/// every key under its `leases/`, each with the actor's ownership record.
/// Writes nothing.
///
/// # Errors
/// A live old lease, a key it cannot read, an unreadable generation floor,
/// or the bucket did not answer.
pub async fn plan_clean<B: crate::store::Store, C: Clock>(
    bucket: &B,
    root: &StateRoot,
    clock: &C,
    config: &LeaseConfig,
) -> Result<CleanPlan, CleanError> {
    let bucket_err = |e: BucketError| CleanError::Floor(FloorError::Bucket(e.to_string()));
    let floor_key = key(root);
    let (floor, _) = read(bucket, &floor_key).await?;
    let leases = format!("{}/", root.base(Family::Leases));
    let owners = format!("{}/", root.base(Family::Owners));
    let mut leftovers = Vec::new();
    for meta in bucket.list(&leases).await.map_err(bucket_err)? {
        let key = meta.key;
        let Some(tail) = key.strip_prefix(&leases) else {
            continue;
        };
        // Deleted since the listing: nothing to carry.
        let Some((body, version)) = bucket.get(&key).await.map_err(bucket_err)? else {
            continue;
        };
        let read = decode_lease_key(&body, version)
            .ok_or_else(|| CleanError::Unknown { key: key.clone() })?;
        if let MarkerRead::Old(old, _) = &read
            && old_live(old, clock.now_ms(), config)
        {
            return Err(CleanError::Live {
                key,
                node: old.owner.clone(),
            });
        }
        let owner = format!("{owners}{tail}");
        let record = match bucket.get(&owner).await.map_err(bucket_err)? {
            None => None,
            Some((body, _)) => Some(
                crate::node_lease::OwnerRecord::decode(&body)
                    .ok_or(CleanError::Unknown { key: owner })?
                    .generation,
            ),
        };
        leftovers.push(judge(key, read.generation(), record));
    }
    Ok(CleanPlan {
        floor_key,
        floor,
        leftovers,
    })
}

/// What [`clean`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cleaned {
    /// The keys deleted.
    pub deleted: usize,
    /// The generation floor after the run.
    pub floor: GenerationFloor,
    /// Keys under `leases/` the listing after the deletes still showed
    /// (written meanwhile): `markers none` was not written.
    pub left: usize,
}

/// Runs `plan` (ADR 0045, section 4): raises the generation floor to the
/// highest folded number in one conditional write, **then** deletes each
/// key; when a listing after the deletes shows `leases/` empty, writes
/// `markers none`. Idempotent; an interrupt at any point leaves every
/// actor's next generation above what its history carried, since no
/// marker that is the only carrier is deleted before the floor covers it.
///
/// # Errors
/// An unreadable generation floor, or the bucket did not answer.
pub async fn clean<B: crate::store::Store>(
    bucket: &B,
    root: &StateRoot,
    plan: &CleanPlan,
) -> Result<Cleaned, CleanError> {
    let bucket_err = |e: BucketError| CleanError::Floor(FloorError::Bucket(e.to_string()));
    let mut floor = plan.floor;
    if let Some(to) = plan.raise_to() {
        floor = raise(
            bucket,
            &plan.floor_key,
            GenerationFloor {
                generation: to,
                markers: Markers::Kept,
            },
        )
        .await?;
    }
    for leftover in &plan.leftovers {
        bucket.delete(leftover.key()).await.map_err(bucket_err)?;
    }
    let leases = format!("{}/", root.base(Family::Leases));
    let left = bucket.list(&leases).await.map_err(bucket_err)?.len();
    if left == 0 {
        floor = raise(
            bucket,
            &plan.floor_key,
            GenerationFloor {
                generation: 0,
                markers: Markers::None,
            },
        )
        .await?;
    }
    Ok(Cleaned {
        deleted: plan.leftovers.len(),
        floor,
        left,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn floor(generation: u64, markers: Markers) -> GenerationFloor {
        GenerationFloor {
            generation,
            markers,
        }
    }

    #[test]
    fn the_generation_floor_is_absent_exact_or_refused() {
        assert_eq!(decode(None), Ok(GenerationFloor::ABSENT));
        assert_eq!(
            floor(7, Markers::Kept).encode(),
            b"wasmkeep-generation-floor 1\n7\nmarkers kept\n"
        );
        for f in [
            floor(0, Markers::Kept),
            floor(1, Markers::None),
            floor(u64::MAX, Markers::None),
        ] {
            assert_eq!(decode(Some(&f.encode())), Ok(f));
        }
        for bad in [
            &b""[..],
            b"wasmkeep-generation-floor 1\n",
            b"wasmkeep-generation-floor 1\n7\n",
            b"wasmkeep-generation-floor 1\n7\nmarkers kept",
            b"wasmkeep-generation-floor 1\n7\nmarkers kept\n\n",
            b"wasmkeep-generation-floor 1\n7\nmarkers some\n",
            b"wasmkeep-generation-floor 1\n07\nmarkers kept\n",
            b"wasmkeep-generation-floor 1\n+7\nmarkers kept\n",
            b"wasmkeep-generation-floor 1\n-7\nmarkers kept\n",
            b"wasmkeep-generation-floor 1\n7 \nmarkers kept\n",
            b"wasmkeep-generation-floor 1\n18446744073709551616\nmarkers kept\n",
            b"wasmkeep-generation-floor 1\r\n7\nmarkers kept\n",
            b"wasmkeep-generation-floor 2\n7\nmarkers kept\n",
            b" wasmkeep-generation-floor 1\n7\nmarkers kept\n",
        ] {
            assert_eq!(
                decode(Some(bad)),
                Err(Unreadable { len: bad.len() }),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn the_floor_only_goes_up() {
        let a = floor(5, Markers::None);
        let b = floor(9, Markers::Kept);
        assert_eq!(a.max(b), floor(9, Markers::None));
        assert_eq!(b.max(a), floor(9, Markers::None));
        assert_eq!(GenerationFloor::ABSENT.max(a), a);
    }

    #[test]
    fn a_marker_is_deleted_only_when_its_record_carries_it() {
        assert!(matches!(
            judge("k".into(), 5, Some(5)),
            Leftover::Carried { .. }
        ));
        assert!(matches!(
            judge("k".into(), 5, Some(9)),
            Leftover::Carried { .. }
        ));
        assert!(matches!(
            judge("k".into(), 5, Some(4)),
            Leftover::Folded { generation: 5, .. }
        ));
        assert!(matches!(
            judge("k".into(), 5, None),
            Leftover::Folded { .. }
        ));
        let plan = CleanPlan {
            floor_key: String::new(),
            floor: floor(6, Markers::Kept),
            leftovers: vec![judge("a".into(), 5, None), judge("b".into(), 9, Some(9))],
        };
        assert_eq!(plan.raise_to(), None, "the floor covers 5 already");
        assert_eq!(plan.counts(), (1, 1));
        let plan = CleanPlan {
            leftovers: vec![judge("a".into(), 8, None), judge("c".into(), 7, Some(1))],
            ..plan
        };
        assert_eq!(plan.raise_to(), Some(8));
    }

    #[cfg(feature = "object-store")]
    mod bucket {
        use std::sync::Arc;

        use object_store::memory::InMemory;

        use super::*;
        use crate::object_store::ObjectStoreBucket;

        struct At(u64);
        impl Clock for At {
            fn now_ms(&self) -> u64 {
                self.0
            }
        }

        fn config() -> LeaseConfig {
            LeaseConfig::new(10_000, 5_000, 2_000, 1_000).unwrap()
        }

        fn bucket() -> ObjectStoreBucket {
            ObjectStoreBucket::new(Arc::new(InMemory::new()), String::new())
        }

        fn root() -> StateRoot {
            StateRoot::new("", "t", "a")
        }

        async fn body(b: &ObjectStoreBucket, key: &str) -> Option<Vec<u8>> {
            b.get(key).await.unwrap().map(|(body, _)| body)
        }

        #[tokio::test]
        async fn raise_creates_replaces_upward_and_never_over_junk() {
            let b = bucket();
            let k = key(&root());
            assert_eq!(k, "state/t/a/generation-floor");
            let to = floor(4, Markers::Kept);
            assert_eq!(raise(&b, &k, to).await.unwrap(), to);
            assert_eq!(raise(&b, &k, floor(2, Markers::Kept)).await.unwrap(), to);
            assert_eq!(
                raise(&b, &k, floor(0, Markers::None)).await.unwrap(),
                floor(4, Markers::None)
            );
            assert_eq!(
                raise(&b, &k, floor(9, Markers::Kept)).await.unwrap(),
                floor(9, Markers::None),
                "none is never turned back to kept"
            );
            crate::store::Store::put(&b, &k, b"junk".to_vec())
                .await
                .unwrap();
            let err = raise(&b, &k, to).await.unwrap_err();
            assert!(err.to_string().contains(&k), "{err}");
            assert_eq!(body(&b, &k).await.unwrap(), b"junk");
        }

        /// The seed reads the generation floor alone: the highest of the
        /// keys and the floor, nothing written, a marker under the app
        /// never read; an unreadable floor, or one that does not say
        /// `markers none` (absent included), gives no seed.
        #[tokio::test]
        async fn the_seed_reads_the_floor_alone_and_fails_closed() {
            let b = bucket();
            let fk = key(&root());
            let lk = "state/t/a/leases/c/x";
            // Absent reads as `markers kept`: refused.
            assert_eq!(
                seed(&b, &fk, 3, true).await,
                Err(SeedError::MarkersKept { key: fk.clone() })
            );
            raise(&b, &fk, floor(8, Markers::Kept)).await.unwrap();
            assert!(matches!(
                seed(&b, &fk, 3, true).await,
                Err(SeedError::MarkersKept { .. })
            ));
            // A build reporting a version before 0.11 seeds from the keys
            // and the floor whatever it says.
            assert_eq!(seed(&b, &fk, 3, false).await, Ok(8));
            // A marker above both is not read: the cleanup folded it
            // into the floor before `none` was written.
            crate::store::Store::put(&b, lk, encode_marker(50))
                .await
                .unwrap();
            raise(&b, &fk, floor(0, Markers::None)).await.unwrap();
            assert_eq!(
                seed(&b, &fk, 3, true).await,
                Ok(8),
                "the floor above the keys"
            );
            assert_eq!(
                seed(&b, &fk, 20, true).await,
                Ok(20),
                "the keys above the floor"
            );
            assert_eq!(body(&b, lk).await.unwrap(), encode_marker(50), "left");
            assert_eq!(body(&b, "state/t/a/leases/c/y").await, None);
            crate::store::Store::put(&b, &fk, b"junk".to_vec())
                .await
                .unwrap();
            assert!(matches!(
                seed(&b, &fk, 3, true).await,
                Err(SeedError::Unreadable { ref key, len: 4 }) if *key == fk
            ));
        }

        /// An app that holds nothing gets `markers none` once its gate is
        /// open (twice: the second finds it); one with anything under its
        /// state gets nothing, and an existing floor is read and left.
        #[tokio::test]
        async fn an_empty_app_gets_markers_none_and_no_other_does() {
            use crate::store::Store as _;
            let b = bucket();
            let r = root();
            assert_eq!(
                create_if_empty(&b, &r, async || false).await,
                Ok(Empty::Gated)
            );
            assert_eq!(body(&b, &key(&r)).await, None, "the gate closed: nothing");
            assert_eq!(
                create_if_empty(&b, &r, async || true).await,
                Ok(Empty::Created(EMPTY))
            );
            assert_eq!(
                create_if_empty(&b, &r, async || true).await,
                Ok(Empty::Found(EMPTY))
            );
            // Another app whose name starts with this one's is not state.
            let other = StateRoot::new("", "t", "ab");
            b.put(
                "state/t/a/owners/c/x",
                b"wasmkeep-owner 1\n- -\n4\n".to_vec(),
            )
            .await
            .unwrap();
            b.delete(&key(&r)).await.unwrap();
            assert_eq!(
                create_if_empty(&b, &r, async || true).await,
                Ok(Empty::HasState)
            );
            assert_eq!(body(&b, &key(&r)).await, None, "nothing written");
            assert_eq!(
                create_if_empty(&b, &other, async || true).await,
                Ok(Empty::Created(EMPTY))
            );
            // A deleted app that holds nothing: nothing written.
            let gone = StateRoot::new("", "t", "gone");
            b.put("apps/t/gone/deleted", b"x".to_vec()).await.unwrap();
            assert_eq!(
                create_if_empty(&b, &gone, async || true).await,
                Ok(Empty::Deleted)
            );
            assert_eq!(body(&b, &key(&gone)).await, None);
            raise(&b, &key(&r), floor(9, Markers::Kept)).await.unwrap();
            assert_eq!(
                create_if_empty(&b, &r, async || true).await,
                Ok(Empty::Found(floor(9, Markers::Kept)))
            );
        }

        /// A bucket whose deletes fail: the cleanup stops after its raise.
        struct NoDeletes(ObjectStoreBucket);
        impl Bucket for NoDeletes {
            async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
                self.0.get(key).await
            }
            async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
                self.0.create(key, body).await
            }
            async fn replace(
                &self,
                key: &str,
                body: Vec<u8>,
                expected: &Version,
            ) -> Result<Version, BucketError> {
                self.0.replace(key, body, expected).await
            }
        }
        impl crate::store::Store for NoDeletes {
            async fn list(
                &self,
                prefix: &str,
            ) -> Result<Vec<crate::store::ObjectMeta>, BucketError> {
                crate::store::Store::list(&self.0, prefix).await
            }
            async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
                self.0.list_dirs(prefix).await
            }
            async fn copy(&self, from: &str, to: &str) -> Result<(), BucketError> {
                self.0.copy(from, to).await
            }
            async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
                crate::store::Store::put(&self.0, key, body).await
            }
            async fn delete(&self, _key: &str) -> Result<(), BucketError> {
                Err(BucketError::Unavailable("refused".into()))
            }
        }

        /// The cleanup raises before it deletes: interrupted at its first
        /// delete, the floor already covers the only carrier, and every
        /// marker is still there.
        #[tokio::test]
        async fn the_cleanup_raises_before_its_first_delete() {
            use crate::store::Store as _;
            let b = NoDeletes(bucket());
            let r = root();
            b.put("state/t/a/leases/c/only", encode_marker(9))
                .await
                .unwrap();
            let plan = plan_clean(&b, &r, &At(0), &config()).await.unwrap();
            assert!(clean(&b, &r, &plan).await.is_err());
            assert_eq!(read(&b, &key(&r)).await.unwrap().0, floor(9, Markers::Kept));
            assert_eq!(
                body(&b.0, "state/t/a/leases/c/only").await.unwrap(),
                encode_marker(9)
            );
        }

        /// The cleanup's three cases, an interrupt after the floor's write
        /// (a rerun finishes), a live old lease (nothing deleted), and
        /// `markers none` once `leases/` is empty.
        #[tokio::test]
        async fn the_cleanup_raises_then_deletes() {
            use crate::store::Store as _;
            let b = bucket();
            let r = root();
            let clock = At(100_000);
            b.put("state/t/a/leases/c/carried", encode_marker(4))
                .await
                .unwrap();
            b.put(
                "state/t/a/owners/c/carried",
                b"wasmkeep-owner 1\n- -\n4\n".to_vec(),
            )
            .await
            .unwrap();
            b.put("state/t/a/leases/c/only", encode_marker(9))
                .await
                .unwrap();
            // A name the key escapes (`bg:lobby`), carried by its record.
            b.put("state/t/a/leases/c/bg%3Alobby", encode_marker(2))
                .await
                .unwrap();
            b.put(
                "state/t/a/owners/c/bg%3Alobby",
                b"wasmkeep-owner 1\n- -\n3\n".to_vec(),
            )
            .await
            .unwrap();
            b.put(
                "state/t/a/leases/c/old",
                b"wasmkeep-lease 1\nn1\n12\n2000\n".to_vec(),
            )
            .await
            .unwrap();
            let plan = plan_clean(&b, &r, &clock, &config()).await.unwrap();
            assert_eq!(plan.counts(), (2, 2));
            assert_eq!(plan.raise_to(), Some(12));
            // Interrupted after the floor's write: the markers are still
            // there and the floor covers them.
            raise(&b, &plan.floor_key, floor(12, Markers::Kept))
                .await
                .unwrap();
            let plan = plan_clean(&b, &r, &clock, &config()).await.unwrap();
            assert_eq!(plan.raise_to(), None);
            let done = clean(&b, &r, &plan).await.unwrap();
            assert_eq!(done.deleted, 4);
            assert_eq!(done.left, 0);
            assert_eq!(done.floor, floor(12, Markers::None));
            assert!(b.list("state/t/a/leases/").await.unwrap().is_empty());
            // A rerun changes nothing.
            let plan = plan_clean(&b, &r, &clock, &config()).await.unwrap();
            assert!(plan.leftovers.is_empty());
            assert_eq!(clean(&b, &r, &plan).await.unwrap().floor, done.floor);
            // A live old lease stops it before anything is written.
            b.put(
                "state/t/a/leases/c/live",
                b"wasmkeep-lease 1\nn2\n30\n100000\n".to_vec(),
            )
            .await
            .unwrap();
            let err = plan_clean(&b, &r, &clock, &config()).await.unwrap_err();
            assert!(
                matches!(err, CleanError::Live { ref node, .. } if node == "n2"),
                "{err}"
            );
            // Junk under leases/ stops it too.
            b.delete("state/t/a/leases/c/live").await.unwrap();
            b.put("state/t/a/leases/c/junk", b"x".to_vec())
                .await
                .unwrap();
            assert!(matches!(
                plan_clean(&b, &r, &clock, &config()).await,
                Err(CleanError::Unknown { .. })
            ));
        }
    }
}

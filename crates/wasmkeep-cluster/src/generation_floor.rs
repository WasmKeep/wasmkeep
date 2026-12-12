//! The generation floor of an app
//! ([ADR 0045](../../../docs/adr/0045-the-generation-floor-of-a-restored-app.md)):
//! one object per app, `state/<tenant>/<app>/generation-floor`, below
//! which no actor of the app gets a first ownership record. A whole-app
//! restore writes it once the app's upgrade floor is `0.10`, where it
//! wrote one per-actor lease marker before. The cleanup that moved the
//! markers left into it, `wasmkeep cluster markers clean`, was removed in
//! 0.15: an app whose floor does not say `markers none` is cleaned with a
//! `wasmkeep` of 0.14 ([`CLEANED_BY`], [`clean_with`]).
//!
//! - [`GenerationFloor`], [`decode`] and [`raise`]: the object, exact,
//!   written only upward by conditional writes.
//! - [`seed`]: an actor's first generation at its first acquisition
//!   (section 2, as built in 0.11): the keys and the generation floor,
//!   and only under a floor that says `markers none`. No per-actor
//!   marker is read or written by a node any more.
//! - [`create_if_empty`]: the floor of an app that holds nothing,
//!   `markers none`, written by a starting node.
//! - [`AppMarkers`]: what `cluster upgrade status` reports of each app.

use crate::app_format::floor::Minor;
use crate::lease::{Bucket, BucketError, Version};
use crate::state_root::StateRoot;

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

/// The last release whose `wasmkeep` has `cluster markers clean` (removed
/// in 0.15): the release an app whose markers are not cleaned passes
/// through.
pub const CLEANED_BY: Minor = Minor {
    major: 0,
    minor: 14,
};

/// The cleanup of `app` (`tenant/app`) under `bucket`, as a refusal names
/// it: run with a `wasmkeep` of [`CLEANED_BY`], since this version has
/// none.
pub fn clean_with(bucket: &str, app: &str) -> String {
    format!(
        "`wasmkeep cluster markers clean --bucket {bucket} --app {app} --yes` with a `wasmkeep` \
         of {CLEANED_BY} (this version has no `cluster markers clean`: it was removed in 0.15, \
         so an app is cleaned on its way through {CLEANED_BY})"
    )
}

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

/// Whether `floor` lets a node that reads no per-actor marker seed the
/// app's actors: it says `markers none`. The one rule the node's start
/// check, its seed and `cluster upgrade status` share. It does not depend
/// on the version a build reports: this code reads no marker, whatever it
/// advertises (ADR 0045, as built in 0.11).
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
    /// The generation floor does not say `markers none` (absent with
    /// state under the app included): a per-actor marker left under the
    /// app may carry a generation this version does not read.
    #[error(
        "the app's generation floor `{key}` does not say `markers none`: per-actor markers may \
         be left, and this version does not read them. Run `wasmkeep cluster markers clean` \
         for the app with a `wasmkeep` of {CLEANED_BY} (this version has none: it was removed \
         in 0.15)"
    )]
    MarkersKept {
        /// The key.
        key: String,
    },
    /// The generation floor is absent, the app holds nothing, and its gate
    /// is closed: the upgrade floor is below [`SINCE`].
    #[error(
        "the app has no generation floor and its upgrade floor is below {SINCE}: finish the \
         upgrade to {SINCE} (`wasmkeep cluster upgrade finalize`)"
    )]
    Gated,
    /// The app is deleted or being restored: no floor is created for it.
    #[error("the app is deleted or being restored")]
    Fenced,
}

impl From<FloorError> for SeedError {
    fn from(e: FloorError) -> Self {
        match e {
            FloorError::Unreadable { key, len } => Self::Unreadable { key, len },
            FloorError::Bucket(why) => Self::Unavailable(why),
        }
    }
}

/// [`seed`]'s decision from the floor it read: the higher of
/// `keys_generation` and the floor's generation, or `None` for a floor
/// that does not say `markers none`.
pub fn seed_from(floor: GenerationFloor, keys_generation: u64) -> Option<u64> {
    markers_cleaned(floor).then(|| keys_generation.max(floor.generation))
}

/// The floor an app that holds nothing is given (generation 0, `markers
/// none`): with nothing under its state, no marker can be left.
pub const EMPTY: GenerationFloor = GenerationFloor {
    generation: 0,
    markers: Markers::None,
};

/// What [`read_or_absent`] and [`create_if_empty`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Empty {
    /// The object exists: as read (or as another writer left it).
    Found(GenerationFloor),
    /// It was absent and the app holds nothing: created as [`EMPTY`].
    Created(GenerationFloor),
    /// It is absent, and the app holds nothing and is neither deleted nor
    /// being restored: [`create_if_empty`] may create it ([`read_or_absent`]
    /// only).
    Creatable,
    /// It is absent and the app holds something under its state: nothing
    /// written.
    HasState,
    /// It is absent, the app holds nothing, and it was deleted (its
    /// tombstone, `apps/<tenant>/<app>/deleted`): nothing written, so that
    /// `deploy --recreate` finds the app's prefixes empty.
    Deleted,
    /// It is absent, the app holds nothing, and a whole-app restore is
    /// under way (`apps/<tenant>/<app>/restoring`): nothing written. The
    /// restore decides what carries the generations.
    Restoring,
    /// It is absent, the app holds nothing, and the gate is closed (the
    /// upgrade floor below [`SINCE`], or a live node without [`WORD`]):
    /// nothing written.
    Gated,
}

/// The folders of an app's state that no per-actor marker accompanies:
/// the files of its front and actors (`blobs`, `blob-usage`) and the
/// operator's requests (`moves`, `deletes`, `restores`). A front stores
/// files before any actor is acquired; markers come with history, records
/// or a restore, under the other folders.
pub const WITHOUT_MARKERS: &[&str] = &["blobs", "blob-usage", "moves", "deletes", "restores"];

/// Whether anything lives under the app's state that a per-actor marker
/// may accompany: one listing of its folders (by delimiter, no key read;
/// none is sent under `leases/`), [`WITHOUT_MARKERS`] left out.
#[cfg(feature = "object-store")]
pub async fn has_state(
    bucket: &crate::object_store::ObjectStoreBucket,
    root: &StateRoot,
) -> Result<bool, BucketError> {
    let folders = crate::store::Store::list_dirs(bucket, &root.bucket()).await?;
    Ok(folders
        .iter()
        .any(|f| !WITHOUT_MARKERS.contains(&f.as_str())))
}

/// The app's tombstone or restore fence, read now.
#[cfg(feature = "object-store")]
async fn fenced(
    bucket: &crate::object_store::ObjectStoreBucket,
    root: &StateRoot,
) -> Result<Option<Empty>, FloorError> {
    let bucket_err = |e: BucketError| FloorError::Bucket(e.to_string());
    let base = format!("apps/{}/{}", root.tenant(), root.app());
    if bucket
        .get(&format!("{base}/deleted"))
        .await
        .map_err(bucket_err)?
        .is_some()
    {
        return Ok(Some(Empty::Deleted));
    }
    if bucket
        .get(&format!("{base}/restoring"))
        .await
        .map_err(bucket_err)?
        .is_some()
    {
        return Ok(Some(Empty::Restoring));
    }
    Ok(None)
}

/// Reads the app's generation floor and, when it is absent, why: state
/// under the app ([`has_state`]), its tombstone, its restore fence, or
/// none of these. Writes nothing: what a
/// node checks at start, before its first lease write.
///
/// # Errors
/// The object is unreadable, or the bucket did not answer.
#[cfg(feature = "object-store")]
pub async fn read_or_absent(
    bucket: &crate::object_store::ObjectStoreBucket,
    root: &StateRoot,
) -> Result<Empty, FloorError> {
    let (found, version) = read(bucket, &key(root)).await?;
    if version.is_some() {
        return Ok(Empty::Found(found));
    }
    if has_state(bucket, root)
        .await
        .map_err(|e| FloorError::Bucket(e.to_string()))?
    {
        return Ok(Empty::HasState);
    }
    Ok(fenced(bucket, root).await?.unwrap_or(Empty::Creatable))
}

/// Gives an app that holds nothing its generation floor, `markers none`
/// (ADR 0045, as built in 0.11), written by a node at the first
/// acquisition that needs it, once its lease is valid and the app's
/// fences are checked: a whole-app restore then cannot run beside it (it
/// refuses a live node of the app). When [`read_or_absent`] says
/// [`Empty::Creatable`] and `gate` says the object's gate is open (the
/// upgrade floor at [`SINCE`], every live node of the app announcing
/// [`WORD`]; `Err` for no answer), it is created by a plain conditional
/// create: never merged into a floor another writer left (one found by a
/// lost race is read and given as found). Its tombstone and restore fence
/// are read again after the create: a tombstone that appeared meanwhile
/// has the object just created deleted; a restore fence leaves it (the
/// restore raises or clears a floor it finds, and the object may be the
/// restore's by then). State found after an absent read is checked once
/// more against the floor: another node may have created it and written
/// its first record in between. This is not the cleanup: with nothing under
/// the state there is no marker to fold or delete.
///
/// # Errors
/// The object is unreadable, or the bucket did not answer (the gate's
/// listing included).
#[cfg(feature = "object-store")]
pub async fn create_if_empty(
    bucket: &crate::object_store::ObjectStoreBucket,
    root: &StateRoot,
    gate: impl AsyncFnOnce() -> Result<bool, FloorError>,
) -> Result<Empty, FloorError> {
    let found = match read_or_absent(bucket, root).await? {
        // State that appeared after the floor's read: another node may have
        // just created the floor and written its first record. Read once
        // more; a floor now present is the one to use.
        Empty::HasState => match read(bucket, &key(root)).await? {
            (found, Some(_)) => Empty::Found(found),
            (_, None) => Empty::HasState,
        },
        found => found,
    };
    if found != Empty::Creatable {
        return Ok(found);
    }
    if !gate().await? {
        return Ok(Empty::Gated);
    }
    let floor_key = key(root);
    match bucket.create(&floor_key, EMPTY.encode()).await {
        Ok(_) => {}
        Err(BucketError::Conflict) => {
            let (found, version) = read(bucket, &floor_key).await?;
            return match version {
                Some(_) => Ok(Empty::Found(found)),
                None => Err(FloorError::Bucket(
                    "the generation floor was created and removed meanwhile".to_owned(),
                )),
            };
        }
        Err(e) => return Err(FloorError::Bucket(e.to_string())),
    }
    match fenced(bucket, root).await? {
        // Deleted meanwhile: the floor just created is removed, so that
        // `deploy --recreate` finds the prefixes empty. The delete has no
        // condition, but no writer raises the floor of a deleted app.
        Some(Empty::Deleted) => {
            crate::store::Store::delete(bucket, &floor_key)
                .await
                .map_err(|e| FloorError::Bucket(e.to_string()))?;
            Ok(Empty::Deleted)
        }
        // A restore began meanwhile: the floor is left. It may be the
        // restore's by now (a node stalled past its lease, the restore
        // having raised it), and the restore raises or clears any floor
        // it finds; deleting it could lose the restore's generation.
        Some(fence) => Ok(fence),
        None => Ok(Empty::Created(EMPTY)),
    }
}

/// The seed of an actor's first ownership record (ADR 0045, section 2, as
/// built in 0.11): the record goes at that + 1. `keys_generation` is the
/// highest generation the actor's history keys carry. One read, the
/// app's generation floor (never cached: a restore may raise it); no
/// per-actor marker is read or written. An app that holds nothing gets
/// its floor here ([`create_if_empty`]).
///
/// Fails closed, whatever version the build reports: a floor that does
/// not say `markers none`, or none with state under the app, gives no
/// seed, since a marker the cleanup has not folded yet could carry a
/// generation above the keys and the floor.
///
/// # Errors
/// What [`SeedError`] names.
#[cfg(feature = "object-store")]
pub async fn seed(
    bucket: &crate::object_store::ObjectStoreBucket,
    root: &StateRoot,
    keys_generation: u64,
    gate: impl AsyncFnOnce() -> Result<bool, FloorError>,
) -> Result<u64, SeedError> {
    let floor = match create_if_empty(bucket, root, gate).await? {
        Empty::Found(f) | Empty::Created(f) => f,
        Empty::HasState | Empty::Creatable => {
            return Err(SeedError::MarkersKept { key: key(root) });
        }
        Empty::Deleted | Empty::Restoring => return Err(SeedError::Fenced),
        Empty::Gated => return Err(SeedError::Gated),
    };
    seed_from(floor, keys_generation).ok_or_else(|| SeedError::MarkersKept { key: key(root) })
}

/// One app's generation floor as `cluster upgrade status` reads it (the
/// check before nodes of this version start): whether such a node would
/// start on it, read from the bucket alone.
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
    /// Whether anything lives under its state that a marker may accompany
    /// ([`has_state`]); read only when the floor does not say `markers
    /// none`.
    pub has_state: Option<bool>,
    /// Its tombstone (`apps/<tenant>/<app>/deleted`) exists; read only
    /// when its state is empty and its floor does not say `none`.
    pub deleted: bool,
    /// A node is registered for it (a lease under `nodes/` naming it).
    pub registered: bool,
}

impl AppMarkers {
    /// Whether a node of this version starts on it: the floor says
    /// `markers none`; or the app holds nothing and either it was deleted
    /// (nothing to serve), or its upgrade floor lets a node create the
    /// floor ([`create_if_empty`]), or it has no upgrade floor record and
    /// no registered node (its first node creates both, the first at its
    /// own version; with a registered node it creates neither).
    pub fn ready(&self) -> bool {
        match self.floor {
            Ok(Some(f)) if markers_cleaned(f) => true,
            Err(_) => false,
            Ok(_) => {
                self.has_state == Some(false)
                    && (self.deleted
                        || (self.upgrade_floor == Ok(None) && !self.registered)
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
        let clean = clean_with(bucket, &self.app);
        match self.state() {
            "cleaned" => "the generation floor says `markers none`: nodes of this version start".to_owned(),
            "unreadable" => format!(
                "the generation floor is unreadable ({} bytes): no node of this version starts until it \
                 is rewritten by hand",
                self.floor.err().unwrap_or_default()
            ),
            "deleted" => "deleted, nothing under its state: nothing to clean".to_owned(),
            "empty" => "nothing under its state: a node of this version gives it `markers none` at its first \
                 acquisition"
                .to_owned(),
            _ => match floor {
                Some(f) if f >= SINCE => format!(
                    "per-actor markers may be left, and nodes of this version refuse the app: run {clean}"
                ),
                Some(f) if self.has_state == Some(false) => format!(
                    "nothing under its state, but its upgrade floor is {f}: finish the upgrade \
                     to {SINCE} (`wasmkeep cluster upgrade finalize`); nodes of this version \
                     refuse the app until then"
                ),
                Some(f) => format!(
                    "the upgrade floor is {f}: finish the upgrade to {SINCE} (`wasmkeep cluster \
                     upgrade finalize`), then run {clean}; nodes of this version refuse the app until \
                     then"
                ),
                None => format!(
                    "the upgrade floor is unreadable ({} bytes); nodes of this version refuse the app",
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
/// first key) and, when nothing does, its tombstone. `registered`: a node
/// is registered for it. Writes nothing.
///
/// # Errors
/// The bucket did not answer.
#[cfg(feature = "object-store")]
pub async fn read_app_markers(
    bucket: &crate::object_store::ObjectStoreBucket,
    app: &str,
    registered: bool,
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
        registered,
    };
    if !matches!(out.floor, Ok(Some(f)) if markers_cleaned(f)) {
        let has = has_state(bucket, &root).await?;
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

    /// From 0.15 no `wasmkeep` but 0.14's cleans markers: every refusal of
    /// an app whose markers are not cleaned names that cleanup and the
    /// release to run it with.
    #[test]
    fn a_refusal_names_the_cleanup_of_0_14() {
        let app = |upgrade: Minor| AppMarkers {
            app: "t/a".into(),
            upgrade_floor: Ok(Some(upgrade)),
            floor: Ok(Some(floor(3, Markers::Kept))),
            has_state: Some(true),
            deleted: false,
            registered: false,
        };
        let cleaned = app(CLEANED_BY);
        assert_eq!(cleaned.state(), "not cleaned");
        let below = app(Minor { major: 0, minor: 9 });
        for why in [
            SeedError::MarkersKept { key: "k".into() }.to_string(),
            cleaned.detail("s3://b"),
            below.detail("s3://b"),
        ] {
            assert!(
                why.contains("wasmkeep cluster markers clean")
                    && why.contains("with a `wasmkeep` of 0.14")
                    && why.contains("removed in 0.15"),
                "{why}"
            );
        }
        assert!(
            cleaned
                .detail("s3://b")
                .contains("--bucket s3://b --app t/a --yes")
        );
    }

    #[test]
    fn the_floor_only_goes_up() {
        let a = floor(5, Markers::None);
        let b = floor(9, Markers::Kept);
        assert_eq!(a.max(b), floor(9, Markers::None));
        assert_eq!(b.max(a), floor(9, Markers::None));
        assert_eq!(GenerationFloor::ABSENT.max(a), a);
    }

    #[cfg(feature = "object-store")]
    mod bucket {
        use std::sync::Arc;

        use object_store::memory::InMemory;

        use super::*;
        use crate::object_store::ObjectStoreBucket;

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

        /// The seed reads the generation floor alone and fails closed,
        /// whatever version the build reports: an app with state and no
        /// floor, or `markers kept`, gives no seed; under `markers none`
        /// the highest of the keys and the floor, nothing written, a marker
        /// under the app never read. An unreadable floor gives none.
        #[tokio::test]
        async fn the_seed_reads_the_floor_alone_and_fails_closed() {
            let b = bucket();
            let r = root();
            let fk = key(&r);
            let lk = "state/t/a/leases/c/x";
            let open = async || Ok(true);
            // State and no floor: refused, nothing written.
            crate::store::Store::put(&b, lk, b"wasmkeep-lease 2\n50\n".to_vec())
                .await
                .unwrap();
            assert_eq!(
                seed(&b, &r, 3, open).await,
                Err(SeedError::MarkersKept { key: fk.clone() })
            );
            assert_eq!(body(&b, &fk).await, None);
            raise(&b, &fk, floor(8, Markers::Kept)).await.unwrap();
            assert!(matches!(
                seed(&b, &r, 3, open).await,
                Err(SeedError::MarkersKept { .. })
            ));
            // A marker above both is not read: the cleanup folded it into
            // the floor before `none` was written.
            raise(&b, &fk, floor(0, Markers::None)).await.unwrap();
            assert_eq!(seed(&b, &r, 3, open).await, Ok(8), "the floor above");
            assert_eq!(seed(&b, &r, 20, open).await, Ok(20), "the keys above");
            assert_eq!(
                body(&b, lk).await.unwrap(),
                b"wasmkeep-lease 2\n50\n".to_vec(),
                "left"
            );
            crate::store::Store::put(&b, &fk, b"junk".to_vec())
                .await
                .unwrap();
            assert!(matches!(
                seed(&b, &r, 3, open).await,
                Err(SeedError::Unreadable { ref key, len: 4 }) if *key == fk
            ));
        }

        /// An app that holds nothing gets `markers none` at its first seed
        /// once its gate is open (then it is found); a closed gate, or no
        /// answer from it, writes nothing; one with state gets nothing; a
        /// deleted app and one being restored get nothing; an existing
        /// floor is read and never merged.
        #[tokio::test]
        async fn an_empty_app_gets_markers_none_and_no_other_does() {
            use crate::store::Store as _;
            let b = bucket();
            let r = root();
            assert_eq!(read_or_absent(&b, &r).await, Ok(Empty::Creatable));
            assert_eq!(
                create_if_empty(&b, &r, async || Ok(false)).await,
                Ok(Empty::Gated)
            );
            assert_eq!(
                seed(&b, &r, 0, async || Ok(false)).await,
                Err(SeedError::Gated)
            );
            assert!(matches!(
                create_if_empty(&b, &r, async || Err(FloorError::Bucket("x".into()))).await,
                Err(FloorError::Bucket(_))
            ));
            assert_eq!(body(&b, &key(&r)).await, None, "nothing written");
            assert_eq!(seed(&b, &r, 2, async || Ok(true)).await, Ok(2));
            assert_eq!(read_or_absent(&b, &r).await, Ok(Empty::Found(EMPTY)));
            assert_eq!(
                create_if_empty(&b, &r, async || Ok(true)).await,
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
                create_if_empty(&b, &r, async || Ok(true)).await,
                Ok(Empty::HasState)
            );
            assert_eq!(body(&b, &key(&r)).await, None, "nothing written");
            assert_eq!(
                create_if_empty(&b, &other, async || Ok(true)).await,
                Ok(Empty::Created(EMPTY))
            );
            // A front's files are not state a marker accompanies.
            let files = StateRoot::new("", "t", "files");
            b.put("state/t/files/blobs/f/x", b"x".to_vec())
                .await
                .unwrap();
            b.put("state/t/files/blob-usage/u", b"x".to_vec())
                .await
                .unwrap();
            assert_eq!(
                create_if_empty(&b, &files, async || Ok(true)).await,
                Ok(Empty::Created(EMPTY))
            );
            // Deleted, or being restored: nothing written.
            for (app, marker, want) in [
                ("gone", "deleted", Empty::Deleted),
                ("back", "restoring", Empty::Restoring),
            ] {
                let fenced = StateRoot::new("", "t", app);
                b.put(&format!("apps/t/{app}/{marker}"), b"x".to_vec())
                    .await
                    .unwrap();
                assert_eq!(
                    create_if_empty(&b, &fenced, async || Ok(true)).await,
                    Ok(want)
                );
                assert_eq!(
                    seed(&b, &fenced, 0, async || Ok(true)).await,
                    Err(SeedError::Fenced)
                );
                assert_eq!(body(&b, &key(&fenced)).await, None);
            }
            // A tombstone written between the checks and the create: the
            // object just created is removed.
            let late = StateRoot::new("", "t", "late");
            let gate = async || {
                b.put("apps/t/late/deleted", b"x".to_vec()).await.unwrap();
                Ok(true)
            };
            assert_eq!(create_if_empty(&b, &late, gate).await, Ok(Empty::Deleted));
            assert_eq!(body(&b, &key(&late)).await, None, "removed");
            // A restore fence: the object is left (by then it may be the
            // restore's, which raises or clears a floor it finds).
            let fenced_late = StateRoot::new("", "t", "fenced-late");
            let gate = async || {
                b.put("apps/t/fenced-late/restoring", b"x".to_vec())
                    .await
                    .unwrap();
                Ok(true)
            };
            assert_eq!(
                create_if_empty(&b, &fenced_late, gate).await,
                Ok(Empty::Restoring)
            );
            assert_eq!(
                body(&b, &key(&fenced_late)).await,
                Some(EMPTY.encode()),
                "left"
            );
            // A floor another writer left between the read and the create
            // is found as it is: `kept` is never turned to `none`.
            let raced = StateRoot::new("", "t", "raced");
            let gate = async || {
                raise(&b, &key(&raced), floor(9, Markers::Kept))
                    .await
                    .unwrap();
                Ok(true)
            };
            assert_eq!(
                create_if_empty(&b, &raced, gate).await,
                Ok(Empty::Found(floor(9, Markers::Kept)))
            );
            assert_eq!(
                read(&b, &key(&raced)).await.unwrap().0,
                floor(9, Markers::Kept)
            );
        }
    }
}

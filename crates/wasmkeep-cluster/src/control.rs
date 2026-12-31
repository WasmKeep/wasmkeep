//! Cluster-wide intents written by an operator: drain a node, move an actor
//! ([ADR 0014](../../../docs/adr/0014-draining-a-node-and-moving-an-actor.md)),
//! delete an actor ([ADR 0028](../../../docs/adr/0028-actors-that-end.md)).
//!
//! Nodes discover intents by keys and their last-modified time (the
//! bucket's clock). Move/delete bodies are empty. A restore job reads its
//! bounded request body separately, after acquiring the actor.
//!
//! ```text
//! control/drain/<node-id>
//! state/<tenant>/<app>/moves/<class>/<name hex>/<target node-id>
//! state/<tenant>/<app>/moves/<class>/<name hex>/<target node-id>.<request id>
//! state/<tenant>/<app>/deletes/<class>/<name hex>/<request id>
//! state/<tenant>/<app>/restores/<class>/<name hex>/<request id>
//! control/changed
//! ```
//!
//! Every writer of an intent (the CLI, a node deleting a move or a delete
//! request it acted on) rewrites `control/changed` with a new body right
//! after ([`announce`]). Nodes read that one object every heartbeat period
//! and list the intents only when its body changed, or every
//! [`LISTING_FALLBACK_EVERY`] periods whatever it says, which covers
//! writers that do not announce (CLIs of 0.4.1 and before) and an announce
//! that failed ([`ControlWatch`]; ADR 0014, amendment of 2026-11-14).
//!
//! A drain names a node, shared by the bucket prefix; a move or a delete
//! is an app's, under its state root (ADR 0022). Each delete request has
//! an id of its own, so a node that carried one out deletes exactly that
//! key and never a later request for the same actor; its last-modified
//! time orders it among them. Moves written under the layout before
//! 0.4.0 (`control/move/<tenant>/...`) are not read.
//!
//! A move request carries an id of its own too from 0.14
//! (`<target>.<id>`, ADR 0017, amendment of 2026-12-10). Both shapes are
//! read.

use std::collections::BTreeSet;

use crate::lease::BucketError;
use crate::membership::validate_node_id;
use crate::state_root::{Family, STATE_PREFIX, StateRoot};

/// The one process-wide prefix among the intent listings.
pub const DRAIN: &str = "control/drain/";

/// Rewritten with a new body after every intent written or deleted: nodes
/// list the intents when it changes.
pub const CHANGED: &str = "control/changed";

/// Heartbeat periods after which a node lists the intents even though
/// [`CHANGED`] did not change: 60 s at the default 3 s period.
pub const LISTING_FALLBACK_EVERY: u32 = 20;

/// A move key older than this, by the bucket's clock, is ignored and
/// deleted by the next node that lists it.
pub const MOVE_TTL_MS: u64 = 5 * 60 * 1000;

/// A delete request older than this, by the bucket's clock, is ignored
/// and deleted by the next node that lists it (ADR 0028).
pub const DELETE_TTL_MS: u64 = 60 * 60 * 1000;

/// An actor restore request's lifetime by the bucket's clock (ADR 0033).
/// Shorter than default history retention, including clock and precision margins.
pub const RESTORE_TTL_MS: u64 = 50 * 60 * 1000;

/// When request `id` was made: by the bucket's clock, or by the milliseconds that the
/// id begins with ([`new_ordered_request_id`]) if they are earlier. A command that
/// stalled in the middle of its write files a request that is old already, and that
/// another write of it may have had carried out. An id of before that form is random,
/// and is taken for one only if it begins with a time since they exist.
pub fn asked_at_ms(id: &str, written_at_ms: u64) -> u64 {
    /// 2026-12-01.
    const SINCE_MS: u64 = 1_796_083_200_000;
    let made = id.get(..11).filter(|_| id.len() == 16);
    let made = made.and_then(|ms| u64::from_str_radix(ms, 16).ok());
    made.filter(|ms| (SINCE_MS..written_at_ms).contains(ms))
        .unwrap_or(written_at_ms)
}

/// Whether a request written at `written_at_ms` may still be carried out at `now_ms`,
/// `ttl_ms` being how long one of its kind lives. Asked with the actor held: what
/// became of an older one may have been swept, and it looks as if nobody had ended it.
pub fn still_lives(written_at_ms: u64, now_ms: u64, ttl_ms: u64) -> bool {
    now_ms.saturating_sub(written_at_ms) <= ttl_ms
}

/// Keys and their last-modified time, and deletes: what intents need.
#[allow(async_fn_in_trait)]
pub trait Keys {
    /// Every key under `prefix`, with its last-modified time (ms since the
    /// epoch, the bucket's clock). Keys use the same raw spelling as the
    /// write/delete methods, with storage path escaping removed exactly once.
    /// Bodies are not read.
    async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError>;
    /// Writes `key` with an empty body.
    async fn put_empty(&self, key: &str) -> Result<(), BucketError>;
    /// Writes `key` with `body`, unconditionally.
    async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError>;
    /// The body of `key`, `None` if it does not exist.
    async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError>;
    /// Deletes `key`; deleting a missing key succeeds.
    async fn delete(&self, key: &str) -> Result<(), BucketError>;
}

/// An operator's request to move an actor to a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveIntent {
    /// The actor's tenant.
    pub tenant: String,
    /// The actor's app, within the tenant.
    pub app: String,
    /// The actor's class.
    pub class: String,
    /// The actor's name, as given.
    pub name: String,
    /// The node it should move to (a preference, not a pin).
    pub target: String,
    /// The request's own id ([`new_request_id`]), from 0.14; `None` for a
    /// key without one.
    pub id: Option<String>,
    /// When the key was written, by the bucket's clock (ms).
    pub written_at_ms: u64,
}

impl MoveIntent {
    /// Its key: the key it was listed under, under the root of the app
    /// the listing gave (the prefix plays no part in a key relative to
    /// it).
    pub fn key(&self) -> String {
        move_key(
            &StateRoot::new("", self.tenant.as_str(), self.app.as_str()),
            &self.class,
            &self.name,
            &self.target,
            self.id.as_deref(),
        )
    }

    /// What it asks, whatever its id: its actor and target, spelled as a
    /// key without an id. Two requests with the same slot ask the same
    /// move, so a move under way for one is still wanted by the other.
    pub fn slot(&self) -> String {
        move_key(
            &StateRoot::new("", self.tenant.as_str(), self.app.as_str()),
            &self.class,
            &self.name,
            &self.target,
            None,
        )
    }
}

/// An operator's request to delete an actor (ADR 0028).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteIntent {
    /// The actor's tenant.
    pub tenant: String,
    /// The actor's app, within the tenant.
    pub app: String,
    /// The actor's class.
    pub class: String,
    /// The actor's name, as given.
    pub name: String,
    /// The request's own id ([`new_request_id`]).
    pub id: String,
    /// When the key was written, by the bucket's clock (ms): what the
    /// actor records once the request is carried out.
    pub written_at_ms: u64,
}

impl DeleteIntent {
    /// Its key, relative to the bucket prefix.
    pub fn key(&self) -> String {
        delete_key(
            &StateRoot::new("", self.tenant.as_str(), self.app.as_str()),
            &self.class,
            &self.name,
            &self.id,
        )
    }
}

/// An operator's request to restore an actor (ADR 0033).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreIntent {
    /// The actor's tenant.
    pub tenant: String,
    /// The actor's app, within the tenant.
    pub app: String,
    /// The actor's class.
    pub class: String,
    /// The actor's name, as given.
    pub name: String,
    /// The request's own id ([`new_request_id`]).
    pub id: String,
    /// When the key was written, by the bucket's clock (ms): what the
    /// actor records once the request is carried out.
    pub written_at_ms: u64,
}

impl RestoreIntent {
    /// Its key, relative to the bucket prefix.
    pub fn key(&self) -> String {
        restore_key(
            &StateRoot::new("", self.tenant.as_str(), self.app.as_str()),
            &self.class,
            &self.name,
            &self.id,
        )
    }
}

/// What became of a delete request: written by the node that carried it
/// out, beside the request, before it deletes the request's key, and read
/// without consuming it by the command waiting for it. The key going away alone
/// proves nothing (it also expires).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteOutcome {
    /// The delete is recorded in the bucket.
    Done,
    /// No such actor: nothing was deleted or created.
    Absent,
    /// The target was replaced since this request was submitted.
    Superseded,
    /// Older than a request may live when a node came to it: not carried out by that
    /// node, and nothing says any more whether another had.
    Expired,
}

impl DeleteOutcome {
    const ALL: [Self; 4] = [Self::Done, Self::Absent, Self::Superseded, Self::Expired];

    fn suffix(self) -> &'static str {
        match self {
            Self::Done => ".done",
            Self::Absent => ".absent",
            Self::Superseded => ".superseded",
            Self::Expired => ".expired",
        }
    }

    /// The outcome's key for the request at `request_key`.
    pub fn key(self, request_key: &str) -> String {
        format!("{request_key}{}", self.suffix())
    }

    /// The outcome `key` records for the request at `request_key`, if any.
    pub fn of(key: &str, request_key: &str) -> Option<Self> {
        let suffix = key.strip_prefix(request_key)?;
        Self::ALL.into_iter().find(|o| o.suffix() == suffix)
    }
}

/// Whether the delete request at `key` has ended, by one listing of its
/// folder: an outcome is written beside it, or its key is gone. A listing
/// of the key itself would show only what is under it, never the key nor
/// its outcomes, so the folder is listed. An outcome exists only once the
/// delete's reset was acknowledged, or once a hold that found it carried
/// out fenced; so does no key with no outcome (the request expired, or a
/// malformed one dropped). A request whose key is there with no outcome is
/// pending.
///
/// # Errors
///
/// The listing's.
pub async fn delete_request_ended<K: Keys>(keys: &K, key: &str) -> Result<bool, BucketError> {
    let folder = format!("{}/", key.rsplit_once('/').map_or("", |(f, _)| f));
    let listed = keys.list_keys(&folder).await?;
    let present = listed.iter().any(|(k, _)| k == key);
    let outcome = listed
        .iter()
        .any(|(k, _)| DeleteOutcome::of(k, key).is_some());
    Ok(outcome || !present)
}

/// The outcomes of an actor restore request: what its state says
/// ([`crate::restore_state`]). Before 0.19 each was a key beside it,
/// `<id>.<outcome>`.
pub const RESTORE_OUTCOMES: [&str; 5] = ["done", "conflict", "refused", "absent", "superseded"];

/// Whether the actor restore request at `key` has ended, by one listing of
/// its folder: an outcome is written beside it, or its key is gone (ended,
/// expired, or taken back by its command).
///
/// # Errors
///
/// The listing's.
pub async fn restore_request_ended<K: Keys>(keys: &K, key: &str) -> Result<bool, BucketError> {
    let folder = format!("{}/", key.rsplit_once('/').map_or("", |(f, _)| f));
    let listed = keys.list_keys(&folder).await?;
    let present = listed.iter().any(|(k, _)| k == key);
    let outcome = listed.iter().any(|(k, _)| {
        k.strip_prefix(key)
            .and_then(|rest| rest.strip_prefix('.'))
            .is_some_and(|suffix| RESTORE_OUTCOMES.contains(&suffix))
    });
    Ok(outcome || !present)
}

/// `<tenant>/<app>/deletes/<class>/<name hex>/<id>.<outcome>`, after
/// `state/`.
fn parse_outcome(rest: &str) -> bool {
    let parts: Vec<&str> = rest.split('/').collect();
    let [_, _, family, _, _, last] = parts.as_slice() else {
        return false;
    };
    *family == Family::Deletes.folder()
        && DeleteOutcome::ALL
            .into_iter()
            .any(|o| last.strip_suffix(o.suffix()).is_some_and(request_id))
}

/// A fresh random id: 16 hex digits, from the standard library's randomly seeded hasher
/// and the clock. Not for a request to delete or restore an actor, which takes
/// [`new_ordered_request_id`]: a node reads the time in such an id ([`asked_at_ms`]), and
/// a random one that happens to begin with one ends the request as too old.
pub fn new_request_id() -> String {
    use std::hash::{BuildHasher as _, Hasher as _};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    if let Ok(t) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        h.write_u128(t.as_nanos());
    }
    h.write_u32(std::process::id());
    format!("{:016x}", h.finish())
}

/// A fresh id for a request that is told from another of the same actor by its time,
/// then by its id: 16 hex digits, 11 of this clock's milliseconds and 5 at random. Two
/// asked for one after the other within a second of the bucket's clock stay in that
/// order.
pub fn new_ordered_request_id() -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let ms = now.map_or(0, |t| t.as_millis() & 0xfff_ffff_ffff);
    let random = new_request_id();
    format!("{ms:011x}{}", &random[11..])
}

fn request_id(id: &str) -> bool {
    (1..=32).contains(&id.len()) && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// What the intents say, as of one listing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Control {
    /// Nodes asked to drain.
    pub draining: BTreeSet<String>,
    /// Moves not yet expired.
    pub moves: Vec<MoveIntent>,
    /// Deletes not yet expired.
    pub deletes: Vec<DeleteIntent>,
    /// Single-actor restores not yet expired.
    pub restores: Vec<RestoreIntent>,
}

/// An intent that cannot be written: a bad node id, tenant or class.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct InvalidIntent(pub String);

/// The key that asks node `node` to drain.
pub fn drain_key(node: &str) -> Result<String, InvalidIntent> {
    validate_node_id(node).map_err(|e| InvalidIntent(e.to_string()))?;
    Ok(format!("{DRAIN}{node}"))
}

/// The key that asks for actor `class/name` of `root` to move to
/// `target`. The root's tenant and app and the class must be single key
/// segments;
/// the name is hex-encoded, so any name fits.
pub fn checked_move_key(
    root: &StateRoot,
    class: &str,
    name: &str,
    target: &str,
) -> Result<String, InvalidIntent> {
    validate_node_id(target).map_err(|e| InvalidIntent(e.to_string()))?;
    check_actor(root, class, name)?;
    Ok(move_key(root, class, name, target, None))
}

/// The key of move request `id` ([`new_request_id`]) for actor
/// `class/name` of `root` to `target`, with the same checks as
/// [`checked_move_key`]: `<target>.<id>` in place of `<target>`.
pub fn checked_move_key_with_id(
    root: &StateRoot,
    class: &str,
    name: &str,
    target: &str,
    id: &str,
) -> Result<String, InvalidIntent> {
    validate_node_id(target).map_err(|e| InvalidIntent(e.to_string()))?;
    check_actor(root, class, name)?;
    if !request_id(id) {
        return Err(InvalidIntent(format!(
            "invalid request id {id:?}: 1 to 32 lowercase hex digits"
        )));
    }
    Ok(move_key(root, class, name, target, Some(id)))
}

/// The key of request `id` ([`new_request_id`]) to delete actor
/// `class/name` of `root` (ADR 0028), with the same checks as
/// [`checked_move_key`].
pub fn checked_delete_key(
    root: &StateRoot,
    class: &str,
    name: &str,
    id: &str,
) -> Result<String, InvalidIntent> {
    check_actor(root, class, name)?;
    if !request_id(id) {
        return Err(InvalidIntent(format!(
            "invalid request id {id:?}: 1 to 32 lowercase hex digits"
        )));
    }
    Ok(delete_key(root, class, name, id))
}

fn check_actor(root: &StateRoot, class: &str, name: &str) -> Result<(), InvalidIntent> {
    for (what, part) in [
        ("tenant", root.tenant()),
        ("app", root.app()),
        ("class", class),
    ] {
        if !segment(part) {
            return Err(InvalidIntent(format!(
                "invalid {what} {part:?}: one non-empty path segment"
            )));
        }
    }
    if name.is_empty() {
        return Err(InvalidIntent("empty actor name".into()));
    }
    Ok(())
}

/// Folder shared by a request, its outcome and any staged data.
pub fn request_folder(root: &StateRoot, family: Family, class: &str, name: &str) -> String {
    root.key(family, &format!("{class}/{}", hex(name.as_bytes())))
        .into()
}

fn delete_key(root: &StateRoot, class: &str, name: &str, id: &str) -> String {
    format!(
        "{}/{id}",
        request_folder(root, Family::Deletes, class, name)
    )
}

/// Checked key for a restore request (exactly 16 lowercase hex digits).
pub fn checked_restore_key(
    root: &StateRoot,
    class: &str,
    name: &str,
    id: &str,
) -> Result<String, InvalidIntent> {
    check_actor(root, class, name)?;
    if id.len() != 16 || !request_id(id) {
        return Err(InvalidIntent(
            "restore id must be 16 lowercase hex digits".into(),
        ));
    }
    Ok(restore_key(root, class, name, id))
}

/// The actors of `class` for which a restore request is pending: its key is there,
/// with no outcome beside it. One that is past its lifetime counts until a node
/// drops it.
///
/// # Errors
///
/// The listing's.
pub async fn pending_restores<K: Keys>(
    keys: &K,
    root: &StateRoot,
    class: &str,
) -> Result<BTreeSet<String>, BucketError> {
    let folder = format!("{}/", root.key(Family::Restores, class));
    let pending = pending_under(keys, &folder).await?;
    Ok(pending.into_iter().map(|request| request.name).collect())
}

/// The actors of `root`'s app for which a restore request is pending
/// ([`pending_restores`]), each as its class and its name.
///
/// # Errors
///
/// The listing's.
pub async fn app_pending_restores<K: Keys>(
    keys: &K,
    root: &StateRoot,
) -> Result<BTreeSet<(String, String)>, BucketError> {
    let folder = format!("{}/", root.base(Family::Restores));
    let pending = pending_under(keys, &folder).await?.into_iter();
    Ok(pending.map(|one| (one.class, one.name)).collect())
}

async fn pending_under<K: Keys>(keys: &K, folder: &str) -> Result<Vec<RestoreIntent>, BucketError> {
    let listed = keys.list_keys(folder).await?;
    let there: BTreeSet<&str> = listed.iter().map(|(key, _)| key.as_str()).collect();
    let pending = listed.iter().filter(|(key, _)| {
        let ended = |outcome: &&str| there.contains(format!("{key}.{outcome}").as_str());
        !RESTORE_OUTCOMES.iter().any(ended)
    });
    Ok(pending
        .filter_map(|(key, at)| parse_restore(key.strip_prefix(STATE_PREFIX)?, *at))
        .collect())
}

/// Whether a restore request of the actor `class`/`name` is pending
/// ([`pending_restores`]).
///
/// # Errors
///
/// The listing's.
pub async fn restore_pending<K: Keys>(
    keys: &K,
    root: &StateRoot,
    class: &str,
    name: &str,
) -> Result<bool, BucketError> {
    let folder = restore_key(root, class, name, "");
    let listed = keys.list_keys(&folder).await?;
    let ended = |key: &str| {
        let outcome = |o: &&str| listed.iter().any(|(k, _)| *k == format!("{key}.{o}"));
        RESTORE_OUTCOMES.iter().any(outcome)
    };
    Ok(listed.iter().any(|(key, at)| {
        let request = key.strip_prefix(STATE_PREFIX);
        request.is_some_and(|key| parse_restore(key, *at).is_some()) && !ended(key)
    }))
}

fn restore_key(root: &StateRoot, class: &str, name: &str, id: &str) -> String {
    format!(
        "{}/{id}",
        request_folder(root, Family::Restores, class, name)
    )
}

fn move_key(root: &StateRoot, class: &str, name: &str, target: &str, id: Option<&str>) -> String {
    let last = match id {
        Some(id) => format!("{target}.{id}"),
        None => target.to_owned(),
    };
    format!(
        "{}/{last}",
        request_folder(root, Family::Moves, class, name)
    )
}

/// The move requests that count, one per actor (ADR 0017), and the others,
/// to delete: the newest by last-modified time counts. On a tie the one
/// met first is kept (a listing's order: its key sorts first), the rule
/// of every node since 0.4.0, so nodes of different versions keep the
/// same request and never delete both. The last-modified time is the
/// bucket's, in whole seconds on S3, so two requests written within one
/// second tie: [`write_move`] keeps them from being listed together.
pub fn newest_moves(
    moves: impl IntoIterator<Item = MoveIntent>,
) -> (Vec<MoveIntent>, Vec<MoveIntent>) {
    use std::collections::BTreeMap;
    let mut newest: BTreeMap<(String, String, String, String), MoveIntent> = BTreeMap::new();
    let mut superseded = Vec::new();
    for intent in moves {
        let actor = (
            intent.tenant.clone(),
            intent.app.clone(),
            intent.class.clone(),
            intent.name.clone(),
        );
        match newest.get_mut(&actor) {
            Some(kept) if kept.written_at_ms >= intent.written_at_ms => superseded.push(intent),
            Some(kept) => superseded.push(std::mem::replace(kept, intent)),
            None => {
                newest.insert(actor, intent);
            }
        }
    }
    (newest.into_values().collect(), superseded)
}

/// What [`write_move`] found once its request was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveWrite {
    /// The request is the actor's only one.
    Alone,
    /// Requests for the same actor to other targets were listed beside it
    /// after the write, or this request is already absent (a node may have
    /// deleted it). Every request that listing gave, possibly none; this
    /// is not proof that this writer's request still stands. The nodes keep
    /// one ([`newest_moves`]) and delete the others from their own listing.
    Concurrent(Vec<MoveIntent>),
    /// Written, but the listing after the write failed: whether another
    /// request stands beside it is not known.
    Unverified(BucketError),
}

/// Writes move request `key` (from [`checked_move_key`]) as the actor's
/// only one (ADR 0017, amendment of 2026-11-28): the actor's requests to
/// other targets are deleted first, then `key` is written, then the
/// actor's requests are listed again. A later request replaces an earlier
/// one by its writer, whatever their last-modified times: nodes order
/// requests by the bucket's whole seconds, and of two listed together
/// within one second they keep the one whose key sorts first. A request
/// for another target found on the second listing was written meanwhile
/// by another writer, and is reported, never deleted (each writer deleting
/// the other's would drop both). An error means `key` was not written:
/// the first listing or a delete failed, and an earlier request may be
/// deleted already. A failed second listing is [`MoveWrite::Unverified`].
/// A successful second listing reports [`MoveWrite::Alone`] only when
/// `key` is still present and is the sole request.
pub async fn write_move<K: Keys>(keys: &K, key: &str) -> Result<MoveWrite, BucketError> {
    for other in actor_moves(keys, key).await? {
        if other.key() != key {
            keys.delete(&other.key()).await?;
        }
    }
    keys.put_empty(key).await?;
    let listed = match actor_moves(keys, key).await {
        Ok(listed) => listed,
        Err(e) => return Ok(MoveWrite::Unverified(e)),
    };
    if listed.len() == 1 && listed[0].key() == key {
        return Ok(MoveWrite::Alone);
    }
    Ok(MoveWrite::Concurrent(listed))
}

/// The move requests listed for the actor of move request `key` (from
/// [`checked_move_key`]), each with its last-modified time.
pub async fn actor_moves<K: Keys>(keys: &K, key: &str) -> Result<Vec<MoveIntent>, BucketError> {
    Ok(keys
        .list_keys(&actor_moves_prefix(key))
        .await?
        .into_iter()
        .filter(|(k, _)| move_of_same_actor(k, key))
        .filter_map(|(k, modified)| {
            k.strip_prefix(STATE_PREFIX)
                .and_then(|rest| parse_move(rest, modified))
        })
        .collect())
}

/// `key`'s actor's move requests: the key without its target, with the
/// trailing slash.
fn actor_moves_prefix(key: &str) -> String {
    key.rsplit_once('/')
        .map_or_else(String::new, |(actor, _)| format!("{actor}/"))
}

/// Whether `other` is a move request for the same actor as `key`.
fn move_of_same_actor(other: &str, key: &str) -> bool {
    let parsed = |k: &str| {
        k.strip_prefix(STATE_PREFIX)
            .and_then(|rest| parse_move(rest, 0))
    };
    match (parsed(other), parsed(key)) {
        (Some(a), Some(b)) => {
            (a.tenant, a.app, a.class, a.name) == (b.tenant, b.app, b.class, b.name)
        }
        _ => false,
    }
}

fn segment(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && !s.contains('/')
        && !s.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Tells the nodes that an intent was written or deleted: rewrites
/// [`CHANGED`] with `token`, which must differ from any body written
/// before (a time with sub-millisecond digits and the writer's process
/// id do). Called after the intent's own write or delete has been
/// acknowledged, so a node that reads the new body and then lists sees
/// the intent.
pub async fn announce<K: Keys>(keys: &K, token: &str) -> Result<(), BucketError> {
    keys.put_body(CHANGED, format!("{token}\n").into_bytes())
        .await
}

/// When a node lists the intents (ADR 0014, amendment of 2026-11-14): at
/// its first period, whenever [`CHANGED`] reads differently than at the
/// last successful listing, and every [`LISTING_FALLBACK_EVERY`] periods
/// anyway. A failed read of [`CHANGED`] lists nothing (the bucket is not
/// answering) unless the fallback is due; a failed listing is tried again
/// next period, the last intents kept meanwhile.
#[derive(Debug, Clone, Default)]
pub struct ControlWatch {
    /// What [`CHANGED`] read before the last successful listing.
    listed_with: Listed,
    /// Periods since the last successful listing.
    since_listing: u32,
    /// The last good read of [`CHANGED`] (`None`: none yet), for
    /// [`Self::announced`]: kept whether or not a listing followed.
    noticed: Option<Option<Vec<u8>>>,
}

/// [`ControlWatch::listed_with`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Listed {
    /// No successful listing yet.
    #[default]
    Never,
    /// Listed after a read of [`CHANGED`] that failed: the next good read
    /// lists again.
    Unread,
    /// Listed after reading this (`None`: absent).
    Marker(Option<Vec<u8>>),
}

impl ControlWatch {
    /// No listing yet: the first period lists.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether to list this period, given this period's read of
    /// [`CHANGED`] (`Err(())`: the read failed). Counts the period.
    pub fn should_list(&mut self, marker: Result<Option<&[u8]>, ()>) -> bool {
        self.since_listing = self.since_listing.saturating_add(1);
        let fallback = self.since_listing >= LISTING_FALLBACK_EVERY;
        match (&self.listed_with, marker) {
            (Listed::Never, _) => true,
            (_, Err(())) => fallback,
            (Listed::Unread, Ok(_)) => true,
            (Listed::Marker(then), Ok(now)) => fallback || then.as_deref() != now,
        }
    }

    /// Whether this period's read of [`CHANGED`] shows an announcement not
    /// seen before: a body other than the last good read's. Each body
    /// answers `true` once, whether or not the listing it leads to
    /// succeeds, so what a caller does on an announcement is done once per
    /// announcement, while failed listings are retried every period.
    /// `false` at the first good read (nothing to compare it with), on a
    /// failed read, and on the fallback listing alone.
    pub fn announced(&mut self, marker: Result<Option<&[u8]>, ()>) -> bool {
        let Ok(now) = marker else {
            return false;
        };
        let was = self.noticed.replace(now.map(<[u8]>::to_vec));
        was.is_some_and(|then| then.as_deref() != now)
    }

    /// A listing succeeded after this period's read of [`CHANGED`]
    /// (`None`: that read failed).
    pub fn listed(&mut self, marker: Option<Option<Vec<u8>>>) {
        self.since_listing = 0;
        self.listed_with = marker.map_or(Listed::Unread, Listed::Marker);
    }
}

/// Reads the intents: drain markers, and the moves and deletes of
/// `moves_of`'s app (none without it) written within [`MOVE_TTL_MS`]
/// (moves), [`DELETE_TTL_MS`] (deletes), or [`RESTORE_TTL_MS`] (restores)
/// of `now_ms`. Older ones are
/// deleted, best effort. Keys that do not parse are
/// ignored. A failed listing is an error: callers keep what they read
/// last (ADR 0014).
pub async fn read<K: Keys>(
    keys: &K,
    moves_of: Option<&StateRoot>,
    now_ms: u64,
) -> Result<Control, BucketError> {
    let mut listed = keys.list_keys(DRAIN).await?;
    if let Some(root) = moves_of {
        listed.extend(
            keys.list_keys(&format!("{}/", root.base(Family::Moves)))
                .await?,
        );
        listed.extend(
            keys.list_keys(&format!("{}/", root.base(Family::Deletes)))
                .await?,
        );
    }
    if let Some(root) = moves_of {
        listed.extend(
            keys.list_keys(&format!("{}/", root.base(Family::Restores)))
                .await?,
        );
    }
    let (control, expired) = parse(&listed, now_ms);
    for key in expired {
        // Best effort: a key left behind is still expired, and the next
        // listing tries again.
        let _ = keys.delete(&key).await;
    }
    Ok(control)
}

/// The intents in `listed`, and the expired move and delete keys to delete.
pub fn parse(listed: &[(String, u64)], now_ms: u64) -> (Control, Vec<String>) {
    let mut control = Control::default();
    let mut expired = Vec::new();
    let live_requests: BTreeSet<&str> = listed
        .iter()
        .filter_map(|(key, modified)| {
            (now_ms.saturating_sub(*modified) <= RESTORE_TTL_MS
                && key
                    .strip_prefix(STATE_PREFIX)
                    .and_then(|rest| parse_restore(rest, *modified))
                    .is_some())
            .then_some(key.as_str())
        })
        .collect();
    // Whether the request that `key` says something of, `<request>.<outcome>`, is there.
    let all: BTreeSet<&str> = listed.iter().map(|(key, _)| key.as_str()).collect();
    let pending = |key: &str| key.rsplit_once('.').is_some_and(|(r, _)| all.contains(r));
    for (key, modified) in listed {
        if let Some(node) = key.strip_prefix(DRAIN) {
            if validate_node_id(node).is_ok() {
                control.draining.insert(node.to_owned());
            }
        } else if let Some(rest) = key.strip_prefix(STATE_PREFIX) {
            if let Some(intent) = parse_restore(rest, *modified) {
                if now_ms.saturating_sub(*modified) > RESTORE_TTL_MS {
                    expired.push(key.clone());
                    expired.push(format!("{key}.ltx"));
                } else {
                    control.restores.push(intent);
                }
                continue;
            }
            // A stage is written before its request: never expire it while
            // that request is still live, even across the restore lifetime boundary.
            if key
                .strip_suffix(".ltx")
                .is_some_and(|k| live_requests.contains(k))
            {
                continue;
            }
            // Staged files and outcomes left by interrupted operators expire too.
            if let Some((base, suffix)) = rest.rsplit_once('.')
                && (["ltx", "state"].contains(&suffix) || RESTORE_OUTCOMES.contains(&suffix))
                && parse_restore(base, *modified).is_some()
            {
                // What became of a request goes after it, never before.
                let outcome = suffix != "ltx" && pending(key);
                if now_ms.saturating_sub(*modified) > RESTORE_TTL_MS && !outcome {
                    expired.push(key.clone());
                }
                continue;
            }
            if let Some(intent) = parse_delete(rest, *modified) {
                if now_ms.saturating_sub(*modified) > DELETE_TTL_MS {
                    expired.push(key.clone());
                } else {
                    control.deletes.push(intent);
                }
                continue;
            }
            // An outcome nobody read: the command that waited for it has
            // gone. Deleted once as old as a request may be.
            if parse_outcome(rest) {
                if now_ms.saturating_sub(*modified) > DELETE_TTL_MS && !pending(key) {
                    expired.push(key.clone());
                }
                continue;
            }
            let Some(intent) = parse_move(rest, *modified) else {
                continue;
            };
            if now_ms.saturating_sub(*modified) > MOVE_TTL_MS {
                expired.push(key.clone());
            } else {
                control.moves.push(intent);
            }
        }
    }
    (control, expired)
}

/// `<tenant>/<app>/moves/<class>/<name hex>/<target>`, or
/// `.../<target>.<id>` from 0.14, after `state/`.
fn parse_move(rest: &str, written_at_ms: u64) -> Option<MoveIntent> {
    let parts: Vec<&str> = rest.split('/').collect();
    let [tenant, app, family, class, name, last] = parts.as_slice() else {
        return None;
    };
    let (target, id) = match last.split_once('.') {
        Some((target, id)) if request_id(id) => (target, Some(id)),
        Some(_) => return None,
        None => (*last, None),
    };
    if *family != Family::Moves.folder()
        || !segment(tenant)
        || !segment(app)
        || !segment(class)
        || validate_node_id(target).is_err()
    {
        return None;
    }
    let name = String::from_utf8(unhex(name)?).ok()?;
    (!name.is_empty()).then(|| MoveIntent {
        tenant: (*tenant).to_owned(),
        app: (*app).to_owned(),
        class: (*class).to_owned(),
        name,
        target: target.to_owned(),
        id: id.map(str::to_owned),
        written_at_ms,
    })
}

/// `<tenant>/<app>/deletes/<class>/<name hex>/<id>`, after `state/`.
fn parse_delete(rest: &str, written_at_ms: u64) -> Option<DeleteIntent> {
    let parts: Vec<&str> = rest.split('/').collect();
    let [tenant, app, family, class, name, id] = parts.as_slice() else {
        return None;
    };
    if *family != Family::Deletes.folder()
        || !segment(tenant)
        || !segment(app)
        || !segment(class)
        || !request_id(id)
    {
        return None;
    }
    let name = String::from_utf8(unhex(name)?).ok()?;
    (!name.is_empty()).then(|| DeleteIntent {
        tenant: (*tenant).to_owned(),
        app: (*app).to_owned(),
        class: (*class).to_owned(),
        name,
        id: (*id).to_owned(),
        written_at_ms,
    })
}

fn parse_restore(rest: &str, written_at_ms: u64) -> Option<RestoreIntent> {
    let parts: Vec<&str> = rest.split('/').collect();
    let [tenant, app, family, class, name, id] = parts.as_slice() else {
        return None;
    };
    if *family != Family::Restores.folder()
        || !segment(tenant)
        || !segment(app)
        || !segment(class)
        || id.len() != 16
        || !request_id(id)
    {
        return None;
    }
    let name = String::from_utf8(unhex(name)?).ok()?;
    (!name.is_empty()).then(|| RestoreIntent {
        tenant: (*tenant).to_owned(),
        app: (*app).to_owned(),
        class: (*class).to_owned(),
        name,
        id: (*id).to_owned(),
        written_at_ms,
    })
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) || !s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drain_and_move_keys_read_back() {
        let drain = drain_key("node-b").unwrap();
        let mv = checked_move_key(
            &StateRoot::new("", "acme", "blog"),
            "room",
            "lobby/1 ünï",
            "node-c",
        )
        .unwrap();
        assert_eq!(drain, "control/drain/node-b");
        assert!(mv.starts_with("state/acme/blog/moves/room/"), "{mv}");
        let (control, expired) = parse(&[(drain, 10), (mv.clone(), 1_000)], 2_000);
        assert!(expired.is_empty());
        assert_eq!(control.draining, BTreeSet::from(["node-b".to_owned()]));
        assert_eq!(
            control.moves,
            [MoveIntent {
                tenant: "acme".into(),
                app: "blog".into(),
                class: "room".into(),
                name: "lobby/1 ünï".into(),
                target: "node-c".into(),
                id: None,
                written_at_ms: 1_000,
            }]
        );
        assert_eq!(control.moves[0].key(), mv);
    }

    #[test]
    fn moves_expire_by_the_buckets_clock() {
        let mv =
            checked_move_key(&StateRoot::new("", "acme", "blog"), "room", "x", "node-c").unwrap();
        let (control, expired) = parse(&[(mv.clone(), 1_000)], 1_000 + MOVE_TTL_MS);
        assert_eq!(control.moves.len(), 1);
        assert!(expired.is_empty());
        let (control, expired) = parse(&[(mv.clone(), 1_000)], 1_001 + MOVE_TTL_MS);
        assert!(control.moves.is_empty());
        assert_eq!(expired, [mv]);
    }

    #[test]
    fn delete_keys_read_back_and_expire_after_an_hour() {
        let root = StateRoot::new("", "acme", "blog");
        let key = checked_delete_key(&root, "cart", "u/1 ünï", "0a1b").unwrap();
        assert!(key.starts_with("state/acme/blog/deletes/cart/"), "{key}");
        assert!(key.ends_with("/0a1b"), "{key}");
        let (control, expired) = parse(&[(key.clone(), 1_000)], 1_000 + DELETE_TTL_MS);
        assert!(expired.is_empty() && control.moves.is_empty());
        assert_eq!(
            control.deletes,
            [DeleteIntent {
                tenant: "acme".into(),
                app: "blog".into(),
                class: "cart".into(),
                name: "u/1 ünï".into(),
                id: "0a1b".into(),
                written_at_ms: 1_000,
            }]
        );
        assert_eq!(control.deletes[0].key(), key);
        let (control, expired) = parse(&[(key.clone(), 1_000)], 1_001 + DELETE_TTL_MS);
        assert!(control.deletes.is_empty());
        assert_eq!(expired, std::slice::from_ref(&key));
        for junk in [
            "state/acme/blog/deletes/cart",
            "state/acme/blog/deletes/cart/78",
            "state/acme/blog/deletes/cart/zz/0a",
            "state/acme/blog/deletes/cart//0a",
            "state/acme/blog/deletes/cart/78/",
            "state/acme/blog/deletes/cart/78/XY",
            "state/acme/blog/deletes/cart/78/0a/extra",
            "state/../blog/deletes/cart/78/0a",
            "state/acme/blog/delete/cart/78/0a",
        ] {
            assert_eq!(
                parse(&[(junk.into(), 0)], 0),
                (Control::default(), Vec::new()),
                "{junk}"
            );
        }
        assert!(checked_delete_key(&root, "", "x", "0a").is_err());
        assert!(checked_delete_key(&root, "cart", "", "0a").is_err());
        assert!(checked_delete_key(&root, "cart", "x", "").is_err());
        assert!(checked_delete_key(&root, "cart", "x", "0A").is_err());
        assert!(checked_delete_key(&root, "cart", "x", &"a".repeat(33)).is_err());
        assert!(
            checked_delete_key(&StateRoot::new("", "ac/me", "blog"), "cart", "x", "0a").is_err()
        );
        // Outcomes are not requests, and expire with them.
        for outcome in DeleteOutcome::ALL {
            let done = outcome.key(&key);
            assert_eq!(DeleteOutcome::of(&done, &key), Some(outcome));
            assert_eq!(DeleteOutcome::of(&key, &key), None);
            let (control, expired) = parse(&[(done.clone(), 1_000)], 1_000 + DELETE_TTL_MS);
            assert_eq!((control, expired), (Control::default(), Vec::new()));
            let (_, expired) = parse(&[(done.clone(), 1_000)], 1_001 + DELETE_TTL_MS);
            assert_eq!(expired, [done]);
        }
        let first = new_ordered_request_id();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let then = new_ordered_request_id();
        assert!(request_id(&first) && first.len() == 16 && first < then);
        let (a, b) = (new_request_id(), new_request_id());
        assert!(request_id(&a) && a.len() == 16 && a != b, "{a} {b}");
    }

    /// A bucket that keeps whole seconds as last-modified times, as S3
    /// does; `then_put` is written right after the next put (another
    /// writer's request landing at the same time); listings fail once
    /// `lists_left` reaches zero (`None`: never).
    #[derive(Default)]
    struct Seconds {
        now_ms: std::sync::Mutex<u64>,
        keys: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
        then_put: std::sync::Mutex<Option<String>>,
        lists_left: std::sync::Mutex<Option<u32>>,
        delete_after_put: std::sync::atomic::AtomicBool,
    }

    impl Keys for Seconds {
        async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
            if let Some(left) = self.lists_left.lock().unwrap().as_mut() {
                if *left == 0 {
                    return Err(BucketError::Unavailable("listing refused".into()));
                }
                *left -= 1;
            }
            let keys = self.keys.lock().unwrap();
            Ok(keys
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, m)| (k.clone(), *m))
                .collect())
        }
        async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
            let at = *self.now_ms.lock().unwrap() / 1_000 * 1_000;
            let mut keys = self.keys.lock().unwrap();
            keys.insert(key.to_owned(), at);
            if let Some(other) = self.then_put.lock().unwrap().take() {
                keys.insert(other, at);
            }
            if self
                .delete_after_put
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                keys.remove(key);
            }
            Ok(())
        }
        async fn put_body(&self, key: &str, _body: Vec<u8>) -> Result<(), BucketError> {
            self.put_empty(key).await
        }
        async fn get_body(&self, _key: &str) -> Result<Option<Vec<u8>>, BucketError> {
            Ok(None)
        }
        async fn delete(&self, key: &str) -> Result<(), BucketError> {
            self.keys.lock().unwrap().remove(key);
            Ok(())
        }
    }

    impl Seconds {
        /// The targets a node keeps of the listed requests (`moves_pass`).
        fn kept(&self, now_ms: u64) -> Vec<String> {
            let listed: Vec<(String, u64)> = self
                .keys
                .lock()
                .unwrap()
                .iter()
                .map(|(k, m)| (k.clone(), *m))
                .collect();
            let (control, _) = parse(&listed, now_ms);
            let (kept, _) = newest_moves(control.moves);
            kept.into_iter().map(|m| m.target).collect()
        }
    }

    #[tokio::test]
    async fn the_later_of_two_moves_in_one_second_counts() {
        let root = StateRoot::new("", "acme", "blog");
        // Written in this order within one second: the later one's key
        // sorts after the earlier one's, so a tie keeps the earlier.
        let first = checked_move_key(&root, "room", "x", "node-a").unwrap();
        let later = checked_move_key(&root, "room", "x", "node-b").unwrap();
        let other_actor = checked_move_key(&root, "room", "xy", "node-a").unwrap();
        let bucket = Seconds::default();
        *bucket.now_ms.lock().unwrap() = 10_100;
        assert_eq!(
            write_move(&bucket, &other_actor).await,
            Ok(MoveWrite::Alone)
        );
        assert_eq!(write_move(&bucket, &first).await, Ok(MoveWrite::Alone));
        *bucket.now_ms.lock().unwrap() = 10_900;
        assert_eq!(write_move(&bucket, &later).await, Ok(MoveWrite::Alone));
        let mut kept = bucket.kept(11_000);
        kept.sort();
        assert_eq!(kept, ["node-a", "node-b"], "x to node-b, xy untouched");
        assert!(bucket.keys.lock().unwrap().contains_key(&later));
        assert!(!bucket.keys.lock().unwrap().contains_key(&first));
        // The same target again: rewritten, nothing else deleted.
        assert_eq!(write_move(&bucket, &later).await, Ok(MoveWrite::Alone));
        assert!(bucket.keys.lock().unwrap().contains_key(&other_actor));
    }

    #[test]
    fn a_tie_keeps_the_request_met_first_as_older_nodes_do() {
        let root = StateRoot::new("", "acme", "blog");
        let a = checked_move_key(&root, "room", "x", "node-a").unwrap();
        let b = checked_move_key(&root, "room", "x", "node-b").unwrap();
        let c = checked_move_key(&root, "room", "x", "node-c").unwrap();
        let (control, _) = parse(&[(a, 2_000), (b, 2_000), (c, 1_000)], 3_000);
        let (kept, superseded) = newest_moves(control.moves);
        let kept: Vec<_> = kept.iter().map(|m| m.target.as_str()).collect();
        assert_eq!(kept, ["node-a"]);
        let mut gone: Vec<_> = superseded.iter().map(|m| m.target.as_str()).collect();
        gone.sort_unstable();
        assert_eq!(gone, ["node-b", "node-c"]);
    }

    #[tokio::test]
    async fn a_move_written_beside_another_writers_is_reported() {
        let root = StateRoot::new("", "acme", "blog");
        let mine = checked_move_key(&root, "room", "x", "node-b").unwrap();
        let theirs = checked_move_key(&root, "room", "x", "node-a").unwrap();
        let bucket = Seconds::default();
        *bucket.then_put.lock().unwrap() = Some(theirs.clone());
        let Ok(MoveWrite::Concurrent(listed)) = write_move(&bucket, &mine).await else {
            panic!("not reported");
        };
        // Both listed, with their times: the nodes keep the one whose key
        // sorts first, theirs.
        assert_eq!(listed.len(), 2);
        let (kept, _) = newest_moves(listed);
        assert_eq!(kept[0].key(), theirs);
        // Neither is deleted by the writer: the nodes keep one.
        let keys = bucket.keys.lock().unwrap();
        assert!(keys.contains_key(&mine) && keys.contains_key(&theirs));
    }

    #[tokio::test]
    async fn a_move_deleted_before_its_second_listing_is_not_alone() {
        let root = StateRoot::new("", "acme", "blog");
        let key = checked_move_key(&root, "room", "x", "node-b").unwrap();
        for other in [
            None,
            Some(checked_move_key(&root, "room", "x", "node-a").unwrap()),
        ] {
            let bucket = Seconds::default();
            *bucket.then_put.lock().unwrap() = other;
            bucket
                .delete_after_put
                .store(true, std::sync::atomic::Ordering::Relaxed);
            assert!(matches!(
                write_move(&bucket, &key).await,
                Ok(MoveWrite::Concurrent(_))
            ));
        }
    }

    #[tokio::test]
    async fn a_failed_listing_says_whether_the_move_was_written() {
        let root = StateRoot::new("", "acme", "blog");
        let earlier = checked_move_key(&root, "room", "x", "node-a").unwrap();
        let key = checked_move_key(&root, "room", "x", "node-b").unwrap();
        // The listing before the write fails: nothing written.
        let bucket = Seconds::default();
        *bucket.lists_left.lock().unwrap() = Some(0);
        assert!(write_move(&bucket, &key).await.is_err());
        assert!(bucket.keys.lock().unwrap().is_empty());
        // The one after it fails: written, not checked.
        let bucket = Seconds::default();
        bucket.keys.lock().unwrap().insert(earlier.clone(), 0);
        *bucket.lists_left.lock().unwrap() = Some(1);
        assert!(matches!(
            write_move(&bucket, &key).await,
            Ok(MoveWrite::Unverified(_))
        ));
        let keys = bucket.keys.lock().unwrap();
        assert!(keys.contains_key(&key) && !keys.contains_key(&earlier));
    }

    /// A move key with an id reads back, and has the slot of the key
    /// without one to the same target.
    #[test]
    fn a_move_key_with_an_id_reads_back() {
        let root = StateRoot::new("", "acme", "blog");
        let mv = checked_move_key_with_id(&root, "room", "lobby/1 ünï", "node-c", "00ab").unwrap();
        assert!(mv.ends_with("/node-c.00ab"), "{mv}");
        let (control, expired) = parse(&[(mv.clone(), 1_000)], 2_000);
        assert!(expired.is_empty());
        let [intent] = control.moves.as_slice() else {
            panic!("{control:?}");
        };
        assert_eq!(intent.id.as_deref(), Some("00ab"));
        assert_eq!(intent.target, "node-c");
        assert_eq!(intent.key(), mv);
        assert_eq!(
            intent.slot(),
            checked_move_key(&root, "room", "lobby/1 ünï", "node-c").unwrap()
        );
        // Expired like a key without one.
        let (_, expired) = parse(&[(mv.clone(), 1_000)], 1_001 + MOVE_TTL_MS);
        assert_eq!(expired, [mv]);
        for id in ["", "0A", "x", &"a".repeat(33)] {
            assert!(checked_move_key_with_id(&root, "room", "x", "node-c", id).is_err());
        }
        assert!(checked_move_key_with_id(&root, "room", "x", "Node", "00").is_err());
    }

    /// ADR 0043's row for move request ids: every reader before 0.14 took
    /// the key's last segment for a node id (`validate_node_id`), and a
    /// `.` is no node id's character, so it skips the key; the same
    /// actor's requests are still listed under one prefix.
    #[test]
    fn a_move_key_with_an_id_is_skipped_by_an_older_reader() {
        let root = StateRoot::new("", "acme", "blog");
        let legacy = checked_move_key(&root, "room", "x", "node-c").unwrap();
        let with_id =
            checked_move_key_with_id(&root, "room", "x", "node-c", &new_request_id()).unwrap();
        let older = |key: &str| {
            let parts: Vec<&str> = key.split('/').collect();
            parts.len() == 7 && validate_node_id(parts[6]).is_ok()
        };
        assert!(older(&legacy));
        assert!(!older(&with_id));
        assert_eq!(actor_moves_prefix(&legacy), actor_moves_prefix(&with_id));
    }

    /// Two writers at the same time, each with an id: reported, both left
    /// for the nodes, which keep one by their rule.
    #[tokio::test]
    async fn two_writers_with_ids_are_reported_and_left_to_the_nodes() {
        let root = StateRoot::new("", "acme", "blog");
        let mine = checked_move_key_with_id(&root, "room", "x", "node-b", "01").unwrap();
        let theirs = checked_move_key_with_id(&root, "room", "x", "node-a", "02").unwrap();
        let bucket = Seconds::default();
        *bucket.then_put.lock().unwrap() = Some(theirs.clone());
        let Ok(MoveWrite::Concurrent(listed)) = write_move(&bucket, &mine).await else {
            panic!("not reported");
        };
        // A tie: the key that sorts first, theirs, by the nodes' rule.
        let (kept, _) = newest_moves(listed);
        assert_eq!(kept[0].key(), theirs);
        assert_eq!(bucket.kept(1_000), ["node-a"]);
        // Neither is deleted by the writer.
        let keys = bucket.keys.lock().unwrap();
        assert!(keys.contains_key(&mine) && keys.contains_key(&theirs));
    }

    /// The hazard ids remove (ADR 0017, amendment of 2026-12-10): a node
    /// lists two requests of one second, keeps one and deletes the other
    /// by key; an operator asks again for the deleted one's target before
    /// that delete lands. Without ids the delete removes the new request
    /// too, and the actor moves to neither; with ids the new one stands.
    #[tokio::test]
    async fn a_request_asked_again_survives_a_nodes_stale_delete_with_ids() {
        let root = StateRoot::new("", "acme", "blog");
        for ids in [false, true] {
            let key = |target: &str, id: &str| {
                if ids {
                    checked_move_key_with_id(&root, "room", "x", target, id).unwrap()
                } else {
                    checked_move_key(&root, "room", "x", target).unwrap()
                }
            };
            let bucket = Seconds::default();
            *bucket.now_ms.lock().unwrap() = 10_100;
            *bucket.then_put.lock().unwrap() = Some(key("node-a", "01"));
            assert!(matches!(
                write_move(&bucket, &key("node-b", "02")).await,
                Ok(MoveWrite::Concurrent(_))
            ));
            // A node lists both and decides to delete node-b's request.
            let listed: Vec<(String, u64)> = bucket
                .keys
                .lock()
                .unwrap()
                .iter()
                .map(|(k, m)| (k.clone(), *m))
                .collect();
            let (control, _) = parse(&listed, 11_000);
            let (_, stale) = newest_moves(control.moves);
            assert_eq!(stale.len(), 1);
            // The operator asks for node-b again, alone.
            *bucket.now_ms.lock().unwrap() = 10_900;
            let again = key("node-b", "03");
            assert_eq!(write_move(&bucket, &again).await, Ok(MoveWrite::Alone));
            // The node's delete lands.
            for intent in stale {
                bucket.delete(&intent.key()).await.unwrap();
            }
            let kept = bucket.kept(11_000);
            if ids {
                assert_eq!(kept, ["node-b"]);
            } else {
                assert!(kept.is_empty(), "the hazard without ids: {kept:?}");
            }
        }
    }

    #[test]
    fn junk_keys_are_ignored() {
        let listed = [
            "control/drain/Not Valid",
            "control/drain/",
            "state/acme/blog/moves/room/78",
            "state/acme/blog/moves/room/zz/node-c",
            "state/acme/blog/moves/room/787/node-c",
            "state/acme/blog/moves/room//node-c",
            "state/acme/blog/moves/room/78/node-c/extra",
            "state/acme/blog/moves/room/78/node-c.",
            "state/acme/blog/moves/room/78/node-c.0A",
            "state/acme/blog/moves/room/78/node-c.00.01",
            "state/acme/blog/moves/room/78/.00ab",
            "state/acme/blog/moves/room/78/Node.00ab",
            "state/../blog/moves/room/78/node-c",
            "state/acme/../moves/room/78/node-c",
            "state/acme/blog/owners/room/78/node-c",
            // The layout before 0.4.0: no longer read.
            "control/move/acme/room/78/node-c",
            "control/other/thing",
        ]
        .map(|k| (k.to_owned(), 0));
        assert_eq!(parse(&listed, 0), (Control::default(), Vec::new()));
    }

    #[test]
    fn the_watch_lists_first_on_a_change_and_on_the_fallback() {
        let mut w = ControlWatch::new();
        // The first period lists, whatever the marker says.
        assert!(w.should_list(Ok(None)));
        w.listed(Some(None));
        // Unchanged: not listed until the fallback.
        for _ in 1..LISTING_FALLBACK_EVERY {
            assert!(!w.should_list(Ok(None)));
        }
        assert!(w.should_list(Ok(None)), "the fallback lists");
        w.listed(Some(None));
        // A change lists at once, and once.
        assert!(w.should_list(Ok(Some(b"1\n"))));
        w.listed(Some(Some(b"1\n".to_vec())));
        assert!(!w.should_list(Ok(Some(b"1\n"))));
        assert!(w.should_list(Ok(Some(b"2\n"))));
        // A listing that failed is not recorded: the next period lists.
        assert!(w.should_list(Ok(Some(b"2\n"))));
        w.listed(Some(Some(b"2\n".to_vec())));
        // A read that fails lists nothing before the fallback.
        for _ in 1..LISTING_FALLBACK_EVERY {
            assert!(!w.should_list(Err(())));
        }
        assert!(w.should_list(Err(())));
        // Listed after a failed read: the next good read lists again.
        w.listed(None);
        assert!(w.should_list(Ok(Some(b"2\n"))));
    }

    /// `announced` is true once per body of `control/changed`: not at the
    /// first read, not on a failed read or on the fallback alone, and not
    /// again while listings keep failing with the body unchanged (#359
    /// review: the action it triggers is bounded per announcement).
    #[test]
    fn the_watch_tells_each_announcement_once() {
        let mut w = ControlWatch::new();
        assert!(!w.announced(Ok(Some(b"1\n"))), "nothing to compare with");
        assert!(w.should_list(Ok(Some(b"1\n"))));
        w.listed(Some(Some(b"1\n".to_vec())));
        assert!(!w.announced(Ok(Some(b"1\n"))));
        assert!(!w.announced(Err(())));
        // A new body: once, though every listing after it fails.
        assert!(w.announced(Ok(Some(b"2\n"))));
        for _ in 0..3 * LISTING_FALLBACK_EVERY {
            assert!(w.should_list(Ok(Some(b"2\n"))), "the listing is retried");
            assert!(!w.announced(Ok(Some(b"2\n"))), "the announcement is not");
        }
        assert!(!w.announced(Err(())));
        assert!(w.announced(Ok(None)), "deleted is a new body too");
        assert!(!w.announced(Ok(None)));
        // The fallback lists with nothing announced.
        w.listed(Some(None));
        for _ in 1..LISTING_FALLBACK_EVERY {
            assert!(!w.should_list(Ok(None)));
        }
        assert!(w.should_list(Ok(None)), "the fallback lists");
        assert!(!w.announced(Ok(None)), "but nothing was announced");
    }

    #[test]
    fn bad_intents_are_refused_before_writing() {
        assert!(drain_key("Node B").is_err());
        assert!(
            checked_move_key(&StateRoot::new("", "acme", "blog"), "room", "x", "Node C").is_err()
        );
        assert!(checked_move_key(&StateRoot::new("", "ac/me", "blog"), "room", "x", "c").is_err());
        assert!(checked_move_key(&StateRoot::new("", "acme", "b/g"), "room", "x", "c").is_err());
        assert!(checked_move_key(&StateRoot::new("", "acme", "blog"), "", "x", "c").is_err());
        assert!(checked_move_key(&StateRoot::new("", "acme", "blog"), "..", "x", "c").is_err());
        assert!(checked_move_key(&StateRoot::new("", "acme", "blog"), "room", "", "c").is_err());
    }
}

#[cfg(test)]
mod delete_request_ended_tests {
    use super::*;
    use crate::object_store::ObjectStoreBucket;

    /// Over a real `object_store` client, whose listing of a key itself
    /// shows neither the key nor the objects beside it.
    #[tokio::test]
    async fn a_request_is_pending_until_an_outcome_or_its_end() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let keys = ObjectStoreBucket::new(store, "pre");
        let root = StateRoot::new("", "acme", "shop");
        let key = checked_delete_key(&root, "cart", "a", "0123456789abcdef").unwrap();
        let other = checked_delete_key(&root, "cart", "a", "0123456789abcdee").unwrap();
        // Gone: nothing to end.
        assert!(delete_request_ended(&keys, &key).await.unwrap());
        // Pending, beside another request's outcome.
        keys.put_empty(&key).await.unwrap();
        keys.put_empty(&DeleteOutcome::Done.key(&other))
            .await
            .unwrap();
        assert!(!delete_request_ended(&keys, &key).await.unwrap());
        // Its outcome written, its key still there.
        keys.put_empty(&DeleteOutcome::Done.key(&key))
            .await
            .unwrap();
        assert!(delete_request_ended(&keys, &key).await.unwrap());
        // And deleted.
        keys.delete(&key).await.unwrap();
        assert!(delete_request_ended(&keys, &key).await.unwrap());
    }

    #[tokio::test]
    async fn a_restore_request_is_pending_beside_its_staged_database() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let keys = ObjectStoreBucket::new(store, "pre");
        let root = StateRoot::new("", "acme", "shop");
        let key = checked_restore_key(&root, "cart", "a", "0123456789abcdef").unwrap();
        let other = checked_restore_key(&root, "cart", "a", "0123456789abcdee").unwrap();
        keys.put_empty(&format!("{key}.ltx")).await.unwrap();
        assert!(restore_request_ended(&keys, &key).await.unwrap(), "no key");
        keys.put_empty(&key).await.unwrap();
        keys.put_empty(&format!("{other}.done")).await.unwrap();
        assert!(!restore_request_ended(&keys, &key).await.unwrap());
        for outcome in RESTORE_OUTCOMES {
            let outcome = format!("{key}.{outcome}");
            keys.put_empty(&outcome).await.unwrap();
            assert!(restore_request_ended(&keys, &key).await.unwrap());
            keys.delete(&outcome).await.unwrap();
        }
        assert!(!restore_request_ended(&keys, &key).await.unwrap());
    }
}

#[cfg(test)]
mod restore_regression {
    use super::*;

    #[test]
    fn restore_expires_before_delete_and_keeps_its_exact_boundary() {
        let restore = "state/acme/shop/restores/cart/78/0123456789abcdef";
        let listed = [(restore.to_owned(), 1000)];
        let (live, expired) = parse(&listed, 1000 + RESTORE_TTL_MS);
        assert_eq!(live.restores.len(), 1);
        assert!(expired.is_empty());
        let (live, expired) = parse(&listed, 1001 + RESTORE_TTL_MS);
        assert!(live.restores.is_empty());
        assert!(expired.contains(&restore.to_owned()));
    }

    #[test]
    fn a_request_is_as_old_as_its_id_says() {
        let (made, late) = (1_798_000_000_123, 1_798_000_000_123 + RESTORE_TTL_MS + 1);
        let id = format!("{made:011x}abcde");
        assert_eq!(asked_at_ms(&id, late), made);
        // The clock of the machine that asked is ahead of the bucket's.
        assert_eq!(asked_at_ms(&id, made - 5_000), made - 5_000);
        // Not of that form: 2004, a time to come, another length.
        for id in ["0ff00000000abcde", "ffffffffffffffff", "0123", &id[..15]] {
            assert_eq!(asked_at_ms(id, late), late, "{id}");
        }
        let now = new_ordered_request_id();
        assert!(asked_at_ms(&now, u64::MAX) < u64::MAX, "{now}");
    }

    /// What became of a request stays as long as its key does: without it a request
    /// left behind would look as if nobody had ended it.
    #[test]
    fn an_outcome_is_not_swept_before_its_request() {
        let restore = "state/acme/shop/restores/cart/78/0123456789abcdef";
        let delete = "state/acme/shop/deletes/cart/78/0123456789abcdef";
        for (request, outcomes) in [
            (restore, &["state", "refused"][..]),
            (delete, &["done", "absent"][..]),
        ] {
            for outcome in outcomes {
                let (request, outcome) = (request.to_owned(), format!("{request}.{outcome}"));
                let old = |keys: &[&String]| -> Vec<_> {
                    keys.iter().map(|key| ((*key).clone(), 1)).collect()
                };
                let late = DELETE_TTL_MS + 2;
                let (_, expired) = parse(&old(&[&request, &outcome]), late);
                assert!(expired.contains(&request) && !expired.contains(&outcome));
                let (_, expired) = parse(&old(&[&outcome]), late);
                assert_eq!(expired, [outcome]);
            }
        }
    }

    #[test]
    fn expired_restore_removes_both_request_and_staged_snapshot() {
        let key = "state/acme/shop/restores/cart/78/0123456789abcdef";
        let (_, expired) = parse(&[(key.into(), 1)], RESTORE_TTL_MS + 2);
        assert!(
            expired.contains(&key.to_owned()),
            "restore request never expires"
        );
        assert!(
            expired.contains(&format!("{key}.ltx")),
            "staged data leaked"
        );
    }
}

#[cfg(test)]
mod staged_restore_lifetime {
    use super::*;
    #[test]
    fn an_older_stage_is_kept_while_its_request_is_live() {
        let key = "state/acme/shop/restores/cart/78/0123456789abcdef";
        let (_, expired) = parse(
            &[(key.into(), 1000), (format!("{key}.ltx"), 1)],
            RESTORE_TTL_MS + 2,
        );
        assert!(
            !expired.contains(&format!("{key}.ltx")),
            "live restore lost its staged data"
        );
    }
}

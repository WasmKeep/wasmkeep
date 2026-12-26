//! What encrypting an app, or a new data key, will ask of its bucket: every actor
//! is written once more, in the background. Said before anything is changed.

use std::fmt::Write as _;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::replication::{Listing, SegmentId, snapshot_key};
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::{OperateError, Operator};
use crate::state_keys::{StateKeyError, bucket};

/// Requests of the pass for one actor, beside those for its objects: its record
/// taken and given back twice (the write, and the collection a window later), the
/// app's markers, two listings, the write and the snapshot, one batch of deletes.
const PER_ACTOR: u64 = 20;
/// For each object: its first bytes read by the pass and by `--finish`.
const PER_OBJECT: u64 = 2;

/// What there is, and what the live nodes are set to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Estimate {
    /// Actors with a history.
    pub actors: u64,
    /// Objects of their histories.
    pub objects: u64,
    /// Their bytes.
    pub bytes: u64,
    /// The bytes written once more: each actor's newest snapshot, or its whole
    /// history without one.
    pub again: u64,
    /// The longest time for which a live node keeps old history; `None`: none
    /// says.
    pub window: Option<Duration>,
    /// Live nodes that keep all of an idle actor's history.
    pub keep_idle: Vec<String>,
}

impl Estimate {
    /// About how many requests the pass and one `--finish` send.
    #[must_use]
    pub fn requests(&self) -> u64 {
        let of_actors = self.actors.saturating_mul(PER_ACTOR);
        of_actors.saturating_add(self.objects.saturating_mul(PER_OBJECT))
    }

    /// What an operator should know before going on, several lines. `leaked`: a
    /// new data key is drawn, perhaps since the one before leaked.
    #[must_use]
    pub fn to_text(&self, leaked: bool) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "The nodes will write each actor once more, in the background, and remove its old \
             objects later:\n\
             \x20 {} actors, {} objects, {}\n\
             \x20 about {} requests to the bucket\n\
             \x20 about {} more in the bucket until the old objects go, and one entry for each \
             actor in the next backup",
            self.actors,
            self.objects,
            size(self.bytes),
            self.requests(),
            size(self.again)
        );
        let window = self.window.map_or_else(
            || {
                "one --history-retention-secs of your nodes (an hour unless you set it; no live \
                 node says it)"
                    .to_owned()
            },
            |window| format!("{} (the nodes' --history-retention-secs)", span(window)),
        );
        let _ = writeln!(
            out,
            "It is over at the earliest after {window} from the last of those writes; then \
             --finish ends it."
        );
        out.push_str(
            "A node that should do none of it: `resealing = false` under [process] in its node \
             file (or `serve --no-resealing`), and a restart. Other nodes do it then, but not \
             that of the actors it holds.\n",
        );
        if leaked {
            out.push_str(
                "Until --finish, objects under the old data keys are still accepted: whoever has \
                 one of them, and may write to the bucket, can put such objects there.\n",
            );
        }
        if !self.keep_idle.is_empty() {
            let _ = writeln!(
                out,
                "Nodes with --no-idle-compaction ({}) keep every version of an idle actor. This \
                 removes those that are older than that time: whoever needs them makes a backup \
                 first.",
                self.keep_idle.join(", ")
            );
        }
        out
    }
}

fn size(bytes: u64) -> String {
    let mut unit = 0;
    let mut whole = bytes;
    while whole >= 10 << 10 && unit < 4 {
        whole >>= 10;
        unit += 1;
    }
    format!("{whole} {}", ["B", "KiB", "MiB", "GiB", "TiB"][unit])
}

pub(super) fn span(time: Duration) -> String {
    let seconds = time.as_secs();
    match seconds {
        0 => "no time".into(),
        s if s % 86_400 == 0 => format!("{} days", s / 86_400),
        s if s % 3_600 == 0 => format!("{} h", s / 3_600),
        s if s % 60 == 0 => format!("{} min", s / 60),
        s => format!("{s} s"),
    }
}

/// The objects of one actor, as a listing gives them, one actor after another.
#[derive(Default)]
struct One {
    folder: String,
    bytes: u64,
    /// The newest snapshot, and its size.
    snapshot: Option<(SegmentId, u64)>,
}

impl Operator {
    /// What the pass will do, from one listing of the app's history and what its
    /// live nodes say. It writes nothing.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn estimate(&self) -> Result<Estimate, OperateError> {
        let readers = self.check_app().await?;
        let mut found = Estimate::default();
        for node in readers.live() {
            let Some(said) = &node.sealed_state else {
                continue;
            };
            found.window = found.window.max(said.window.map(Duration::from_secs));
            if said.keeps_idle {
                found.keep_idle.push(node.id.clone());
            }
        }
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let base = StorePath::from(root.bucket_base(Family::History));
        let folder = format!("{base}/");
        let failed = bucket("list", &folder);
        let mut listed = self.store.list(Some(&base));
        let mut one = One::default();
        let mut close = |one: One| {
            if one.bytes > 0 {
                found.actors += 1;
                found.again += one.snapshot.map_or(one.bytes, |(_, size)| size);
            }
        };
        while let Some(meta) = listed.try_next().await.map_err(&failed)? {
            let key = meta.location.as_ref().strip_prefix(&folder);
            // `<class>/<name>/<object>`; anything else is no actor's.
            let Some((actor, object)) = key.and_then(|key| {
                let (class, rest) = key.split_once('/')?;
                let (name, _) = rest.split_once('/')?;
                Some(key.split_at(class.len() + name.len() + 2))
            }) else {
                continue;
            };
            let names = Listing::from_keys([object]);
            if names.segments.is_empty() && names.snapshots.is_empty() {
                continue;
            }
            if one.folder != actor {
                close(std::mem::take(&mut one));
                actor.clone_into(&mut one.folder);
            }
            found.objects += 1;
            found.bytes += meta.size;
            one.bytes += meta.size;
            if let Some(&id) = names.snapshots.first() {
                debug_assert_eq!(snapshot_key(id), object);
                let newer = |(have, _): &(SegmentId, u64)| {
                    (id.txid, id.generation) > (have.txid, have.generation)
                };
                if one.snapshot.as_ref().is_none_or(newer) {
                    one.snapshot = Some((id, meta.size));
                }
            }
        }
        close(one);
        Ok::<_, StateKeyError>(found).map_err(Into::into)
    }
}

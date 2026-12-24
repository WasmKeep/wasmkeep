//! What `actor delete` refuses: the keeper of a sharded map, or a directory,
//! while an actor that it names is still there. Without it nobody finds that
//! actor again, though its rows stay in the bucket.

use anyhow::bail;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::{ObjectStore, path::Path as Key};
use wasmkeep_cluster::replication::{Listing, plan_restore};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_runtime::ActorAddress;
use wasmkeep_server::history::{self, Opener, Point};
use wasmkeep_storage::{ActorDb, SqlValue};

/// The most that is read of an actor's history to see what it is. A directory has
/// 4,096 entries of 2 KiB at most, and a keeper less: whatever is larger is
/// neither, and costs a listing.
const SMALL: u64 = 16 << 20;
/// The largest database made of that.
const DATABASE: u64 = 64 << 20;
/// Actors looked at together.
const TOGETHER: usize = 16;

type Store = std::sync::Arc<dyn ObjectStore>;

/// The app's history, and what opens it.
struct Bucket<'a> {
    store: &'a Store,
    root: &'a StateRoot,
    opener: Opener,
}

/// An actor that others are found by.
enum Finds {
    /// The keeper of the map of its own name.
    Shards,
    /// A directory, and the actors that it names, `CLASS/NAME` each.
    Named(Vec<String>),
}

/// Refuses the delete of `actor` if others that are still there are found by it.
/// What cannot be read is said, and refuses nothing: the delete needs no key and
/// no right to read.
pub(crate) async fn check(
    store: &Store,
    root: &StateRoot,
    secrets: &wasmkeep_cli::SecretsKeyArgs,
    actor: &ActorAddress,
) -> anyhow::Result<()> {
    let shown = format!("{}/{}", actor.class(), actor.name());
    let looked = async {
        let opener = wasmkeep_cli::history_opener(store, root, secrets.load()?).await?;
        let bucket = Bucket {
            store,
            root,
            opener,
        };
        bucket.lost_without(actor).await
    };
    let (what, named) = match looked.await {
        Ok(None) => return Ok(()),
        Ok(Some(found)) => found,
        Err(e) => {
            eprintln!(
                "warning: not checked whether {shown} is the keeper of a sharded map or a \
                 directory, whose shards or other actors nobody finds without it: {e:#}"
            );
            return Ok(());
        }
    };
    bail!(
        "{shown} is {what}, and {named} is still there: without {shown} nobody finds it any more, \
         and its rows stay in the bucket. Delete the actors it names first (`wasmkeep actor list \
         --map` lists a map's shards), or the whole app (`wasmkeep app delete`). Nothing was \
         changed. --accept-orphans deletes it all the same"
    );
}

impl Bucket<'_> {
    /// What `actor` is, and one that is found by it and still there.
    async fn lost_without(
        &self,
        actor: &ActorAddress,
    ) -> anyhow::Result<Option<(&'static str, String)>> {
        let Some((_, finds)) = self.read(actor, finds).await? else {
            return Ok(None);
        };
        let (what, named) = match finds {
            None => return Ok(None),
            Some(Finds::Shards) => ("the keeper of a sharded map", self.shards(actor).await?),
            Some(Finds::Named(named)) => ("a directory", named),
        };
        let there = futures_util::stream::iter(named)
            .map(|name| async move {
                let there = self.is_there(actor.tenant(), &name).await?;
                anyhow::Ok(there.then_some(name))
            })
            .buffered(TOGETHER)
            .try_filter_map(|name| async { Ok(name) });
        futures_util::pin_mut!(there);
        Ok(there.try_next().await?.map(|name| (what, name)))
    }

    /// The actors named as the shards of the map `keeper`.
    async fn shards(&self, keeper: &ActorAddress) -> anyhow::Result<Vec<String>> {
        let class = format!("{}/", self.root.bucket_key(Family::History, keeper.class()));
        let folder = format!("{}/", Key::from(class.as_str()));
        // `MAP.` and all that begins with it is one stretch of the listing.
        let first = wasmkeep_storage::encode_segment(&format!("{}.", keeper.name()));
        let first = Key::from(format!("{class}{first}"));
        let within = Key::from(class.as_str());
        let mut listed = self.store.list_with_offset(Some(&within), &first);
        let mut shards = Vec::new();
        while let Some(meta) = listed.try_next().await? {
            let at = meta.location.as_ref();
            if !at.starts_with(first.as_ref()) {
                break;
            }
            let Some((segment, _)) = at.strip_prefix(&folder).and_then(|a| a.split_once('/'))
            else {
                continue;
            };
            let names = crate::actor_list::names_in(&folder, [format!("{folder}{segment}/")])?;
            for (_, shard) in crate::actor_list::shards_of(&names, keeper.name()).0 {
                let shard = format!("{}/{shard}", keeper.class());
                if shards.last() != Some(&shard) {
                    shards.push(shard);
                }
            }
        }
        Ok(shards)
    }

    /// Whether the actor `CLASS/NAME` has history that is not that of a delete.
    async fn is_there(&self, tenant: &str, named: &str) -> anyhow::Result<bool> {
        let Some((class, name)) = named.split_once('/') else {
            return Ok(false);
        };
        let Ok(actor) = ActorAddress::new(tenant, class, name) else {
            return Ok(false);
        };
        if self.size(&actor).await? == 0 {
            return Ok(false);
        }
        // Too large to be a delete's.
        let read = self.read(&actor, |_| Ok(())).await?;
        Ok(read.is_none_or(|(deleted, ())| !deleted))
    }

    /// How much of the actor's history is read to have its database as it is now.
    async fn size(&self, actor: &ActorAddress) -> anyhow::Result<u64> {
        let folder = wasmkeep_server::history_folder(self.root, actor.class(), actor.name());
        let objects = history::list_objects(self.store, &self.root.whole(&folder)).await?;
        let listing = Listing::from_keys(objects.keys().map(String::as_str));
        let read = plan_restore(&listing)
            .ok()
            .and_then(|plan| history::copy_keys(&listing, &plan).ok());
        // Not to be restored: the read says why.
        let read = read.unwrap_or_else(|| objects.keys().cloned().collect());
        let sizes = read.iter().filter_map(|key| objects.get(key));
        Ok(sizes.map(|object| object.size).sum())
    }

    /// What `read` finds in the actor's database, and whether a delete left it.
    /// `None`: the history is too large to be read for this.
    async fn read<T: Send + 'static>(
        &self,
        actor: &ActorAddress,
        read: impl FnOnce(&mut ActorDb) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<Option<(bool, T)>> {
        if self.size(actor).await? > SMALL {
            return Ok(None);
        }
        let scratch = wasmkeep_cli::backup::ActorScratch::new()?;
        let temp = scratch.tempdir()?;
        let storage = wasmkeep_storage::Storage::new(
            wasmkeep_storage::StorageConfig::new(temp.path()),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: actor.tenant().to_owned(),
            },
        );
        let (class, name) = (actor.class().to_owned(), actor.name().to_owned());
        let path = storage.db_path(&class, &name);
        if let Some(folder) = path.parent() {
            std::fs::create_dir_all(folder)?;
        }
        let point = Point::Head;
        let export =
            history::export_raw_with(self.store, &self.opener, actor, point, &path, DATABASE)
                .await?;
        let deleted = wasmkeep_cluster::expiry::deleted_at_head(
            export.verification.replaced.as_deref(),
            export.position,
        );
        let opened = tokio::task::spawn_blocking(move || read(&mut storage.open(&class, &name)?));
        Ok(Some((deleted, opened.await??)))
    }
}

/// What an actor is found by, by the tables of the SDKs.
fn finds(db: &mut ActorDb) -> anyhow::Result<Option<Finds>> {
    let mut has = |table: &str| -> anyhow::Result<bool> {
        let named = "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1";
        let there = db.query(named, &[SqlValue::Text(table.into())])?;
        if there.values.is_empty() {
            return Ok(false);
        }
        let row = db.query(&format!("SELECT 1 FROM {table} LIMIT 1"), &[])?;
        Ok(!row.values.is_empty())
    };
    if has("wasmkeep_shard_keeper")? {
        return Ok(Some(Finds::Shards));
    }
    if !has("wasmkeep_directory_map")? || !has("wasmkeep_directory_entries")? {
        return Ok(None);
    }
    let rows = db.query("SELECT target FROM wasmkeep_directory_entries", &[])?;
    let named = rows.values.into_iter().flatten();
    let named = named.filter_map(|value| match value {
        SqlValue::Text(target) => Some(target),
        _ => None,
    });
    Ok(Some(Finds::Named(named.collect())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStoreExt as _, memory::InMemory};
    use wasmkeep_cluster::replication::{SegmentId, snapshot_key};

    const KEEPER: &str = "CREATE TABLE wasmkeep_shard_keeper (id INTEGER)";
    const KEEPER_ROW: &str = "INSERT INTO wasmkeep_shard_keeper VALUES (1)";
    const MAP: &str = "CREATE TABLE wasmkeep_directory_map (owner TEXT)";
    const MAP_ROW: &str = "INSERT INTO wasmkeep_directory_map VALUES ('t/kv/users')";
    const ENTRIES: &str = "CREATE TABLE wasmkeep_directory_entries (target TEXT)";

    fn root() -> StateRoot {
        StateRoot::new("p", "t", "a")
    }

    /// Writes the actor `kv/<name>`'s only snapshot, its database made by `sql`; as
    /// a delete leaves it if `deleted`.
    async fn put(store: &Store, name: &str, sql: &[&str], deleted: bool) {
        let dir = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(dir.path());
        let mut db = wasmkeep_storage::Storage::new(config, state)
            .open("kv", name)
            .unwrap();
        for sql in sql {
            db.exec(sql, &[]).unwrap();
        }
        if deleted {
            db.set_meta("replaced", "delete 1 100 1").unwrap();
        }
        db.start_capture().unwrap();
        let ltx = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
        let folder = wasmkeep_server::history_folder(&root(), "kv", name);
        let id = SegmentId {
            generation: 1,
            txid: 1,
        };
        let at = Key::from(root().whole(&format!("{folder}{}", snapshot_key(id))));
        store.put(&at, ltx.into()).await.unwrap();
    }

    async fn refused(store: &Store, name: &str) -> Option<String> {
        let actor = ActorAddress::new("t", "kv", name).unwrap();
        let none = wasmkeep_cli::SecretsKeyArgs::default();
        let checked = check(store, &root(), &none, &actor).await;
        checked.err().map(|e| e.to_string())
    }

    #[tokio::test]
    async fn a_keeper_stays_while_a_shard_of_its_map_is_there() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        // A capital letter and a `:` are escaped in the key.
        for map in ["users", "Users:eu"] {
            let shard = |n: u32| format!("{map}.{n}");
            put(&store, map, &[KEEPER, KEEPER_ROW], false).await;
            assert_eq!(refused(&store, map).await, None, "no shard yet");
            put(&store, &format!("{map}.x"), &["CREATE TABLE t (a)"], false).await;
            put(&store, &format!("{map}-2"), &["CREATE TABLE t (a)"], false).await;
            put(&store, &shard(0), &[], true).await;
            assert_eq!(refused(&store, map).await, None, "all of them deleted");
            put(&store, &shard(12), &["CREATE TABLE t (a)"], false).await;
            let why = refused(&store, map).await.unwrap();
            let said = format!("kv/{map} is the keeper of a sharded map, and kv/{map}.12 is still");
            assert!(why.starts_with(&said), "{why}");
            assert!(why.contains("Nothing was changed"), "{why}");
            // A shard is deleted as any actor is.
            assert_eq!(refused(&store, &shard(12)).await, None);
        }
    }

    #[tokio::test]
    async fn a_directory_stays_while_an_actor_that_it_names_is_there() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        let named = "INSERT INTO wasmkeep_directory_entries VALUES ('kv/users.0'), ('kv/users.1')";
        let sql = [MAP, MAP_ROW, ENTRIES, named];
        put(&store, "shard:users", &sql, false).await;
        put(&store, "users.0", &[], true).await;
        assert_eq!(refused(&store, "shard:users").await, None);
        put(&store, "users.1", &["CREATE TABLE t (a)"], false).await;
        let why = refused(&store, "shard:users").await.unwrap();
        assert!(
            why.contains("is a directory, and kv/users.1 is still"),
            "{why}"
        );
    }

    /// An older snapshot counts for nothing: it is not read.
    #[tokio::test]
    async fn only_what_a_restore_reads_counts() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        let actor = ActorAddress::new("t", "kv", "a").unwrap();
        let folder = wasmkeep_server::history_folder(&root(), "kv", "a");
        for (txid, size) in [(1, 300), (2, 20)] {
            let id = SegmentId {
                generation: 1,
                txid,
            };
            let at = Key::from(root().whole(&format!("{folder}{}", snapshot_key(id))));
            store.put(&at, vec![0; size].into()).await.unwrap();
        }
        let root = root();
        let bucket = Bucket {
            store: &store,
            root: &root,
            opener: Opener::new(&store, &root, Vec::new()),
        };
        assert_eq!(bucket.size(&actor).await.unwrap(), 20);
    }

    /// An actor of the app's own that has others named after it, and one whose
    /// history cannot be read.
    #[tokio::test]
    async fn any_other_actor_is_deleted_as_before() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        put(&store, "user", &["CREATE TABLE t (a)", KEEPER], false).await;
        put(&store, "user.42", &["CREATE TABLE t (a)"], false).await;
        assert_eq!(refused(&store, "user").await, None);
        let folder = wasmkeep_server::history_folder(&root(), "kv", "broken");
        let at = Key::from(root().whole(&format!("{folder}wal/1-1-0.ltx")));
        store.put(&at, "x".into()).await.unwrap();
        assert_eq!(refused(&store, "broken").await, None);
    }
}

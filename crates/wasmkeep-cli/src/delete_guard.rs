//! What `actor delete` refuses: the keeper of a sharded map, or a directory,
//! while an actor that it names is still there. Without it nobody finds that
//! actor again, though its rows stay in the bucket.

use anyhow::bail;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::{ObjectStore, path::Path as Key};
use wasmkeep_cluster::control::pending_restores;
use wasmkeep_cluster::expiry::{delete_position, deleted_at_head};
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::replication::{Listing, plan_restore};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_runtime::ActorAddress;
use wasmkeep_server::history::{self, Opener, Point, standing};
use wasmkeep_storage::{ActorDb, SqlValue};

/// The largest database that is looked into. A directory has 4,096 entries of 2 KiB at
/// most, and a keeper less: whatever is larger is neither.
const DATABASE: u64 = 64 << 20;
/// A history that takes a moment to read, which is said first. And one that no delete
/// leaves: an actor with that much is there.
const SMALL: u64 = 16 << 20;
/// Actors looked at together.
const TOGETHER: usize = 16;

type Store = std::sync::Arc<dyn ObjectStore>;

/// The app's history, and what opens it.
pub(crate) struct Bucket<'a> {
    pub(crate) store: &'a Store,
    pub(crate) root: &'a StateRoot,
    pub(crate) opener: std::sync::Arc<Opener>,
}

/// An actor that others are found by.
enum Finds {
    /// The keeper of the map of its own name.
    Shards,
    /// A directory, and the actors that it names, `CLASS/NAME` each.
    Named(Vec<String>),
}

/// Refuses the delete of `actor` if others that are still there are found by it.
/// So is one that cannot be read: a delete is for good, and `--accept-orphans` does
/// without the look.
pub(crate) async fn check(
    store: &Store,
    root: &StateRoot,
    secrets: &wasmkeep_cli::SecretsKeyArgs,
    actor: &ActorAddress,
) -> anyhow::Result<()> {
    let shown = format!("{}/{}", actor.class(), actor.name());
    let (what, found) = match look(store, root, secrets, actor).await {
        Ok(None) => return Ok(()),
        Ok(Some(found)) => found,
        Err(e) => bail!(
            "it could not be checked whether {shown} is the keeper of a sharded map or a \
             directory, whose shards or other actors nobody finds without it: {e:#}. Nothing was \
             changed. Try again, with --secrets-key for an app that is encrypted in the bucket; \
             --accept-orphans deletes it without this check"
        ),
    };
    bail!(
        "{shown} is {what}, and {found}: without {shown} nobody finds it any more, \
         and its rows stay in the bucket. Delete the actors it names first (`wasmkeep actor list \
         --map` lists a map's shards), or the whole app (`wasmkeep app delete`). Nothing was \
         changed. --accept-orphans deletes it all the same"
    );
}

/// [`Bucket::lost_without`], with what opens the app's history.
async fn look(
    store: &Store,
    root: &StateRoot,
    secrets: &wasmkeep_cli::SecretsKeyArgs,
    actor: &ActorAddress,
) -> anyhow::Result<Option<(&'static str, String)>> {
    let opener = wasmkeep_cli::history_opener(store, root, secrets.load()?).await?;
    let bucket = Bucket {
        store,
        root,
        opener: opener.into(),
    };
    bucket.lost_without(actor).await
}

impl Bucket<'_> {
    /// What `actor` is, and what it is needed for: one that is found by it and still
    /// there, or that a restore brings back.
    async fn lost_without(
        &self,
        actor: &ActorAddress,
    ) -> anyhow::Result<Option<(&'static str, String)>> {
        let read = self.size(actor).await?;
        if read > SMALL {
            eprintln!(
                "Reading {} MiB of the actor's history, to see whether others are found by it \
                 (--accept-orphans does without)",
                read >> 20
            );
        }
        let Some((_, Some(finds))) = self.read(actor, finds).await? else {
            return Ok(None);
        };
        let (what, mut named) = match finds {
            Finds::Shards => ("the keeper of a sharded map", None),
            Finds::Named(named) => ("a directory", Some(named)),
        };
        // It goes, and is not missed.
        let own = format!("{}/{}", actor.class(), actor.name());
        if let Some(named) = &mut named {
            named.retain(|name| *name != own);
        }
        // The requests before any history: a restore that ends in between shows there.
        if let Some(name) = self.brought_back(actor, named.as_deref()).await? {
            let waits = format!("a restore that brings back {name} has not ended yet");
            return Ok(Some((what, waits)));
        }
        let named = match named {
            Some(named) => named,
            None => self.shards(actor).await?,
        };
        let there = futures_util::stream::iter(named)
            .map(|name| async move {
                let there = self.is_there(actor.tenant(), &name).await?;
                anyhow::Ok(there.then_some(name))
            })
            .buffered(TOGETHER)
            .try_filter_map(|name| async { Ok(name) });
        futures_util::pin_mut!(there);
        let there = there.try_next().await?;
        Ok(there.map(|name| (what, format!("{name} is still there"))))
    }

    /// One with a pending restore, of the actors `named` by a directory, or (`None`) of
    /// the shards of the keeper `actor`, also one whose history is all gone.
    async fn brought_back(
        &self,
        actor: &ActorAddress,
        named: Option<&[String]>,
    ) -> anyhow::Result<Option<String>> {
        let keys = ObjectStoreBucket::new(self.store.clone(), self.root.prefix().to_owned());
        let Some(named) = named else {
            let class = actor.class();
            let names: Vec<_> = pending_restores(&keys, self.root, class)
                .await?
                .into_iter()
                .collect();
            let shards = crate::actor_list::shards_of(&names, actor.name()).0;
            return Ok(shards.first().map(|(_, name)| format!("{class}/{name}")));
        };
        let classes = named.iter().filter_map(|name| name.split_once('/'));
        let classes: std::collections::BTreeSet<_> = classes.map(|(class, _)| class).collect();
        for class in classes {
            for name in pending_restores(&keys, self.root, class).await? {
                let name = format!("{class}/{name}");
                if named.contains(&name) {
                    return Ok(Some(name));
                }
            }
        }
        Ok(None)
    }

    /// The actors named as the shards of the map `keeper`, by their numbers.
    pub(crate) async fn shards(&self, keeper: &ActorAddress) -> anyhow::Result<Vec<String>> {
        // `MAP.` and all that begins with it is one stretch of the listing.
        let names = self
            .names_from(keeper.class(), &format!("{}.", keeper.name()))
            .await?;
        let shards = crate::actor_list::shards_of(&names, keeper.name()).0;
        let shards = shards.into_iter();
        Ok(shards
            .map(|(_, shard)| format!("{}/{shard}", keeper.class()))
            .collect())
    }

    /// The names of the class's actors that begin with `start`.
    pub(crate) async fn names_from(&self, class: &str, start: &str) -> anyhow::Result<Vec<String>> {
        let class = format!("{}/", self.root.bucket_key(Family::History, class));
        let folder = format!("{}/", Key::from(class.as_str()));
        let first = wasmkeep_storage::encode_segment(start);
        let first = Key::from(format!("{class}{first}"));
        let within = Key::from(class.as_str());
        let mut listed = self.store.list_with_offset(Some(&within), &first);
        let mut names: Vec<String> = Vec::new();
        while let Some(meta) = listed.try_next().await? {
            let at = meta.location.as_ref();
            if !at.starts_with(first.as_ref()) {
                break;
            }
            let Some((segment, _)) = at.strip_prefix(&folder).and_then(|a| a.split_once('/'))
            else {
                continue;
            };
            for name in crate::actor_list::names_in(&folder, [format!("{folder}{segment}/")])? {
                if names.last() != Some(&name) {
                    names.push(name);
                }
            }
        }
        Ok(names)
    }

    /// Whether the actor `CLASS/NAME` has history that is not that of a delete.
    async fn is_there(&self, tenant: &str, named: &str) -> anyhow::Result<bool> {
        let Some((class, name)) = named.split_once('/') else {
            return Ok(false);
        };
        let Ok(actor) = ActorAddress::new(tenant, class, name) else {
            return Ok(false);
        };
        match self.size(&actor).await? {
            0 => return Ok(false),
            // Too large to be a delete's.
            size if size > SMALL => return Ok(true),
            _ => {}
        }
        let read = self.read(&actor, |_| Ok(())).await?;
        Ok(read.is_none_or(|(deleted, ())| !deleted))
    }

    /// How much of the actor's history is read to have its database as it is now.
    async fn size(&self, actor: &ActorAddress) -> anyhow::Result<u64> {
        let folder = wasmkeep_server::history_folder(self.root, actor.class(), actor.name());
        let tail = wasmkeep_storage::encode_segment(actor.name());
        let owner = standing::owner_of(self.root, &format!("{}/{tail}", actor.class()));
        let folder = self.root.whole(&folder);
        let gate = standing::Gate::of(self.store, self.root).await;
        let list = || history::list_objects(self.store, &folder);
        let objects = standing::look(self.store, &owner, &gate, list)
            .await?
            .objects;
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
    /// `None`: the database is larger than [`DATABASE`].
    pub(crate) async fn read<T: Send + 'static>(
        &self,
        actor: &ActorAddress,
        read: impl FnOnce(&mut ActorDb) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<Option<(bool, T)>> {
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
            history::export_raw_with(self.store, &self.opener, actor, point, &path, DATABASE).await;
        let export = match export {
            Err(history::Error::TooLarge(_)) => return Ok(None),
            export => export?,
        };
        let opened = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let mut db = storage.open(&class, &name)?;
            let (label, head) = (export.verification.replaced.as_deref(), export.position);
            // A node that found the delete done, or a restore after it overtaken,
            // wrote a fence above it. However many: the actor has nothing.
            let deleted = deleted_at_head(label, head)
                || (delete_position(label).is_some() && db.only_delete_fence(head.generation)?);
            Ok((deleted, read(&mut db)?))
        });
        Ok(Some(opened.await??))
    }
}

/// What an actor is found by, by the tables of the SDKs.
fn finds(db: &mut ActorDb) -> anyhow::Result<Option<Finds>> {
    let mut has = |table: &str| -> anyhow::Result<bool> {
        let named = "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1";
        let there = db.host_query(named, &[SqlValue::Text(table.into())])?;
        if there.values.is_empty() {
            return Ok(false);
        }
        let row = db.host_query(&format!("SELECT 1 FROM {table} LIMIT 1"), &[])?;
        Ok(!row.values.is_empty())
    };
    if has("wasmkeep_shard_keeper")? {
        return Ok(Some(Finds::Shards));
    }
    if !has("wasmkeep_directory_map")? || !has("wasmkeep_directory_entries")? {
        return Ok(None);
    }
    let rows = db.host_query("SELECT target FROM wasmkeep_directory_entries", &[])?;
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
    use futures_util::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        memory::InMemory,
    };
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};

    const KEEPER: &str = "CREATE TABLE wasmkeep_shard_keeper (id INTEGER)";
    const KEEPER_ROW: &str = "INSERT INTO wasmkeep_shard_keeper VALUES (1)";
    const MAP: &str = "CREATE TABLE wasmkeep_directory_map (owner TEXT)";
    const MAP_ROW: &str = "INSERT INTO wasmkeep_directory_map VALUES ('t/kv/users')";
    const ENTRIES: &str = "CREATE TABLE wasmkeep_directory_entries (target TEXT)";

    fn root() -> StateRoot {
        StateRoot::new("p", "t", "a")
    }

    /// What the host notes of a delete at `1:1`.
    const DELETED: [(&str, &str); 2] = [
        ("replaced", "delete 1 100 1"),
        ("operator_delete", "100 0123456789abcdef"),
    ];

    fn at(name: &str, object: &str) -> Key {
        let folder = wasmkeep_server::history_folder(&root(), "kv", name);
        Key::from(root().whole(&format!("{folder}{object}")))
    }

    /// Writes the actor `kv/<name>`'s only snapshot, its database made by `sql`; as
    /// a delete leaves it if `deleted`. The database, for what comes after.
    async fn put(
        store: &Store,
        name: &str,
        sql: &[&str],
        deleted: bool,
    ) -> (ActorDb, tempfile::TempDir) {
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
            db.set_metas(&DELETED).unwrap();
        }
        db.start_capture().unwrap();
        let ltx = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
        let id = SegmentId {
            generation: 1,
            txid: 1,
        };
        store
            .put(&at(name, &snapshot_key(id)), ltx.into())
            .await
            .unwrap();
        (db, dir)
    }

    /// What is said of an actor that is refused. That it was not checked fails.
    async fn refused(store: &Store, name: &str) -> Option<String> {
        let actor = ActorAddress::new("t", "kv", name).unwrap();
        let none = wasmkeep_cli::SecretsKeyArgs::default();
        look(store, &root(), &none, &actor).await.unwrap();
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

    /// A node that finds a delete done writes a fence above it, and so does one that
    /// finds a restore after it overtaken. The shard is no more there for that; once
    /// it has a table of its own, it is.
    #[tokio::test]
    async fn a_shard_deleted_under_a_fence_is_not_there() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        put(&store, "users", &[KEEPER, KEEPER_ROW], false).await;
        let (mut db, _dir) = put(&store, "users.0", &[], true).await;
        assert_eq!(refused(&store, "users").await, None);
        for generation in 2..=4 {
            if generation == 4 {
                db.exec("CREATE TABLE t (a)", &[]).unwrap();
            }
            db.set_meta("owner_fence", &generation.to_string()).unwrap();
            let changes = db.take_changes().unwrap().unwrap();
            let ltx = changes.to_ltx(generation, generation, 100).unwrap();
            let segment = segment_key(&Segment {
                id: SegmentId {
                    generation,
                    txid: generation,
                },
                parent_generation: generation - 1,
            });
            let put = store.put(&at("users.0", &segment), ltx.into()).await;
            put.unwrap();
            let there = refused(&store, "users").await;
            assert_eq!(there.is_some(), generation == 4, "{generation}: {there:?}");
        }
    }

    /// Every actor deleted, and a restore of one asked for and not carried out: it
    /// would come back to a map without its keeper, or its directory.
    #[tokio::test]
    async fn a_pending_restore_keeps_the_keeper_and_the_directory() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        let named = "INSERT INTO wasmkeep_directory_entries VALUES ('kv/users.0'), ('kv/users.1')";
        put(&store, "users", &[KEEPER, KEEPER_ROW], false).await;
        let sql = [MAP, MAP_ROW, ENTRIES, named];
        put(&store, "shard:users", &sql, false).await;
        put(&store, "users.0", &[], true).await;
        let request = |name: &str| {
            let id = "0123456789abcdef";
            let relative = StateRoot::new("", "t", "a");
            let key = wasmkeep_cluster::control::checked_restore_key(&relative, "kv", name, id);
            root().whole(&key.unwrap())
        };
        let ask = async |key: String| store.put(&Key::from(key), "".into()).await.unwrap();
        // Of another map, and one that has ended but whose key is still there.
        ask(request("carts.1")).await;
        ask(request("users.0")).await;
        ask(format!("{}.refused", request("users.0"))).await;
        for of in ["users", "shard:users"] {
            assert_eq!(refused(&store, of).await, None, "{of}");
        }
        // Its history went with its record a day after its delete.
        ask(request("users.1")).await;
        for of in ["users", "shard:users"] {
            let why = refused(&store, of).await.unwrap();
            assert!(
                why.contains("brings back kv/users.1 has not ended"),
                "{why}"
            );
        }
    }

    /// A directory that changes often has more than a small actor's history to read:
    /// it is read all the same. One with a database larger than any directory is not one.
    #[tokio::test]
    async fn a_busy_directory_is_read_whatever_its_history_weighs() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        let named = "INSERT INTO wasmkeep_directory_entries VALUES ('kv/users.0')";
        put(&store, "users.0", &["CREATE TABLE t (a)"], false).await;
        let sql = [MAP, MAP_ROW, ENTRIES, named, "CREATE TABLE pad (a)"];
        let (mut db, _dir) = put(&store, "busy", &sql, false).await;
        // 12 MiB that do not compress, written over: 24 MiB of segments.
        for txid in 2..=3 {
            db.exec("DELETE FROM pad", &[]).unwrap();
            db.exec("INSERT INTO pad VALUES (randomblob(12 << 20))", &[])
                .unwrap();
            let changes = db.take_changes().unwrap().unwrap();
            let ltx = changes.to_ltx(txid, txid, 100).unwrap();
            let segment = segment_key(&Segment {
                id: SegmentId {
                    generation: 1,
                    txid,
                },
                parent_generation: 1,
            });
            store.put(&at("busy", &segment), ltx.into()).await.unwrap();
        }
        let why = refused(&store, "busy").await.unwrap();
        assert!(why.contains("kv/users.0 is still there"), "{why}");
        let mut sql = vec![MAP, MAP_ROW, ENTRIES, named, "CREATE TABLE pad (a)"];
        sql.extend(["INSERT INTO pad VALUES (zeroblob(10 << 20))"; 7]);
        put(&store, "large", &sql, false).await;
        assert_eq!(refused(&store, "large").await, None);
    }

    /// A directory may name itself: that alone keeps nobody else from being found.
    #[tokio::test]
    async fn a_directory_that_names_itself_can_be_deleted() {
        let store: Store = std::sync::Arc::new(InMemory::new());
        let named = "INSERT INTO wasmkeep_directory_entries VALUES ('kv/me'), ('kv/users.0')";
        put(&store, "me", &[MAP, MAP_ROW, ENTRIES, named], false).await;
        assert_eq!(refused(&store, "me").await, None);
        put(&store, "users.0", &["CREATE TABLE t (a)"], false).await;
        let why = refused(&store, "me").await.unwrap();
        assert!(why.contains("kv/users.0 is still there"), "{why}");
    }

    /// A bucket where a restore of `kv/users.1` ends right after the first listing of
    /// the class's history, or of its requests, whichever comes first.
    #[derive(Debug)]
    struct EndsAfterAListing {
        inner: InMemory,
        /// The request, and the object that the restore writes.
        ends: std::sync::Arc<std::sync::Mutex<Option<(Key, Key, bytes::Bytes)>>>,
    }
    impl std::fmt::Display for EndsAfterAListing {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("EndsAfterAListing")
        }
    }
    impl EndsAfterAListing {
        fn listed(
            &self,
            prefix: Option<&Key>,
            found: BoxStream<'static, object_store::Result<ObjectMeta>>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            let of_the_class = prefix.is_some_and(|p| {
                p.as_ref().ends_with("/actors/kv") || p.as_ref().ends_with("/restores/kv")
            });
            let ends = of_the_class.then(|| self.ends.lock().unwrap().take());
            let Some((request, object, body)) = ends.flatten() else {
                return found;
            };
            let inner = self.inner.clone();
            futures_util::stream::once(async move {
                let found: Vec<_> = found.collect().await;
                inner.put(&object, body.into()).await.unwrap();
                inner.delete(&request).await.unwrap();
                futures_util::stream::iter(found)
            })
            .flatten()
            .boxed()
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for EndsAfterAListing {
        async fn put_opts(
            &self,
            at: &Key,
            body: PutPayload,
            options: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(at, body, options).await
        }
        async fn put_multipart_opts(
            &self,
            at: &Key,
            options: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(at, options).await
        }
        async fn get_opts(&self, at: &Key, options: GetOptions) -> object_store::Result<GetResult> {
            self.inner.get_opts(at, options).await
        }
        fn delete_stream(
            &self,
            keys: BoxStream<'static, object_store::Result<Key>>,
        ) -> BoxStream<'static, object_store::Result<Key>> {
            self.inner.delete_stream(keys)
        }
        fn list(
            &self,
            prefix: Option<&Key>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.listed(prefix, self.inner.list(prefix))
        }
        fn list_with_offset(
            &self,
            prefix: Option<&Key>,
            offset: &Key,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.listed(prefix, self.inner.list_with_offset(prefix, offset))
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Key>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Key,
            to: &Key,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A restore that ends while the guard looks shows in one of its two listings: the
    /// requests are listed first.
    #[tokio::test]
    async fn a_restore_that_ends_between_the_listings_is_seen() {
        let ends = std::sync::Arc::new(std::sync::Mutex::new(None));
        let bucket = EndsAfterAListing {
            inner: InMemory::new(),
            ends: std::sync::Arc::clone(&ends),
        };
        let store: Store = std::sync::Arc::new(bucket);
        put(&store, "users", &[KEEPER, KEEPER_ROW], false).await;
        // What the restore writes: made here, and taken away again.
        put(&store, "users.1", &["CREATE TABLE t (a)"], false).await;
        let object = at(
            "users.1",
            &snapshot_key(SegmentId {
                generation: 1,
                txid: 1,
            }),
        );
        let body = store.get(&object).await.unwrap().bytes().await.unwrap();
        store.delete(&object).await.unwrap();
        let relative = StateRoot::new("", "t", "a");
        let id = "0123456789abcdef";
        let key = wasmkeep_cluster::control::checked_restore_key(&relative, "kv", "users.1", id);
        let request = Key::from(root().whole(&key.unwrap()));
        store.put(&request, "".into()).await.unwrap();
        *ends.lock().unwrap() = Some((request, object, body));
        let actor = ActorAddress::new("t", "kv", "users").unwrap();
        let none = wasmkeep_cli::SecretsKeyArgs::default();
        let checked = check(&store, &root(), &none, &actor).await;
        let why = checked.unwrap_err().to_string();
        assert!(why.contains("kv/users.1"), "{why}");
        assert!(ends.lock().unwrap().is_none(), "nothing ended meanwhile");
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
            opener: Opener::new(&store, &root, Vec::new()).into(),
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
        let broken = at("broken", "wal/1-1-0.ltx");
        store.put(&broken, "x".into()).await.unwrap();
        let broken = ActorAddress::new("t", "kv", "broken").unwrap();
        let none = wasmkeep_cli::SecretsKeyArgs::default();
        let refused = check(&store, &root(), &none, &broken).await;
        let why = refused.unwrap_err().to_string();
        assert!(why.contains("could not be checked"), "{why}");
        assert!(why.contains("--accept-orphans"), "{why}");
        assert!(why.contains("Nothing was changed"), "{why}");
    }
}

//! Seals an app's history in place, as the release that builds ADR 0051 will
//! leave it: nothing in the product writes a sealed object yet.
#![allow(unreachable_pub)] // part of several test crates
use std::sync::Arc;

use futures_util::TryStreamExt as _;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::app_format::floor;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_server::sealed::{Accept, DataKey, ObjectName, Opened, open, seal};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{Current, FilesUse, OfFiles, StateKeys, Use};

/// Draws the first data key of the app of `root`, wrapped under `key`, says
/// that the app is `used`, and seals every plain object of its history.
#[allow(dead_code)] // not every test crate
pub async fn seal_app(
    store: &Arc<dyn ObjectStore>,
    root: &StateRoot,
    key: &SecretsKey,
    used: Use,
) -> StateKeys {
    let app = seal_line(store, root, key, used).await;
    let data_key = app.read(std::slice::from_ref(key), 0).await.unwrap();
    seal_history(store, root, &[], &data_key).await;
    app
}

/// The line of `app` says that its files are encrypted too, and takes none in the clear: as that of
/// one that was encrypted at its first deploy.
#[allow(dead_code)] // not every test crate
pub async fn seal_files(app: &StateKeys, key: &SecretsKey) {
    let line = app.current().await.unwrap().unwrap();
    let to = Current {
        files: Some(OfFiles {
            used: FilesUse::SealedOnly,
            oldest: line.oldest,
        }),
        ..line
    };
    app.advance(std::slice::from_ref(key), line, to)
        .await
        .unwrap();
}

/// [`seal_app`], its history left as it is: what `state seal` leaves to the nodes.
#[allow(dead_code)] // not every test crate
pub async fn seal_line(
    store: &Arc<dyn ObjectStore>,
    root: &StateRoot,
    key: &SecretsKey,
    used: Use,
) -> StateKeys {
    // Every app that is sealed has a floor by then. Of one without, this is what
    // its first writer creates.
    let floors = ObjectStoreBucket::new(Arc::clone(store), root.prefix().to_owned());
    let floor = floor::relative_key(root.tenant(), root.app());
    let raised = floor::raise(&floors, &floor, floor::ABSENT).await;
    if raised.unwrap() == floor::Raised::Created {
        let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
        floor::raise(&floors, &floor, this).await.unwrap();
    }
    let app = StateKeys::new(Arc::clone(store), root.prefix(), root.tenant(), root.app());
    let keys = std::slice::from_ref(key);
    app.first(keys).await.unwrap();
    let [from, to] = [Use::Unused, used].map(|used| Current {
        number: 0,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_server::state_keys::Turn::default(),
    });
    app.advance(keys, from, to).await.unwrap();
    app
}

/// Seals every object of the app's history under `to` that is plain, or sealed
/// under one of `from`.
#[allow(dead_code)] // not every test crate
pub async fn seal_history(
    store: &Arc<dyn ObjectStore>,
    root: &StateRoot,
    from: &[DataKey],
    to: &DataKey,
) {
    let base = format!("{}/", root.bucket_base(Family::History));
    let folder = object_store::path::Path::from(base.trim_end_matches('/'));
    let listed: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    for one in listed {
        let body = store.get(&one.location).await.unwrap();
        let body = body.bytes().await.unwrap().to_vec();
        let tail = one.location.as_ref().strip_prefix(&base).unwrap();
        let mut parts = tail.splitn(3, '/');
        let [class, actor, object] = [(); 3].map(|()| parts.next().unwrap());
        // A listing encodes an encoded name again.
        let actor = actor.replace("%7E", "~").replace("%25", "%");
        let name = ObjectName::history(root, class, &actor, object);
        let ltx = match open(from, &name, body, u64::MAX, Accept::PlainToo) {
            Ok(Opened::Plain(ltx) | Opened::Sealed { ltx, .. }) => ltx,
            Err(_) => continue,
        };
        let sealed = seal(to, &name, ltx).unwrap();
        store.put(&one.location, sealed.into()).await.unwrap();
    }
}

/// A new secrets key, and its file in `dir`.
#[allow(dead_code)] // the server's tests run no command
pub fn secrets_key(dir: &std::path::Path, name: &str) -> (SecretsKey, std::path::PathBuf) {
    let file = dir.join(name);
    let key = SecretsKey::generate().unwrap();
    key.write_new(&file).unwrap();
    (key, file)
}

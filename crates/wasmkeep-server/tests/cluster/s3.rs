//! Bucket-gated variants use an isolated prefix through a real S3 API.
use super::*;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;

pub(super) async fn run(name: &str, test: impl AsyncFnOnce(Arc<dyn ObjectStore>)) {
    run_at(name, async |store, _, _| test(store).await).await;
}

/// [`run`], with the bucket itself and the prefix of the test's objects in it.
pub(super) async fn run_at(
    name: &str,
    test: impl AsyncFnOnce(Arc<dyn ObjectStore>, object_store::aws::AmazonS3, String),
) {
    let Some(bucket) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let s3 = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .unwrap();
    let prefix = format!(
        "testprep-{name}-{}",
        wasmkeep_cluster::control::new_request_id()
    );
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::prefix::PrefixStore::new(
        s3.clone(),
        prefix.clone(),
    ));
    let result = std::panic::AssertUnwindSafe(test(store.clone(), s3, prefix))
        .catch_unwind()
        .await;
    let left = store.list(None).try_collect::<Vec<_>>().await.unwrap();
    let deletes = left.iter().map(|meta| store.delete(&meta.location));
    let deletes = futures_util::stream::iter(deletes).buffer_unordered(64);
    deletes.try_collect::<()>().await.unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

/// Data keys (ADR 0051, section 2) through a real S3 API: its conditional
/// writes give several commands at once one first key, and one rotation.
#[tokio::test(flavor = "multi_thread")]
async fn s3_data_keys_are_drawn_once_by_commands_at_once() {
    use wasmkeep_server::secrets::SecretsKey;
    use wasmkeep_server::state_keys::{StateKeyError, StateKeys};
    run("state-keys", async |store| {
        let keys = [
            SecretsKey::generate().unwrap(),
            SecretsKey::generate().unwrap(),
        ];
        let app = StateKeys::new(store, "p/q", "acme", "shop");
        let firsts = futures_util::future::join_all((0..6).map(|_| app.first(&keys))).await;
        let firsts: Vec<_> = firsts.into_iter().map(Result::unwrap).collect();
        let first = (firsts[0].number(), firsts[0].id());
        assert!(firsts.iter().all(|k| (k.number(), k.id()) == first));
        let rotations = (0..6).map(|_| app.rotate(&keys, first.0));
        let mut moved = Vec::new();
        for one in futures_util::future::join_all(rotations).await {
            match one {
                Ok(key) => moved.push(key),
                Err(e) => assert!(matches!(e, StateKeyError::Moved(_)), "{e}"),
            }
        }
        assert_eq!(moved.len(), 1, "{moved:?}");
        assert_eq!(app.list().await.unwrap().len(), 2, "one new number");
        for key in &keys {
            let key = std::slice::from_ref(key);
            assert_eq!(app.read(key, first.0).await.unwrap().id(), first.1);
            let (_, current) = app.read_current(key).await.unwrap().unwrap();
            assert_eq!(current.id(), moved[0].id());
        }
    })
    .await;
}

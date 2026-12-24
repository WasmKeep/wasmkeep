#![allow(clippy::unwrap_used, clippy::panic)] // test code

use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::secrets::SecretSet;
use wasmkeep_server::state_keys::Use;

use super::*;
use crate::sealed_app::{seal_app, secrets_key};

type Store = Arc<dyn ObjectStore>;
type Stream<T> = futures_util::stream::BoxStream<'static, object_store::Result<T>>;

/// How reads of the data keys folder are answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Given,
    Denied,
    None,
}

/// A bucket that answers GET and LIST of the data keys folder so, and takes no
/// write: the command must not try one.
#[derive(Debug)]
struct Guarded {
    inner: Store,
    get: Answer,
    list: Answer,
}

impl std::fmt::Display for Guarded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Guarded")
    }
}

fn refused(answer: Answer) -> Option<object_store::Error> {
    match answer {
        Answer::Given => None,
        Answer::Denied => Some(object_store::Error::PermissionDenied {
            path: "state-keys".into(),
            source: "403".into(),
        }),
        Answer::None => Some(object_store::Error::Generic {
            store: "test",
            source: "no answer".into(),
        }),
    }
}

fn no_writes() -> object_store::Error {
    panic!("the command writes nothing")
}

#[async_trait::async_trait]
impl ObjectStore for Guarded {
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(no_writes())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(no_writes())
    }
    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if at.as_ref().contains("state-keys/")
            && let Some(e) = refused(self.get)
        {
            return Err(e);
        }
        self.inner.get_opts(at, options).await
    }
    fn delete_stream(&self, _: Stream<Path>) -> Stream<Path> {
        futures_util::stream::iter([Err(no_writes())]).boxed()
    }
    fn list(&self, under: Option<&Path>) -> Stream<ObjectMeta> {
        if under.is_some_and(|at| at.as_ref().contains("state-keys"))
            && let Some(e) = refused(self.list)
        {
            return futures_util::stream::iter([Err(e)]).boxed();
        }
        self.inner.list(under)
    }
    async fn list_with_delimiter(&self, under: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(under).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(no_writes())
    }
}

/// The checks of `acme/shop` under `prod`, by name.
async fn look(store: &Store, (get, list): (Answer, Answer), files: &[PathBuf]) -> Vec<Check> {
    let store = Guarded {
        inner: Arc::clone(store),
        get,
        list,
    };
    let app = App {
        store: Arc::new(store),
        bucket: "s3://b/".into(),
        prefix: "prod",
        tenant: "acme",
        name: "shop",
        key_files: files,
    };
    app.checks().await
}

const GIVEN: (Answer, Answer) = (Answer::Given, Answer::Given);

fn of<'a>(checks: &'a [Check], name: &str) -> (Status, &'a str) {
    let found = checks.iter().find(|check| check.name == name).unwrap();
    (found.status, &found.value)
}

fn empty() -> Store {
    Arc::new(InMemory::new())
}

/// An app of today: nothing is there, which is an answer, and nothing fails.
#[tokio::test]
async fn an_app_without_data_keys_passes() {
    let store = empty();
    let checks = look(&store, GIVEN, &[]).await;
    assert_eq!(
        of(&checks, "data-keys-rights"),
        (
            Status::Pass,
            "GET and LIST on s3://b/prod/formats/acme/shop/state-keys/"
        )
    );
    assert_eq!(of(&checks, "secrets-key").0, Status::Skipped);
    assert_eq!(of(&checks, "secrets").0, Status::Pass);
    assert_eq!(of(&checks, "data-keys").0, Status::Pass);
    assert_eq!(of(&checks, "nodes").0, Status::Warn, "none is live");
    assert_eq!(of(&checks, "bucket-rules").0, Status::Skipped);
    assert_eq!(exit_code(&checks), 0);
    assert!(summary(&checks).starts_with("nothing is missing"));
    let left: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    assert!(left.is_empty());
}

/// The right that is missing is named, with the folder. Without LIST, S3 denies
/// the read of an absent object too: then GET is only maybe missing.
#[tokio::test]
async fn a_missing_right_is_named_with_its_folder() {
    use Answer::{Denied, Given, None};
    let at = "s3://b/prod/formats/acme/shop/state-keys/";
    for (answers, says) in [
        (
            (Given, Denied),
            format!("the credentials lack LIST (s3:ListBucket) on {at}."),
        ),
        (
            (Denied, Given),
            format!("the credentials lack GET (s3:GetObject) on {at}."),
        ),
        (
            (Denied, Denied),
            format!(
                "the credentials lack LIST (s3:ListBucket) on {at}, and maybe GET (s3:GetObject)"
            ),
        ),
    ] {
        let checks = look(&empty(), answers, &[]).await;
        let (status, value) = of(&checks, "data-keys-rights");
        assert_eq!(status, Status::Fail, "{value}");
        assert!(value.starts_with(&says), "{value}");
        assert_eq!(exit_code(&checks), 1);
        assert!(summary(&checks).contains("missing: data-keys-rights"));
    }
    // No answer is no verdict.
    let checks = look(&empty(), (None, Given), &[]).await;
    assert_eq!(of(&checks, "data-keys-rights").0, Status::Error);
    assert_eq!(exit_code(&checks), 2);
}

/// The key is tried on what is there: the app's secrets, then its data keys.
/// It is known by its id; the key itself is never shown.
#[tokio::test]
async fn the_key_is_tried_and_never_shown() {
    let store = empty();
    let dir = tempfile::tempdir().unwrap();
    let (key, file) = secrets_key(dir.path(), "key");
    let (other, wrong) = secrets_key(dir.path(), "other");
    let secrets = SecretStore::new(Arc::clone(&store), "prod", "acme", "shop");
    secrets.reset(&key, &SecretSet::default()).await.unwrap();

    let checks = look(&store, GIVEN, &[]).await;
    assert_eq!(of(&checks, "secrets").0, Status::Skipped);
    let checks = look(&store, GIVEN, std::slice::from_ref(&file)).await;
    assert!(of(&checks, "secrets-key").1.contains(key.id()));
    assert_eq!(of(&checks, "secrets"), (Status::Pass, "the key opens them"));
    assert_eq!(exit_code(&checks), 0);
    let checks = look(&store, GIVEN, std::slice::from_ref(&wrong)).await;
    let (status, value) = of(&checks, "secrets");
    assert_eq!(status, Status::Fail, "{value}");
    assert!(value.contains(key.id()), "which key it takes: {value}");

    let root = StateRoot::new("prod", "acme", "shop");
    seal_app(&store, &root, &key, Use::Sealed).await;
    let mut seen = Vec::new();
    for (files, status) in [
        (vec![], Status::Skipped),
        (vec![file.clone()], Status::Pass),
        (vec![wrong.clone()], Status::Fail),
        // During a key change: both.
        (vec![wrong, file.clone()], Status::Pass),
    ] {
        let checks = look(&store, GIVEN, &files).await;
        let (found, value) = of(&checks, "data-keys");
        assert_eq!(found, status, "{value}");
        seen.extend(checks.into_iter().map(|check| check.value));
    }
    assert!(seen.iter().any(|value| value.contains(other.id())));
    for file in ["key", "other"] {
        let secret = std::fs::read_to_string(dir.path().join(file)).unwrap();
        let secret = secret.trim();
        assert!(seen.iter().all(|value| !value.contains(secret)));
    }
}

/// A key file is read by the rules of `serve`: one that others can open is
/// refused here as it would be there.
#[cfg(unix)]
#[tokio::test]
async fn a_key_file_that_others_can_open_is_refused() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let (_, file) = secrets_key(dir.path(), "key");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
    let checks = look(&empty(), GIVEN, &[file]).await;
    let (status, value) = of(&checks, "secrets-key");
    assert_eq!(status, Status::Fail);
    assert!(value.contains("readable by"), "{value}");
}

/// A node that holds no key, and one of the version before.
#[tokio::test]
async fn nodes_that_are_not_ready_are_named() {
    let store = empty();
    let now = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap();
    for (id, version, secrets) in [("n1", "0.19.0", "secrets"), ("n2", "0.18.1", "")] {
        let body = format!(
            "wasmkeep-node 3\nlive test\n{now}\n{id}\nhttp://10.0.0.9:8080\n{version}\nacme/shop\n\
             \n\nserving\n{secrets}\ntake\n"
        );
        let at = Path::from(format!("prod/nodes/{id}"));
        store.put(&at, body.into()).await.unwrap();
    }
    let checks = look(&store, GIVEN, &[]).await;
    let (status, value) = of(&checks, "nodes");
    assert_eq!(status, Status::Warn);
    assert!(value.starts_with("n2 run with --no-secrets"), "{value}");
    assert!(value.contains("not ready to be encrypted"), "{value}");
    assert_eq!(exit_code(&checks), 0);
}

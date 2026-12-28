//! Shared CLI backup executor, also exercised by cluster integration tests;
//! and `cluster verify`, for the same reason.
#![forbid(unsafe_code)]

use anyhow::Context;
mod actor_groups;
pub mod app_files;
pub mod backup;
pub mod blob_links;
pub mod changes;
pub mod feed;
pub mod test_kit;
pub mod verify;
pub mod waiting;

/// Parses `TENANT/APP`.
pub fn parse_app(s: &str) -> Result<(String, String), String> {
    let (tenant, app) = s
        .split_once('/')
        .filter(|(t, a)| !t.is_empty() && !a.is_empty() && !a.contains('/'))
        .ok_or_else(|| format!("expected TENANT/APP, got {s:?}"))?;
    Ok((tenant.to_owned(), app.to_owned()))
}

/// Opens a bucket without migration checks, for status and archive commands.
pub fn open_bucket_unchecked(
    url: &str,
) -> anyhow::Result<(std::sync::Arc<dyn object_store::ObjectStore>, String)> {
    let (bucket, prefix) = parse_bucket(url)?;
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()
        .with_context(|| format!("opening bucket {url}"))?;
    let store: std::sync::Arc<dyn object_store::ObjectStore> = std::sync::Arc::new(store);
    Ok((store, prefix.to_owned()))
}

/// Every HTTP attempt of a store, recorded in a [`wasmkeep_server::settle::Settle`]:
/// the store's own retries can hide an attempt without an answer behind a
/// call that succeeds.
#[derive(Debug)]
pub(crate) struct Observed(pub(crate) std::sync::Arc<wasmkeep_server::settle::Settle>);
impl object_store::client::HttpConnector for Observed {
    fn connect(
        &self,
        options: &object_store::ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        let inner = object_store::client::ReqwestConnector::default().connect(options)?;
        Ok(wasmkeep_server::settle::observe(
            inner,
            std::sync::Arc::clone(&self.0),
        ))
    }
}

/// A node's bucket: both its clients, every HTTP attempt of either recorded.
#[derive(Debug)]
pub struct WatchedBucket {
    /// The client that repeats a request.
    pub store: std::sync::Arc<dyn object_store::ObjectStore>,
    /// The one that does not ([`open_bucket_once`]).
    pub once: std::sync::Arc<dyn object_store::ObjectStore>,
    /// The ones for the deletes and large writes of files.
    pub files: wasmkeep_server::blobs::FileRequests,
    /// The key prefix of the URL.
    pub prefix: String,
    /// The record of the attempts.
    pub attempts: std::sync::Arc<wasmkeep_server::settle::Settle>,
}

/// [`open_bucket_unchecked`] and [`open_bucket_once`], every HTTP attempt recorded: what a
/// node writes its apps' state through (ADR 0020, amendment of 2026-12-24).
pub fn open_bucket_watched(url: &str) -> anyhow::Result<WatchedBucket> {
    let (bucket, prefix) = parse_bucket(url)?;
    let attempts = wasmkeep_server::settle::Settle::new();
    let client = || {
        object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_http_connector(Observed(std::sync::Arc::clone(&attempts)))
    };
    let opening = || format!("opening bucket {url}");
    let store = std::sync::Arc::new(client().build().with_context(opening)?);
    let once = once_store_of(client()).with_context(opening)?;
    let files = file_requests_of(client).with_context(opening)?;
    Ok(WatchedBucket {
        store,
        once,
        files,
        prefix: prefix.to_owned(),
        attempts,
    })
}

/// The clients for the deletes and large writes of files, each made of `client`, whose
/// HTTP attempts are watched. A single DELETE takes a condition; the bulk request does not
/// everywhere.
fn file_requests_of(
    client: impl Fn() -> object_store::aws::AmazonS3Builder,
) -> object_store::Result<wasmkeep_server::blobs::FileRequests> {
    let single = || {
        let key = object_store::aws::AmazonS3ConfigKey::DisableBulkDelete;
        client().with_config(key, "true")
    };
    Ok(wasmkeep_server::blobs::FileRequests::new(
        std::sync::Arc::new(single().build()?),
        once_store_of(single())?,
    ))
}

/// [`WatchedBucket::files`] alone, for `cluster diagnose`.
pub fn open_bucket_files(url: &str) -> anyhow::Result<wasmkeep_server::blobs::FileRequests> {
    let (bucket, _) = parse_bucket(url)?;
    let attempts = wasmkeep_server::settle::Settle::new();
    file_requests_of(|| {
        object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_http_connector(Observed(std::sync::Arc::clone(&attempts)))
    })
    .with_context(|| format!("opening bucket {url}"))
}

/// `--secrets-key`, for a command that reads actors' history.
#[derive(Debug, Default, Clone, clap::Args)]
#[command(about = None, long_about = None)]
pub struct SecretsKeyArgs {
    /// The app's secrets key file (`wasmkeep secrets new-key`): needed once
    /// the app's state is encrypted in the bucket (ADR 0051). Given twice
    /// during a key change. Readable by its owner only.
    #[arg(long = "secrets-key", value_name = "FILE")]
    files: Vec<std::path::PathBuf>,
}

impl SecretsKeyArgs {
    /// The keys in the files.
    pub fn load(&self) -> anyhow::Result<Vec<wasmkeep_server::secrets::SecretsKey>> {
        load_secrets_keys(&self.files)
    }
}

/// The keys in `files`.
pub fn load_secrets_keys(
    files: &[std::path::PathBuf],
) -> anyhow::Result<Vec<wasmkeep_server::secrets::SecretsKey>> {
    let load = wasmkeep_server::secrets::SecretsKey::load;
    files.iter().map(|file| Ok(load(file)?)).collect()
}

/// What opens the history of the app of `root`, once it is known that `keys`
/// do: a command calls this before it writes anything, and prints what
/// [`Opener::warning`](wasmkeep_server::history::Opener::warning) says.
pub async fn history_opener(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    root: &wasmkeep_server::StateRoot,
    keys: Vec<wasmkeep_server::secrets::SecretsKey>,
) -> anyhow::Result<wasmkeep_server::history::Opener> {
    use wasmkeep_server::history::{Error, Opener};
    let opener = Opener::new(store, root, keys);
    match opener.look().await {
        Ok(_) => Ok(opener),
        Err(e @ Error::NeedsKey { .. }) => {
            anyhow::bail!("{e}; give that key's file with --secrets-key")
        }
        Err(e) => Err(e.into()),
    }
}

/// Prints the opener's warning, if it has one.
pub async fn print_warning(opener: &wasmkeep_server::history::Opener) {
    if let Some(why) = opener.warning().await {
        eprintln!("Warning: {why}");
    }
}

/// The bucket, by a client that sends no request twice: configured from the AWS_*
/// environment as [`open_bucket_unchecked`]'s, but with no retries.
///
/// For every DELETE of a key that is written again once it is gone. The other client
/// repeats one that was answered 5xx, 429 or 408, or that failed in transit, for
/// minutes, though the first may have taken effect: the repeat then deletes what
/// somebody else wrote there since, and a DELETE takes no condition that could refuse
/// it. Whoever uses this one decides whether to send again, after a look at what is
/// there now:
///
/// - a node, for an ownership record's mark
///   ([`delete_once`](wasmkeep_cluster::store::Store::delete_once));
/// - a collection of `wasmkeep deploy` and `assets collect`
///   (`AppRef::with_collector_store`, #577).
pub fn open_bucket_once(
    url: &str,
) -> anyhow::Result<std::sync::Arc<dyn object_store::ObjectStore>> {
    let (bucket, _) = parse_bucket(url)?;
    once_store_of(object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket))
        .with_context(|| format!("opening bucket {url}"))
}

fn once_store_of(
    builder: object_store::aws::AmazonS3Builder,
) -> object_store::Result<std::sync::Arc<dyn object_store::ObjectStore>> {
    let retry = object_store::RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    Ok(std::sync::Arc::new(builder.with_retry(retry).build()?))
}

/// How long after a delete's release an upload given up on may still land
/// (`ClusterConfig::late_landing`): the request timeout of the bucket
/// client [`open_bucket_unchecked`] builds, as the environment sets it
/// (`AWS_TIMEOUT`), and never less than `default` (#522). A timeout that
/// is disabled or cannot be read keeps `default`, with a warning.
pub fn late_landing(default: std::time::Duration) -> std::time::Duration {
    late_landing_of(&object_store::aws::AmazonS3Builder::from_env(), default)
}

fn late_landing_of(
    builder: &object_store::aws::AmazonS3Builder,
    default: std::time::Duration,
) -> std::time::Duration {
    use object_store::ClientConfigKey;
    use object_store::aws::AmazonS3ConfigKey;
    let configured = builder.get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::Timeout));
    match configured.as_deref().map(humantime::parse_duration) {
        Some(Ok(timeout)) => timeout.max(default),
        Some(Err(_)) | None => {
            tracing::warn!(
                timeout = configured.as_deref().unwrap_or("none"),
                default_secs = default.as_secs(),
                "the bucket client's request timeout is disabled or unreadable: a delete's \
                 second erase keeps its default delay, which assumes a 30 s timeout"
            );
            default
        }
    }
}

/// The cluster bucket and endpoint used for S3 connection checks.
pub fn bucket_identity(url: &str) -> anyhow::Result<(String, String)> {
    use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey as Key};
    let builder = AmazonS3Builder::from_env();
    let get = |key| builder.get_config_value(&key);
    let endpoint = get(Key::S3Endpoint)
        .or_else(|| get(Key::Endpoint))
        .unwrap_or_else(|| {
            let region = get(Key::Region).unwrap_or_else(|| "us-east-1".into());
            format!("https://s3.{region}.amazonaws.com")
        });
    Ok((parse_bucket(url)?.0.to_owned(), endpoint))
}

/// Splits an S3 URL into bucket and prefix.
pub fn parse_bucket(url: &str) -> anyhow::Result<(&str, &str)> {
    let rest = url
        .strip_prefix("s3://")
        .with_context(|| format!("--bucket must look like s3://BUCKET[/PREFIX], got {url:?}"))?;
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    anyhow::ensure!(!bucket.is_empty(), "--bucket has no bucket name: {url:?}");
    Ok((bucket, prefix.trim_matches('/')))
}

/// Stack for every thread of the serving runtime, its blocking pool
/// included (tokio's default is 2 MiB). SQLite runs on those threads, and
/// its own `LIKE` and `GLOB` recurse once per wildcard: a 44 KB pattern
/// overflowed 2 MiB and aborted the process. The host's versions do not
/// recurse; this is the margin for anything of SQLite's that still does.
pub const SERVING_THREAD_STACK: usize = 8 << 20;

/// The multi-threaded runtime `serve` and `dev` run on.
pub fn serving_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(SERVING_THREAD_STACK)
        .build()
}

/// Runs a command with signal cancellation and background runtime shutdown.
pub fn run_async(
    work: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        #[cfg(unix)]
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let interrupt = tokio::signal::ctrl_c();
        let terminate = async {
            #[cfg(unix)]
            term.recv().await;
            #[cfg(not(unix))]
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            signal = interrupt => { signal?; anyhow::bail!("interrupted; scratch copy removed") },
            () = terminate => anyhow::bail!("terminated; scratch copy removed"),
            result = work => result,
        }
    });
    // A cancelled SQL/output worker must not hold up signal-driven exit.
    runtime.shutdown_background();
    result
}

/// Creates a server's data directory for this account alone if it is
/// missing, and warns when an existing one is open to other accounts.
///
/// Refuses a build with another SQLite than it was to have, and warns of one
/// that was to have SQLite as published.
pub fn prepare_data_root(dir: &std::path::Path) -> anyhow::Result<()> {
    if wasmkeep_storage::check_sqlite()? == wasmkeep_storage::Sqlite::AsPublished {
        tracing::warn!(
            "this build has SQLite as published, without WasmKeep's changes: some SQL statements \
             can run past an event's CPU and time limits"
        );
    }
    match wasmkeep_storage::prepare_data_root(dir)
        .with_context(|| format!("preparing the data directory {}", dir.display()))?
    {
        wasmkeep_storage::DataRoot::Loose(mode) => tracing::warn!(
            data_dir = %dir.display(),
            mode = format!("{mode:o}"),
            "the data directory is readable by other accounts; consider chmod 700"
        ),
        wasmkeep_storage::DataRoot::Created | wasmkeep_storage::DataRoot::Private => {}
    }
    Ok(())
}

/// A scratch directory only this account can open (0700 on Unix), for
/// copies of actor data: `tempfile::tempdir` leaves the mode to the umask.
pub fn private_tempdir() -> std::io::Result<tempfile::TempDir> {
    private_builder().tempdir()
}

/// [`private_tempdir`] under `parent`.
pub fn private_tempdir_in(
    parent: impl AsRef<std::path::Path>,
) -> std::io::Result<tempfile::TempDir> {
    private_builder().tempdir_in(parent)
}

/// Creates `dir` and what is missing above it for this account alone (0700 on
/// Unix), whatever the default rights of the directory they are created in. A
/// directory that is there keeps its rights.
pub(crate) fn private_dir_all(dir: &std::path::Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(dir)
}

fn private_builder() -> tempfile::Builder<'static, 'static> {
    #[allow(unused_mut)] // only Unix sets a mode
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder
}

#[cfg(test)]
#[path = "../tests/support/sealed_app.rs"]
mod sealed_app;

#[cfg(test)]
#[path = "../../wasmkeep-server/tests/support/skips.rs"]
mod skips;

#[cfg(test)]
mod late_landing_tests {
    use std::time::Duration;

    use object_store::ClientConfigKey;
    use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};

    use super::late_landing_of;

    const DEFAULT: Duration = Duration::from_secs(30);

    fn with_timeout(value: &str) -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_config(AmazonS3ConfigKey::Client(ClientConfigKey::Timeout), value)
    }

    #[test]
    fn the_clients_default_timeout_gives_the_default() {
        assert_eq!(late_landing_of(&AmazonS3Builder::new(), DEFAULT), DEFAULT);
    }

    #[test]
    fn a_longer_timeout_from_the_environment_lengthens_it() {
        assert_eq!(
            late_landing_of(&with_timeout("2m"), DEFAULT),
            Duration::from_secs(120)
        );
        assert_eq!(
            late_landing_of(&with_timeout("90 seconds"), DEFAULT),
            Duration::from_secs(90)
        );
    }

    #[test]
    fn a_shorter_or_unreadable_timeout_keeps_the_default() {
        assert_eq!(late_landing_of(&with_timeout("5s"), DEFAULT), DEFAULT);
        assert_eq!(late_landing_of(&with_timeout("soon"), DEFAULT), DEFAULT);
        let disabled = AmazonS3Builder::new()
            .with_client_options(object_store::ClientOptions::new().with_timeout_disabled());
        assert_eq!(late_landing_of(&disabled, DEFAULT), DEFAULT);
    }
}

#[cfg(test)]
mod collector_store_tests {
    #![allow(clippy::unwrap_used)] // test code
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use object_store::ObjectStoreExt;
    use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::once_store_of;

    const UNAVAILABLE: &[u8] =
        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const DELETED: &str = "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                           <Deleted><Key>k</Key></Deleted></DeleteResult>";

    /// A bucket endpoint that answers the first delete request (the bulk
    /// `POST ?delete`, or a plain `DELETE`) with 503 and every later one
    /// as done, and counts them.
    async fn first_delete_unavailable() -> (std::net::SocketAddr, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let deletes = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&deletes);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let counted = Arc::clone(&counted);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 8192];
                    let head_end = loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
                    let length: usize = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse().ok())
                        .unwrap_or(0);
                    while buf.len() < head_end + length {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let post = head.starts_with("post ");
                    let out = if !post && !head.starts_with("delete ") {
                        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_vec()
                    } else if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                        UNAVAILABLE.to_vec()
                    } else if post {
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{DELETED}",
                            DELETED.len()
                        )
                        .into_bytes()
                    } else {
                        b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_vec()
                    };
                    let _ = sock.write_all(&out).await;
                });
            }
        });
        (addr, deletes)
    }

    fn builder(addr: std::net::SocketAddr) -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_bucket_name("b")
            .with_region("us-east-1")
            .with_access_key_id("id")
            .with_secret_access_key("secret")
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
    }

    /// #577: object_store's default client resends a delete answered 503,
    /// without the collector reading the app's state again; the
    /// collector's client sends it once and reports the failure, whether
    /// it deletes in bulk (`POST ?delete`, the default) or one by one.
    #[tokio::test]
    async fn the_collectors_client_never_resends_a_delete() {
        let path = object_store::path::Path::from("k");
        // The default client: resent, the failure never seen.
        let (addr, deletes) = first_delete_unavailable().await;
        builder(addr).build().unwrap().delete(&path).await.unwrap();
        assert_eq!(deletes.load(Ordering::SeqCst), 2);
        for bulk in [true, false] {
            let (addr, deletes) = first_delete_unavailable().await;
            let store = once_store_of(
                builder(addr)
                    .with_config(AmazonS3ConfigKey::DisableBulkDelete, (!bulk).to_string()),
            )
            .unwrap();
            let error = store.delete(&path).await.unwrap_err();
            assert!(error.to_string().contains("503"), "{error}");
            // Past the client's first backoff: nothing more is sent.
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            assert_eq!(deletes.load(Ordering::SeqCst), 1, "bulk: {bulk}");
        }
    }
}

/// A directory whose default rights let every account do everything, for the
/// tests of what is private all the same.
#[cfg(all(test, target_os = "linux"))]
mod default_rights {
    #![allow(clippy::unwrap_used, clippy::panic)] // test code
    use rustix::{fs::XattrFlags, io::Errno};

    /// False where the file system knows no default rights.
    pub(crate) fn open_to_all(dir: &std::path::Path) -> bool {
        // The kernel's form (linux/posix_acl_xattr.h): version 2, then a tag,
        // the rights and no id, for the owner, the group and others.
        let mut acl = 2u32.to_le_bytes().to_vec();
        for tag in [0x01u16, 0x04, 0x20] {
            acl.extend(tag.to_le_bytes());
            acl.extend(7u16.to_le_bytes());
            acl.extend(u32::MAX.to_le_bytes());
        }
        let name = "system.posix_acl_default";
        match rustix::fs::setxattr(dir, name, &acl, XattrFlags::empty()) {
            Ok(()) => true,
            Err(Errno::OPNOTSUPP) => false,
            Err(e) => panic!("{name}: {e}"),
        }
    }
}

#[cfg(all(test, unix))]
mod private_tempdir_tests {
    #![allow(clippy::unwrap_used)] // test code
    use std::os::unix::fs::PermissionsExt;

    fn mode(dir: &tempfile::TempDir) -> u32 {
        std::fs::metadata(dir.path()).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn scratch_directories_are_owner_only() {
        let parent = tempfile::tempdir().unwrap();
        assert_eq!(mode(&super::private_tempdir().unwrap()), 0o700);
        assert_eq!(
            mode(&super::private_tempdir_in(parent.path()).unwrap()),
            0o700
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn private_directories_do_not_take_default_rights() {
        let parent = tempfile::tempdir().unwrap();
        let open = super::default_rights::open_to_all(parent.path());
        if !super::skips::need(open, "a file system with default rights") {
            return;
        }
        let mode =
            |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let open = parent.path().join("open");
        std::fs::create_dir(&open).unwrap();
        assert_eq!(mode(&open), 0o777, "the default rights count");
        super::private_dir_all(&open).unwrap();
        assert_eq!(mode(&open), 0o777, "one that is there keeps its rights");
        super::private_dir_all(&open.join("a/b")).unwrap();
        assert_eq!(
            (mode(&open.join("a")), mode(&open.join("a/b"))),
            (0o700, 0o700)
        );
        let scratch = super::private_tempdir_in(&open).unwrap();
        assert_eq!(mode(scratch.path()), 0o700);
    }
}

//! Before any use, even a signature. Only a completed check survives in
//! the pool. Changing the URL or the address rules replaces the pool.

use std::sync::Arc;
use std::time::Duration;

use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, path::Path};
use ring::rand::{SecureRandom as _, SystemRandom};
use tokio::time::Instant;

use super::super::{ConnectPolicy, Failure, policy::ConnectFailure};
use super::{Error, Target, client, sign};

const MARKER: &str = "wasmkeep-cluster";
const FIRST: &str = "WasmKeep cluster bucket v1\n";
const WAIT: Duration = Duration::from_secs(5);

pub(crate) struct ClusterBucket {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) prefix: String,
    pub(crate) identity: Option<(String, String)>,
}

fn unavailable() -> Failure {
    Failure::Unavailable("could not check the bucket".into())
}

fn could_not_open(why: ConnectFailure) -> Failure {
    match why {
        ConnectFailure::OutsideBinding => super::outside_binding(),
        _ => unavailable(),
    }
}

fn refuse() -> Failure {
    Failure::NotAllowed("a cluster bucket cannot be a connection".into())
}

fn same(target: &Target, bucket: &str, endpoint: &str) -> bool {
    if !target.bucket.eq_ignore_ascii_case(bucket) {
        return false;
    }
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return true;
    };
    let Some(host) = url.host_str() else {
        return true;
    };
    let normalize = |host: &str| {
        let host = host
            .trim_matches(['[', ']'])
            .trim_end_matches('.')
            .to_ascii_lowercase();
        host.strip_prefix(&format!("{}.", bucket.to_ascii_lowercase()))
            .unwrap_or(&host)
            .to_owned()
    };
    let (one, other) = (normalize(host), normalize(&target.host));
    let aws = |s: &str| {
        s == "s3.amazonaws.com" || (s.starts_with("s3.") && s.ends_with(".amazonaws.com"))
    };
    one == other || aws(&one) && aws(&other)
}

impl ClusterBucket {
    fn marker(&self) -> String {
        let prefix = self.prefix.trim_matches('/');
        if prefix.is_empty() {
            MARKER.into()
        } else {
            format!("{prefix}/{MARKER}")
        }
    }

    // Never replace a pre-existing object. Re-read after a racing create.
    async fn ensure(&self, key: &str) -> Result<(), Failure> {
        let path = Path::parse(key).map_err(|_| unavailable())?;
        let read = || self.store.get_range(&path, 0..64);
        let bytes = match read().await {
            Ok(bytes) => bytes,
            Err(object_store::Error::NotFound { .. }) => {
                let mut id = [0; 16];
                SystemRandom::new()
                    .fill(&mut id)
                    .map_err(|_| unavailable())?;
                let value = format!("{FIRST}{}\n", sign::hex(&id));
                let options = PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                };
                match self.store.put_opts(&path, value.into(), options).await {
                    Ok(_)
                    | Err(
                        object_store::Error::AlreadyExists { .. }
                        | object_store::Error::Precondition { .. },
                    ) => {}
                    Err(_) => return Err(unavailable()),
                }
                read().await.map_err(|_| unavailable())?
            }
            Err(_) => return Err(unavailable()),
        };
        if !bytes.starts_with(FIRST.as_bytes()) {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn compare(&self, target: &Target, entry: &super::answer::Entry) -> Result<(), Failure> {
        let key = format!("{}{}", target.prefix, entry.key);
        // Cluster keys use the store's canonical spelling. A key it
        // cannot represent must never be shortened into some other key.
        let path = Path::parse(&key).map_err(|_| unavailable())?;
        if path.as_ref() != key {
            return Err(unavailable());
        }
        match self.store.head(&path).await {
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(_) => Err(unavailable()),
            Ok(meta) if meta.size != entry.size => Ok(()),
            Ok(meta) => match (meta.e_tag, &entry.etag) {
                (Some(a), Some(b)) if a.trim_matches('"') == b.trim_matches('"') => Err(refuse()),
                (Some(_), Some(_)) => Ok(()),
                _ => Err(unavailable()),
            },
        }
    }
}

pub(super) async fn verify<F: Future<Output = Result<client::Connection, ConnectFailure>>>(
    policy: &ConnectPolicy,
    target: &Target,
    end: Instant,
    open: impl Fn() -> F,
) -> Result<(), Failure> {
    let cluster = policy.cluster_bucket.as_deref();
    let mut markers = vec![MARKER.to_owned()];
    if let Some(ours) = cluster {
        if let Some((bucket, endpoint)) = &ours.identity
            && same(target, bucket, endpoint)
        {
            return Err(refuse());
        }
        let marker = ours.marker();
        ours.ensure(&marker).await?;
        if marker != MARKER {
            markers.insert(0, marker);
        }
    }

    let _socket = Arc::clone(&policy.sockets)
        .try_acquire_owned()
        .map_err(|_| Failure::Unavailable("node busy".into()))?;
    for key in markers {
        let mut conn = open().await.map_err(could_not_open)?;
        match conn.marker(&key, super::clock(end)).await {
            Ok(bytes) if bytes.starts_with(FIRST.as_bytes()) => return Err(refuse()),
            Ok(_)
            | Err(Error::Bucket {
                status: 403 | 404, ..
            }) => {}
            Err(_) => return Err(unavailable()),
        }
    }
    if let Some(ours) = cluster {
        let _body = super::reserve(policy, super::MAX_LIST)?;
        let mut conn = open().await.map_err(could_not_open)?;
        match conn.list("", None, 1, super::clock(end)).await {
            Ok(page) => {
                if let Some(entry) = page.entries.first() {
                    ours.compare(target, entry).await?;
                }
            }
            Err(Error::Bucket { status: 403, .. }) => {}
            Err(_) => return Err(unavailable()),
        }
    }
    Ok(())
}

pub(crate) async fn checked<T, F: Future<Output = Result<T, Failure>>>(
    checked: &tokio::sync::OnceCell<()>,
    policy: &ConnectPolicy,
    target: &Arc<Target>,
    deadline: Instant,
    slot: impl FnOnce() -> F,
) -> Result<(), Failure> {
    let end = deadline.min(Instant::now() + WAIT);
    tokio::time::timeout_at(
        end,
        checked.get_or_try_init(|| {
            // Keep the first-use check out of every connector call's
            // stack frame. Only its caller needs a pool slot.
            Box::pin(async {
                let _held = slot().await?;
                verify(policy, target, end, || {
                    client::Connection::open(Arc::clone(target), policy, end)
                })
                .await?;
                if Instant::now() >= end || policy.is_revoked() {
                    return Err(unavailable());
                }
                Ok(())
            })
        }),
    )
    .await
    .map_err(|_| unavailable())??;
    if Instant::now() >= deadline || policy.is_revoked() {
        return Err(unavailable());
    }
    Ok(())
}

/// Check an S3 connection before storing it. A private endpoint may
/// be reachable only from the serving nodes. They check independently.
///
/// # Errors
/// A cluster bucket or an inconclusive check on a reachable endpoint.
pub async fn check_bucket(
    binding: &str,
    url: &str,
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    identity: (String, String),
) -> Result<bool, crate::secrets::SecretsError> {
    let target = Arc::new(Target::parse(binding, url)?);
    let error = |reason: &str| {
        crate::secrets::SecretsError::BadConnection(format!("connection {binding}: {reason}"))
    };
    if same(&target, &identity.0, &identity.1) {
        return Err(error("a cluster bucket cannot be a connection"));
    }
    let mut policy = ConnectPolicy::default();
    let deadline = Instant::now() + WAIT;
    if !matches!(
        policy
            .admission(&target.host, target.port, target.plain, deadline)
            .await,
        super::super::policy::Admission::Admitted
    ) {
        return Ok(false);
    }
    policy.cluster_bucket = Some(Arc::new(ClusterBucket {
        store,
        prefix: prefix.to_owned(),
        identity: Some(identity),
    }));
    checked(
        &tokio::sync::OnceCell::new(),
        &policy,
        &target,
        deadline,
        || std::future::ready(Ok(())),
    )
    .await
    .map_err(|e| match e {
        Failure::NotAllowed(why) => error(&why),
        _ => error("could not check the bucket"),
    })?;
    Ok(true)
}

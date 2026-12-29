//! Shared bucket context for app operator commands.
use nodes::Asked;
use std::sync::Arc;
use wasmkeep_cluster::{control, object_store::ObjectStoreBucket, state_root::StateRoot};
use wasmkeep_server::apps::AppRef;
pub(crate) mod nodes;

/// The app, in its bucket.
pub(crate) struct App {
    /// `TENANT/APP`.
    pub(crate) named: String,
    /// The bucket, as it was given.
    pub(crate) url: String,
    pub(crate) store: Arc<dyn object_store::ObjectStore>,
    pub(crate) keys: ObjectStoreBucket,
    pub(crate) root: StateRoot,
    pub(crate) app_ref: AppRef,
    pub(crate) opener: Arc<wasmkeep_server::history::Opener>,
    pub(crate) asker: wasmkeep_server::asks::Asker,
    /// What its nodes' heartbeats are held against.
    pub(crate) clock: crate::status::BucketClock,
}
impl App {
    pub(crate) async fn open(
        (tenant, app): &(String, String),
        bucket: &str,
        secrets: &wasmkeep_cli::SecretsKeyArgs,
    ) -> anyhow::Result<Self> {
        let (store, prefix) = wasmkeep_cli::open_bucket_unchecked(bucket)?;
        crate::answers_async(bucket, &store, &prefix).await?;
        crate::refuse_deleted_async(&store, &prefix, tenant, app).await?;
        // It writes what a node of the app reads: as every command that writes, not below
        // the app's upgrade floor.
        let readers =
            wasmkeep_server::apps::Readers::read(Arc::clone(&store), &prefix, tenant, app);
        let readers = readers.await?;
        wasmkeep_cluster::upgrade::this_minor()
            .and_then(|this| readers.writer(this))
            .map_err(|why| anyhow::anyhow!("{tenant}/{app}: {why}. Nothing was asked"))?;
        let root = StateRoot::new(&prefix, tenant, app);
        let keys = ObjectStoreBucket::new(Arc::clone(&store), prefix.clone());
        let clock = crate::status::BucketClock::read(&keys).await?;
        let secrets = secrets.load()?;
        let asker = wasmkeep_server::asks::Asker::new(&store, &root, secrets.clone());
        let opener = wasmkeep_cli::history_opener(&store, &root, secrets).await?;
        Ok(Self {
            named: format!("{tenant}/{app}"),
            url: bucket.to_owned(),
            keys,
            clock,
            app_ref: AppRef::new(Arc::clone(&store), &prefix, tenant, app),
            store,
            root,
            opener: Arc::new(opener),
            asker,
        })
    }
    pub(crate) fn asked(&self) -> Asked<'_> {
        Asked {
            keys: &self.keys,
            root: &self.root,
            run: control::new_request_id(),
            app: &self.named,
            bucket: &self.url,
            asker: &self.asker,
        }
    }
}

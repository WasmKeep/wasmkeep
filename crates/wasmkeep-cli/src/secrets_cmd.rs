//! `wasmkeep secrets` ([ADR 0016](../../../docs/adr/0016-secrets-in-the-bucket.md)):
//! an app's secrets, sealed in the bucket. Values come from stdin or a
//! file, never from the command line, and are never printed.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::{Args, Subcommand};
use wasmkeep_cli::changes::{Change, Operation, Recording};
use wasmkeep_server::https::bucket::{self as certificates, CertificateStore, SealedAgain};
use wasmkeep_server::operator::{Recorder, Step, Target};
use wasmkeep_server::secret_store::{self, SecretStore};
use wasmkeep_server::secrets::{SecretSet, SecretsKey};
use wasmkeep_server::state_keys::{self, Kept, StateKeyError, StateKeys};

#[derive(Debug, Subcommand)]
pub(crate) enum SecretsCommand {
    /// Write a new secrets key to FILE (64 hex characters, mode 0600; an
    /// existing file is refused). Give it to every node (`serve
    /// --secrets-key`) and keep it with the bucket credentials, not in the
    /// bucket.
    NewKey {
        /// The file to create.
        #[arg(long)]
        out: PathBuf,
    },
    /// Set a secret (value from stdin, one trailing newline removed), or
    /// several from `--file`, as one change.
    Set(SetArgs),
    /// Remove secrets from a class or the front.
    Unset(UnsetArgs),
    /// List classes (and the front's scope, `_front`) and names (never
    /// values) and the current seq.
    List(AppArgs),
    /// Re-seal an app's secrets under a new key, and the certificates that its
    /// nodes ordered, and wrap its data keys (ADR 0051) under it too (`--all`:
    /// every app under the prefix). Nodes need
    /// the new key first (`--secrets-key` twice). `--finish`, run with this
    /// same version of wasmkeep, then deletes what the old key sealed.
    RotateKey(RotateArgs),
    /// Write a whole set from a file without opening the current one:
    /// recovery after losing the key. Nodes need the new key to open it.
    Reset(ResetArgs),
}

#[derive(Debug, Args)]
pub(crate) struct AppArgs {
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,
    /// The app, as TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    app: (String, String),
    /// The secrets key file. Given twice during a key change: either key
    /// opens, the first one seals.
    #[arg(long = "key", required = true)]
    keys: Vec<PathBuf>,
}

#[derive(Debug, Args)]
pub(crate) struct MutationArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    #[command(flatten)]
    common: AppArgs,
    /// Change the secrets even while a live node of the app does not read
    /// them from the bucket (it would serve them as unset).
    #[arg(long)]
    force: bool,
    /// With two keys, the first seals: say every node already has it when
    /// it is not the key the current set is sealed with (a node without it
    /// answers 503 for the app).
    #[arg(long)]
    nodes_have_new_key: bool,
}

#[derive(Debug, Args)]
pub(crate) struct SetArgs {
    #[command(flatten)]
    app: MutationArgs,
    /// The class, with NAME (value from stdin).
    #[arg(long, requires = "name", conflicts_with_all = ["file", "front"])]
    class: Option<String>,
    /// The front's secret NAME (ADR 0023), read with `env.get` by the
    /// app's front (value from stdin).
    #[arg(long, requires = "name", conflicts_with = "file")]
    front: bool,
    /// The URL of the app's connection NAME (ADR 0032), from stdin: the
    /// whole `postgres://` URL, read by the node alone, never by `env.get`.
    /// Refused until the app's upgrade is finalized at the version that
    /// introduced connections and every live node announces `connect`.
    #[arg(
        long,
        value_name = "NAME",
        conflicts_with_all = ["file", "front", "class", "name"]
    )]
    connection: Option<String>,
    /// The secret's name (its value is read from stdin).
    name: Option<String>,
    /// Several secrets at once, in the sealed format
    /// (`<class> <name> <length>\n<value>\n` per secret; `_front` as the
    /// class for the front's, `_connection` for a connection's URL). A
    /// file others can open is read, with a warning.
    #[arg(long)]
    file: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub(crate) struct UnsetArgs {
    #[command(flatten)]
    app: MutationArgs,
    /// The class.
    #[arg(
        long,
        required_unless_present_any = ["front", "connection"],
        conflicts_with_all = ["front", "connection"]
    )]
    class: Option<String>,
    /// Remove the front's secrets (ADR 0023) instead of a class's.
    #[arg(long, conflicts_with = "connection")]
    front: bool,
    /// Remove connections' URLs (ADR 0032): the names are bindings.
    #[arg(long)]
    connection: bool,
    /// The names to remove.
    #[arg(required = true)]
    names: Vec<String>,
}

#[derive(Debug, Args)]
pub(crate) struct RotateArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// The app, as TENANT/APP (or `--all`).
    #[arg(long, value_parser = crate::parse_app, required_unless_present = "all", conflicts_with = "all")]
    app: Option<(String, String)>,
    /// Every app under the prefix that has secrets, data keys or certificates,
    /// deleted apps that still have data keys included.
    #[arg(long)]
    all: bool,
    /// The key the secrets are sealed with now. Optional with `--finish`: the
    /// old key, to wrap a data key under the new one too if a command drew it
    /// under the old one alone while this runs. Without it, that is an error
    /// that names the data key.
    #[arg(long, required_unless_present = "finish")]
    key: Option<PathBuf>,
    /// The key to seal them with (with `--finish`: the key to keep).
    #[arg(long)]
    new_key: PathBuf,
    /// Every node of the app already has the new key (`serve
    /// --secrets-key`, given twice during the change). Required: a node
    /// without it cannot open what this writes, and answers 503 for the app
    /// until it gets the key.
    #[arg(long)]
    nodes_have_new_key: bool,
    /// The last step, once the old key is removed from every node: delete
    /// every sealed object another key sealed, so the old key opens nothing
    /// left in the bucket. Refused for an app whose current set, or one of
    /// whose data keys, does not open with `--new-key`, or with a certificate
    /// that neither this nor `--key` opens. Run it with the version
    /// of wasmkeep that ran the step before: an older one does not look at data
    /// keys, and can say that the old key is not needed when it is.
    #[arg(long)]
    finish: bool,
}

#[derive(Debug, Args)]
pub(crate) struct ResetArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX].
    #[arg(long)]
    bucket: String,
    /// The app, as TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    app: (String, String),
    /// The key to seal with.
    #[arg(long)]
    new_key: PathBuf,
    /// The whole set, in the sealed format.
    #[arg(long)]
    from: PathBuf,
    /// Reset even while a live node of the app does not read secrets.
    #[arg(long)]
    force: bool,
    /// Every node of the app already has the new key (`serve
    /// --secrets-key`, given twice during the change). Required: a node
    /// without it cannot open what this writes, and answers 503 for the app
    /// until it gets the key.
    #[arg(long)]
    nodes_have_new_key: bool,
}

/// Refuses a key change until the operator says every node has the new key
/// (no heartbeat says which keys a node holds, so it cannot be checked).
fn nodes_have_new_key(said: bool, what: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        said,
        "{what} seals the secrets with the new key: a node without that key cannot open \
         them and answers 503 for the app until it gets it. Give every node the new key \
         first (a second --secrets-key, one node restarted at a time), then pass \
         --nodes-have-new-key"
    );
    Ok(())
}

/// With more than one key, the first seals what `set` and `unset` write:
/// refused without `--nodes-have-new-key` when that key cannot open the
/// current set alone (a new key, which nodes may not have yet).
async fn first_key_is_current(
    store: &SecretStore,
    keys: &[SecretsKey],
    said: bool,
) -> anyhow::Result<()> {
    if keys.len() < 2 || said {
        return Ok(());
    }
    match store.read_current(&keys[..1]).await {
        Ok(_) => Ok(()),
        Err(secret_store::SecretStoreError::Sealed(
            _,
            wasmkeep_server::secrets::SecretsError::UnknownKey(_),
        )) => nodes_have_new_key(false, "the first --key"),
        Err(e) => Err(e.into()),
    }
}

fn load_keys(paths: &[PathBuf]) -> anyhow::Result<Vec<SecretsKey>> {
    paths
        .iter()
        .map(|p| SecretsKey::load(p).map_err(anyhow::Error::from))
        .collect()
}

fn runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}

fn store_for(bucket: &str, tenant: &str, app: &str) -> anyhow::Result<SecretStore> {
    let (store, prefix) = crate::open_bucket(bucket)?;
    // A deleted app's secrets went with it (ADR 0028): none is written.
    crate::refuse_deleted(&store, &prefix, tenant, app)?;
    Ok(SecretStore::new(store, &prefix, tenant, app))
}

/// After a write: the app deleted meanwhile (ADR 0028) leaves what was
/// written in the bucket until `app delete` runs again; say so.
async fn deleted_meanwhile(
    bucket: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> anyhow::Result<()> {
    crate::refuse_deleted_async(bucket, prefix, tenant, app)
        .await
        .map_err(|e| {
            anyhow::anyhow!(
                "{e} (it was deleted while this wrote: run `wasmkeep app delete --app \
             {tenant}/{app}` again to remove what was written)"
            )
        })
}

// The secret store starts the record when it knows the conditional
// write's real sequence. Keep it open through the final check.
fn mutate<T>(
    url: &str,
    (tenant, app): (&str, &str),
    operation: Operation,
    recording: Recording<'_>,
    write: impl AsyncFnOnce(&SecretStore, &Change) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let (bucket, prefix) = crate::open_bucket(url)?;
    let change = recording.change(&bucket, &prefix, Some((tenant, app)), operation);
    // A move of `secrets/current` without an answer is read back, never
    // sent again by the client.
    let store = SecretStore::new(Arc::clone(&bucket), &prefix, tenant, app)
        .sending_once(wasmkeep_cli::open_bucket_once(url)?)
        .for_operator(change.clone());
    runtime()?.block_on(async {
        crate::refuse_deleted_async(&bucket, &prefix, tenant, app).await?;
        let result = async {
            let value = write(&store, &change).await?;
            tidy(&store).await;
            change.step(Step::Switched("delete-check"));
            deleted_meanwhile(&bucket, &prefix, tenant, app).await?;
            Ok(value)
        }
        .await;
        change.finish(&result).await;
        result
    })
}

fn nodes_without_secrets(bucket: &str, tenant: &str, app: &str) -> anyhow::Result<Vec<String>> {
    Ok(readers(bucket, tenant, app)?
        .live()
        .filter(|n| !n.reads_secrets)
        .map(|n| n.id.clone())
        .collect())
}

/// The app's upgrade floor and live nodes, through the helper every
/// writer asks (ADR 0043, section 2).
fn readers(
    bucket: &str,
    tenant: &str,
    app: &str,
) -> anyhow::Result<wasmkeep_server::apps::Readers> {
    let (store, prefix) = crate::open_bucket(bucket)?;
    Ok(runtime()?.block_on(wasmkeep_server::apps::Readers::read(
        store, &prefix, tenant, app,
    ))?)
}

/// Refuses a write to the app's secrets by a `wasmkeep` older than the
/// app's upgrade floor, or beside a live node outside this version's
/// range (ADR 0043, sections 3 and 5).
fn check_writer(bucket: &str, tenant: &str, app: &str) -> anyhow::Result<()> {
    let readers = readers(bucket, tenant, app)?;
    wasmkeep_cluster::upgrade::this_minor()
        .and_then(|this| readers.settings_writer(this))
        .map_err(|why| anyhow::anyhow!("{tenant}/{app}: {why}; nothing written"))
}

/// Refuses a change while a node of the app would not see it, unless
/// `--force`.
fn check_nodes(args: &MutationArgs) -> anyhow::Result<()> {
    let (tenant, app) = &args.common.app;
    check_writer(&args.common.bucket, tenant, app)?;
    if args.force {
        return Ok(());
    }
    let older = nodes_without_secrets(&args.common.bucket, tenant, app)?;
    anyhow::ensure!(
        older.is_empty(),
        "live nodes of {tenant}/{app} do not read secrets from the bucket ({}): they would \
         serve them as unset. Upgrade them first, or pass --force",
        older.join(", ")
    );
    Ok(())
}

/// A value from stdin, less exactly one trailing `\n` or `\r\n`.
pub(crate) fn value_from(input: impl std::io::Read) -> anyhow::Result<String> {
    let bytes = read_input(input).map_err(|e| anyhow::anyhow!("the value: {e}"))?;
    let mut value =
        String::from_utf8(bytes).map_err(|_| anyhow::anyhow!("the value is not UTF-8"))?;
    if value.ends_with("\r\n") {
        value.truncate(value.len() - 2);
    } else if value.ends_with('\n') {
        value.truncate(value.len() - 1);
    }
    Ok(value)
}

/// Read one byte past the limit to distinguish an exact fit from overflow,
/// even for a pipe or a file that grows while it is read.
fn read_input(input: impl std::io::Read) -> anyhow::Result<Vec<u8>> {
    use std::io::Read as _;
    let limit = wasmkeep_server::secrets::MAX_PLAINTEXT;
    let mut bytes = Vec::new();
    input.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() <= limit, "input is too large");
    Ok(bytes)
}

fn warn(warning: &str) {
    eprintln!("WARNING: {warning}");
}

/// The secrets in the file at `path`. One others can open is read all the
/// same, and `warn` is told.
fn read_set(path: &Path, warn: impl FnOnce(&str)) -> anyhow::Result<SecretSet> {
    let file = std::fs::File::open(path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    if let Some(warning) =
        wasmkeep_server::env::check_secrets_file(&file, path).map_err(anyhow::Error::msg)?
    {
        warn(&warning);
    }
    let read = || -> anyhow::Result<SecretSet> { Ok(SecretSet::decode(&read_input(file)?)?) };
    read().map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))
}

/// After a change: delete what no node needs, best effort.
async fn tidy(store: &SecretStore) {
    if let Err(e) = store.delete_old(secret_store::RETENTION).await {
        eprintln!("warning: could not delete old sealed objects: {e}");
    }
}

/// An app that a change of secrets key visits, and what it has under one.
#[derive(Debug, PartialEq, Eq)]
struct Visited {
    tenant: String,
    app: String,
    secrets: bool,
    /// Data keys (ADR 0051), wrapped under the secrets key.
    data_keys: bool,
}

/// `app` alone, or every app under the prefix that has secrets, data keys or
/// certificates (of one with neither of the first two only these are left). A
/// sealed app may have no secrets, and one that was deleted may still have data
/// keys: passed over, it would lose its state, or its backups, with the old key.
async fn visited(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    app: Option<&(String, String)>,
) -> anyhow::Result<Vec<Visited>> {
    if let Some((tenant, app)) = app {
        let secrets = SecretStore::new(Arc::clone(store), prefix, tenant, app);
        let keys = StateKeys::new(Arc::clone(store), prefix, tenant, app);
        return Ok(vec![Visited {
            tenant: tenant.clone(),
            app: app.clone(),
            // One that cannot be read is there: reported by what reads it next.
            secrets: !matches!(secrets.current().await, Ok(None)),
            data_keys: keys.any().await?,
        }]);
    }
    let mut found = std::collections::BTreeMap::<_, (bool, bool)>::new();
    for app in secret_store::apps_with_secrets(store, prefix).await? {
        found.entry(app).or_default().0 = true;
    }
    for app in state_keys::apps_with_data_keys(store, prefix).await? {
        found.entry(app).or_default().1 = true;
    }
    let known = |tenant: &str, app: &str| found.contains_key(&(tenant.into(), app.into()));
    for app in certificates::other_apps_with_certificates(store, prefix, known).await? {
        found.insert(app, (false, false));
    }
    let visited = |((tenant, app), (secrets, data_keys))| Visited {
        tenant,
        app,
        secrets,
        data_keys,
    };
    Ok(found.into_iter().map(visited).collect())
}

/// Wraps every data key of the app under `new` too, each opened with `keys`.
/// What is not wrapped is named, and is an error.
async fn wrap_data_keys(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    (tenant, app): (&str, &str),
    keys: &[SecretsKey],
    new: &SecretsKey,
) -> anyhow::Result<()> {
    let done = StateKeys::new(Arc::clone(store), prefix, tenant, app)
        .wrap_again(keys, new)
        .await?;
    let mut failed = 0;
    for (number, why) in &done.lacking {
        if matches!(why, StateKeyError::Unwrapped(_)) {
            eprintln!(
                "warning: {tenant}/{app}: {why}{}. --finish says whether it still matters",
                what_to_do((tenant, app), why, new)
            );
            continue;
        }
        failed += 1;
        eprintln!(
            "error: {tenant}/{app}: data key {number} is NOT wrapped under key {}: {why}{}",
            new.id(),
            what_to_do((tenant, app), why, new)
        );
    }
    if StateKeys::new(Arc::clone(store), prefix, tenant, app)
        .is_retired(new)
        .await?
    {
        let why = StateKeyError::Retired(new.id().to_owned());
        eprintln!(
            "warning: {tenant}/{app}: --finish will refuse: {why}{}",
            what_to_do((tenant, app), &why, new)
        );
    }
    println!(
        "{tenant}/{app}: {} data key(s) wrapped under key {} ({} already were).",
        done.wrapped.len() + done.already.len(),
        new.id(),
        done.already.len()
    );
    anyhow::ensure!(
        failed == 0,
        "{failed} data key(s) are not wrapped under key {}: keep the old key, which may be all \
         that opens the app's state",
        new.id()
    );
    Ok(())
}

/// Seals what the app's certificates have sealed again with `new`, each opened with `keys`,
/// and says so if there is any. `change` begins before the first write. What no key opens
/// is in what this returns.
async fn certificates_again(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    (tenant, app): (&str, &str),
    keys: &[SecretsKey],
    new: &SecretsKey,
    change: Option<&Change>,
) -> anyhow::Result<Option<SealedAgain>> {
    let certificates = CertificateStore::new(Arc::clone(store), prefix, tenant, app, keys.to_vec());
    if certificates.sealed().await?.is_empty() {
        return Ok(None);
    }
    if let Some(change) = change {
        change.begin().await?;
    }
    let done = certificates.seal_again(new).await?;
    println!(
        "{tenant}/{app}: {} object(s) of its certificates sealed with key {} ({} already were).",
        done.again + done.already,
        new.id(),
        done.already
    );
    Ok(Some(done))
}

/// What to do about a data key that is not under `key`, where it is not plain:
/// no command writes over a damaged copy, nor takes a reserved number again.
fn what_to_do((tenant, app): (&str, &str), why: &StateKeyError, key: &SecretsKey) -> String {
    // The way back from a key that was given up.
    let take_back = |id: &str| {
        format!(
            "once no other --finish runs, none paused or stuck either (end such a process first), \
             and `wasmkeep state status` with that key alone shows that every data key opens under \
             it, delete this one object by hand, formats/{tenant}/{app}/state-keys-retired/{id} \
             (under the bucket's prefix), and run this again"
        )
    };
    match why {
        StateKeyError::Corrupt(name) | StateKeyError::Tampered(name)
            if name.ends_with(key.id()) =>
        {
            format!(
                ". No command writes over a damaged copy. If `wasmkeep state status` with the old \
                 key shows that its copy opens, delete this one object by hand, \
                 formats/{tenant}/{app}/state-keys/{name} (under the bucket's prefix), and run \
                 rotate-key again; else bring it back from a version the bucket kept"
            )
        }
        StateKeyError::Unwrapped(_) => ". A `wasmkeep state` command may be about to wrap it: let \
             it end. If none runs, it died: 15 minutes after it began the number no longer counts, \
             if state-keys/current is right and no object of the history is sealed under it \
             (`wasmkeep state status --history` tells)"
            .into(),
        StateKeyError::Retired(id) => format!(
            ". KEEP BOTH KEY FILES: another run keeps the other key, or did. Usually {id} is then \
             the key to give up, and --new-key names the wrong file. To keep {id} after all: {}",
            take_back(id)
        ),
        StateKeyError::Stopped { given_up, .. } => {
            let back: Vec<_> = given_up
                .iter()
                .map(|id| format!("{id}: {}", take_back(id)))
                .collect();
            format!(
                ". KEEP BOTH KEY FILES. Every data key opens with key {}: put right what stopped \
                 this, and run it again with the same --new-key. Until it has ended, --finish \
                 refuses to keep the other key. To keep that one after all, {}",
                key.id(),
                back.join("; ")
            )
        }
        _ => String::new(),
    }
}

/// The keys of a `--finish`.
#[derive(Clone, Copy)]
struct Finish<'a> {
    recording: Recording<'a>,
    keep: &'a SecretsKey,
    /// Its file, to name.
    file: &'a Path,
    /// The one that goes, if it was given.
    old: &'a [SecretsKey],
}

/// `rotate-key --finish`: retires every key but `keys.keep` in `app`, or in
/// every app with secrets or data keys. An app refused or with objects left
/// does not stop the others; the run fails at the end.
///
/// Ages are told by the bucket's clock, never by this machine's. `ahead_ms`
/// is added to it: 0 outside tests.
async fn finish(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    app: Option<(String, String)>,
    keys: Finish<'_>,
    ahead_ms: u64,
) -> anyhow::Result<()> {
    let mut apps = visited(store, prefix, app.as_ref()).await?;
    let scope = app.as_ref().map(|(t, a)| (t.as_str(), a.as_str()));
    let change = keys
        .recording
        .change(store, prefix, scope, Operation::FinishRotation);
    if scope.is_none() {
        change.begin_with_details(None, Some(apps.len())).await?;
    }
    let mut unfinished = std::collections::BTreeSet::new();
    let mut failed = |one: &Visited, e: anyhow::Error| {
        eprintln!("error: {}/{}: {e:#}", one.tenant, one.app);
        unfinished.insert((one.tenant.clone(), one.app.clone()));
    };
    let begun = scope.map(|_| change.as_ref());
    for one in &apps {
        if let Err(e) = finish_one(store, prefix, one, keys, ahead_ms, begun).await {
            failed(one, e);
        }
    }
    // A node that still seals with the old key may have ordered a certificate meanwhile, for
    // any app: looked at again when all else is done, as each app's data keys are.
    let again = visited(store, prefix, app.as_ref()).await;
    let looked = again.as_ref().map(|_| ()).map_err(|e| {
        anyhow::anyhow!(
            "which apps have certificates was not read again at the end: {e:#}. Keep every key \
             file, the old one too, and run this again"
        )
    });
    for one in again.unwrap_or_default() {
        let known = |of: &Visited| (&of.tenant, &of.app) == (&one.tenant, &one.app);
        let done = if apps.iter().any(known) {
            certificates_kept(store, prefix, &one, keys).await.map(drop)
        } else {
            finish_one(store, prefix, &one, keys, ahead_ms, begun).await
        };
        if let Err(e) = done {
            failed(&one, e);
        }
        if !apps.iter().any(known) {
            apps.push(one);
        }
    }
    let result = looked.and_then(|()| {
        anyhow::ensure!(
            unfinished.is_empty(),
            "{} of {} app(s) did not finish; see above. Keep every key file, the old one too",
            unfinished.len(),
            apps.len()
        );
        Ok(())
    });
    change.finish(&result).await;
    result?;
    let others = apps.iter().any(|one| !one.secrets && !one.data_keys);
    match app {
        Some((tenant, app)) => println!(
            "Only {tenant}/{app} was looked at. Before you destroy the old key, run --finish \
             --all: another app may still need it."
        ),
        None => println!(
            "{} app(s) were looked at, all that have secrets{} data keys{} under this prefix.",
            apps.len(),
            if others { "," } else { " or" },
            if others { " or certificates" } else { "" },
        ),
    }
    if apps.iter().any(|one| one.data_keys) {
        println!(
            "BACK UP {} NOW, away from the nodes and from the bucket: secrets key {} alone opens \
             the state of every encrypted app that was looked at. Without it that state is lost.",
            keys.file.display(),
            keys.keep.id()
        );
    }
    println!(
        "Backups made before this change still open with the old key only: keep it as long as you \
         keep them."
    );
    Ok(())
}

/// Check the upgrade floor and the copies before accepting any work.
async fn finish_one(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    one: &Visited,
    finish: Finish<'_>,
    ahead_ms: u64,
    change: Option<&Change>,
) -> anyhow::Result<()> {
    let Finish { keep: key, old, .. } = finish;
    let (tenant, app) = (&one.tenant, &one.app);
    // As every other writer: a `wasmkeep` older than the app may not know all
    // that is under the old key.
    let readers =
        wasmkeep_server::apps::Readers::read(Arc::clone(store), prefix, tenant, app).await?;
    wasmkeep_cluster::upgrade::this_minor()
        .and_then(|this| readers.settings_writer(this))
        .map_err(|why| anyhow::anyhow!("{why}; nothing deleted"))?;
    let keys = StateKeys::new(Arc::clone(store), prefix, tenant, app);
    if one.data_keys {
        // Before anything of the app is deleted, its secrets included.
        let kept = keys.kept_under(key, old).await;
        all_kept(
            (tenant, app),
            &kept.map_err(|e| told((tenant, app), &e, key))?,
            key,
        )?;
    }
    if let Some(change) = change {
        change.begin().await?;
    }
    retire(store, prefix, one, finish, ahead_ms, keys).await
}

/// Seals what `one`'s certificates have sealed with the key that stays, if that opens it or
/// the old one that was given; else it says to keep the old key. Whether there is any.
async fn certificates_kept(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    one: &Visited,
    Finish { keep: key, old, .. }: Finish<'_>,
) -> anyhow::Result<bool> {
    let opens = [old, std::slice::from_ref(key)].concat();
    let at = (one.tenant.as_str(), one.app.as_str());
    let Some(done) = certificates_again(store, prefix, at, &opens, key, None).await? else {
        return Ok(false);
    };
    let left: Vec<_> = done.left.iter().map(ToString::to_string).collect();
    anyhow::ensure!(
        left.is_empty(),
        "KEEP THE OLD KEY: {} object(s) of the app's certificates do not open with key {}: {}. \
         Pass the old key too, with --key, and run this again. If that is lost, `wasmkeep \
         certificate retry --new-account` with the new key, for each hostname, has the nodes \
         order others",
        left.len(),
        key.id(),
        left.join("; ")
    );
    Ok(true)
}

async fn retire(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    one: &Visited,
    finish: Finish<'_>,
    ahead_ms: u64,
    keys: StateKeys,
) -> anyhow::Result<()> {
    let Finish {
        keep: key,
        file,
        old,
        ..
    } = finish;
    let (tenant, app) = (&one.tenant, &one.app);
    // Before anything is deleted: a node that still sealed with the old key may have
    // written since the step before.
    let certificates = certificates_kept(store, prefix, one, finish).await?;
    let mut finished = true;
    if one.secrets || !(one.data_keys || certificates) {
        let secrets = SecretStore::new(Arc::clone(store), prefix, tenant, app);
        let now_ms = secrets.bucket_now().await?.saturating_add(ahead_ms);
        let retired = secrets
            .retire_other_keys(
                key,
                now_ms,
                secret_store::RETENTION,
                secret_store::STALE_AFTER,
            )
            .await
            .map_err(|e| match e {
                secret_store::SecretStoreError::Sealed(..) => anyhow::anyhow!(
                    "{e}. --finish deletes nothing unless the current set opens with --new-key: \
                     run rotate-key without --finish first."
                ),
                e => e.into(),
            })?;
        println!(
            "{tenant}/{app}: deleted {} object(s) sealed with another key.",
            retired.deleted
        );
        if retired.left == 0 {
            println!(
                "{tenant}/{app}: only key {} opens the secrets that are left.",
                key.id()
            );
        } else {
            eprintln!(
                "warning: {tenant}/{app}: left {} object(s): sealed with another key and \
                 still possibly in use (the one before a set made current less than {} s \
                 ago, or one above it written less than {} min ago by a secrets command \
                 that may still be running), unreadable, or too large. Run --finish again \
                 later.",
                retired.left,
                secret_store::STALE_AFTER.as_secs(),
                secret_store::RETENTION.as_secs() / 60,
            );
            finished = false;
        }
    }
    if one.data_keys {
        let retired = keys.retire_other_keys(key, old).await;
        let retired = retired.map_err(|e| told((tenant, app), &e, key))?;
        for number in &retired.wrapped {
            println!(
                "{tenant}/{app}: data key {number} was drawn under another key meanwhile: wrapped \
                 under key {} too.",
                key.id()
            );
        }
        println!(
            "{tenant}/{app}: deleted {} wrapped data key(s) under another key.",
            retired.deleted
        );
        all_kept((tenant, app), &retired.kept, key)?;
        println!(
            "{tenant}/{app}: each of its {} data key(s) opens with key {}, and with no other. Keep \
             {}.",
            retired.kept.open.len(),
            key.id(),
            file.display()
        );
    } else if keys.any().await? {
        anyhow::bail!(
            "a data key was drawn while this ran: KEEP THE OLD KEY, which may be all that opens \
             it. Run rotate-key without --finish again"
        );
    }
    anyhow::ensure!(finished, "rotation incomplete");
    Ok(())
}

/// `e`, with what an operator can do about it.
fn told(at: (&str, &str), e: &StateKeyError, key: &SecretsKey) -> anyhow::Error {
    anyhow::anyhow!("{e}{}", what_to_do(at, e, key))
}

/// Refuses while a data key does not open with `key`, naming each.
fn all_kept(at: (&str, &str), kept: &Kept, key: &SecretsKey) -> anyhow::Result<()> {
    if kept.is_whole() {
        return Ok(());
    }
    let lacking: Vec<_> = kept
        .lacking
        .iter()
        .map(|(number, why)| {
            let why = match why {
                // It opens: it was not there at the first look.
                StateKeyError::Moved(_) => format!("data key {number} was drawn while this ran"),
                why => format!("{why}{}", what_to_do(at, why, key)),
            };
            format!("[data key {number}] {why}")
        })
        .collect();
    anyhow::bail!(
        "KEEP THE OLD KEY: it may be all that opens this app's state. {} data key(s) are not known \
         to open with key {}: {}. Run rotate-key without --finish first",
        lacking.len(),
        key.id(),
        lacking.join("; ")
    )
}

fn rotate_apps(
    apps: &[Visited],
    mut rotate: impl FnMut(&Visited) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut failed = 0;
    for one in apps {
        if let Err(e) = rotate(one) {
            eprintln!("error: {}/{}: {e:#}", one.tenant, one.app);
            failed += 1;
        }
    }
    anyhow::ensure!(
        failed == 0,
        "{failed} of {} app(s) failed to rotate; see above",
        apps.len()
    );
    Ok(())
}

/// How a change of key ends, once every app is under the new one. `data_keys`:
/// one of them has some. A `wasmkeep` from before data keys knows nothing of
/// them: its `--finish` says that only the new key opens what is left, and an
/// operator who believes it destroys the one that opens an app's state.
fn finish_with_this(data_keys: bool) -> String {
    let mut out = "Objects sealed with the old key are still in the bucket. Once the old key is \
                   removed from every node, run rotate-key --finish to delete them, with this \
                   same version of wasmkeep"
        .to_owned();
    out.push_str(if data_keys {
        ". NOT WITH AN OLDER ONE: it does not look at data keys, and says that only the new key \
         opens what is left even where the old key is all that opens an app's state. Do not \
         destroy the old key on its word."
    } else {
        ", not an older one."
    });
    out
}

pub(crate) fn run(command: SecretsCommand) -> anyhow::Result<()> {
    let flag = match &command {
        SecretsCommand::Set(args) => args.app.record.clone(),
        SecretsCommand::Unset(args) => args.app.record.clone(),
        SecretsCommand::RotateKey(args) => args.record.clone(),
        SecretsCommand::Reset(args) => args.record.clone(),
        SecretsCommand::List(_) | SecretsCommand::NewKey { .. } => crate::RecordArgs::default(),
    };
    flag.report(execute(command, flag.recording()))
}

fn execute(command: SecretsCommand, recording: Recording<'_>) -> anyhow::Result<()> {
    match command {
        SecretsCommand::NewKey { out } => {
            SecretsKey::generate()?.write_new(&out)?;
            let id = SecretsKey::load(&out)?.id().to_owned();
            println!(
                "Wrote a new secrets key to {} (key id {id}).",
                out.display()
            );
            Ok(())
        }
        SecretsCommand::Set(args) => {
            let scope = match (&args.class, args.front) {
                (Some(class), false) => Some(class.as_str()),
                (None, true) => Some(wasmkeep_server::secrets::FRONT_SCOPE),
                _ => None,
            };
            let changes = match (scope, &args.name, &args.file, &args.connection) {
                (Some(scope), Some(name), None, None) => {
                    let mut one = SecretSet::default();
                    one.set(scope, name, &value_from(std::io::stdin().lock())?)?;
                    one
                }
                (None, None, None, Some(binding)) => {
                    let mut one = SecretSet::default();
                    one.set(
                        wasmkeep_server::secrets::CONNECTION_SCOPE,
                        binding,
                        &value_from(std::io::stdin().lock())?,
                    )?;
                    one
                }
                (None, None, Some(file), None) => read_set(file, warn)?,
                _ => anyhow::bail!(
                    "give --class CLASS NAME, --front NAME or --connection NAME (value on \
                     stdin), or --file"
                ),
            };
            // Each URL against the closed grammar (ADR 0032, section 9),
            // before anything is read from the bucket.
            changes.check_connections()?;
            changes.refuse_host_names()?;
            check_nodes(&args.app)?;
            let keys = load_keys(&args.app.common.keys)?;
            let (tenant, app) = &args.app.common.app;
            let count = changes.count();
            let seq = mutate(
                &args.app.common.bucket,
                (tenant, app),
                Operation::Set(count),
                recording,
                async |store, change| {
                    first_key_is_current(store, &keys, args.app.nodes_have_new_key).await?;
                    for (scope, names) in changes.names() {
                        if scope != wasmkeep_server::secrets::CONNECTION_SCOPE {
                            continue;
                        }
                        for name in names {
                            let Some(url) = changes.connection(&name) else {
                                continue;
                            };
                            if url.starts_with("s3://") || url.starts_with("s3+http://") {
                                // This check can create the cluster bucket marker.
                                change
                                    .before(Target::Other)
                                    .await
                                    .map_err(anyhow::Error::msg)?;
                                let bucket = &args.app.common.bucket;
                                let (client, prefix) = wasmkeep_cli::open_bucket_unchecked(bucket)?;
                                if !wasmkeep_server::connect::check_bucket(
                                    &name,
                                    url,
                                    client,
                                    &prefix,
                                    wasmkeep_cli::bucket_identity(bucket)?,
                                )
                                .await?
                                {
                                    eprintln!(
                                        "connection {name}: bucket check deferred to serving nodes"
                                    );
                                }
                            }
                        }
                    }
                    let seq = store
                        .change(&keys, &keys[0], |set| set.set_all(&changes))
                        .await??;
                    anyhow::Ok(seq)
                },
            )?;
            println!("Set {count} secret(s) for {tenant}/{app}: seq {seq}.");
            Ok(())
        }
        SecretsCommand::Unset(args) => {
            check_nodes(&args.app)?;
            let keys = load_keys(&args.app.common.keys)?;
            let (tenant, app) = &args.app.common.app;
            let scope = match (&args.class, args.connection) {
                (Some(class), _) => class.as_str(),
                (None, true) => wasmkeep_server::secrets::CONNECTION_SCOPE,
                (None, false) => wasmkeep_server::secrets::FRONT_SCOPE,
            };
            // Removing adds no `_front` entry: no front check (ADR 0023);
            // removing the last one is the way out.
            let (seq, removed) = mutate(
                &args.app.common.bucket,
                (tenant, app),
                Operation::Unset(args.names.len()),
                recording,
                async |store, _| {
                    first_key_is_current(store, &keys, args.app.nodes_have_new_key).await?;
                    let mut removed = 0;
                    let seq = store
                        .change(&keys, &keys[0], |set| {
                            removed = args.names.iter().filter(|n| set.unset(scope, n)).count();
                            Ok::<(), std::convert::Infallible>(())
                        })
                        .await?
                        .unwrap_or_else(|never| match never {});
                    anyhow::Ok((seq, removed))
                },
            )?;
            println!(
                "Removed {removed} of {} name(s) from {scope}: seq {seq}.",
                args.names.len(),
            );
            Ok(())
        }
        SecretsCommand::List(args) => {
            let keys = load_keys(&args.keys)?;
            let (tenant, app) = &args.app;
            let store = store_for(&args.bucket, tenant, app)?;
            let (seq, set) = runtime()?.block_on(store.read_current(&keys))?;
            match seq {
                None => println!("{tenant}/{app} has no secrets."),
                Some(seq) => {
                    println!("{tenant}/{app}: seq {seq}");
                    for (class, names) in set.names() {
                        let shown = if class == wasmkeep_server::secrets::FRONT_SCOPE {
                            format!("{class} (the front)")
                        } else if class == wasmkeep_server::secrets::CONNECTION_SCOPE {
                            format!("{class} (connection URLs)")
                        } else {
                            class
                        };
                        println!("  {shown}: {}", names.join(", "));
                    }
                }
            }
            Ok(())
        }
        SecretsCommand::RotateKey(args) if args.finish => {
            let new = SecretsKey::load(&args.new_key)?;
            let old = load_keys(args.key.as_slice())?;
            let (store, prefix) = crate::open_bucket(&args.bucket)?;
            let app = args.app.clone();
            let keys = Finish {
                recording,
                keep: &new,
                file: &args.new_key,
                old: &old,
            };
            runtime()?.block_on(finish(&store, &prefix, app, keys, 0))
        }
        SecretsCommand::RotateKey(args) => {
            nodes_have_new_key(args.nodes_have_new_key, "rotate-key")?;
            let Some(key) = args.key.as_deref() else {
                anyhow::bail!("--key is required without --finish");
            };
            let old = SecretsKey::load(key)?;
            let new = SecretsKey::load(&args.new_key)?;
            let (store, prefix) = crate::open_bucket(&args.bucket)?;
            let once = wasmkeep_cli::open_bucket_once(&args.bucket)?;
            let rt = runtime()?;
            let apps = rt.block_on(visited(&store, &prefix, args.app.as_ref()))?;
            let scope = args.app.as_ref().map(|(t, a)| (t.as_str(), a.as_str()));
            let change = recording.change(&store, &prefix, scope, Operation::RotateKey);
            if scope.is_none() {
                rt.block_on(change.begin_with_details(None, Some(apps.len())))?;
            }
            let result = rotate_apps(&apps, |one| {
                let (tenant, app) = (one.tenant.as_str(), one.app.as_str());
                // A writer of `secrets/current` (and of the app's change
                // marker after it), as `set` and `reset` are.
                check_writer(&args.bucket, tenant, app)?;
                let keys = [old.clone(), new.clone()];
                // First, and for a deleted app or one being restored too: a
                // backup may need them, and nothing but copies is added.
                rt.block_on(async {
                    let wrapped = if one.data_keys {
                        if scope.is_some() {
                            change.begin().await?;
                        }
                        wrap_data_keys(&store, &prefix, (tenant, app), &keys, &new).await
                    } else {
                        Ok(())
                    };
                    let change_of_one = scope.map(|_| change.as_ref());
                    let at = (tenant, app);
                    let sealed =
                        certificates_again(&store, &prefix, at, &keys, &new, change_of_one).await;
                    if let Ok(Some(done)) = &sealed {
                        for why in &done.left {
                            eprintln!(
                                "warning: {tenant}/{app}: {why}. It stays as it is, and --finish \
                                 will refuse until it opens or is deleted"
                            );
                        }
                    }
                    let no_secrets = one.data_keys || !matches!(sealed, Ok(None));
                    let wrapped = wrapped.and(sealed.map(drop));
                    if no_secrets && !one.secrets {
                        return wrapped;
                    }
                    crate::refuse_deleted_async(&store, &prefix, tenant, app).await?;
                    let mut secrets = SecretStore::new(Arc::clone(&store), &prefix, tenant, app)
                        .sending_once(Arc::clone(&once));
                    if scope.is_some() {
                        secrets = secrets.for_operator(change.clone());
                    }
                    let seq = secrets
                        .change(&keys, &new, |_| Ok::<(), std::convert::Infallible>(()))
                        .await?
                        .unwrap_or_else(|never| match never {});
                    tidy(&secrets).await;
                    if scope.is_some() {
                        change.step(Step::Switched("delete-check"));
                    }
                    deleted_meanwhile(&store, &prefix, tenant, app).await?;
                    println!("{tenant}/{app}: sealed with key {} at seq {seq}.", new.id());
                    if scope.is_some() {
                        change.step(Step::Switched("data-keys"));
                    }
                    wrapped
                })
            });
            rt.block_on(change.finish(&result));
            result?;
            println!("{}", finish_with_this(apps.iter().any(|one| one.data_keys)));
            Ok(())
        }
        SecretsCommand::Reset(args) => {
            nodes_have_new_key(args.nodes_have_new_key, "reset")?;
            check_writer(&args.bucket, &args.app.0, &args.app.1)?;
            if !args.force {
                let (tenant, app) = &args.app;
                let older = nodes_without_secrets(&args.bucket, tenant, app)?;
                anyhow::ensure!(
                    older.is_empty(),
                    "live nodes of {tenant}/{app} do not read secrets from the bucket ({}); \
                     upgrade them first, or pass --force",
                    older.join(", ")
                );
            }
            let new = SecretsKey::load(&args.new_key)?;
            let set = read_set(&args.from, warn)?;
            set.check_connections()?;
            let (tenant, app) = &args.app;
            let seq = mutate(
                &args.bucket,
                (tenant, app),
                Operation::Reset(set.count()),
                recording,
                async |store, _| Ok(store.reset(&new, &set).await?),
            )?;
            println!(
                "Reset {tenant}/{app}'s secrets under key {}: seq {seq}.",
                new.id()
            );
            Ok(())
        }
    }
}

#[cfg(test)]
#[path = "../../wasmkeep-server/tests/support/hooked_bucket.rs"]
mod hooked_bucket;
#[cfg(test)]
mod tests;

/// ADR 0032, section 9: a connection's URL is in no message the command
/// line prints, refused or accepted, on any path that reads one: a secret
/// given to `secrets set`, a node's `--connection` file, `[dev]
/// connections`, the gate's refusals and every `Debug` of what holds one.
#[cfg(test)]
mod connection_tests;

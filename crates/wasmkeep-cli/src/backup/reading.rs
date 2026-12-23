//! How a backup, its verification and a restore read an app's history when it
//! is encrypted in the bucket (ADR 0051): sealed objects are archived as they
//! are, and opened by the one opener that every reader without a lease uses.

use super::scratch::Scratch;
use super::*;
use wasmkeep_server::StateRoot;
use wasmkeep_server::sealed::{Form, PEEK_LEN, peek};
use wasmkeep_server::secrets::SecretsKey;

/// What `backup verify` opens a run's encrypted history with.
#[derive(Debug, Default)]
pub(super) struct Keys {
    pub(super) secrets: Vec<SecretsKey>,
    /// The cluster's bucket and its prefix: a run does not carry its app's
    /// data keys.
    pub(super) cluster: Option<(Store, String)>,
    /// Without a key: the digests are what was asked for.
    pub(super) digests_only: bool,
}

/// What becomes of a sealed object of an app that has no opener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Otherwise {
    /// The command does not read encrypted history.
    Refuse,
    /// Its digest is checked, and the output says that nothing else was.
    Digest,
    /// A key was given, but not where the data keys are.
    NoBucket,
}

/// An actor's history object, `(class, encoded name, object)`, as the opener
/// takes it.
type Of<'a> = (&'a str, &'a str, &'a str);

/// How the history of some apps is read.
#[derive(Debug)]
pub(super) struct Reading {
    /// By `TENANT/APP`.
    openers: BTreeMap<String, history::Opener>,
    otherwise: Otherwise,
    digests_asked: bool,
    /// Where databases are replayed; the system's directory without one.
    scratch: Option<Arc<Scratch>>,
    /// Apps of which one object that an earlier run read was looked at.
    looked: std::sync::Mutex<BTreeSet<String>>,
}

/// An actor's app, class and encoded name, from its history's folder.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Address {
    pub(super) app: String,
    class: String,
    encoded: String,
}

impl Address {
    /// `prefix` is `<bucket prefix>/state/<tenant>/<app>/actors/<class>/<name>/`,
    /// the last two as a listing spells them.
    pub(super) fn of(prefix: &str) -> anyhow::Result<Self> {
        let mut parts = prefix.trim_end_matches('/').rsplitn(6, '/');
        let mut next = || parts.next().context("invalid actor prefix");
        let (name, class, actors) = (next()?, next()?, next()?);
        let (app, tenant) = (next()?, next()?);
        let state = next()?;
        ensure!(
            actors == "actors" && (state == "state" || state.ends_with("/state")),
            "invalid actor prefix"
        );
        Ok(Self {
            app: format!("{tenant}/{app}"),
            class: object_segment(class)?,
            encoded: object_segment(name)?,
        })
    }

    pub(super) fn object<'a>(&'a self, tail: &'a str) -> Of<'a> {
        (&self.class, &self.encoded, tail)
    }
}

/// Whether an error is of the whole app, or of every app: what says how it is
/// encrypted, or a data key, is missing, unread or not given.
pub(super) fn of_the_app(e: &anyhow::Error) -> bool {
    matches!(
        e.downcast_ref(),
        Some(
            history::Error::NeedsKey { .. }
                | history::Error::Refused(_)
                | history::Error::Denied(_)
        )
    )
}

impl Reading {
    fn new(otherwise: Otherwise) -> Self {
        Self {
            openers: BTreeMap::new(),
            otherwise,
            digests_asked: false,
            scratch: None,
            looked: std::sync::Mutex::default(),
        }
    }

    /// For a command that takes no secrets key: a sealed object is refused.
    pub(super) fn refusing() -> Self {
        Self::new(Otherwise::Refuse)
    }

    /// Of an app without data keys, in an empty bucket.
    #[cfg(test)]
    pub(super) fn of_plain_app(app: &str) -> Self {
        let mut reading = Self::refusing();
        let empty: Store = Arc::new(object_store::memory::InMemory::new());
        let (tenant, name) = app.split_once('/').unwrap();
        let root = StateRoot::new("", tenant, name);
        let opener = history::Opener::new(&empty, &root, Vec::new());
        reading.openers.insert(app.to_owned(), opener);
        reading
    }

    /// Of the live apps `apps` under `sp` in `source`, for a run to be made of
    /// them. It is known then that `secrets` open each one: this fails
    /// otherwise, and nothing was written yet.
    pub(super) async fn of_source(
        source: &Store,
        sp: &str,
        apps: &BTreeSet<(String, String)>,
        secrets: &[SecretsKey],
        scratch: Option<Arc<Scratch>>,
    ) -> anyhow::Result<Self> {
        let mut reading = Self::new(Otherwise::Refuse);
        reading.scratch = scratch;
        let mut unsealed = Vec::new();
        for (tenant, app) in apps {
            let root = StateRoot::new(sp, tenant, app);
            let opener = crate::history_opener(source, &root, secrets.to_vec()).await?;
            if opener.denied().await.is_some() {
                crate::print_warning(&opener).await;
            } else if let Some(why) = opener.warning().await {
                unsealed.push(why);
            }
            reading.openers.insert(format!("{tenant}/{app}"), opener);
        }
        // Of several apps, some are encrypted and the key is theirs.
        if unsealed.len() == apps.len() {
            for why in unsealed {
                eprintln!("Warning: {why}");
            }
        }
        Ok(reading)
    }

    /// Of a run of `apps`, whose cluster was under the prefix `source_prefix`.
    pub(super) fn of_run<'a>(
        keys: &Keys,
        source_prefix: &str,
        apps: impl Iterator<Item = &'a str>,
        scratch: Option<Arc<Scratch>>,
    ) -> anyhow::Result<Self> {
        let keyed = !keys.secrets.is_empty();
        let mut reading = Self::new(if keyed {
            Otherwise::NoBucket
        } else {
            Otherwise::Digest
        });
        reading.digests_asked = keys.digests_only;
        reading.scratch = scratch;
        if let Some((cluster, prefix)) = keys.cluster.as_ref().filter(|_| keyed) {
            let named = || {
                format!(
                    "--bucket names the prefix {prefix:?}, and this run is of a cluster under \
                 {source_prefix:?}: an app's data keys open under their own prefix alone"
                )
            };
            if prefix.trim_matches('/') != source_prefix.trim_matches('/') {
                return Err(NoVerdict(named()).into());
            }
            for app in apps {
                let (tenant, name) = crate::parse_app(app).map_err(anyhow::Error::msg)?;
                let root = StateRoot::new(source_prefix, &tenant, &name);
                let opener = history::Opener::new(cluster, &root, keys.secrets.clone());
                reading.openers.insert(app.to_owned(), opener);
            }
        }
        Ok(reading)
    }

    /// A directory for this account alone, for databases in the clear.
    pub(super) fn tempdir(&self) -> std::io::Result<tempfile::TempDir> {
        super::scratch::tempdir(self.scratch.as_deref())
    }

    pub(super) fn opener(&self, at: &Address) -> anyhow::Result<&history::Opener> {
        self.openers
            .get(&at.app)
            .with_context(|| format!("no reader of {}'s history", at.app))
    }

    /// Whether a sealed object is not opened, and its digest is all there is.
    pub(super) fn digests_alone(&self) -> bool {
        self.otherwise == Otherwise::Digest
    }

    /// Whether that was asked for, and so is all the command had to do.
    pub(super) fn digests_asked(&self) -> bool {
        self.digests_asked
    }

    /// The LTX file of the archived `object`, `tail` of the actor under
    /// `actor`: its digest checked, and opened if it is sealed.
    pub(super) async fn ltx(
        &self,
        store: &Store,
        dp: &str,
        actor: &str,
        tail: &str,
        object: &Value,
    ) -> anyhow::Result<Vec<u8>> {
        let bytes = named_blob(store, dp, actor, tail, object).await?;
        self.open(actor, tail, bytes).await
    }

    /// The LTX file of an archived object that was read.
    pub(super) async fn open(
        &self,
        actor: &str,
        tail: &str,
        bytes: Vec<u8>,
    ) -> anyhow::Result<Vec<u8>> {
        let at = Address::of(actor)?;
        if let Some(opener) = self.openers.get(&at.app) {
            let opened = opener.open_archived(at.object(tail), bytes.into(), OBJECT_MAX);
            return Ok(opened.await?.into());
        }
        if !is_sealed(&bytes) {
            return Ok(bytes);
        }
        let app = &at.app;
        match self.otherwise {
            Otherwise::NoBucket => Err(NoVerdict(format!(
                "{app} is encrypted in the bucket, and a run does not carry its data keys: name \
                 the cluster's bucket with --bucket ({actor}{tail})"
            ))
            .into()),
            Otherwise::Refuse | Otherwise::Digest => bail!(
                "{app} is encrypted in this backup, and this version of wasmkeep does not restore \
                 encrypted history from a backup ({actor}{tail})"
            ),
        }
    }

    /// How many of an actor's archived `objects` are sealed, by their first
    /// bytes. What is neither plain nor sealed is left to the checks.
    pub(super) async fn sealed(
        &self,
        store: &Store,
        dp: &str,
        objects: &serde_json::Map<String, Value>,
    ) -> anyhow::Result<u64> {
        let mut sealed = 0;
        for object in objects.values() {
            sealed += u64::from(is_sealed(&first_bytes(store, dp, object).await?));
        }
        Ok(sealed)
    }

    /// Accounts for objects that an earlier run read and archived, and this
    /// one does not read again: what they are sealed under must still open.
    /// `live` says whether the bucket still has the object.
    ///
    /// A run does not say which of its objects are sealed, so their first
    /// bytes do, from the archive: all of them for an app that says that it is
    /// encrypted. Of any other, one object is looked at. That finds an app that
    /// was encrypted throughout and whose data keys are gone; a change to any
    /// actor finds it too, since the new object is read. If that one cannot be
    /// read, nothing is concluded, and the next actor's is tried.
    pub(super) async fn account(
        &self,
        dest: &Store,
        dp: &str,
        at: &Address,
        reused: Vec<(&String, &Value, bool)>,
    ) -> anyhow::Result<()> {
        let opener = self.opener(at)?;
        let place = |live| {
            if live {
                history::Place::Live
            } else {
                history::Place::Archive
            }
        };
        if opener.stands().await.is_none() {
            let looked = || self.looked.lock().unwrap_or_else(|p| p.into_inner());
            let Some((tail, object, live)) = reused.into_iter().next() else {
                return Ok(());
            };
            if !looked().insert(at.app.clone()) {
                return Ok(());
            }
            let Ok(first) = first_bytes(dest, dp, object).await else {
                looked().remove(&at.app);
                return Ok(());
            };
            if is_sealed(&first) {
                opener.account(at.object(tail), &first, place(live)).await?;
            }
            return Ok(());
        }
        futures_util::stream::iter(reused)
            .map(|(tail, object, live)| async move {
                let first = first_bytes(dest, dp, object).await?;
                opener.account(at.object(tail), &first, place(live)).await?;
                Ok::<_, anyhow::Error>(())
            })
            .buffer_unordered(8)
            .try_collect()
            .await
    }

    /// The apps that are encrypted, and so read with a key.
    pub(super) async fn encrypted(&self) -> Vec<&str> {
        let mut apps = Vec::new();
        for (app, opener) in &self.openers {
            if opener.stands().await.is_some() {
                apps.push(app.as_str());
            }
        }
        apps
    }

    /// Removes from the cache the databases that runs made before `app` was
    /// encrypted, whichever actors it still has. They are plain, and nothing
    /// of an encrypted app reads them.
    pub(super) async fn forget_replayed(
        &self,
        app: &str,
        cache: Option<&std::path::Path>,
        actors: &str,
    ) -> anyhow::Result<()> {
        let Some(cache) = cache else { return Ok(()) };
        let sealed = match self.openers.get(app) {
            Some(opener) => opener.look().await?,
            None => false,
        };
        if !sealed {
            return Ok(());
        }
        let entries = match std::fs::read_dir(cache) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            entries => entries?,
        };
        for entry in entries {
            let database = entry?.path();
            if database.extension() != Some("db".as_ref()) {
                continue;
            }
            // Its sidecar names the actor.
            let sidecar = database.with_extension("json");
            let of_the_app = disk_actor(&sidecar)
                .ok()
                .is_some_and(|actor| text(&actor, "prefix").is_ok_and(|p| p.starts_with(actors)));
            if of_the_app {
                std::fs::remove_file(&database)?;
            }
        }
        Ok(())
    }
}

/// Refuses a restore in place over an app that is encrypted: it backs up the
/// state it replaces first, and gives no key for it. Reads only, and comes
/// before anything is written, so that the app goes on as it was.
pub(super) async fn refuse_encrypted_target(
    target: &Store,
    tp: &str,
    (tenant, app): &(String, String),
) -> anyhow::Result<()> {
    use wasmkeep_server::state_keys::StateKeys;
    let refused = |why: String| {
        anyhow::anyhow!(
            "{tenant}/{app} is encrypted in the target bucket{why}. A restore in place first \
             backs up the state it replaces, and this version of wasmkeep cannot do that for an \
             encrypted app. Nothing was changed"
        )
    };
    let unread = |e: String| {
        anyhow::anyhow!(
            "whether {tenant}/{app} is encrypted is not known: {e}. Nothing was changed"
        )
    };
    let opener = history::Opener::new(target, &StateRoot::new(tp, tenant, app), Vec::new());
    match opener.look().await {
        Ok(_) => crate::print_warning(&opener).await,
        Err(history::Error::NeedsKey { .. }) => return Err(refused(String::new())),
        Err(history::Error::Refused(why)) => {
            return Err(refused(format!(", or was: {why}")));
        }
        Err(e) => return Err(unread(e.to_string())),
    }
    // Nothing says that it is. One object of its history may.
    let keys = StateKeys::new(Arc::clone(target), tp, tenant, app);
    let sample = keys.sample().await;
    match sample.map_err(|e| unread(e.to_string()))? {
        Some((object, form)) if says_sealed(&form) => Err(refused(format!(
            ", by {object}, and nothing says so: its data keys, or its state-keys/current, are \
             missing"
        ))),
        _ => Ok(()),
    }
}

/// The database that runs keep in the cache for the actor under `prefix`.
pub(super) fn replayed(cache: &std::path::Path, prefix: &str) -> PathBuf {
    cache.join(format!("{}.db", digest(prefix.as_bytes())))
}

/// Whether an object says that it is sealed, whatever its form or its length.
pub(super) fn is_sealed(bytes: &[u8]) -> bool {
    says_sealed(&peek(bytes))
}

fn says_sealed(form: &Result<Form, wasmkeep_server::sealed::SealedError>) -> bool {
    use wasmkeep_server::sealed::SealedError;
    matches!(
        form,
        Ok(Form::Sealed { .. }) | Err(SealedError::LaterForm(_) | SealedError::CutShort(_))
    )
}

/// [`blob`], whose error names the object of the history too.
async fn named_blob(
    store: &Store,
    dp: &str,
    actor: &str,
    tail: &str,
    object: &Value,
) -> anyhow::Result<Vec<u8>> {
    blob(store, dp, object).await.map_err(|e| {
        // One of the bucket keeps its type, which says what to do about it.
        if e.is::<history::Error>() {
            e
        } else {
            anyhow::anyhow!("{e} ({actor}{tail})")
        }
    })
}

/// The first bytes of an archived object, its digest not checked.
async fn first_bytes(store: &Store, dp: &str, object: &Value) -> anyhow::Result<bytes::Bytes> {
    use object_store::ObjectStoreExt as _;
    let hash = text(object, "sha256")?;
    let most = number(object, "size")?.min(PEEK_LEN as u64);
    if most == 0 {
        return Ok(bytes::Bytes::new());
    }
    let path = Key::from(key(dp, &format!("data/{hash}")));
    match store.get_range(&path, 0..most).await {
        Ok(first) => Ok(first),
        Err(object_store::Error::NotFound { .. }) => {
            bail!("missing or corrupt backup object {hash}")
        }
        Err(e) => Err(history::Error::Bucket(format!("{path}: {e}")).into()),
    }
}

/// Checks what can be checked of an actor without opening its history: that
/// the run's own account of it holds together, and that every object is the
/// one that was archived. Returns how many objects are sealed.
pub(super) async fn verify_digests(store: &Store, dp: &str, actor: &Value) -> anyhow::Result<u64> {
    let prefix = text(actor, "prefix")?;
    let objects = actor["objects"].as_object().context("missing objects")?;
    ensure!(
        actor["ranges"] == json!(recoverable_ranges(actor)?),
        "recoverable range mismatch"
    );
    let plan = array(actor, "plan")?;
    ensure!(!plan.is_empty(), "empty actor plan");
    for name in plan {
        let name = name.as_str().context("invalid plan key")?;
        ensure!(objects.contains_key(name), "plan object omitted");
    }
    let mut sealed = 0;
    for (tail, object) in objects {
        let listing = Listing::from_keys([tail.as_str()]);
        ensure!(
            listing.segments.len() + listing.snapshots.len() == 1,
            "invalid history key"
        );
        let bytes = named_blob(store, dp, prefix, tail, object).await?;
        match peek(&bytes) {
            Ok(Form::Sealed { .. }) => sealed += 1,
            Ok(Form::Plain) => {
                wasmkeep_storage::ltx::visit(&bytes, |_| Ok::<_, ()>(()), |_, _| Ok(()))
                    .map_err(|e| anyhow::anyhow!("invalid archived LTX: {e:?} ({prefix}{tail})"))?;
            }
            Err(e) => bail!("{prefix}{tail}: {e}"),
        }
    }
    Ok(sealed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_actors_address_is_read_from_its_folder() {
        let at = |app: &str, class: &str, encoded: &str| Address {
            app: app.into(),
            class: class.into(),
            encoded: encoded.into(),
        };
        let encoded = wasmkeep_storage::encode_segment("a% b/c");
        let spelled = Key::from(encoded.as_str());
        for prefix in ["", "p/", "p/state/x/"] {
            let folder = format!("{prefix}state/acme/shop/actors/cart/{spelled}/");
            let want = at("acme/shop", "cart", &encoded);
            assert_eq!(Address::of(&folder).unwrap(), want, "{folder}");
        }
        for not in [
            "",
            "x/",
            "state/acme/shop/owners/cart/a/",
            "acme/shop/actors/c/a/",
        ] {
            assert!(Address::of(not).is_err(), "{not}");
        }
    }
}

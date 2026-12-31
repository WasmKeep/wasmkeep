//! How a backup, its verification and a restore read an app's history when it
//! is encrypted in the bucket (ADR 0051): sealed objects are archived as they
//! are, and opened by the one opener that every reader without a lease uses.
//!
//! A run says of each object what it is sealed under ([`form_of`]), and
//! carries the app's data keys as the bucket has them, wrapped ([`CARRIED`]).
//! So nothing but the secrets key is needed to read one, and what a run says is
//! compared with what each object says of itself wherever that is read.

use super::scratch::Scratch;
use super::*;
use wasmkeep_server::StateRoot;
use wasmkeep_server::sealed::{DataKeyId, Form, PEEK_LEN, peek};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{Carried, Current, StateKeys, Unread};

/// The field of an app record that holds the app's data keys, as they are
/// under its `state-keys/`: a run with one is of format 3.
pub(super) const CARRIED: &str = "state_keys";
/// The field of a run of format 3 that says where its bucket is, beside its
/// name: an endpoint, or a name for all of AWS's. No credential is in it.
pub(super) const SOURCE_ENDPOINT: &str = "source_endpoint";
/// The field of an object that says what it is sealed under: absent for a
/// plain one.
const SEALED: &str = "sealed";

/// What a run says that an object is sealed under.
pub(super) fn form_of(object: &Value) -> anyhow::Result<Form> {
    match object.get(SEALED) {
        None => Ok(Form::Plain),
        Some(sealed) => Ok(Form::Sealed {
            number: number(sealed, "number")?,
            id: DataKeyId::parse(text(sealed, "id")?).context("invalid data key id")?,
        }),
    }
}

/// The data keys that some files are sealed under, by number and id, and the name of one of each.
pub(super) type FileKeys = BTreeMap<(u64, String), String>;

/// Whether an app that carries these takes encrypted files. Of one that does not, a file that begins
/// as an encrypted one is in the clear like any other.
pub(super) fn seals_files(carried: &Carried) -> bool {
    // Its line, which every reader of a run without the secrets key goes by.
    let line = carried.get("current");
    line.is_some_and(|line| line.contains(" files="))
}

/// Notes what the archived bytes of `object`, of history or a file, are sealed under.
pub(super) fn say_form(object: &mut Value, form: Form) {
    if let Form::Sealed { number, id } = form {
        object[SEALED] = json!({"number": number, "id": id.to_string()});
    }
}

/// The data keys that an actor's archived objects are sealed under, by number
/// and id.
pub(super) fn sealed_under(actor: &Value) -> anyhow::Result<BTreeSet<(u64, String)>> {
    let mut under = BTreeSet::new();
    for object in actor["objects"].as_object().into_iter().flatten() {
        if let Form::Sealed { number, id } = form_of(object.1)? {
            under.insert((number, id.to_string()));
        }
    }
    Ok(under)
}

/// The data keys an app record carries, if any.
pub(super) fn carried(app: &Value) -> anyhow::Result<Option<Carried>> {
    let Some(carried) = app.get(CARRIED) else {
        return Ok(None);
    };
    let carried = serde_json::from_value(carried.clone());
    Ok(Some(carried.context("invalid data keys in app record")?))
}

/// What a run's encrypted history is opened with.
#[derive(Debug, Default)]
pub(super) struct Keys<'a> {
    pub(super) secrets: &'a [SecretsKey],
    /// Without a key: the digests are what was asked for.
    pub(super) digests_only: bool,
    /// The one app that must open. The others of the run are checked by their
    /// digests where no key given opens them. `None`: every app must, if a key
    /// is given at all.
    pub(super) only: Option<Only<'a>>,
}

/// The app that a restore reads, and the live one it goes to.
#[derive(Debug, Clone, Copy)]
pub(super) struct Only<'a> {
    pub(super) app: &'a str,
    /// Its data keys there: they may open under a secrets key that those of the
    /// run do not.
    pub(super) live: &'a StateKeys,
}

/// A run's data keys, and the secrets keys that open them.
#[derive(Debug)]
pub(super) struct Held {
    pub(super) keys: StateKeys,
    pub(super) secrets: Vec<SecretsKey>,
}

/// An actor's history object, `(class, encoded name, object)`, as the opener
/// takes it.
type Of<'a> = (&'a str, &'a str, &'a str);

/// How the history of some apps is read.
#[derive(Debug, Default)]
pub(super) struct Reading {
    /// By `TENANT/APP`.
    openers: BTreeMap<String, history::Opener>,
    /// Encrypted apps whose data keys do not open with what was given, and why.
    closed: BTreeMap<String, String>,
    /// The data keys a run carries, of the apps that are read.
    held: BTreeMap<String, Held>,
    digests_asked: bool,
    // Only during a whole-app restore. Each replay checks the row in
    // the verified database, including actors without an alarm.
    pub(super) restoring: Option<String>,
    pub(super) job_sequence: std::sync::atomic::AtomicU64,
    scheduler_rows: std::sync::Mutex<BTreeMap<String, super::SchedulerState>>,
    /// Where databases are replayed; the system's directory without one.
    scratch: Option<Arc<Scratch>>,
}

/// An actor's app, class and encoded name, from its history's folder.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Address {
    pub(super) app: String,
    pub(super) class: String,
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

/// The context of an error at a data key that is there, but was not opened.
#[derive(Debug)]
pub(super) struct NotOpened(String);

impl std::fmt::Display for NotOpened {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Reading {
    pub(super) fn record_scheduler(
        &self,
        name: String,
        state: super::SchedulerState,
    ) -> anyhow::Result<()> {
        let mut rows = self
            .scheduler_rows
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        // Compact summaries share the existing index-size bound. Historical
        // removed names may exceed the current manifest's 256-job limit.
        ensure!(
            rows.contains_key(&name) || rows.len() < (super::INDEX_MAX / 256) as usize,
            "restore scheduler summaries exceed the index limit"
        );
        self.job_sequence
            .fetch_max(state.required_deploy, std::sync::atomic::Ordering::Relaxed);
        if let Some(old) = rows.get(&name) {
            ensure!(old == &state, "conflicting scheduler identities in backup");
        } else {
            rows.insert(name, state);
        }
        Ok(())
    }

    pub(super) fn check_schedulers(
        &self,
        manifest: &wasmkeep_server::apps::Manifest,
        sequence: u64,
    ) -> anyhow::Result<()> {
        manifest
            .check_job_sequence(sequence)
            .map_err(anyhow::Error::msg)?;
        for (name, state) in self
            .scheduler_rows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
        {
            state.check(name, manifest, sequence)?;
        }
        Ok(())
    }

    /// Of an app without data keys, in an empty bucket.
    #[cfg(test)]
    pub(super) fn of_plain_app(app: &str) -> Self {
        let mut reading = Self::default();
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
        let mut reading = Self {
            scratch,
            ..Self::default()
        };
        let mut unsealed = Vec::new();
        for (tenant, app) in apps {
            let root = StateRoot::new(sp, tenant, app);
            let opener = crate::history_opener(source, &root, secrets.to_vec()).await?;
            if opener.denied().await.is_some() {
                // Its history would say that it is encrypted, as it is read. Its files are copied
                // as they are.
                let keys = StateKeys::new(Arc::clone(source), sp, tenant, app);
                if let Unread::Sealed(why) = keys.unread().await? {
                    bail!("{why}. No backup was made");
                }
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

    /// Of a run whose app records are `apps`, of a cluster under the prefix
    /// `source_prefix`: its data keys open under that one, wherever the archive
    /// is now.
    pub(super) async fn of_run(
        keys: &Keys<'_>,
        source_prefix: &str,
        apps: &[Value],
        scratch: Option<Arc<Scratch>>,
    ) -> anyhow::Result<Self> {
        let mut reading = Self {
            // For a restore, those of the apps it does not touch.
            digests_asked: keys.digests_only || keys.only.is_some(),
            scratch,
            ..Self::default()
        };
        for record in apps {
            let app = text(record, "app")?;
            let Some(carried) = carried(record)? else {
                continue;
            };
            let (tenant, name) = crate::parse_app(app).map_err(anyhow::Error::msg)?;
            let damaged = || format!("the data keys that this backup carries of {app}");
            let held = StateKeys::carried(source_prefix, &tenant, &name, &carried).await;
            let held = held.with_context(damaged)?;
            let only = keys.only.filter(|only| only.app == app);
            if let Some(only) = only {
                let borrowed = held.borrow_from(only.live, keys.secrets).await;
                borrowed.with_context(|| format!("reading the data keys of the live {app}"))?;
            }
            let root = StateRoot::new(source_prefix, &tenant, &name);
            let secrets = keys.secrets.to_vec();
            let opener = history::Opener::with_keys(held.clone(), &root, secrets.clone());
            match opener.look().await {
                Ok(true) => {}
                // No key was given, or it is of another app.
                Err(e @ history::Error::NeedsKey { .. })
                    if only.is_none() && (secrets.is_empty() || keys.only.is_some()) =>
                {
                    reading.closed.insert(app.to_owned(), e.to_string());
                    continue;
                }
                Err(e @ history::Error::NeedsKey { .. }) => return Err(e.into()),
                Ok(false) => bail!("{}: they do not say that it is encrypted", damaged()),
                Err(e) => return Err(anyhow::anyhow!("{}: {e}", damaged())),
            }
            reading.openers.insert(app.to_owned(), opener);
            let keys = held;
            let held = Held { keys, secrets };
            reading.held.insert(app.to_owned(), held);
        }
        Ok(reading)
    }

    /// The data keys that the run carries of `app`, if it is encrypted there
    /// and they open.
    pub(super) fn held(&self, app: &str) -> Option<&Held> {
        self.held.get(app)
    }

    /// Whether the run has each data key that the objects of an app are sealed
    /// under, `record` being the app's: a run that lacks one cannot be restored,
    /// and has failed.
    pub(super) async fn has_keys(
        &self,
        record: &Value,
        under: &BTreeSet<(u64, String)>,
    ) -> anyhow::Result<()> {
        let app = text(record, "app")?;
        let carried = carried(record)?.unwrap_or_default();
        let what = format!("history of {app}");
        for (number, id) in under {
            self.has_key(app, &carried, (*number, id), &what).await?;
        }
        Ok(())
    }

    /// [`Self::has_keys`], of the files of an app that takes encrypted ones.
    pub(super) async fn has_file_keys(
        &self,
        record: &Value,
        under: &FileKeys,
    ) -> anyhow::Result<()> {
        let app = text(record, "app")?;
        let carried = carried(record)?.unwrap_or_default();
        if !seals_files(&carried) {
            return Ok(());
        }
        for ((number, id), rel) in under {
            let what = format!("the file {rel} of {app}");
            self.has_key(app, &carried, (*number, id), &what).await?;
        }
        Ok(())
    }

    /// Whether the data keys `carried` have the one that `what` needs. [`NotOpened`] if it is
    /// there and was not read: what it opens is then not lost.
    async fn has_key(
        &self,
        app: &str,
        carried: &Carried,
        (number, id): (u64, &str),
        what: &str,
    ) -> anyhow::Result<()> {
        let prefix = format!("{number:016x}.");
        let is_copy = |name: &String| {
            let suffix = name.strip_prefix(&prefix);
            suffix.is_some_and(|suffix| suffix != "id")
        };
        ensure!(
            carried.keys().any(is_copy),
            "the backup holds {what} that is encrypted under data key {number}, and not that key: \
             it cannot be opened from this backup"
        );
        if let Some(held) = self.held(app) {
            let key = held.keys.read(&held.secrets, number).await;
            let key =
                key.with_context(|| NotOpened(format!("data key {number} of {app}, for {what}")))?;
            ensure!(
                key.id().to_string() == id,
                "the backup holds {what} that is encrypted under data key {number} with id {id}, \
                 and another key of that number ({})",
                key.id()
            );
        }
        Ok(())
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

    /// Whether the encrypted objects of the actor under `prefix` are not opened,
    /// and their digests are all there is.
    pub(super) fn is_closed(&self, prefix: &str) -> anyhow::Result<bool> {
        Ok(self.closed.contains_key(&Address::of(prefix)?.app))
    }

    /// Why an app's are not, of one app that is.
    pub(super) fn why_closed(&self) -> Option<&str> {
        self.closed.values().next().map(String::as_str)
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
        self.open(actor, tail, object, bytes).await
    }

    /// The LTX file of the archived `object`, whose bytes were read.
    pub(super) async fn open(
        &self,
        actor: &str,
        tail: &str,
        object: &Value,
        bytes: Vec<u8>,
    ) -> anyhow::Result<Vec<u8>> {
        is_as_said(actor, tail, object, &bytes)?;
        let at = Address::of(actor)?;
        if let Some(opener) = self.openers.get(&at.app) {
            let (of, place) = (at.object(tail), history::Place::Archive);
            let opened = opener.open_read(of, bytes.into(), OBJECT_MAX, place);
            return Ok(opened.await?.into());
        }
        ensure!(
            !is_sealed(&bytes),
            "{actor}{tail} is encrypted, and {}",
            match self.closed.get(&at.app) {
                Some(why) => why.as_str(),
                None => "the backup does not carry its app's data keys",
            }
        );
        Ok(bytes)
    }

    /// How many of an actor's archived `objects` are sealed: what the run says
    /// of each, once its first bytes say the same.
    pub(super) async fn sealed(
        &self,
        store: &Store,
        dp: &str,
        actor: &str,
        objects: &serde_json::Map<String, Value>,
    ) -> anyhow::Result<u64> {
        let mut sealed = 0;
        for (tail, object) in objects {
            let first = first_bytes(store, dp, object).await?;
            is_as_said(actor, tail, object, &first)?;
            sealed += u64::from(is_sealed(&first));
        }
        Ok(sealed)
    }

    /// Accounts for objects that an earlier run read and archived, and this
    /// one does not read again: what they are sealed under must still open.
    /// The earlier run says what that is, so this reads nothing but the data
    /// keys, and one that is gone is found by the first object under it.
    /// `live` says whether the bucket still has the object.
    pub(super) async fn account(
        &self,
        at: &Address,
        reused: impl Iterator<Item = (&String, &Value, bool)>,
    ) -> anyhow::Result<()> {
        let opener = self.opener(at)?;
        for (tail, object, live) in reused {
            let place = if live {
                history::Place::Live
            } else {
                history::Place::Archive
            };
            let form = form_of(object)?;
            opener.account(at.object(tail), form, place).await?;
        }
        Ok(())
    }

    /// How `app` stood when it was looked at, if it is encrypted.
    pub(super) async fn stands(&self, app: &str) -> Option<Current> {
        self.openers.get(app)?.stands().await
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

/// The database that runs keep in the cache for the actor under `prefix`.
pub(super) fn replayed(cache: &std::path::Path, prefix: &str) -> PathBuf {
    cache.join(format!("{}.db", digest(prefix.as_bytes())))
}

/// Whether an object says that it is sealed, whatever its form or its length.
pub(super) fn is_sealed(bytes: &[u8]) -> bool {
    says_sealed(&peek(bytes))
}

pub(super) fn says_sealed(form: &Result<Form, wasmkeep_server::sealed::SealedError>) -> bool {
    use wasmkeep_server::sealed::SealedError;
    matches!(
        form,
        Ok(Form::Sealed { .. }) | Err(SealedError::LaterForm(_) | SealedError::CutShort(_))
    )
}

/// Why the history of run `id` is not opened, for a command that restores it.
pub(super) fn of_the_run(id: &str, e: anyhow::Error) -> anyhow::Error {
    match e.downcast_ref() {
        Some(history::Error::NeedsKey { .. }) => anyhow::anyhow!(
            "backup run {id}: {e}. Give that key's file with --secrets-key, or with \
             --from-secrets-key if the target's nodes hold another"
        ),
        _ => e.context(format!("backup run {id}")),
    }
}

/// Whether an object starts as the run says that it does. One that is neither
/// plain nor sealed is left to the checks.
fn is_as_said(actor: &str, tail: &str, object: &Value, first: &[u8]) -> anyhow::Result<()> {
    let said = form_of(object).with_context(|| format!("{actor}{tail}"))?;
    let found = peek(first);
    let same = match &found {
        Ok(form) => *form == said,
        Err(_) => !is_sealed(first) && said == Form::Plain,
    };
    let shown = |form| match form {
        Form::Plain => "not encrypted".to_owned(),
        Form::Sealed { number, id } => format!("encrypted under data key {number} (id {id})"),
    };
    ensure!(
        same,
        "{actor}{tail}: the backup says that it is {}, and the object: {}",
        shown(said),
        found.map_or_else(|e| e.to_string(), shown)
    );
    Ok(())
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
pub(super) async fn first_bytes(
    store: &Store,
    dp: &str,
    object: &Value,
) -> anyhow::Result<bytes::Bytes> {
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
        is_as_said(prefix, tail, object, &bytes)?;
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

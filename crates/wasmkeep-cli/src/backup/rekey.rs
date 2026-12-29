//! What a restore does so that its target is encrypted as it must be
//! (ADR 0051, section 7), and refuses when it could not.
//!
//! In this order, whatever `--deploy` says:
//!
//! 1. [`Plan::check`] reads how the target stands and what the run holds, and
//!    refuses everything that can be refused. It writes nothing, and comes
//!    before the fence.
//! 2. [`Plan::settle`] brings the run's data keys to the target and moves its
//!    `state-keys/current` on: after the undo backup, and before anything of
//!    the old state is removed or of the run's history is written. So history
//!    never lies there without what opens it, and a bucket that refuses these
//!    writes has lost nothing.
//! 3. [`Settled::write`] writes each object of the history: as it is, or sealed
//!    again under the current data key if the target has another key of its
//!    number, or takes that number no more.
//! 4. [`Settled::finish`], once all was read back, says `sealed-only` again
//!    where that is true and nothing can need to be undone.
//!
//! Each can be run again after any failure, and `current` never goes back:
//! what is given up or undone leaves the app's data keys where they are.

use super::reading::{self, Address, Held, Reading};
use super::*;
use object_store::ObjectStoreExt as _;
use std::sync::atomic::{AtomicU64, Ordering};
use wasmkeep_server::sealed::{DataKey, Form, ObjectName, seal};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{
    Adoption, Bring, Current, FilesUse, NoAnswer, StateKeyError, StateKeys, Turn, Use,
};
use wasmkeep_server::{StateRoot, apps};

/// The app that is restored into.
#[derive(Debug)]
pub(super) struct Target {
    store: Store,
    root: StateRoot,
    /// `TENANT/APP`.
    app: String,
    pub(super) keys: StateKeys,
    /// The secrets keys its nodes hold.
    secrets: Vec<SecretsKey>,
}

/// How the target stands.
#[derive(Debug, Default)]
pub(super) struct Stands {
    /// If it is encrypted.
    now: Option<Current>,
    /// What to warn of, if the credentials may not read that, and the app was
    /// never encrypted. A run that is encrypted does not go there.
    pub(super) unread: Option<String>,
}

/// What the run holds of the app, in the objects that are restored.
#[derive(Debug, Default)]
struct Holds {
    /// How many are sealed, by data key number.
    sealed: BTreeMap<u64, u64>,
    plain: u64,
}

/// A run, and the target it goes to.
#[derive(Debug)]
pub(super) struct Plan<'a> {
    target: &'a Target,
    /// The run's data keys; `None`: the app is not encrypted there.
    held: Option<&'a Held>,
    run: &'a str,
    holds: Holds,
    needed: BTreeSet<u64>,
    files: &'a files::Needs,
    archive: files::Archive<'a>,
    /// The target is not where the run was made.
    copy: bool,
    /// Where the run was made, and the target, as they are compared.
    places: [String; 2],
}

/// A target that is ready for the run's history.
#[derive(Debug)]
pub(super) struct Settled<'a> {
    plan: &'a Plan<'a>,
    /// Reads the target as its nodes will.
    pub(super) opener: history::Opener,
    /// What a run with data keys brought, and how the target stands now.
    adopted: Option<(Adoption, Current, DataKey)>,
    /// How the target stood then, whatever the run brought.
    stood: Option<Current>,
    again: AtomicU64,
}

impl Target {
    pub(super) fn new(
        store: &Store,
        tp: &str,
        (tenant, app): &(String, String),
        secrets: Vec<SecretsKey>,
    ) -> Self {
        Self {
            store: Arc::clone(store),
            root: StateRoot::new(tp, tenant, app),
            app: format!("{tenant}/{app}"),
            keys: StateKeys::new(Arc::clone(store), tp, tenant, app),
            secrets,
        }
    }

    fn opener(&self) -> history::Opener {
        history::Opener::new(&self.store, &self.root, self.secrets.clone())
    }

    /// The credentials may not read how the app stands: an app that was never
    /// encrypted is restored all the same.
    async fn unread(&self) -> anyhow::Result<Stands> {
        let app = &self.app;
        let unread = self.keys.unread().await;
        let unread =
            unread.with_context(|| format!("whether {app} is encrypted in the target bucket"))?;
        let unread = unread.plain(app).map_err(anyhow::Error::msg)?;
        Ok(Stands {
            now: None,
            unread: Some(unread),
        })
    }

    /// Reads the target as its nodes do: one whose data keys folder may not be
    /// read, as an app that is not encrypted.
    async fn reader(&self) -> anyhow::Result<history::Opener> {
        let mut opener = self.opener();
        if let Err(history::Error::Denied(_)) = opener.look().await {
            opener = history::Opener::new(&self.store, &self.root, Vec::new());
        }
        opener.look().await?;
        Ok(opener)
    }

    /// How the app stands in the target. Reads only. Any doubt is an error: a
    /// restore that took an encrypted app for another would write plain history
    /// into it.
    pub(super) async fn stands(&self) -> anyhow::Result<Stands> {
        let app = &self.app;
        // Without a key, a listing too: `current` alone may be gone.
        if self.secrets.is_empty() {
            match self.keys.current().await {
                Ok(_) => {}
                Err(StateKeyError::Bucket(NoAnswer::Denied { .. })) => return self.unread().await,
                Err(StateKeyError::Bucket(e)) => {
                    bail!("whether {app} is encrypted in the target bucket is not known: {e}")
                }
                Err(e) => bail!("{app} is encrypted in the target bucket, or was: {e}"),
            }
        }
        let opener = self.opener();
        match opener.look().await {
            Ok(_) if opener.denied().await.is_some() => self.unread().await,
            Err(history::Error::Denied(_)) => self.unread().await,
            Ok(_) => Ok(Stands {
                now: opener.stands().await,
                unread: None,
            }),
            Err(e @ history::Error::NeedsKey { .. }) => bail!(
                "{app} is encrypted in the target bucket: {e}. Give the file of the key that its \
                 nodes hold with --secrets-key"
            ),
            Err(history::Error::Refused(why)) => {
                bail!("{app} is encrypted in the target bucket, or was: {why}")
            }
            Err(e) => {
                bail!("whether {app} is encrypted in the target bucket is not known: {e}")
            }
        }
    }

    /// Refuses to replace the state of an app whose data keys are lost: the
    /// backup that is made of it first could not open it. For one that nothing
    /// says is encrypted, one object of its history may.
    pub(super) async fn refuse_lost_keys(&self) -> anyhow::Result<Stands> {
        let stands = self.stands().await?;
        // An unread one was looked at that way.
        if stands.now.is_some() || stands.unread.is_some() {
            return Ok(stands);
        }
        let app = &self.app;
        let sample = self.keys.sample().await;
        let sample =
            sample.with_context(|| format!("whether {app} is encrypted in the target bucket"))?;
        match sample {
            Some((object, form)) if reading::says_sealed(&form) => bail!(
                "{app} is encrypted in the target bucket, by {object}, and nothing says so: its \
                 data keys, or its state-keys/current, are missing. A restore in place first backs \
                 up the state it replaces, and cannot open it. Restore into another prefix, or \
                 bring the app's formats/{app}/state-keys/ back first"
            ),
            _ => Ok(stands),
        }
    }
}

impl<'a> Plan<'a> {
    /// `run` is the run's id, `actors` the manifests to restore, and `places`
    /// where the run was made and where the target is: one address, bucket and
    /// prefix is one place, whatever answers there. `archive` is where the run lies.
    pub(super) fn new(
        target: &'a Target,
        reading: &'a Reading,
        run: &'a str,
        places: [String; 2],
        actors: impl Iterator<Item = anyhow::Result<Value>>,
        files: &'a files::Needs,
        archive: files::Archive<'a>,
    ) -> anyhow::Result<Self> {
        let mut holds = Holds::default();
        for actor in actors {
            let actor = actor?;
            for tail in restore::plan_of(&actor)? {
                match reading::form_of(&actor["objects"][tail])? {
                    Form::Plain => holds.plain += 1,
                    Form::Sealed { number, .. } => *holds.sealed.entry(number).or_default() += 1,
                }
            }
        }
        let held = reading.held(&target.app);
        ensure!(
            held.is_some() || holds.sealed.is_empty(),
            "backup run {run} holds encrypted history of {}, and not its data keys",
            target.app
        );
        Ok(Self {
            target,
            held,
            run,
            needed: holds
                .sealed
                .keys()
                .chain(files.sealed.keys())
                .copied()
                .collect(),
            files,
            archive,
            holds,
            copy: places[0] != places[1],
            places,
        })
    }

    /// Whether the target may be written to as the run needs, and what that
    /// changes for it. Reads only: the target, and for one that encrypts its files the beginning of
    /// those of a run from before it was said.
    pub(super) async fn check(&self) -> anyhow::Result<Option<Adoption>> {
        let (app, run) = (&self.target.app, self.run);
        let Stands {
            now: stands,
            unread,
        } = self.target.stands().await?;
        if self.holds.plain > 0 && stands.is_some_and(|now| now.used == Use::SealedOnly) {
            bail!(
                "{app} takes only encrypted history in the target bucket (it is `sealed-only`), \
                 and {} objects of backup run {run} are not encrypted: it was made before the app \
                 was converted. Restore it into another prefix, and encrypt the app there",
                self.holds.plain
            );
        }
        // One that takes encrypted files only refuses each in the clear, below.
        let files = stands.and_then(|now| now.files);
        if files.is_some_and(|files| files.used == FilesUse::Sealed)
            && let Some(rel) = self.files.marked(&self.archive).await?
        {
            bail!(
                "{app} encrypts its files in the target bucket, and {rel} of backup run {run}, from \
                 before that, begins as an encrypted one does and is none: no node would open it. \
                 Restore the run into another prefix"
            );
        }
        let Some(held) = self.held else {
            let only = files.is_some_and(|files| files.used == FilesUse::SealedOnly);
            self.takes_plain(!only)?;
            return Ok(None);
        };
        if unread.is_some() {
            let missing = self.target.keys.rights().await?.missing("");
            bail!(
                "{app} is encrypted in backup run {run}, and is restored encrypted. {}",
                missing.unwrap_or_else(|| "Run the command again".into())
            );
        }
        ensure!(
            !self.target.secrets.is_empty(),
            "{app} is encrypted in backup run {run}, and is restored encrypted: give the file of \
             the secrets key that the target's nodes hold with --secrets-key"
        );
        let planned = self
            .target
            .keys
            .plan_adoption(&self.target.secrets, self.bring(held));
        let adoption = planned.await.map_err(|e| self.refused(&e))?;
        // History can be sealed again. Files keep their bytes.
        for (&number, rel) in &self.files.sealed {
            ensure!(
                adoption.takes_file(Some(number)),
                "the file {rel} of backup run {run} is encrypted under data key {number}, which \
                 {app} does not take in the target: it has another key of that number, or was \
                 created again since. Restore into another prefix"
            );
        }
        self.takes_plain(adoption.takes_file(None))?;
        Ok(Some(adoption))
    }

    /// Refuses files in the clear for a target that takes none.
    fn takes_plain(&self, takes: bool) -> anyhow::Result<()> {
        let (app, run) = (&self.target.app, self.run);
        if let Some(rel) = self.files.plain.as_ref().filter(|_| !takes) {
            bail!(
                "{app} takes only encrypted files in the target bucket, and backup run {run} holds \
                 files in the clear ({rel} is one): it is from before the app was encrypted. \
                 Restore it into another prefix"
            );
        }
        Ok(())
    }

    fn bring<'b>(&'b self, held: &'b Held) -> Bring<'b> {
        Bring {
            run: &held.keys,
            opens: &held.secrets,
            needed: &self.needed,
            copy: self.copy,
        }
    }

    fn refused(&self, e: &StateKeyError) -> anyhow::Error {
        let more = match e {
            StateKeyError::Uncovered { .. } => {
                ". Give both files with --secrets-key, or end the change of secrets key first with \
                 `wasmkeep secrets rotate-key --finish`"
            }
            StateKeyError::Retired(_) => {
                ". Give the one that was kept with --secrets-key, and this one with \
                 --from-secrets-key if the backup needs it"
            }
            _ => "",
        };
        anyhow::anyhow!(
            "the data keys of {} in backup run {} cannot be brought to the target: {e}{more}",
            self.target.app,
            self.run
        )
    }

    /// Whether nodes that read what an encrypted app is made of are all that
    /// can serve the target once its floor is `raise`, or what it is now: the
    /// gate of whoever encrypts an app (ADR 0043, section 2). Which nodes are
    /// live is told at `now_ms`. Reads only.
    pub(super) async fn gate(
        &self,
        app: &apps::AppRef,
        raise: Option<wasmkeep_cluster::app_format::floor::Minor>,
        now_ms: u64,
    ) -> anyhow::Result<()> {
        use wasmkeep_cluster::upgrade;
        if self.held.is_none() {
            return Ok(());
        }
        let readers = app.readers_at(now_ms).await?;
        let floor = raise.map_or_else(|| readers.floor().clone(), |floor| Ok(Some(floor)));
        let sealed = (!self.files.sealed.is_empty()).then_some("wasmkeep-sealed 2");
        let forms = ["wasmkeep-state-key 1", "wasmkeep-sealed 1"];
        for form in forms.into_iter().chain(sealed) {
            let row = upgrade::format(form).context("no gate for a form of encrypted state")?;
            let blocked = upgrade::gate(row, floor.clone(), readers.live());
            blocked.with_context(|| {
                format!(
                    "{} is encrypted in backup run {}, and its target cannot serve that",
                    self.target.app, self.run
                )
            })?;
        }
        Ok(())
    }

    /// What the operator is told before anything is changed.
    pub(super) fn notes(&self, adoption: Option<&Adoption>) -> Vec<String> {
        let (app, run) = (&self.target.app, self.run);
        let mut notes = Vec::new();
        let Some(adoption) = adoption else {
            return notes;
        };
        if !adoption.takes_file(None)
            && let Some(refused) = self.files.says_refused(app)
        {
            notes.push(format!("WARNING: {refused}"));
        }
        let [source, target] = &self.places;
        notes.push(if self.copy {
            format!(
                "NOTE: backup run {run} was made from {source}, and this restores it into \
                 {target}: {app} there is a copy, and encrypts under a data key of its own."
            )
        } else {
            format!(
                "NOTE: backup run {run} was made from {source}, and this restores it there: {app} \
                 is not taken for a copy, and goes on under its own data keys."
            )
        });
        if adoption.before.is_none_or(|now| now.used == Use::Unused) {
            // An older one takes the line of an app with encrypted files for corrupt.
            let release = match adoption.after.files {
                Some(_) => wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE,
                None => wasmkeep_cluster::upgrade::BACKS_UP_SEALED,
            };
            notes.push(format!(
                "NOTE: {app} is encrypted in the backup and not in the target. It is encrypted \
                 there from this restore on, for good: giving this restore up, or undoing it, does \
                 not change that. Every machine that runs `wasmkeep backup` for the target must \
                 be at {release} or later and be given the secrets key of {app}: otherwise it \
                 refuses {app}, and then completes no backup of any app it covers."
            ));
        }
        let of = |numbers: &dyn Fn(u64) -> bool| -> u64 {
            let sealed = self.holds.sealed.iter();
            sealed.filter(|(n, _)| numbers(**n)).map(|(_, n)| n).sum()
        };
        let oldest = adoption.after.oldest;
        let other = of(&|n| n >= oldest && adoption.seals_again(n));
        if other > 0 {
            notes.push(format!(
                "NOTE: {other} objects of backup run {run} are encrypted under data keys whose \
                 numbers are other keys in {app} here, since both drew keys, or are damaged here \
                 (`wasmkeep state status` tells). They are encrypted again under {app}'s own; its \
                 keys stay as they are."
            ));
        }
        let old = of(&|n| n < oldest);
        if old > 0 {
            notes.push(format!(
                "NOTE: {old} objects of backup run {run} are encrypted under data keys that {app} \
                 no longer accepts (below {}). They are encrypted again under its current one. If \
                 such a key leaked, whoever held it could have written objects like these to the \
                 archive: they are taken on the archive's word.",
                oldest
            ));
        }
        notes
    }

    /// Brings the run's data keys, once all that [`Self::check`] refuses was
    /// looked at again. For a run without any it writes nothing.
    pub(super) async fn settle(&self) -> anyhow::Result<Settled<'_>> {
        self.check().await?;
        let target = self.target;
        let adopted = match self.held {
            None => None,
            Some(held) => {
                let adopted = target.keys.adopt(&target.secrets, self.bring(held)).await;
                Some(adopted.map_err(|e| self.refused(&e))?)
            }
        };
        let opener = target.reader().await?;
        Ok(Settled {
            plan: self,
            stood: opener.stands().await,
            opener,
            adopted,
            again: AtomicU64::new(0),
        })
    }
}

impl Settled<'_> {
    /// The nodes of the target write its files in the clear again, encrypted.
    pub(super) fn files_are_converted(&self) -> bool {
        let files = self.stood.and_then(|line| line.files);
        files.is_some_and(|files| files.used == FilesUse::Sealed)
    }

    /// Writes the archived `object`, `tail` of the actor under `actor` in the
    /// run, whose bytes were read, to `path` of the target. One that is there
    /// already must be the same: the same bytes, or the same file for one that
    /// is sealed again, since no two sealings are alike. That file under a data
    /// key that the app takes no more is what this restore wrote before the line
    /// moved on: it is replaced, on the condition that it is still there.
    pub(super) async fn write(
        &self,
        reading: &Reading,
        (actor, tail): (&str, &str),
        object: &Value,
        bytes: Vec<u8>,
        path: &str,
    ) -> anyhow::Result<()> {
        let store = &self.plan.target.store;
        let key = match (reading::form_of(object)?, &self.adopted) {
            (Form::Sealed { number, .. }, Some((adoption, _, key)))
                if adoption.seals_again(number) =>
            {
                key
            }
            (Form::Sealed { number, .. }, None) => {
                bail!("{actor}{tail} is encrypted under data key {number}, which was not brought")
            }
            _ => return restore::same_or_create(store, path, bytes).await,
        };
        let at = Address::of(actor)?;
        let of = at.object(tail);
        let ltx = reading.open(actor, tail, object, bytes).await?;
        let file = digest(&ltx);
        let name = ObjectName::history(&self.plan.target.root, of.0, of.1, of.2);
        let sealed = seal(key, &name, ltx).with_context(|| format!("encrypting {path}"))?;
        if restore::create(store, path, sealed.clone())
            .await?
            .is_some()
        {
            let at = Key::parse(path)?;
            let there = store.get(&at).await?;
            let version = object_store::UpdateVersion {
                e_tag: there.meta.e_tag.clone(),
                version: there.meta.version.clone(),
            };
            let size = there.meta.size;
            ensure!(
                size <= STORED_MAX,
                "restore conflict at {path}: {size} bytes are there"
            );
            let found = there.bytes().await?;
            // By what it holds, whatever key it is under: the archive says what is right.
            let any = history::Place::Archive;
            let there = self
                .opener
                .open_read(of, found.clone(), OBJECT_MAX, any)
                .await;
            let there = there.with_context(|| format!("restore conflict at {path}"))?;
            ensure!(
                digest(&there) == file,
                "restore conflict at {path}: another object is there"
            );
            let live = history::Place::Live;
            let taken = self.opener.open_read(of, found, OBJECT_MAX, live).await;
            if taken.is_err() {
                let options = PutOptions {
                    mode: PutMode::Update(version),
                    ..PutOptions::default()
                };
                let again = store.put_opts(&at, sealed.into(), options);
                again.await.with_context(|| {
                    format!("{path}: encrypting again what this restore wrote there before")
                })?;
            }
        }
        self.again.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The last step of a restore whose every actor was read back: an app
    /// restored into an empty root takes plain history no more, if it did not
    /// where the run was made and the run holds none. In place it never does,
    /// since the run that undoes this may hold some. Returns what to say.
    ///
    /// Refused if the app stands otherwise than when the first object was
    /// written: a `--finish` that had read the history before may have moved it
    /// beside this restore, and nodes would never read again what it brought.
    /// `undo`: the run that brings back what this one replaced.
    pub(super) async fn finish(
        &self,
        in_place: bool,
        undo: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let app = &self.plan.target.app;
        let stands = self.plan.target.reader().await?.stands().await;
        // How far a conversion of the app's files is says nothing of what the app takes.
        let takes = |line: Option<Current>| {
            line.map(|line| Current {
                turn: Turn::default(),
                ..line
            })
        };
        if takes(stands) != takes(self.stood) {
            let shown = |line: Option<Current>| {
                line.map_or_else(
                    || "not encrypted".into(),
                    |line| format!("`{}`", line.shown()),
                )
            };
            let back = undo.map_or_else(
                || "let the app go with --abort".to_owned(),
                |undo| {
                    format!(
                        "restore backup run {undo} with --in-place --deploy backup: the app is as \
                         before this restore then"
                    )
                },
            );
            bail!(
                "{app} was {} when this restore began to write, and is {} now: another command, \
                 such as `wasmkeep state seal --finish`, changed that meanwhile, and the app may \
                 no longer take what was restored. The restore still holds {app}: no node serves \
                 it. Run the same command again: it checks all of it against that. If it is \
                 refused, {back}",
                shown(self.stood),
                shown(stands)
            );
        }
        let plain = self.plan.holds.plain;
        let mut says = Vec::new();
        let again = self.again.load(Ordering::Relaxed);
        if again > 0 {
            says.push(format!("{again} objects of {app} were encrypted again."));
        }
        let finish = format!(
            "`wasmkeep state seal --finish --app {app}` ends that, once it has checked the history"
        );
        if let Some((adoption, now, _)) = &self.adopted
            && let now = stands.as_ref().unwrap_or(now)
            && adoption.run.used == Use::SealedOnly
            && now.used == Use::Sealed
        {
            if !in_place && plain == 0 {
                let to = Current {
                    used: Use::SealedOnly,
                    ..*now
                };
                let keys = &self.plan.target.keys;
                keys.advance(&self.plan.target.secrets, *now, to).await?;
            } else {
                says.push(format!(
                    "{app} is now `sealed`, and no longer `sealed-only` as it was in the \
                     backup: plain history is read again. {finish}."
                ));
            }
        }
        // Said again, below all that a long restore printed.
        if let Some((adoption, ..)) = &self.adopted
            && !adoption.takes_file(None)
            && let Some(refused) = self.plan.files.says_refused(app)
        {
            says.push(format!("WARNING: {refused}"));
        }
        if plain > 0 && self.opener.stands().await.is_some() {
            says.push(format!(
                "{plain} objects of {app} are NOT encrypted: the backup is from before the app was \
                 converted. They stay readable to whoever can read the bucket until they are \
                 converted. {finish}."
            ));
        }
        Ok(says)
    }
}

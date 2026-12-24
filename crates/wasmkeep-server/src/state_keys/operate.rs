//! What an operator does to an app's data keys: opting in, rotating, and
//! writing a lost `current` again
//! ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! sections 7 and 8).
//!
//! Nothing here reads a terminal, prints, or asks: what a command shows is in
//! what it returns, so a node can call the same code.
//!
//! All of it refuses until [`STATE_SEALING_BUILT`], before it reads or writes
//! anything. What is still to be built before that turns:
//!
//! - asking the nodes. A heartbeat says which secrets keys a node holds, the
//!   data keys it opened and the furthest `current` it saw
//!   (`wasmkeep_cluster::sealed_state`), not yet which one it seals under, and
//!   nothing here reads it. Until then, everything here takes a live node for
//!   one that is not ready, or that saw a later line, and refuses beside it.
//!   A command that waits for the nodes writes the app's change marker again
//!   while it does: of an app that is not sealed they read `current` only when
//!   the marker moved. Once it reads them: a
//!   rewrite runs beside live nodes, is also allowed over an
//!   authentic line that is [behind](Current::is_behind) what a live node saw,
//!   and writes the highest of each field that live nodes report, `sealed-only`
//!   included, which the oldest number given may raise and not lower; and every
//!   other writer of `current` refuses a line that is behind;
//! - `state seal`'s refusal of an app whose version uses files, unless told
//!   that they stay plain;
//! - the passes that seal old history again, and both `--finish`.

use std::fmt::Write as _;
use std::sync::Arc;

use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, UpdateVersion};
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::upgrade::{
    self, Blocked, STATE_SEALING_BUILT, STATE_SEALING_RELEASE, this_minor,
};

use super::{
    CURRENT, Current, History, Line, NONE, PAUSE, Report, SENDS, Standing, StateKeyError,
    StateKeys, Use, answered,
};
use crate::apps::{AppRef, DeployError, Readers};
use crate::sealed::DataKey;
use crate::secrets::SecretsKey;

/// Objects looked at before a first key is drawn: see [`Operator::seal`].
const SAMPLE: usize = 1000;

/// Why an operation on an app's data keys was refused or stopped. Never
/// holds a key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OperateError {
    /// This build does not seal state yet.
    #[error(
        "encrypting an app's state arrives with WasmKeep {release}: this version cannot serve a \
         sealed app, so it does not make one. Nothing was read or written"
    )]
    NotBuilt {
        /// The release that does.
        release: Minor,
    },
    /// The app is deleted or being restored, this build may not write to it,
    /// or the bucket did not answer about it.
    #[error("{0}; nothing written")]
    App(String),
    /// The app's floor or a live node does not read what would be written.
    #[error("{0}; nothing written")]
    Gate(#[from] Blocked),
    /// Live nodes that do not say what they hold, nor what they saw.
    #[error(
        "live nodes of the app do not say which secrets keys they hold, nor the last \
         state-keys/current they saw: {}. One without the key, or that saw a later line, would \
         refuse the app, so stop them first; what was asked is not done, and can be run again",
        .0.join(", ")
    )]
    NodesNotAsked(Vec<String>),
    /// Live nodes whose credentials may not read the app's data keys.
    #[error(
        "live nodes of the app may not read whether it is encrypted: {}. Give their credentials \
         GET and LIST on {folder} (without LIST, S3 refuses to say that an object is not there), \
         or stop them; what was asked is not done, and can be run again",
        .nodes.join(", ")
    )]
    NodesDenied {
        /// Their ids.
        nodes: Vec<String>,
        /// The app's `state-keys/`.
        folder: String,
    },
    /// A node came, or changed, between the first check and the one after the
    /// app's floor was marked.
    #[error(
        "{why}. The app is not encrypted, and is served as before. But {floor} says now that it \
         may be, and that stays: a node that may not read the app's state-keys/ refuses the app \
         from now on, and no other node does; a `wasmkeep` too old to know of it backs the app \
         up no more. Put right what is named above and run `wasmkeep state seal` again: it goes \
         on from there"
    )]
    Marked {
        /// What was found.
        why: String,
        /// The object that was marked.
        floor: String,
    },
    /// Its history holds sealed objects, and it has no data key.
    #[error(
        "the app has no data key, and its history holds an object sealed under one: {0}. Its data \
         keys are lost, or were under this app's formats/.../state-keys/ and are gone. Another key \
         drawn now would take their number, and they could not be put back: bring them back from \
         a backup or from a version the bucket kept. Nothing written"
    )]
    KeysLost(String),
    /// The app's secrets key is being changed, and not every one was given.
    #[error(
        "the app's data key is also wrapped under secrets key {}, which was not given: a node or \
         an operator that holds only that one could not read what is sealed next. While the \
         secrets key is being changed, give both key files (--secrets-key twice), until `wasmkeep \
         secrets rotate-key --finish` has removed the copies under the old one. The current data \
         key is unchanged",
        .0.join(", ")
    )]
    EverySecretsKey(Vec<String>),
    /// Nothing to rotate or to write again.
    #[error("the app has no data key: it is not sealed. Nothing written")]
    NotSealed,
    /// The line is there and authentic.
    #[error(
        "state-keys/current is there and is authentic (data key {}, oldest accepted {}, use {}): \
         there is nothing to write again. Nothing written",
        .0.number, .0.oldest, .0.used.word()
    )]
    LineIsRight(Current),
    /// A first key is being drawn, or its command died.
    #[error(
        "state-keys/current is `none` and no object is sealed: the app never was. Run `wasmkeep \
         state seal`; nothing written"
    )]
    NeverSealed,
    /// None of the secrets keys given opens a data key.
    #[error("none of the app's data keys opens with the secrets keys given: {0}. Nothing written")]
    NoKeyOpens(String),
    /// There is a higher data key that the operator lacks.
    #[error(
        "data key {number} is higher than {highest}, the highest that opens, and {why}. Going on \
         below it would split the history: find what opens it first. Nothing written"
    )]
    HigherKey {
        /// The number.
        number: u64,
        /// The highest that opens.
        highest: u64,
        /// What says that it was in use.
        why: String,
    },
    /// The oldest number given is above the current one.
    #[error("--oldest {oldest} is above the current data key, {number}. Nothing written")]
    OldestTooHigh {
        /// What was given.
        oldest: u64,
        /// The number to be current.
        number: u64,
    },
    /// History is sealed under a number below the oldest given.
    #[error(
        "{objects} object(s) of the history are sealed under a number below {oldest}: with it as \
         the oldest accepted, they can never be read again, and it never goes down. If they are \
         not the app's own (put there with a leaked key), give them up with \
         --give-up-older-objects. \
         Nothing written"
    )]
    OlderObjects {
        /// The number given.
        oldest: u64,
        /// How many objects are sealed under a lower one.
        objects: u64,
    },
    /// The history holds plain objects, and plain history would be refused.
    #[error(
        "{0} object(s) of the history are plain, or cannot be read: with --sealed-only they would \
         be refused. Write the line without it. Nothing written"
    )]
    PlainObjects(u64),
    /// The bucket or a data key.
    #[error(transparent)]
    Keys(#[from] StateKeyError),
}

impl OperateError {
    /// The same, after the mark was written.
    fn after_mark(self, floor: String) -> Self {
        let why = match self {
            Self::App(why) => why,
            Self::Gate(why) => why.to_string(),
            e => e.to_string(),
        };
        Self::Marked { why, floor }
    }
}

impl From<DeployError> for OperateError {
    fn from(e: DeployError) -> Self {
        Self::App(e.to_string())
    }
}

/// What [`Operator::seal`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    /// The line now.
    pub current: Current,
    /// It said so before: nothing was changed.
    pub already: bool,
}

/// What [`Operator::rotate`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rotated {
    /// The data key number before.
    pub from: u64,
    /// The one new objects are sealed under now.
    pub to: u64,
}

/// A `current` to write again, and all that is known about it: made by
/// [`Operator::plan_rewrite`], shown to the operator, and written by
/// [`Operator::rewrite`].
#[derive(Debug, Clone)]
pub struct Rewrite {
    /// What is there of the keys.
    pub report: Report,
    /// What the history is sealed under.
    pub history: History,
    /// The number to make current: the highest whose key opens.
    pub number: u64,
    /// Higher numbers that were reserved and never used.
    pub never_used: Vec<u64>,
    /// The object there now, to write on that condition; `None`: absent.
    version: Option<UpdateVersion>,
}

/// What only the operator knows of a lost line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lost {
    /// The oldest data key number that is accepted.
    pub oldest: u64,
    /// Also if objects of the history are sealed under a lower one: they can
    /// never be read again.
    pub give_up_older: bool,
    /// It said `sealed-only`: plain history is refused.
    pub sealed_only: bool,
}

/// An operator of one app's data keys.
#[derive(Debug, Clone)]
pub struct Operator {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    tenant: String,
    app: String,
    keys: StateKeys,
    /// Whether this build seals state, and its minor version (`None`: the
    /// build's own). Fields so that the tests can be a release that does.
    built: bool,
    this: Option<Minor>,
}

impl Operator {
    /// Of app `tenant/app` under the bucket key prefix `prefix`.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str, tenant: &str, app: &str) -> Self {
        Self {
            keys: StateKeys::new(Arc::clone(&store), prefix, tenant, app),
            store,
            prefix: prefix.trim_matches('/').to_owned(),
            tenant: tenant.to_owned(),
            app: app.to_owned(),
            built: STATE_SEALING_BUILT,
            this: None,
        }
    }

    /// The same, as a `wasmkeep` of `minor` that seals state: for this
    /// crate's tests only, so that no command can.
    #[cfg(test)]
    pub(crate) fn with_built(mut self, minor: Minor) -> Self {
        (self.built, self.this) = (true, Some(minor));
        self
    }

    /// Refuses until the release that seals state. It reads nothing.
    ///
    /// # Errors
    /// [`OperateError::NotBuilt`].
    pub fn check_built(&self) -> Result<(), OperateError> {
        if self.built {
            Ok(())
        } else {
            Err(OperateError::NotBuilt {
                release: STATE_SEALING_RELEASE,
            })
        }
    }

    /// Whether this build may write to the app's data keys now: it seals
    /// state, the app is neither deleted nor being restored, and its floor
    /// and every live node of it read both forms.
    async fn check_app(&self) -> Result<Readers, OperateError> {
        self.check_built()?;
        let store = Arc::clone(&self.store);
        AppRef::new(store, &self.prefix, &self.tenant, &self.app)
            .check_not_deleted()
            .await?;
        let store = Arc::clone(&self.store);
        let readers = Readers::read(store, &self.prefix, &self.tenant, &self.app).await?;
        self.this
            .map_or_else(this_minor, Ok)
            .and_then(|this| readers.writer(this))
            .map_err(OperateError::App)?;
        // Before the word that they do not announce for it: what to do.
        let denied = |node: &&wasmkeep_cluster::membership::NodeInfo| {
            let said = node.sealed_state.as_ref();
            said.is_some_and(|said| said.unread.is_some())
        };
        let nodes: Vec<_> = readers.live().filter(denied).collect();
        if !nodes.is_empty() {
            return Err(OperateError::NodesDenied {
                nodes: nodes.iter().map(|node| node.id.clone()).collect(),
                folder: format!("{}/", self.keys.base()),
            });
        }
        for form in [super::FORMAT, "wasmkeep-sealed 1"] {
            let row = upgrade::format(form)
                .ok_or_else(|| OperateError::App(format!("no gate for {form}")))?;
            readers.gate(row)?;
        }
        Ok(readers)
    }

    /// [`Self::check_app`], and that every live node holds a secrets key that
    /// opens the data key. None can say so yet, so none may be live.
    async fn check_nodes(&self) -> Result<(), OperateError> {
        let readers = self.check_app().await?;
        let live: Vec<_> = readers.live().map(|node| node.id.clone()).collect();
        if live.is_empty() {
            Ok(())
        } else {
            Err(OperateError::NodesNotAsked(live))
        }
    }

    /// Seals the app from now on: draws its first data key if it has none,
    /// wrapped under each of `secrets`, and moves the line to `sealed`. Safe
    /// to run again: it goes on from the line it finds.
    ///
    /// Before a first key is drawn it looks at up to [`SAMPLE`] objects of the
    /// history. A sealed one there means that the app had data keys and lost
    /// them all, and a new one would take the number of one that a backup may
    /// still hold.
    ///
    /// The nodes are asked twice. A node writes its lease and then reads the
    /// app's floor; this marks the floor and then lists the nodes. So a node that
    /// may not read `state-keys/` finds the mark, or is found here, and none
    /// begins to serve in the clear an app that is encrypted.
    ///
    /// Whether the secrets key is backed up, and whether an older version makes
    /// the backups, are the caller's to ask.
    ///
    /// # Errors
    /// Up to the last write the app goes on in the clear, whatever is said.
    /// [`OperateError::Marked`] says what a mark that is left does.
    pub async fn seal(&self, secrets: &[SecretsKey]) -> Result<Sealed, OperateError> {
        self.check_built()?;
        // An app that is sealed already, by a line that is authentic: nothing is
        // left to do but to put back a mark that is missing. Before the nodes are
        // asked: one that may not read the line, and serves the app in the clear
        // for want of that mark, would stop its own repair.
        if let Ok(Some((current, _))) = self.keys.read_current(secrets).await
            && current.used > Use::Unused
        {
            self.keys.mark().await?;
            self.keys.announce().await?;
            return Ok(Sealed {
                current,
                already: true,
            });
        }
        self.check_nodes().await?;
        if self.keys.current().await?.is_none() {
            let history = self.keys.history(Some(SAMPLE)).await?;
            if let Some(under) = history.sealed.into_values().next() {
                return Err(OperateError::KeysLost(under.example));
            }
        }
        self.keys.first(secrets).await?;
        let (from, _) = self
            .keys
            .read_current(secrets)
            .await?
            .ok_or(StateKeyError::Moved(None))?;
        self.keys.mark().await?;
        // Another command sealed it meanwhile.
        if from.used != Use::Unused {
            return Ok(Sealed {
                current: from,
                already: true,
            });
        }
        // This check is the one that counts: a node that does not know data
        // keys harms nothing up to here, and would write plain history after.
        let floor = self
            .keys
            .under_prefix(&floor::relative_key(&self.tenant, &self.app));
        let checked = self.check_nodes().await;
        checked.map_err(|e| e.after_mark(floor.to_string()))?;
        let current = Current {
            used: Use::Sealed,
            ..from
        };
        self.keys.advance(secrets, from, current).await?;
        Ok(Sealed {
            current,
            already: false,
        })
    }

    /// Draws the app's next data key, wrapped under each of `secrets`, and
    /// makes it the one new objects are sealed under. The keys before it stay,
    /// and so does what is sealed under them. `from`: only if that number is
    /// current, for a caller that decided on what it read; of several at once
    /// one rotates, and the others are told that `current` moved.
    ///
    /// # Errors
    /// The current key stays as it was, but after a failed announcement,
    /// which says so.
    pub async fn rotate(
        &self,
        secrets: &[SecretsKey],
        from: Option<u64>,
    ) -> Result<Rotated, OperateError> {
        self.check_nodes().await?;
        let (line, _) = self
            .keys
            .read_current(secrets)
            .await?
            .ok_or(OperateError::NotSealed)?;
        let from = from.unwrap_or(line.number);
        let next: DataKey = self.keys.rotate(secrets, from).await.map_err(|e| match e {
            StateKeyError::Uncovered { missing, .. } => OperateError::EverySecretsKey(missing),
            e => e.into(),
        })?;
        Ok(Rotated {
            from,
            to: next.number(),
        })
    }

    /// What writing the app's lost or damaged `current` again would do. It
    /// writes nothing. `now_ms`: for the ages it shows.
    ///
    /// # Errors
    /// Refused if the line is there and authentic, if no data key opens, or
    /// if a higher one than those that open was in use.
    pub async fn plan_rewrite(
        &self,
        secrets: &[SecretsKey],
        now_ms: u64,
    ) -> Result<Rewrite, OperateError> {
        self.check_nodes().await?;
        // First: the write is refused if anything changes from here on.
        let version = self.keys.version_of_current().await?;
        let history = self.keys.history(None).await?;
        let report = self
            .keys
            .report(secrets, Some(history.clone()), now_ms)
            .await?;
        match &report.standing {
            Standing::Line {
                line,
                unchecked: None,
            } => return Err(OperateError::LineIsRight(*line)),
            Standing::NoKeys => {
                return Err(match history.sealed.into_values().next() {
                    Some(under) => OperateError::KeysLost(under.example),
                    None => OperateError::NotSealed,
                });
            }
            Standing::Drawing if history.sealed.is_empty() => {
                return Err(OperateError::NeverSealed);
            }
            // Its data key is under a secrets key that was not given: the
            // rule on higher numbers, below, names it.
            Standing::Line { .. } | Standing::Drawing | Standing::Broken { .. } => {}
        }

        let mut highest = None;
        let mut failed = std::collections::BTreeMap::new();
        for &number in report.numbers.keys().rev() {
            match answered(self.keys.read(secrets, number).await)? {
                Ok(key) => {
                    highest = Some(key.number());
                    break;
                }
                Err(StateKeyError::Unwrapped(_)) => {}
                Err(e) => drop(failed.insert(number, e.to_string())),
            }
        }
        let highest = highest.ok_or_else(|| {
            OperateError::NoKeyOpens(if failed.is_empty() {
                "there is no wrapped copy at all".into()
            } else {
                failed.values().cloned().collect::<Vec<_>>().join("; ")
            })
        })?;
        let higher = |number, why| {
            Err(OperateError::HigherKey {
                number,
                highest,
                why,
            })
        };
        if let Some((&number, under)) = history.sealed.range(highest + 1..).next_back() {
            let why = format!(
                "{} object(s) of the history are sealed under it (one is {})",
                under.count(),
                under.example
            );
            return higher(number, why);
        }
        let mut never_used = Vec::new();
        for (&number, one) in report.numbers.range(highest + 1..) {
            if one.copies.is_empty() {
                never_used.push(number);
                continue;
            }
            let ids: Vec<_> = one.copies.keys().map(String::as_str).collect();
            let why = format!(
                "it has a copy under secrets key {} ({})",
                ids.join(", "),
                failed.get(&number).map_or("not read", String::as_str)
            );
            return higher(number, why);
        }
        Ok(Rewrite {
            number: highest,
            never_used,
            report,
            history,
            version,
        })
    }

    /// Writes the line that `plan` found, with what the operator says that it
    /// said.
    ///
    /// # Errors
    /// [`StateKeyError::Moved`] if `current` changed since the plan.
    pub async fn rewrite(
        &self,
        secrets: &[SecretsKey],
        plan: &Rewrite,
        lost: Lost,
    ) -> Result<Current, OperateError> {
        plan.check(lost)?;
        self.check_nodes().await?;
        let current = Current {
            number: plan.number,
            oldest: lost.oldest,
            used: if lost.sealed_only {
                Use::SealedOnly
            } else {
                Use::Sealed
            },
        };
        let version = plan.version.clone();
        self.keys.write_again(secrets, current, version).await?;
        Ok(current)
    }
}

impl Rewrite {
    /// Whether `lost` can be written.
    ///
    /// # Errors
    /// Why not.
    pub fn check(&self, lost: Lost) -> Result<(), OperateError> {
        let oldest = lost.oldest;
        if oldest > self.number {
            return Err(OperateError::OldestTooHigh {
                oldest,
                number: self.number,
            });
        }
        let objects = self.history.below(oldest);
        if objects > 0 && !lost.give_up_older {
            return Err(OperateError::OlderObjects { oldest, objects });
        }
        let plain = self.history.plain + self.history.unreadable;
        if lost.sealed_only && plain > 0 {
            return Err(OperateError::PlainObjects(plain));
        }
        Ok(())
    }

    /// What an operator must know before the line is written, several lines.
    #[must_use]
    pub fn to_text(&self) -> String {
        let mut out = self.report.to_text();
        let _ = writeln!(out, "The line to write names data key {}.", self.number);
        for number in &self.never_used {
            let _ = writeln!(
                out,
                "Data key {number} is higher and was only reserved: no object names it, so it was \
                 never in use, and does not count."
            );
        }
        if let Some(says) = self.report.line() {
            let _ = writeln!(
                out,
                "The line there now, which is not authentic, says: data key {}, oldest accepted \
                 {}, use {}. It may be the lost one with a damage, or somebody's own.",
                says.number,
                says.oldest,
                says.used.word()
            );
        }
        let _ = writeln!(
            out,
            "It will say `sealed`: plain history is read again, whatever the lost line said. If \
             you are sure that it said `sealed-only`, pass --sealed-only."
        );
        out.push_str(
            "No node of the app is live, so none could say what it saw. A stopped node cannot be \
             asked. If its data directory remembers a later line than \
             this one, it refuses the app when it starts, and names the one file to remove once \
             you are sure of this line.\n",
        );
        out
    }

    /// What to say to an operator who gave no oldest number.
    #[must_use]
    pub fn oldest_help(&self) -> String {
        let mut out = String::from(
            "give the oldest data key number the app accepts, with --oldest N: the command cannot \
             know what the lost line said, and does not guess. Too low, objects sealed under a \
             retired number are accepted again, perhaps with a key that leaked; that is what \
             `wasmkeep state rotate-key --finish` and `wasmkeep deploy --recreate` close. Too high, history that is the \
             app's own is refused for good. If neither ever ran on this app, it is 0. ",
        );
        let numbers: Vec<_> = self.report.numbers.keys().map(u64::to_string).collect();
        let _ = write!(out, "There are data keys {}; ", numbers.join(", "));
        match self.history.sealed.keys().next() {
            Some(lowest) => {
                let _ = write!(
                    out,
                    "the lowest that an object of the history is sealed under is {lowest}. "
                );
            }
            None => out.push_str("no object of the history is sealed under any. "),
        }
        out.push_str("Nothing written");
        out
    }
}

impl StateKeys {
    /// The version of `current` as it is, readable or not.
    async fn version_of_current(&self) -> Result<Option<UpdateVersion>, StateKeyError> {
        match self.store.head(&self.path(CURRENT)).await {
            Ok(meta) => Ok(Some(UpdateVersion {
                e_tag: meta.e_tag,
                version: meta.version,
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(self.failed("read")(e)),
        }
    }

    /// Writes `current` where the line was lost or damaged, only over what
    /// was read as `version`. The key it names is wrapped under each of
    /// `keys` and proven first, as for a key that was just drawn.
    async fn write_again(
        &self,
        keys: &[SecretsKey],
        current: Current,
        version: Option<UpdateVersion>,
    ) -> Result<(), StateKeyError> {
        self.check_bucket().await?;
        let plain = self.open(keys, current.number).await?;
        for key in keys {
            self.add_copy(key, current.number, &plain).await?;
        }
        self.mark().await?;
        let key = super::data_key(current.number, &plain);
        let next = current.sign(&key, &self.place())?.encode();
        let mut last = None;
        for sent in 0..SENDS {
            tokio::time::sleep(PAUSE * sent).await;
            let mode = version.clone().map_or(PutMode::Create, PutMode::Update);
            let Err(e) = self.put(CURRENT, &next, mode).await else {
                return self.announce().await;
            };
            last = Some(e);
            // Refused or not answered: what is there decides.
            match self.fetch(CURRENT).await {
                Ok(Some((body, _))) if body == next => return self.announce().await,
                Ok(found) => {
                    let now = self.version_of_current().await?;
                    if now.as_ref().map(|v| &v.e_tag) != version.as_ref().map(|v| &v.e_tag) {
                        let line = found
                            .filter(|(body, _)| body != NONE)
                            .and_then(|(body, _)| Line::decode(&body));
                        return Err(StateKeyError::Moved(line.map(|l| l.current.number)));
                    }
                }
                // Longer than any line: it is what was there before.
                Err(StateKeyError::Corrupt(_)) => {}
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or(StateKeyError::Busy))
    }
}

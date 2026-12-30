//! What an operator does to an app's data keys: opting in, rotating, and
//! writing a lost `current` again
//! ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! sections 7 and 8).
//!
//! Nothing here reads a terminal, prints, or asks: what a command shows is in
//! what it returns, so a node can call the same code.
//!
//! All of it refuses in a build without [`STATE_SEALING_BUILT`], before it reads or writes
//! anything, and for an app that is not finalized at the release that seals state.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, UpdateVersion};
use wasmkeep_cluster::app_format::AppFormat;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::sealed_state::{FILES_QUIET_MS, LATE_MS, SealedState};
use wasmkeep_cluster::upgrade::{
    self, Blocked, OLD_FILES_SEALING_BUILT, STATE_SEALING_BUILT, this_minor,
};

use super::{
    CURRENT, Current, FilesUse, History, Line, NONE, OfFiles, PAUSE, Proven as _, Report, SENDS,
    Standing, StateKeyError, StateKeys, Tried, Turn, Use, answered,
};
use crate::apps::{AppRef, DeployError, Readers};
use crate::sealed::DataKey;
use crate::secrets::SecretsKey;

mod estimate;
mod files;
mod finish;
mod nodes;
mod was_restored;

pub use estimate::Estimate;
pub use files::{FilesLeft, FilesStep};
pub use finish::{Finish, Finished, Left};
pub use nodes::Wait;
pub(crate) use nodes::seen;
pub use was_restored::WithoutARecord;

/// Objects looked at before a first key is drawn: see [`Operator::seal`].
const SAMPLE: usize = 1000;

/// Why an operation on an app's data keys was refused or stopped. Never
/// holds a key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OperateError {
    /// This build does not seal state yet.
    #[error(
        "encrypting an app's state arrives with {}: this version serves no encrypted app, so it \
         makes none. Nothing was read or written",
        upgrade::sealing_release()
    )]
    NotBuilt,
    /// The app is deleted or being restored, this build may not write to it,
    /// or the bucket did not answer about it.
    #[error("{0}; nothing written")]
    App(String),
    /// The app's floor or a live node does not read what would be written.
    #[error("{0}; nothing written")]
    Gate(#[from] Blocked),
    /// Its ownership records do not say where a hold's acknowledged writes ended, nor
    /// how long an actor was idle.
    #[error(
        "the app does not have the recorded-head format, which an encrypted app needs: run \
         `wasmkeep app format --app {0} --enable`, then run this once more. A live switch needs \
         the floor and every live node at {since} or later. Run no backup during the switch. Nothing written",
        since = upgrade::HISTORY_BY_RECORD_RELEASE
    )]
    NoRecordedHead(String),
    /// Live nodes that could not serve the app then, each with why.
    #[error(
        "live nodes of the app could not serve it encrypted: {}. Put each right, or stop it; what \
         was asked is not done, and can be run again",
        .0.join("; ")
    )]
    NodesNotReady(Vec<String>),
    /// Live nodes saw a later line than the one that is there.
    #[error(
        "live nodes of the app ({}) saw state-keys/current say `{}`, and it {} now: an older one \
         was put back, or it is gone. Nothing goes on from there. `wasmkeep state seal \
         --rewrite-current` writes again what the nodes saw. Nothing written",
        .nodes.join(", "), .seen.shown(),
        .line.map_or("is not there".to_owned(), |line| format!("says `{}`", line.shown()))
    )]
    Behind {
        /// What is there.
        line: Option<Current>,
        /// The furthest that a node saw, field by field.
        seen: Box<Current>,
        /// Who saw a later one.
        nodes: Vec<String>,
    },
    /// The first data key is drawn, and live nodes did not open it in time.
    #[error(
        "the app has its first data key, and these live nodes did not say in time that they \
         opened it: {}. The app is NOT encrypted, and goes on as before. Look at their logs, then \
         run `wasmkeep state seal` again: it goes on from there, and waits longer with --wait",
        .0.join(", ")
    )]
    NodesNotOpened(Vec<String>),
    /// Nodes from which something older may still come, each with why.
    #[error(
        "objects in the clear, or under an older data key, may still come from {}. Nothing was \
         written. Run it again, or give it longer with --wait; a node that goes on without \
         saying so has not read how the app stands: its log says why",
        .0.join(", ")
    )]
    NodesMaySend(Vec<String>),
    /// Each time everything was read, nodes had begun meanwhile, or the app was restored.
    #[error(
        "each time all of it was read, something had begun meanwhile that may bring \
         older objects: {}. Nothing written; run it again once that is over",
        .0.join(", ")
    )]
    NodesKeepComing(Vec<String>),
    /// Actors for which a restore was asked, which has not ended.
    #[error(
        "a restore of {} is asked for and has not ended: what it brings may be in the clear, or \
         under an older data key. Wait for it (`wasmkeep actor restore` says how it ends), then \
         run this again. Nothing written",
        .0.join(", ")
    )]
    RestoresPending(Vec<String>),
    /// What a command asks the app's maps, or was answered.
    #[error(
        "`wasmkeep map check` or `map repair` asks the app's maps, or was cut off, and what it \
         left has keys of rows in the clear, or under an older data key: {}. Let it end; what is \
         older than ten minutes goes by itself. Then run this again. Nothing written",
        .0.join(", ")
    )]
    Asked(Vec<String>),
    /// A restore of the whole app holds its lock.
    #[error(
        "a restore of the whole app is at work, or was cut off: it holds {0}. What it brings may be \
         in the clear, or under an older data key. Let it end, or go on with it (`wasmkeep backup \
         restore` says how), then run this again. Nothing written"
    )]
    Restoring(String),
    /// The end was sent, and the time in which it may act passed without an answer.
    #[error(
        "the bucket did not say in time whether it took the new state-keys/current. Run this again \
         in a minute: it says how the app stands, and goes on from there"
    )]
    NoAnswerInTime,
    /// Something still needs what the app would take no more.
    #[error("{0}")]
    Left(Box<Left>),
    /// The oldest number given is below what the nodes saw.
    #[error(
        "--oldest {oldest} is below {seen}, the oldest number that live nodes saw accepted: it \
         only goes up. Nothing written"
    )]
    OldestTooLow {
        /// What was given.
        oldest: u64,
        /// What the nodes say.
        seen: u64,
    },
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
         may be. A node that runs goes on. One that starts refuses the app if it \
         may not read the app's state-keys/, or if no other live node sees what it reads there; a \
         `wasmkeep` too old to know of it backs the app up no more. Put right what is named above \
         and run `wasmkeep state seal` again: it goes on from there. To leave the app as it was: \
         `wasmkeep state give-up-sealing`"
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
    /// Its line says that it is not encrypted, and its history that it is.
    #[error(
        "state-keys/current says `{}`, that the app is not encrypted, and its history holds an \
         encrypted object: {object}. An older line was put back. `wasmkeep state seal \
         --rewrite-current` writes the later one again. Nothing written",
        .line.shown()
    )]
    PutBack {
        /// The line.
        line: Current,
        /// One of them.
        object: String,
    },
    /// It is too late to give it up.
    #[error("the app is encrypted in the bucket, or may be: {0}. That is for good")]
    Encrypted(String),
    /// A write may have left an encrypted app without its floor mark.
    #[error(
        "{0}. The encryption mark may be off the app's upgrade floor. \
         `wasmkeep state status` shows whether it is missing when the bucket answers again. \
         If the app is encrypted, run `wasmkeep state seal` again to restore the mark. \
         If it is still unencrypted, retry the original command"
    )]
    MarkMayBeOff(String),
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
    /// The copy of the secrets key would not save the app.
    #[error(
        "the copy of the secrets key that was given does not open the app's data key: {0}. The \
         app is as it was; give a copy that does"
    )]
    CopyDoesNotOpen(StateKeyError),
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
    /// Its files are encrypted, and nobody says so.
    #[error(
        "the app has encrypted files ({0} is one), and neither a live node nor you say so. A line \
         without that would have nodes write files in the clear, and hand out encrypted ones as \
         they lie there. Give --files-oldest N, the oldest data key number that a file may be \
         under: 0 for an app that was encrypted at its first deploy and not created again since. \
         Nothing written"
    )]
    FilesEncrypted(String),
    /// This build encrypts files only of an app that begins so.
    #[error(
        "encrypting the files of an app that is there already arrives with {}. Nothing was read \
         or written",
        files::release()
    )]
    FilesNotBuilt,
    /// The step before was not made.
    #[error(
        "links to the app's files may lead to the bucket itself, where a client would get an \
         encrypted file as it lies there. First run `wasmkeep state seal --files --links-only`: \
         from then on they lead to the nodes. An hour later this goes on. Nothing written"
    )]
    FilesLinksFirst,
    /// The hour after the step before is not over.
    #[error(
        "it can go on in about {}: a link to the bucket that a node gave out before, or a file \
         that one began to store in the clear, may last until then. Run it again after that, or \
         give it longer with --wait. Nothing more is written",
        files::minutes(.0)
    )]
    FilesTooEarly(Duration),
    /// There is nothing to end.
    #[error(
        "the app's files are not encrypted: `wasmkeep state seal --files` does that, and this ends \
         it. Nothing written"
    )]
    FilesNotSealed,
    /// Nodes that went away without a clean end.
    #[error(
        "nothing shows that these nodes of the app have stopped: {}. Their leases ran out, or were \
         fenced, and a process that only stands still can go on later. From this step on it could \
         put a file in the clear in the place of an encrypted one: every node refuses that, and the \
         file is lost. End the process of each, and delete a suspended machine instead of waking \
         it. Then run this again with {}. A node is named here for about a day after its last sign: \
         make sure of any other that went away since the app's files began to be encrypted. Nothing \
         written",
        .0.join(", "),
        .0.iter().map(|node| format!("--node-has-ended {node}")).collect::<Vec<_>>().join(" ")
    )]
    NodesMayWake(Vec<String>),
    /// Files that are in the way.
    #[error("the app's files cannot go on to the next step:{0}")]
    FilesLeft(Box<FilesLeft>),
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

/// How long after the mark was taken off the floor it is tried to put it back, if it must go
/// back, and how long after a try that failed the next one comes. A node believes only
/// later that the mark is gone.
pub(crate) const MARK_BACK_WITHIN: Duration = Duration::from_secs(30);
const MARK_AGAIN: Duration = Duration::from_secs(1);
// Bound the whole read/CAS attempt independently of bucket-client timeouts.
const MARK_ATTEMPT: Duration = Duration::from_secs(5);

/// What [`Operator::seal`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    /// The line now.
    pub current: Current,
    /// It said so before: nothing was changed.
    pub already: bool,
    /// Live nodes that did not say in time that all they write is encrypted.
    pub waiting: Vec<String>,
}

/// What [`Operator::rotate`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rotated {
    /// The data key number before; `None`: no key was drawn, since nodes did not
    /// yet follow the change before. It was waited for instead.
    pub from: Option<u64>,
    /// The one new objects are sealed under now.
    pub to: u64,
    /// Live nodes that did not say in time that they seal under it.
    pub waiting: Vec<String>,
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
    /// What live nodes saw, the furthest of each field; `None`: none said.
    pub seen: Option<Current>,
    /// One of the app's files that is there encrypted.
    pub file: Option<String>,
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
    /// It said that the app's files are encrypted, and this is the oldest data key number that
    /// one may be under.
    pub files: Option<u64>,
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
    /// Whether the app's floor and its nodes are asked for the version that seals state.
    gated: bool,
    /// How long a node lease lasts, how long what had left a node may still land, and
    /// how often `finish` looks. Fields for the tests, which cannot wait minutes.
    lease: LeaseConfig,
    late_ms: u64,
    look_every: Duration,
    /// Whether this build encrypts the files of an app that is there already.
    files_built: bool,
    /// [`FILES_QUIET_MS`].
    files_quiet: Duration,
    /// How often a long reading says how far it is.
    say_every: Duration,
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
            gated: true,
            lease: LeaseConfig::default_safe(),
            late_ms: LATE_MS,
            files_built: OLD_FILES_SEALING_BUILT,
            files_quiet: Duration::from_millis(FILES_QUIET_MS),
            look_every: finish::LOOK_EVERY,
            say_every: finish::SAY_EVERY,
        }
    }

    /// The same, as a `wasmkeep` of `minor` that seals state: for tests only, so that
    /// no command can.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_built(mut self, minor: Minor) -> Self {
        (self.built, self.this) = (true, Some(minor));
        self.files_built = true;
        self
    }

    /// The same, beside nodes of this very version, for tests that run real ones.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn beside_this_version(mut self) -> Self {
        (self.built, self.gated) = (true, false);
        self.files_built = true;
        self
    }

    /// The same, with other times to wait and between two looks, for tests.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_pace(mut self, lease: LeaseConfig, late: Duration, look_every: Duration) -> Self {
        self.lease = lease;
        self.late_ms = u64::try_from(late.as_millis()).unwrap_or(u64::MAX);
        self.look_every = look_every;
        self.say_every = Duration::ZERO;
        self
    }

    /// The same, with another time between two steps of the app's files, for tests.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_files_quiet(self, files_quiet: Duration) -> Self {
        Self {
            files_quiet,
            ..self
        }
    }

    /// Refuses until the release that seals state. It reads nothing.
    ///
    /// # Errors
    /// [`OperateError::NotBuilt`].
    pub fn check_built(&self) -> Result<(), OperateError> {
        if self.built {
            Ok(())
        } else {
            Err(OperateError::NotBuilt)
        }
    }

    /// Whether this build may write to the app's data keys now: it seals
    /// state, the app is neither deleted nor being restored, and its floor
    /// and every live node of it read both forms.
    async fn check_app(&self) -> Result<Readers, OperateError> {
        self.check_built()?;
        let readers = self.check_writer().await?;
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
        let forms = [super::FORMAT, "wasmkeep-sealed 1"];
        for form in forms.into_iter().filter(|_| self.gated) {
            let row = upgrade::format(form)
                .ok_or_else(|| OperateError::App(format!("no gate for {form}")))?;
            readers.gate(row)?;
        }
        Ok(readers)
    }

    /// Whether this version may write to the app at all.
    async fn check_writer(&self) -> Result<Readers, OperateError> {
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
        Ok(readers)
    }

    /// [`Self::check_app`], and that every live node can serve the app encrypted
    /// under data keys wrapped with `secrets`, and saw no later line than `line`.
    async fn check_nodes(
        &self,
        secrets: &[SecretsKey],
        line: Option<Current>,
    ) -> Result<Readers, OperateError> {
        let readers = self.check_app().await?;
        nodes::check(readers.live(), secrets, line)?;
        Ok(readers)
    }

    /// Whether the app has the recorded-head format (ADR 0035). An encrypted one needs it.
    /// A restore tells by it whether an object that the app takes no more may hold an
    /// acknowledged write. And without it each write of a record begins the actor's idle
    /// time anew, so an actor that the pass over old history tries once a day would never
    /// reach an idle limit of more than a day.
    async fn check_recorded_head(&self) -> Result<(), OperateError> {
        let store = Arc::clone(&self.store);
        let app = AppRef::new(store, &self.prefix, &self.tenant, &self.app);
        match app.ownership_format().await? {
            Ok(AppFormat::RecordedHead) => Ok(()),
            Ok(AppFormat::Version1) => {
                let app = format!("{}/{}", self.tenant, self.app);
                Err(OperateError::NoRecordedHead(app))
            }
            Err(e) => Err(OperateError::App(e.to_string())),
        }
    }

    /// Whether the deployed version of the app uses files, which are not
    /// encrypted; `None`: the app has no deployed version to look at.
    ///
    /// # Errors
    /// The bucket's, or a component that is not one.
    pub async fn uses_files(&self) -> Result<Option<bool>, OperateError> {
        self.check_built()?;
        let store = Arc::clone(&self.store);
        let app = AppRef::new(store, &self.prefix, &self.tenant, &self.app);
        Ok(app.deployed_files().await?)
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
    /// Between, it waits until every live node opened the first data key, and at
    /// the end until everything they write is sealed, for as long as `wait` says.
    ///
    /// `copy` is a copy of one of `secrets` that is kept elsewhere: it must open the app's
    /// data key before anything is sealed under that. Whether an older version makes the
    /// backups, and what [`Self::uses_files`] and [`Self::estimate`] say, are the
    /// caller's to ask.
    ///
    /// # Errors
    /// Up to the last write the app goes on in the clear, whatever is said.
    /// [`OperateError::Marked`] says what a mark that is left does.
    pub async fn seal(
        &self,
        secrets: &[SecretsKey],
        copy: &SecretsKey,
        wait: Wait<'_>,
    ) -> Result<Sealed, OperateError> {
        self.check_built()?;
        // An app that is sealed already, by a line that is authentic: nothing is
        // left to do but to put back a mark that is missing. Before the nodes are
        // asked: one that may not read the line, and serves the app in the clear
        // for want of that mark, would stop its own repair.
        if let Ok(Some((current, _))) = self.keys.read_current(secrets).await
            && current.used > Use::Unused
        {
            self.try_copy(copy).await?;
            self.restore_mark(Instant::now())
                .await
                .map_err(|e| OperateError::MarkMayBeOff(e.to_string()))?;
            self.keys.announce().await?;
            return Ok(Sealed {
                current,
                already: true,
                waiting: self.wait_sealing(current.number, wait).await?,
            });
        }
        let line = self.keys.current().await?;
        self.check_nodes(secrets, line).await?;
        self.check_recorded_head().await?;
        // An app that is marked was encrypted, unless this command was stopped the last time.
        let marked =
            self.keys.marked().await? == wasmkeep_cluster::sealed_state::standing::Marked::Sealed;
        if line.is_none() || marked {
            // One that was says so in its history: everything since is sealed. Then this
            // would seal it under a number that it used before. All of it is looked at, but
            // for an app that nothing says it of.
            let some = (!marked).then_some(SAMPLE);
            let history = self.keys.history(some).await?;
            if let Some(under) = history.sealed.into_values().next() {
                return Err(match line {
                    None => OperateError::KeysLost(under.example),
                    Some(line) => OperateError::PutBack {
                        line,
                        object: under.example,
                    },
                });
            }
        }
        self.keys.first(secrets).await?;
        let (from, _) = self
            .keys
            .read_current(secrets)
            .await?
            .ok_or(StateKeyError::Moved(None))?;
        // Before anything depends on it.
        self.try_copy(copy).await?;
        // One that cannot would refuse the app from the moment it is sealed.
        let opened = |said: &SealedState| said.keys.contains(&from.number);
        let what = "these nodes opened the first data key";
        self.keys.announce().await?;
        let not = self.wait_for(what, opened, wait).await?;
        if !not.is_empty() {
            return Err(OperateError::NodesNotOpened(not));
        }
        self.keys.mark().await?;
        // Another command sealed it meanwhile.
        if from.used != Use::Unused {
            return Ok(Sealed {
                current: from,
                already: true,
                waiting: self.wait_sealing(from.number, wait).await?,
            });
        }
        // This check is the one that counts: a node that does not know data
        // keys harms nothing up to here, and would write plain history after.
        let floor = self
            .keys
            .under_prefix(&floor::relative_key(&self.tenant, &self.app));
        let checked = self.check_nodes(secrets, Some(from)).await;
        checked.map_err(|e| e.after_mark(floor.to_string()))?;
        let current = Current {
            used: Use::Sealed,
            ..from
        };
        self.keys.advance(secrets, from, current).await?;
        // Somebody who gave it up may have taken the mark off right before ([`Self::give_up`]).
        self.restore_mark(Instant::now())
            .await
            .map_err(|e| OperateError::MarkMayBeOff(e.to_string()))?;
        Ok(Sealed {
            current,
            already: false,
            waiting: self.wait_sealing(current.number, wait).await?,
        })
    }

    /// Whether encrypting the app can be given up: it was begun ([`Self::seal`] was stopped
    /// after it had marked the app's floor), and nothing is encrypted. `false`: there is
    /// nothing to give up. Looked at is every place where an encrypted object can be: all of
    /// the history, the databases of restores that wait, and what maps were asked. Not
    /// backups: one is encrypted only if the line once said `sealed`, and then the app is.
    /// Every live node is asked what it saw; whether a node can serve the app encrypted does
    /// not matter here. It writes nothing.
    ///
    /// # Errors
    /// The app is encrypted, or may be; a restore is under way; or the bucket did not say.
    pub async fn can_give_up(&self) -> Result<bool, OperateError> {
        use wasmkeep_cluster::sealed_state::standing::Marked;
        self.check_built()?;
        let readers = self.check_writer().await?;
        // One may bring encrypted history.
        self.check_none_pending().await?;
        let line = self.keys.current().await?;
        if let Some(line) = line.filter(|line| line.used > Use::Unused) {
            return Err(OperateError::Encrypted(format!(
                "state-keys/current says `{}`",
                line.shown()
            )));
        }
        for node in readers.live() {
            let said = node.sealed_state.as_ref();
            let saw = said.is_some_and(|said| said.seen.is_some());
            // In words of a later version: it may be anything.
            let used = nodes::seen(node).map_or(saw, |line| line.used > Use::Unused);
            if used || said.is_some_and(|said| said.seals.is_some()) {
                let why = format!("live node {} saw that it is", node.id);
                return Err(OperateError::Encrypted(why));
            }
        }
        match self.keys.marked().await? {
            Marked::Never => return Ok(false),
            Marked::Sealed => {}
            Marked::Unclear => {
                let why = "its upgrade floor cannot be read".to_owned();
                return Err(OperateError::Encrypted(why));
            }
        }
        // `state seal` draws the first data key before it marks the floor.
        if line.is_none() {
            let why = "its upgrade floor says so, and it has no data key: that is lost, or was \
                       deleted";
            return Err(OperateError::Encrypted(why.into()));
        }
        let history = self.keys.history(None).await?;
        if let Some(under) = history.sealed.into_values().next() {
            let why = format!("its history holds an encrypted object: {}", under.example);
            return Err(OperateError::Encrypted(why));
        }
        // The one other place where something is: what its maps were asked, and answered.
        // However old it is.
        let any = std::cell::Cell::new(false);
        let plain = |under: Option<u64>| {
            any.set(any.get() || under.is_some());
            under.is_none()
        };
        let root = self.full_root();
        let (sealed, _) = crate::asks::refused_by(self.store.as_ref(), &root, plain, 0)
            .await
            .map_err(crate::state_keys::bucket("read", "control/asks/"))?;
        if let Some(at) = sealed.first() {
            return Err(match any.get() {
                true => OperateError::Encrypted(format!(
                    "what one of its maps was asked is encrypted: {at}"
                )),
                false => OperateError::App(format!(
                    "what a map was asked, or answered, cannot be read, so nobody can say whether \
                     it is encrypted: {at}. Once no `map check` and no `map repair` runs, delete \
                     it, and run this again. Nothing written"
                )),
            });
        }
        Ok(true)
    }

    /// Gives it up: takes the mark off the app's floor. The nodes that refused the app for it
    /// serve it again, in the clear. The data key that was drawn stays, for the next
    /// [`Self::seal`]. `false`: there was nothing to give up.
    ///
    /// # Errors
    /// As [`Self::can_give_up`], and the mark is as it was, or there again;
    /// [`OperateError::MarkMayBeOff`] where that is not known.
    pub async fn give_up(&self) -> Result<bool, OperateError> {
        if !self.can_give_up().await? {
            return Ok(false);
        }
        // The history took its time: a `state seal` may have gone to its end meanwhile.
        // Or somebody asked for a restore.
        self.check_none_pending().await?;
        self.check_still_unused().await?;
        let began = Instant::now();
        let unmarked = self.keys.unmark().await;
        // Whatever came of that, for a write that is told as failed may be done: unless the
        // line is read now and says "not encrypted", the mark goes back. A `state seal` that
        // writes its line after this look marks the floor once more, after its line.
        let Err(why) = self.check_still_unused().await else {
            return match unmarked {
                Ok(()) => Ok(true),
                Err(e) => Err(OperateError::MarkMayBeOff(e.to_string())),
            };
        };
        let back = self.restore_mark(began).await;
        match (back, unmarked) {
            (Ok(()), Ok(())) => Err(why),
            // It is there now. What takes it off may still be on its way.
            (Err(e), _) | (Ok(()), Err(e)) => Err(OperateError::MarkMayBeOff(format!(
                "{why}. The floor update failed or could not be confirmed ({e})"
            ))),
        }
    }

    /// A sealed app needs its mark even if the preceding requests took
    /// the whole retry window. A lost answer can hide a successful write,
    /// so every attempt starts with a fresh read of the floor.
    async fn restore_mark(&self, began: Instant) -> Result<(), StateKeyError> {
        loop {
            let back = super::within(MARK_ATTEMPT, 1, self.keys.mark()).await;
            if back.is_ok() || began.elapsed() + MARK_AGAIN >= MARK_BACK_WITHIN {
                return back;
            }
            tokio::time::sleep(MARK_AGAIN).await;
        }
    }

    /// The line is there, and says that nothing is encrypted.
    async fn check_still_unused(&self) -> Result<(), OperateError> {
        match self.keys.current().await? {
            Some(line) if line.used == Use::Unused => Ok(()),
            Some(line) => Err(OperateError::Encrypted(format!(
                "another command did it meanwhile: state-keys/current says `{}`",
                line.shown()
            ))),
            None => Err(OperateError::Encrypted(
                "its data key went away while this ran".into(),
            )),
        }
    }

    async fn try_copy(&self, copy: &SecretsKey) -> Result<Tried, OperateError> {
        let tried = self.keys.try_copy(copy).await;
        tried.map_err(|e| match e.is_no_answer() {
            true => e.into(),
            false => OperateError::CopyDoesNotOpen(e),
        })
    }

    /// Draws the app's next data key, wrapped under each of `secrets`, and
    /// makes it the one new objects are sealed under. The keys before it stay,
    /// and so does what is sealed under them. `from`: only if that number is
    /// current, for a caller that decided on what it read; of several at once
    /// one rotates, and the others are told that `current` moved.
    ///
    /// Then it waits until every live node seals under it. Run again while one does
    /// not, it draws no other key, and waits for that one.
    ///
    /// # Errors
    /// The current key stays as it was, but after a failed announcement,
    /// which says so.
    pub async fn rotate(
        &self,
        secrets: &[SecretsKey],
        from: Option<u64>,
        wait: Wait<'_>,
    ) -> Result<Rotated, OperateError> {
        self.check_built()?;
        let line = self.keys.read_current(secrets).await?.map(|(line, _)| line);
        self.check_nodes(secrets, line).await?;
        let line = line.ok_or(OperateError::NotSealed)?;
        let from = from.unwrap_or(line.number);
        let follow = self.wait_sealing(line.number, Wait::none()).await?;
        if from == line.number && line.used > Use::Unused && !follow.is_empty() {
            return Ok(Rotated {
                from: None,
                to: line.number,
                waiting: self.wait_sealing(line.number, wait).await?,
            });
        }
        let next: DataKey = self.keys.rotate(secrets, from).await.map_err(|e| match e {
            StateKeyError::Uncovered { missing, .. } => OperateError::EverySecretsKey(missing),
            e => e.into(),
        })?;
        Ok(Rotated {
            from: Some(from),
            to: next.number(),
            waiting: self.wait_sealing(next.number(), wait).await?,
        })
    }

    /// What the live nodes say that they saw of the line, the furthest of each
    /// field. Those that refuse the app for want of it say so too, and that is no
    /// reason not to write it again.
    async fn seen_by_nodes(&self) -> Result<Option<Current>, OperateError> {
        let readers = self.check_app().await?;
        let silent = |node: &&NodeInfo| {
            let said = node.sealed_state.as_ref();
            said.is_none_or(|said| said.seen.is_some() && nodes::seen(node).is_none())
        };
        let silent: Vec<_> = readers.live().filter(silent).collect();
        if !silent.is_empty() {
            let why = |node: &&NodeInfo| {
                format!(
                    "{} does not say what it saw, or not in words that this command knows",
                    node.id
                )
            };
            return Err(OperateError::NodesNotReady(
                silent.iter().map(why).collect(),
            ));
        }
        Ok(nodes::highest(readers.live().filter_map(nodes::seen)))
    }

    /// What writing the app's lost or damaged `current` again would do. It
    /// writes nothing. `now_ms`: for the ages it shows.
    ///
    /// # Errors
    /// Refused if the line is there, authentic, and not behind what a live node
    /// saw; if no data key opens; or if a higher one than those that open was in
    /// use.
    pub async fn plan_rewrite(
        &self,
        secrets: &[SecretsKey],
        now_ms: u64,
    ) -> Result<Rewrite, OperateError> {
        let seen = self.seen_by_nodes().await?;
        // First: the write is refused if anything changes from here on.
        let version = self.keys.version_of_current().await?;
        let history = self.keys.history(None).await?;
        let file = self.keys.sealed_file().await?;
        let report = self
            .keys
            .report(secrets, Some(history.clone()), now_ms)
            .await?;
        match &report.standing {
            Standing::Line {
                line,
                unchecked: None,
            } if seen.is_none_or(|seen| !line.is_behind(&seen))
                // One that says "not encrypted" over encrypted history was put back.
                && (line.used > Use::Unused || history.sealed.is_empty()) =>
            {
                return Err(OperateError::LineIsRight(*line));
            }
            Standing::NoKeys => {
                return Err(match history.sealed.into_values().next() {
                    Some(under) => OperateError::KeysLost(under.example),
                    None => OperateError::NotSealed,
                });
            }
            Standing::Drawing if history.sealed.is_empty() && seen.is_none() => {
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
        // The line that nodes saw named a number, and the history names no higher
        // one: a key above it was drawn by a command that moved nothing.
        let used = history.sealed.keys().next_back().copied();
        let named = seen.map(|seen| seen.number.max(used.unwrap_or_default()));
        if let Some(number) = named {
            if number > highest {
                return higher(number, "live nodes saw it in use".into());
            }
            return Ok(Rewrite {
                number,
                never_used: report
                    .numbers
                    .range(number + 1..)
                    .map(|(n, _)| *n)
                    .collect(),
                seen,
                file,
                report,
                history,
                version,
            });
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
            seen,
            file,
            report,
            history,
            version,
        })
    }

    /// Writes the line that `plan` found: what live nodes saw, and what the operator
    /// says that it said, `lost`, which may be stricter than that.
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
        let seen = self.seen_by_nodes().await?;
        if seen != plan.seen {
            // A node came, went, or saw another: planned again.
            return Err(StateKeyError::Moved(seen.map(|seen| seen.number)).into());
        }
        let current = Current {
            number: plan.number,
            oldest: lost.oldest,
            used: plan.used(lost.sealed_only),
            files: plan.files(lost.files),
            turn: plan.turn(lost.files),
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
        if let Some(seen) = self.seen.filter(|seen| oldest < seen.oldest) {
            let seen = seen.oldest;
            return Err(OperateError::OldestTooLow { oldest, seen });
        }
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
        if let Some(oldest) = lost.files.filter(|oldest| *oldest > self.number) {
            let number = self.number;
            return Err(OperateError::OldestTooHigh { oldest, number });
        }
        if let (Some(file), None) = (&self.file, self.files(lost.files)) {
            return Err(OperateError::FilesEncrypted(file.clone()));
        }
        let plain = self.history.plain + self.history.unreadable;
        // What the nodes saw stands, whatever was put there since.
        if lost.sealed_only && !self.sealed_only() && plain > 0 {
            return Err(OperateError::PlainObjects(plain));
        }
        Ok(())
    }

    /// Live nodes saw it say `sealed-only`.
    fn sealed_only(&self) -> bool {
        self.seen.is_some_and(|seen| seen.used == Use::SealedOnly)
    }

    /// What the line will say of the app's files: what live nodes saw, and what the operator says
    /// that it said, whichever is stricter.
    fn files(&self, oldest: Option<u64>) -> Option<OfFiles> {
        let said = oldest.map(|oldest| OfFiles {
            used: FilesUse::SealedOnly,
            oldest,
        });
        let seen = self.seen.and_then(|seen| seen.files);
        match (seen, said) {
            (Some(seen), Some(said)) => Some(OfFiles {
                used: seen.used.max(said.used),
                oldest: seen.oldest.max(said.oldest),
            }),
            (files, None) | (None, files) => files,
        }
    }

    /// Where it was on its way to encrypted files, by what live nodes saw. Since when all of
    /// them knew is found out anew.
    fn turn(&self, oldest: Option<u64>) -> Turn {
        Turn {
            links: (self.seen.and_then(|seen| seen.turn.links))
                .filter(|_| self.files(oldest).is_none()),
            since: None,
        }
    }

    /// What the line will say of the app. `only`: the operator says `sealed-only`.
    fn used(&self, only: bool) -> Use {
        match self.seen {
            _ if only => Use::SealedOnly,
            // It never was sealed, and this is not the command that seals it.
            Some(seen) if seen.used == Use::Unused && self.history.sealed.is_empty() => Use::Unused,
            Some(seen) => seen.used.max(Use::Sealed),
            None => Use::Sealed,
        }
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
        if let Some(seen) = self.seen {
            let _ = writeln!(
                out,
                "Live nodes saw it say: data key {}, oldest accepted {}, use {}. That is written \
                 again, and --oldest may only raise it.",
                seen.number,
                seen.oldest,
                seen.used.word()
            );
            return out;
        }
        let _ = writeln!(
            out,
            "It will say `sealed`: plain history is read again, whatever the lost line said. If \
             you are sure that it said `sealed-only`, pass --sealed-only."
        );
        out.push_str("If its files were encrypted, say so with --files-oldest N.\n");
        out.push_str(
            "No live node of the app says what it saw. A stopped node cannot be \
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
        // As `replace_current`: a line that says `unused` marks nothing.
        if current.used > Use::Unused {
            self.mark().await?;
        }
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

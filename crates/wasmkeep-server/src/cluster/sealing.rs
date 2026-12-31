//! How an app's state is encrypted in the bucket, as one node knows it
//! ([ADR 0051](../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! sections 4, 8 and 9): how the app stands (`state-keys/current`), the data
//! keys it opened, and whether it must refuse the app.
//!
//! **When it reads.** At each lease epoch before the first acquisition
//! ([`Sealing::gate`]), whole: `current`, and the folder beside it if that is
//! absent. When the app's change marker moved, and for an app that is sealed at
//! every other read of the app's keys too ([`Cluster::follow_state_keys`]).
//! When a restore meets a sealed object that what is known does not explain.
//! And while something is wrong, every period, until it is not.
//!
//! **Whether the app is encrypted, and what refuses it,** is said by one type,
//! [`Standing`], which the simulation has too; here are its questions to the bucket, the
//! keys, and the words. The node then hands its actors
//! over and claims none, as one that cannot open the app's secrets does, and
//! says why in its log and its heartbeat. A bucket that does not answer refuses
//! nothing that runs: only what a node is about to acquire waits for it.
//!
//! **A read that is denied** says nothing of what is there, so it is never taken
//! for "absent". The record of the app's upgrade floor then says whether the app
//! was ever encrypted ([`Marked`]), since every node may read that one. If it was,
//! the node refuses it. If it never was, the app is served as it always was, and
//! the node says what it may not read, in its log, its metrics and its heartbeat;
//! it does not announce the word there, so nobody encrypts the app meanwhile. A
//! node reads that record at its start too, and refuses an app that it says is
//! encrypted while nothing at all is under `state-keys/`.
//!
//! **What it writes** goes through [`HistoryObject`]: sealed under the number in
//! use as it is made, for an app that is sealed.
//!
//! **What an app that is not sealed pays:** one look at the line for each lease epoch, and
//! none at rest. A build without [`STATE_SEALING_BUILT`] asks the bucket nothing, unless a
//! restore meets a sealed object all the same, or the app's upgrade floor says that it is
//! sealed. Such an app is then of a later release, and refused.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use tokio::time::Instant;
use wasmkeep_cluster::sealed_state::standing::{
    Answer, Found, KeyFault, Node, Peers, Reason, Since, Standing, Told, Verdict,
};
use wasmkeep_cluster::sealed_state::{Pass, SealedState, Writing};
use wasmkeep_cluster::upgrade::{FILES_SEALING_BUILT, STATE_SEALING_BUILT};
use wasmkeep_storage::private;

use super::*;
use crate::sealed::{self, Accept, DataKey, Form, ObjectName, SealedError};
use crate::secrets::{SecretsKey, hex};
use crate::state_keys::{
    Current, Glance, Marked, NoAnswer, Stand, StateKeyError, StateKeys, Use, denied_warning, within,
};

mod files;
mod object;
pub(crate) use files::ClusterFiles;
use object::SEALS_HISTORY;
#[cfg(feature = "test-hooks")]
pub use object::history_writers;
pub(crate) use object::{HistoryObject, NotSealed, WitnessAppend, Writer};

// [`SEALS_HISTORY`]: whether nothing of a sealed app leaves a node in the clear.
// While something may, a sealed app is refused, and the gate cannot
// open: this does not compile.
const _: () = assert!(
    !STATE_SEALING_BUILT || SEALS_HISTORY,
    "a build that lets an app be sealed must seal what its nodes write"
);

/// The least time between two reads for acquisitions of an app that is refused.
const AGAIN: Duration = Duration::from_secs(3);
/// For how long a mark that was there must be gone from the floor: for longer than a command
/// may take to put it back.
const UNMARKED_FOR: Duration = crate::state_keys::MARK_BACK_WITHIN.saturating_mul(2);
/// How many attempts all of one read may take: as many as fit in the validity
/// of a lease ([`super::lease_attempt`]). Acquisitions wait for it.
const ATTEMPTS: u32 = 3;
/// The time between two reads that are denied, of an app that is served because
/// it was never encrypted: but for the change marker, that costs it nothing more.
const DENIED_AGAIN: Duration = Duration::from_secs(60);

/// The folder of [`Sealing`]'s files, at the top of the data directory: not in
/// the app's own, which a node removes when the app is created again.
const SEEN_FOLDER: &str = "state-keys-seen";
/// The first line of one.
const SEEN_FORMAT: &str = "wasmkeep-state-seen 1";
/// This node's copy of the marker that a restore of the whole app leaves, in
/// the app's folder ([`crate::apps::AppRef::prepare_local`]).
const RESTORED: &str = ".restored";
/// More than a file of [`SEEN_FOLDER`], or a marker, holds.
const MAX_SEEN: u64 = 8 * 1024;

/// What a node needs for apps whose state is encrypted in the bucket.
#[derive(Debug, Clone)]
pub struct SealingConfig {
    /// The secrets keys the node was given (`--secrets-key`): what the app's
    /// data keys are wrapped under. None with `--no-secrets`.
    pub secrets: Vec<SecretsKey>,
    /// Whether an app may be sealed at all, so that the node looks. For tests:
    /// a build that is not finished does not.
    #[doc(hidden)]
    pub on: bool,
    /// Whether a sealed app is served: not by a version that may send some of its
    /// history in the clear, nor by one from before the release that lets an app be
    /// sealed, whatever it can do. Tests turn it on, to be a later one.
    #[doc(hidden)]
    pub serves: bool,
    /// The same of an app whose files are encrypted (ADR 0063).
    #[doc(hidden)]
    pub files: bool,
    /// How long the app is still served once its current data key cannot be
    /// read: [`crate::secret_store::STALE_AFTER`]. Tests shorten it.
    #[doc(hidden)]
    pub stale_after: Duration,
    /// Whether this node seals old history again after `state seal` or `state
    /// rotate-key`: that of the actors it holds, and as the app's collecting node that
    /// of those nobody holds. `serve --no-resealing` turns it off.
    pub reseals: bool,
    /// How often it goes over the actors it holds, and tries again what failed. Tests
    /// shorten it.
    #[doc(hidden)]
    pub reseal_every: Duration,
    /// [`wasmkeep_cluster::sealed_state::LATE_MS`]. Tests shorten it.
    #[doc(hidden)]
    pub late: Duration,
    /// [`wasmkeep_cluster::sealed_state::FILES_QUIET_MS`]. Tests shorten it.
    #[doc(hidden)]
    pub files_quiet: Duration,
}

impl Default for SealingConfig {
    fn default() -> Self {
        Self {
            secrets: Vec::new(),
            on: STATE_SEALING_BUILT,
            serves: STATE_SEALING_BUILT && SEALS_HISTORY,
            files: FILES_SEALING_BUILT,
            stale_after: crate::secret_store::STALE_AFTER,
            reseals: true,
            reseal_every: Duration::from_secs(10 * 60),
            late: Duration::from_millis(wasmkeep_cluster::sealed_state::LATE_MS),
            files_quiet: Duration::from_millis(wasmkeep_cluster::sealed_state::FILES_QUIET_MS),
        }
    }
}

/// See [`Sealing::goal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Goal(Current);

impl Goal {
    /// To stand as `line` says.
    pub(crate) fn of(line: Current) -> Self {
        Self(line)
    }

    /// The data key number that everything is to be sealed under.
    pub(crate) fn number(self) -> u64 {
        self.0.number
    }

    /// Whether the app would take an object of this form no more. One that is neither
    /// sealed nor an LTX file, or of a later form, is none that a reader opens.
    pub(crate) fn refuses(self, form: Result<&Form, &str>) -> bool {
        let under = match form {
            Ok(Form::Plain) => None,
            Ok(Form::Sealed { number, .. }) => Some(*number),
            Err(_) => return true,
        };
        !self.0.takes(under)
    }
}

#[derive(Debug)]
struct Known {
    /// How the app stands, and whether it is refused: nothing else says so.
    standing: Standing<String>,
    /// The data keys opened, by number.
    held: BTreeMap<u64, Arc<DataKey>>,
    /// The floor had a mark, and has had none since the look of then.
    unmarked_since: Option<Instant>,
    /// The file that keeps the furthest line was read.
    seen_read: bool,
    /// When the last read that said something began, and whether it was whole.
    began: Option<Instant>,
    whole: bool,
    /// When the last read without an answer ended, and what is known of why.
    failed: Option<(Instant, String)>,
    /// When it was the app's upgrade floor that could not be read, for want of the rights.
    floor_denied: Option<Instant>,
    /// Where the pass over old history is here, the actors left to it, and those that it
    /// cannot do.
    pass: Option<(Pass, u64, u64)>,
    /// What history is written under, and what is not sent yet.
    writing: Writing,
    /// Objects not made for a refused app since a line of the log said so, and
    /// when it did.
    refused: u64,
    refused_said: Option<Instant>,
    /// Who made a sealed object, for the test that asks for every writer.
    #[cfg(feature = "test-hooks")]
    wrote: std::collections::BTreeSet<Writer>,
}

/// What an answer that another asker got is good for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Need {
    /// Any of this epoch, as an acquisition needs one ([`Known::due`]).
    Epoch,
    /// One to a read that began since: the line may have moved.
    Since,
    /// The same, and whole: a line that is absent is not enough.
    Whole,
}

impl Known {
    /// Whether an acquisition in `epoch` reads first.
    fn due(&self, epoch: u64) -> bool {
        let again = self.began.is_none_or(|at| at.elapsed() >= AGAIN);
        !self.standing.is_of(epoch)
            || self.standing.must_look()
            || (self.standing.reason().is_some() && again)
    }
}

/// What [`Sealing::ask`] found: the answer, and the key that the line names, if it opens.
type Answers = (Answer<String>, Option<DataKey>);

/// See [`Sealing::goal`].
fn goal(standing: &Standing<String>) -> Option<Goal> {
    let line = standing.line().filter(|_| standing.reason().is_none())?;
    let goal = Current {
        oldest: line.number,
        used: Use::SealedOnly,
        ..line
    };
    (goal != line).then_some(Goal(goal))
}

/// Why an object of the history was not opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotOpened {
    /// That object is wrong, whoever reads it.
    Corrupt(String),
    /// By its first bytes it is one that the app takes no more: in the clear, or under
    /// a number below the oldest accepted.
    TakenNoMore(String),
    /// The data key of that object alone does not open: its copies are damaged, or
    /// are under secrets keys that this node was not given.
    NoKey(String),
    /// This node may not serve the app now, or not read its data keys.
    Refused(String),
    /// The bucket did not say.
    Bucket(String),
}

impl NotOpened {
    /// Why nobody will open that object, as far as this node can tell; `None`: the
    /// trouble is this node's or the bucket's, and passes. Said by the error alone:
    /// how the app stands may have changed since.
    pub(crate) fn for_good(self) -> Option<String> {
        match self {
            Self::Corrupt(why) | Self::TakenNoMore(why) | Self::NoKey(why) => Some(why),
            Self::Refused(_) | Self::Bucket(_) => None,
        }
    }
}

/// Where an object was read, for what it proves of the app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Of {
    /// An actor's history. A sealed object there says that the app is sealed,
    /// whatever else does: nothing may be written in the clear beside it.
    History,
    /// What `actor restore` staged. It is the request's, and says nothing of the
    /// app.
    Staged,
}

/// How to open one object that was read: [`Sealing::prepare`] asked the bucket
/// what it needs, and [`Self::open`] is for a blocking thread.
pub(crate) enum Opening {
    /// It is not sealed, and that will do.
    AsItIs,
    Sealed {
        name: ObjectName,
        /// Where it is, for messages.
        at: String,
        key: Arc<DataKey>,
        limit: u64,
        /// Its number is above the one that `current` names.
        above: bool,
    },
}

impl Opening {
    /// The number of its data key; 0 for one that is not sealed.
    pub(crate) fn number(&self) -> u64 {
        match self {
            Self::AsItIs => 0,
            Self::Sealed { key, .. } => key.number(),
        }
    }

    /// The LTX file in `object`. `true` with it if the object proves that an
    /// older `current` was put back: see [`Sealing::put_back`].
    pub(crate) fn open(self, object: bytes::Bytes) -> Result<(bytes::Bytes, bool), NotOpened> {
        let Self::Sealed {
            name,
            at,
            key,
            limit,
            above,
        } = self
        else {
            return Ok((object, false));
        };
        // A sealed object, or nothing: the caller looked at the same bytes.
        match sealed::open([&*key], &name, object.into(), limit, Accept::SealedOnly) {
            Ok(sealed::Opened::Sealed { ltx, .. }) => Ok((ltx.into(), above)),
            Ok(sealed::Opened::Plain(_)) => Err(corrupt(&at, SealedError::NotSealed)),
            Err(e) => Err(corrupt(&at, e)),
        }
    }
}

fn corrupt(at: impl std::fmt::Display, why: impl std::fmt::Display) -> NotOpened {
    NotOpened::Corrupt(format!("{at}: {why}"))
}

/// [`Opening::open`], for an async thread.
async fn open_aside(
    opening: Opening,
    object: bytes::Bytes,
) -> Result<(bytes::Bytes, bool), NotOpened> {
    let opened = tokio::task::spawn_blocking(move || opening.open(object)).await;
    opened.map_err(|e| NotOpened::Bucket(e.to_string()))?
}

/// See [`Cluster::seen_by_peers`].
type PeersSeen = Box<dyn Fn() -> Peers + Send + Sync>;

/// Reads the heartbeats of the other nodes anew, as [`Since`] says. `false`: that failed.
type HearsAnew = Box<dyn Fn(Since) -> futures_util::future::BoxFuture<'static, bool> + Send + Sync>;

/// What the bucket's answer to [`StateKeys::stand`] is, and the key, if it opens. `glance`:
/// what stands there if that found no line, if somebody looked; `held`: the id of the key of a
/// number that this node opened before.
///
/// # Errors
/// The bucket did not answer: that may pass by itself, and says nothing.
fn said_of(
    found: Result<Option<Stand>, StateKeyError>,
    glance: Option<Glance>,
    held: impl Fn(u64) -> Option<sealed::DataKeyId>,
) -> Result<(Found<String>, Option<DataKey>), String> {
    let (line, key) = match found {
        Ok(None) => {
            return match glance {
                None | Some(Glance::Absent) => Ok((Found::Absent, None)),
                Some(Glance::NoKey) => Ok((Found::NoKey, None)),
                // It came since: the next read has it whole.
                Some(Glance::Stands(_)) => Err("it changed meanwhile".into()),
            };
        }
        Ok(Some(found)) => found,
        Err(e) => {
            return match fault_of(e)? {
                Fault::Denied(why) => Ok((Found::Denied(why), None)),
                // Whatever is wrong, there is no line to go by.
                Fault::Key(fault) => Ok((Found::Broken(words_of(fault)), None)),
            };
        }
    };
    let fault = match key {
        Ok(key) => {
            if held(line.number).is_none_or(|held| held == key.id()) {
                return Ok((Found::Line(line, Ok(())), Some(key)));
            }
            KeyFault::Forged(StateKeyError::Differ(line.number).to_string())
        }
        Err(e) => match fault_of(e)? {
            Fault::Denied(why) => return Ok((Found::Denied(why), None)),
            Fault::Key(fault) => fault,
        },
    };
    Ok((Found::Line(line, Err(fault)), None))
}

/// An error of [`StateKeys::stand`] that does not pass by itself.
enum Fault {
    /// The credentials may not read it.
    Denied(String),
    /// Of the line, or of the data key that it names.
    Key(KeyFault<String>),
}

/// What an error of the app's data keys is to a node. Each by its name: a new one does not
/// compile until somebody has said what it is.
///
/// # Errors
/// Nothing is known, and it may pass by itself.
fn fault_of(e: StateKeyError) -> Result<Fault, String> {
    let why = e.to_string();
    Ok(Fault::Key(match e {
        StateKeyError::Bucket(NoAnswer::Denied { .. }) => return Ok(Fault::Denied(why)),
        StateKeyError::Bucket(NoAnswer::Failed(why)) => return Err(why),
        StateKeyError::Stopped { .. } => return Err(why),
        StateKeyError::Forged => KeyFault::Forged(why),
        StateKeyError::OtherSecretsKeys { number, under } => {
            KeyFault::OtherSecrets { number, under }
        }
        StateKeyError::NoSecretsKey => KeyFault::NoSecrets(why),
        StateKeyError::Missing(_) | StateKeyError::Unwrapped(_) => KeyFault::Missing(why),
        StateKeyError::Unsafe(_)
        | StateKeyError::Corrupt(_)
        | StateKeyError::LaterForm(_)
        | StateKeyError::Tampered(_)
        | StateKeyError::CurrentGone
        | StateKeyError::Backward
        | StateKeyError::Differ(_)
        | StateKeyError::Moved(_)
        | StateKeyError::Uncovered { .. }
        | StateKeyError::LastNumber(_)
        | StateKeyError::Taken(_)
        | StateKeyError::Retired(_)
        | StateKeyError::RetiredMeanwhile(_)
        | StateKeyError::StillThere(_)
        | StateKeyError::Busy
        | StateKeyError::Random
        | StateKeyError::Cipher => KeyFault::Broken(why),
    }))
}

fn words_of(fault: KeyFault<String>) -> String {
    match fault {
        KeyFault::Forged(why)
        | KeyFault::NoSecrets(why)
        | KeyFault::Missing(why)
        | KeyFault::Broken(why) => why,
        KeyFault::OtherSecrets { number, under } => {
            StateKeyError::OtherSecretsKeys { number, under }.to_string()
        }
    }
}

/// See the module documentation.
pub(crate) struct Sealing {
    root: StateRoot,
    app: String,
    /// The app's labels on the metrics page.
    labels: Arc<str>,
    prefix: String,
    /// The app's `state-keys/`, as messages name it.
    folder: String,
    store: Arc<dyn ObjectStore>,
    keys: StateKeys,
    config: SealingConfig,
    /// How long one request may take.
    attempt: Duration,
    /// The lines that live nodes of the app say they saw, as last read.
    peers: std::sync::OnceLock<PeersSeen>,
    anew: std::sync::OnceLock<HearsAnew>,
    /// See [`Self::keeps`].
    keeps: std::sync::OnceLock<(Duration, bool)>,
    /// Where [`Known::furthest`] is kept, and this node's folder of the app.
    seen: std::sync::OnceLock<(PathBuf, PathBuf)>,
    known: Mutex<Known>,
    /// A read ended, whatever it said.
    looked: std::sync::Condvar,
    /// What the times of [`Known::standing`] count from.
    started: Instant,
    /// One read at a time: answers settle in the order the bucket was asked.
    reads: tokio::sync::Mutex<()>,
}

/// Its app only: the bucket's client may show what it holds.
impl std::fmt::Debug for Sealing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sealing")
            .field("app", &self.app)
            .finish_non_exhaustive()
    }
}

impl Sealing {
    pub(crate) fn new(
        store: &Arc<dyn ObjectStore>,
        root: &StateRoot,
        config: SealingConfig,
        attempt: Duration,
    ) -> Self {
        let app = format!("{}/{}", root.tenant(), root.app());
        Self {
            folder: format!("{}formats/{app}/state-keys/", root.prefix()),
            prefix: root.prefix().to_owned(),
            labels: crate::metrics::app_labels(root.tenant(), root.app()),
            root: root.clone(),
            app,
            store: Arc::clone(store),
            keys: StateKeys::on_app_store(
                Arc::clone(store),
                root.prefix(),
                root.tenant(),
                root.app(),
            ),
            attempt,
            peers: std::sync::OnceLock::new(),
            anew: std::sync::OnceLock::new(),
            keeps: std::sync::OnceLock::new(),
            seen: std::sync::OnceLock::new(),
            known: Mutex::new(Known {
                standing: Standing::new(Node {
                    asks: config.on,
                    serves: config.serves,
                    serves_files: config.files,
                    stale_ms: u64::try_from(config.stale_after.as_millis()).unwrap_or(u64::MAX),
                }),
                held: BTreeMap::new(),
                unmarked_since: None,
                seen_read: false,
                began: None,
                whole: false,
                failed: None,
                floor_denied: None,
                pass: None,
                writing: Writing::default(),
                refused: 0,
                refused_said: None,
                #[cfg(feature = "test-hooks")]
                wrote: std::collections::BTreeSet::new(),
            }),
            looked: std::sync::Condvar::new(),
            started: Instant::now(),
            reads: tokio::sync::Mutex::default(),
            config,
        }
    }

    /// Of an app that is not sealed, in a bucket of its own: what a replica that
    /// a test makes by hand writes with.
    #[cfg(test)]
    pub(crate) fn off() -> Arc<Self> {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = StateRoot::new("", "t", "default");
        let config = SealingConfig {
            on: false,
            ..SealingConfig::default()
        };
        Arc::new(Self::new(&store, &root, config, Duration::from_secs(1)))
    }

    /// Another read of the same epoch, as the follower's.
    #[cfg(test)]
    pub(crate) async fn read_again(&self, epoch: u64) {
        self.read(epoch, Need::Since).await.unwrap();
    }

    /// What `key`, an object of `address`'s history, is sealed as.
    pub(crate) fn name_of(&self, address: &ActorAddress, key: &str) -> ObjectName {
        let actor = wasmkeep_storage::encode_segment(address.name());
        ObjectName::history(&self.root, address.class(), &actor, key)
    }

    /// The data key number in use; `None`: the app is not known to be sealed.
    pub(crate) fn number(&self) -> Option<u64> {
        self.current().map(|line| line.number)
    }

    /// The one that `object` says it is sealed under, if any.
    pub(crate) fn number_of(object: &[u8]) -> Option<u64> {
        match sealed::peek(object) {
            Ok(Form::Sealed { number, .. }) => Some(number),
            _ => None,
        }
    }

    /// The LTX file in `object`, read at `path` in the bucket, as [`Self::prepare`]
    /// takes it. `limit` is the longest file.
    ///
    /// # Errors
    /// As [`Self::prepare`] and [`Opening::open`].
    pub(crate) async fn open_stored(
        &self,
        name: impl Fn() -> ObjectName,
        path: &StorePath,
        object: bytes::Bytes,
        limit: u64,
    ) -> Result<bytes::Bytes, NotOpened> {
        let epoch = self.known().standing.epoch().unwrap_or_default();
        self.open_as(Of::History, epoch, name, path, object, limit)
            .await
    }

    /// The LTX file in `object`, which `actor restore` staged as `name` at `path`,
    /// in lease epoch `epoch`. A sealed one in an app that is not sealed is refused,
    /// and the app is served as before.
    ///
    /// # Errors
    /// As [`Self::open_stored`].
    pub(crate) async fn open_staged(
        &self,
        epoch: u64,
        name: impl FnOnce() -> ObjectName,
        path: &StorePath,
        object: bytes::Bytes,
        limit: u64,
    ) -> Result<bytes::Bytes, NotOpened> {
        self.open_as(Of::Staged, epoch, name, path, object, limit)
            .await
    }

    async fn open_as(
        &self,
        of: Of,
        epoch: u64,
        name: impl FnOnce() -> ObjectName,
        path: &StorePath,
        object: bytes::Bytes,
        limit: u64,
    ) -> Result<bytes::Bytes, NotOpened> {
        let opening = self
            .prepare_as(of, epoch, name, path, &object, limit)
            .await?;
        let number = opening.number();
        match open_aside(opening, object).await? {
            (ltx, false) => Ok(ltx),
            (_, true) => Err(self.put_back(path, number)),
        }
    }

    /// The LTX file in `object`, which a witness held as the object `name`: sealed
    /// under any number up to the one in use, also one that the app takes no more.
    /// It comes from a node of the app over a call that is authenticated, not from
    /// the bucket, where that rule is for objects made with a key that leaked. So
    /// what is in the bucket is for [`Self::open_stored`]. One that is not sealed is
    /// itself. `path`: where it would go.
    ///
    /// # Errors
    /// As [`Self::open_stored`], naming the witness's copy.
    pub(crate) async fn open_held(
        &self,
        name: impl Fn() -> ObjectName,
        path: &StorePath,
        object: bytes::Bytes,
    ) -> Result<bytes::Bytes, NotOpened> {
        let Some(number) = Self::number_of(&object) else {
            return Ok(object);
        };
        // Its file is the shorter of the two.
        let limit = object.len() as u64;
        // A number that is not known yet: how the app stands is read.
        if self.number().is_none_or(|now| number > now) {
            let opened = self.open_stored(&name, path, object.clone(), limit).await;
            let refused = self.current().is_some_and(|line| number < line.oldest);
            if opened.is_ok() || !refused {
                return opened;
            }
        }
        let Some(line) = self.current() else {
            return Err(NotOpened::Bucket(self.unread("it changed meanwhile")));
        };
        let at = format!("the witness's copy of {}", path.filename().unwrap_or("it"));
        let opening = Opening::Sealed {
            name: name(),
            key: self.key(&at, number, line).await?,
            at,
            limit,
            above: false,
        };
        open_aside(opening, object).await.map(|(ltx, _)| ltx)
    }

    /// What a command asks, in `object`, which was sealed as `name`; `at`: where it was read.
    /// It says nothing of the app, as what is staged does not.
    ///
    /// # Errors
    /// As [`Self::open_staged`]. One that is not sealed is corrupt.
    pub(crate) async fn open_words(
        &self,
        epoch: u64,
        name: ObjectName,
        at: &str,
        object: Vec<u8>,
    ) -> Result<bytes::Bytes, NotOpened> {
        if Self::number_of(&object).is_none() {
            return Err(corrupt(at, "it is no encrypted object"));
        }
        let (at, limit) = (StorePath::from(at), object.len() as u64);
        self.open_as(Of::Staged, epoch, || name, &at, object.into(), limit)
            .await
    }

    /// Whether the bytes under a segment's name in the bucket count as that segment:
    /// not in an app that takes such an object no more, though they are those that
    /// were to land, nor while this node cannot tell. Whoever drops a copy because
    /// of them asks.
    pub(crate) fn counts(&self, object: &[u8]) -> bool {
        let under = Self::number_of(object);
        self.known().standing.takes(under).unwrap_or(false)
    }

    /// Whether a name that is taken says nothing yet: in a sealed app, what is
    /// there may be an object the app takes no more, sent by a node that was
    /// paused across the end of a rotation. Whoever relies on it asks
    /// [`Self::takes`] first.
    pub(crate) fn looks_first(&self) -> bool {
        self.current().is_some()
    }

    /// Whether the app takes the object at `location`, by its first bytes. They
    /// prove nothing: only that it is not one that no reader would open. An error while
    /// this node cannot tell, since it refuses the app: neither answer would be true.
    pub(crate) async fn takes(
        &self,
        store: &dyn ObjectStore,
        location: &StorePath,
    ) -> object_store::Result<bool> {
        let range = 0..sealed::PEEK_LEN as u64;
        let first = store.get_range(location, range).await?;
        let under = match sealed::peek(&first) {
            Ok(Form::Sealed { number, .. }) => Some(number),
            Ok(Form::Plain) => None,
            Err(_) => return Ok(false),
        };
        self.judged(under)
    }

    /// Whether the object of `size` at `location` says by its first bytes that it is one
    /// that the app takes no more. Not of one that is no history object at all, nor of one
    /// that is gone. An error as of [`Self::takes`].
    pub(crate) async fn takes_no_more(
        &self,
        store: &dyn ObjectStore,
        location: &StorePath,
        size: u64,
    ) -> object_store::Result<bool> {
        let under = match crate::state_keys::form_of(store, location, size).await? {
            Some(Ok(Form::Sealed { number, .. })) => Some(number),
            Some(Ok(Form::Plain)) => None,
            Some(Err(_)) | None => return Ok(false),
        };
        self.judged(under).map(|takes| !takes)
    }

    /// [`Standing::takes`], for a reader of the bucket.
    fn judged(&self, under: Option<u64>) -> object_store::Result<bool> {
        let takes = self.known().standing.takes(under);
        takes.ok_or_else(|| object_store::Error::Generic {
            store: "bucket",
            source: self.untold().into(),
        })
    }

    /// Why this node cannot tell what the app takes.
    fn untold(&self) -> String {
        let why = self.refusal();
        why.unwrap_or_else(|| self.unread("it was not read yet"))
    }

    /// Keeps the furthest line seen in the data directory, `app_folder` being
    /// this node's folder of the app there. Before the first read.
    pub(crate) fn keep_in(&self, data_dir: &Path, root: &StateRoot, app_folder: &Path) {
        let encode = wasmkeep_storage::encode_segment;
        let file = data_dir
            .join(SEEN_FOLDER)
            .join(encode(root.tenant()))
            .join(encode(root.app()));
        let _ = self.seen.set((file, app_folder.to_owned()));
        // Now, and so before the first heartbeat: other nodes go by what it says there. What
        // cannot be read is read again, and is said, when the node first looks.
        if let Some(read) = self.reads_kept() {
            let _ = self.has_kept(read());
        }
    }

    /// Asks `peers` for the lines that live nodes saw.
    pub(super) fn ask_peers(&self, peers: PeersSeen) {
        let _ = self.peers.set(peers);
    }

    /// Has the heartbeats of all nodes read anew with `anew`, where a look needs that.
    pub(super) fn ask_peers_anew(&self, anew: HearsAnew) {
        let _ = self.anew.set(anew);
    }

    fn peers(&self) -> Peers {
        let peers = self.peers.get();
        peers.map_or_else(Peers::default, |peers| peers())
    }

    /// The heartbeats were read, and `seen` is what they say. Whoever of them saw the app encrypted takes this node's
    /// permission to write in the clear away, now, and it looks at once: in an app that is
    /// being encrypted it hears of it so, now and then, before it reads the line.
    pub(super) fn hears(self: &Arc<Self>, seen: &[(Current, String)]) {
        let mut known = self.known();
        if !known.standing.asks() {
            return;
        }
        let before = known.standing.must_look();
        known.standing.hears(seen);
        let looks = known.standing.must_look() && !before;
        drop(known);
        if looks && let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let sealing = Arc::clone(self);
            runtime.spawn(async move { sealing.catches_up().await });
        }
    }

    /// Looks again, if this node may not write before it did. Before anything is made that
    /// goes into the bucket: a write waits for the look, and does not fail for it.
    pub(crate) async fn catches_up(&self) {
        let epoch = {
            let known = self.known();
            let standing = &known.standing;
            standing.epoch().filter(|_| standing.must_look())
        };
        if let Some(epoch) = epoch {
            // What it says is asked for by whoever writes.
            let _ = self.read(epoch, Need::Since).await;
        }
    }

    /// The same for the worker of a database, which may wait: another looks.
    pub(crate) fn waits_for_a_look(&self) {
        let known = self.known();
        let most = self.attempt * ATTEMPTS;
        let waited = self
            .looked
            .wait_timeout_while(known, most, |known| known.standing.must_look());
        drop(waited);
    }

    /// The node's own settings, which its heartbeat says to whoever encrypts an
    /// app: for how long it keeps old history, and whether it keeps all of an idle
    /// actor's.
    pub(crate) fn keeps(&self, window: Duration, idle: bool) {
        let _ = self.keeps.set((window, idle));
    }

    fn known(&self) -> std::sync::MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether an object of the app may be sealed, as far as this node knows.
    pub(crate) fn on(&self) -> bool {
        self.known().standing.asks()
    }

    /// This node read in the app's upgrade floor that the app is, or was about
    /// to be, sealed. Also in a build that lets no app be sealed: it then looks.
    pub(super) fn marked_in_floor(&self) {
        let mut known = self.known();
        known.unmarked_since = None;
        known.standing.mark();
    }

    fn marked(&self) -> bool {
        self.known().standing.marked()
    }

    /// Whether the node refuses the app: cheap, for any caller.
    pub(crate) fn blocked(&self) -> bool {
        self.known().standing.reason().is_some()
    }

    /// Why it does.
    pub(crate) fn refusal(&self) -> Option<String> {
        let known = self.known();
        known.standing.reason().map(|reason| self.words(reason))
    }

    /// What a heartbeat says: whether the node announces the word, and its
    /// line. Nothing, as before there was one, while an app cannot be sealed.
    /// `epoch`: the lease epoch it is in, if it has its lease ([`Standing::says`]).
    pub(crate) fn said_in(&self, epoch: Option<u64>) -> (bool, Option<SealedState>) {
        let known = self.known();
        let standing = &known.standing;
        if !standing.asks() {
            return (false, None);
        }
        // Not before it read, nor while it may not: it would not see the app
        // sealed.
        let reads = standing.epoch().is_some() && standing.denied().is_none();
        let pass = known.pass.or_else(|| {
            // Of an app that has nothing to do, it says nothing.
            let off = !self.config.reseals && goal(standing).is_some();
            off.then_some((Pass::Off, 0, 0))
        });
        let word = self.config.on && self.config.serves && !self.config.secrets.is_empty() && reads;
        let line = SealedState {
            secrets: self.ids(),
            // Counted only while an app can be sealed.
            seals: known.writing.seals().filter(|_| self.config.on),
            window: self.keeps.get().map(|(window, _)| window.as_secs()),
            keeps_idle: self.keeps.get().is_some_and(|(_, idle)| *idle),
            pass: pass.map(|(pass, ..)| pass),
            left: pass.map(|(_, left, _)| left),
            stuck: pass.map(|(.., stuck)| stuck),
            drawn: standing
                .furthest()
                .and_then(|line| known.held.get(&line.number))
                .map(|key| key.drawn_ms()),
            ..standing.says(known.held.keys().copied().collect(), epoch)
        };
        (word, Some(line))
    }

    /// The same in the epoch of its last look.
    #[cfg(test)]
    pub(crate) fn said(&self) -> (bool, Option<SealedState>) {
        let epoch = self.known().standing.epoch();
        self.said_in(epoch)
    }

    /// The secrets keys that the node was given, in that order.
    pub(crate) fn secrets_keys(&self) -> &[SecretsKey] {
        &self.config.secrets
    }

    fn ids(&self) -> Vec<String> {
        let ids = self.config.secrets.iter().map(|key| key.id().to_owned());
        ids.collect()
    }

    /// Before an acquisition in lease epoch `epoch`: how the app stands, read
    /// in that epoch. What a node knew before a lapse does not count: it may
    /// have missed the end of a rotation or of a conversion, and would
    /// acknowledge what is refused by then.
    pub(crate) async fn gate(&self, epoch: u64) -> Result<(), OwnershipError> {
        if !self.on() {
            return Ok(());
        }
        let due = self.known().due(epoch);
        if due {
            let read = self.read(epoch, Need::Epoch).await;
            read.map_err(OwnershipError::Unavailable)?;
        }
        self.refusal()
            .map_or(Ok(()), |why| Err(OwnershipError::Refused(why)))
    }

    /// Reads how the app stands, and settles what it means. Whoever waited for
    /// another's read takes its answer, if it is one for its [`Need`]. `false`:
    /// the bucket answered, and did not say how the app stands.
    ///
    /// # Errors
    /// The bucket did not answer: nothing changed.
    async fn read(&self, epoch: u64, need: Need) -> Result<bool, String> {
        let asked = Instant::now();
        let _one = self.reads.lock().await;
        let (whole, met) = {
            let known = self.known();
            let since = |at: Option<Instant>| at.is_some_and(|at| at >= asked);
            let answered = match need {
                Need::Epoch => !known.due(epoch),
                Need::Since => since(known.began) && known.standing.epoch() == Some(epoch),
                Need::Whole => {
                    since(known.began) && known.standing.epoch() == Some(epoch) && known.whole
                }
            };
            if answered {
                return Ok(known.standing.learned());
            }
            if let Some((at, why)) = &known.failed
                && since(Some(*at))
            {
                return Err(why.clone());
            }
            let settled = known.standing.epoch() == Some(epoch) && known.standing.is_settled();
            let met = match known.standing.met() {
                Some(Reason::Met { path, .. }) => Some(path.clone()),
                _ => None,
            };
            (need == Need::Whole || !settled, met)
        };
        let began = Instant::now();
        if let Err(why) = self.read_seen().await {
            self.settle(epoch, began, false, Verdict::seen_unreadable(why));
            return Ok(true);
        }
        // Before the bucket is asked: a line that another node had seen by then
        // is not ahead of the one that the bucket has now.
        let mut peers = self.peers();
        let mut tried = Since::Unknown;
        // Before a lease epoch lets it write in the clear, what the others say has to be of that
        // epoch, of all nodes that there are.
        let begins = {
            let known = self.known();
            !known.standing.given_in(epoch) && known.standing.line().is_none()
        };
        if begins && peers.since < Since::Lease {
            tried = Since::Lease;
            if self.hears_anew(tried).await {
                peers = Peers {
                    since: tried,
                    ..self.peers()
                };
            }
        }
        let (verdict, key) = loop {
            self.known().standing.hears(&peers.seen);
            let asked = self.ask(epoch, whole, met.clone(), peers);
            let asked = tokio::time::timeout(self.attempt * ATTEMPTS, asked);
            let (answer, key) = match asked.await {
                Ok(Ok(answers)) => answers,
                Ok(Err(why)) => return self.no_answer(why),
                Err(_) => return self.no_answer("no answer in the time that the lease leaves"),
            };
            let denied = match &answer.line {
                Found::Denied(why) => Some(why.clone()),
                _ => None,
            };
            let verdict = {
                let known = self.known();
                let verdict = known.standing.judge(epoch, answer);
                self.warn_of_denied(&known, &verdict, denied);
                verdict
            };
            let Some(needs) = verdict.unheard() else {
                break (verdict, key);
            };
            // It may be encrypted, and this node would go by what it knew before its lease
            // epoch began. The nodes that saw more say so: they are heard anew, and the line is
            // read once more, after them.
            if tried >= needs || !self.hears_anew(needs).await {
                return self.no_answer("the heartbeats of the other nodes could not be read");
            }
            tried = needs;
            peers = Peers {
                since: needs,
                ..self.peers()
            };
        };
        let half_way = verdict.is_half_way();
        let key = key.map(Arc::new);
        if let Some(line) = verdict.checked() {
            self.write_seen(line).await;
            if let Some(key) = &key {
                let mut known = self.known();
                known.held.insert(line.number, Arc::clone(key));
            }
        }
        self.settle(epoch, began, whole, verdict);
        // `state seal` waits for a node to say that it opened the first key, one that refuses
        // the app half way too. Not before it is known that it refuses.
        if let Some(key) = key.filter(|_| half_way) {
            self.known().held.insert(key.number(), key);
        }
        Ok(self.known().standing.learned())
    }

    /// A read that is denied, and refuses nothing: said once, though it is asked again
    /// every period.
    fn warn_of_denied(&self, known: &Known, verdict: &Verdict<String>, why: Option<String>) {
        let Some(why) = why else { return };
        let app = crate::logging::named(&self.app);
        if verdict.never_sealed() && known.standing.denied() != Some(Marked::Never) {
            let warning = denied_warning(&self.app, &why);
            tracing::warn!(app = %app, "{}", crate::logging::text(&warning));
        }
        if verdict.keeps() && known.standing.learned() {
            tracing::warn!(app = %app, error = %crate::logging::text(&why), "whether the app is encrypted in the bucket cannot be read; it was not when this node last read it, and is served as such for a while");
        }
    }

    /// Everything that one read asks the bucket: how the app stands, what its
    /// floor says if that was asked ([`Self::floor`]), and whether the object that
    /// was met is still there.
    ///
    /// # Errors
    /// Why there is no answer.
    async fn ask(
        &self,
        epoch: u64,
        whole: bool,
        met: Option<String>,
        peers: Peers,
    ) -> Result<Answers, String> {
        let found = self
            .keys
            .stand(&self.config.secrets, whole, self.attempt)
            .await;
        let says = |e: StateKeyError| e.to_string();
        let unused = match &found {
            Ok(line) => line
                .as_ref()
                .is_none_or(|(line, _)| line.used == Use::Unused),
            Err(_) => false,
        };
        // In a new lease epoch the mark may have come while this node had no lease.
        if unused
            && !self.marked()
            && !self.known().standing.given_in(epoch)
            && self.floor().await? == Marked::Unclear
        {
            self.known().floor_denied = Some(Instant::now());
            return Err("its upgrade floor cannot be read".into());
        }
        // Which of the two "no line" is: only where it matters.
        let glance = match &found {
            Ok(None) if self.marked() => {
                let glance = within(self.attempt, 1, self.keys.glance()).await;
                Some(glance.map_err(says)?)
            }
            _ => None,
        };
        let floor = match &found {
            Err(StateKeyError::Bucket(NoAnswer::Failed(why))) => return Err(why.clone()),
            Err(StateKeyError::Bucket(_)) => self.floor().await?,
            Ok(None) if glance == Some(Glance::NoKey) => self.floor_beside_unused().await?,
            Ok(Some((line, _))) if line.used == Use::Unused => self.floor_beside_unused().await?,
            // The mark that this node read at its start: every line that says `sealed` comes
            // after it, and this one is read after it too.
            _ => self.floor_at_start(),
        };
        let there = match met {
            None => None,
            Some(path) => {
                let path = StorePath::from(path);
                let head = self.store.head(&path);
                // Still there, unless the bucket says that it is not.
                let answer = tokio::time::timeout(self.attempt, head).await;
                Some(!matches!(
                    answer,
                    Ok(Err(object_store::Error::NotFound { .. }))
                ))
            }
        };
        let held = |number| self.known().held.get(&number).map(|held| held.id());
        let (line, key) = said_of(found, glance, held)?;
        let answer = Answer {
            line,
            floor,
            peers,
            there,
        };
        Ok((answer, key))
    }

    /// `false`: not every heartbeat was read.
    async fn hears_anew(&self, since: Since) -> bool {
        match self.anew.get() {
            Some(anew) => anew(since).await,
            // Nobody is there to be heard.
            None => true,
        }
    }

    fn no_answer(&self, why: impl std::fmt::Display) -> Result<bool, String> {
        let why = self.unread(why);
        tracing::debug!(app = %crate::logging::named(&self.app), error = %why, "no answer");
        self.known().failed = Some((Instant::now(), why.clone()));
        self.looked.notify_all();
        Err(why)
    }

    /// What the app's upgrade floor said when this node started, or since.
    fn floor_at_start(&self) -> Marked {
        match self.marked() {
            true => Marked::Sealed,
            // An unreadable one stops the start.
            false => Marked::Never,
        }
    }

    /// The same of an app whose line may not be read.
    ///
    /// Read each time, also once it was marked: encrypting it may have been given up
    /// (`state give-up-sealing`), and this node would refuse the app for ever.
    async fn floor(&self) -> Result<Marked, String> {
        let found = within(self.attempt, 1, self.keys.marked()).await;
        let found = found.map_err(|e| e.to_string())?;
        match found {
            Marked::Sealed => self.marked_in_floor(),
            Marked::Never if self.is_unmarked() => {}
            // It says no less than before.
            _ if self.marked() => return Ok(Marked::Sealed),
            _ => {}
        }
        Ok(found)
    }

    /// The same beside a line that says that the app is not encrypted: whoever began to
    /// encrypt it may have given that up, and the mark is there no more. Asked only where it
    /// decides, and after the line: if both are of then, no line says `sealed` without a mark
    /// that comes after.
    async fn floor_beside_unused(&self) -> Result<Marked, String> {
        if !self.marked() {
            return Ok(Marked::Never);
        }
        match within(self.attempt, 1, self.keys.marked()).await {
            Ok(Marked::Never) if self.is_unmarked() => Ok(Marked::Never),
            Ok(Marked::Never) => Ok(Marked::Sealed),
            Ok(_) => {
                self.known().unmarked_since = None;
                Ok(Marked::Sealed)
            }
            Err(e) => Err(e.to_string()),
        }
    }

    /// The floor was read just now, and has no mark. That it had one counts until this has
    /// been so for [`UNMARKED_FOR`], in every look: `state give-up-sealing` puts the mark back
    /// if the app was encrypted while it ran, and takes no longer for that.
    fn is_unmarked(&self) -> bool {
        let mut known = self.known();
        if known.standing.marked() {
            let since = *known.unmarked_since.get_or_insert_with(Instant::now);
            if since.elapsed() < UNMARKED_FOR {
                return false;
            }
        }
        known.unmarked_since = None;
        known.standing.unmark();
        true
    }

    /// The reason of a read that said nothing.
    fn unread(&self, why: impl std::fmt::Display) -> String {
        format!("reading how the app is encrypted ({}): {why}", self.folder)
    }

    /// Records a verdict of a read that began at `began`.
    fn settle(&self, epoch: u64, began: Instant, whole: bool, verdict: Verdict<String>) {
        let ms = |at: Instant| {
            let since = at.saturating_duration_since(self.started);
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        };
        let mut known = self.known();
        let denied = known.standing.denied().is_some();
        let before = known.standing.reason().cloned();
        let standing = &mut known.standing;
        standing.settle(epoch, ms(began), ms(Instant::now()), verdict);
        if standing.denied().is_some() != denied {
            crate::metrics::state_keys_denied(&self.labels, !denied);
        }
        let number = standing.line().map(|line| line.number);
        self.log_change(before.as_ref(), standing.reason());
        known.writing.set(number);
        known.began = Some(began);
        known.whole = whole;
        drop(known);
        self.looked.notify_all();
    }

    fn log_change(&self, before: Option<&Reason<String>>, now: Option<&Reason<String>>) {
        let app = crate::logging::named(&self.app);
        match (before, now) {
            (before, Some(now)) if before != Some(now) => {
                let why = self.words(now);
                tracing::error!(app = %app, reason = %crate::logging::text(&why), "refusing the app's events and handing its actors over");
            }
            (Some(_), None) => tracing::info!(app = %app, "the app is served again"),
            _ => {}
        }
    }

    /// What is said of `reason`.
    fn words(&self, reason: &Reason<String>) -> String {
        let app = &self.app;
        let folder = &self.folder;
        match reason {
            Reason::WentBack { line, seen, by } => self.behind(*line, *seen, by),
            Reason::KeysGone => self.gone(),
            Reason::HalfWay => self.half_way(),
            Reason::Denied { why, by } => {
                let says = match by {
                    Told::Nobody => String::new(),
                    Told::Floor => {
                        ". Its upgrade floor says that it is, or may be, encrypted there".into()
                    }
                    Told::Nodes(nodes) if nodes.is_empty() => {
                        ". This node saw before that it is encrypted there".into()
                    }
                    Told::Nodes(nodes) => {
                        let nodes = nodes.join(", ");
                        format!(". Live node {nodes} says that it is encrypted there")
                    }
                };
                format!("{app} is not served: {why}{says}")
            }
            Reason::NoKey { number, under } => self.lacks(*number, under),
            Reason::KeyMissing(why) => self.broken(why),
            Reason::Broken(why) => self.broken(why),
            Reason::Version if self.config.serves => format!(
                "{app} has encrypted files, and this version ({}) does not serve such an app: it \
                 needs WasmKeep {}",
                crate::VERSION,
                wasmkeep_cluster::upgrade::FILES_SEALING_RELEASE
            ),
            Reason::Version => {
                format!(
                    "{app} is encrypted in the bucket, and this version ({}) does not serve such \
                     an app: it needs {}",
                    crate::VERSION,
                    wasmkeep_cluster::upgrade::sealing_release()
                )
            }
            Reason::SeenUnreadable(why) => why.clone(),
            Reason::Met {
                path,
                number,
                above: true,
                ..
            } => {
                format!(
                    "{app} is not served: {path} is sealed under data key {number}, above the one \
                     that its {folder}current names: an older one was put back. `wasmkeep state \
                     status --app {app}` says what is there"
                )
            }
            Reason::Met {
                path, number, id, ..
            } => {
                format!(
                    "{app} is not served: {path} is encrypted (data key {number}, id {id}), and \
                     nothing says that the app is: {folder}current is absent, `none` or `unused`. \
                     Nothing of the app runs here meanwhile, or plain history would be written \
                     beside it. If the app was encrypted, its data keys are gone: bring all of \
                     {folder} back, from a backup or from versions the bucket kept, and look with \
                     `wasmkeep state status --app {app}`. If it never was, this one object is not \
                     the app's own (copied from another bucket or app?): keep a copy of it \
                     elsewhere, then put back the object it replaced, or delete it alone if it \
                     replaced none. This node looks again every few seconds, and goes on by itself"
                )
            }
        }
    }

    fn broken(&self, why: &str) -> String {
        format!(
            "{} is not served: {why}. Its data keys are under {}: `wasmkeep state status --app \
             {}` says what is there",
            self.app, self.folder, self.app
        )
    }

    fn lacks(&self, number: u64, under: &[String]) -> String {
        let given = match self.ids().as_slice() {
            [] => "none was given to this node".into(),
            ids => format!("this node was given {}", ids.join(" and ")),
        };
        format!(
            "{} is encrypted in the bucket under data key {number}, which opens with secrets key \
             {}; {given} (--secrets-key)",
            self.app,
            under.join(" or ")
        )
    }

    /// The floor says that the app is encrypted, and its keys are not there.
    fn gone(&self) -> String {
        format!(
            "{} is not served: its upgrade floor says that it is encrypted in the bucket, and \
             {}current is not there. Bring back all of that folder that is missing, from a \
             backup or from versions the bucket kept (a rule that expires objects there must \
             go), or finish the copy if the bucket is being copied. This node looks again \
             every few seconds, and goes on by itself",
            self.app, self.folder
        )
    }

    /// The floor says that the app is encrypted, or was about to be, and the line that it is
    /// not.
    fn half_way(&self) -> String {
        format!(
            "{} is not served: its upgrade floor says that it is encrypted in the bucket, or was \
             about to be, and its {}current says that it is not. Either `wasmkeep state seal` was \
             stopped between the two: run it again, it goes on from there. Or an older one was \
             put back: bring the later one back, from a backup or from versions the bucket kept. \
             Or to leave the app as it was before: `wasmkeep state give-up-sealing`. \
             This node looks again every few seconds, and goes on by itself. Nothing of the app \
             runs here meanwhile, or plain history might be written into an encrypted app",
            self.app, self.folder
        )
    }

    /// `by`: the live nodes that saw a later line, `seen` being the furthest;
    /// none if this node did.
    fn behind(&self, line: Option<Current>, seen: Current, by: &[String]) -> String {
        let line = line.map_or_else(
            || "is not there, or is `none`".into(),
            |l| format!("says `{}`", l.shown()),
        );
        let right = ". If it was written again on purpose, and is right,";
        let (by, file) = if by.is_empty() {
            let file = self.seen.get().map_or_else(String::new, |(file, _)| {
                format!(
                    "{right} stop this node, remove {} and start it",
                    file.display()
                )
            });
            ("this node".to_owned(), file)
        } else {
            // It is their memory that stands against the line.
            let nodes = by.join(", ");
            let encode = wasmkeep_storage::encode_segment;
            let file = format!(
                "{SEEN_FOLDER}/{}/{}",
                encode(self.root.tenant()),
                encode(self.root.app())
            );
            let advice = format!(
                ". If the whole app was restored since, with `backup restore`, start this node \
                 again: it remembers what those said before. If the line was written again on \
                 purpose, and is right, do this on each of the nodes that saw a later one \
                 ({nodes}): stop it, remove {file} under its data directory and start it. Then \
                 start this node again, and any other that refuses the app"
            );
            (format!("live node {nodes}"), advice)
        };
        format!(
            "{} is not served: its {}current {line}, and {by} saw `{}` before. It only moves \
             forward, so an older one was put back or it was deleted{file}",
            self.app,
            self.folder,
            seen.shown()
        )
    }

    /// How to read `object`, just read at `path` for the actor's restore, as
    /// `name`: what the app stands for, and the key, asked of the bucket if they
    /// are not known. `limit` is the longest LTX file the restore takes.
    pub(crate) async fn prepare(
        &self,
        epoch: u64,
        name: impl FnOnce() -> ObjectName,
        path: &StorePath,
        object: &[u8],
        limit: u64,
    ) -> Result<Opening, NotOpened> {
        self.prepare_as(Of::History, epoch, name, path, object, limit)
            .await
    }

    async fn prepare_as(
        &self,
        of: Of,
        epoch: u64,
        name: impl FnOnce() -> ObjectName,
        path: &StorePath,
        object: &[u8],
        limit: u64,
    ) -> Result<Opening, NotOpened> {
        let (number, id) = match sealed::peek(object) {
            Ok(Form::Sealed { number, id }) => (number, id),
            Err(e @ (SealedError::LaterForm(_) | SealedError::CutShort(_))) => {
                return Err(corrupt(path, e));
            }
            // An LTX file, or nothing that this opens, for the decoder to say.
            other => {
                let takes = self.known().standing.takes(None);
                if other == Ok(Form::Plain) && takes != Some(true) {
                    return Err(match (takes, self.refusal()) {
                        (Some(_), _) => {
                            let why = format!("{path}: {}", SealedError::NotSealed);
                            NotOpened::TakenNoMore(why)
                        }
                        (None, Some(why)) => NotOpened::Refused(why),
                        (None, None) => NotOpened::Bucket(self.untold()),
                    });
                }
                if object.len() as u64 > limit {
                    let len = object.len() as u64;
                    return Err(corrupt(path, SealedError::TooLong { len, limit }));
                }
                return Ok(Opening::AsItIs);
            }
        };
        if of == Of::History {
            self.known().standing.must_ask();
        }
        // One drawn, or an app sealed, since the last read.
        let mut learned = true;
        if self.current().is_none_or(|line| number > line.number) {
            let read = self.read(epoch, Need::Whole).await;
            learned = read.map_err(NotOpened::Bucket)?;
        }
        if let Some(why) = self.refusal() {
            return Err(NotOpened::Refused(why));
        }
        // What is known does not explain the object, and nothing newer is: not
        // that the app has no keys, nor that its line went back.
        if !learned {
            let known = self.known();
            let waits = known.standing.waiting().map(|reason| self.words(reason));
            drop(known);
            let why = waits.unwrap_or_else(|| "denied".into());
            let why = format!("{why}; and {path} is sealed under data key {number}");
            return Err(NotOpened::Bucket(self.unread(why)));
        }
        let Some(line) = self.current() else {
            if of == Of::Staged {
                let why = format!(
                    "it is encrypted (data key {number}), and {} is not: it was made for \
                     another app, or before this app's data keys were lost",
                    self.app
                );
                return Err(corrupt(path, why));
            }
            return Err(self.met(path, number, id.to_string(), false));
        };
        if let Some(why) = object::refuses(&line, Some(number)) {
            return Err(NotOpened::TakenNoMore(format!("{path}: it {why}")));
        }
        Ok(Opening::Sealed {
            name: name(),
            at: path.to_string(),
            key: self.key(path, number, line).await?,
            limit,
            above: number > line.number,
        })
    }

    /// How the app will stand once nothing of its history needs an older key, nor is in
    /// the clear, while something may ([ADR 0051], section 7): what the pass over old
    /// history works for. `None`: there is nothing to do, or this node refuses the app.
    ///
    /// [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md
    pub(crate) fn goal(&self) -> Option<Goal> {
        goal(&self.known().standing)
    }

    /// Where that pass is on this node, for its heartbeat; `None`: there is nothing to do.
    pub(crate) fn pass_is(&self, pass: Option<(Pass, u64, u64)>) {
        self.known().pass = pass;
    }

    /// How this node takes part in that pass.
    pub(crate) fn config(&self) -> &SealingConfig {
        &self.config
    }

    /// The labels of the app on the metrics page.
    pub(crate) fn labels(&self) -> &Arc<str> {
        &self.labels
    }

    /// The line that the node goes by, of an app that is encrypted.
    pub(crate) fn current(&self) -> Option<Current> {
        self.known().standing.line()
    }

    /// The data key of the number that the object at `path` names.
    async fn key(
        &self,
        path: &(impl std::fmt::Display + Sync),
        number: u64,
        line: Current,
    ) -> Result<Arc<DataKey>, NotOpened> {
        if let Some(key) = self.known().held.get(&number) {
            return Ok(Arc::clone(key));
        }
        let secrets = &self.config.secrets;
        let read = self.keys.read(secrets, number);
        let read = within(self.attempt, secrets.len() + 2, read).await;
        let key = match read {
            Ok(key) => Arc::new(key),
            Err(StateKeyError::Bucket(NoAnswer::Failed(why))) => {
                return Err(NotOpened::Bucket(format!("data key {number}: {why}")));
            }
            // This actor's alone: the app's current data key opens.
            Err(StateKeyError::OtherSecretsKeys { number, under }) => {
                let why = format!("{path}: {}", self.lacks(number, &under));
                return Err(NotOpened::NoKey(why));
            }
            // Nothing was ever sealed under it: the number is altered.
            Err(e @ StateKeyError::Missing(_)) => {
                return Err(corrupt(path, format!("altered, or {e}")));
            }
            Err(e @ StateKeyError::Unwrapped(_)) if number > line.number => {
                return Err(corrupt(path, format!("altered, or {e}")));
            }
            Err(e) => {
                let why = format!(
                    "{path} is sealed under data key {number}, which this node cannot read ({}): \
                     {e}",
                    self.folder
                );
                // Denied, say: this node's trouble, and perhaps not another's.
                return Err(if e.is_no_answer() {
                    NotOpened::Refused(why)
                } else {
                    NotOpened::NoKey(why)
                });
            }
        };
        let mut known = self.known();
        let held = known.held.entry(number).or_insert_with(|| Arc::clone(&key));
        Ok(Arc::clone(held))
    }

    /// The object at `path` opened, under a data key above the one `current`
    /// names. Nothing is sealed under a number before `current` names it, so an
    /// older line was put back, and what else it says is as old.
    pub(crate) fn put_back(&self, path: &StorePath, number: u64) -> NotOpened {
        self.met(path, number, String::new(), true)
    }

    /// Refuses the app for the sealed object at `path`.
    fn met(&self, path: &StorePath, number: u64, id: String, above: bool) -> NotOpened {
        let mut known = self.known();
        let before = known.standing.reason().cloned();
        let now = known.standing.meets(Reason::Met {
            path: path.to_string(),
            number,
            id,
            above,
        });
        self.log_change(before.as_ref(), Some(now));
        NotOpened::Refused(self.words(now))
    }

    /// Reads, once, the furthest line this node saw before it was started.
    async fn read_seen(&self) -> Result<(), String> {
        let Some(read) = self.reads_kept() else {
            return Ok(());
        };
        let read = tokio::task::spawn_blocking(read).await;
        self.has_kept(read.map_err(std::io::Error::other).and_then(|read| read))
    }

    /// What reads it, from the disk; `None`: that is done, or there is no place for it.
    fn reads_kept(&self) -> Option<impl FnOnce() -> std::io::Result<Kept> + Send + use<>> {
        if self.known().seen_read {
            return None;
        }
        let (file, app_folder) = self.seen.get().cloned()?;
        let prefix = self.prefix.clone();
        Some(move || {
            let body = read_file(&file)?;
            body.map(|body| Ok((body, Place::now(&prefix, &app_folder)?)))
                .transpose()
        })
    }

    fn has_kept(&self, read: std::io::Result<Kept>) -> Result<(), String> {
        let Some((file, _)) = self.seen.get() else {
            return Ok(());
        };
        let unreadable = |why: String| {
            format!(
                "{} is not served: {}, where this node keeps how far it saw the app's encryption \
                 go, {why}. Repair it; or, if the app's {}current is right, stop this node, \
                 remove that file and start it",
                self.app,
                file.display(),
                self.folder
            )
        };
        let line = match read {
            Ok(None) => None,
            Ok(Some((body, place))) => {
                let (at, line) = parse_seen(&body)
                    .ok_or_else(|| unreadable("is not what this version writes".into()))?;
                let here = place.has(at);
                if !here {
                    tracing::info!(app = %crate::logging::named(&self.app), was = %line.shown(), "the whole app was restored, or its bucket prefix changed, since this node last saw how it is encrypted: that no longer counts");
                }
                here.then_some(line)
            }
            Err(e) => return Err(unreadable(format!("cannot be read ({e})"))),
        };
        let mut known = self.known();
        known.standing.saw_before(line);
        known.seen_read = true;
        Ok(())
    }

    /// Keeps `line`, just checked and not behind, if it is further than what is
    /// kept. Before anything relies on it; a disk that refuses leaves the
    /// process's own memory of it.
    async fn write_seen(&self, line: Current) {
        let Some((file, app_folder)) = self.seen.get().cloned() else {
            return;
        };
        if self.known().standing.furthest() == Some(line) {
            return;
        }
        let prefix = self.prefix.clone();
        let written = tokio::task::spawn_blocking(move || {
            let place = Place::now(&prefix, &app_folder)?.text();
            let body = format!("{SEEN_FORMAT}\n{place}\n{}\n", line.shown());
            write_file(&file, body.as_bytes())
        })
        .await;
        if let Err(e) = written.map_err(std::io::Error::other).and_then(|w| w) {
            tracing::warn!(app = %crate::logging::named(&self.app), error = %e, "how far the app's encryption went could not be kept on disk: after a restart this node would not notice that it went back");
        }
    }
}

/// What the disk has of it: the file, and what it has to be about to count.
type Kept = Option<(Vec<u8>, Place)>;

/// What a kept line is about: the bucket prefix, and the last restore of the
/// whole app that this node knows of. A run made before a rotation, restored
/// where the app was lost, starts from an earlier line, and what was seen of the
/// app before says nothing about it.
struct Place {
    prefix: String,
    /// The marker that restore left, in hex.
    restored: Option<String>,
}

impl Place {
    fn now(prefix: &str, app_folder: &Path) -> std::io::Result<Self> {
        let restored = read_file(&app_folder.join(RESTORED))?;
        Ok(Self {
            prefix: format!("prefix {prefix:?}\nrestored "),
            restored: restored.map(|body| hex(&body)),
        })
    }

    fn text(&self) -> String {
        format!("{}{}", self.prefix, self.restored.as_deref().unwrap_or("-"))
    }

    /// Whether a line kept for `at` counts here. No marker says nothing: `app
    /// delete` removes it, and the app's data keys stay and only move forward.
    fn has(&self, at: &str) -> bool {
        at.strip_prefix(&self.prefix)
            .is_some_and(|restored| self.restored.as_deref().is_none_or(|now| now == restored))
    }
}

/// What a kept line is about, and the line.
fn parse_seen(body: &[u8]) -> Option<(&str, Current)> {
    let text = std::str::from_utf8(body).ok()?;
    let rest = text.strip_prefix(SEEN_FORMAT)?.strip_prefix('\n')?;
    let (at, line) = rest.strip_suffix('\n')?.rsplit_once('\n')?;
    Some((at, Current::parse(line)?))
}

fn read_file(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    let file = match std::fs::File::open(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        file => file?,
    };
    crate::fds::read_at_most(file, MAX_SEEN)?
        .map(Some)
        .ok_or_else(|| std::io::Error::other("too long"))
}

/// Whole or not at all, and on the disk once it returns.
fn write_file(path: &Path, body: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    // Of this write alone: one that nobody waits for any more may still run.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().ok_or(std::io::ErrorKind::InvalidInput)?;
    let folder = path.parent().ok_or(std::io::ErrorKind::InvalidInput)?;
    private::create_dir_all(folder)?;
    let temp = format!(".{}.{}.{n}.tmp", name.to_string_lossy(), std::process::id());
    let temp = folder.join(temp);
    let written = (|| {
        let mut file = private::create_new(&temp)?;
        file.write_all(body)?;
        file.sync_all()?;
        std::fs::rename(&temp, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    written?;
    std::fs::File::open(folder)?.sync_all()
}

impl Cluster {
    /// The lines that other live nodes of this app say they checked, by the
    /// heartbeats read last: what a node that never saw the app has to judge a line
    /// by whose MAC it cannot check, or that is gone. It asks for nothing, and is
    /// worth what the heartbeats are.
    pub(super) fn seen_by_peers(&self) -> Peers {
        // Before the view is read: it may be newer than this says, and never older.
        let since = self.heard_since();
        let said = self.said_by_peers();
        Peers { since, ..said }
    }

    /// The same without since when. While a view is made nothing else may be asked: that holds
    /// the process's heartbeats.
    pub(super) fn said_by_peers(&self) -> Peers {
        let now = now_ms();
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let live = peers
            .iter()
            .filter(|(_, peer)| peer.app == self.serves && peer.believed_until_ms > now);
        let said = |(id, peer): (&'_ String, &'_ Peer)| (id.clone(), peer.clone());
        let live: Vec<_> = live.map(said).collect();
        Peers::of(live.iter().filter_map(|(id, peer)| {
            Some((id.as_str(), peer.sealed_state.as_ref()?, peer.renewed))
        }))
    }

    /// [`Since::Lease`] if the view has a listing of all nodes of this lease epoch.
    fn heard_since(&self) -> Since {
        let epoch = self.validity.epoch();
        let lease = *self.lease_since.lock().unwrap_or_else(|p| p.into_inner());
        let since = lease.filter(|(of, _)| *of == epoch).map(|(_, at)| at);
        let viewed = self.viewed.load(std::sync::atomic::Ordering::Acquire);
        match since.is_some_and(|at| self.transport.listed_since(at, viewed)) {
            true => Since::Lease,
            false => Since::Unknown,
        }
    }

    /// Lists all nodes, for this app's encryption: now, or since this node has its lease.
    pub(super) async fn hears_since(&self, since: Since) -> bool {
        if since == Since::Asked {
            return self.refresh_view(true).await;
        }
        // One for all apps of the process that wait for it: after a lapse each does. Also if it
        // fails: whoever waited since before it began has its answer, or the last of many would
        // wait for as many listings of a bucket that does not answer.
        let waits = std::time::Instant::now();
        let mut last = self.transport.hears_anew.lock().await;
        if self.heard_since() >= since {
            return true;
        }
        if last.is_some_and(|(began, read)| !read && began >= waits) {
            return false;
        }
        let began = std::time::Instant::now();
        #[cfg(test)]
        self.transport
            .heard_anew
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let read = self.refresh_view(true).await;
        *last = Some((began, read));
        read
    }

    /// How this app's state is encrypted.
    pub(crate) fn sealing(&self) -> &Arc<Sealing> {
        &self.sealing
    }

    /// [`Sealing::gate`] of lease epoch `epoch`.
    pub(super) async fn sealing_gate(&self, epoch: u64) -> Result<(), OwnershipError> {
        // Without its lease this node is nobody that a command waits for: what it reads then
        // counts for no later epoch.
        if self.sealing.on() && !self.validity.valid_in(epoch) {
            return Err(OwnershipError::Unavailable(
                "this node has no lease now".into(),
            ));
        }
        self.sealing.gate(epoch).await?;
        // Read in an epoch that ended meanwhile: the next one reads again.
        if self.sealing.on() && self.validity.epoch() != epoch {
            return Err(OwnershipError::Unavailable(
                "this node's lease lapsed while it read how the app is encrypted".into(),
            ));
        }
        Ok(())
    }

    /// Follows the app's `state-keys/current` beside its deploy follower,
    /// whose reads of the change marker `reads` tells of. Never returns.
    ///
    /// Of an app that is not sealed it reads one object when the marker moved, and what a new
    /// lease epoch asks for, and nothing otherwise: whoever seals an app waits until every live node
    /// says that it opened its key, so a marker that was lost delays that
    /// command, and no node goes on in the clear unnoticed. Of a sealed one it
    /// reads the line and its key at each read of the app's keys as well, once
    /// a minute at the latest. A read that said nothing is made again every
    /// period; one that is denied, of an app that was never sealed, when the
    /// marker moved and once a minute. When another node says that it saw the app encrypted,
    /// one that writes in the clear looks at once ([`Sealing::hears`]).
    pub(crate) async fn follow_state_keys(
        self: Arc<Self>,
        reads: Arc<crate::apps::AppReads>,
        period: Duration,
    ) {
        let mut settled: Option<(u64, u64)> = None;
        loop {
            if self.sealing.on() && self.validity.valid() {
                let at = (reads.marker_moves(), reads.reads());
                let (sealed, unsettled, begins) = {
                    let known = self.sealing.known();
                    let standing = &known.standing;
                    let denied = standing.denied().is_some()
                        && known.began.is_none_or(|at| at.elapsed() >= DENIED_AGAIN);
                    let unsettled = standing.reason().is_some()
                        || standing.waiting().is_some()
                        || standing.must_look();
                    // Also of an app that is at rest: until it looked in a new lease epoch, this
                    // node cannot say for another how the app stands, nor to a command. After a
                    // look that said nothing not before a minute: whoever wants an actor looks.
                    let failed = known.failed.as_ref();
                    let begins = !standing.is_of(self.validity.epoch())
                        && failed.is_none_or(|(at, _)| at.elapsed() >= DENIED_AGAIN);
                    (standing.line().is_some(), unsettled || denied, begins)
                };
                let due = unsettled
                    || begins
                    || settled.is_none_or(|(moves, _)| moves != at.0)
                    || (sealed
                        && (settled != Some(at)
                            || (reads.on_marker() && !reads.marker_read_within(period * 2))));
                if due {
                    let began = Instant::now();
                    let read = self.sealing.read(self.validity.epoch(), Need::Since);
                    let learned = read.await;
                    let (never, no_floor) = {
                        let known = self.sealing.known();
                        let never = known.standing.denied() == Some(Marked::Never);
                        (never, known.floor_denied.is_some_and(|at| at >= began))
                    };
                    // Rights do not come back by asking every period.
                    if learned.is_ok_and(|learned| learned || never) || no_floor {
                        settled = Some(at);
                    }
                }
            }
            tokio::select! {
                () = tokio::time::sleep(period) => {}
                () = reads.marker_moved() => {}
            }
        }
    }
}

#[cfg(test)]
mod table;
#[cfg(test)]
mod tests;

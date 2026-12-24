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
//! **What refuses the app** is in [`Block`]. The node then hands its actors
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
//! **An app that is not sealed pays nothing until the gate opens.** Until
//! [`STATE_SEALING_BUILT`] no command seals an app, so nothing here asks the
//! bucket anything, unless a restore meets a sealed object all the same.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::time::Instant;
use wasmkeep_cluster::sealed_state::{SealedState, Seen};
use wasmkeep_cluster::upgrade::STATE_SEALING_BUILT;

use super::*;
use crate::sealed::{self, Accept, DataKey, Form, ObjectName, SealedError};
use crate::secrets::{SecretsKey, hex};
use crate::state_keys::{
    Current, Glance, Marked, NoAnswer, Stand, StateKeyError, StateKeys, Use, denied_warning, within,
};

/// Whether this version seals the history it writes: every writer of history
/// on a node does, or none. Until then a sealed app is refused ([`Block`]):
/// this node would write its history in the clear and, once the app takes
/// sealed objects only, acknowledge writes that nobody can read.
const SEALS_HISTORY: bool = false;

// The gate cannot open before the writers seal: this does not compile.
const _: () = assert!(
    !STATE_SEALING_BUILT || SEALS_HISTORY,
    "a build that lets an app be sealed must seal what its nodes write"
);

/// The least time between two reads for acquisitions of an app that is refused.
const AGAIN: Duration = Duration::from_secs(3);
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
    /// Whether a sealed app is served. For tests, as a version whose writers
    /// seal: this one writes in the clear whatever this says.
    #[doc(hidden)]
    pub serves: bool,
    /// How long the app is still served once its current data key cannot be
    /// read: [`crate::secret_store::STALE_AFTER`]. Tests shorten it.
    #[doc(hidden)]
    pub stale_after: Duration,
}

impl Default for SealingConfig {
    fn default() -> Self {
        Self {
            secrets: Vec::new(),
            on: STATE_SEALING_BUILT,
            serves: SEALS_HISTORY,
            stale_after: crate::secret_store::STALE_AFTER,
        }
    }
}

/// Why the node refuses the app.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Block {
    /// For the heartbeat.
    word: &'static str,
    why: String,
    /// The secrets keys, any one of which would do.
    lacks: Vec<String>,
    /// The sealed object that `current` does not account for.
    met: Option<Met>,
}

/// A sealed object that `current` does not account for: while it is there, and
/// nothing names its number, the app is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Met {
    path: StorePath,
    number: u64,
}

impl Block {
    /// Whether a line that said `sealed` is why, and not that nothing could be
    /// read, nor the object that was met: a floor that says nothing does not undo
    /// it.
    fn is_of_the_line(&self) -> bool {
        self.met.is_none() && !matches!(self.word, "denied" | "seen-unreadable")
    }

    fn new(word: &'static str, why: String) -> Self {
        Self {
            word,
            why,
            lacks: Vec::new(),
            met: None,
        }
    }
}

/// How the app stands, as last read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Stands {
    #[default]
    Unread,
    /// Not sealed.
    Plain,
    Sealed(Current),
}

#[derive(Debug, Default)]
struct Known {
    stands: Stands,
    /// The data keys opened, by number.
    held: BTreeMap<u64, Arc<DataKey>>,
    /// The furthest line whose MAC was checked, by this node on this data
    /// directory.
    furthest: Option<Current>,
    /// The file that keeps it was read.
    seen_read: bool,
    block: Option<Block>,
    /// Since when the app would be refused, and why.
    waiting: Option<(Instant, Block)>,
    /// The lease epoch of the last read that said something, and when it began.
    epoch: Option<u64>,
    began: Option<Instant>,
    /// Whether that one was whole, and whether it said how the app stands: one
    /// that was denied did not.
    whole: bool,
    learned: bool,
    /// Whether that one was denied, and what the app's floor said then.
    denied: Option<Marked>,
    /// When the last read without an answer ended, and what is known of why.
    failed: Option<(Instant, String)>,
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
    /// Why a line that was read refuses the app, or will if it lasts.
    fn of_the_line(&self) -> Option<&Block> {
        let waiting = self.waiting.as_ref().map(|(_, block)| block);
        let mut both = self.block.iter().chain(waiting);
        both.find(|block| block.is_of_the_line())
    }

    /// Whether an acquisition in `epoch` reads first.
    fn due(&self, epoch: u64) -> bool {
        let again = self.began.is_none_or(|at| at.elapsed() >= AGAIN);
        self.epoch != Some(epoch) || (self.block.is_some() && again)
    }
}

/// What [`Sealing::ask`] found.
type Answers = (Result<Option<Stand>, StateKeyError>, Option<Marked>, bool);

/// What a read means.
enum Verdict {
    /// The app is served.
    ///
    /// With the line whose MAC was checked, and its key.
    Fine(Stands, Option<(Current, DataKey)>),
    /// It is refused now.
    Refuse(Block),
    /// It is refused if this lasts, and at once by a node that begins an epoch.
    RefuseIfItLasts(Block),
    /// Nothing changes.
    Keep,
    /// The node may not read how the app stands, and it was never sealed: it is
    /// served. Nothing was learned. With what the log says.
    NeverSealed(String),
}

/// Why an object of the history was not opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NotOpened {
    /// That object is wrong, whoever reads it.
    Corrupt(String),
    /// This node cannot run the actor now.
    Refused(String),
    /// The bucket did not say.
    Bucket(String),
}

/// How to open one object that was read: [`Sealing::prepare`] asked the bucket
/// what it needs, and [`Self::open`] is for a blocking thread.
pub(crate) enum Opening {
    /// It is not sealed, and that will do.
    AsItIs,
    Sealed {
        name: ObjectName,
        path: StorePath,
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
            path,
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
            Ok(sealed::Opened::Plain(_)) => Err(corrupt(&path, SealedError::NotSealed)),
            Err(e) => Err(corrupt(&path, e)),
        }
    }
}

fn corrupt(path: &StorePath, why: impl std::fmt::Display) -> NotOpened {
    NotOpened::Corrupt(format!("{path}: {why}"))
}

/// See the module documentation.
pub(crate) struct Sealing {
    app: String,
    /// The app's labels on the metrics page.
    labels: Arc<str>,
    prefix: String,
    /// The app's `state-keys/`, as messages name it.
    folder: String,
    store: Arc<dyn ObjectStore>,
    keys: StateKeys,
    config: SealingConfig,
    /// [`SealingConfig::on`], or a restore met a sealed object.
    on: AtomicBool,
    /// The record of the app's upgrade floor says that it is, or was about to
    /// be, sealed: that stays true.
    marked: AtomicBool,
    /// Whether [`Known::block`] is set, for whoever asks often.
    blocked: AtomicBool,
    /// How long one request may take.
    attempt: Duration,
    /// Where [`Known::furthest`] is kept, and this node's folder of the app.
    seen: std::sync::OnceLock<(PathBuf, PathBuf)>,
    known: Mutex<Known>,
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
    pub(super) fn new(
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
            app,
            store: Arc::clone(store),
            keys: StateKeys::new(Arc::clone(store), root.prefix(), root.tenant(), root.app()),
            on: AtomicBool::new(config.on),
            marked: AtomicBool::new(false),
            blocked: AtomicBool::new(false),
            attempt,
            seen: std::sync::OnceLock::new(),
            known: Mutex::default(),
            reads: tokio::sync::Mutex::default(),
            config,
        }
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
    }

    fn known(&self) -> std::sync::MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn on(&self) -> bool {
        self.on.load(Ordering::Acquire)
    }

    /// This node read in the app's upgrade floor that the app is, or was about
    /// to be, sealed. Also in a build that lets no app be sealed: it then looks.
    pub(super) fn marked_in_floor(&self) {
        self.marked.store(true, Ordering::Release);
        self.on.store(true, Ordering::Release);
    }

    fn marked(&self) -> bool {
        self.marked.load(Ordering::Acquire)
    }

    /// Whether the node refuses the app: cheap, for any caller.
    pub(crate) fn blocked(&self) -> bool {
        self.blocked.load(Ordering::Acquire)
    }

    /// Why it does.
    pub(crate) fn refusal(&self) -> Option<String> {
        if !self.blocked() {
            return None;
        }
        self.known().block.as_ref().map(|block| block.why.clone())
    }

    /// What a heartbeat says: whether the node announces the word, and its
    /// line. Nothing, as before there was one, while an app cannot be sealed.
    pub(super) fn said(&self) -> (bool, Option<SealedState>) {
        if !self.on() {
            return (false, None);
        }
        let known = self.known();
        // Not before it read, nor while it may not: it would not see the app
        // sealed.
        let reads = known.epoch.is_some() && known.denied.is_none();
        let word = self.config.on && self.config.serves && !self.config.secrets.is_empty() && reads;
        let line = SealedState {
            secrets: self.ids(),
            keys: known.held.keys().copied().collect(),
            seen: known.furthest.map(|line| Seen {
                number: line.number,
                oldest: line.oldest,
                used: line.used.word().into(),
            }),
            lacks: known
                .block
                .as_ref()
                .map(|block| block.lacks.clone())
                .unwrap_or_default(),
            refused: known.block.as_ref().map(|block| block.word.into()),
            unread: known.denied.map(|_| "denied".into()),
        };
        (word, Some(line))
    }

    fn ids(&self) -> Vec<String> {
        let ids = self.config.secrets.iter().map(|key| key.id().to_owned());
        ids.collect()
    }

    /// Before an acquisition in lease epoch `epoch`: how the app stands, read
    /// in that epoch. What a node knew before a lapse does not count: it may
    /// have missed the end of a rotation or of a conversion, and would
    /// acknowledge what is refused by then.
    pub(super) async fn gate(&self, epoch: u64) -> Result<(), OwnershipError> {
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
                Need::Since => since(known.began) && known.epoch == Some(epoch),
                Need::Whole => since(known.began) && known.epoch == Some(epoch) && known.whole,
            };
            if answered {
                return Ok(known.learned);
            }
            if let Some((at, why)) = &known.failed
                && since(Some(*at))
            {
                return Err(why.clone());
            }
            let settled = known.epoch == Some(epoch)
                && known.stands != Stands::Unread
                && known.block.is_none()
                && known.waiting.is_none()
                && known.denied.is_none();
            let met = known.block.as_ref().and_then(|block| block.met.clone());
            (need == Need::Whole || !settled, met)
        };
        let began = Instant::now();
        if let Err(block) = self.read_seen().await {
            let denied = self.known().denied;
            self.settle(epoch, began, false, (Verdict::Refuse(block), denied), false);
            return Ok(true);
        }
        let asked = tokio::time::timeout(self.attempt * ATTEMPTS, self.ask(whole, met)).await;
        let (found, floor, there) = match asked {
            Ok(Ok(answers)) => answers,
            Ok(Err(why)) => return self.no_answer(why),
            Err(_) => return self.no_answer("no answer in the time that the lease leaves"),
        };
        let denied = floor.filter(|_| matches!(found, Err(StateKeyError::Bucket(_))));
        let verdict = self.judge(epoch, found, floor);
        if let Verdict::Fine(_, Some((line, _))) = &verdict {
            self.write_seen(*line).await;
        }
        self.settle(epoch, began, whole, (verdict, denied), there);
        Ok(self.known().learned)
    }

    /// Everything that one read asks the bucket: how the app stands, what its
    /// floor says if that was asked ([`Self::floor`]), and whether the object that
    /// was met is still there.
    ///
    /// # Errors
    /// Why there is no answer.
    async fn ask(&self, whole: bool, met: Option<Met>) -> Result<Answers, String> {
        let found = self
            .keys
            .stand(&self.config.secrets, whole, self.attempt)
            .await;
        let floor = match &found {
            Err(StateKeyError::Bucket(NoAnswer::Failed(why))) => return Err(why.clone()),
            Err(StateKeyError::Bucket(_)) | Ok(None) => self.floor(found.is_ok()).await,
            _ => Ok(None),
        };
        let floor = floor.map_err(|e| e.to_string())?;
        let number = match &found {
            Ok(Some((line, _))) if line.used > Use::Unused => Some(line.number),
            _ => None,
        };
        let there = match &met {
            Some(met) if number.is_none_or(|n| n < met.number) => {
                let head = self.store.head(&met.path);
                // Still there, unless the bucket says that it is not.
                let answer = tokio::time::timeout(self.attempt, head).await;
                !matches!(answer, Ok(Err(object_store::Error::NotFound { .. })))
            }
            _ => false,
        };
        Ok((found, floor, there))
    }

    fn no_answer(&self, why: impl std::fmt::Display) -> Result<bool, String> {
        let why = self.unread(why);
        tracing::debug!(app = %crate::logging::named(&self.app), error = %why, "no answer");
        self.known().failed = Some((Instant::now(), why.clone()));
        Err(why)
    }

    /// What the app's upgrade floor says of an app that has no line (`absent`), or
    /// whose line may not be read. `None`: nothing against the first.
    async fn floor(&self, absent: bool) -> Result<Option<Marked>, StateKeyError> {
        if absent {
            // The mark comes after `none`, which a command that died leaves.
            let gone = self.marked()
                && within(self.attempt, 1, self.keys.glance()).await? == Glance::Absent;
            return Ok(gone.then_some(Marked::Sealed));
        }
        if self.marked() {
            return Ok(Some(Marked::Sealed));
        }
        let found = within(self.attempt, 1, self.keys.marked()).await?;
        if found == Marked::Sealed {
            self.marked_in_floor();
        }
        Ok(Some(found))
    }

    /// The reason of a read that said nothing.
    fn unread(&self, why: impl std::fmt::Display) -> String {
        format!("reading how the app is encrypted ({}): {why}", self.folder)
    }

    /// What an answer of the bucket means, given what is known. `floor`: what
    /// the app's upgrade floor says, if that was asked ([`Self::floor`]).
    fn judge(
        &self,
        epoch: u64,
        found: Result<Option<Stand>, StateKeyError>,
        floor: Option<Marked>,
    ) -> Verdict {
        let known = self.known();
        let (line, key) = match found {
            Ok(Some(found)) => found,
            // Not sealed, unless it was: `current` never goes away.
            Ok(None) => {
                return match known.furthest {
                    Some(seen) => Verdict::Refuse(self.behind(None, seen)),
                    None if floor == Some(Marked::Sealed) => Verdict::Refuse(self.gone()),
                    None => Verdict::Fine(Stands::Plain, None),
                };
            }
            Err(StateKeyError::Bucket(e)) => {
                let block = Block::new("denied", format!("{} is not served: {e}", self.app));
                let seen = known.furthest.filter(|seen| seen.used > Use::Unused);
                let sealed = matches!(known.stands, Stands::Sealed(_));
                match floor {
                    Some(Marked::Never) => {
                        // A line that was read said `sealed`, though this node
                        // could not check it: that stands until the next one.
                        if let Some(block) = known.of_the_line() {
                            return Verdict::RefuseIfItLasts(block.clone());
                        }
                        if seen.is_none() {
                            return Verdict::NeverSealed(denied_warning(&self.app, &e));
                        }
                    }
                    // Nothing more goes out in the clear from here.
                    Some(Marked::Sealed) if !sealed => {
                        return Verdict::Refuse(Block {
                            why: format!(
                                "{}. Its upgrade floor says that it is, or may be, encrypted there",
                                block.why
                            ),
                            ..block
                        });
                    }
                    _ => {}
                }
                let runs_plain = known.epoch == Some(epoch) && !sealed;
                if runs_plain {
                    // Once, though it is asked again every period.
                    if known.learned {
                        tracing::warn!(app = %crate::logging::named(&self.app), error = %e, "whether the app is encrypted in the bucket cannot be read; it was not at this node's last lease epoch, and is served as such until the next one");
                    }
                    return Verdict::Keep;
                }
                return Verdict::RefuseIfItLasts(block);
            }
            Err(e) => return Verdict::Refuse(self.broken(&e)),
        };
        // Checked or not: whoever lacks its key cannot tell a real one from
        // another, and neither goes back.
        if let Some(seen) = known.furthest.filter(|seen| line.is_behind(seen)) {
            return Verdict::Refuse(self.behind(Some(line), seen));
        }
        let sealed = line.used > Use::Unused;
        let key = match key {
            Ok(key) => key,
            // Nothing is sealed under an unused key: the app runs where no key
            // is configured. A line that a key shows to be false is another
            // matter.
            Err(e) if !sealed && e != StateKeyError::Forged => {
                return Verdict::Fine(Stands::Plain, None);
            }
            Err(e) => {
                let mut block = self.broken(&e);
                return match e {
                    StateKeyError::OtherSecretsKeys { number, under } => {
                        block.word = "no-key";
                        block.why = self.lacks(number, &under);
                        block.lacks = under;
                        Verdict::Refuse(block)
                    }
                    StateKeyError::Missing(_) | StateKeyError::Unwrapped(_) => {
                        block.word = "key-missing";
                        Verdict::RefuseIfItLasts(block)
                    }
                    _ => Verdict::Refuse(block),
                };
            }
        };
        if known
            .held
            .get(&line.number)
            .is_some_and(|held| held.id() != key.id())
        {
            return Verdict::Refuse(self.broken(&StateKeyError::Differ(line.number)));
        }
        let stands = if sealed {
            Stands::Sealed(line)
        } else {
            Stands::Plain
        };
        Verdict::Fine(stands, Some((line, key)))
    }

    /// Records a verdict. `there`: the object that refused the app is still
    /// there, and nothing names its number.
    /// With the verdict: what the floor said, if the read was denied.
    fn settle(
        &self,
        epoch: u64,
        began: Instant,
        whole: bool,
        (verdict, denied): (Verdict, Option<Marked>),
        there: bool,
    ) {
        let mut known = self.known();
        if known.denied.is_some() != denied.is_some() {
            crate::metrics::state_keys_denied(&self.labels, denied.is_some());
        }
        let warned = std::mem::replace(&mut known.denied, denied);
        let fresh = known.epoch != Some(epoch);
        let before = known.block.clone();
        known.learned = matches!(verdict, Verdict::Fine(..) | Verdict::Refuse(_));
        let there = there && before.as_ref().is_some_and(|block| block.met.is_some());
        match verdict {
            Verdict::Keep => {}
            Verdict::NeverSealed(warning) => {
                known.waiting = None;
                known.stands = Stands::Plain;
                if !there {
                    known.block = None;
                }
                if warned != Some(Marked::Never) {
                    tracing::warn!(app = %crate::logging::named(&self.app), "{}", crate::logging::text(&warning));
                }
            }
            Verdict::Fine(stands, checked) => {
                known.waiting = None;
                known.stands = stands;
                if let Some((line, key)) = checked {
                    known.furthest = Some(line);
                    known.held.insert(line.number, Arc::new(key));
                }
                if !there {
                    let unbuilt = matches!(stands, Stands::Sealed(_)) && !self.config.serves;
                    known.block = unbuilt.then(|| {
                        Block::new(
                            "version",
                            format!(
                                "{} is encrypted in the bucket, and this version ({}) reads such \
                                 history but does not write it: the app needs {} or later",
                                self.app,
                                crate::VERSION,
                                wasmkeep_cluster::upgrade::STATE_SEALING_RELEASE
                            ),
                        )
                    });
                }
            }
            Verdict::Refuse(block) => {
                known.waiting = None;
                known.block = Some(block);
            }
            Verdict::RefuseIfItLasts(block) => {
                let since = known.waiting.as_ref().map_or(began, |(since, _)| *since);
                if fresh || since.elapsed() >= self.config.stale_after {
                    known.block = Some(block.clone());
                }
                known.waiting = Some((since, block));
            }
        }
        known.epoch = Some(epoch);
        known.began = Some(began);
        known.whole = whole;
        self.blocked.store(known.block.is_some(), Ordering::Release);
        self.log_change(before.as_ref(), known.block.as_ref());
    }

    fn log_change(&self, before: Option<&Block>, now: Option<&Block>) {
        let app = crate::logging::named(&self.app);
        match (before, now) {
            (before, Some(now)) if before != Some(now) => {
                tracing::error!(app = %app, reason = %crate::logging::text(&now.why), "refusing the app's events and handing its actors over");
            }
            (Some(_), None) => tracing::info!(app = %app, "the app is served again"),
            _ => {}
        }
    }

    fn broken(&self, e: &StateKeyError) -> Block {
        Block::new(
            "keys-broken",
            format!(
                "{} is not served: {e}. Its data keys are under {}: `wasmkeep state status --app \
                 {}` says what is there",
                self.app, self.folder, self.app
            ),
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
    fn gone(&self) -> Block {
        Block::new(
            "keys-gone",
            format!(
                "{} is not served: its upgrade floor says that it is encrypted in the bucket, and \
                 {}current is not there. Bring back all of that folder that is missing, from a \
                 backup or from versions the bucket kept (a rule that expires objects there must \
                 go), or finish the copy if the bucket is being copied. This node looks again \
                 every few seconds, and goes on by itself",
                self.app, self.folder
            ),
        )
    }

    fn behind(&self, line: Option<Current>, seen: Current) -> Block {
        let line = line.map_or_else(
            || "is not there, or is `none`".into(),
            |l| format!("says `{}`", l.shown()),
        );
        let file = self.seen.get().map_or_else(String::new, |(file, _)| {
            format!(
                ". If it was written again on purpose, and is right, stop this node, remove {} \
                 and start it",
                file.display()
            )
        });
        Block::new(
            "went-back",
            format!(
                "{} is not served: its {}current {line}, and this node saw `{}` before. It only \
                 moves forward, so an older one was put back or it was deleted{file}",
                self.app,
                self.folder,
                seen.shown()
            ),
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
        let (number, id) = match sealed::peek(object) {
            Ok(Form::Sealed { number, id }) => (number, id),
            Err(e @ (SealedError::LaterForm(_) | SealedError::CutShort(_))) => {
                return Err(corrupt(path, e));
            }
            // An LTX file, or nothing that this opens, for the decoder to say.
            other => {
                let only = matches!(
                    self.known().stands,
                    Stands::Sealed(Current {
                        used: Use::SealedOnly,
                        ..
                    })
                );
                if only && other == Ok(Form::Plain) {
                    return Err(corrupt(path, SealedError::NotSealed));
                }
                if object.len() as u64 > limit {
                    let len = object.len() as u64;
                    return Err(corrupt(path, SealedError::TooLong { len, limit }));
                }
                return Ok(Opening::AsItIs);
            }
        };
        self.on.store(true, Ordering::Release);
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
            let waits = self.known().waiting.as_ref().map(|(_, b)| b.why.clone());
            let why = waits.unwrap_or_else(|| "denied".into());
            let why = format!("{why}; and {path} is sealed under data key {number}");
            return Err(NotOpened::Bucket(self.unread(why)));
        }
        let Some(line) = self.current() else {
            let why = format!(
                "{} is not served: {path} is encrypted (data key {number}, id {id}), and nothing \
                 says that the app is: {folder}current is absent, `none` or `unused`. Nothing of \
                 the app runs here meanwhile, or plain history would be written beside it. If the \
                 app was encrypted, its data keys are gone: bring all of {folder} back, from a \
                 backup or from versions the bucket kept, and look with `wasmkeep state status \
                 --app {app}`. If it never was, this one object is not the app's own (copied from \
                 another bucket or app?): keep a copy of it elsewhere, then put back the object it \
                 replaced, or delete it alone if it replaced none. This node looks again every few \
                 seconds, and goes on by itself",
                self.app,
                folder = self.folder,
                app = self.app,
            );
            return Err(self.met("keys-gone", path, number, why));
        };
        if number < line.oldest {
            return Err(corrupt(
                path,
                format!(
                    "sealed under data key {number}, and the app takes none below {}",
                    line.oldest
                ),
            ));
        }
        Ok(Opening::Sealed {
            name: name(),
            path: path.clone(),
            key: self.key(path, number, line).await?,
            limit,
            above: number > line.number,
        })
    }

    fn current(&self) -> Option<Current> {
        match self.known().stands {
            Stands::Sealed(line) => Some(line),
            Stands::Plain | Stands::Unread => None,
        }
    }

    /// The data key of the number that the object at `path` names.
    async fn key(
        &self,
        path: &StorePath,
        number: u64,
        line: Current,
    ) -> Result<Arc<DataKey>, NotOpened> {
        if let Some(key) = self.known().held.get(&number) {
            return Ok(Arc::clone(key));
        }
        let secrets = &self.config.secrets;
        let read = self.keys.read(secrets, number);
        let read = within(self.attempt, secrets.len() + 2, read).await;
        let refused = |why: String| Err(NotOpened::Refused(why));
        let key = match read {
            Ok(key) => Arc::new(key),
            Err(StateKeyError::Bucket(NoAnswer::Failed(why))) => {
                return Err(NotOpened::Bucket(format!("data key {number}: {why}")));
            }
            // This actor's alone: the app's current data key opens.
            Err(StateKeyError::OtherSecretsKeys { number, under }) => {
                return refused(format!("{path}: {}", self.lacks(number, &under)));
            }
            // Nothing was ever sealed under it: the number is altered.
            Err(e @ StateKeyError::Missing(_)) => {
                return Err(corrupt(path, format!("altered, or {e}")));
            }
            Err(e @ StateKeyError::Unwrapped(_)) if number > line.number => {
                return Err(corrupt(path, format!("altered, or {e}")));
            }
            Err(e) => {
                return refused(format!(
                    "{path} is sealed under data key {number}, which this node cannot read ({}): \
                     {e}",
                    self.folder
                ));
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
        let why = format!(
            "{} is not served: {path} is sealed under data key {number}, above the one that its \
             {}current names: an older one was put back. `wasmkeep state status --app {}` says \
             what is there",
            self.app, self.folder, self.app
        );
        self.met("went-back", path, number, why)
    }

    /// Refuses the app for the sealed object at `path`.
    fn met(&self, word: &'static str, path: &StorePath, number: u64, why: String) -> NotOpened {
        let mut known = self.known();
        let before = known.block.clone();
        // The first one found stays: each is as good a reason.
        let block = known.block.get_or_insert_with(|| Block {
            met: Some(Met {
                path: path.clone(),
                number,
            }),
            ..Block::new(word, why)
        });
        let why = block.why.clone();
        self.blocked.store(true, Ordering::Release);
        self.log_change(before.as_ref(), known.block.as_ref());
        NotOpened::Refused(why)
    }

    /// Reads, once, the furthest line this node saw before it was started.
    async fn read_seen(&self) -> Result<(), Block> {
        if self.known().seen_read {
            return Ok(());
        }
        let Some((file, app_folder)) = self.seen.get().cloned() else {
            return Ok(());
        };
        let (at, prefix) = (file.clone(), self.prefix.clone());
        let read = tokio::task::spawn_blocking(move || {
            let body = read_file(&at)?;
            body.map(|body| Ok((body, Place::now(&prefix, &app_folder)?)))
                .transpose()
        })
        .await;
        let read = read.map_err(std::io::Error::other).and_then(|read| read);
        let unreadable = |why: String| {
            Block::new(
                "seen-unreadable",
                format!(
                    "{} is not served: {}, where this node keeps how far it saw the app's \
                     encryption go, {why}. Repair it; or, if the app's {}current is right, stop \
                     this node, remove that file and start it",
                    self.app,
                    file.display(),
                    self.folder
                ),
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
        known.furthest = known.furthest.or(line);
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
        if self.known().furthest == Some(line) {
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
    std::fs::create_dir_all(folder)?;
    let temp = format!(".{}.{}.{n}.tmp", name.to_string_lossy(), std::process::id());
    let temp = folder.join(temp);
    let written = (|| {
        let mut file = std::fs::File::create_new(&temp)?;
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
    /// How this app's state is encrypted.
    pub(crate) fn sealing(&self) -> &Sealing {
        &self.sealing
    }

    /// [`Sealing::gate`] of lease epoch `epoch`.
    pub(super) async fn sealing_gate(&self, epoch: u64) -> Result<(), OwnershipError> {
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
    /// Of an app that is not sealed it reads one object when the marker moved,
    /// and nothing otherwise: whoever seals an app waits until every live node
    /// says that it opened its key, so a marker that was lost delays that
    /// command, and no node goes on in the clear unnoticed. Of a sealed one it
    /// reads the line and its key at each read of the app's keys as well, once
    /// a minute at the latest. A read that said nothing is made again every
    /// period; one that is denied, of an app that was never sealed, when the
    /// marker moved and once a minute.
    pub(crate) async fn follow_state_keys(
        self: Arc<Self>,
        reads: Arc<crate::apps::AppReads>,
        period: Duration,
    ) {
        let mut settled: Option<(u64, u64)> = None;
        loop {
            if self.sealing.on() && self.validity.valid() {
                let at = (reads.marker_moves(), reads.reads());
                let (sealed, unsettled) = {
                    let known = self.sealing.known();
                    let sealed = matches!(known.stands, Stands::Sealed(_));
                    let denied = known.denied.is_some()
                        && known.began.is_none_or(|at| at.elapsed() >= DENIED_AGAIN);
                    let unsettled = known.block.is_some() || known.waiting.is_some();
                    (sealed, unsettled || denied)
                };
                let due = unsettled
                    || settled.is_none_or(|(moves, _)| moves != at.0)
                    || (sealed
                        && (settled != Some(at)
                            || (reads.on_marker() && !reads.marker_read_within(period * 2))));
                if due {
                    let read = self.sealing.read(self.validity.epoch(), Need::Since);
                    let learned = read.await;
                    let never = self.sealing.known().denied == Some(Marked::Never);
                    if learned.is_ok_and(|learned| learned || never) {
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
mod tests;

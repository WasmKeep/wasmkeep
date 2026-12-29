//! `--finish` of `state seal` and of `state rotate-key`: the app takes no more what
//! nothing of it needs any more, objects in the clear or under an older data key ([ADR
//! 0051], section 7).
//!
//! The order is what makes it safe:
//!
//! 1. every live node may stay beside the change, and the line is read;
//! 2. nothing older can come from any node any more ([`Quiet`]);
//! 3. no restore request of the app is pending, whose staged database may be in the
//!    clear, and the whole app is not being restored or deleted;
//! 4. the first bytes of every object of the history are read: the line to write must
//!    refuse none. This takes from seconds to hours;
//! 5. so 1 and 3 are asked again, whether a node began since, or took back what it said,
//!    and whether the whole app was restored since, from begin to end: what that brought may
//!    lie behind where the reading was. Then all begins again at 2;
//! 6. the lock of a restore of the whole app ([`EndLock`]), since the fence of a restore
//!    is another object than the line, and no condition covers both. Under it, once more
//!    whether one was cut off, or ended since. Then the line, on the condition that it is
//!    still the one of 1, and the lock is let go: at once if the bucket answered, and else
//!    by itself, once the write can land no more. If another end holds it, 5 is asked again
//!    before each try.
//!
//! It deletes nothing, and no data key. What a witness holds under an older key is sealed
//! again by whoever brings it home, and holds nothing up.
//!
//! [ADR 0051]: ../../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use tokio::time::Instant;
use wasmkeep_cluster::app_changed;
use wasmkeep_cluster::generation_floor;
use wasmkeep_cluster::lease::Bucket as _;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::object_store::{AppLeases, ObjectStoreBucket, written_key};
use wasmkeep_cluster::replication::Listing;
use wasmkeep_cluster::restored_to::{self, RestoredTo};
use wasmkeep_cluster::sealed_state::{Pass, Quiet};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_cluster::was_restored::{self, WasRestored};

use super::estimate::span;
use super::{OperateError, Operator, Wait};
use crate::actor::resealing::{Unowned, is_history, only_collects, unowned};
use crate::apps::AppRef;
use crate::apps::restore_lock::{self, EndLock, NoLock, Watch};
use crate::cluster::sealing::Goal;
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, History, Use, bucket, form_of};

/// How often a waiting command looks at the node leases. Each time it writes the app's
/// change marker, whose time is the bucket's "now".
pub(super) const LOOK_EVERY: Duration = Duration::from_secs(5);
/// How often it reads everything again because a node began meanwhile.
pub(super) const TIMES: usize = 3;
/// Actors looked at more closely, of those that are in the way.
const LOOKED_AT: usize = 1_000;
/// Those looked at at once.
const AT_ONCE: usize = 16;
/// Actors or objects named for each reason.
const NAMED: usize = 3;
/// How often a long reading says how far it is.
pub(super) const SAY_EVERY: Duration = Duration::from_secs(10);
/// How long a node keeps old history unless it is told otherwise.
const WINDOW: Duration = Duration::from_secs(3_600);

/// What a `--finish` ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finish {
    /// Of `state seal`: objects in the clear are taken no more.
    Conversion,
    /// Of `state rotate-key`: nor are those under a data key before the one in use.
    Rotation,
}

impl Finish {
    /// How the app stands after it.
    const fn of(self, line: Current) -> Current {
        match self {
            Self::Conversion => Current {
                used: Use::SealedOnly,
                ..line
            },
            Self::Rotation => Current {
                oldest: line.number,
                ..line
            },
        }
    }
}

/// What [`Operator::finish`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finished {
    /// The line now.
    pub current: Current,
    /// It said so before: nothing was looked at.
    pub already: bool,
    /// The history as it was read, all of which the app takes.
    pub history: History,
    /// Nodes that had ended without a word: counted by the time that passed. A machine
    /// whose clock stood still may have sent one more object since.
    pub silent: Vec<String>,
}

/// Why something is in the way, with what to do.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    /// The nodes have not written it again yet.
    NotYet,
    /// They have: its old objects go later.
    Window,
    /// It is held by this node, which takes no part.
    PassOff(String),
    /// Acknowledged writes of it are with this node, which is gone.
    Witness(String),
    /// Of an actor that was removed: what landed late.
    LandedLate,
    /// Of such a one, or of one that a `wasmkeep` before 0.20 restored: a history that
    /// opens. Only an operator knows which.
    Removed,
    /// A staged database.
    Staged,
    /// Nothing that a reader opens.
    Unreadable,
}

/// What is in the way of a `--finish`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Left {
    /// The objects that the app would take no more.
    objects: u64,
    /// Why, how many (actors, or objects of the last two kinds), and some of them.
    kinds: BTreeMap<Kind, (u64, Vec<String>)>,
    /// Objects of actors that were not looked at more closely.
    more: u64,
    /// The longest that is left of a retention window.
    until: Duration,
    /// Live nodes of the app, and how many of them take no part.
    nodes: (usize, usize),
}

impl Left {
    fn count(&mut self, kind: Kind, name: String) {
        let (count, named) = self.kinds.entry(kind).or_default();
        *count += 1;
        if named.len() < NAMED {
            named.push(name);
        }
    }
}

impl fmt::Display for Left {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} object(s) of the history are still in the clear, or under an older data key, and \
             could never be read again:",
            self.objects
        )?;
        for (kind, (count, named)) in &self.kinds {
            let mut names = named.join(", ");
            if *count > named.len() as u64 {
                names.push_str(", ...");
            }
            f.write_str("\n  - ")?;
            match kind {
                Kind::NotYet => write!(
                    f,
                    "{count} actor(s) that the nodes have not written again yet, or cannot \
                     ({names}). They do it by themselves; the metric wasmkeep_reseal_actors says \
                     how far they are. For one that stays, the log of a node says why (`could not \
                     be sealed again`): its history is damaged (`wasmkeep cluster verify --deep`), \
                     and a backup has it"
                ),
                Kind::Window => write!(
                    f,
                    "{count} actor(s) that are written again ({names}), whose old objects go after \
                     the nodes' --history-retention-secs: run this again in about {}",
                    span(whole_minutes(self.until))
                ),
                Kind::PassOff(node) => write!(
                    f,
                    "{count} actor(s) held by node {node} ({names}), which takes no part \
                     (`resealing = false`, or --no-resealing): let it, or stop it"
                ),
                Kind::Witness(node) => write!(
                    f,
                    "{count} actor(s) with acknowledged writes on node {node} ({names}), which is \
                     not live: bring it back, or give those writes up with `wasmkeep actor \
                     accept-loss`"
                ),
                Kind::Removed => write!(
                    f,
                    "{count} actor(s) without an ownership record, whose history opens ({names}): \
                     a wasmkeep before 0.20 restored the whole app and they have not run since, or \
                     they were removed. To have one back, send it a request; if the app was \
                     restored, `wasmkeep state was-restored` has all of them back. Only one that \
                     was removed: move its folder away"
                ),
                Kind::LandedLate => write!(
                    f,
                    "{count} actor(s) that were removed, of which an object landed late \
                     ({names}): the nodes delete it once it is a day old"
                ),
                Kind::Staged => write!(
                    f,
                    "{count} staged database(s) of an `actor restore` that has ended or never \
                     began ({names}): a node deletes it within the hour"
                ),
                Kind::Unreadable => write!(
                    f,
                    "{count} object(s) that are neither plain nor encrypted in a form that this \
                     version reads: {names}. Move each away, and keep it"
                ),
            }?;
        }
        if self.more > 0 {
            write!(
                f,
                "\n  - {} object(s) of other actors, not looked at more closely",
                self.more
            )?;
        }
        match self.nodes {
            (0, _) => f.write_str(
                "\nNo node of the app is live, and it is the nodes that seal old history again: \
                 start one",
            )?,
            (all, off) if all == off => f.write_str(
                "\nEvery live node of the app is told to take no part in it (--no-resealing)",
            )?,
            _ => {}
        }
        f.write_str("\nNothing written")
    }
}

/// What one reading of the whole history found.
#[derive(Default)]
struct Read {
    history: History,
    left: Left,
    /// The folders, `<class>/<name>`, of actors that are in the way.
    actors: BTreeSet<String>,
}

/// By what a command knows that no restore of the whole app was at work since it looked, nor a
/// delete: one that ended leaves the first, and one that is given up while it prepares changes the
/// last and puts it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stood {
    ended: Option<RestoredTo>,
    /// The two that the epoch of the app's files comes from.
    recreated: Option<Bytes>,
    restored: Option<Bytes>,
}

impl Stood {
    /// The epoch that the app's files are under.
    pub(super) fn epoch(&self) -> String {
        crate::blobs::epoch(self.recreated.as_deref(), self.restored.as_deref())
    }
}

/// Why all is read once more, said and named.
pub(super) fn restored_meanwhile(wait: Wait<'_>) -> BTreeSet<String> {
    (wait.say)("A restore of the whole app was at work meanwhile: once more");
    BTreeSet::from(["a restore of the whole app".to_owned()])
}

impl Operator {
    /// Ends the conversion of the app, or the rotation of its data key: moves the line on
    /// so that nothing is taken any more that nothing needs any more. It waits for the
    /// nodes for as long as `wait` says; the reading after that takes what it takes. Safe
    /// to run again at any time, and beside another.
    ///
    /// # Errors
    /// Nothing is changed by any. [`OperateError::Left`] says what is in the way.
    pub async fn finish(
        &self,
        what: Finish,
        secrets: &[SecretsKey],
        wait: Wait<'_>,
    ) -> Result<Finished, OperateError> {
        self.check_built()?;
        let line = self.line(secrets).await?;
        self.check_nodes(secrets, Some(line)).await?;
        let to = what.of(line);
        if to == line {
            return Ok(Finished {
                current: line,
                already: true,
                history: History::default(),
                silent: Vec::new(),
            });
        }
        let mut began = BTreeSet::new();
        'again: for _ in 0..TIMES {
            let quiet = self
                .wait_quiet(Quiet::new(line.number, &self.lease), wait)
                .await?;
            self.check_no_ask(to).await?;
            // Before the look for one that is under way.
            let stood = self.stands().await?;
            self.check_no_restore().await?;
            let mut read = self.read_all(to, wait).await?;
            if read.left.objects > 0 {
                self.look_closer(to, &mut read).await?;
                // The pass goes over everything again now, instead of a day after its last
                // clean round. A hint: without it, it does later.
                let _ = self.ask_to_look_again().await;
                return Err(OperateError::Left(Box::new(read.left)));
            }
            let mut watch = None;
            let lock = loop {
                // That took from seconds to hours, and a wait for the lock up to a minute.
                // Whether the line is still the one that was read, its own write asks.
                self.check_nodes(secrets, Some(line)).await?;
                let leases = self.leases().await?;
                began = quiet.unsaid_since(leases.seen());
                began.extend(leases.unread);
                if !began.is_empty() {
                    (wait.say)(&format!(
                        "{} began meanwhile, or took back what it said: once more",
                        named(&began)
                    ));
                    continue 'again;
                }
                self.check_no_restore().await?;
                if self.stands().await? != stood {
                    began = restored_meanwhile(wait);
                    continue 'again;
                }
                self.check_no_ask(to).await?;
                if let Some(lock) = self.end_lock(&mut watch, wait).await? {
                    break lock;
                }
            };
            let advance = self.write_under(lock, secrets, (line, to), &stood);
            if !advance.await? {
                began = restored_meanwhile(wait);
                continue;
            }
            self.sweep_asks(to).await;
            return Ok(Finished {
                current: to,
                already: false,
                history: read.history,
                silent: quiet.silent().into_iter().map(str::to_owned).collect(),
            });
        }
        Err(OperateError::NodesKeepComing(began.into_iter().collect()))
    }

    /// The line of an app that is sealed, checked.
    pub(super) async fn line(&self, secrets: &[SecretsKey]) -> Result<Current, OperateError> {
        let read = self.keys.read_current(secrets).await?;
        let line = read.map(|(line, _)| line);
        line.filter(|line| line.used > Use::Unused)
            .ok_or(OperateError::NotSealed)
    }

    fn bucket(&self) -> ObjectStoreBucket {
        ObjectStoreBucket::new(Arc::clone(&self.store), self.prefix.clone())
    }

    /// With the prefix, as this operator's store has the keys.
    pub(super) fn full_root(&self) -> StateRoot {
        StateRoot::new(&self.prefix, &self.tenant, &self.app)
    }

    fn root(&self) -> StateRoot {
        StateRoot::new("", &self.tenant, &self.app)
    }

    /// What a restore of the whole app changes, or a delete.
    pub(super) async fn stands(&self) -> Result<Stood, OperateError> {
        let marker = async |name: &str| {
            let at = format!("apps/{}/{}/{name}", self.tenant, self.app);
            let at = StorePath::from(self.full_root().whole(&at));
            let failed = |e| OperateError::from(bucket("read", at.as_ref())(e));
            match self.store.get(&at).await {
                Ok(got) => got.bytes().await.map(Some).map_err(failed),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(failed(e)),
            }
        };
        let (ended, recreated, restored) =
            tokio::try_join!(self.restored(), marker("recreated"), marker("restored"))?;
        Ok(Stood {
            ended,
            recreated,
            restored,
        })
    }

    /// The last restore of the whole app.
    pub(super) async fn restored(&self) -> Result<Option<RestoredTo>, OperateError> {
        let key = restored_to::key(&self.root());
        let read = restored_to::read(&self.bucket(), &key).await;
        read.map_err(|e| OperateError::App(e.to_string()))
    }

    /// Tries once to take the lock of a restore of the whole app. `None`: another end holds it, and
    /// a while has passed. All that has to hold under it is to be asked again then.
    pub(super) async fn end_lock(
        &self,
        watch: &mut Option<Watch>,
        wait: Wait<'_>,
    ) -> Result<Option<EndLock>, OperateError> {
        let first = watch.is_none();
        let watch = watch.get_or_insert_with(Watch::default);
        let taken = EndLock::take(&self.app_ref(), watch).await;
        let lock = taken.map_err(|e| match e {
            NoLock::Held(path) => OperateError::Restoring(path),
            NoLock::Bucket(e) => e.into(),
        })?;
        if lock.is_none() {
            if first {
                (wait.say)(
                    "Another command that ends a step of the app's encryption is at work, or was \
                     cut off: waiting for a minute at most",
                );
            }
            tokio::time::sleep(restore_lock::LOOK_EVERY).await;
        }
        Ok(lock)
    }

    /// Writes the line `to` in place of `from` under `lock`. `false`: a restore of the whole app
    /// was at work since the app `stood` so, and nothing is written.
    ///
    /// Only what a restore changes is asked under the lock, which holds for seconds: a few
    /// requests, however many nodes and data keys the app has. The rest is asked right before.
    pub(super) async fn write_under(
        &self,
        lock: EndLock,
        secrets: &[SecretsKey],
        (from, to): (Current, Current),
        stood: &Stood,
    ) -> Result<bool, OperateError> {
        let look = async {
            // Refused while a restore that was cut off has its fence there. One that is given up
            // puts its marker back before it takes the fence away: so in this order.
            self.app_ref().check_not_deleted().await?;
            if self.stands().await? != *stood {
                return Ok(None);
            }
            Ok(Some(self.keys.next_line(secrets, from, to).await?))
        };
        let slow = || OperateError::App("the bucket answers too slowly. Nothing written".into());
        let looked = lock.within(look).await.ok_or_else(slow);
        let next = match looked.flatten() {
            Ok(Some(next)) => next,
            // Nothing was sent: whoever waits for the lock need not wait for it to be over.
            refused => {
                lock.release().await;
                return refused.map(|_| false);
            }
        };
        // Not let go after an error: the write may land all the same.
        let written = lock.within(self.keys.write_next(next)).await;
        written.ok_or(OperateError::NoAnswerInTime)??;
        lock.release().await;
        Ok(true)
    }

    fn app_ref(&self) -> AppRef {
        let store = Arc::clone(&self.store);
        AppRef::new(store, &self.prefix, &self.tenant, &self.app)
    }

    /// What an operator said of an earlier one.
    async fn said_restored(&self) -> Result<Option<WasRestored>, OperateError> {
        let key = was_restored::key(&self.root());
        let read = self.bucket().get(&key).await;
        let Some((body, _)) = read.map_err(|e| OperateError::App(e.to_string()))? else {
            return Ok(None);
        };
        let said = was_restored::decode(&body);
        let unknown = || OperateError::App(format!("{key} is not one that this version reads"));
        said.map(Some).ok_or_else(unknown)
    }

    pub(super) async fn generation_floor(&self) -> Result<u64, OperateError> {
        let key = generation_floor::key(&self.root());
        let floor = generation_floor::read(&self.bucket(), &key).await;
        let (floor, _) = floor.map_err(|e| OperateError::App(e.to_string()))?;
        Ok(floor.generation)
    }

    /// "Now" by the bucket's clock, or a moment before: the time of the app's change marker,
    /// written for it. And a node that has not read the line yet does now.
    pub(super) async fn bucket_now(&self) -> Result<u64, OperateError> {
        self.keys.announce().await?;
        let marker = app_changed::key("", &self.tenant, &self.app);
        let at = self.bucket().modified_ms(&marker).await;
        let gone = || OperateError::App("the app's change marker is gone".into());
        at.map_err(|e| OperateError::App(e.to_string()))?
            .ok_or_else(gone)
    }

    pub(super) async fn leases(&self) -> Result<AppLeases, OperateError> {
        let app = format!("{}/{}", self.tenant, self.app);
        let read = self.bucket().app_leases(&app).await;
        read.map_err(|e| OperateError::App(e.to_string()))
    }

    /// Waits until nothing older than what `quiet` is for can come from any node.
    pub(super) async fn wait_quiet(
        &self,
        quiet: Quiet,
        wait: Wait<'_>,
    ) -> Result<Quiet, OperateError> {
        let mut quiet = quiet.with_late_ms(self.late_ms);
        let started = Instant::now();
        let mut said = None;
        loop {
            let look = async {
                // From before the listing.
                let began = self.bucket_now().await?;
                Ok::<_, OperateError>((began, self.leases().await?))
            };
            let looked = look.await.map(|(began_ms, leases)| {
                let left = quiet.look(began_ms, leases.seen());
                let mut left: Vec<(String, Option<u64>)> = left
                    .into_iter()
                    .map(|one| (one.node, one.until_ms.map(|at| at.saturating_sub(began_ms))))
                    .collect();
                // It may be a node of the app.
                left.extend(leases.unread.into_iter().map(|key| (key, None)));
                left
            });
            if looked.as_ref().is_ok_and(Vec::is_empty) {
                return Ok(quiet);
            }
            if started.elapsed() >= wait.most {
                let left = looked?.into_iter().map(|(node, ms)| match ms {
                    Some(ms) => format!("{node} (for {} more)", span(whole_seconds(ms))),
                    None => format!("{node} (it does not say that it is done with them)"),
                });
                return Err(OperateError::NodesMaySend(left.collect()));
            }
            if let Ok(left) = &looked {
                let nodes: BTreeSet<String> = left.iter().map(|(node, _)| node.clone()).collect();
                let until = left
                    .iter()
                    .map(|(_, ms)| *ms)
                    .max_by_key(|ms| ms.unwrap_or(0));
                if said.as_ref() != Some(&nodes) {
                    let about = match until.flatten() {
                        Some(ms) => format!(", about {}", span(whole_seconds(ms))),
                        None => String::new(),
                    };
                    (wait.say)(&format!(
                        "Waiting until nothing older can come from {}{about}",
                        named(&nodes)
                    ));
                    said = Some(nodes);
                }
            }
            tokio::time::sleep(self.look_every).await;
        }
    }

    /// No request of an `actor restore` is pending, and the whole app is neither being
    /// restored nor deleted.
    pub(super) async fn check_no_restore(&self) -> Result<(), OperateError> {
        self.check_app().await?;
        self.check_none_pending().await
    }

    /// No request of an `actor restore` is pending.
    pub(super) async fn check_none_pending(&self) -> Result<(), OperateError> {
        let (bucket, root) = (self.bucket(), self.root());
        let pending = wasmkeep_cluster::control::app_pending_restores(&bucket, &root).await;
        let pending = pending.map_err(|e| OperateError::App(e.to_string()))?;
        if pending.is_empty() {
            return Ok(());
        }
        let name = |(class, name): (String, String)| format!("{class}/{name}");
        Err(OperateError::RestoresPending(
            pending.into_iter().map(name).collect(),
        ))
    }

    /// Nothing that a command asked of the app's maps, nor an answer, is there that has keys
    /// of rows in it and that the line `to` refuses ([`crate::asks`]). What is too old for
    /// anybody goes: a node deletes it too, but only when it looks.
    async fn check_no_ask(&self, to: Current) -> Result<(), OperateError> {
        let (refused, old) = self.asks(to).await?;
        for at in old {
            self.deletes_ask(&at).await?;
        }
        if refused.is_empty() {
            return Ok(());
        }
        let refused = refused.iter().map(ToString::to_string).collect();
        Err(OperateError::Asked(refused))
    }

    async fn asks(&self, to: Current) -> Result<(Vec<StorePath>, Vec<StorePath>), OperateError> {
        let now = self.bucket_now().await?;
        let found =
            crate::asks::refused_by(self.store.as_ref(), &self.full_root(), |u| to.takes(u), now)
                .await;
        found.map_err(|e| bucket("read", "control/asks/")(e).into())
    }

    async fn deletes_ask(&self, at: &StorePath) -> Result<(), OperateError> {
        let gone = self.store.delete(at).await;
        gone.map_err(|e| bucket("delete", at.as_ref())(e).into())
    }

    /// Takes away what came between the last look and the line that refuses it. No node acts
    /// on it any more. The change is made: whatever goes wrong here, `state status` names it.
    async fn sweep_asks(&self, to: Current) {
        let Ok((refused, _)) = self.asks(to).await else {
            return;
        };
        for at in refused {
            let _ = self.deletes_ask(&at).await;
        }
    }

    /// Reads the first bytes of the whole history, and finds what the line `to` refuses.
    async fn read_all(&self, to: Current, wait: Wait<'_>) -> Result<Read, OperateError> {
        (wait.say)("Looking at every object of the app's history");
        let goal = Goal::of(to);
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let actors = format!("{}/", StorePath::from(root.bucket_base(Family::History)));
        let mut read = Read::default();
        let mut said = Instant::now();
        let each = self.keys.each(None, |meta, form| {
            let key = meta.location.as_ref();
            if let Some(form) = &form
                && goal.refuses(form.as_ref().map_err(String::as_str))
            {
                read.left.objects += 1;
                // As its key was written: what is read of it is asked for by that.
                let actor = written_key(&actors, &meta.location);
                let actor = actor.as_deref().and_then(|key| key.rsplitn(3, '/').nth(2));
                match (form, actor) {
                    (Err(why), _) => {
                        let name = format!("{key} ({why})");
                        read.left.count(Kind::Unreadable, name);
                    }
                    (_, None) => read.left.count(Kind::Staged, key.to_owned()),
                    (_, Some(actor)) if read.actors.contains(actor) => {}
                    _ if read.actors.len() >= LOOKED_AT => read.left.more += 1,
                    (_, Some(actor)) => {
                        read.actors.insert(actor.to_owned());
                    }
                }
            }
            read.history.add(key, form);
            if said.elapsed() >= self.say_every {
                said = Instant::now();
                let (seen, left) = (read.history.total(), read.left.objects);
                (wait.say)(&format!("  {seen} so far, {left} of them in the way"));
            }
        });
        each.await?;
        Ok(read)
    }

    /// Finds why each actor of `read` is in the way.
    async fn look_closer(&self, to: Current, read: &mut Read) -> Result<(), OperateError> {
        let readers = self.check_app().await?;
        let said = |node: &wasmkeep_cluster::membership::NodeInfo| {
            let said = node.sealed_state.as_ref();
            (
                said.is_some_and(|said| said.pass == Some(Pass::Off)),
                said.and_then(|s| s.window),
            )
        };
        let live: BTreeMap<String, bool> = readers
            .live()
            .map(|node| (node.id.clone(), said(node).0))
            .collect();
        let off = live.values().filter(|off| **off).count();
        read.left.nodes = (live.len(), off);
        let window = readers.live().filter_map(|node| said(node).1).max();
        let window = window.map_or(WINDOW, Duration::from_secs);
        let floor = self.generation_floor().await?;
        let restored = self.restored().await?.map(|to| to.generation);
        let brought = (floor, restored, self.said_restored().await?);

        let goal = Goal::of(to);
        let live = &live;
        let looks: Vec<_> = std::mem::take(&mut read.actors)
            .into_iter()
            .map(|actor| async move {
                let kind = self.kind_of(goal, &actor, live, brought).await?;
                Ok::<_, OperateError>((actor, kind))
            })
            .collect();
        let mut looks = futures_util::stream::iter(looks).buffered(AT_ONCE);
        let now = crate::alarm::now_ms();
        while let Some((actor, (kind, newest_ms))) = looks.try_next().await? {
            if let Some(newest_ms) = newest_ms {
                let since = Duration::from_millis(now.saturating_sub(newest_ms));
                let until = window.saturating_sub(since);
                read.left.until = read.left.until.max(until);
            }
            read.left.count(kind, shown(&actor));
        }
        Ok(())
    }

    /// Why the actor whose folder is `actor` is in the way, and since when the last of it
    /// is there, if it only waits for the window. `live`: the live nodes, and whether each
    /// takes no part.
    async fn kind_of(
        &self,
        goal: Goal,
        actor: &str,
        live: &BTreeMap<String, bool>,
        (floor, restored, said): (u64, Option<u64>, Option<WasRestored>),
    ) -> Result<(Kind, Option<u64>), OperateError> {
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        let record = self.root().key(Family::Owners, actor);
        let record = self.bucket().get(&record).await;
        let record = record.map_err(|e| OperateError::App(e.to_string()))?;
        let decoded = record
            .as_ref()
            .and_then(|(body, _)| OwnerRecord::decode(body));
        let recorded = decoded.as_ref().and_then(|record| record.recorded.as_ref());
        if let Some(tail) = recorded.and_then(|recorded| recorded.tail.as_ref()) {
            let node = tail.node.to_string();
            if !live.contains_key(&node) {
                return Ok((Kind::Witness(node), None));
            }
        }
        let holder = decoded.and_then(|record| record.holder);
        if let Some((node, _)) = holder
            && live.get(&node) == Some(&true)
        {
            return Ok((Kind::PassOff(node), None));
        }
        let folder = StorePath::from(root.bucket_key(Family::History, actor));
        let failed = |doing| bucket(doing, folder.as_ref());
        let mut listed = self.store.list(Some(&folder));
        let mut objects = Vec::new();
        while let Some(meta) = listed.try_next().await.map_err(failed("list"))? {
            let key = meta.location.as_ref().strip_prefix(folder.as_ref());
            let Some(key) = key.and_then(|key| key.strip_prefix('/')) else {
                continue;
            };
            if !is_history(key) {
                continue;
            }
            let form = form_of(self.store.as_ref(), &meta.location, meta.size).await;
            let Some(form) = form.map_err(failed("read"))? else {
                continue;
            };
            let old = goal.refuses(form.as_ref().map_err(String::as_str));
            let modified = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
            objects.push((key.to_owned(), modified, old));
        }
        let names = Listing::from_keys(objects.iter().map(|(key, ..)| key.as_str()));
        if record.is_none() {
            match unowned(&names, floor, restored) {
                Unowned::Removed => {
                    let newest_ms = objects.iter().map(|(_, at, _)| *at).max();
                    let newest_ms = newest_ms.unwrap_or(u64::MAX);
                    let highest = names.highest_generation();
                    if !said.is_some_and(|said| said.speaks_of(highest, newest_ms)) {
                        return Ok((Kind::Removed, None));
                    }
                }
                Unowned::LandedLate => return Ok((Kind::LandedLate, None)),
                Unowned::Takes | Unowned::Nothing => {}
            }
        }
        let newest_ms = only_collects(&objects);
        let kind = newest_ms.map_or(Kind::NotYet, |_| Kind::Window);
        Ok((kind, newest_ms))
    }

    pub(super) async fn ask_to_look_again(&self) -> Result<(), object_store::Error> {
        let store = self.store.as_ref();
        crate::apps::ask_to_look_again(store, &self.prefix, &self.tenant, &self.app).await
    }
}

/// An actor's folder as a person knows the actor: `<class>/<name>`.
pub(super) fn shown(folder: &str) -> String {
    let name = folder.split_once('/').and_then(|(class, name)| {
        let name = wasmkeep_storage::decode_segment(name)?;
        Some(format!("{class}/{name}"))
    });
    name.unwrap_or_else(|| folder.to_owned())
}

/// At least one: what is due goes when a node comes to it.
fn whole_minutes(time: Duration) -> Duration {
    Duration::from_secs(time.as_secs().div_ceil(60).max(1) * 60)
}

fn whole_seconds(ms: u64) -> Duration {
    Duration::from_secs(ms.div_ceil(1_000))
}

fn named(nodes: &BTreeSet<String>) -> String {
    let nodes: Vec<&str> = nodes.iter().map(String::as_str).collect();
    nodes.join(", ")
}

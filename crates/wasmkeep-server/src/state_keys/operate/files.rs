//! Encrypting the files of an app that is there already ([ADR 0063], section 8), in three steps.
//! Each is one write of the line, on the condition that it still is the one that was read, and
//! each is asked for by a command of its own:
//!
//! 1. [`Operator::links`]: links lead to nodes, and nodes look at how a file begins. The one step
//!    that [can be taken back](Operator::give_links_up);
//! 2. [`Operator::seal_files`]: what is written is encrypted, for good. The nodes write back what
//!    was there before;
//! 3. [`Operator::finish_files`]: a file in the clear is taken no more.
//!
//! **Between two steps** there is an hour in which every process of the app went by the first of
//! them ([`FILES_QUIET_MS`]). It begins once [`Quiet`] says that none goes by the step before any
//! more. The command that saw it writes that moment into the line ([`Turn::since`]), so that
//! nobody has to wait there for an hour. A node that begins later reads the line before anything
//! else, so what was found stays true for as long as the step does.
//!
//! [ADR 0063]: ../../../../../docs/adr/0063-files-encrypted-in-the-bucket.md

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroUsize;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as StorePath;
use wasmkeep_cluster::sealed_state::{Follows, Quiet};
use wasmkeep_cluster::upgrade::{self, OLD_FILES_SEALING_RELEASE};

use super::estimate::span;
use super::finish::{TIMES, restored_meanwhile};
use super::{OperateError, Operator, Wait};
use crate::file_inventory::{self, Entry};
use crate::sealed::file::FileForm;
use crate::secrets::SecretsKey;
use crate::state_keys::{Current, FilesUse, Turn, bucket};

/// What an app's floor and its nodes are asked for.
const ROWS: [&str; 2] = [
    "wasmkeep-sealed 2",
    "files of state-keys/current, for an app that has some",
];
/// Beginnings read at once.
const AT_ONCE: NonZeroUsize = NonZeroUsize::new(16).unwrap();
/// Files named for each reason.
const NAMED: usize = 10;

/// What a step did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilesStep {
    /// The line now.
    pub current: Current,
    /// It said so before.
    pub already: bool,
    /// Nodes of which one may still go by the step before, each with why: run the command again,
    /// or the next step does not come.
    pub waiting: Vec<String>,
    /// How long the next step has to wait, once none does.
    pub next_in: Duration,
    /// Of the last step: the objects in the folder of the app's files that are none of them now,
    /// as those from before a restore. Nothing looks at how they begin.
    pub elsewhere: u64,
}

/// The line of the step after `line`; `now`: [`Current::next_of_files`].
fn next(line: Current, now: u64) -> Result<Current, OperateError> {
    let next = line.next_of_files(now);
    next.ok_or_else(|| OperateError::App("no step of its files comes after this one".into()))
}

/// Files that are in the way of a step.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FilesLeft {
    /// In the clear.
    plain: (u64, Vec<String>),
    /// In the clear, and too large to be encrypted.
    too_large: (u64, Vec<String>),
    /// In the clear, and beginning as an encrypted one does; or not in a form that this version
    /// reads.
    marked: (u64, Vec<String>),
}

impl FilesLeft {
    fn is_empty(&self) -> bool {
        self.plain.0 + self.too_large.0 + self.marked.0 == 0
    }
}

fn count((count, named): &mut (u64, Vec<String>), key: String) {
    *count += 1;
    if named.len() < NAMED {
        named.push(key);
    }
}

impl fmt::Display for FilesLeft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for ((count, named), what) in [
            (
                &self.plain,
                "in the clear. The nodes write each back by themselves, a while after the step \
                 before; for one that stays, the log of a node says why",
            ),
            (
                &self.too_large,
                "in the clear, and too large to be encrypted: have the app write it in pieces, or \
                 delete it",
            ),
            (
                &self.marked,
                "beginning as an encrypted one does, and none that opens: have the app write it \
                 again, or delete it",
            ),
        ] {
            if *count > 0 {
                let more = if *count > named.len() as u64 {
                    ", ..."
                } else {
                    ""
                };
                write!(f, "\n  - {count} {what}: {}{more}", named.join(", "))?;
            }
        }
        f.write_str("\nNothing written")
    }
}

impl Operator {
    /// What every step asks first: this build, the app and its nodes, and the line.
    async fn files_line(&self, secrets: &[SecretsKey]) -> Result<Current, OperateError> {
        self.check_built()?;
        if !self.files_built {
            return Err(OperateError::FilesNotBuilt);
        }
        let line = self.line(secrets).await?;
        let readers = self.check_nodes(secrets, Some(line)).await?;
        for row in ROWS.into_iter().filter(|_| self.gated) {
            let row = upgrade::format(row)
                .ok_or_else(|| OperateError::App(format!("no gate for {row}")))?;
            readers.gate(row)?;
        }
        Ok(line)
    }

    /// Notes in the line that no process goes by the step before any more, once that is so.
    async fn note_since(
        &self,
        secrets: &[SecretsKey],
        line: Current,
        already: bool,
        wait: Wait<'_>,
    ) -> Result<FilesStep, OperateError> {
        let (mut current, mut waiting) = (line, Vec::new());
        if line.turn.since.is_none() {
            let follows = match line.files {
                Some(_) => Follows::Files,
                None => Follows::Links,
            };
            let quiet = Quiet::of(follows, &self.lease);
            match self.wait_quiet(quiet, wait).await {
                Ok(_) => {
                    let since = Some(self.bucket_now().await?);
                    let turn = Turn { since, ..line.turn };
                    current = Current { turn, ..line };
                    self.keys.advance(secrets, line, current).await?;
                }
                Err(OperateError::NodesMaySend(nodes)) => waiting = nodes,
                Err(e) => return Err(e),
            }
        }
        let next_in = self.next_in(current).await?;
        Ok(FilesStep {
            current,
            already,
            waiting,
            next_in,
            elsewhere: 0,
        })
    }

    /// How long the step after `line` has to wait. All of it while nobody noted since when. A
    /// link that a node signed ends by that node's clock, which may be ahead: so much longer.
    async fn next_in(&self, line: Current) -> Result<Duration, OperateError> {
        let now = match line.turn.since {
            Some(_) => self.bucket_now().await?,
            None => 0,
        };
        let quiet = u64::try_from(self.files_quiet.as_millis()).unwrap_or(u64::MAX);
        let left = line.files_wait_ms(now, quiet, self.lease.max_skew_ms());
        Ok(Duration::from_millis(left))
    }

    /// The line once the hour is over, as far as `wait` lets it be waited for.
    async fn after_the_hour(
        &self,
        secrets: &[SecretsKey],
        line: Current,
        wait: Wait<'_>,
    ) -> Result<Current, OperateError> {
        let step = self.note_since(secrets, line, true, wait).await?;
        if !step.waiting.is_empty() {
            return Err(OperateError::NodesMaySend(step.waiting));
        }
        if step.next_in > wait.most {
            return Err(OperateError::FilesTooEarly(step.next_in));
        }
        if !step.next_in.is_zero() {
            (wait.say)(&format!(
                "Waiting for {} more, until the hour after the step before is over",
                span(step.next_in)
            ));
            tokio::time::sleep(step.next_in).await;
        }
        Ok(step.current)
    }

    /// Step 1. Run again, it goes on waiting for the nodes.
    ///
    /// # Errors
    /// Nothing is changed by any, but for one of the bucket after the write.
    pub async fn links(
        &self,
        secrets: &[SecretsKey],
        wait: Wait<'_>,
    ) -> Result<FilesStep, OperateError> {
        let mut line = self.files_line(secrets).await?;
        let already = line.turn.links.is_some() || line.files.is_some();
        if !already {
            // Before anything: with one that is in the way the next step never comes.
            self.check_files(line, wait).await?;
            let to = next(line, self.bucket_now().await?)?;
            self.keys.advance(secrets, line, to).await?;
            line = to;
        }
        self.note_since(secrets, line, already, wait).await
    }

    /// Takes step 1 back. `false`: the app is not at it.
    ///
    /// # Errors
    /// Its files are encrypted: that is for good.
    pub async fn give_links_up(&self, secrets: &[SecretsKey]) -> Result<bool, OperateError> {
        let line = self.files_line(secrets).await?;
        if line.files.is_some() {
            return Err(OperateError::Encrypted(
                "its files are, by the line".to_owned(),
            ));
        }
        if line.turn.links.is_none() {
            return Ok(false);
        }
        let to = line.with_files(None, None);
        self.keys.advance(secrets, line, to).await?;
        Ok(true)
    }

    /// Step 2. Run again, it goes on waiting for the nodes. `copy`: as of [`Self::seal`].
    ///
    /// # Errors
    /// Nothing is changed by any, but for one of the bucket after the write.
    pub async fn seal_files(
        &self,
        secrets: &[SecretsKey],
        copy: &SecretsKey,
        wait: Wait<'_>,
    ) -> Result<FilesStep, OperateError> {
        let line = self.files_line(secrets).await?;
        self.try_copy(copy).await?;
        if line.files.is_some() {
            return self.note_since(secrets, line, true, wait).await;
        }
        if line.turn.links.is_none() {
            return Err(OperateError::FilesLinksFirst);
        }
        let line = self.after_the_hour(secrets, line, wait).await?;
        // No node stores such a file any more since: this look is the last one that is needed.
        let to = next(line, 0)?;
        self.look_and_write(secrets, (line, to), Some(copy), wait)
            .await?;
        self.note_since(secrets, to, false, wait).await
    }

    /// Step 3, once no file is in the clear any more: it looks at the first bytes of each.
    ///
    /// # Errors
    /// Nothing is changed by any. [`OperateError::FilesLeft`] names what is in the way.
    pub async fn finish_files(
        &self,
        secrets: &[SecretsKey],
        wait: Wait<'_>,
    ) -> Result<FilesStep, OperateError> {
        let line = self.files_line(secrets).await?;
        let files = line.files.ok_or(OperateError::FilesNotSealed)?;
        let done = |current, already, elsewhere| FilesStep {
            current,
            already,
            waiting: Vec::new(),
            next_in: Duration::ZERO,
            elsewhere,
        };
        if files.used == FilesUse::SealedOnly {
            return Ok(done(line, true, 0));
        }
        let line = self.after_the_hour(secrets, line, wait).await?;
        let to = next(line, 0)?;
        let written = self.look_and_write(secrets, (line, to), None, wait).await;
        if matches!(written, Err(OperateError::FilesLeft(_))) {
            // The nodes look again now, instead of a day later. A hint.
            let _ = self.ask_to_look_again().await;
        }
        let elsewhere = written?;
        Ok(done(to, false, elsewhere))
    }

    /// Looks at the files and writes such a step, which cannot be taken back: how many objects are
    /// beside the app's files. `copy` has to open the app's data keys then, too.
    ///
    /// A restore of the whole app may bring other files. It and the write shut each other out, by
    /// the lock that each takes ([`crate::apps::restore_lock`]), and after one that ended since
    /// they were looked at they are looked at again.
    async fn look_and_write(
        &self,
        secrets: &[SecretsKey],
        (line, to): (Current, Current),
        copy: Option<&SecretsKey>,
        wait: Wait<'_>,
    ) -> Result<u64, OperateError> {
        let mut began = BTreeSet::new();
        'again: for _ in 0..TIMES {
            // Before the look for one that is under way.
            let restored = self.restored().await?;
            self.check_no_restore().await?;
            let elsewhere = self.check_files(line, wait).await?;
            let mut watch = None;
            let lock = loop {
                // That took from seconds to hours, and a wait for the lock up to a minute. A node
                // may have come that does not follow. Whether the line is still the one that was
                // read, its own write asks.
                self.files_line(secrets).await?;
                self.check_no_restore().await?;
                if self.restored().await? != restored {
                    began = restored_meanwhile(wait);
                    continue 'again;
                }
                // A change of the secrets key leaves the line as it is.
                if let Some(copy) = copy {
                    self.try_copy(copy).await?;
                }
                if let Some(lock) = self.end_lock(&mut watch, wait).await? {
                    break lock;
                }
            };
            let written = self.write_under(lock, secrets, (line, to), restored.as_ref());
            if written.await? {
                return Ok(elsewhere);
            }
            began = restored_meanwhile(wait);
        }
        Err(OperateError::NodesKeepComing(began.into_iter().collect()))
    }

    /// Whether a file is in the way of the step after `line`. Before the first encrypted one only
    /// a file that would pass for one is; at the end each that is in the clear. If none is, how
    /// many objects are beside the app's files.
    async fn check_files(&self, line: Current, wait: Wait<'_>) -> Result<u64, OperateError> {
        (wait.say)("Looking at how each of the app's files begins");
        let failed = |doing| bucket(doing, "blobs/");
        let root = self.full_root();
        let epoch = self.files_epoch().await?;
        let mut files = file_inventory::list(self.store.as_ref(), &root, &epoch, AT_ONCE);
        let mut left = FilesLeft::default();
        let mut elsewhere = 0_u64;
        let (mut seen, mut said) = (0_u64, tokio::time::Instant::now());
        while let Some(entry) = files.try_next().await.map_err(failed("read"))? {
            let file = match entry {
                Entry::File(file) => file,
                Entry::Elsewhere => {
                    elsewhere += 1;
                    continue;
                }
                Entry::Gone => continue,
            };
            seen += 1;
            if said.elapsed() >= self.say_every {
                said = tokio::time::Instant::now();
                (wait.say)(&format!("  {seen} so far"));
            }
            let form = file.form();
            let ends = line.files.is_some();
            match form {
                Ok(FileForm::Plain) if !ends => {}
                Ok(FileForm::Plain) if file.too_large => count(&mut left.too_large, file.rel),
                Ok(FileForm::Plain) => count(&mut left.plain, file.rel),
                // By its first bytes. One that somebody forged does not open now either.
                Ok(FileForm::Sealed { .. }) if ends => {}
                Ok(FileForm::Sealed { .. }) | Err(_) => count(&mut left.marked, file.rel),
            }
        }
        match left.is_empty() {
            true => Ok(elsewhere),
            false => Err(OperateError::FilesLeft(Box::new(left))),
        }
    }

    /// The epoch that the app's files are under now.
    async fn files_epoch(&self) -> Result<String, OperateError> {
        let mut markers = [None, None];
        for (found, name) in markers.iter_mut().zip(["recreated", "restored"]) {
            let at = format!("apps/{}/{}/{name}", self.tenant, self.app);
            let at = StorePath::from(self.full_root().whole(&at));
            let failed = |e| OperateError::from(bucket("read", at.as_ref())(e));
            *found = match self.store.get(&at).await {
                Ok(got) => Some(got.bytes().await.map_err(failed)?),
                Err(object_store::Error::NotFound { .. }) => None,
                Err(e) => return Err(failed(e)),
            };
        }
        let [recreated, restored] = markers;
        Ok(crate::blobs::epoch(
            recreated.as_deref(),
            restored.as_deref(),
        ))
    }
}

/// The release that does this, in words.
pub(super) fn release() -> String {
    format!("WasmKeep {OLD_FILES_SEALING_RELEASE}")
}

/// `left` as a person reads it.
pub(super) fn minutes(left: &Duration) -> String {
    span(Duration::from_secs(left.as_secs().div_ceil(60).max(1) * 60))
}

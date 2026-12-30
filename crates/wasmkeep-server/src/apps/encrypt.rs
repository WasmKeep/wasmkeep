//! An app that is encrypted from its first deploy on, state and files (ADR 0063, section 6).
//!
//! No node runs an app before its first version is published. So what the app's line says before
//! that holds for every object of it: nobody ever wrote one in the clear, no link to the
//! bucket is out, and there is nothing to convert and nobody to wait for.
//!
//! In this order, each step made on what the one before found:
//!
//! 0. nothing is published yet, and nothing of the app is there: whoever waited at its plan while
//!    another deploy was done changes nothing of that app;
//! 1. the app's upgrade floor is raised to the release that serves such an app, so that no node
//!    of before starts on it;
//! 2. the line is read, and then 0 is looked at once more;
//! 3. a data key is drawn and the line says `sealed`, of files too, in one write, on the
//!    condition that it still is what 2 read;
//! 4. the version is published, on the condition that none is;
//! 5. the line says that nothing in the clear is taken.
//!
//! **Two first deploys at once.** One that does not encrypt may publish between 2 and 4. Then
//! this one stops at 4, as any second deploy does, and the app is encrypted from then on; what a
//! node wrote in the clear until it read the line is still read, since 5 never comes.
//! Two that encrypt: the second finds the first one's line in 2, and draws nothing.
//!
//! **Stopped anywhere:** run again, it goes on from what is there. Between 4 and 5 it has to know
//! whose version was published first: so 3 notes the id of the version that 4 will publish. A
//! later deploy that is to encrypt the app too, and is given the secrets key, ends it if that very
//! version is still the app's only one. Else it looks at every file: once none is in the clear, no
//! such file is taken any more ([`AppRef::ends_encrypted`]). `state seal --finish` does that for
//! state.

use object_store::path::Path as StorePath;
use wasmkeep_cluster::app_format::{self, floor};
use wasmkeep_cluster::control;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::upgrade::{self, FILES_SEALING_RELEASE};

use super::*;
use crate::state_keys::{Current, FilesUse, OfFiles, StateKeyError, Turn, Use};

/// How long ago the line has to say `sealed` before a look at the files counts: longer than a
/// node takes to store a file that it began to write in the clear before it read the line.
pub(super) const QUIET: Duration = Duration::from_secs(3_600);

impl AppRef {
    fn not_encrypted(&self, why: impl std::fmt::Display) -> DeployError {
        DeployError::Refused(format!("{}: {why}", self.name()))
    }

    /// Whether a deploy that is to encrypt the app can, before anything is written or shown.
    /// `exists`: a version is published.
    pub(super) async fn check_encrypts(&self, exists: bool) -> Result<(), DeployError> {
        if !self.encrypts {
            return Ok(());
        }
        let refused = |why: &str| self.not_encrypted(format!("{why}. Nothing changed"));
        if !self.seals_files {
            return Err(refused(&format!(
                "encrypting an app with its files arrives with WasmKeep {FILES_SEALING_RELEASE}"
            )));
        }
        if exists {
            let line = self.state_keys().current().await;
            let line = line.map_err(|e| refused(&e.to_string()))?;
            if line.is_some_and(|line| line.files.is_some()) {
                return Ok(());
            }
            return Err(refused(
                "it is there already, and only a first deploy encrypts an app by itself. `wasmkeep \
                 state seal` encrypts its state, and then `wasmkeep state seal --files` its files. \
                 Deploy without --encrypt, or `encrypt` in the project file",
            ));
        }
        let Some(copy) = self.copy.as_ref().filter(|_| !self.secrets_keys.is_empty()) else {
            return Err(refused(
                "its first deploy encrypts it, and needs the secrets key that its nodes have, and a \
                 copy of it that you keep elsewhere: add --secrets-key FILE --key-is-backed-up \
                 COPY. Whoever loses that key loses the app and every backup of it",
            ));
        };
        if !self.secrets_keys.iter().any(|key| key.is_same(copy)) {
            return Err(refused(
                "the copy of the secrets key that was given is none of a key given with \
                 --secrets-key",
            ));
        }
        let this = self.this_minor().map_err(DeployError::Refused)?;
        if this < FILES_SEALING_RELEASE {
            return Err(refused(&format!(
                "this is WasmKeep {this}, and an app with encrypted files takes \
                 {FILES_SEALING_RELEASE}"
            )));
        }
        self.check_holds_nothing().await
    }

    /// Nothing of the app is there: no state and no file. Its secrets may be.
    async fn check_holds_nothing(&self) -> Result<(), DeployError> {
        match self.holds().await? {
            None => Ok(()),
            Some(found) => Err(self.not_encrypted(format!(
                "it has no version yet, and holds something already ({found}), which may be in the \
                 clear: --encrypt is for an app that begins. Nothing more changed"
            ))),
        }
    }

    /// Something that the app holds under its state.
    async fn holds(&self) -> Result<Option<StorePath>, DeployError> {
        use futures_util::TryStreamExt as _;
        let at = format!("{}state/{}/{}", self.prefix, self.tenant, self.app);
        let mut listed = self.store.list(Some(&StorePath::from(at)));
        let found = listed.try_next().await.map_err(provider)?;
        Ok(found.map(|found| found.location))
    }

    /// The records of an app that begins carry a head from the first on, also of one that was
    /// deleted and has its floor from before (ADR 0068, section 7). What gives an app its
    /// floor has seen to the others ([`upgrade::born_finalized`]).
    pub(super) async fn begin_recorded_heads(&self) -> Result<(), DeployError> {
        if self.may_go_by_records().await? && self.holds().await?.is_none() {
            let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
            if enable_recorded_head(&self.store, &app_format::key_of(&root)).await? {
                // A node that served the app before it was deleted has read that there is none.
                let (store, at) = (Arc::clone(&self.store), self.prefix.clone());
                let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, at);
                let token = control::new_request_id();
                let told = control::announce(&keys, &token).await;
                told.map_err(bucket)?;
            }
        }
        Ok(())
    }

    /// Whether the deploy under way, once it is accepted, gives the app's records a head: the
    /// first of an app that holds nothing, at the floor that it then has (in `readers`), or one
    /// that it encrypts ([`Self::begin_encrypted`]).
    pub(super) async fn begins_with_heads(&self, readers: &Readers) -> Result<bool, DeployError> {
        let encrypts = self.encrypts && self.copy.is_some();
        Ok((encrypts || self.may_go_by_records_at(readers)?)
            && self.read_current().await?.is_none()
            && self.holds().await?.is_none())
    }

    /// No version is published, and the app holds nothing.
    async fn check_begins(&self) -> Result<(), DeployError> {
        if self.read_current().await?.is_some() {
            return Err(DeployError::Conflict);
        }
        self.check_holds_nothing().await
    }

    /// Before the line says anything of files: no node of before starts on the app.
    pub(super) async fn raise_for_files(&self) -> Result<(), DeployError> {
        let store = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        let floor = floor::relative_key(&self.tenant, &self.app);
        let raised = floor::raise(&store, &floor, FILES_SEALING_RELEASE).await;
        raised.map(drop).map_err(|e| self.not_encrypted(e))
    }

    /// Steps 0 to 3: what the app's line says now. After the deploy was accepted, and before it
    /// writes anything of the version.
    /// `version`: the one that 4 will publish.
    pub(super) async fn begin_encrypted(
        &self,
        version: &str,
    ) -> Result<Option<Current>, DeployError> {
        let Some(copy) = self.copy.as_ref().filter(|_| self.encrypts) else {
            return Ok(None);
        };
        // The plan was looked at meanwhile, for as long as somebody took.
        self.check_begins().await?;
        // An encrypted app records where each hold ended. No node of it runs.
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        enable_recorded_head(&self.store, &app_format::key_of(&root)).await?;
        self.raise_for_files().await?;
        // A node of before that waits for the app to come would not start under that floor.
        let row = upgrade::format("wasmkeep-sealed 2")
            .ok_or_else(|| self.not_encrypted("no gate for wasmkeep-sealed 2"))?;
        let gate = self.readers_now().await?.gate(row);
        gate.map_err(|e| self.not_encrypted(e))?;

        let keys = self.state_keys();
        let failed = |e: StateKeyError| {
            self.not_encrypted(format!("{e}. The app is not deployed; run this again"))
        };
        let read = keys.read_current(&self.secrets_keys).await;
        let line = read.map_err(failed)?.map(|(line, _)| line);
        self.check_begins().await?;
        if line.is_none_or(|line| line.files.is_none()) {
            let from = line.map(|line| line.number);
            let drawn = keys.begin_encrypted(&self.secrets_keys, from).await;
            match drawn {
                Err(StateKeyError::Moved(_)) => return Err(DeployError::Conflict),
                drawn => drawn.map_err(failed)?,
            };
        }
        keys.try_copy(copy).await.map_err(failed)?;
        let line = keys.current().await.map_err(failed)?;
        if let Some(line) = line {
            let noted = keys.note_first(line.number, version).await;
            noted.map_err(failed)?;
        }
        Ok(line)
    }

    /// What a later deploy of an app does that is encrypted, and still takes files in the clear:
    /// its first one was stopped right before step 5, or another first deploy came between.
    /// `current`: its version. What to say if it cannot end that now; `None`: there is nothing left
    /// to end.
    ///
    /// Nothing of the app was ever in the clear if its version is still the first, and the one that
    /// the deploy which encrypted it was about to publish: then that is all. Else every file is
    /// looked at, once no node writes one in the clear any more: each live one says that it read
    /// the line, and the line is [`QUIET`] old.
    pub(super) async fn ends_encrypted(
        &self,
        current: &super::manifest::Current,
    ) -> Result<Option<String>, DeployError> {
        if !self.encrypts {
            return Ok(None);
        }
        let keys = self.state_keys();
        let failed = |e: StateKeyError| self.not_encrypted(e);
        let still = "it is encrypted, and still takes files in the clear, which somebody who may \
                     write to the bucket could put there";
        let line = keys.current().await.map_err(failed)?;
        let Some((line, files)) = line
            .and_then(|line| Some((line, line.files?)))
            .filter(|(_, files)| files.used == FilesUse::Sealed)
        else {
            return Ok(None);
        };
        // Of an app that was there before: what may be on its way, and a restore, are looked at there.
        if !keys.is_of_a_first(files.oldest).await.map_err(failed)? {
            return Ok(Some(
                "its files from before are being encrypted. `wasmkeep app files` counts what is left, \
                 and `wasmkeep state seal --files --finish` ends it"
                    .into(),
            ));
        }
        if self.secrets_keys.is_empty() {
            return Ok(Some(format!(
                "{still}: its first deploy was cut off, or another came between. Deploy with \
                 --secrets-key FILE too, to end that"
            )));
        }
        let first = keys.is_first(line.number, &current.version).await;
        if current.seq == 1 && first.map_err(failed)? {
            return self
                .end_encrypted(line)
                .await
                .map(|()| None)
                .map_err(failed);
        }
        let readers = self.readers_now().await?;
        let behind: Vec<_> = readers
            .live()
            .filter(|node| crate::state_keys::seen(node).is_none_or(|seen| seen.files.is_none()))
            .map(|node| node.id.clone())
            .collect();
        if !behind.is_empty() {
            let behind = behind.join(", ");
            return Ok(Some(format!(
                "{still}. These nodes do not say yet that they encrypt files: {behind}. Deploy again \
                 once they do"
            )));
        }
        let written = keys
            .current_written_ms()
            .await
            .map_err(failed)?
            .unwrap_or(0);
        let quiet = u64::try_from(self.quiet.as_millis()).unwrap_or(u64::MAX);
        let left = written
            .saturating_add(quiet)
            .saturating_sub(self.bucket_now().await?);
        if left > 0 && !self.quiet.is_zero() {
            return Ok(Some(format!(
                "{still}. A node may still store one that it began before it was encrypted: deploy \
                 again in {} min to end that",
                left.div_ceil(60_000)
            )));
        }
        let (plain, named) = keys.plain_files().await.map_err(failed)?;
        if plain > 0 {
            return Ok(Some(format!(
                "{still}, since {plain} of its files are in the clear: {}{}. Have the app write each \
                 again, or delete it, and deploy again: that ends it once there is none",
                named.join(", "),
                if plain > named.len() as u64 {
                    ", ..."
                } else {
                    ""
                }
            )));
        }
        let to = Current {
            files: Some(OfFiles {
                used: FilesUse::SealedOnly,
                ..files
            }),
            turn: Turn::default(),
            ..line
        };
        let ended = keys.advance(&self.secrets_keys, line, to).await;
        ended.map(|()| None).map_err(failed)
    }

    /// Step 5, once the version is published by this deploy; `line`: what the steps before left.
    ///
    /// # Errors
    /// Why the app still takes what is in the clear. It is deployed and encrypted.
    pub(super) async fn end_encrypted(&self, line: Current) -> Result<(), StateKeyError> {
        let to = Current {
            used: Use::SealedOnly,
            files: line.files.map(|files| OfFiles {
                used: FilesUse::SealedOnly,
                ..files
            }),
            ..line
        };
        let keys = self.state_keys();
        keys.advance(&self.secrets_keys, line, to).await
    }
}

//! An app that is encrypted from its first deploy on, state and files (ADR 0063, section 6).
//!
//! No node runs an app before its first version is published. So what the app's line says before
//! that holds for every object of it: nobody ever wrote one in the clear, no link to the
//! bucket is out, and there is nothing to convert and nobody to wait for.
//!
//! In this order, each step made on what the one before found:
//!
//! 1. the app's upgrade floor is raised to the release that serves such an app, so that no node
//!    of before starts on it;
//! 2. the line is read, then that nothing is published yet and nothing of the app is there;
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
//! **Stopped anywhere:** run again, it goes on from what is there. Only between 4 and 5 it cannot,
//! since nothing says whose version is published: the app is encrypted, and goes on to
//! take what is in the clear. `state status` says so.

use object_store::path::Path as StorePath;
use wasmkeep_cluster::app_format::{self, floor};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::upgrade::{self, FILES_SEALING_RELEASE};

use super::*;
use crate::state_keys::{Current, FilesUse, OfFiles, StateKeyError, Use};

impl AppRef {
    fn not_encrypted(&self, why: impl std::fmt::Display) -> DeployError {
        DeployError::Refused(format!("{}: {why}", self.name()))
    }

    /// Whether a deploy that is to encrypt the app can, before anything is written or shown.
    /// `exists`: a version is published.
    pub(super) async fn check_encrypts(&self, exists: bool) -> Result<(), DeployError> {
        let Some(copy) = &self.encrypts else {
            return Ok(());
        };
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
                "it is there already, and its files cannot be encrypted yet: only an app that \
                 begins so has encrypted files. Its state can, with `wasmkeep state seal`. Deploy \
                 without --encrypt",
            ));
        }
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
        use futures_util::TryStreamExt as _;
        let at = format!("{}state/{}/{}", self.prefix, self.tenant, self.app);
        let mut listed = self.store.list(Some(&StorePath::from(at)));
        match listed.try_next().await.map_err(provider)? {
            None => Ok(()),
            Some(found) => Err(self.not_encrypted(format!(
                "it has no version yet, and holds something already ({}), which may be in the \
                 clear: --encrypt is for an app that begins. Nothing more changed",
                found.location
            ))),
        }
    }

    /// Steps 1 to 3: what the app's line says now. After the deploy was accepted, and before it
    /// writes anything of the version.
    pub(super) async fn begin_encrypted(&self) -> Result<Option<Current>, DeployError> {
        let Some(copy) = &self.encrypts else {
            return Ok(None);
        };
        let store = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&self.store),
            self.prefix.clone(),
        );
        // An encrypted app records where each hold ended. No node of it runs.
        let root = StateRoot::new(&self.prefix, &self.tenant, &self.app);
        enable_recorded_head(&self.store, &app_format::key_of(&root)).await?;
        let floor = floor::relative_key(&self.tenant, &self.app);
        floor::raise(&store, &floor, FILES_SEALING_RELEASE)
            .await
            .map_err(|e| self.not_encrypted(e))?;
        // A node of before that waits for the app to come would not start under that floor.
        let row = upgrade::format("wasmkeep-sealed 2")
            .ok_or_else(|| self.not_encrypted("no gate for wasmkeep-sealed 2"))?;
        let gate = self.readers().await?.gate(row);
        gate.map_err(|e| self.not_encrypted(e))?;

        let keys = self.state_keys();
        let failed = |e: StateKeyError| {
            self.not_encrypted(format!("{e}. The app is not deployed; run this again"))
        };
        let read = keys.read_current(&self.secrets_keys).await;
        let line = read.map_err(failed)?.map(|(line, _)| line);
        if self.read_current().await?.is_some() {
            return Err(DeployError::Conflict);
        }
        self.check_holds_nothing().await?;
        if line.is_none_or(|line| line.files.is_none()) {
            let from = line.map(|line| line.number);
            let drawn = keys.begin_encrypted(&self.secrets_keys, from).await;
            match drawn {
                Err(StateKeyError::Moved(_)) => return Err(DeployError::Conflict),
                drawn => drawn.map_err(failed)?,
            };
        }
        keys.try_copy(copy).await.map_err(failed)?;
        keys.current().await.map_err(failed)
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

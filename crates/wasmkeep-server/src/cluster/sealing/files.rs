//! How a node reads and writes an app's files when they are encrypted (ADR 0063): by the same
//! line, and with the same data keys, as its state.

use super::*;
use crate::blobs::sealed::{FileKeys, NoKey, Stand};
use wasmkeep_cluster::sealed_state::FilesUse;

/// What `blobs` asks of the node's cluster.
pub(crate) struct ClusterFiles(pub(crate) Arc<Cluster>);

impl ClusterFiles {
    /// The line, in this lease epoch. Of an app that is known to have its files in the clear
    /// nothing is asked, and `None` comes back.
    async fn line(&self) -> Result<Option<Current>, String> {
        let cluster = &self.0;
        let epoch = cluster.validity.epoch();
        {
            // In a new lease epoch it is looked at once more, as before an actor is acquired: the
            // app may have been encrypted without this node. Without a lease nothing new is
            // learned, and the files of an app that never was are still served.
            let known = cluster.sealing.known();
            let looked = known.standing.is_of(epoch) || !cluster.validity.valid_in(epoch);
            if looked && known.standing.files() == Some(None) {
                return Ok(None);
            }
        }
        let gate = cluster.sealing_gate(epoch).await;
        // Why is in the node's log, with ids of keys that are not for whoever asks the app.
        gate.map_err(|_| {
            "this node cannot read now how the app's files are encrypted; its log says why"
                .to_owned()
        })?;
        Ok(cluster
            .sealing
            .current()
            .filter(|line| line.files.is_some()))
    }
}

impl Cluster {
    /// The keys of the links to the app's files, for when they are encrypted: one for each
    /// secrets key that this node was given, in that order. None without a secrets key.
    pub(crate) fn link_keys(&self) -> crate::blobs::token::Sealed {
        let root = &self.root;
        let place = crate::secrets::Place::new(root.prefix(), root.tenant(), root.app());
        let keys = self.sealing.secrets_keys().iter();
        crate::blobs::token::Sealed::new(keys.filter_map(|key| key.link_key(&place)).collect())
    }
}

#[wasmtime_wasi::async_trait]
impl FileKeys for ClusterFiles {
    async fn stand(&self) -> Result<Stand, String> {
        let line = self.line().await?;
        Ok(match line.and_then(|line| Some((line, line.files?))) {
            None => Stand::InTheClear,
            Some((line, files)) => Stand::Encrypted {
                only: files.used == FilesUse::SealedOnly,
                oldest: files.oldest,
                number: line.number,
            },
        })
    }

    async fn key(&self, number: u64) -> Result<Arc<DataKey>, NoKey> {
        let line = async || {
            let line = self.line().await.map_err(NoKey::Unasked)?;
            line.ok_or_else(|| NoKey::Unasked("how the app is encrypted changed".into()))
        };
        let sealing = &self.0.sealing;
        let mut now = line().await?;
        // Another node may have read a rotation before this one.
        if number > now.number {
            let epoch = self.0.validity.epoch();
            let read = sealing.read(epoch, Need::Since).await;
            read.map_err(NoKey::Unasked)?;
            now = line().await?;
        }
        if number > now.number {
            return Err(NoKey::None(format!(
                "it is under data key {number}, and the app's newest is {}",
                now.number
            )));
        }
        let key = sealing.key(&"the file", number, now).await;
        key.map_err(|e| match e {
            NotOpened::Bucket(why) | NotOpened::Refused(why) => NoKey::Unasked(why),
            NotOpened::Corrupt(why) | NotOpened::TakenNoMore(why) | NotOpened::NoKey(why) => {
                NoKey::None(why)
            }
        })
    }
}

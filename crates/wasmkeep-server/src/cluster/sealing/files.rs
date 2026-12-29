//! How a node reads and writes an app's files when they are encrypted (ADR 0063): by the same
//! line, and with the same data keys, as its state.

use super::*;
use crate::blobs::sealed::{FileKeys, Files, NoKey};
use wasmkeep_cluster::sealed_state::FilesUse;

/// What `blobs` asks of the node's cluster.
pub(crate) struct ClusterFiles(pub(crate) Arc<Cluster>);

impl ClusterFiles {
    /// The line, in this lease epoch. Of an app that is known to have its files in the clear
    /// nothing is asked, and `None` comes back.
    async fn line(&self) -> Result<Option<Current>, String> {
        let cluster = &self.0;
        if cluster.sealing.known().standing.files() == Some(None) {
            return Ok(None);
        }
        let gate = cluster.sealing_gate(cluster.validity.epoch()).await;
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

#[wasmtime_wasi::async_trait]
impl FileKeys for ClusterFiles {
    async fn stand(&self) -> Result<(Files, u64), String> {
        let files = self.line().await?.and_then(|line| line.files);
        Ok(files.map_or((Files::Plain, 0), |files| {
            let step = match files.used {
                FilesUse::Sealed => Files::Sealed,
                FilesUse::SealedOnly => Files::Only,
            };
            (step, files.oldest)
        }))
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

    async fn seals(&self) -> Result<Option<Arc<DataKey>>, String> {
        let Some(line) = self.line().await? else {
            return Ok(None);
        };
        let key = self.key(line.number).await;
        key.map(Some).map_err(|e| match e {
            NoKey::Unasked(why) | NoKey::None(why) => why,
        })
    }
}

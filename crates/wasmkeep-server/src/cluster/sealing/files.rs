//! How a node reads and writes an app's files when they are encrypted (ADR 0063): by the same
//! line, and with the same data keys, as its state.

use super::*;
use crate::blobs::sealed::{FileKeys, NoKey, Stand};

/// What `blobs` asks of the node's cluster.
pub(crate) struct ClusterFiles(pub(crate) Arc<Cluster>);

/// What an operation on a file goes by.
enum GoesBy {
    /// This line, or that there is none.
    Line(Option<Current>),
    /// Of an app whose files were in the clear when this node had its lease: it is not told of a
    /// change now. This is the last line that it read.
    WithoutALease(Option<Current>),
}

impl ClusterFiles {
    /// The line, in this lease epoch. While this node knows how the files stand, nothing is asked.
    async fn line(&self) -> Result<GoesBy, String> {
        let cluster = &self.0;
        let epoch = cluster.validity.epoch();
        {
            // In a new lease epoch it is looked at once more, as before an actor is acquired: the
            // app may have been encrypted without this node.
            let known = cluster.sealing.known();
            let clear = |line: Option<Current>| line.is_none_or(|line| line.files.is_none());
            if !known.standing.asks() {
                return Ok(GoesBy::Line(None));
            }
            if let Some(line) = known.standing.files().filter(|line| clear(*line)) {
                if !cluster.validity.valid_in(epoch) {
                    return Ok(GoesBy::WithoutALease(line));
                }
                if known.standing.is_of(epoch) && known.standing.reason().is_none() {
                    return Ok(GoesBy::Line(line));
                }
            }
        }
        let gate = cluster.sealing_gate(epoch).await;
        // Why is in the node's log, with ids of keys that are not for whoever asks the app.
        gate.map_err(|_| {
            "this node cannot read now how the app's files are encrypted; its log says why"
                .to_owned()
        })?;
        Ok(GoesBy::Line(cluster.sealing.current()))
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
        Ok(match self.line().await? {
            GoesBy::WithoutALease(line) => Stand::of(line, false),
            GoesBy::Line(line) => Stand::of(line, true),
        })
    }

    async fn stand_anew(&self) -> Result<Stand, String> {
        let epoch = self.0.validity.epoch();
        if self.0.validity.valid_in(epoch) {
            self.0.sealing.read(epoch, Need::Since).await?;
        }
        self.stand().await
    }

    async fn key(&self, number: u64) -> Result<Arc<DataKey>, NoKey> {
        let line = async || match self.line().await.map_err(NoKey::Unasked)? {
            GoesBy::Line(Some(line)) if line.files.is_some() => Ok(line),
            _ => Err(NoKey::Unasked("how the app is encrypted changed".into())),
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

//! One object of an actor's history, ready to be sent
//! ([ADR 0051](../../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
//! section 5): sealed for a sealed app, as its encoder made it for another.
//!
//! The uploads (`replica::UploadTarget`) and the witness's append take a
//! [`HistoryObject`] and nothing else, and only [`Sealing::seal`] and
//! [`Sealing::pass_on`] make one. It is made once: every attempt, the read-back
//! that tells an attempt that landed from another writer's object, and the
//! witness have the same bytes.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;
use wasmkeep_cluster::sealed_state::standing::Writes;
use wasmkeep_cluster::witness as wire;

use super::{Current, Known, Sealing};
use crate::sealed::{self, DataKey, Form, ObjectName, SealedError};

/// The least time between two lines of the log on writes that are not sent.
const REFUSED_EVERY: Duration = Duration::from_secs(10);

/// Declares [`Writer`] and the list of them all.
macro_rules! writers {
    ($($(#[$doc:meta])* $name:ident: $word:literal;)+) => {
        /// Everything on a node that writes history. An upload takes only what
        /// was made in one of these names, so a writer added later adds its own,
        /// and the test that runs them all fails until it runs that one too.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        pub(crate) enum Writer {
            $($(#[$doc])* $name,)+
        }

        impl Writer {
            #[cfg(feature = "test-hooks")]
            const ALL: &'static [Self] = &[$(Self::$name),+];

            /// Its name.
            #[cfg(feature = "test-hooks")]
            const fn word(self) -> &'static str {
                match self {
                    $(Self::$name => $word,)+
                }
            }
        }
    };
}

writers! {
    /// One transaction of a strict or a `peer-held` class, a reset, and what
    /// `actor restore` puts in an actor's place.
    Segment: "segment";
    /// Whole events of a batched class.
    BatchedSegment: "batched segment";
    /// A snapshot that its actor waits for: the first, a strict class's periodic
    /// one, the one after a delete or a restore.
    Snapshot: "snapshot";
    /// A snapshot off the actor's mailbox: a batched class's periodic one, and
    /// the one of an actor that goes to sleep.
    SnapshotAside: "snapshot aside";
    /// What a takeover brings from a witness, as its owner made it.
    WitnessTail: "witness tail";
}

/// What [`Sealing::sends`] does with an object that is not what its app takes.
#[derive(Clone, Copy)]
#[allow(
    dead_code,
    reason = "a build that sends it anyway may not open the gate"
)]
enum Unfit {
    Refused,
    Sent,
}

/// In the one place that every request of an actor's history passes.
const UNFIT: Unfit = Unfit::Refused;

/// Whether nothing of a sealed app's history leaves this node in the clear: so
/// it is if that place refuses it, whoever made it. What the gate waits for.
pub(super) const SEALS_HISTORY: bool = matches!(UNFIT, Unfit::Refused);

/// The names of every [`Writer`]: what a test that covers them all asks for.
#[doc(hidden)]
#[cfg(feature = "test-hooks")]
pub fn history_writers() -> Vec<&'static str> {
    Writer::ALL.iter().map(|writer| writer.word()).collect()
}

/// Why an object was not made: nothing is sent.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NotSealed {
    /// The app may be sealed, and this node may not write it.
    #[error("{0}")]
    Refused(String),
    #[error("sealing it: {0}")]
    Failed(#[from] SealedError),
}

/// An object of an actor's history that may be sent: see the module's
/// documentation. Clones share its bytes.
#[derive(Clone)]
pub(crate) struct HistoryObject {
    /// Relative to the actor's folder: what it is sealed as, so also where it
    /// goes.
    key: Arc<str>,
    bytes: Bytes,
    unsent: Arc<Unsent>,
}

/// Its key and length: never its bytes.
impl std::fmt::Debug for HistoryObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoryObject")
            .field("key", &self.key)
            .field("len", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

impl HistoryObject {
    pub(crate) fn key(&self) -> &str {
        &self.key
    }

    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// The mistake that the one place that sends is there for: this object with
    /// other bytes than it was made to have.
    #[cfg(test)]
    pub(crate) fn with_bytes(mut self, bytes: Vec<u8>) -> Self {
        self.bytes = bytes.into();
        self
    }

    /// The same bytes for `actor`'s witness, as `segment` after `parent`.
    pub(crate) fn append(
        &self,
        actor: String,
        segment: wire::Position,
        parent: wire::Position,
    ) -> WitnessAppend {
        WitnessAppend(wire::Append {
            actor,
            generation: segment.generation,
            segment,
            parent,
            bytes: self.bytes.to_vec(),
        })
    }
}

/// What a witness is asked to hold: made of a [`HistoryObject`] only.
#[derive(Debug)]
pub(crate) struct WitnessAppend(wire::Append);

impl WitnessAppend {
    pub(crate) fn into_wire(self) -> wire::Append {
        self.0
    }
}

/// An object that is not sent yet, for what the node says it seals under
/// (`wasmkeep_cluster::sealed_state::Writing`). Ends with the last of its
/// clones: the upload's, and the backlog's.
struct Unsent {
    under: Option<u64>,
    /// `None` while no app can be sealed: nothing is said, so nothing is
    /// counted.
    of: Option<Arc<Sealing>>,
}

impl Drop for Unsent {
    fn drop(&mut self) {
        if let Some(sealing) = &self.of {
            sealing.known().writing.end(self.under);
        }
    }
}

impl Known {
    /// The data key that new objects are sealed under, if the app is sealed.
    fn sealing_key(&self) -> Option<Arc<DataKey>> {
        let line = self.standing.line()?;
        self.held.get(&line.number).cloned()
    }
}

impl Sealing {
    /// How many bytes an encoder leaves free at the end of a file that is about
    /// to be sealed: none for an app that is not.
    pub(crate) fn room(&self) -> usize {
        let sealed = self.known().sealing_key().is_some();
        if sealed { sealed::OVERHEAD } else { 0 }
    }

    /// The object `key` of the actor whose objects `name` names, made of the LTX
    /// file `ltx`. The data key is the one in use now: chosen here, last, and
    /// counted as unsent in the same step.
    ///
    /// Synchronous: a caller on an async thread sends a large file elsewhere.
    ///
    /// # Errors
    /// [`NotSealed::Refused`] if the app is refused and was not known to be
    /// sealed. It is, or may be, and in the clear is the one way it must not be
    /// written. One that was sealed goes on under its last good key: what is
    /// written while a node hands its actors over is read by the next.
    pub(crate) fn seal(
        self: &Arc<Self>,
        writer: Writer,
        name: impl FnOnce(&str) -> ObjectName,
        key: String,
        ltx: Vec<u8>,
    ) -> Result<HistoryObject, NotSealed> {
        let (data_key, unsent) = self.begin()?;
        let bytes = match data_key {
            None => ltx,
            Some(data_key) => {
                let sealed = sealed::seal(&data_key, &name(&key), ltx);
                sealed.map_err(|failed| failed.error)?
            }
        };
        #[cfg(feature = "test-hooks")]
        if unsent.under.is_some() {
            self.wrote(writer);
        }
        #[cfg(not(feature = "test-hooks"))]
        let _ = writer;
        Ok(HistoryObject {
            key: key.into(),
            bytes: bytes.into(),
            unsent: Arc::new(unsent),
        })
    }

    /// Whether the app is encrypted; `None`: this node cannot tell, or refuses it.
    pub(crate) fn encrypts(&self) -> Option<bool> {
        let known = self.known();
        match known.standing.writes() {
            _ if known.standing.reason().is_some() => None,
            Writes::Plain => Some(false),
            Writes::Under(_) => Some(true),
            Writes::Not(_) => None,
        }
    }

    /// `words` for a command, sealed as `name` ([`crate::asks`]) under the data key in use.
    ///
    /// # Errors
    /// The app is not known to be encrypted, or its key is not here: they go nowhere.
    pub(crate) fn seal_words(&self, name: &ObjectName, words: Vec<u8>) -> Result<Vec<u8>, String> {
        let key = {
            let known = self.known();
            match known.standing.writes() {
                Writes::Under(_) => known.sealing_key(),
                Writes::Plain | Writes::Not(_) => None,
            }
        };
        let key = key.ok_or_else(|| format!("how {} is encrypted is not known", self.app))?;
        sealed::seal(&key, name, words).map_err(|failed| failed.error.to_string())
    }

    fn begin(self: &Arc<Self>) -> Result<(Option<Arc<DataKey>>, Unsent), NotSealed> {
        let mut known = self.known();
        if !known.standing.asks() {
            let unsent = Unsent {
                under: None,
                of: None,
            };
            return Ok((None, unsent));
        }
        let data_key = known.sealing_key();
        let not = match known.standing.writes() {
            Writes::Plain => None,
            Writes::Under(_) if data_key.is_some() => None,
            Writes::Not(Some(reason)) => Some(self.words(reason).why),
            Writes::Not(None) | Writes::Under(_) => {
                Some(format!("how {} is encrypted is not known", self.app))
            }
        };
        if let Some(why) = not {
            self.count_refused(&mut known);
            return Err(NotSealed::Refused(why));
        }
        let under = known.writing.begin();
        debug_assert_eq!(under, data_key.as_ref().map(|key| key.number()));
        drop(known);
        let unsent = Unsent {
            under,
            of: Some(Arc::clone(self)),
        };
        Ok((data_key, unsent))
    }

    /// Whether a request of `object` may leave: asked before each, in the one
    /// place that makes them.
    ///
    /// # Errors
    /// Its bytes are not those it was made to have: in the clear, where a data
    /// key was chosen for it. Or the app takes such an object no more, since it
    /// was made. An object made in the clear before the app was sealed may go
    /// until only sealed ones are taken, as one that a witness held may.
    pub(crate) fn sends(&self, object: &HistoryObject) -> Result<(), NotSealed> {
        if !self.on() || !SEALS_HISTORY {
            return Ok(());
        }
        let under = match sealed::peek(&object.bytes) {
            Ok(Form::Sealed { number, .. }) => Some(number),
            _ => None,
        };
        let why = if under == object.unsent.under {
            self.current().and_then(|line| refuses(&line, under))
        } else {
            Some("is not sealed as it was made to be".into())
        };
        let Some(why) = why else {
            return Ok(());
        };
        self.count_refused(&mut self.known());
        Err(NotSealed::Refused(format!("{}: it {why}", object.key)))
    }

    /// A write that is not sent: a strict one gets an error, and a batched class
    /// loses what it was not told was kept. The metric counts each, and the log
    /// says so once in [`REFUSED_EVERY`].
    fn count_refused(&self, known: &mut Known) {
        crate::metrics::sealed_write_refused(&self.labels);
        known.refused += 1;
        let said = known.refused_said;
        if said.is_none_or(|at| at.elapsed() >= REFUSED_EVERY) {
            let writes = std::mem::take(&mut known.refused);
            known.refused_said = Some(Instant::now());
            tracing::error!(app = %crate::logging::named(&self.app), writes, "writes were not sent: the app is refused here, and may be encrypted; a batched class loses those it was not told were kept");
        }
    }

    /// The object `key`, of the bytes that a witness held under it: as they
    /// are, for an owner that may still send them itself sends the same.
    ///
    /// # Errors
    /// The app takes such an object no more. Sent, it would be the end of an
    /// actor's history that nobody can open; on the witness it is still there.
    pub(crate) fn pass_on(
        self: &Arc<Self>,
        key: String,
        bytes: Vec<u8>,
    ) -> Result<HistoryObject, NotSealed> {
        let mut unsent = Unsent {
            under: None,
            of: None,
        };
        if self.on() {
            unsent.under = match sealed::peek(&bytes) {
                Ok(Form::Sealed { number, .. }) => Some(number),
                _ => None,
            };
            let mut known = self.known();
            if let Some(line) = known.standing.line()
                && let Some(why) = refuses(&line, unsent.under)
            {
                return Err(NotSealed::Refused(format!(
                    "{key}, as its witness holds it, {why}: it stays there"
                )));
            }
            known.writing.pass_on(unsent.under);
            drop(known);
            unsent.of = Some(Arc::clone(self));
            #[cfg(feature = "test-hooks")]
            if unsent.under.is_some() {
                self.wrote(Writer::WitnessTail);
            }
        }
        Ok(HistoryObject {
            key: key.into(),
            bytes: bytes.into(),
            unsent: Arc::new(unsent),
        })
    }

    #[cfg(feature = "test-hooks")]
    fn wrote(&self, writer: Writer) {
        self.known().wrote.insert(writer);
    }

    /// The names of the writers that made a sealed object.
    #[cfg(feature = "test-hooks")]
    pub(crate) fn wrote_sealed(&self) -> Vec<&'static str> {
        let known = self.known();
        known.wrote.iter().map(|writer| writer.word()).collect()
    }
}

/// Why an app that stands as `line` says takes no object made under `under`
/// (`None`: in the clear).
pub(super) fn refuses(line: &Current, under: Option<u64>) -> Option<String> {
    (!line.takes(under)).then(|| match under {
        None => "is in the clear, and the app takes only encrypted objects".into(),
        Some(number) => format!(
            "is sealed under data key {number}, and the app takes none below {}",
            line.oldest
        ),
    })
}

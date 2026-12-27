//! Hooks for one operator command (ADR 0060). A node never installs them.
//! The writer alone knows which conditional write it will attempt, and
//! whether a later error came after that write.

use crate::apps::Current;

/// The proposed change, based on the very read used for the switch.
#[derive(Clone, Copy, Debug)]
pub enum Target<'a> {
    /// A version to publish, or the current one for a check and repair.
    Deploy {
        /// Absent on the first deploy.
        from: Option<&'a Current>,
        /// The new directory.
        version: &'a str,
        /// The proposed sequence.
        seq: u64,
        /// For rollback, the version copied.
        copy_of: Option<&'a str>,
    },
    /// A new sealed set. Orphans may leave gaps.
    Secrets {
        /// Absent on the first write.
        from: Option<u64>,
        /// The number about to be reserved.
        to: u64,
    },
    /// No switch, or work before its target is known.
    Other,
}

/// Progress of a conditional switch. No provider text crosses this boundary.
#[derive(Clone, Copy, Debug)]
pub enum Step {
    /// The tombstone was removed, before publishing the first version.
    Recreated,
    /// Sent, with no answer yet.
    Switching,
    /// The condition did not hold.
    Conflict,
    /// The switch landed. This is what the command is checking now.
    Switched(&'static str),
}

/// One recorder per command and app. An attempt can race and retry.
/// The first call saves the intent. Later calls update only the eventual outcome.
#[async_trait::async_trait]
pub trait Recorder: std::fmt::Debug + Send + Sync {
    /// Refuse the first write unless the intent is durable.
    async fn before(&self, target: Target<'_>) -> Result<(), &'static str>;
    /// Remember progress even when a pending write is cancelled.
    fn step(&self, step: Step);
}

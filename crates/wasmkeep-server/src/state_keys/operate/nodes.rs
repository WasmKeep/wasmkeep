//! What the commands ask of an app's live nodes, by their heartbeats: whether
//! each can serve the app once it is encrypted, what they saw of its line, and,
//! after a change, whether they follow.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::sealed_state::SealedState;

use super::{OperateError, Operator};
use crate::apps::Readers;
use crate::secrets::SecretsKey;
use crate::state_keys::Current;

/// How often a waiting command reads the heartbeats.
const LOOK_EVERY: Duration = Duration::from_secs(1);
/// How often it tells the nodes to look at the line again: of an app that is not
/// sealed they read it only when the app's change marker moved, and another
/// change may have hidden that.
const TELL_EVERY: Duration = Duration::from_secs(10);

/// How long a command waits for the nodes, and whom it tells about it.
#[derive(Clone, Copy)]
pub struct Wait<'a> {
    /// The longest; zero: it looks once.
    pub most: Duration,
    /// Called with a line for a person whenever what it waits for changes.
    pub say: &'a (dyn Fn(&str) + Send + Sync),
}

impl std::fmt::Debug for Wait<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wait").field("most", &self.most).finish()
    }
}

impl Wait<'_> {
    /// It looks once and says nothing.
    #[must_use]
    pub fn none() -> Self {
        Self {
            most: Duration::ZERO,
            say: &|_| {},
        }
    }
}

/// The furthest line that a node says it checked.
pub(crate) fn seen(node: &NodeInfo) -> Option<Current> {
    let said = node.sealed_state.as_ref()?;
    Current::seen(said.seen.as_ref()?)
}

/// The highest of each field, of what nodes saw: every one of them only goes up.
pub(super) fn highest(seen: impl Iterator<Item = Current>) -> Option<Current> {
    seen.reduce(|a, b| Current {
        number: a.number.max(b.number),
        oldest: a.oldest.max(b.oldest),
        used: a.used.max(b.used),
    })
}

/// Why the app cannot be encrypted, or rotated, beside `node`; `ids`: the
/// secrets keys that the data key is, or will be, wrapped under.
fn lacks(node: &NodeInfo, ids: &[&str]) -> Option<String> {
    let id = &node.id;
    let Some(said) = &node.sealed_state else {
        return Some(format!("{id} does not say which secrets keys it holds"));
    };
    if said.seen.is_some() && seen(node).is_none() {
        return Some(format!(
            "{id} saw a state-keys/current of a later version than this command knows"
        ));
    }
    // What this command was stopped at the last time, and goes on from.
    let half_way = |word: &&String| *word == wasmkeep_cluster::sealed_state::HALF_WAY;
    if let Some(word) = said.refused.as_ref().filter(|word| !half_way(word)) {
        return Some(format!(
            "{id} refuses the app already ({word}): its log says why"
        ));
    }
    if said.secrets.is_empty() {
        return Some(format!(
            "{id} has no secrets key (--secrets-key, and no --no-secrets)"
        ));
    }
    let shares = said.secrets.iter().any(|held| ids.contains(&held.as_str()));
    (!shares).then(|| {
        format!(
            "{id} holds secrets key {}, and you gave {}",
            said.secrets.join(" and "),
            ids.join(" and ")
        )
    })
}

/// Whether every live node may stay beside a change of `line`, as it was read
/// (`None`: none is there).
pub(super) fn check<'a>(
    live: impl Iterator<Item = &'a NodeInfo> + Clone,
    keys: &[SecretsKey],
    line: Option<Current>,
) -> Result<(), OperateError> {
    let later: Vec<(Current, String)> = live
        .clone()
        .filter_map(|node| Some((seen(node)?, node.id.clone())))
        .filter(|(seen, _)| line.is_none_or(|line| line.is_behind(seen)))
        .collect();
    if let Some(seen) = highest(later.iter().map(|(seen, _)| *seen)) {
        return Err(OperateError::Behind {
            line,
            seen,
            nodes: later.into_iter().map(|(_, id)| id).collect(),
        });
    }
    let ids: Vec<&str> = keys.iter().map(SecretsKey::id).collect();
    let not_ready: Vec<String> = live.filter_map(|node| lacks(node, &ids)).collect();
    if not_ready.is_empty() {
        Ok(())
    } else {
        Err(OperateError::NodesNotReady(not_ready))
    }
}

impl Operator {
    /// Waits until every live node of the app says what `done` looks for, `what`
    /// being that in words. The nodes that do not, once the time is over.
    ///
    /// # Errors
    /// The bucket did not say to the end.
    pub(super) async fn wait_for(
        &self,
        what: &str,
        done: impl Fn(&SealedState) -> bool,
        wait: Wait<'_>,
    ) -> Result<Vec<String>, OperateError> {
        let began = Instant::now();
        let mut told = began;
        let mut last = None;
        loop {
            let store = Arc::clone(&self.store);
            let read = Readers::read(store, &self.prefix, &self.tenant, &self.app).await;
            let missing = read.map(|readers| {
                let not = |node: &&NodeInfo| !node.sealed_state.as_ref().is_some_and(&done);
                let nodes = readers.live().filter(not);
                nodes.map(|node| node.id.clone()).collect::<Vec<_>>()
            });
            if missing.as_ref().is_ok_and(Vec::is_empty) || began.elapsed() >= wait.most {
                return Ok(missing?);
            }
            if let Ok(missing) = missing
                && last.as_ref() != Some(&missing)
            {
                (wait.say)(&format!("Waiting until {what}: {}", missing.join(", ")));
                last = Some(missing);
            }
            if told.elapsed() >= TELL_EVERY {
                told = Instant::now();
                // The next look, or the next time, will do.
                let _ = self.keys.announce().await;
            }
            tokio::time::sleep(LOOK_EVERY).await;
        }
    }

    /// Waits until every live node seals under data key `number` or a later one:
    /// all that it has still to send too. The nodes that do not say so.
    ///
    /// # Errors
    /// As [`Self::wait_for`].
    pub(super) async fn wait_sealing(
        &self,
        number: u64,
        wait: Wait<'_>,
    ) -> Result<Vec<String>, OperateError> {
        let what = format!("these nodes encrypt under data key {number}");
        let done = |said: &SealedState| said.seals.is_some_and(|seals| seals >= number);
        self.wait_for(&what, done, wait).await
    }
}

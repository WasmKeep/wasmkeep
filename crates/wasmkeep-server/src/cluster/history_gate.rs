//! Whether the ownership record says which history is an actor's, in this app and now
//! ([ADR 0068], section 6): the one gate, asked by each hold before it restores.
//!
//! [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md

use std::time::Duration;

use super::Cluster;
use super::identity::FloorRead;

/// How long an answer is used.
const TTL: Duration = Duration::from_secs(10);

/// What the gate was last read as.
#[derive(Debug, Default)]
pub(super) struct HistoryGate {
    /// The last answer, and when it was asked for.
    read: Option<(tokio::time::Instant, bool)>,
    /// The last read that got none: when it ended, and why.
    failed: Option<(tokio::time::Instant, String)>,
}

impl HistoryGate {
    /// The answer once a read was tried. The one before stays while there is no newer, but
    /// an "open" only for `horizon`, in which a node counts as live after its last
    /// heartbeat: past it, one that this node never saw may be up and not go by the record.
    /// And a "shut" only if it was asked for `after` that, if a time is given.
    fn answer(
        &self,
        horizon: Duration,
        after: Option<tokio::time::Instant>,
    ) -> Result<bool, String> {
        let why = |failed: &Option<(_, String)>| match failed {
            Some((_, why)) => why.clone(),
            None => "no answer".into(),
        };
        match self.read {
            Some((at, true)) if at.elapsed() > horizon => Err(why(&self.failed)),
            Some((at, false)) if after.is_some_and(|after| at < after) => Err(why(&self.failed)),
            Some((_, open)) => Ok(open),
            None => Err(why(&self.failed)),
        }
    }
}

impl Cluster {
    /// Whether the gate of ADR 0068 is open for this app
    /// ([`wasmkeep_cluster::upgrade::history_by_record`]): its upgrade floor is there, and
    /// every live node of it says the word. Nothing is read by a node of an older version,
    /// or in an app whose records carry no head.
    ///
    /// Read at most every [`TTL`], once for all who ask meanwhile. While there is no
    /// answer the last one is kept, an "open" for one heartbeat horizon: it goes from shut
    /// to open once, but for a node that passed its checks before the floor was written and
    /// is seen only later. Beside that one, a node that still goes by the record refuses
    /// what it would, or serves the same.
    ///
    /// # Errors
    /// There is no answer now, and none from before that still counts.
    pub(crate) async fn history_by_record(&self) -> Result<bool, String> {
        self.history_gate_asked(false).await
    }

    /// [`Self::history_by_record`], for a hold whose record may have been written with the
    /// gate open: an answer "shut" from before this question says nothing of that record,
    /// and is not used, nor kept while there is no newer.
    ///
    /// # Errors
    /// As there; and if the last answer was "shut" and there is none now.
    pub(crate) async fn history_by_record_now(&self) -> Result<bool, String> {
        self.history_gate_asked(true).await
    }

    async fn history_gate_asked(&self, now: bool) -> Result<bool, String> {
        let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        let can = self.own_minor.as_ref().is_ok_and(|this| *this >= release);
        if !can || !self.owners.recorded_head() {
            return Ok(false);
        }
        let asked = tokio::time::Instant::now();
        let mut gate = self.history_gate.lock().await;
        if let Some((at, open)) = gate.read
            && at.elapsed() < TTL
            && (open || !now || at >= asked)
        {
            return Ok(open);
        }
        // One that waited for another's read which failed does not send its own: a bucket
        // that answers nothing would keep each for as long as all before it.
        let failed_meanwhile = matches!(&gate.failed, Some((ended, _)) if *ended >= asked);
        if !failed_meanwhile {
            // Before the read: what it answers was true no later than this.
            let before = tokio::time::Instant::now();
            match self.read_history_gate().await {
                Ok(open) => {
                    gate.read = Some((before, open));
                    gate.failed = None;
                }
                Err(why) => gate.failed = Some((tokio::time::Instant::now(), why)),
            }
        }
        let after = now.then_some(asked);
        gate.answer(Duration::from_millis(self.heartbeat_horizon_ms), after)
    }

    async fn read_history_gate(&self) -> Result<bool, String> {
        let floor = match self.read_floor().await {
            FloorRead::Allowed(floor) => floor,
            FloorRead::Refused(why) | FloorRead::NoAnswer(why) => {
                return Err(format!("reading the app's upgrade floor: {why}"));
            }
        };
        // The floor alone says no: no listing for that.
        if wasmkeep_cluster::upgrade::history_by_record(Ok(floor), []).is_err() {
            return Ok(false);
        }
        let listing = wasmkeep_cluster::upgrade::list_nodes(&self.control_keys);
        let listed = match tokio::time::timeout(self.lease_attempt, listing).await {
            Ok(Ok(listed)) => listed,
            Ok(Err(e)) => return Err(format!("listing the nodes: {e}")),
            Err(_) => return Err("listing the nodes: no answer".into()),
        };
        let now = super::now_ms();
        let live = listed.nodes.iter().filter(|n| {
            wasmkeep_cluster::membership::serves(n, &self.serves)
                && wasmkeep_cluster::membership::is_live(n, now, self.heartbeat_horizon_ms)
        });
        Ok(wasmkeep_cluster::upgrade::history_by_record(Ok(floor), live).is_ok())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// While every read of the gate fails, "shut" stands and "open" does not for long.
    #[tokio::test(start_paused = true)]
    async fn an_open_gate_that_cannot_be_read_again_is_no_answer_after_a_while() {
        let horizon = Duration::from_secs(35);
        let mut gate = HistoryGate::default();
        assert!(gate.answer(horizon, None).is_err(), "never read");
        let at = tokio::time::Instant::now();
        gate.read = Some((at, true));
        assert_eq!(gate.answer(horizon, None), Ok(true));
        tokio::time::advance(horizon).await;
        gate.failed = Some((tokio::time::Instant::now(), "listing the nodes".into()));
        assert_eq!(gate.answer(horizon, None), Ok(true), "the last moment");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(gate.answer(horizon, None), Err("listing the nodes".into()));
        gate.read = Some((at, false));
        assert_eq!(gate.answer(horizon, None), Ok(false));
        // For a record that may be of an open gate, not one from before the question.
        assert_eq!(gate.answer(horizon, Some(at)), Ok(false));
        let after = Some(at + Duration::from_millis(1));
        assert_eq!(gate.answer(horizon, after), Err("listing the nodes".into()));
    }
}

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

impl Cluster {
    /// Whether the gate of ADR 0068 is open for this app
    /// ([`wasmkeep_cluster::upgrade::history_by_record`]): its upgrade floor is there, and
    /// every live node of it says the word. Nothing is read by a node of an older version,
    /// or in an app whose records carry no head.
    ///
    /// Read at most every [`TTL`], once for all who ask meanwhile. While there is no
    /// answer the last one is kept: it goes from shut to open once, but for a node that
    /// passed its checks before the floor was written and is seen only later. Beside that
    /// one, a node that still goes by the record refuses what it would, or serves the same.
    ///
    /// # Errors
    /// It was never read, and there is no answer now.
    pub(crate) async fn history_by_record(&self) -> Result<bool, String> {
        let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        let can = self.own_minor.as_ref().is_ok_and(|this| *this >= release);
        if !can || !self.owners.recorded_head() {
            return Ok(false);
        }
        let asked = tokio::time::Instant::now();
        let mut gate = self.history_gate.lock().await;
        if let Some((at, open)) = gate.read
            && at.elapsed() < TTL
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
        match (gate.read, &gate.failed) {
            (Some((_, open)), _) => Ok(open),
            (None, Some((_, why))) => Err(why.clone()),
            (None, None) => Err("no answer".into()),
        }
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

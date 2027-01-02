//! What a node does of the start of an actor, between its restore and its own first code. When
//! each is done, and what must hold before the next, is [`tenure::activate`]'s.

use wasmkeep_cluster::tenure::{self, Activated, Verified};

use super::state::ActorState;
use super::*;
use crate::cluster::{LeaseView, RuntimeTimer, SystemClock};

/// What the actor's own code is given: its database, and where its files are.
type Ready = (ResidentDb, Option<Arc<crate::blobs::Blobs>>, String);

/// An actor whose database is open, and which has run nothing yet in this instance.
pub(super) struct Starting<'a> {
    actor: &'a mut ActorState,
    /// Not here while its replication starts, nor once that or another step failed.
    db: Option<ResidentDb>,
    blobs: Option<Arc<crate::blobs::Blobs>>,
    incarnation: String,
}

impl<'a> Starting<'a> {
    pub(super) fn new(actor: &'a mut ActorState, db: ResidentDb) -> Self {
        Self {
            actor,
            db: Some(db),
            blobs: None,
            incarnation: String::new(),
        }
    }

    /// For the actor's own code, start functions included. `None` never, once activated.
    pub(super) fn started(self, _may_run: Activated) -> Option<Ready> {
        self.db.map(|db| (db, self.blobs, self.incarnation))
    }

    /// The database, for whoever gives the actor up.
    pub(super) fn not_started(self) -> Option<ResidentDb> {
        self.db
    }

    async fn learn_from(&mut self, db: &mut ResidentDb) -> Result<(), String> {
        let actor = &mut *self.actor;
        actor.count_put_back(db).await?;
        // The incarnation this hold's files are under (ADR 0030,
        // section 2), from the restored database: never defaulted
        // from a value that cannot be read.
        self.blobs = actor.blobs();
        self.incarnation = actor.blob_incarnation(db, self.blobs.as_deref()).await?;
        // Read here, not per call (ADR 0049, amendment of 2026-12-22).
        actor.learn_incarnation(db)?;
        match actor.wait_after_restore(db)? {
            None => Ok(()),
            Some(left) => {
                actor.waiting = Some(left);
                Err(super::restore_wait::why(left))
            }
        }
    }
}

impl tenure::Activating for Starting<'_> {
    type Clock = SystemClock;
    type Timer = RuntimeTimer;
    type Error = String;

    /// A failure leaves the connection where it belongs: with the actor, or closed.
    async fn replicate(&mut self) -> Result<(), String> {
        if let Some(db) = self.db.take() {
            self.db = Some(self.actor.start_replication(db).await?);
        }
        Ok(())
    }

    async fn learn(&mut self) -> Result<(), String> {
        let Some(mut db) = self.db.take() else {
            return Ok(());
        };
        let learned = self.learn_from(&mut db).await;
        match learned {
            Ok(()) => self.db = Some(db),
            Err(_) => self.actor.db = Some(db),
        }
        learned
    }

    async fn hold(&mut self) -> Option<Verified<SystemClock, RuntimeTimer>> {
        let slot = self.actor.replica().cloned()?;
        self.actor.cluster.as_ref()?;
        let (lease, waits) = slot.lock().await.unanchored();
        Some(Verified { lease, waits })
    }

    async fn anchor(&mut self, lease: &LeaseView) -> Result<(), String> {
        let Some(cluster) = self.actor.cluster.clone() else {
            return Err("this node is in no cluster".into());
        };
        let anchored = cluster.anchor_hold(&self.actor.address, lease).await;
        let actor = &*self.actor;
        let outcome = if anchored.is_ok() {
            "written"
        } else {
            "failed"
        };
        crate::metrics::anchored(&actor.app_labels, outcome);
        match &anchored {
            Ok(()) => {
                // The record asks for no tail any more, so nothing of an earlier hold
                // is owed from here (`Replica::restore_activation` left it for this).
                cluster.owner_tails.forget(&actor.address);
                tracing::info!(app = %crate::logging::named(&actor.app_name), actor = %crate::logging::actor(&actor.address), "wrote the actor's ownership record again before it runs: a hold before this one was lost, and an upload of it may still land, or its witness may hold a write that was never acknowledged");
            }
            Err(why) => {
                crate::traces::warn!(app = %crate::logging::named(&actor.app_name), actor = %crate::logging::actor(&actor.address), error = %why, "the actor's ownership record could not be written before it runs: the event is not run, and the actor is given up");
            }
        }
        anchored
    }
}

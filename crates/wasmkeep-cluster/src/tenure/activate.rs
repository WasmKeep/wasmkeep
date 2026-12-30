//! From a restored history to the actor's first own code: what must be in the bucket, and in
//! its ownership record, before anybody is told what the hold found (ADR 0068, section 3).

use std::pin::pin;
use std::time::Duration;

#[cfg(madsim)]
use super::Stall;
use super::timer::within;
use super::{LeaseView, Timer};
use crate::hold_cell::{self, NoRewrite};
use crate::lease::{Bucket, Clock};
use crate::node_lease::{Owners, Rewritten};

/// What a node does of the start of an actor that it restored; when, is
/// [`activate`]'s.
pub trait Activating {
    type Clock: Clock;
    type Timer: Timer;
    type Error;

    /// Captures what the database commits from now on, and uploads the first snapshot of an
    /// empty history.
    fn replicate(&mut self) -> impl Future<Output = Result<(), Self::Error>>;

    /// Whatever else has to be known before the actor's own code runs. Tells nobody.
    fn learn(&mut self) -> impl Future<Output = Result<(), Self::Error>>;

    /// The hold. `None`: this node is in no cluster.
    fn hold(&mut self) -> impl Future<Output = Option<Verified<Self::Clock, Self::Timer>>>;

    /// Anchors it ([`Anchors::anchor`]), alone with its record.
    fn anchor(
        &mut self,
        lease: &LeaseView<Self::Clock, Self::Timer>,
    ) -> impl Future<Output = Result<(), String>>;
}

/// A hold whose restore is verified.
#[derive(Debug)]
pub struct Verified<C, T> {
    pub lease: LeaseView<C, T>,
    /// What it restored may be told only once it is anchored, which it is not yet.
    pub waits: bool,
}

/// The actor's own code may run, its start functions included. Only [`activate`] gives it.
#[derive(Debug)]
#[must_use]
pub struct Activated(());

/// Why an actor was not activated. None of its own code may run in this hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotActivated<E> {
    /// Before the hold was to be anchored.
    Failed(E),
    /// It is not anchored.
    NotAnchored(String),
}

/// A deliberately broken variant of [`activate`] and [`Anchors`], for the simulations.
#[cfg(madsim)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ActivateFault {
    /// The real code.
    #[default]
    None,
    /// The actor's code runs before the hold is anchored.
    RunsFirst,
    /// The hold says that it runs the actor before the answer to its anchor.
    SaysSoFirst,
    /// The hold is not asked once more after that answer.
    OpensUnasked,
}

/// Takes a hold whose restore is verified ([`Restores`](super::Restores)) to where its actor
/// may run: replicated, everything known, and anchored if what it restored is not settled.
///
/// In this order, since the anchor names what the bucket has, a first snapshot too, and what
/// was restored is told from the actor's first own code on.
///
/// It waits in each of the four. Dropped at any of them, or failed, the hold has not said
/// that it ran the actor, so its release says no more of the history than it may
/// ([`HoldHead::took`](hold_cell::HoldHead::took)); an anchor on its way is found by that
/// release. Nothing waits between the hold's word and the return.
///
/// # Errors
/// Why nothing of the actor may run in this hold.
pub async fn activate<A: Activating>(on: &mut A) -> Result<Activated, NotActivated<A::Error>> {
    inner(
        on,
        #[cfg(madsim)]
        ActivateFault::None,
    )
    .await
}

/// [`activate`], broken as `fault` says.
///
/// # Errors
/// As [`activate`].
#[cfg(madsim)]
pub async fn activate_with<A: Activating>(
    on: &mut A,
    fault: ActivateFault,
) -> Result<Activated, NotActivated<A::Error>> {
    inner(on, fault).await
}

async fn inner<A: Activating>(
    on: &mut A,
    #[cfg(madsim)] fault: ActivateFault,
) -> Result<Activated, NotActivated<A::Error>> {
    on.replicate().await.map_err(NotActivated::Failed)?;
    on.learn().await.map_err(NotActivated::Failed)?;
    let Some(Verified { lease, waits }) = on.hold().await else {
        return Ok(Activated(()));
    };
    #[cfg(madsim)]
    let waits = waits && fault != ActivateFault::RunsFirst;
    #[cfg(madsim)]
    if fault == ActivateFault::SaysSoFirst {
        lease.activated();
    }
    if waits {
        let anchored = on.anchor(&lease).await;
        anchored.map_err(NotActivated::NotAnchored)?;
    }
    lease.activated();
    Ok(Activated(()))
}

/// Nobody else of this process writes or releases the actor's record while this lives: it is
/// made of what the lock on the actor gave.
#[derive(Debug, Clone, Copy)]
pub struct Alone<'a>(std::marker::PhantomData<&'a ()>);

impl<'a> Alone<'a> {
    pub fn by<G>(_guard: &'a G) -> Self {
        Self(std::marker::PhantomData)
    }
}

/// Writes that anchor a hold (ADR 0068, section 3), each for as long as one attempt of a
/// lease may take.
#[derive(Debug)]
pub struct Anchors<'a, B, O> {
    owners: &'a Owners<B, O>,
    attempt: Duration,
    #[cfg(madsim)]
    fault: ActivateFault,
}

impl<'a, B: Bucket, O: Clock> Anchors<'a, B, O> {
    pub fn new(owners: &'a Owners<B, O>, attempt: Duration) -> Self {
        Self {
            owners,
            attempt,
            #[cfg(madsim)]
            fault: ActivateFault::None,
        }
    }

    /// A simulation's broken variant.
    #[cfg(madsim)]
    #[must_use]
    pub fn with_fault(mut self, fault: ActivateFault) -> Self {
        self.fault = fault;
        self
    }

    /// Anchors what the hold `lease` restored: writes its record once more, with the head
    /// that it verified and its own generation as the stamp, or finds that a second write of
    /// it that names a witness did so. Asked before any guest code runs in the hold. Sent at
    /// most twice, each for a lease attempt: the same bytes on the same version, so a first
    /// one that landed with its answer lost is found, or fails the second.
    ///
    /// It waits for the two writes only. Dropped there, the hold keeps the write as one that
    /// was sent.
    ///
    /// # Errors
    /// Why the hold may run nothing. The write may have landed, or may still: the hold's
    /// release is conditional on the version that the hold knows, and finds it
    /// ([`Owners::release`]). It then stamps the same head with the same generation, so
    /// what landed is never taken back.
    pub async fn anchor<C: Clock, T: Timer>(
        &self,
        lease: &LeaseView<C, T>,
        _alone: Alone<'_>,
    ) -> Result<(), String> {
        let timer = lease.validity.timer();
        let valid = || lease.validity.valid_in(lease.epoch);
        let mut last = Rewritten::NotSent;
        for _ in 0..2 {
            // Nobody else writes this record from here: a write before this one may have
            // ended either way.
            match lease.anchored() {
                None => return Err("the hold ended".into()),
                Some(true) => break,
                Some(false) => {}
            }
            // One recorded and never sent, by a call cut before it, may name a store that
            // was not asked: it goes. One that was sent stays.
            hold_cell::rewrite_dropped(&lease.cell);
            match self.owners.anchoring(&lease.cell, valid) {
                // The attempt before, still without an answer: sent again as it is.
                Ok(_) | Err(NoRewrite::Unresolved) => {}
                Err(why) => return Err(format!("its record cannot be written now: {why:?}")),
            }
            #[cfg(madsim)]
            timer.stalls(Stall::BeforeAnchor).await;
            let until = timer.now() + self.attempt;
            let sent = pin!(self.owners.rewrite(&lease.cell, valid));
            last = within(timer, until, sent)
                .await
                .unwrap_or(Rewritten::Unresolved);
            #[cfg(madsim)]
            timer.stalls(Stall::Anchored).await;
            match last {
                Rewritten::Written | Rewritten::Unresolved => {}
                Rewritten::Superseded => return Err("another node holds the actor".into()),
                Rewritten::NotSent => {
                    hold_cell::rewrite_dropped(&lease.cell);
                    return Err("nothing was sent: this node may not write it now".into());
                }
            }
        }
        #[cfg(madsim)]
        if self.fault == ActivateFault::OpensUnasked && last == Rewritten::Written {
            return Ok(());
        }
        // After the answer, not before it: the hold may have ended, or this node's lease
        // run out, while it was awaited.
        if lease.anchored() != Some(true) {
            return Err(format!("its record was not written: {last:?}"));
        }
        lease
            .acknowledge(None)
            .map_err(|_| "the hold ended while its record was written".to_owned())
    }
}

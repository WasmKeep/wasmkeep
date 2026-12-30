//! What a node does with an actor while it holds it, as one piece of code: the server runs it,
//! and the simulations in `sim/` run the same. What it needs of either comes in through small
//! traits ([`Clock`](crate::lease::Clock), [`Timer`]); it knows no runtime and no store.
//!
//! - [`NodeValidity`]: until when the node's lease is valid, for every hold under it.
//! - [`LeaseView`]: what a hold's own work asks of it, above all whether it may still act.
//! - [`Uploads`]: an object of its own to the history, and what is acknowledged, against a
//!   [`HistoryStore`].
//! - [`Restores`]: what comes before all of it: the actor's history, found and proven, against
//!   a [`Restoring`].
//! - [`activate`]: what is between the two, before the actor's own code runs, against an
//!   [`Activating`]; and the anchor of a hold that is not settled ([`Anchors`]).
//! - [`Releases`]: what comes after all of it, against a [`Releasing`]: the actor given back.
//!
//! No future here is said to be `Send`: it is if the caller's types are, as a server's, and
//! need not be in a simulation. Nothing here blocks: in a simulation that would stop the time.

mod activate;
mod release;
mod restore;
mod signal;
mod timer;
mod upload;
mod validity;
mod view;

#[cfg(madsim)]
pub use activate::{ActivateFault, activate_with};
pub use activate::{Activated, Activating, Alone, Anchors, NotActivated, Verified, activate};
#[cfg(madsim)]
pub use release::ReleaseFault;
pub use release::{Landed, LeaseReturn, ReadBack, Releases, Releasing};
#[cfg(madsim)]
pub use restore::RestoreFault;
pub use restore::{
    Asked, Chain, DISCOVERY, Discovery, Judged, Listings, NotRestored, RestoreNote, Restored,
    Restores, Restoring, Without, judge,
};
pub use signal::{Changes, Closed, Signal};
#[cfg(madsim)]
pub use timer::Stall;
pub use timer::Timer;
#[cfg(madsim)]
pub use upload::UploadFault;
pub use upload::{
    Again, Failure, HistoryStore, NotUploaded, Note, UPLOAD_ATTEMPTS, UPLOAD_BUDGET_IDLES,
    UPLOAD_IDLE, Uploads, budget_for, started_mib,
};
pub use validity::NodeValidity;
#[cfg(madsim)]
pub use validity::ValidityFault;
pub use view::{Cell, LeaseView};

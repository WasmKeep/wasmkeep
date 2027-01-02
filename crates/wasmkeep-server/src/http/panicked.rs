//! A panic while a request is answered is a bug of the host. It is answered,
//! and never silently: uncaught, it ended the connection's task, and the
//! client saw a connection closed without a reply for a request that may have
//! run. An actor's event has a net of its own (its mailbox); this one is
//! around what a connection's task runs itself: the routing, a forward, and
//! the answer's body.

use std::any::Any;
use std::cell::RefCell;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt as _;

use super::*;

thread_local! {
    /// Where the last panic of this thread was, until it is reported. A
    /// panic is caught on the thread it was raised on.
    static AT: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Notes where each panic happens, for the error this node logs when it
/// catches one, and goes on to the hook there was, which prints it as before.
/// For a process to call once, as it starts.
pub fn note_panics() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let at = info.location().map(ToString::to_string);
        // Not while the thread ends: its last panic is nobody's to report.
        let _ = AT.try_with(|noted| {
            if let Ok(mut noted) = noted.try_borrow_mut() {
                *noted = at;
            }
        });
        previous(info);
    }));
}

/// Logs a caught panic as an error: what it said, and where it was if
/// [`note_panics`] was called. `doing`: what it cut.
pub(crate) fn report(panic: &(dyn Any + Send), doing: &'static str) {
    let said = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("(no message)");
    let at = AT.with(|noted| noted.borrow_mut().take());
    let at = at.as_deref().unwrap_or("not noted");
    crate::traces::error!(panic = %crate::logging::text(said), %at, doing, "a bug in wasmkeep: the node panicked, and caught it");
}

/// What `answering` gives, or the answer for a request that a panic cut:
/// `500`, its outcome unknown.
pub(super) fn answered(
    answering: impl Future<Output = Response<HyperOutgoingBody>>,
) -> impl Future<Output = Response<HyperOutgoingBody>> {
    // What a panic leaves half done is this request's alone, and dropped with
    // it; what requests share is behind locks that outlive a panic.
    AssertUnwindSafe(answering)
        .catch_unwind()
        .map(|result| match result {
            Ok(response) => response,
            Err(panic) => {
                report(&*panic, "answering a request");
                crate::cluster::mark_unknown(text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal error; the request may have run\n",
                ))
            }
        })
}

/// Tests: the path of a request that panics as it is answered.
#[cfg(test)]
const PLANTED: &str = "/planted-panic";

#[cfg(test)]
#[allow(clippy::panic)]
pub(super) fn planted<B>(req: &Request<B>) {
    if req.uri().path() == PLANTED {
        panic!("planted while answering {}", req.method());
    }
}

#[cfg(test)]
mod tests;

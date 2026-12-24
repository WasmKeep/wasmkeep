//! An answer whose body fails is never taken for no answer.
//!
//! hyper drops a connection when a response's body gives an error, and with
//! it what it had written and not sent yet: a body that fails as it is first
//! asked for takes the status and the headers with it, and the client sees a
//! connection that closed without a reply. A node's own rules make bodies
//! fail so: one passed on from a node whose certificate stops being live is
//! cut there (`cluster_tls::revocable_body`), and that can be before its
//! first byte.
//!
//! So a body is asked for its first frame before the head is given to hyper
//! ([`begun`]): one that fails then is answered as a request that may have
//! run (`503`, `x-wasmkeep-outcome: unknown`). One that fails later fails
//! only once what was written has gone out ([`Begun`]): the client sees an
//! answer cut short.

use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use http_body::Body as _;

use super::*;

type Frame = http_body::Frame<bytes::Bytes>;

/// `response`, once its body did not fail as it was first asked for. Asked
/// once, never waited for: the head of an answer that streams goes out before
/// its first bytes.
pub(super) async fn begun(response: Response<HyperOutgoingBody>) -> Response<HyperOutgoingBody> {
    // Nothing of these bodies is sent.
    if response.status().is_informational() || response.body().is_end_stream() {
        return response;
    }
    let (head, mut body) = response.into_parts();
    let first = std::future::poll_fn(|cx| {
        Poll::Ready(match Pin::new(&mut body).poll_frame(cx) {
            Poll::Ready(frame) => Some(frame),
            Poll::Pending => None,
        })
    })
    .await;
    if let Some(Some(Err(e))) = &first {
        crate::traces::warn!(error = %e, status = head.status.as_u16(), "an answer was cut before it began");
        return crate::cluster::outcome_unknown("the answer was cut before it began");
    }
    let body = Begun {
        first,
        inner: body,
        failed: None,
    };
    Response::from_parts(head, body.boxed_unsync())
}

/// A body asked for its first frame already. An error is given one poll late:
/// hyper sends what it has written when a body has nothing to give, and only
/// then.
struct Begun {
    first: Option<Option<Result<Frame, wasmtime_wasi_http::Error>>>,
    inner: HyperOutgoingBody,
    failed: Option<wasmtime_wasi_http::Error>,
}

impl http_body::Body for Begun {
    type Data = bytes::Bytes;
    type Error = wasmtime_wasi_http::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame, Self::Error>>> {
        let this = self.get_mut();
        if let Some(e) = this.failed.take() {
            return Poll::Ready(Some(Err(e)));
        }
        let frame = match this.first.take() {
            Some(frame) => frame,
            None => {
                let inner = Pin::new(&mut this.inner);
                let polled = AssertUnwindSafe(|| inner.poll_frame(cx));
                match std::panic::catch_unwind(polled) {
                    Ok(polled) => std::task::ready!(polled),
                    // The head may be out: an answer cut short.
                    Err(panic) => {
                        panicked::report(&*panic, "sending an answer's body");
                        Some(Err(wasmtime_wasi_http::Error::InternalError(Some(
                            "the node panicked".into(),
                        ))))
                    }
                }
            }
        };
        if let Some(Err(e)) = frame {
            this.failed = Some(e);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.failed.is_none()
            && match &self.first {
                Some(None) => true,
                Some(Some(_)) => false,
                None => self.inner.is_end_stream(),
            }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        let rest = self.inner.size_hint();
        let Some(Some(Ok(first))) = &self.first else {
            return rest;
        };
        let first = first.data_ref().map_or(0, |d| d.len() as u64);
        let mut hint = http_body::SizeHint::new();
        hint.set_lower(rest.lower().saturating_add(first));
        if let Some(upper) = rest.upper() {
            hint.set_upper(upper.saturating_add(first));
        }
        hint
    }
}

#[cfg(test)]
mod tests;

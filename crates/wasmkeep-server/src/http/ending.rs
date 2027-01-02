//! A guest's answer ends as a whole one only if the guest ended it.
//!
//! `wasi:http`'s body learns that it is whole from a message the guest's
//! `outgoing-body.finish` sends. When the guest is stopped before that (it
//! trapped, or ran out of its CPU budget or its wall), its store is dropped
//! and the message's sender with it, and the body then gives a normal end: a
//! client, or an actor that called this one, would take the part that went
//! for the whole, with the answer's `200`.
//!
//! So whoever runs the guest holds a [`Run`] for it and says when it ended
//! well. Any other end is marked before the store goes, and the body
//! ([`Answers::answer`]) gives an error in place of its end: the connection
//! breaks off, and a caller's `actors.call` fails.
//!
//! A guest stopped after it finished its answer, and before the last of it
//! was read, breaks it off too: from here the two look the same, and the
//! event did fail.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};

use http_body_util::BodyExt as _;
use hyper::Response;
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

/// A guest that runs to answer one request. Dropped before its store is,
/// however it ends.
pub(crate) struct Run {
    cut: Arc<AtomicBool>,
    well: bool,
}

/// What the answer of a [`Run`] goes through.
#[derive(Clone)]
pub(crate) struct Answers(Arc<AtomicBool>);

impl Run {
    pub(crate) fn begins() -> (Self, Answers) {
        let cut = Arc::new(AtomicBool::new(false));
        let answers = Answers(Arc::clone(&cut));
        (Self { cut, well: false }, answers)
    }

    /// The guest returned: what it did with its answer stands.
    pub(crate) fn ended_well(mut self) {
        self.well = true;
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if !self.well {
            // Before the store's drop closes the body's channel, which a
            // reader sees only after this.
            self.cut.store(true, Ordering::Release);
        }
    }
}

impl Answers {
    /// Whether the guest was stopped.
    pub(crate) fn cut(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// `response`, whose body ends with an error if the guest was stopped.
    pub(crate) fn answer(
        &self,
        response: Response<HyperOutgoingBody>,
    ) -> Response<HyperOutgoingBody> {
        response.map(|inner| {
            Body {
                inner,
                cut: Arc::clone(&self.0),
                ended: false,
            }
            .boxed_unsync()
        })
    }
}

struct Body {
    inner: HyperOutgoingBody,
    cut: Arc<AtomicBool>,
    /// Its end was given: trailers (which only `finish` sends), an error, or
    /// the end itself.
    ended: bool,
}

impl http_body::Body for Body {
    type Data = bytes::Bytes;
    type Error = wasmtime_wasi_http::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<bytes::Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        let frame = ready!(Pin::new(&mut this.inner).poll_frame(cx));
        this.ended = !matches!(&frame, Some(Ok(frame)) if frame.is_data());
        if frame.is_none() && this.cut.load(Ordering::Acquire) {
            return Poll::Ready(Some(Err(wasmtime_wasi_http::Error::InternalError(Some(
                "the guest was stopped before the end of its answer".into(),
            )))));
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.ended || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

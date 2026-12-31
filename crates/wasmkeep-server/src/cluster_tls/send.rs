//! Sending a request to a peer, without waiting for one that was lost.
//!
//! The HTTP client can lose a request: queued for a connection at the
//! moment that connection ends (a peer that refuses this node's
//! certificate ends it right after the client's side of the handshake), it
//! can land in the queue just after the connection's task emptied it. Nobody
//! reads that queue again, and the future that waits for the answer itself
//! keeps it from being dropped, so it waits for ever. [`send`] ends that
//! wait. It does so only on proof that nothing of the request was written:
//! the client drops a request's extensions when it writes its head, before
//! the connection can go, so one whose mark is still there once its
//! connection is gone was never written. Checked in the source of hyper
//! 1.12.0 (`proto/h1`) and hyper-util 0.1.21; to check again when they
//! change.

use std::sync::{Arc, Weak};
use std::time::Duration;

use hyper::body::{Body, Incoming};
use hyper::{Request, Response};
use hyper_util::client::legacy::connect::{CaptureConnection, capture_connection};
use hyper_util::client::legacy::{Client, Error};
use tokio::sync::watch;

use super::{ClusterConnector, ConnectError};

/// How long after its connection ended a request may still get the client's
/// own answer, which says why: it comes at once unless the request is lost.
const LOST_AFTER: Duration = Duration::from_secs(1);

/// Why a peer gave no answer.
#[derive(Debug)]
pub(crate) enum SendError {
    /// What the client reported.
    Client(Error),
    /// The connection ended with the request still unwritten, and the
    /// client did not say so (see the module).
    Lost,
}

impl SendError {
    /// No connection could be opened.
    pub(crate) fn is_connect(&self) -> bool {
        matches!(self, Self::Client(e) if e.is_connect())
    }
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Client(e) => e.fmt(f),
            Self::Lost => f.write_str("the connection ended before the request was written"),
        }
    }
}

impl std::error::Error for SendError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Client(e) => e.source(),
            Self::Lost => None,
        }
    }
}

/// Held by a connection for as long as it exists.
#[derive(Debug)]
pub(crate) struct Alive(watch::Sender<()>);

impl Alive {
    pub(super) fn new() -> Self {
        Self(watch::Sender::new(()))
    }

    pub(super) fn end(&self) -> End {
        End(self.0.subscribe())
    }
}

/// The end of a connection, told to the requests sent on it
/// ([`hyper_util::client::legacy::connect::Connected::extra`]).
#[derive(Debug, Clone)]
pub(super) struct End(watch::Receiver<()>);

/// In a request's extensions until its head is written.
#[derive(Debug, Clone)]
struct Unwritten(#[allow(dead_code)] Arc<()>);

/// Marks `request` as not written yet.
fn mark<B>(request: &mut Request<B>) -> Weak<()> {
    let mark = Arc::new(());
    let seen = Arc::downgrade(&mark);
    request.extensions_mut().insert(Unwritten(mark));
    seen
}

/// Sends `request` and waits for the head of its answer; the caller bounds
/// the wait.
pub(crate) async fn send<B>(
    client: &Client<ClusterConnector, B>,
    mut request: Request<B>,
) -> Result<Response<Incoming>, SendError>
where
    B: Body<Data: Send, Error: Into<ConnectError>> + Send + Unpin + 'static,
{
    let unwritten = mark(&mut request);
    let connection = capture_connection(&mut request);
    unless_lost(client.request(request), &unwritten, connection).await
}

/// `answer`, or [`SendError::Lost`] once its request's connection is gone
/// and the request provably was not written to it.
async fn unless_lost<T>(
    answer: impl Future<Output = Result<T, Error>>,
    unwritten: &Weak<()>,
    connection: CaptureConnection,
) -> Result<T, SendError> {
    tokio::select! {
        biased;
        answer = answer => answer.map_err(SendError::Client),
        () = lost(unwritten, connection) => Err(SendError::Lost),
    }
}

/// Returns once the request is lost; never, if it was written.
async fn lost(unwritten: &Weak<()>, mut connection: CaptureConnection) {
    let end = |c: &CaptureConnection| {
        let mut extras = hyper::http::Extensions::new();
        if let Some(connected) = c.connection_metadata().as_ref() {
            connected.get_extras(&mut extras);
        }
        extras.remove::<End>()
    };
    drop(connection.wait_for_connection_metadata().await);
    while let Some(mut ended) = end(&connection) {
        // Nothing is ever sent: this returns when the connection is dropped.
        while ended.0.changed().await.is_ok() {}
        tokio::time::sleep(LOST_AFTER).await;
        if unwritten.strong_count() == 0 {
            break;
        }
        // Else the client took another connection for it meanwhile.
        if end(&connection).is_some_and(|now| now.0.same_channel(&ended.0)) {
            return;
        }
    }
    std::future::pending().await
}

#[cfg(test)]
mod tests {
    use super::super::ClusterTls;
    use super::*;
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::Method;

    type Sent = (Request<Full<Bytes>>, Weak<()>, CaptureConnection);

    fn request(method: Method, addr: std::net::SocketAddr) -> Sent {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("https://{addr}/"))
            .body(Full::new(Bytes::from("x")))
            .unwrap();
        let unwritten = mark(&mut request);
        let connection = capture_connection(&mut request);
        (request, unwritten, connection)
    }

    /// The connection of a request to a node that refused this node's
    /// certificate, over and done with.
    async fn refused(method: Method) -> CaptureConnection {
        let (b, listener, addr) = super::super::tests::listener("b").await;
        let a = Arc::new(ClusterTls::generate("a", "https://a.test:7443").unwrap());
        super::super::tests::refresh(
            &a,
            &vec![("b".into(), Some(b.advertise().into()), vec![b.pin()])],
        );
        let refusing = super::super::tests::accept_one(&b, listener);
        let client = Client::builder(hyper_util::rt::TokioExecutor::new())
            .build(ClusterConnector::new(Some(a), false));
        let (request, _, connection) = request(method, addr);
        client.request(request).await.unwrap_err();
        refusing.await.unwrap().unwrap_err();
        connection
    }

    /// A request left in the queue of a connection that is gone: the answer
    /// never comes, and the wait keeps the request.
    #[tokio::test]
    async fn a_request_lost_with_its_connection_is_not_waited_for() {
        for method in [Method::GET, Method::POST] {
            let connection = refused(method.clone()).await;
            tokio::time::pause();
            let (queued, unwritten, _) = request(method.clone(), ([127, 0, 0, 1], 1).into());
            let never = async move {
                std::future::pending::<()>().await;
                drop(queued);
                Ok(())
            };
            let answer = tokio::time::timeout(
                crate::cluster::FORWARD_TIMEOUT,
                unless_lost(never, &unwritten, connection),
            )
            .await;
            tokio::time::resume();
            let Ok(Err(e)) = answer else {
                panic!("{method}: no answer within the time of a forward: {answer:?}");
            };
            assert!(matches!(e, SendError::Lost), "{method}: {e:?}");
            assert!(super::super::request_unsent(&e));
        }
    }

    /// One that was written may have run: only the client's own answer
    /// counts, however late.
    #[tokio::test]
    async fn a_request_that_was_written_is_never_called_lost() {
        for method in [Method::GET, Method::POST] {
            let connection = refused(method.clone()).await;
            tokio::time::pause();
            let (written, unwritten, _) = request(method, ([127, 0, 0, 1], 1).into());
            drop(written);
            let late = async {
                tokio::time::sleep(LOST_AFTER * 20).await;
                Ok("late")
            };
            let answer = unless_lost(late, &unwritten, connection).await;
            tokio::time::resume();
            assert_eq!(answer.unwrap(), "late");
        }
    }
}

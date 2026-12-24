#![allow(clippy::unwrap_used)] // test code

use futures_util::StreamExt as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;

fn cut() -> Result<Frame, wasmtime_wasi_http::Error> {
    Err(wasmtime_wasi_http::Error::InternalError(Some("cut".into())))
}

fn data(text: &'static str) -> Result<Frame, wasmtime_wasi_http::Error> {
    Ok(Frame::data(bytes::Bytes::from_static(text.as_bytes())))
}

fn frames(frames: Vec<Result<Frame, wasmtime_wasi_http::Error>>) -> HyperOutgoingBody {
    http_body_util::StreamBody::new(futures_util::stream::iter(frames)).boxed_unsync()
}

/// All a client gets for one request answered with `body`, passed through
/// [`begun`] if `guarded`.
async fn answered(body: HyperOutgoingBody, guarded: bool) -> String {
    let (mut client, server) = tokio::io::duplex(4_096);
    let body = std::sync::Mutex::new(Some(body));
    let service = service_fn(move |_req: Request<Incoming>| {
        let body = body.lock().unwrap().take().unwrap();
        async move {
            let response = Response::new(body);
            Ok::<_, std::convert::Infallible>(if guarded {
                begun(response).await
            } else {
                response
            })
        }
    });
    tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(server), service));
    client
        .write_all(b"POST / HTTP/1.1\r\nHost: t\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    let mut got = String::new();
    client.read_to_string(&mut got).await.unwrap();
    got
}

#[tokio::test]
async fn an_answer_cut_before_it_began_says_that_the_request_may_have_run() {
    let got = answered(frames(vec![cut()]), true).await;
    assert!(got.starts_with("HTTP/1.1 503 "), "{got:?}");
    assert!(got.contains("x-wasmkeep-outcome: unknown\r\n"), "{got:?}");
    assert!(!got.to_lowercase().contains("retry-after"), "{got:?}");
    // What this is for: the client saw a connection close without a reply.
    assert_eq!(answered(frames(vec![cut()]), false).await, "");
}

#[tokio::test]
async fn an_answer_cut_later_is_seen_cut_short() {
    let got = answered(frames(vec![data("one"), cut()]), true).await;
    assert!(got.starts_with("HTTP/1.1 200 "), "{got:?}");
    assert!(got.contains("one"), "{got:?}");
    // No last chunk: not a whole answer.
    assert!(!got.ends_with("0\r\n\r\n"), "{got:?}");
    assert_eq!(answered(frames(vec![data("one"), cut()]), false).await, "");

    // Nothing to give at first: the head goes out, then the cut.
    let slow = futures_util::stream::once(async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        cut()
    });
    let slow = http_body_util::StreamBody::new(slow.boxed()).boxed_unsync();
    let got = answered(slow, true).await;
    assert!(got.starts_with("HTTP/1.1 200 "), "{got:?}");
    assert!(!got.ends_with("0\r\n\r\n"), "{got:?}");
}

#[tokio::test]
async fn a_whole_answer_is_passed_on_as_it_is() {
    let full = |text: &'static str| {
        Full::new(bytes::Bytes::from_static(text.as_bytes()))
            .map_err(|never| match never {})
            .boxed_unsync()
    };
    for body in [full("all of it"), full("")] {
        let hint = body.size_hint().exact().unwrap();
        let got = answered(body, true).await;
        assert!(
            got.contains(&format!("content-length: {hint}\r\n")),
            "{got:?}"
        );
        assert!(got.ends_with(if hint == 0 { "\r\n\r\n" } else { "all of it" }));
    }
    let got = answered(frames(vec![data("one"), data("two")]), true).await;
    assert!(got.contains("one") && got.contains("two"), "{got:?}");
    assert!(got.ends_with("0\r\n\r\n"), "{got:?}");
}

/// A body that panics once its first bytes are out is an answer cut short,
/// not a task that ends with what it had written.
#[tokio::test]
async fn a_body_that_panics_later_is_seen_cut_short() {
    let bad = futures_util::stream::iter([1, 2]).map(|n| {
        assert!(n == 1, "planted in a body");
        data("one")
    });
    let bad = http_body_util::StreamBody::new(bad).boxed_unsync();
    let got = answered(bad, true).await;
    assert!(
        got.starts_with("HTTP/1.1 200 ") && got.contains("one"),
        "{got:?}"
    );
    assert!(!got.ends_with("0\r\n\r\n"), "{got:?}");
}

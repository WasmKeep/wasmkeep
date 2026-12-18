//! The scale benches' client (`benches/support/scale.rs`): how `post_all`,
//! which grows a bench's population, treats a refusal. A 503 that carries
//! `Retry-After` (a node refusing admission before the event ran, such as
//! "actor capacity unavailable") is retried after the time it names; any
//! other answer that is not a 200, a 500 above all, fails the bench.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Mutex};

#[path = "../benches/support/scale.rs"]
mod scale;

/// Answers every request on one connection with the next of `answers` (a
/// status and an optional `Retry-After`), then 200s; returns its address
/// and the paths it was sent, in order.
fn server(answers: Vec<(u16, Option<&'static str>)>) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        let mut answers = answers.into_iter();
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut buf = Vec::new();
            let mut chunk = [0; 1024];
            while let Ok(n) = stream.read(&mut chunk) {
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                while let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                    buf.drain(..end + 4);
                    let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                    log.lock().unwrap().push(path);
                    let (status, retry) = answers.next().unwrap_or((200, None));
                    let retry = retry.map_or(String::new(), |r| format!("retry-after: {r}\r\n"));
                    let body = "x\n";
                    let response = format!(
                        "HTTP/1.1 {status} X\r\n{retry}content-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if stream.write_all(response.as_bytes()).is_err() {
                        break;
                    }
                }
            }
        }
    });
    (addr, seen)
}

#[test]
fn a_503_with_retry_after_is_sent_again() {
    let (addr, seen) = server(vec![(503, Some("0")), (503, Some("0"))]);
    scale::post_all(addr, 1, 1, |i| format!("/actor/t/a{i}/alarm?at=1"));
    assert_eq!(
        *seen.lock().unwrap(),
        ["/actor/t/a0/alarm?at=1"; 3],
        "two refusals, then the 200"
    );
}

#[test]
fn a_500_fails_at_once() {
    let (addr, seen) = server(vec![(500, None)]);
    let failed = std::panic::catch_unwind(|| {
        scale::post_all(addr, 1, 1, |i| format!("/actor/t/a{i}/alarm?at=1"));
    });
    assert!(failed.is_err(), "a 500 must fail the bench");
    assert_eq!(seen.lock().unwrap().len(), 1, "a 500 is never sent again");
}

#[test]
fn a_500_with_retry_after_fails_too() {
    let (addr, seen) = server(vec![(500, Some("0"))]);
    let failed = std::panic::catch_unwind(|| {
        scale::post_all(addr, 1, 1, |i| format!("/actor/t/a{i}/alarm?at=1"));
    });
    assert!(failed.is_err(), "only a 503 is retried");
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn waiting_for_a_node_stops_at_a_500() {
    let (addr, seen) = server(vec![(503, None), (500, None)]);
    let failed = std::panic::catch_unwind(|| {
        scale::Client::until_ok(addr, "GET", "/actor/t/a0/alarm", std::time::Duration::ZERO);
    });
    assert!(failed.is_err(), "a 500 is not waited out");
    assert_eq!(seen.lock().unwrap().len(), 2, "the 503 is, once");
}

#[test]
fn a_503_without_retry_after_fails() {
    let (addr, seen) = server(vec![(503, None)]);
    let failed = std::panic::catch_unwind(|| {
        scale::post_all(addr, 1, 1, |i| format!("/actor/t/a{i}/alarm?at=1"));
    });
    assert!(failed.is_err(), "a 503 that asks for no retry fails");
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#![allow(clippy::unwrap_used)] // test code

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;

/// A log writer into memory.
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A panic in the connection's own task, on a node's real connection: the
/// client is told that its request may have run, the log says what panicked
/// and where, and the connection answers the next request.
#[tokio::test]
async fn a_request_whose_answer_panics_is_told_that_it_may_have_run() {
    note_panics();
    let logs = Logs::default();
    let writer = logs.clone();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish(),
    );
    let (mut client, server) = tokio::io::duplex(8_192);
    let (_keep, stop) = tokio::sync::watch::channel(false);
    let served = tokio::spawn(serve_connection(
        stall::WriteIdle::new(server, Duration::from_secs(30)),
        Served::One(App::default()),
        Arrival::Plain,
        Duration::from_secs(30),
        stop,
        "127.0.0.1:1".parse().unwrap(),
    ));
    client
        .write_all(
            format!(
                "POST {PLANTED} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n\
                 GET {HEALTH_PATH} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut got = String::new();
    client.read_to_string(&mut got).await.unwrap();
    let (first, second) = got.split_at(got.rfind("HTTP/1.1 ").unwrap());
    assert!(first.starts_with("HTTP/1.1 500 "), "{got:?}");
    assert!(first.contains("x-wasmkeep-outcome: unknown\r\n"), "{got:?}");
    assert!(!first.to_lowercase().contains("retry-after"), "{got:?}");
    assert!(first.ends_with("the request may have run\n"), "{got:?}");
    // What panicked is the log's to say, not the client's.
    assert!(!first.contains("planted"), "{got:?}");
    assert!(second.starts_with("HTTP/1.1 200 "), "{got:?}");
    served.await.unwrap();

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let line: Vec<_> = logs.lines().filter(|l| l.contains("panicked")).collect();
    assert_eq!(line.len(), 1, "{logs}");
    assert!(line[0].contains("ERROR"), "{logs}");
    assert!(line[0].contains("planted while answering POST"), "{logs}");
    assert!(line[0].contains("src/http/panicked.rs:"), "{logs}");
}

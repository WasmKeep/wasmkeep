//! What a server says goes to the log, not to the guest, and no secret with it.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use wasmkeep_wit::wasmkeep::connect::postgres::Error;
use wasmkeep_wit::wasmkeep::connect::types::ConnectError;

use super::super::pg_tx::EventTransactions;
use super::super::policy::ConnectPolicy;
use super::super::{CONNECT_FAILED, Failure};
use super::support::*;

/// #608: a server's error text never reaches the guest, which gets the
/// SQLSTATE and the node's text; the text goes to the node's log, with
/// the app and the binding.
#[tokio::test(flavor = "current_thread")]
async fn a_servers_error_text_goes_to_the_log_not_the_guest() {
    let s = server(Mode::LateError).await;
    // A password the text does not quote: one it quotes is replaced
    // (`the_bindings_password_is_replaced_in_a_logged_server_text`).
    let url = format!(
        "postgres://user:unquoted@{}:{}/db?sslmode=disable",
        s.addr.ip(),
        s.addr.port()
    );
    let c = connectors_for(opened(s.addr), &url, 2);
    let (e, logs) = logged(c.call("c", far(), "main", select(), None)).await;
    let wasmkeep_wit::wasmkeep::connect::postgres::Error::Sql(e) = e.unwrap_err().into_wit() else {
        panic!("not a SQL error");
    };
    assert_eq!(e.sqlstate, "23503");
    assert_eq!(e.detail, None);
    assert_eq!(
        e.message,
        "foreign key violation (integrity constraint violation); the server's text is in the \
         node's log"
    );
    let line = logs
        .lines()
        .find(|l| l.contains("the server answered an error"))
        .unwrap_or_else(|| panic!("no line: {logs}"));
    // Field names may come with colour codes: the values are checked.
    for part in [REFLECTED, "\"23503\"", "\"main\""] {
        assert!(line.contains(part), "{part}: {line}");
    }
    // Nor in the failure's own `Debug`, which a log line could print, nor
    // as `into_connect` passes it (a transaction's own error).
    let f = c
        .call("c", far(), "main", select(), None)
        .await
        .unwrap_err();
    assert!(!format!("{f:?}").contains(REFLECTED), "{f:?}");
    let e = f.into_connect();
    assert!(!format!("{e:?}").contains(REFLECTED), "{e:?}");
}

/// #608 (review): a server error that quotes the binding's own password
/// (a guest's `SELECT` of it in a cast) has it replaced before the node
/// logs the text.
#[tokio::test]
async fn the_bindings_password_is_replaced_in_a_logged_server_text() {
    let s = server(Mode::LateError).await;
    let url = format!(
        "postgres://user:{REFLECTED}@{}:{}/db?sslmode=disable",
        s.addr.ip(),
        s.addr.port()
    );
    let c = connectors_for(opened(s.addr), &url, 2);
    let (e, logs) = logged(c.call("c", far(), "main", select(), None)).await;
    assert!(e.is_err());
    let line = logs
        .lines()
        .find(|l| l.contains("the server answered an error"))
        .unwrap_or_else(|| panic!("no line: {logs}"));
    assert!(!line.contains(REFLECTED), "{line}");
    assert!(line.contains("deferred password=<password>"), "{line}");
}

/// #608 (review): a transaction's error is checked against the password
/// of the pool it runs on, which a rotation retired, not the binding's
/// new one.
#[tokio::test]
async fn a_retired_pools_error_has_its_own_password_replaced() {
    let s = server(Mode::LateError).await;
    let b = server(Mode::Answer).await;
    let url = |password: &str, addr: SocketAddr| {
        format!(
            "postgres://user:{password}@{}:{}/db?sslmode=disable",
            addr.ip(),
            addr.port()
        )
    };
    let c = sealed_tx(
        "rotated-password",
        opening(&[s.addr, b.addr]),
        &url(REFLECTED, s.addr),
        5_000,
    );
    let mut ev = EventTransactions::default();
    let tx = begun(&mut ev, &c).await;
    c.set_sealed(BTreeMap::from([(
        "main".to_owned(),
        url("the-new-password", b.addr),
    )]));
    // The new pool, on the new URL.
    c.call("c", far(), "main", select(), None).await.unwrap();
    let (e, logs) = logged(tx.run(far(), tx_insert(1), None)).await;
    assert!(e.is_err());
    let line = logs
        .lines()
        .find(|l| l.contains("the server answered an error"))
        .unwrap_or_else(|| panic!("no line: {logs}"));
    assert!(!line.contains(REFLECTED), "{line}");
    assert!(line.contains("deferred password=<password>"), "{line}");
}

/// #608 (review): a guest chooses a server error's text (`SELECT
/// '<4 KiB>'::int`) and one event can fail many calls, so the node's lines
/// of that text are budgeted, per app and per process, with a count of
/// those dropped, and cut at [`crate::guest_log::MAX_LINE`] bytes once
/// escaped.
#[tokio::test(flavor = "current_thread")]
async fn server_error_lines_are_budgeted_and_cut_after_escaping() {
    let clock = crate::guest_log::stop_clock();
    let c = connectors_for(opened(dead(1)), &plain_url(dead(1)), 2);
    // A control character takes six bytes escaped (`\u0001`).
    let f = Failure::Sql(super::super::PgError::postgres(
        "22P02",
        &"\u{1}".repeat(4000),
        None,
    ));
    let ((), logs) = logged(async {
        for _ in 0..1_000 {
            c.log_server_error(&f, "main");
        }
    })
    .await;
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("the server answered an error"))
        .collect();
    let burst = 2 * super::super::server_error::APP_RATE as usize;
    assert_eq!(
        lines.len(),
        burst,
        "the stopped clock must not refill the burst"
    );
    for line in &lines {
        let escaped = line.matches("\\u0001").count() * 6;
        assert!(
            escaped > crate::guest_log::MAX_LINE - 12 && escaped <= crate::guest_log::MAX_LINE,
            "{escaped} bytes of escapes"
        );
    }
    // Once the budget refills, the next line says how many were dropped.
    clock.advance(Duration::from_millis(200));
    let ((), logs) = logged(async { c.log_server_error(&f, "main") }).await;
    let dropped = 1_000 - lines.len();
    assert!(
        logs.contains("not logged: over the rate") && logs.contains(&dropped.to_string()),
        "{logs}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn the_url_is_in_no_log_line_metric_or_error() {
    const USER: &str = "sentineluser7c1";
    const PASSWORD: &str = "sentinelpass9f2";
    const HOST: &str = "sentinelhost4b8.test";
    const DATABASE: &str = "sentineldb3e5";
    const HOST2: &str = "sentinelalt6d1.test";
    let sentinels = [USER, PASSWORD, HOST, HOST2, DATABASE];
    let mut errors = Vec::new();
    let mut logs = String::new();
    // A name that resolves to an address the policy refuses, one that
    // answers with an authentication the host will not give, and one with
    // a URL the host refuses to open.
    for (mode, opened_range) in [
        (Mode::Answer, false),
        (Mode::Cleartext, true),
        (Mode::Stall, true),
    ] {
        let s = server(mode).await;
        let port = s.addr.port();
        let policy = if opened_range {
            opened(s.addr)
        } else {
            ConnectPolicy::default()
        }
        .resolving_with(move |_, _| Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]));
        let url = format!("postgres://{USER}:{PASSWORD}@{HOST}:{port}/{DATABASE}?sslmode=disable");
        let c = connectors_for(policy, &url, 2);
        let (result, text) = logged(c.call("c", far(), "main", select(), Some(300))).await;
        errors.push(format!("{:?}", result.as_ref().unwrap_err()));
        errors.push(format!("{:?}", result.unwrap_err().into_wit()));
        errors.push(format!("{c:?}"));
        logs.push_str(&text);
    }
    let bad = connectors_for(
        ConnectPolicy::default(),
        &format!("postgres://{USER}:{PASSWORD}@{HOST}/{DATABASE}?options=-c"),
        2,
    );
    let (result, text) = logged(bad.call("c", far(), "main", select(), None)).await;
    errors.push(format!("{:?}", result.unwrap_err()));
    logs.push_str(&text);
    // A list of hosts: the first refuses the connection, the second is
    // refused by the policy. Neither name is told.
    let s = server(Mode::Answer).await;
    let held = closed_port().await;
    let (port, down) = (s.addr.port(), held.port());
    let policy = ConnectPolicy::allowing(vec![format!("127.0.0.1:{down}").parse().unwrap()])
        .resolving_with(move |_, p| Ok(vec![SocketAddr::from(([127, 0, 0, 1], p))]));
    let listed = connectors_for(
        policy,
        &format!(
            "postgres://{USER}:{PASSWORD}@{HOST}:{down},{HOST2}:{port}/{DATABASE}?sslmode=disable"
        ),
        2,
    );
    let (result, text) = logged(listed.call("c", far(), "main", select(), None)).await;
    errors.push(format!("{:?}", result.unwrap_err()));
    errors.push(format!("{listed:?}"));
    logs.push_str(&text);
    let metrics = crate::metrics::render(crate::metrics::Gauges::default());
    for sentinel in sentinels {
        assert!(!logs.contains(sentinel), "{sentinel} logged:\n{logs}");
        assert!(!metrics.contains(sentinel), "{sentinel} in the metrics");
        for e in &errors {
            assert!(!e.contains(sentinel), "{sentinel} in {e}");
        }
    }
    // The failures were seen: logged by binding and cause, counted.
    assert!(
        logs.contains("connection main could not be opened"),
        "{logs}"
    );
    assert!(metrics.contains("wasmkeep_connect_connects_total"));
    let wit = Failure::Unavailable(CONNECT_FAILED.into()).into_wit();
    assert!(matches!(
        wit,
        Error::Connect(ConnectError::Unavailable(m)) if m == CONNECT_FAILED
    ));
}

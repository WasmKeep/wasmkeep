//! A Redis binding: what its server says goes to the log, not to the guest.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::TcpListener;

use super::super::pool::{AppConnectors, Work};
use super::support::*;

/// The binding's password [`reflecting_redis`] quotes in its errors.
const REDIS_PW: &str = "redis-reflected-pw-71c";

/// Text [`reflecting_redis`] quotes besides the password: the operator's.
const REDIS_OTHER: &str = "other-secret-3d9";

/// A Redis that quotes the binding's password, and more, in every error
/// it answers: a whole reply (`GET`), an error inside an array
/// (`LRANGE`), a command refused while queueing (`BAD`) and one failing
/// inside `EXEC` (`GET` again).
fn reflecting_redis(listener: TcpListener) {
    let said = format!("pw={REDIS_PW} host=10.0.0.7 other={REDIS_OTHER}");
    let mut queued: Option<Vec<Vec<u8>>> = None;
    redis_answering(listener, move |args: &[Vec<u8>]| {
        let first = args[0].to_ascii_uppercase();
        let error = |word: &str| format!("-{word} {said}\r\n").into_bytes();
        if let Some(block) = queued.as_mut()
            && first != b"EXEC"
        {
            block.push(first.clone());
            return if first == b"BAD" {
                error("ERR unknown command")
            } else {
                b"+QUEUED\r\n".to_vec()
            };
        }
        match first.as_slice() {
            b"MIGRATE" | b"CLUSTER" => {
                b"-NOPERM User u has no permissions to run the 'migrate' command\r\n".to_vec()
            }
            b"GET" => error("WRONGTYPE"),
            b"LRANGE" => {
                let mut out = b"*2\r\n:1\r\n".to_vec();
                out.extend(error("ERR inner"));
                out
            }
            b"MULTI" => {
                queued = Some(Vec::new());
                b"+OK\r\n".to_vec()
            }
            b"EXEC" => {
                let block = queued.take().unwrap_or_default();
                if block.iter().any(|c| c == b"BAD") {
                    return error("EXECABORT Transaction discarded");
                }
                let mut out = format!("*{}\r\n", block.len()).into_bytes();
                for c in &block {
                    out.extend(if c == b"GET" {
                        error("WRONGTYPE")
                    } else {
                        b"+OK\r\n".to_vec()
                    });
                }
                out
            }
            _ => b"+OK\r\n".to_vec(),
        }
    });
}

/// Connectors whose binding `main` is a Redis at `addr`, with `password`,
/// under caps of `nodes` and `bytes`.
fn redis_connectors(
    app: &str,
    addr: SocketAddr,
    password: &str,
    (nodes, bytes): (u64, u64),
) -> AppConnectors {
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", app),
        opened(addr),
        BTreeMap::new(),
    );
    let mut b = binding(2, &["c"]);
    b.kind = "redis".into();
    b.max_rows = nodes;
    b.max_bytes = bytes;
    c.set_bindings(BTreeMap::from([("main".to_owned(), b)]));
    let auth = if password.is_empty() {
        String::new()
    } else {
        format!(":{password}@")
    };
    c.set_sealed(BTreeMap::from([(
        "main".to_owned(),
        format!("redis://{auth}{}:{}", addr.ip(), addr.port()),
    )]));
    c
}

fn redis_args(words: &[&str]) -> Vec<Vec<u8>> {
    words.iter().map(|w| w.as_bytes().to_vec()).collect()
}

/// #808: no text a Redis server writes into an error reaches the guest,
/// wherever the error is: `command`'s `server` error, a `pipeline`'s or
/// an `atomic`'s result, an error inside a reply's array, an `atomic`
/// refused while queueing. The guest gets the error's first word and the
/// node's text; the server's text goes to the node's log, the binding's
/// password replaced.
#[tokio::test(flavor = "current_thread")]
async fn a_redis_servers_error_text_goes_to_the_log_not_the_guest() {
    use wasmkeep_wit::wasmkeep::connect::redis as wit_redis;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    reflecting_redis(listener);
    let c = redis_connectors("redis-reflect", addr, REDIS_PW, (100, 1 << 16));
    let clean = |what: &str, text: &str| {
        assert!(
            !text.contains(REDIS_PW) && !text.contains(REDIS_OTHER) && !text.contains("10.0.0.7"),
            "{what}: {text}"
        );
    };
    let run = |work: Work| c.call("c", far(), "main", work, None);
    let (got, logs) = logged(async {
        let command = run(Work::Command(redis_args(&["GET", "k"]))).await;
        let piped = run(Work::Pipeline(vec![
            redis_args(&["GET", "k"]),
            redis_args(&["SET", "k", "v"]),
        ]))
        .await;
        let nested = run(Work::Command(redis_args(&["LRANGE", "k", "0", "-1"]))).await;
        let block = run(Work::Atomic(vec![
            redis_args(&["SET", "k", "v"]),
            redis_args(&["GET", "k"]),
        ]))
        .await;
        let refused = run(Work::Atomic(vec![
            redis_args(&["SET", "k", "v"]),
            redis_args(&["BAD"]),
        ]))
        .await;
        (command, piped, nested, block, refused)
    })
    .await;
    let (command, piped, nested, block, refused) = got;
    // `command`: the `server` error, its word kept.
    let f = command.unwrap_err();
    clean("command's failure", &format!("{f:?}"));
    let wit_redis::Error::Server(e) = f.into_redis() else {
        panic!("not a server error");
    };
    clean("command", &e);
    assert!(e.starts_with("WRONGTYPE "), "{e}");
    assert!(e.ends_with("the server's text is in the node's log"), "{e}");
    // A pipeline's and a block's own results.
    let piped = super::super::replies(piped.unwrap());
    let e = piped[0].as_ref().unwrap_err();
    clean("pipeline", e);
    assert!(e.starts_with("WRONGTYPE "), "{e}");
    let block = super::super::replies(block.unwrap());
    let e = block[1].as_ref().unwrap_err();
    clean("atomic", e);
    assert!(e.starts_with("WRONGTYPE "), "{e}");
    // An error inside an array.
    let nested = super::super::reply(nested.unwrap());
    let Some(wit_redis::Node::Error(e)) = nested.nodes.get(2) else {
        panic!("{nested:?}");
    };
    clean("nested", e);
    assert!(e.starts_with("ERR "), "{e}");
    // A block refused while queueing: the node's text, the word kept.
    let e = format!("{:?}", refused.unwrap_err().into_connect());
    clean("refused block", &e);
    assert!(
        e.contains("NotAllowed") && e.contains("command 1 was refused while queueing: ERR "),
        "{e}"
    );
    // The log has each text, with the app and the binding, the password
    // replaced.
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("the server answered an error"))
        .collect();
    assert_eq!(lines.len(), 5, "{logs}");
    for line in &lines {
        assert!(!line.contains(REDIS_PW), "{line}");
        assert!(
            line.contains("pw=<password>")
                && line.contains(REDIS_OTHER)
                && line.contains("\"main\""),
            "{line}"
        );
    }
    assert!(lines.iter().any(|l| l.contains("WRONGTYPE")), "{logs}");
}

/// #808: a guest chooses much of a Redis error's text (`GET` on a key it
/// filled, a script's `error_reply`) and one pipeline can answer a
/// hundred errors, so the node's lines of it go through the same budget
/// as SQL's: per app and per process, a count of those dropped, each cut
/// at [`crate::guest_log::MAX_LINE`] bytes once escaped.
#[tokio::test(flavor = "current_thread")]
async fn redis_error_lines_go_through_the_log_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // A control character takes six bytes escaped (`\u0001`).
    let text = format!("-ERR {}\r\n", "\u{1}".repeat(4000)).into_bytes();
    redis_answering(listener, move |args: &[Vec<u8>]| {
        if args[0].eq_ignore_ascii_case(b"GET") {
            text.clone()
        } else if args[0].eq_ignore_ascii_case(b"PING") {
            b"+PONG\r\n".to_vec()
        } else {
            b"+OK\r\n".to_vec()
        }
    });
    let c = redis_connectors("redis-budget", addr, "", (1_000, 1 << 20));
    let pipeline = || Work::Pipeline((0..100).map(|_| redis_args(&["GET", "k"])).collect());
    let started = std::time::Instant::now();
    let (answers, logs) = logged(async {
        let mut answers = Vec::new();
        for _ in 0..10 {
            answers.push(c.call("c", far(), "main", pipeline(), None).await);
        }
        answers
    })
    .await;
    for a in answers {
        for r in super::super::replies(a.unwrap()) {
            let e = r.unwrap_err();
            assert!(!e.contains('\u{1}'), "{e:?}");
        }
    }
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("the server answered an error"))
        .collect();
    // The burst, and what the rate refilled while the calls ran.
    let refilled =
        started.elapsed().as_secs_f64() * f64::from(super::super::server_error::APP_RATE);
    let burst = 2 * super::super::server_error::APP_RATE as usize + refilled.ceil() as usize;
    assert!(
        !lines.is_empty() && lines.len() <= burst + 1,
        "{} lines of 1000",
        lines.len()
    );
    for line in &lines {
        let escaped = line.matches("\\u0001").count() * 6;
        assert!(
            escaped > crate::guest_log::MAX_LINE - 12 && escaped <= crate::guest_log::MAX_LINE,
            "{escaped} bytes of escapes"
        );
    }
    // Once the budget refills, the next line says how many were dropped
    // since the last count: every text is logged or counted.
    std::thread::sleep(Duration::from_millis(200));
    let single = Work::Command(redis_args(&["GET", "k"]));
    let (_, last) = logged(c.call("c", far(), "main", single, None)).await;
    assert!(last.contains("not logged: over the rate"), "{last}");
    let counted: usize = [logs.as_str(), last.as_str()]
        .iter()
        .flat_map(|l| l.lines())
        .filter(|l| l.contains("not logged: over the rate"))
        .map(|l| {
            // `connection main: <n> server error texts not logged` (field
            // names may come with colour codes; the message does not).
            let n = l.split("connection main: ").nth(1).unwrap();
            n.split(' ').next().unwrap().parse::<usize>().unwrap()
        })
        .sum();
    assert_eq!(counted, 1_000 - lines.len(), "{last}");
}

//! Each app has one node at a time. The outside provider outlives every death.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use wasmkeep_sdk::test_kit::{After, Before, Moment, Project, TestApp, every_death};

const ORDER: &str = "/actor/app/main/orders/one";

#[derive(Default)]
struct Ledger {
    calls: Vec<(String, Vec<u8>)>,
    paid: BTreeSet<String>,
}

// A crash can also leave a partial request. Ignore it.
fn read(stream: &TcpStream) -> Option<(String, Vec<u8>)> {
    let mut reader = BufReader::new(stream);
    let mut lines = reader.by_ref().lines();
    lines.next()?.ok()?.strip_prefix("POST ")?;
    let mut length = None;
    let mut key = String::new();
    for line in lines {
        let line = line.ok()?;
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            length = value.trim().parse().ok();
        }
        if name.eq_ignore_ascii_case("idempotency-key") {
            key = value.trim().to_owned();
        }
    }
    let mut body = vec![0; length?];
    reader.read_exact(&mut body).ok()?;
    Some((key, body))
}

fn provider() -> (Project, Arc<Mutex<Ledger>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/pay", listener.local_addr().unwrap());
    let ledger = Arc::new(Mutex::new(Ledger::default()));
    let server = ledger.clone();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let Some((key, body)) = read(&stream) else {
                continue;
            };
            let mut db = server.lock().unwrap();
            db.calls.push((key.clone(), body));
            if db.paid.insert(key) {
                // Drop the first answer after charging. Only a retry gets a receipt.
                continue;
            }
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\npaid"
            );
        }
    });
    (
        Project::at(".")
            .value("PROVIDER_URL", &url)
            .serve(&["--allow-outbound", "127.0.0.1"]),
        ledger,
    )
}

// A call through the app can also lose its answer on the way back from
// the engine. The app maps that call error to 502.
fn post(app: &TestApp, suffix: &str) -> u16 {
    let started = Instant::now();
    loop {
        let answer = app
            .post(&format!("{ORDER}{suffix}"))
            .body("tea")
            .send_until_answered();
        if !matches!(answer.status(), 502 | 503) {
            return answer.status();
        }
        assert!(started.elapsed() < Duration::from_secs(30), "{answer:?}");
        thread::sleep(Duration::from_millis(50));
    }
}

fn until(app: &TestApp, wanted: &str) -> String {
    if wanted == "deleted" {
        thread::sleep(Duration::from_secs(60));
    }
    let started = Instant::now();
    let mut positions = 0;
    loop {
        let answer = app.get(ORDER).send_until_answered();
        let text = answer.text();
        match answer.status() {
            200 => {
                // Every successful status read also checks the actual host alarm.
                let n: usize = text
                    .lines()
                    .find_map(|l| l.strip_prefix("positions: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                assert!(n >= positions && n <= 4, "{text}");
                positions = n;
                if wanted != "deleted" && text.contains(wanted) {
                    return text;
                }
                assert!(!text.contains("state: failed"), "{text}");
            }
            404 if wanted == "deleted" => return text,
            502 | 503 => {}
            _ => panic!("{answer:?}"),
        }
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "waiting for {wanted}, last answer {text}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn start(app: &TestApp) {
    assert_eq!(post(app, ""), 200);
    let waiting = until(app, "waiting_for: approved");
    assert!(
        waiting.contains("positions: 2\n") && waiting.contains("wake_at: "),
        "{waiting}"
    );
}

#[test]
fn each_save_and_a_lost_payment_reply() {
    let (project, provider) = provider();
    every_death(project, |app| {
        *provider.lock().unwrap() = Ledger::default();
        start(app);
        // Retrying after a lost acknowledgement can find an already finished run.
        assert!(matches!(post(app, "/approve"), 200 | 409));
        assert_eq!(
            until(app, "state: completed"),
            "state: completed\npositions: 4\noutput: shipped paid\n"
        );
        assert_eq!(post(app, ""), 200);
        let db = provider.lock().unwrap();
        assert!(db.calls.len() >= 2);
        assert_eq!(db.paid.len(), 1);
        let key = db.paid.first().unwrap();
        assert!(key.ends_with("-2") && key.len() == 34, "{key}");
        for (sent, body) in &db.calls {
            assert_eq!(sent, key);
            assert_eq!(body, b"tea");
        }
    });
}

fn cancel(app: &TestApp) {
    start(app);
    assert_eq!(post(app, "/cancel"), 200);
    assert_eq!(
        until(app, "state: cancelled"),
        "state: cancelled\npositions: 2\n"
    );
}

#[test]
fn cancellation_at_every_save() {
    let (project, provider) = provider();
    every_death(project.value("RETENTION_MS", "60000"), |app| {
        cancel(app);
        assert!(provider.lock().unwrap().calls.is_empty());
    });
}

#[test]
fn expiry_at_every_save() {
    let (project, provider) = provider();
    // Expiry durably deletes the handler, then the engine. Overlap retention
    // in independent apps so one alarm can't race another for the armed death.
    thread::scope(|scope| {
        for actor in ["order-steps/one", "orders/one"] {
            for moment in [Moment::from(Before::Save(actor)), After::Save(actor).into()] {
                let project = project.clone().value("RETENTION_MS", "60000");
                scope.spawn(move || {
                    let app = TestApp::start(project);
                    cancel(&app);
                    app.node_dies(moment);
                    until(&app, "deleted");
                    assert_eq!(app.deaths(), 1, "{moment:?}");
                });
            }
        }
    });
    assert!(provider.lock().unwrap().calls.is_empty());
}

#[test]
fn a_new_run_under_the_same_name_pays_with_a_fresh_key() {
    let (project, provider) = provider();
    let app = TestApp::start(project.value("RETENTION_MS", "60000"));
    let too_big = app.post(ORDER).body(vec![0; 65_537]).send_until_answered();
    // The example client wraps Error::Refused in its own 502.
    assert!(too_big.text().contains("refused (413)"), "{too_big:?}");
    assert_eq!(app.get(ORDER).send_until_answered().status(), 404);
    for charges in 1..=2 {
        start(&app);
        assert_eq!(post(&app, "/approve"), 200);
        until(&app, "state: completed");
        assert_eq!(provider.lock().unwrap().paid.len(), charges);
        until(&app, "deleted");
    }
}

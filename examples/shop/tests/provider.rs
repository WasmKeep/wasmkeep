//! A provider on loopback. Its ledger survives the death of the shop's node.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use wasmkeep_sdk::test_kit::{Project, TestApp, every_death};

const ORDER: &str = "tea, 500 CAD cents";
const PAY: &str = "/actor/shop/order-7/pay";
const HOOK: &str = "/actor/shop/inbox/webhook";
const EVENT: &str = "{ \"id\": \"e1\", \"type\": \"paid\" }\n";
// HMAC-SHA256 with the test secret, including the space and final newline.
const SIGNATURE: &str = "sha256=cbd79e16609fd0616bf75d61ae448a4debdbf1278ee6900e03c7ba7d94c05edf";

struct Call {
    path: String,
    key: String,
    body: String,
    at: Instant,
}

// fetch supplies Content-Length. A node can die partway through the request.
fn read_call(stream: &TcpStream) -> Option<Call> {
    let mut reader = BufReader::new(stream);
    let mut lines = reader.by_ref().lines();
    let line = lines.next()?.ok()?;
    let path = line
        .strip_prefix("POST ")?
        .split_whitespace()
        .next()?
        .to_owned();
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
        } else if name.eq_ignore_ascii_case("idempotency-key") {
            key = value.trim().to_owned();
        }
    }
    let mut body = vec![0; length?];
    reader.read_exact(&mut body).ok()?;
    Some(Call {
        path,
        key,
        body: String::from_utf8(body).ok()?,
        at: Instant::now(),
    })
}

#[derive(Default)]
struct Ledger {
    calls: Vec<Call>,
    charges: HashSet<String>,
    mails: HashSet<String>,
}

#[derive(Clone, Copy)]
enum Scenario {
    LoseReply,
    Busy,
    Refuse,
    Normal,
}

impl Ledger {
    fn answer(&mut self, call: Call, scenario: Scenario) -> Option<(&'static str, String)> {
        self.calls.push(call);
        let call = self.calls.last().unwrap();
        let body = match call.path.as_str() {
            "/pay" => {
                match (scenario, self.calls.len()) {
                    (Scenario::Busy, 1) => {
                        return Some(("429 Too Many Requests\r\nRetry-After: 3", String::new()));
                    }
                    (Scenario::Busy, 2) => {
                        return Some(("500 Internal Server Error", String::new()));
                    }
                    (Scenario::Refuse, _) => return Some(("400 Bad Request", String::new())),
                    _ => {}
                }
                self.charges.insert(call.key.clone());
                "paid".to_owned()
            }
            "/mail" => {
                self.mails.insert(call.key.clone());
                "accepted".to_owned()
            }
            "/ask" if call.body == "too long" => "x".repeat(65537),
            "/ask" => "First line.\nSecond line.\n".to_owned(),
            _ => return Some(("404 Not Found", String::new())),
        };
        if matches!(scenario, Scenario::LoseReply) && self.calls.len() == 1 {
            return None; // The effect stands. Close without sending a byte.
        }
        Some(("200 OK", body))
    }

    fn one_charge(&self) {
        assert_eq!(self.charges, HashSet::from(["shop-pay-order-7".to_owned()]));
        for call in &self.calls {
            assert_eq!(call.path, "/pay");
            assert_eq!(call.key, "shop-pay-order-7");
            assert_eq!(call.body, ORDER);
        }
    }
}

fn provider(scenario: Scenario) -> (Project, Arc<Mutex<Ledger>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let ledger = Arc::new(Mutex::new(Ledger::default()));
    let server = Arc::clone(&ledger);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let Some(call) = read_call(&stream) else {
                continue;
            };
            let answer = server.lock().unwrap().answer(call, scenario);
            if let Some((status, body)) = answer {
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        }
    });
    let project = Project::at(".")
        .value("PROVIDER_URL", &url)
        .value("HOOK_SECRET", "test-only")
        .serve(&["--allow-outbound", "127.0.0.1"]);
    (project, ledger)
}

// Wait for the alarm to finish in every run, including both runs without a death.
fn wait(app: &TestApp, name: &str, status: u16, body: &str) {
    let path = format!("/actor/shop/{name}/result");
    let start = Instant::now();
    loop {
        let reply = app.get(&path).send_until_answered();
        if reply.status() != 202 {
            assert_eq!((reply.status(), reply.text().as_str()), (status, body));
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{name} still pending"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_lost_reply_and_a_death_at_each_save_leave_one_charge() {
    let (project, ledger) = provider(Scenario::LoseReply);
    every_death(project, |app| {
        // Each case starts with a fresh shop. Reset only here, never on a retry.
        *ledger.lock().unwrap() = Ledger::default();
        let order = app.post(PAY).body(ORDER);
        assert!(matches!(
            order.clone().send_until_answered().status(),
            200 | 202
        ));
        wait(app, "order-7", 200, "paid");
        assert_eq!(order.send_until_answered().text(), "paid");
        assert_eq!(
            app.post(PAY).body("milk").send_until_answered().status(),
            409
        );
        let ledger = ledger.lock().unwrap();
        assert!(ledger.calls.len() >= 2);
        ledger.one_charge();
    });
}

#[test]
fn wait_for_retry_after_then_back_off_on_500() {
    let (project, ledger) = provider(Scenario::Busy);
    let app = TestApp::start(project);
    assert_eq!(
        app.post(PAY).body(ORDER).send_until_answered().status(),
        202
    );
    wait(&app, "order-7", 200, "paid");
    let ledger = ledger.lock().unwrap();
    ledger.one_charge();
    let calls = &ledger.calls;
    assert_eq!(calls.len(), 3);
    // Allow for the millisecond precision of the wall clock.
    assert!(calls[1].at - calls[0].at >= Duration::from_millis(2999));
    assert!(calls[2].at - calls[1].at >= Duration::from_millis(1999));
}

#[test]
fn a_refusal_ends_the_job() {
    let (project, ledger) = provider(Scenario::Refuse);
    let app = TestApp::start(project);
    assert_eq!(
        app.post(PAY).body(ORDER).send_until_answered().status(),
        202
    );
    wait(&app, "order-7", 422, "refused");
    assert_eq!(
        app.post(PAY).body(ORDER).send_until_answered().status(),
        422
    );
    let ledger = ledger.lock().unwrap();
    assert!(ledger.charges.is_empty());
    assert_eq!(ledger.calls.len(), 1);
}

#[test]
fn mail_retries_with_its_own_key() {
    let (project, ledger) = provider(Scenario::LoseReply);
    let app = TestApp::start(project);
    let mail = "receipt 7 for customer 9";
    let sent = app
        .post("/actor/shop/receipt-7/mail")
        .body(mail)
        .send_until_answered();
    assert_eq!(sent.status(), 202);
    wait(&app, "receipt-7", 200, "accepted");
    let ledger = ledger.lock().unwrap();
    assert_eq!(ledger.calls.len(), 2);
    assert_eq!(
        ledger.mails,
        HashSet::from(["shop-mail-receipt-7".to_owned()])
    );
    assert!(
        ledger
            .calls
            .iter()
            .all(|c| c.body == mail && c.path == "/mail")
    );
}

#[test]
fn only_a_whole_answer_is_kept() {
    let (project, ledger) = provider(Scenario::Normal);
    let app = TestApp::start(project);
    let ask = |name, body: &str| {
        let reply = app
            .post(&format!("/actor/shop/{name}/ask"))
            .body(body)
            .send_until_answered();
        assert_eq!(reply.status(), 202);
    };
    ask("q1", "How do I brew tea?");
    wait(&app, "q1", 200, "First line.\nSecond line.\n");
    ask("q2", "too long");
    wait(&app, "q2", 409, "check with provider");
    let ledger = ledger.lock().unwrap();
    assert_eq!(ledger.calls.len(), 2);
    assert_eq!(ledger.calls[0].body, "How do I brew tea?");
}

#[test]
fn verify_the_raw_bytes_and_count_each_signed_id_once() {
    let (project, _) = provider(Scenario::Normal);
    let app = TestApp::start(project);
    let post = |body: &str, signature| {
        app.post(HOOK)
            .header("x-signature", signature)
            .body(body)
            .send_until_answered()
            .status()
    };
    let count = || {
        app.get("/actor/shop/inbox/count")
            .send_until_answered()
            .text()
    };
    assert_eq!(post(EVENT.trim_end(), SIGNATURE), 401);
    assert_eq!(post(EVENT, "sha256=bad"), 401);
    assert_eq!(count(), "0");
    assert_eq!(post(EVENT, SIGNATURE), 200);
    assert_eq!(post(EVENT, SIGNATURE), 200);
    // A different signed representation of the same event still has the same id.
    assert_eq!(
        post(
            r#"{"id":"e1"}"#,
            "sha256=44b130a576639b680f7ef514a5491802778a1c6033339014f07fc587854c2aae"
        ),
        200
    );
    assert_eq!(count(), "1");
    assert_eq!(
        post(
            r#"{"id":"e2"}"#,
            "sha256=c70daaafe0d81f4c851e9fe31c94f024c590753caedb3830ffa783d07886ad23"
        ),
        200
    );
    assert_eq!(count(), "2");
}

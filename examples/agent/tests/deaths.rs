//! The node dies at every write (docs/build/testing.md). `cargo test`, with the `wasmkeep`
//! command of this version on `PATH` or in `WASMKEEP_BIN`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};

use serde_json::{Value, json};
use wasmkeep_sdk::test_kit::{Project, every_death};

/// A model that sets a reminder when it is asked to, and then says that it did.
fn model() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut raw = Vec::new();
            let asked = loop {
                let mut some = [0; 4096];
                let n = stream.read(&mut some).unwrap_or(0);
                raw.extend_from_slice(&some[..n]);
                let whole = String::from_utf8_lossy(&raw);
                let body = whole.split_once("\r\n\r\n").map(|(_, body)| body);
                match body.and_then(|body| serde_json::from_str::<Value>(body).ok()) {
                    Some(asked) => break asked,
                    // The node died as it asked.
                    None if n == 0 => break Value::Null,
                    None => {}
                }
            };
            let last = asked["messages"].as_array().and_then(|all| all.last());
            let message = match last.and_then(|m| m["role"].as_str()) {
                Some("tool") => json!({"role": "assistant", "content": "I will remind you."}),
                _ => json!({"role": "assistant", "content": null, "tool_calls": [{
                    "id": "1", "type": "function", "function": {
                        "name": "remind_me", "arguments": r#"{"minutes":60,"text":"tea"}"#
                }}]}),
            };
            let body = json!({"choices": [{"message": message}]}).to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    addr
}

/// Who was told "I will remind you" has a conversation in which that was said, and set.
#[test]
fn a_promised_reminder_is_kept_wherever_the_node_dies() {
    let agent = Project::at(".")
        .value("MODEL_URL", &format!("http://{}/v1", model()))
        .value("MODEL", "a-model")
        .serve(&["--allow-outbound", "127.0.0.1"]);
    every_death(agent, |app| {
        let ask = app
            .post("/actor/agent/ada/message")
            .body("remind me of tea");
        let said = ask.send_until_answered();
        assert_eq!(
            (said.status(), said.text().as_str()),
            (200, "I will remind you.\n")
        );
        let history = app
            .get("/actor/agent/ada/history")
            .send_until_answered()
            .text();
        assert!(history.contains("reminder set for 60 minutes"), "{history}");
        assert!(history.contains("I will remind you."), "{history}");
    });
}

/// Kill the node only after the first delta is visible. The second request
/// starts from the question. A saved answer survives another restart.
#[test]
fn a_new_attempt_replaces_a_partial_answer() {
    use std::time::{Duration, Instant};
    use wasmkeep_sdk::test_kit::TestApp;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let provider = std::thread::spawn(move || {
        for word in ["first", "second"] {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(15)))
                .unwrap();
            let mut request = Vec::new();
            let question = loop {
                let mut buf = [0; 4096];
                let n = stream.read(&mut buf).unwrap();
                assert_ne!(n, 0);
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request);
                if let Some((_, body)) = text.split_once("\r\n\r\n")
                    && let Ok(q) = serde_json::from_str::<Value>(body)
                {
                    break q;
                }
            };
            assert_eq!(question["stream"], true);
            assert_eq!(question["messages"][0]["content"], "question");
            let piece = json!({"choices":[{"delta":{"content":word}}]});
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {piece}\n\n").unwrap();
            if word == "first" {
                // The socket goes away when the actor dies.
                match stream.read(&mut [0; 1]) {
                    Ok(0) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
                    other => panic!("expected a closed connection, got {other:?}"),
                }
            } else {
                stream.write_all(b"data: [DONE]\n\n").unwrap();
            }
        }
    });
    let app = TestApp::start(
        Project::at(".")
            .value("MODEL_URL", &format!("http://{address}/v1"))
            .value("MODEL", "test")
            .serve(&["--allow-outbound", "127.0.0.1"]),
    );
    let ask = app.post("/actor/answer/q/message").body("question");
    assert_eq!(ask.clone().send_until_answered().status(), 202);
    let wait = |kind: &str, attempt: u64| {
        let start = Instant::now();
        loop {
            let page = app.get("/rooms/q/history?after=1.0").send_until_answered();
            assert_eq!(page.status(), 200, "{}", page.text());
            let page: Value = serde_json::from_slice(page.body()).unwrap();
            let messages: Vec<Value> = page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| serde_json::from_str(m["body"].as_str().unwrap()).unwrap())
                .collect();
            if messages
                .iter()
                .any(|m| m["kind"] == kind && m["attempt"] == attempt)
            {
                return messages;
            }
            assert!(start.elapsed() < Duration::from_secs(12), "{page}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    wait("delta", 1);
    app.node_dies_now();
    let messages = wait("done", 2);
    assert!(
        messages
            .iter()
            .any(|m| m["attempt"] == 2 && m["text"] == "second")
    );
    provider.join().unwrap();
    app.node_dies_now();
    let final_answer = ask.send_until_answered();
    assert_eq!(final_answer.status(), 200);
    assert_eq!(
        serde_json::from_slice::<Value>(final_answer.body()).unwrap(),
        json!({"attempt":2,"text":"second"})
    );
    assert_eq!(
        app.post("/actor/answer/q/message")
            .body("different")
            .send_until_answered()
            .status(),
        409
    );
}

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

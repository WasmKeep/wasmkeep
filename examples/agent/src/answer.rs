//! One question per actor. Only the alarm talks to the model.
use super::{Config, Failure, MESSAGE_LIMIT, RESPONSE_LIMIT};
use serde_json::{Value as Json, json};
use std::time::Duration;
use wasmkeep_sdk::{Value, actors, alarms, http, now_ms, params, room, storage};

pub fn here() -> bool {
    actors::self_address().class == "answer"
}

pub fn init() -> Result<(), String> {
    storage::exec(
        "CREATE TABLE IF NOT EXISTS answer (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            question TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL DEFAULT 202, result TEXT NOT NULL DEFAULT ''
        )",
        &[],
    )
    .map_err(|e| e.message)?;
    Ok(())
}

// Use the same name in the actor route and the room front.
fn room_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && !name.starts_with(['.', '-'])
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

fn route(req: &http::IncomingRequest) -> Result<(u16, String), Failure> {
    if !room_name(&actors::self_address().name) {
        return Err(Failure::new(400, "use a valid room name as the answer id"));
    }
    let target = req.path_with_query().unwrap_or_default();
    let path = target.split('?').next().unwrap_or("");
    let submit = match (req.method(), path) {
        (http::Method::Post, "/message") => true,
        (http::Method::Get, "/result") => false,
        _ => return Err(Failure::new(404, "POST /message or GET /result")),
    };
    let row = storage::query("SELECT question, attempt, status, result FROM answer", &[])?;
    if submit {
        let question = http::read_body(req, MESSAGE_LIMIT)
            .and_then(|b| String::from_utf8(b).ok())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Failure::new(400, "send a question of at most 16 KiB"))?;
        if row.is_empty() {
            storage::exec("BEGIN", &[])?;
            let saved = (|| {
                storage::exec(
                    "INSERT INTO answer (id, question) VALUES (1, ?1)",
                    &params![question.as_str()],
                )?;
                alarms::set_alarm(now_ms());
                storage::exec_durable("COMMIT", &[])
            })();
            if saved.is_err() {
                let _ = storage::exec("ROLLBACK", &[]);
            }
            saved?;
            return Ok((202, json!({"attempt":0}).to_string()));
        }
        if row.get(0, "question").and_then(Value::as_str) != Some(&question) {
            return Err(Failure::new(409, "use a new answer id"));
        }
    }
    let status = row
        .get(0, "status")
        .and_then(Value::as_i64)
        .ok_or_else(|| Failure::new(404, "unknown answer"))?;
    Ok((
        status as u16,
        json!({
            "attempt":row.get(0,"attempt").and_then(Value::as_i64),
            "text":row.get(0,"result").and_then(Value::as_str),
        })
        .to_string(),
    ))
}

pub fn handle(req: &http::IncomingRequest, out: http::ResponseOutparam) {
    match route(req) {
        Ok((status, body)) => http::respond(out, status, "application/json", body.as_bytes()),
        Err(e) => http::respond(out, e.status, "text/plain", e.message.as_bytes()),
    }
}

fn publish(
    room: &room::Client,
    attempt: i64,
    part: usize,
    kind: &str,
    text: &str,
) -> Result<(), String> {
    let body = json!({"attempt":attempt,"kind":kind,"text":text}).to_string();
    room.publish(&[room::Publish {
        body,
        id: Some(format!("{attempt}/{kind}/{part}")),
    }])?;
    Ok(())
}

pub fn alarm() -> Result<(), String> {
    let row = storage::query("SELECT question, attempt, status FROM answer", &[])
        .map_err(|e| e.message)?;
    let Some(question) = row.get(0, "question").and_then(Value::as_str) else {
        return Ok(());
    };
    let mut attempt = row
        .get(0, "attempt")
        .and_then(Value::as_i64)
        .ok_or("missing attempt")?;
    let mut status = row
        .get(0, "status")
        .and_then(Value::as_i64)
        .ok_or("missing status")?;
    let room = room::Client::new(format!("room/{}", actors::self_address().name));
    if status == 202 {
        let reply = if attempt >= 3 {
            Err("attempt limit".to_owned())
        } else {
            attempt += 1;
            // A crash after this write consumes an attempt, even before open.
            storage::exec_durable("UPDATE answer SET attempt = ?1", &params![attempt])
                .map_err(|e| e.message)?;
            publish(&room, attempt, 0, "start", "")?;
            stream(question, &room, attempt)
        };
        let result = match reply {
            Ok(text) => {
                status = 200;
                text
            }
            Err(_) => {
                status = 502;
                String::new()
            }
        };
        storage::exec_durable(
            "UPDATE answer SET status = ?1, result = ?2",
            &params![status, result.as_str()],
        )
        .map_err(|e| e.message)?;
    }
    // A retry after the save only repeats this keyed notice.
    publish(
        &room,
        attempt,
        0,
        if status == 200 { "done" } else { "failed" },
        "",
    )
}

fn stream(question: &str, room: &room::Client, attempt: i64) -> Result<String, String> {
    let cfg = Config::load().map_err(|e| e.message)?;
    let mut messages = Vec::new();
    if let Some(prompt) = cfg.system {
        messages.push(json!({"role":"system","content":prompt}));
    }
    messages.push(json!({"role":"user","content":question}));
    let body = json!({"model":cfg.model,"messages":messages,"stream":true}).to_string();
    let bearer = cfg.key.as_ref().map(|k| format!("Bearer {k}"));
    let mut headers = vec![
        ("content-type", "application/json"),
        ("accept", "text/event-stream"),
    ];
    if let Some(token) = &bearer {
        headers.push(("authorization", token.as_str()));
    }
    let mut response = http::open(
        "POST",
        &cfg.url,
        &headers,
        body.as_bytes(),
        Duration::ZERO,
        RESPONSE_LIMIT,
    )
    .map_err(|e| e.to_string())?;
    if response.status != 200 {
        return Err("model refused".into());
    }
    let mut text = String::new();
    let mut sent = 0;
    let mut last = now_ms();
    while let Some(batch) = response.events().map_err(|e| e.to_string())? {
        let mut done = false;
        for event in batch {
            if event.data == "[DONE]" {
                done = true;
                break;
            }
            let frame: Json = serde_json::from_str(&event.data).map_err(|_| "bad model data")?;
            let choice = &frame["choices"][0];
            if !choice["delta"].is_object()
                || !matches!(choice["finish_reason"].as_str(), None | Some("stop"))
            {
                return Err("incomplete reply".into());
            }
            if let Some(delta) = choice["delta"]["content"].as_str() {
                text.push_str(delta);
            }
        }
        if done || now_ms().saturating_sub(last) >= 190 || text.len() - sent >= 8192 {
            // Hold a possible key prefix across groups. Never publish a reflected credential.
            let end = safe_end(&text, sent, cfg.key.as_deref(), done)?;
            while sent < end {
                let next = text.floor_char_boundary((sent + 8192).min(end));
                publish(room, attempt, sent, "delta", &text[sent..next])?;
                sent = next;
            }
            last = now_ms();
        }
        if done && !text.is_empty() {
            return Ok(text);
        }
        if done {
            break;
        }
    }
    Err("missing answer".into())
}

fn safe_end(text: &str, sent: usize, key: Option<&str>, done: bool) -> Result<usize, String> {
    let Some(key) = key else {
        return Ok(text.len());
    };
    let tail = &text[sent..];
    if tail.contains(key) {
        return Err("key in answer".into());
    }
    if !done {
        for (i, _) in tail
            .char_indices()
            .skip_while(|(i, _)| tail.len() - i >= key.len())
        {
            if key.starts_with(&tail[i..]) {
                return Ok(sent + i);
            }
        }
    }
    Ok(text.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_accept_ids_the_room_can_serve() {
        assert!(room_name("q_1.a-b"));
        for invalid in [".q", "-q", "a/b", "", &"a".repeat(65)] {
            assert!(!room_name(invalid));
        }
    }

    #[test]
    fn a_key_split_across_groups_never_reaches_the_room() {
        let key = Some("token");
        assert_eq!(safe_end("café to", 0, key, false).unwrap(), "café ".len());
        assert!(safe_end("café token", "café ".len(), key, true).is_err());
        assert_eq!(
            safe_end("café today", "café ".len(), key, true).unwrap(),
            "café today".len()
        );
    }
}

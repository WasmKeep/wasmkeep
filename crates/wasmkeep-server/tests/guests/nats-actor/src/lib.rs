//! Test actor for the NATS connector (ADR 0032), calling
//! `wasmkeep:connect/nats` through the SDK. Routes (the binding is
//! `?b=NAME`, `main` by default; `?ms=N` is the call's timeout; `?s=` the
//! subject; each `?h=Name:Value` a header; the body is the payload, or
//! `?size=N` bytes of `x`):
//! - `POST /publish`: answers `published`
//! - `POST /stream`: a publish that waits for the stream's
//!   acknowledgement; answers `ack STREAM SEQ` and ` duplicate` when it was
//! - `POST /request`: answers `reply PAYLOAD` and one ` Name=Value` per
//!   header of the reply
//!
//! - `GET /nats/QUESTION?NAME`: what every SDK's client must answer alike
//!   ([`langs`])
//!
//! Every error answers `error: ` and its `Debug` form.

mod langs;

use wasmkeep_sdk::Actor;
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::nats::{self, Header, PublishOptions, RequestOptions};

struct NatsActor;

impl Actor for NatsActor {}

fn params(path: &str, key: &str) -> Vec<String> {
    let Some(query) = path.split_once('?').map(|(_, q)| q) else {
        return Vec::new();
    };
    query
        .split('&')
        .filter_map(|pair| match pair.split_once('=') {
            Some((k, v)) if k == key => Some(decode(v)),
            _ => None,
        })
        .collect()
}

/// `%XX` escapes decoded; nothing else.
fn decode(v: &str) -> String {
    let bytes = v.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(b) = v
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(b);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn one(path: &str, key: &str) -> Option<String> {
    params(path, key).into_iter().next()
}

impl http::Guest for NatsActor {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let full = request.path_with_query().unwrap_or_default();
        let path = full.split('?').next().unwrap_or("/").to_owned();
        let binding = one(&full, "b").unwrap_or_else(|| "main".into());
        let subject = one(&full, "s").unwrap_or_default();
        let timeout_ms = one(&full, "ms").and_then(|v| v.parse().ok());
        let headers: Vec<Header> = params(&full, "h")
            .iter()
            .filter_map(|h| h.split_once(':'))
            .map(|(n, v)| nats::header(n, v))
            .collect();
        let mut payload = http::read_body(&request, 1 << 20).unwrap_or_default();
        if let Some(size) = one(&full, "size").and_then(|v| v.parse::<usize>().ok()) {
            payload = vec![b'x'; size];
        }
        let answer = match path.as_str() {
            "/publish" | "/stream" => {
                let options = PublishOptions {
                    timeout_ms,
                    jetstream: path == "/stream",
                };
                match nats::publish_with(&binding, &subject, &headers, &payload, &options) {
                    Ok(None) => "published".to_owned(),
                    Ok(Some(ack)) => format!(
                        "ack {} {}{}",
                        ack.stream,
                        ack.sequence,
                        if ack.duplicate { " duplicate" } else { "" }
                    ),
                    Err(e) => format!("error: {e:?}"),
                }
            }
            "/request" => {
                let options = RequestOptions { timeout_ms };
                match nats::request_with(&binding, &subject, &headers, &payload, &options) {
                    Ok(reply) => {
                        let mut s = format!("reply {}", String::from_utf8_lossy(&reply.payload));
                        for h in &reply.headers {
                            s.push_str(&format!(" {}={}", h.name, h.value));
                        }
                        s
                    }
                    Err(e) => format!("error: {e:?}"),
                }
            }
            _ => match path.strip_prefix("/nats/") {
                Some(question) => langs::answer(question, full.split_once('?').map_or("", |q| q.1)),
                None => "unknown route".to_owned(),
            },
        };
        http::respond(out, 200, "text/plain", format!("{answer}\n").as_bytes());
    }
}

wasmkeep_sdk::export!(NatsActor);

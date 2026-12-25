//! `GET /nats/<question>?<name>`: what every SDK's NATS client must answer
//! alike, through `wasmkeep_sdk::nats`. The guests of the other languages have
//! the same routes (`nats.*` in ../../*-fetch), and tests/connect_langs.rs asks
//! each of them and compares; it holds the stream `<name>`, and answers
//! `<name>.echo`.

use wasmkeep_sdk::nats::{self, Error, Header, Reply, RequestOptions, header};

fn failed(e: &Error) -> String {
    let yes = |b| if b { "yes" } else { "no" };
    let codes = match e {
        Error::Jetstream(j) => format!("{} {}", j.code, j.err_code),
        _ => "- -".into(),
    };
    let (unknown, retry) = (yes(e.is_unknown_outcome()), yes(e.is_safe_to_retry()));
    format!("{} {codes} {unknown} {retry}: {e}", e.kind())
}

fn stream(subject: &str, headers: &[Header]) -> Result<String, Error> {
    let a = nats::publish_to_stream("main", subject, headers, b"1")?;
    Ok(format!("{} {} {}", a.stream, a.sequence, a.duplicate))
}

pub fn answer(question: &str, name: &str) -> String {
    let on = |what: &str| format!("{name}.{what}");
    let published = |r: Result<(), Error>| r.map(|()| "published".to_owned());
    let replied = |r: Result<Reply, Error>| {
        r.map(|r| {
            let first = r.header("x-langs").unwrap_or("nothing").to_owned();
            format!("{} {first}", String::from_utf8_lossy(&r.payload))
        })
    };
    let answer = match question {
        "publish" => published(nats::publish("main", &on("heard"), b"1")),
        "stream" => stream(&on("stream"), &[header("Nats-Msg-Id", "k1")]),
        "stream-refused" => stream(&on("stream"), &[header("Nats-Expected-Last-Sequence", "9")]),
        "no-stream" => stream(&on("none"), &[]),
        "request" => replied(nats::request_with(
            "main",
            &on("echo"),
            &[header("X-Asked", "asked")],
            "h\u{e9}".as_bytes(),
            &RequestOptions::default(),
        )),
        "nobody" => replied(nats::request("main", &on("nobody"), b"1")),
        "late" => replied(nats::request_with(
            "main",
            &on("silent"),
            &[],
            b"1",
            &RequestOptions::timeout_ms(200),
        )),
        "refused" => published(nats::publish("main", "$SYS.no", b"1")),
        "nowhere" | "down" => published(nats::publish(question, &on("heard"), b"1")),
        "large" => published(nats::publish("main", &on("heard"), &vec![b'x'; 1_500_000])),
        _ => return "no such question".into(),
    };
    answer.unwrap_or_else(|e| failed(&e))
}

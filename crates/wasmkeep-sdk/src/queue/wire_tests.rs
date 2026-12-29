//! The bytes between a queue, its callers and its consumer, as every release
//! writes them (`conformance/patterns/helpers-0.25.0.txt`): the clients', and
//! what the queue class reads and answers.
use super::*;
use crate::wire::{hex, unhex};

fn vectors() -> Vec<Vec<String>> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/patterns/helpers-0.25.0.txt"
    );
    let text = std::fs::read_to_string(path).unwrap();
    let lines = text.lines().filter(|l| !l.starts_with('#'));
    let mine = lines.filter(|l| l.contains("|queue."));
    mine.map(|l| l.split('|').map(str::to_owned).collect())
        .collect()
}
fn said(m: &Message) -> String {
    format!("{}/{}@{}:{}", m.id, m.attempt, m.enqueued_at, hex(&m.body))
}
fn words(all: impl IntoIterator<Item = String>) -> String {
    all.into_iter().collect::<Vec<_>>().join(" ")
}

#[test]
fn a_queue_and_its_callers_write_and_read_the_bytes_of_every_release() {
    let settled = [
        (1, 1, Outcome::Ack),
        (2, 3, Outcome::Retry(None)),
        (3, 2, Outcome::Retry(Some(250))),
    ];
    let mut read = 0;
    for v in vectors() {
        let [kind, case, line, more, last] = &v[..] else {
            panic!("{v:?}")
        };
        if kind == "request" {
            let (method, path) = line.split_once(' ').unwrap();
            let route = path.strip_prefix(PREFIX).unwrap();
            let body = unhex(last).unwrap();
            let again = match case.as_str() {
                "queue.send" | "queue.send-later" => {
                    let delay = if case == "queue.send" { "0" } else { "3600000" };
                    assert_eq!(*more, format!("{DELAY}={delay}"));
                    assert_eq!((method, route), ("POST", "/send"));
                    let bodies = decode_bodies(&body).unwrap();
                    encode_bodies(&bodies.iter().map(Vec::as_slice).collect::<Vec<_>>())
                }
                "queue.lease" => {
                    assert_eq!(wire::query_param(route, "max"), Some("10"));
                    assert_eq!(wire::query_param(route, "visibility_ms"), Some("30000"));
                    vec![]
                }
                "queue.settle" => {
                    assert_eq!(decode_settlements(&body).unwrap(), settled);
                    encode_settlements(&settled)
                }
                "queue.dead" => {
                    assert_eq!(wire::query_param(route, "limit"), Some("100"));
                    vec![]
                }
                "queue.stats" => vec![],
                "queue.deliver" => {
                    assert_eq!(path, DELIVER_PATH);
                    encode_messages(&decode_messages(&body).unwrap())
                }
                other => panic!("{other}"),
            };
            assert_eq!(again, body, "{case}");
        } else {
            assert_eq!(line, "200");
            let body = unhex(more).unwrap();
            let (again, got) = match case.as_str() {
                "queue.lease" => {
                    let ms = decode_messages(&body).unwrap();
                    (encode_messages(&ms), words(ms.iter().map(said)))
                }
                "queue.dead" => {
                    let all = decode_dead(&body).unwrap();
                    let line = |d: &DeadLetter| {
                        format!("{} {} {}", said(&d.message), d.failed_at, d.reason)
                    };
                    (encode_dead(&all), words(all.iter().map(line)))
                }
                "queue.deliver" => {
                    let all = decode_settlements(&body).unwrap();
                    let name = |s: &Settlement| match s.2 {
                        Outcome::Ack => "ack".to_owned(),
                        Outcome::Retry(_) => "retry".to_owned(),
                    };
                    (encode_settlements(&all), words(all.iter().map(name)))
                }
                _ => {
                    let counts = decode_counts(&body).unwrap();
                    let text = words(counts.iter().map(u64::to_string));
                    (encode_counts(&counts), text)
                }
            };
            assert_eq!((again, &got), (body, last), "{case}");
        }
        read += 1;
    }
    assert_eq!(read, 15);
}

//! The bytes between a queue, its callers and its consumer, as every release
//! writes them (`conformance/patterns/helpers-0.25.0.txt`): the clients', and
//! what the queue class reads and answers.
use super::*;
use crate::wire::{hex, unhex};

fn vectors(release: &str) -> Vec<Vec<String>> {
    let path = format!(
        "{}/../../conformance/patterns/helpers-{release}.txt",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(path).unwrap();
    let lines = text.lines().filter(|l| !l.starts_with('#'));
    let mine = lines.filter(|l| l.contains("|queue"));
    mine.map(|l| l.split('|').map(str::to_owned).collect())
        .collect()
}
fn said(m: &Message) -> String {
    format!("{}/{}@{}:{}", m.id, m.attempt, m.enqueued_at, hex(&m.body))
}
/// A dead letter, and whether its body was left out.
fn buried(d: &DeadLetter) -> String {
    let mut message = said(&d.message);
    if d.body_omitted {
        message += "omitted";
    }
    format!("{message} {} {}", d.failed_at, d.reason)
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
    for v in vectors("0.25.0") {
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
                    let all = decode_dead(&body, false).unwrap();
                    (encode_dead(&all, false), words(all.iter().map(buried)))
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

#[test]
fn a_page_of_dead_letters_and_their_deletion_are_the_bytes_of_the_vectors() {
    let read = |r: Result<String, Error>| match r {
        Ok(s) => (String::new(), s),
        Err(e @ Error::Call(_)) => ("call".to_owned(), e.to_string()),
        Err(e @ Error::Refused(..)) => ("refused".to_owned(), e.to_string()),
        Err(e) => panic!("{e}"),
    };
    let ids = [2, 9, 4];
    let mut seen = 0;
    for v in vectors("0.27.0") {
        let page = v[1] == "queue.dead-page";
        match v[0].as_str() {
            "request" if page => assert_eq!(v[2], format!("GET {}", dead_page_path(9, 2, 100))),
            "request" => {
                assert_eq!(v[2], format!("POST {PREFIX}/dead/delete"));
                assert_eq!(v[4], hex(&encode_counts(&ids)));
            }
            "unknown" => continue,
            // An older class's listing.
            _ if v[1] == "queue.dead" => {
                let all = decode_dead(&unhex(&v[3]).unwrap(), false).unwrap();
                assert_eq!(words(all.iter().map(buried)), v[4]);
                assert_eq!(hex(&encode_dead(&all, false)), v[3]);
            }
            _ => {
                let body = unhex(&v[3]).unwrap();
                let response = crate::actors::Response {
                    status: v[2].parse().unwrap(),
                    headers: vec![],
                    body: body.clone(),
                };
                let got = if page {
                    dead_page_answered(response).map(|all| {
                        assert_eq!(encode_dead(&all, true), body);
                        words(all.iter().map(buried))
                    })
                } else {
                    dead_deleted(response, ids.len())
                        .map(|f| words(f.iter().map(|&f| u8::from(f).to_string())))
                };
                let (kind, text) = read(got);
                match v[0].as_str() {
                    "answer" => assert_eq!((kind.as_str(), &text), ("", &v[4]), "{v:?}"),
                    "error" => assert_eq!((&kind, &text), (&v[4], &v[5]), "{v:?}"),
                    _ => assert!(kind == "refused" && !text.contains("0.27"), "{v:?}: {text}"),
                }
            }
        }
        seen += 1;
    }
    assert_eq!(seen, 35);
}

/// Each class's own handler, asked by an actor that may.
#[test]
fn a_class_says_that_it_is_too_old_and_never_that_there_is_no_such_thing() {
    use crate::{kv::shard, workflow, workflow::store as flows};
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/patterns/helpers-0.27.0.txt"
    );
    store::init_tables().unwrap();
    flows::init().unwrap();
    let ask = |what: &str, line: &str| {
        let asked = wire::Asked::test(line, b"1");
        let all = |_: &str| true;
        match what {
            "queue" => store::answer(&Config::new(), &asked, all),
            "key-value store" => shard::answer(&asked, all),
            _ => flows::answer(&workflow::Config::new(), &asked, all),
        }
    };
    let status = "GET /wasmkeep-workflow/v1/status";
    assert_eq!(ask("workflow", "POST /wasmkeep-workflow/v1/start").0, 200);
    let text = std::fs::read_to_string(path).unwrap();
    let mut seen = 0;
    for line in text.lines().filter(|l| l.starts_with("unknown|")) {
        let v: Vec<&str> = line.split('|').collect();
        let (code, body) = ask(v[1], v[2]);
        assert_eq!(
            (code.to_string().as_str(), hex(&body).as_str()),
            (v[3], v[4])
        );
        assert_eq!(ask("workflow", status).0, 200, "{line}");
        seen += 1;
    }
    assert_eq!(seen, 12);
}

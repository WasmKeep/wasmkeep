//! What the clients say of an answer (`client-error-vectors.txt`): each
//! error's kind and text, the same in every SDK.

use crate::actors::{CallError, Response};
use crate::{aggregate, db, directory, kv, queue, shard, wire, workflow};

/// The answer of a vector to a call to `address`, as `wire::call` gives it.
fn answer(address: &str, a: &str) -> Result<Response, String> {
    if let Some(case) = a.strip_prefix("call:") {
        let (case, detail) = case.split_once(':').unwrap_or((case, ""));
        return Err(wire::call_failed(
            address,
            match case {
                "timeout" => CallError::Timeout,
                "reentrant" => CallError::Reentrant,
                "too-large" => CallError::TooLarge,
                "failed" => CallError::Failed(detail.to_owned()),
                other => panic!("{other}"),
            },
        ));
    }
    let (status, body) = a.split_once(' ').unwrap();
    let (status, headers) = match status.strip_suffix('?') {
        None => (status, vec![]),
        Some(status) => {
            let header = ("X-WasmKeep-Outcome".to_owned(), "unknown".to_owned());
            (status, vec![header])
        }
    };
    Ok(Response {
        status: status.parse().unwrap(),
        headers,
        body: body.as_bytes().to_vec(),
    })
}

/// [`answer`], as the clients get it from `wire::call_known`.
fn known(address: &str, a: &str) -> Result<Response, String> {
    wire::known(address, answer(address, a)?)
}

fn of_kv(kind: &str, a: &str) -> kv::Error {
    match (a, kind) {
        ("kind", "closed") => kv::Error::Closed,
        ("kind", "key-too-long") => kv::Error::KeyTooLong,
        _ => kv::Client::new("kv", 1)
            .put_answered(known("kv/shard-0", a))
            .unwrap_err(),
    }
}

fn of_queue(a: &str) -> queue::Error {
    known("queue/jobs", a)
        .map_err(queue::Error::Call)
        .and_then(queue::answered)
        .and_then(|b| queue::decode_counts(&b).ok_or_else(queue::bad_reply))
        .unwrap_err()
}

fn of_workflow(client: &str, a: &str) -> workflow::Error {
    known("orders/o1", a)
        .map_err(workflow::Error::Call)
        .and_then(workflow::answered)
        .and_then(|b| match client {
            "workflow" => workflow::Client::status_of(&b),
            _ => workflow::Client::status_after(&b),
        })
        .unwrap_err()
}

#[test]
fn every_error_has_its_kind_and_its_text() {
    let mut seen = 0;
    for line in include_str!("client-error-vectors.txt").lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let mut fields = line.splitn(4, '|');
        let mut next = || fields.next().unwrap();
        let (client, a, kind, text) = (next(), next(), next(), next());
        let (got_kind, got) = match client {
            "kv" => {
                let e = of_kv(kind, a);
                let kind = match e {
                    kv::Error::Conflict => "conflict",
                    kv::Error::KeyTooLong => "key-too-long",
                    kv::Error::Storage(_) => "storage",
                    kv::Error::Call(_) => "call",
                    kv::Error::Refused(..) => "refused",
                    kv::Error::Closed => "closed",
                };
                (kind, e.to_string())
            }
            "queue" => {
                let e = of_queue(a);
                let kind = match e {
                    queue::Error::Storage(_) => "storage",
                    queue::Error::Call(_) => "call",
                    queue::Error::Refused(..) => "refused",
                };
                (kind, e.to_string())
            }
            "workflow" | "workflow-start" | "workflow-cancel" => {
                let e = of_workflow(client, a);
                let kind = match e {
                    workflow::Error::Unknown => "unknown",
                    workflow::Error::Finished => "finished",
                    workflow::Error::Call(_) => "call",
                    workflow::Error::Refused(..) => "refused",
                };
                (kind, e.to_string())
            }
            "aggregate" => {
                let e = aggregate::answered("agg-sum/t", answer("agg-sum/t", a))
                    .0
                    .unwrap_err();
                let kind = match e {
                    aggregate::Error::Full(_) => "full",
                    aggregate::Error::Forbidden(_) => "forbidden",
                    aggregate::Error::Conflict(_) => "conflict",
                    aggregate::Error::Invalid(_) => "invalid",
                    aggregate::Error::Storage(_) => "storage",
                    aggregate::Error::Call(_) => "call",
                };
                (kind, e.to_string())
            }
            "db" => {
                let asked = [db::Statement::query("SELECT 1", &[])];
                let e = known("db/main", a)
                    .map_err(db::Error::Call)
                    .and_then(|r| db::decode_reply(r.status, &r.body, &asked))
                    .unwrap_err();
                let kind = match e {
                    db::Error::Sql { .. } => "sql",
                    db::Error::NotAllowed { .. } => "not-allowed",
                    db::Error::TooLarge(_) => "too-large",
                    db::Error::Call(_) => "call",
                    db::Error::Refused(..) => "refused",
                };
                (kind, e.to_string())
            }
            "shard" => {
                let e = match known("kv/m", a) {
                    Err(e) => shard::Error::Call(e),
                    Ok(r) => shard::answer_error(r.status, &r.body),
                };
                let kind = match e {
                    shard::Error::Invalid(_) => "invalid",
                    shard::Error::Forbidden(_) => "forbidden",
                    shard::Error::Conflict(_) => "conflict",
                    shard::Error::Busy(_) => "busy",
                    shard::Error::Refused(_) => "refused",
                    shard::Error::Call(_) => "call",
                    _ => "another",
                };
                (kind, e.to_string())
            }
            "directory" => {
                let e = known("directory/d", a)
                    .map_err(directory::Error::Call)
                    .and_then(directory::answered)
                    .unwrap_err();
                let kind = match e {
                    directory::Error::NotFound(_) => "404",
                    directory::Error::Forbidden(_) => "403",
                    directory::Error::Conflict(_) => "409",
                    directory::Error::Invalid(_) => "400",
                    directory::Error::Storage(_) => "storage",
                    directory::Error::Call(_) => "call",
                };
                (kind, e.to_string())
            }
            other => panic!("{other}"),
        };
        assert_eq!((got_kind, got.as_str()), (kind, text), "{line}");
        seen += 1;
    }
    assert!(seen > 25, "{seen}");
}

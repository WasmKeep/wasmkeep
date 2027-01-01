//! Migrations that the client brings (ADR 0029, amendment of 2026-12-26), for a database
//! whose class runs no code of the app.
//!
//! Each request names the client's list by its length and a digest. A database that is
//! behind answers `migrate-first` before it runs anything; the client sends the list, then
//! the request again. A list that is a true beginning of what is applied goes on: that is
//! old code, while a deploy rolls or after a rollback.

use super::{Error, Json, Statement, encode_request, json};

pub(super) const MIGRATE: &str = "/wasmkeep-db/v1/migrate";

/// A client's list: how long it is, and its digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Named {
    pub(super) count: usize,
    pub(super) digest: String,
}

/// The digest of each beginning of `list`: a chain, against accidents and not attacks, with
/// what every SDK has. Over the exact bytes of each statement.
pub(super) fn digests<S: AsRef<str>>(list: &[S]) -> Vec<String> {
    let mut last = String::new();
    list.iter()
        .map(|sql| {
            let link = format!("{last}:{}", sql.as_ref());
            last = format!("{:016x}", crate::directory::point(link.as_bytes()));
            last.clone()
        })
        .collect()
}

/// `None` for an empty list: such a client sends what one without migrations sends.
pub(super) fn named(list: &[String]) -> Option<Named> {
    digests(list).pop().map(|digest| Named {
        count: list.len(),
        digest,
    })
}

// --------------------------------------------------------------- the client

pub(super) fn encode_named(statements: &[Statement], named: Option<&Named>) -> String {
    let mut body = encode_request(statements);
    if let Some(Named { count, digest }) = named {
        body.pop();
        body.push_str(&format!(
            r#","migrations":{{"count":{count},"digest":"{digest}"}}}}"#
        ));
    }
    body
}

pub(super) fn encode_list(list: &[String]) -> String {
    let mut body = String::from("{\"migrations\":[");
    for (i, sql) in list.iter().enumerate() {
        if i > 0 {
            body.push(',');
        }
        json::write_str(&mut body, sql);
    }
    body.push_str("]}");
    body
}

/// The `error` of an answer that is one.
pub(super) fn code(body: &[u8]) -> Option<String> {
    let j = std::str::from_utf8(body).ok().and_then(json::parse)?;
    Some(j.get("error")?.as_str()?.to_owned())
}

/// What a client with migrations says of an answer that a class of before them gives.
pub(super) fn explained(code: Option<&str>, e: Error) -> Error {
    match e {
        Error::Refused(status, said) if matches!(code, Some("bad-request" | "not-found")) => {
            Error::Refused(
                status,
                format!(
                    "{said} (a database class that is older than this client takes no migrations \
                     from it: deploy db.wasm of 0.21 or later, or leave them out of the client)"
                ),
            )
        }
        e => e,
    }
}

/// How many were applied by this call.
pub(super) fn decode_migrated(status: u16, body: &[u8]) -> Result<usize, Error> {
    if status != 200 {
        return super::decode_reply(status, body, &[]).map(|_| 0);
    }
    let j = std::str::from_utf8(body).ok().and_then(json::parse);
    j.filter(|j| j.has_only(&["applied", "count"]))
        .and_then(|j| {
            j.get("count")?.as_count()?;
            usize::try_from(j.get("applied")?.as_count()?).ok()
        })
        .ok_or_else(|| call_failed(&super::bad_reply().to_string()))
}

pub(super) fn call_failed(e: &str) -> Error {
    Error::Call(format!(
        "migrations: {e}. Nothing else of this request ran, and each migration is applied once: \
         it is safe to send again"
    ))
}

fn decode_list(body: &[u8]) -> Option<Vec<String>> {
    let j = std::str::from_utf8(body).ok().and_then(json::parse)?;
    let list = j
        .has_only(&["migrations"])
        .then(|| j.get("migrations")?.as_array())??;
    list.iter()
        .map(|sql| sql.as_str().map(str::to_owned))
        .collect()
}

pub(super) fn read_named(j: &Json) -> Option<Named> {
    let count = usize::try_from(j.get("count")?.as_count()?).ok()?;
    let digest = j.get("digest")?.as_str()?;
    let hex = digest.len() == 16
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    (j.has_only(&["count", "digest"]) && count > 0 && hex).then(|| Named {
        count,
        digest: digest.to_owned(),
    })
}

#[cfg(feature = "actor")]
mod actor;
#[cfg(feature = "actor")]
pub use actor::handle_migrating;
#[cfg(feature = "actor")]
pub(super) use actor::own;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)] // test code

    use super::*;
    use crate::db::{Limits, decode};
    use crate::wire;

    fn list(hex: &str) -> Vec<String> {
        let text = |h: &str| String::from_utf8(wire::unhex(h).unwrap()).unwrap();
        hex.split(',').filter(|h| *h != "-").map(text).collect()
    }

    #[test]
    fn the_wire_of_migrations_is_the_one_of_every_sdk() {
        let mut seen = 0;
        for line in include_str!("migrate-vectors.txt").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            seen += 1;
            let f: Vec<_> = line.split('|').collect();
            match f[..] {
                ["digest", of, want] => {
                    assert_eq!(named(&list(of)).unwrap().digest, want, "{line}");
                }
                ["request", sql, of, body] => {
                    let statements = [Statement::exec(sql, &[])];
                    let named = named(&list(of));
                    assert_eq!(encode_named(&statements, named.as_ref()), body, "{line}");
                    let read = decode(body.as_bytes(), &Limits::default()).unwrap();
                    assert_eq!(read, (statements.to_vec(), named), "{line}");
                }
                ["list", of, body] => {
                    assert_eq!(encode_list(&list(of)), body, "{line}");
                    assert_eq!(decode_list(body.as_bytes()), Some(list(of)), "{line}");
                }
                ["migrated", status, body, want] => {
                    let got = match decode_migrated(status.parse().unwrap(), body.as_bytes()) {
                        Ok(applied) => format!("applied {applied}"),
                        Err(e) => {
                            let e = explained(code(body.as_bytes()).as_deref(), e);
                            format!("error {e}")
                        }
                    };
                    assert_eq!(got, want, "{line}");
                }
                ["unknown", said, want] => {
                    assert_eq!(call_failed(said).to_string(), want, "{line}");
                }
                _ => panic!("{line}"),
            }
        }
        assert!(seen >= 20, "{seen}");
    }
}

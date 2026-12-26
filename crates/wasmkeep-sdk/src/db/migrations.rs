//! Migrations that the client brings (ADR 0029, amendment of 2026-12-26), for a database
//! whose class runs no code of the app.
//!
//! Each request names the client's list by its length and a digest. A database that is
//! behind answers `migrate-first` before it runs anything; the client sends the list, then
//! the request again. A list that is a true beginning of what is applied goes on: that is
//! old code, while a deploy rolls or after a rollback.

use std::cell::RefCell;

use super::{
    Error, IncomingRequest, Json, Limits, Method, PATTERN, PREFIX, READ, Refusal, ResponseOutparam,
    SqlError, Statement, Value, WRITE, apply, controls_transaction, decode, encode_request,
    error_body, forbidden, http, json, kind_name, now_ms, refuse, run, storage, wire,
};

pub(super) const MIGRATE: &str = "/wasmkeep-db/v1/migrate";
/// How long a list that failed is answered from memory: not every request starts a slow
/// or a broken migration again.
const FAILED_FOR_MS: u64 = 30_000;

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
        .ok_or_else(super::bad_reply)
}

pub(super) fn call_failed(e: &str) -> Error {
    Error::Call(format!(
        "migrations: {e}. Nothing else of this request ran, and each migration is applied once: \
         it is safe to send again"
    ))
}

// ---------------------------------------------------------------- the actor

#[derive(Debug, Clone)]
struct Failed {
    named: Named,
    until: u64,
    statement: usize,
    message: String,
}

thread_local! {
    /// The digests of what is applied, once this instance has read them.
    static APPLIED: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
    static FAILED: RefCell<Option<Failed>> = const { RefCell::new(None) };
}

/// The statements that are applied, in order.
fn applied() -> Result<Vec<String>, SqlError> {
    let there = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wasmkeep_db_migrations'";
    if storage::query(there, &[])?.is_empty() {
        return Ok(Vec::new());
    }
    let rows = storage::query(
        "SELECT sql FROM wasmkeep_db_migrations ORDER BY version",
        &[],
    )?;
    let text = |row: &Vec<Value>| row.first().and_then(Value::as_str).unwrap_or("").to_owned();
    Ok(rows.values.iter().map(text).collect())
}

fn known() -> Result<Vec<String>, SqlError> {
    if let Some(known) = APPLIED.with_borrow(Clone::clone) {
        return Ok(known);
    }
    let read = digests(&applied()?);
    APPLIED.set(Some(read.clone()));
    Ok(read)
}

/// Whether a request with this list may run, by the digests of what is applied.
fn check(
    named: &Named,
    known: &[String],
    failed: Option<&Failed>,
    now: u64,
) -> Option<(u16, String)> {
    if named.count <= known.len() && known.get(named.count - 1) == Some(&named.digest) {
        return None;
    }
    if let Some(f) = failed.filter(|f| f.named == *named && now < f.until) {
        return Some(again(f));
    }
    let message = if named.count > known.len() {
        format!(
            "{} migrations are applied to this database, and the client has {}: they come first",
            known.len(),
            named.count
        )
    } else {
        format!(
            "the client has another list of migrations than the {} that are applied to this database",
            known.len()
        )
    };
    Some((409, error_body("migrate-first", None, None, &message)))
}

/// For a class with migrations of its own ([`migrate`](super::migrate)): a client with the
/// same list, or a beginning of it, runs. So a client can have its list before the class is
/// `db.wasm`.
pub(super) fn own(named: &Named) -> Option<(u16, String)> {
    let known = match known() {
        Ok(known) => known,
        Err(e) => return Some(internal(&e)),
    };
    check(named, &known, None, 0)?;
    let message = format!(
        "the client has {} migrations, and this database's class has others of its own ({} are \
         applied): give both the same list, or deploy db.wasm, which takes the client's",
        named.count,
        known.len()
    );
    Some((409, error_body("migrations-differ", None, None, &message)))
}

fn again(f: &Failed) -> (u16, String) {
    let body = error_body("migration-failed", None, Some(f.statement), &f.message);
    (409, body)
}

fn internal(e: &SqlError) -> (u16, String) {
    super::sql_error(e, None)
}

/// Where in `list` it parts from what is applied: a statement of both that is another.
fn parts(list: &[String], applied: &[String]) -> Option<usize> {
    list.iter().zip(applied).position(|(a, b)| a != b)
}

/// Where two texts part, and what each has there: a line end shows as `\\r\\n`.
fn apart(applied: &str, client: &str) -> String {
    let same = applied
        .char_indices()
        .zip(client.chars())
        .find(|((_, a), b)| a != b)
        .map_or(applied.len().min(client.len()), |((at, _), _)| at);
    let from = applied[..same]
        .char_indices()
        .rev()
        .nth(19)
        .map_or(0, |(at, _)| at);
    let there = |text: &str| {
        let shown: String = text[from..].chars().take(50).collect();
        let more = if from + shown.len() < text.len() {
            "..."
        } else {
            ""
        };
        format!("\"{}\"{more}", shown.escape_debug())
    };
    format!(
        "they part at byte {same}; from byte {from} on {} is applied, and the client has {}",
        there(applied),
        there(client)
    )
}

fn migrate(list: &[String]) -> (u16, String) {
    let Some(named) = named(list) else {
        return refuse(&Refusal(400, "bad-request", "no migrations".into()));
    };
    let applied = match applied() {
        Ok(applied) => applied,
        Err(e) => return internal(&e),
    };
    let now = now_ms();
    if let Some(i) = parts(list, &applied) {
        let message = format!(
            "migration {i} (from 0) is another one here: {}. Put the applied text back into the \
             list, and append what should be different as a new one",
            apart(&applied[i], &list[i])
        );
        let body = error_body("migrations-differ", None, Some(i), &message);
        return (409, body);
    }
    let failed = FAILED.with_borrow(Clone::clone);
    if let Some(f) = failed.filter(|f| f.named == named && now < f.until) {
        return again(&f);
    }
    let new = list.get(applied.len()..).unwrap_or_default();
    let fail = |statement: usize, why: &str| {
        let failed = Failed {
            named: named.clone(),
            until: now_ms().saturating_add(FAILED_FOR_MS),
            statement,
            message: format!(
                "migration {statement} (from 0) failed: {why}. Those before it are applied, and \
                 nothing of the request ran. The same list is not tried again for {} s",
                FAILED_FOR_MS / 1000
            ),
        };
        let answer = again(&failed);
        FAILED.set(Some(failed));
        answer
    };
    if let Some(i) = new.iter().position(|sql| controls_transaction(sql)) {
        return fail(
            applied.len() + i,
            "a migration may not control the transaction",
        );
    }
    let tables = crate::schema::ensure_sql(&PATTERN)
        .and_then(|()| storage::exec(PATTERN.tables[0].ddl, &[]).map(drop));
    if let Err(e) = tables {
        return internal(&e);
    }
    // What is applied is read again: each one is kept by itself.
    APPLIED.set(None);
    for (i, sql) in new.iter().enumerate() {
        let i = applied.len() + i;
        if let Err(e) = apply(i, sql, now) {
            return fail(i, &format!("{} error: {}", kind_name(e.kind), e.message));
        }
    }
    let count = list.len().max(applied.len());
    (
        200,
        format!(r#"{{"applied":{},"count":{count}}}"#, new.len()),
    )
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

/// A table or a column that is not there, asked for by a client that has no migrations,
/// where nobody has applied any: it is told what is missing.
fn hinted(answer: (u16, String)) -> (u16, String) {
    const HINT: &str = " (no migration has been applied to this database: give its client the list \
                        of migrations, which needs an SDK of 0.21, or run them once from one that has it)";
    let (status, body) = answer;
    let hint = || {
        let j = json::parse(&body)?;
        let message = j.get("message")?.as_str()?;
        let missing = message.contains("no such table") || message.contains("no such column");
        if j.get("error")?.as_str()? != "sql" || !missing {
            return None;
        }
        let at = j.get("statement").and_then(Json::as_count);
        let mut said = String::from("{\"error\":\"sql\",\"kind\":");
        json::write_str(&mut said, j.get("kind")?.as_str()?);
        if let Some(at) = at {
            said.push_str(&format!(",\"statement\":{at}"));
        }
        said.push_str(",\"message\":");
        json::write_str(&mut said, &format!("{message}{HINT}"));
        said.push('}');
        Some(said)
    };
    let hint = hint();
    (status, hint.unwrap_or(body))
}

/// Serves [`Client`](super::Client)'s protocol for a class without migrations of its own:
/// it takes them from its clients ([`Client::migrations`](super::Client::migrations)). What a
/// release has as `db.wasm`. `allow` is asked for every request, `may_migrate` for one that
/// brings the list.
pub fn handle_migrating(
    limits: &Limits,
    request: IncomingRequest,
    out: ResponseOutparam,
    allow: impl Fn(&str) -> bool,
    may_migrate: impl Fn(&str) -> bool,
) {
    let path = request.path_with_query().unwrap_or_default();
    let lists = path == MIGRATE;
    let (status, body) = match wire::caller(&request) {
        Some(caller) if allow(&caller) && lists && !may_migrate(&caller) => {
            let message = "this caller may use the database, and may not bring migrations: they are \
                           for somebody else to apply (MIGRATORS)";
            (403, error_body("forbidden", None, None, message))
        }
        Some(caller) if allow(&caller) => serve(limits, &request, &path),
        _ => forbidden(),
    };
    http::respond(out, status, "application/json", body.as_bytes());
}

fn serve(limits: &Limits, request: &IncomingRequest, path: &str) -> (u16, String) {
    if ![READ, WRITE, MIGRATE].contains(&path) {
        let what = if path.starts_with(PREFIX) {
            format!("no such path {path}")
        } else {
            "not a database path".into()
        };
        return refuse(&Refusal(404, "not-found", what));
    }
    if !matches!(request.method(), Method::Post) {
        return refuse(&Refusal(405, "method", "use POST".into()));
    }
    let Some(body) = http::read_body(request, limits.max_request_bytes) else {
        return refuse(&super::body_too_large(limits));
    };
    if path == MIGRATE {
        return match decode_list(&body).filter(|list| !list.is_empty()) {
            Some(list) => migrate(&list),
            None => refuse(&Refusal(
                400,
                "bad-request",
                "expected {\"migrations\": [...]}, statements as text, and nothing else".into(),
            )),
        };
    }
    let (statements, named) = match decode(&body, limits) {
        Ok(read) => read,
        Err(r) => return refuse(&r),
    };
    let known = match known() {
        Ok(known) => known,
        Err(e) => return internal(&e),
    };
    let Some(named) = named else {
        let answer = run(limits, path == WRITE, &statements);
        return if known.is_empty() {
            hinted(answer)
        } else {
            answer
        };
    };
    let failed = FAILED.with_borrow(Clone::clone);
    check(&named, &known, failed.as_ref(), now_ms())
        .unwrap_or_else(|| run(limits, path == WRITE, &statements))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)] // test code

    use super::*;
    use crate::SqlErrorKind;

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

    #[test]
    fn a_list_runs_if_it_is_a_beginning_of_what_is_applied() {
        let all: Vec<String> = ["a", "b", "c"].map(str::to_owned).into();
        let known = digests(&all[..2]);
        let asks = |list: &[String], failed: Option<&Failed>, now| {
            let answer = check(&named(list).unwrap(), &known, failed, now);
            answer.map(|(status, body)| (status, code(body.as_bytes()).unwrap(), body))
        };
        assert_eq!(asks(&all[..2], None, 0), None);
        assert_eq!(asks(&all[..1], None, 0), None, "old code, new tables");
        let (status, code, body) = asks(&all, None, 0).unwrap();
        assert_eq!((status, code.as_str()), (409, "migrate-first"));
        assert!(body.contains("2 migrations are applied to this database, and the client has 3"));
        let other = ["a".to_owned(), "B".to_owned()];
        let (_, code, body) = asks(&other, None, 0).unwrap();
        assert_eq!(code, "migrate-first");
        assert!(body.contains("another list"), "{body}");
        // A list that failed, for as long as that is remembered; another one is tried.
        let failed = Failed {
            named: named(&all).unwrap(),
            until: 100,
            statement: 2,
            message: "it failed".into(),
        };
        assert_eq!(asks(&all, Some(&failed), 99).unwrap().1, "migration-failed");
        assert_eq!(asks(&all, Some(&failed), 100).unwrap().1, "migrate-first");
        assert_eq!(asks(&other, Some(&failed), 99).unwrap().1, "migrate-first");
        assert_eq!(asks(&all[..2], Some(&failed), 99), None);
    }

    #[test]
    fn two_texts_are_shown_where_they_part() {
        let unix = "CREATE TABLE todos (\n  id INTEGER PRIMARY KEY,\n  text TEXT\n)";
        let said = apart(unix, &unix.replace('\n', "\r\n"));
        assert!(
            said.starts_with("they part at byte 20; from byte 0 on \"CREATE TABLE todos (\\n  id"),
            "{said}"
        );
        assert!(
            said.contains("the client has \"CREATE TABLE todos (\\r\\n  id"),
            "{said}"
        );
        let said = apart("été 1", "été 2");
        assert!(said.starts_with("they part at byte 6;"), "{said}");
        assert_eq!(
            apart("SELECT 1", "SELECT 1 "),
            "they part at byte 8; from byte 0 on \"SELECT 1\" is applied, and the client has \"SELECT 1 \""
        );
    }

    #[test]
    fn a_missing_table_says_what_is_missing() {
        let error = |code: &str, message: &str| {
            let kind = Some(SqlErrorKind::Syntax);
            (400, error_body(code, kind, Some(1), message))
        };
        let (_, body) = hinted(error("sql", "no such table: todos"));
        let e = super::super::decode_reply(400, body.as_bytes(), &[]).unwrap_err();
        assert!(
            e.to_string()
                .starts_with("statement 1: syntax error: no such table: todos (no migration")
        );
        for other in [error("sql", "near x"), error("else", "no such table: t")] {
            assert_eq!(hinted(other.clone()), other);
        }
    }
}

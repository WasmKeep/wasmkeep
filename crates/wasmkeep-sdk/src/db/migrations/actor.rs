//! The half of [`super`] that applies the lists, on the storage of the database's actor.

use std::cell::RefCell;

use super::{MIGRATE, Named, decode_list, digests, named};
use crate::db::{
    IncomingRequest, Json, Limits, Method, PATTERN, PREFIX, READ, Refusal, ResponseOutparam,
    SqlError, Value, WRITE, apply, controls_transaction, decode, error_body, forbidden, http, json,
    kind_name, may_be_kept, now_ms, refuse, run, storage, wire,
};

/// How long a list that failed is answered from memory: not every request starts a slow
/// or a broken migration again.
const FAILED_FOR_MS: u64 = 30_000;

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

/// For a class with migrations of its own ([`migrate`](crate::db::migrate)): a client with the
/// same list, or a beginning of it, runs. So a client can have its list before the class is
/// `db.wasm`.
pub(in crate::db) fn own(named: &Named) -> Option<(u16, String)> {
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
    crate::db::sql_error(e, None)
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
        match apply(i, sql, now) {
            Ok(()) => {}
            // Not a list that failed: nothing is remembered, and the next request reads what
            // is applied.
            Err(stopped) if stopped.kept => {
                let message = may_be_kept(i, &stopped.error);
                return (500, error_body("unknown-outcome", None, Some(i), &message));
            }
            Err(stopped) => {
                let e = stopped.error;
                return fail(i, &format!("{} error: {}", kind_name(e.kind), e.message));
            }
        }
    }
    let count = list.len().max(applied.len());
    (
        200,
        format!(r#"{{"applied":{},"count":{count}}}"#, new.len()),
    )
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

/// Serves [`Client`](crate::db::Client)'s protocol for a class without migrations of its own:
/// it takes them from its clients ([`Client::migrations`](crate::db::Client::migrations)). What a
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
        return refuse(&crate::db::body_too_large(limits));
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
    use crate::db::migrations::code;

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
        let e = crate::db::decode_reply(400, body.as_bytes(), &[]).unwrap_err();
        assert!(
            e.to_string()
                .starts_with("statement 1: syntax error: no such table: todos (no migration")
        );
        for other in [error("sql", "near x"), error("else", "no such table: t")] {
            assert_eq!(hinted(other.clone()), other);
        }
    }
}

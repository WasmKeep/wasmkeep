//! MySQL and MariaDB (ADR 0032, section 4): the calls, what a statement may
//! be, and what a request weighs. The protocol is [`wire`]'s.
//!
//! Statements run as prepared statements over the binary protocol, so a
//! value keeps its type both ways and a parameter is never spliced into
//! SQL. Every call ends with `COM_RESET_CONNECTION`, whatever it did, so
//! what a check of the text cannot see (a user variable, `GET_LOCK`, a
//! temporary table) never reaches the next caller; the check refuses what
//! it can see and what a reset would hide (a transaction opened by the
//! caller, a `SET` that would last the call).

pub(super) mod wire;

use wasmkeep_wit::wasmkeep::connect::mysql::{Changed, Outcome, Rows, Statement, Value};

use super::Failure;
use super::pool::{MAX_LIFTED, MAX_REQUEST, MAX_STATEMENTS};

/// What a MySQL call asks for.
pub(crate) enum Call {
    /// One statement that returns rows.
    Query(Statement),
    /// One statement that returns no rows.
    Exec(Statement),
    /// Several statements in one transaction.
    Batch(Vec<Statement>),
}

impl Call {
    pub(super) fn statements(&self) -> &[Statement] {
        match self {
            Self::Query(s) | Self::Exec(s) => std::slice::from_ref(s),
            Self::Batch(s) => s,
        }
    }

    /// `exec` and `batch`: refused on a `read-only` binding.
    pub(super) fn writes(&self) -> bool {
        !matches!(self, Self::Query(_))
    }
}

/// What a MySQL call answered.
#[derive(Debug)]
pub(crate) enum Answer {
    Rows(Rows),
    Changed(Changed),
    Batch(Vec<Outcome>),
}

/// `query`: its rows.
pub(crate) fn rows(answer: Answer) -> Rows {
    match answer {
        Answer::Rows(rows) => rows,
        _ => Rows {
            columns: Vec::new(),
            values: Vec::new(),
        },
    }
}

/// `exec`: what it changed.
pub(crate) fn changed(answer: Answer) -> Changed {
    match answer {
        Answer::Changed(c) => c,
        _ => Changed {
            rows: 0,
            last_insert_id: None,
        },
    }
}

/// `batch`: one outcome per statement.
pub(crate) fn outcomes(answer: Answer) -> Vec<Outcome> {
    match answer {
        Answer::Batch(o) => o,
        _ => Vec::new(),
    }
}

/// Refuses a request before anything is sent: a statement [`refused`]
/// names, too many statements or parameters, or more than
/// [`MAX_REQUEST`] bytes of SQL and parameters.
pub(super) fn check(call: &Call) -> Result<(), Failure> {
    let statements = call.statements();
    if statements.len() > MAX_STATEMENTS {
        return Err(Failure::TooLarge);
    }
    let in_batch = matches!(call, Call::Batch(_));
    let mut bytes = 0usize;
    for statement in statements {
        if let Some(why) = refused(&statement.sql, in_batch) {
            return Err(Failure::NotAllowed(why));
        }
        // A prepared statement takes at most 65,535 parameters.
        if statement.params.len() > usize::from(u16::MAX) {
            return Err(Failure::TooLarge);
        }
        bytes = bytes.saturating_add(statement.sql.len());
        for p in &statement.params {
            bytes = bytes.saturating_add(param_len(p));
        }
    }
    if bytes > MAX_REQUEST || lifted_bytes(statements) > MAX_LIFTED {
        return Err(Failure::TooLarge);
    }
    Ok(())
}

/// The first words that control the transaction, the session, the
/// connection or the server: refused everywhere.
const REFUSED: &[&str] = &[
    "START",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT",
    "RELEASE",
    "XA",
    "SET",
    "USE",
    "LOCK",
    "UNLOCK",
    "LOAD",
    "HANDLER",
    "PREPARE",
    "EXECUTE",
    "DEALLOCATE",
    "RESET",
    "FLUSH",
    "KILL",
    "SHUTDOWN",
    "RESTART",
];

/// The first words of MariaDB's blocks, which hold statements of their own
/// (`BEGIN` is in [`REFUSED`]).
const BLOCKS: &[&str] = &["IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR"];

/// Reserved words that begin one plain statement, never a block of several
/// (which MariaDB runs outside a procedure too: `IF ... END IF`, `LOOP`).
const PLAIN: &[&str] = &[
    "SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "WITH", "VALUES", "TABLE", "CREATE",
    "ALTER", "DROP", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "ANALYZE", "CALL",
];

/// The first words of statements MySQL commits on its own: refused in a
/// `batch`, whose transaction they would end half way.
const COMMITS: &[&str] = &[
    "CREATE",
    "ALTER",
    "DROP",
    "RENAME",
    "TRUNCATE",
    "GRANT",
    "REVOKE",
    "ANALYZE",
    "OPTIMIZE",
    "REPAIR",
    "INSTALL",
    "UNINSTALL",
    "CACHE",
    "CHECK",
    "STOP",
    "CHANGE",
    "PURGE",
    "IMPORT",
    "CLONE",
];

/// Why a statement is refused before anything is sent, or `None`.
///
/// The first word decides, after whitespace and comments. Fail closed: an
/// executable comment (`/*!`, `/*M!`) before it, which MySQL runs as SQL,
/// an empty statement, a first character that is not a letter or `(`, or
/// a second statement after a `;`, is refused.
pub(super) fn refused(sql: &str, in_batch: bool) -> Option<String> {
    let start = match past_comments(sql) {
        Ok(start) => start,
        Err(why) => return Some(why),
    };
    match start.chars().next() {
        None => return Some("an empty statement is refused".into()),
        Some(c) if c.is_ascii_alphabetic() || c == '(' => {}
        Some(_) => {
            return Some(
                "a statement must start with a keyword: the host checks it before sending".into(),
            );
        }
    }
    let first: String = start
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect::<String>()
        .to_ascii_uppercase();
    if REFUSED.contains(&first.as_str()) {
        return Some(format!(
            "{first} is refused: the host controls transactions and sessions on a pooled \
             connection"
        ));
    }
    // A label (`a: LOOP`) begins a block too.
    let labelled = !first.is_empty()
        && past_comments(&start[first.len()..]).is_ok_and(|rest| rest.starts_with(':'));
    if labelled || BLOCKS.contains(&first.as_str()) {
        return Some(
            "a block of statements is refused: one statement per call, or a batch of them".into(),
        );
    }
    if in_batch && COMMITS.contains(&first.as_str()) {
        return Some(format!(
            "{first} is refused in a batch: MySQL commits it on its own, which would end the \
             batch's transaction half way"
        ));
    }
    if several(start, b"'\"") {
        return Some("several statements in one string are refused: one per statement".into());
    }
    // Where a quoted text ends depends on the server's `sql_mode`, not
    // known here: `NO_BACKSLASH_ESCAPES` makes a backslash a character of
    // it, and `ANSI_QUOTES` makes `"..."` a name, where it always is one. A
    // plain statement runs alone however it is read; any other must be one
    // statement under every reading.
    let after = start[first.len()..].chars().next();
    let plain = first.is_empty()
        || PLAIN.contains(&first.as_str()) && after.is_none_or(|c| c.is_ascii() && c != '$');
    if !plain && (several(start, b"'") || several(start, b"")) {
        return Some(
            "the text may be several statements, by the server's sql_mode: give a value with a \
             backslash as a parameter"
                .into(),
        );
    }
    None
}

/// `sql` past leading whitespace and comments, or why it is refused: an
/// executable comment, or one never closed.
fn past_comments(sql: &str) -> Result<&str, String> {
    let mut rest = sql;
    loop {
        rest = rest.trim_start_matches(|c: char| c.is_ascii_whitespace());
        if rest.starts_with('#') || dash_comment(rest) {
            rest = &rest[line_comment_len(rest)..];
        } else if let Some(after) = rest.strip_prefix("/*") {
            if after.starts_with('!') || after.starts_with("M!") {
                return Err(
                    "an executable comment (`/*!`) before the statement is refused: MySQL runs it"
                        .into(),
                );
            }
            let Some(end) = after.find("*/") else {
                return Err("a comment that is never closed is refused".into());
            };
            rest = &after[end + 2..];
        } else {
            return Ok(rest);
        }
    }
}

/// A `-- ` comment: two dashes and a space or a control character, as
/// MySQL reads one (`--1` is minus minus one).
fn dash_comment(s: &str) -> bool {
    s.strip_prefix("--").is_some_and(|after| {
        after
            .chars()
            .next()
            .is_none_or(|c| c.is_ascii_whitespace() || c.is_ascii_control())
    })
}

/// The bytes of the `#` or `-- ` comment `s` starts with: up to a line
/// feed, as MySQL and MariaDB end one.
fn line_comment_len(s: &str) -> usize {
    s.find('\n').unwrap_or(s.len())
}

/// Whether a `;` outside quotes and comments is followed by anything but
/// whitespace and comments. An executable comment (`/*!`, `/*M!`) runs or
/// not by the server's version, so from one on, any `;` but a last one
/// counts. `escapes`: the quotes inside which a backslash takes the next
/// character with it.
fn several(sql: &str, escapes: &[u8]) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"' | b'`') => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && escapes.contains(&q) {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == q {
                        // A doubled quote stays inside.
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'#' => i += line_comment_len(&sql[i..]),
            b'-' if dash_comment(&sql[i..]) => i += line_comment_len(&sql[i..]),
            b'/' if sql[i..].starts_with("/*!") || sql[i..].starts_with("/*M!") => {
                let rest = sql[i..].trim_end();
                return rest.strip_suffix(';').unwrap_or(rest).contains(';');
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => match sql[i + 2..].find("*/") {
                Some(end) => i += end + 4,
                None => return false,
            },
            b';' => {
                let after = &sql[i + 1..];
                return !matches!(past_comments(after), Ok(rest) if rest.trim_start_matches(';').trim().is_empty());
            }
            _ => i += 1,
        }
    }
    false
}

/// The bytes a value takes in a request, for the request cap.
pub(super) fn param_len(v: &Value) -> usize {
    match v {
        Value::Text(s)
        | Value::Decimal(s)
        | Value::Json(s)
        | Value::Date(s)
        | Value::Time(s)
        | Value::Datetime(s) => s.len() + 8,
        Value::Bytes(b) => b.len() + 8,
        _ => 16,
    }
}

/// The bytes of a value's string or list, as the host's copy holds them.
fn payload_len(v: &Value) -> usize {
    match v {
        Value::Text(s)
        | Value::Decimal(s)
        | Value::Json(s)
        | Value::Date(s)
        | Value::Time(s)
        | Value::Datetime(s) => s.len(),
        Value::Bytes(b) => b.len(),
        _ => 0,
    }
}

/// What the host's copy of `statements` weighs, counted as the runtime's
/// host-call limit counts a lift (as for PostgreSQL).
fn lifted_bytes(statements: &[Statement]) -> usize {
    statements.iter().fold(
        statements
            .len()
            .saturating_mul(std::mem::size_of::<Statement>()),
        |total, statement| {
            statement.params.iter().fold(
                total.saturating_add(statement.sql.len()).saturating_add(
                    statement
                        .params
                        .len()
                        .saturating_mul(std::mem::size_of::<Value>()),
                ),
                |total, p| total.saturating_add(payload_len(p)),
            )
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statements_that_control_the_transaction_or_the_session_are_refused() {
        for sql in [
            "BEGIN",
            "start transaction",
            "COMMIT",
            "rollback",
            "SAVEPOINT a",
            "RELEASE SAVEPOINT a",
            "XA START 'x'",
            "SET @a = 1",
            "set names latin1",
            "SET SESSION TRANSACTION READ WRITE",
            "USE other",
            "LOCK TABLES t WRITE",
            "UNLOCK TABLES",
            "LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE t",
            "HANDLER t OPEN",
            "PREPARE s FROM 'SELECT 1'",
            "EXECUTE s",
            "DEALLOCATE PREPARE s",
            "RESET QUERY CACHE",
            "FLUSH TABLES",
            "KILL 12",
            "SHUTDOWN",
            "  -- a comment\n COMMIT",
            "# a comment\nCOMMIT",
            "/* a comment */ COMMIT",
            "/*!COMMIT*/",
            "/*M!100000 COMMIT */",
            "/* never closed",
            "",
            "   ",
            ";COMMIT",
            "SELECT 1; COMMIT",
            "SELECT 1;SELECT 2",
            "SELECT 1 /*! ; SELECT 2 */",
            "SELECT 1 /*M! ; SELECT 2 */",
            // A line comment ends at a line feed: nothing follows these.
            "# a comment\rSELECT 1",
            "-- a comment\rSELECT 1",
            // Blocks, whatever they hold.
            r"IF 1 THEN SELECT '\'; COMMIT; SELECT '\'; END IF",
            "if 1 then select 1; end if",
            "CASE 1 WHEN 1 THEN SELECT 1; END CASE",
            "LOOP SELECT 1; END LOOP",
            "WHILE 0 DO SELECT 1; END WHILE",
            "REPEAT SELECT 1; UNTIL 1 END REPEAT",
            "FOR i IN 1..2 DO SELECT i; END FOR",
            "BEGIN NOT ATOMIC SELECT 1; END",
            "IF",
            "a: LOOP",
            "a /* b */ :LOOP",
            // One statement or several, by the server's sql_mode.
            r"DO '\'; SELECT 2 -- '",
            r#"DO "\"; SELECT 2 -- ""#,
            r"IF 1 THEN SELECT '\'; SELECT 2; END IF -- '",
            r#"IF 1 THEN SELECT "\"; SELECT 2; END IF -- ""#,
            r"a: LOOP SELECT '\'; LEAVE a; END LOOP -- '",
            r"select$a: LOOP SELECT '\'; LEAVE select$a; END LOOP -- '",
        ] {
            assert!(refused(sql, false).is_some(), "{sql:?}");
        }
        for sql in [
            "SELECT 1",
            "select * from t where a = ?",
            "SELECT 1;",
            "SELECT 1; -- done",
            "SELECT ';COMMIT'",
            "SELECT \"a;b\", `c;d`",
            "SELECT 'it''s; fine'",
            "SELECT 'a\\'; b'",
            r"INSERT INTO t VALUES ('it\'s; fine')",
            r#"UPDATE t SET a = "\"; b""#,
            r"(SELECT 'it\'s; fine')",
            r"DO CONCAT('a\\b', 'c;d')",
            r"SELECT 'C:\\dir;', '\\', 'x;y'",
            "SELECT CASE a WHEN 1 THEN 'b;' ELSE IF(a, 'c', 'd') END FROM t",
            "SELECT ':a'",
            "SELECT 1 /*! , 2 */",
            "SELECT 1 /*! , 2 */;",
            "# a comment\r\nSELECT 1",
            "SELECT 1; -- done\rwith it",
            "SELECT --1",
            "(SELECT 1)",
            "INSERT INTO t VALUES (?)",
            "UPDATE t SET a = 1",
            "CREATE TABLE t (a INT)",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "-- why\nSELECT 1",
            "SETTINGS_TABLE_IS_A_NAME",
        ] {
            assert!(refused(sql, false).is_none(), "{sql:?}");
        }
    }

    #[test]
    fn a_batch_refuses_what_mysql_commits_on_its_own() {
        for sql in [
            "CREATE TABLE t (a INT)",
            "alter table t add b int",
            "DROP TABLE t",
            "TRUNCATE t",
            "RENAME TABLE a TO b",
            "GRANT SELECT ON t TO u",
        ] {
            assert!(refused(sql, true).is_some(), "{sql}");
            assert!(refused(sql, false).is_none(), "{sql}");
        }
        assert!(refused("INSERT INTO t VALUES (1)", true).is_none());
    }

    #[test]
    fn requests_over_their_limits_are_refused() {
        let s = |sql: &str, params: Vec<Value>| Statement {
            sql: sql.into(),
            params,
            rows: false,
        };
        assert_eq!(
            check(&Call::Batch(vec![
                s("SELECT 1", vec![]);
                MAX_STATEMENTS + 1
            ])),
            Err(Failure::TooLarge)
        );
        assert_eq!(
            check(&Call::Exec(s("SELECT ?", vec![Value::Null; 65_536]))),
            Err(Failure::TooLarge)
        );
        assert_eq!(
            check(&Call::Exec(s(
                "SELECT ?",
                vec![Value::Bytes(vec![0; MAX_REQUEST])]
            ))),
            Err(Failure::TooLarge)
        );
        assert_eq!(check(&Call::Exec(s("SELECT ?", vec![Value::Null]))), Ok(()));
    }
}

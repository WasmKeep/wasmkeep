//! A SQL server's error as the guest gets it (#608, as #618 did for NATS).
//!
//! A server holds the binding's credentials, and one that is compromised
//! could reflect them in an error's text. So no text the server wrote
//! reaches the guest: its `message` is the node's own, built from a fixed
//! table and the codes, which are checked first (a SQLSTATE is five
//! characters of `0-9` and `A-Z`, a MySQL error number is a number), and
//! PostgreSQL's `detail` is `none`. The server's text goes to the node's
//! log only ([`ServerTextLog`]): escaped and cut as guest output is,
//! within a rate of its own, with the binding's password replaced, and
//! with the app and the binding: for the operator, who also sees the rows.
//!
//! [`ServerError`] holds both halves, and only the guest's half leaves it
//! ([`ServerError::into_guest`]): what the wire reads cannot reach the
//! guest without going through here.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use wasmkeep_wit::wasmkeep::connect::mysql as wit_mysql;
use wasmkeep_wit::wasmkeep::connect::postgres;

use crate::guest_log::{Bucket, clean};

/// Lines of server error text a second for one app's connectors (bursts
/// of twice that): a guest chooses the text (`SELECT '<4 KiB>'::int`) and
/// one event can fail many calls, so these lines are budgeted as guest
/// output is ([`crate::guest_log`]).
pub(crate) const APP_RATE: u32 = 50;
/// The same, for every app of the process together.
pub(crate) const NODE_RATE: u32 = 1_000;

/// The process's budget, over the apps' own.
fn node_budget() -> &'static Mutex<Bucket> {
    static NODE: OnceLock<Mutex<Bucket>> = OnceLock::new();
    NODE.get_or_init(|| Mutex::new(Bucket::new(NODE_RATE)))
}

/// One app's lines of server error text: its budget, then the
/// process's, and how many were dropped since the last line logged.
#[derive(Debug)]
pub(crate) struct ServerTextLog {
    app: Mutex<Bucket>,
    dropped: AtomicU64,
}

impl Default for ServerTextLog {
    fn default() -> Self {
        Self {
            app: Mutex::new(Bucket::new(APP_RATE)),
            dropped: AtomicU64::new(0),
        }
    }
}

impl ServerTextLog {
    /// Logs `failure`'s server text, if it has one, for `app`'s `binding`
    /// (the metrics' label): one `info` line, the text (its password
    /// replaced where the call ran, [`ServerError::redact`]) escaped and
    /// cut at [`crate::guest_log::MAX_LINE`] bytes; within the budgets,
    /// else counted, and the count logged with the next line that is.
    pub(crate) fn log(&self, failure: &super::Failure, app: &str, binding: &str) {
        let Some((sqlstate, code, text)) = failure.server_text() else {
            return;
        };
        if text.is_empty() {
            return;
        }
        if !self.take() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let dropped = self.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            tracing::warn!(
                app = %crate::logging::named(app),
                binding,
                dropped,
                "connection {binding}: {dropped} server error texts not logged: over the rate"
            );
        }
        tracing::info!(
            app = %crate::logging::named(app),
            binding,
            sqlstate,
            code,
            server = %clean(text.as_bytes()),
            "connection {binding}: the server answered an error; the guest got its codes, \
             its text is only here"
        );
    }

    /// A line from the app's budget, then the process's.
    fn take(&self) -> bool {
        let take = |b: &Mutex<Bucket>| {
            b.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        };
        take(&self.app) && take(node_budget())
    }
}

/// The most of a server's text kept for the log, in bytes.
const MAX_SERVER_TEXT: usize = 4096;

/// The SQLSTATE given when the server's is not five characters of `0-9`
/// and `A-Z`: PostgreSQL's `internal_error`, MySQL's general error.
const PG_UNKNOWN: &str = "XX000";
const MYSQL_UNKNOWN: &str = "HY000";

/// A server's SQL error: the guest's record, with the node's text only,
/// and the server's own text, for the log.
#[derive(Clone)]
pub(crate) struct ServerError<E> {
    guest: E,
    server: String,
    /// The server's text was longer than [`MAX_SERVER_TEXT`] and cut.
    cut: bool,
}

/// The guest's record and the server text's length, never the text: a
/// `{:?}` of a failure must not carry it past [`ServerError::server_text`].
impl<E: std::fmt::Debug> std::fmt::Debug for ServerError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerError")
            .field("guest", &self.guest)
            .field("server", &format_args!("({} bytes)", self.server.len()))
            .finish()
    }
}

impl<E> std::ops::Deref for ServerError<E> {
    type Target = E;

    fn deref(&self) -> &E {
        &self.guest
    }
}

impl<E> ServerError<E> {
    /// The record the guest gets.
    pub(crate) fn into_guest(self) -> E {
        self.guest
    }

    /// The server's own text, bounded: for the node's log and the node's
    /// own decisions (MySQL's `--read-only` is told by it), never for the
    /// guest.
    pub(crate) fn server_text(&self) -> &str {
        &self.server
    }

    /// Replaces each verbatim `password` (the binding's, of the pool the
    /// call ran on) in the server's text with `<password>`, and, when the
    /// text was cut, a start of it that the cut left at the end. Only a
    /// password of at least [`MIN_REPLACED`] bytes: the marker would
    /// otherwise confirm a short one, the user's name or a common word to
    /// anyone who can make the server quote a guess and read the log.
    pub(crate) fn redact(&mut self, password: &str) {
        if password.len() < MIN_REPLACED {
            return;
        }
        if self.server.contains(password) {
            self.server = self.server.replace(password, REPLACED);
        }
        if self.cut {
            let start = (1..password.len())
                .rev()
                .filter(|&n| password.is_char_boundary(n))
                .find(|&n| self.server.ends_with(&password[..n]));
            if let Some(n) = start {
                self.server.truncate(self.server.len() - n);
                self.server.push_str(REPLACED);
            }
        }
    }
}

/// The shortest password [`ServerError::redact`] replaces, in bytes.
pub(crate) const MIN_REPLACED: usize = 8;
/// What replaces it.
const REPLACED: &str = "<password>";

impl ServerError<postgres::SqlError> {
    /// A PostgreSQL `ErrorResponse`: its code (`C`), message (`M`) and
    /// detail (`D`) as the server sent them.
    pub(crate) fn postgres(sqlstate: &str, message: &str, detail: Option<&str>) -> Self {
        let sqlstate = checked_sqlstate(sqlstate).unwrap_or(PG_UNKNOWN);
        let mut server = message.to_owned();
        if let Some(detail) = detail {
            server.push_str(" (detail: ");
            server.push_str(detail);
            server.push(')');
        }
        Self {
            guest: postgres::SqlError {
                sqlstate: sqlstate.to_owned(),
                message: guest_text(sqlstate, None),
                detail: None,
                statement: None,
            },
            cut: server.len() > MAX_SERVER_TEXT,
            server: bounded(server),
        }
    }

    /// An error the node itself words (no server text).
    pub(crate) fn node(sqlstate: &'static str, message: &'static str) -> Self {
        Self {
            guest: postgres::SqlError {
                sqlstate: sqlstate.to_owned(),
                message: message.to_owned(),
                detail: None,
                statement: None,
            },
            server: String::new(),
            cut: false,
        }
    }

    /// The failed statement's index, in a batch.
    pub(crate) fn set_statement(&mut self, index: Option<u32>) {
        self.guest.statement = index;
    }
}

impl ServerError<wit_mysql::SqlError> {
    /// A MySQL ERR packet: its error number, SQLSTATE and message.
    pub(crate) fn mysql(code: u16, sqlstate: &str, message: String) -> Self {
        let sqlstate = checked_sqlstate(sqlstate).unwrap_or(MYSQL_UNKNOWN);
        Self {
            guest: wit_mysql::SqlError {
                code,
                sqlstate: sqlstate.to_owned(),
                message: guest_text(sqlstate, Some(code)),
                statement: None,
            },
            cut: message.len() > MAX_SERVER_TEXT,
            server: bounded(message),
        }
    }

    /// The failed statement's index, in a batch.
    pub(crate) fn set_statement(&mut self, index: Option<u32>) {
        self.guest.statement = index;
    }
}

/// `sqlstate` if it is five characters of `0-9` and `A-Z`, as the
/// standard has them.
fn checked_sqlstate(sqlstate: &str) -> Option<&str> {
    (sqlstate.len() == 5
        && sqlstate
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()))
    .then_some(sqlstate)
}

/// At most [`MAX_SERVER_TEXT`] bytes of `text`, cut on a character.
fn bounded(mut text: String) -> String {
    if text.len() > MAX_SERVER_TEXT {
        let mut end = MAX_SERVER_TEXT;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

/// The guest's text for a checked `sqlstate` and, for MySQL, its error
/// number: a name from fixed tables, nothing of the server's. The codes
/// themselves are the record's own fields. `duplicate key (integrity
/// constraint violation); the server's text is in the node's log`.
fn guest_text(sqlstate: &str, code: Option<u16>) -> String {
    let class = class_name(&sqlstate[..2]);
    let name = match code {
        Some(code) => mysql_name(code),
        None => postgres_name(sqlstate),
    };
    match name {
        Some(name) => format!("{name} ({class}); {IN_THE_LOG}"),
        None => format!("{class}; {IN_THE_LOG}"),
    }
}

/// Where the server's own text went.
const IN_THE_LOG: &str = "the server's text is in the node's log";

/// The SQL standard's classes, with PostgreSQL's and MySQL's own.
fn class_name(class: &str) -> &'static str {
    match class {
        "00" => "successful completion",
        "01" => "warning",
        "02" => "no data",
        "03" => "SQL statement not yet complete",
        "08" => "connection exception",
        "09" => "triggered action exception",
        "0A" => "feature not supported",
        "0B" => "invalid transaction initiation",
        "0F" => "locator exception",
        "0L" => "invalid grantor",
        "0P" => "invalid role specification",
        "0Z" => "diagnostics exception",
        "20" => "case not found",
        "21" => "cardinality violation",
        "22" => "data exception",
        "23" => "integrity constraint violation",
        "24" => "invalid cursor state",
        "25" => "invalid transaction state",
        "26" => "invalid SQL statement name",
        "27" => "triggered data change violation",
        "28" => "invalid authorization specification",
        "2B" => "dependent privilege descriptors still exist",
        "2D" => "invalid transaction termination",
        "2F" => "SQL routine exception",
        "34" => "invalid cursor name",
        "38" => "external routine exception",
        "39" => "external routine invocation exception",
        "3B" => "savepoint exception",
        "3D" => "invalid catalog name",
        "3F" => "invalid schema name",
        "40" => "transaction rollback",
        "42" => "syntax error or access rule violation",
        "44" => "with check option violation",
        "53" => "insufficient resources",
        "54" => "program limit exceeded",
        "55" => "object not in prerequisite state",
        "57" => "operator intervention",
        "58" => "system error",
        "72" => "snapshot failure",
        "F0" => "configuration file error",
        "HV" => "foreign data wrapper error",
        "HY" => "general error",
        "P0" => "PL/pgSQL error",
        "XX" => "internal error",
        _ => "server error",
    }
}

/// PostgreSQL's names for the codes an app most often meets.
fn postgres_name(sqlstate: &str) -> Option<&'static str> {
    Some(match sqlstate {
        "22001" => "string data right truncation",
        "22003" => "numeric value out of range",
        "22007" => "invalid datetime format",
        "22012" => "division by zero",
        "22P02" => "invalid text representation",
        "23502" => "not null violation",
        "23503" => "foreign key violation",
        "23505" => "unique violation",
        "23514" => "check violation",
        "23P01" => "exclusion violation",
        "25006" => "read only SQL transaction",
        "25P02" => "in failed SQL transaction",
        "40001" => "serialization failure",
        "40P01" => "deadlock detected",
        "42501" => "insufficient privilege",
        "42601" => "syntax error",
        "42703" => "undefined column",
        "42883" => "undefined function",
        "42P01" => "undefined table",
        "55P03" => "lock not available",
        "57014" => "query canceled",
        "57P01" => "admin shutdown",
        _ => return None,
    })
}

/// MySQL's (and MariaDB's) names for the error numbers an app most often
/// meets.
fn mysql_name(code: u16) -> Option<&'static str> {
    Some(match code {
        1044 | 1045 | 1142 | 1143 | 1227 => "access denied",
        1048 => "column cannot be null",
        1054 => "unknown column",
        1062 => "duplicate key",
        1064 => "syntax error",
        1146 => "unknown table",
        1205 => "lock wait timeout",
        1213 => "deadlock",
        1264 => "value out of range",
        1290 => "refused by a server option",
        1317 => "query interrupted",
        1365 => "division by zero",
        1406 => "data too long",
        1451 | 1452 => "foreign key violation",
        1792 | 1836 => "read-only",
        3024 | 1969 => "statement timeout",
        3819 | 4025 => "check violation",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    const SECRET: &str = "s3cr3t-pw";

    #[test]
    fn no_server_text_reaches_the_guest() {
        // A server that reflects the password in every field it controls:
        // the guest's record holds none of it; the log's half holds it.
        let e = ServerError::postgres(
            "23505",
            &format!("password={SECRET} 'app'@'10.0.0.7'"),
            Some(&format!("Key (k)=({SECRET}) already exists.")),
        );
        assert!(e.server_text().contains(SECRET));
        assert!(!format!("{e:?}").contains(SECRET), "{e:?}");
        let g = e.into_guest();
        assert_eq!(g.sqlstate, "23505");
        assert_eq!(
            g.message,
            "unique violation (integrity constraint violation); the server's text is in the \
             node's log"
        );
        assert_eq!(g.detail, None);
        let e = ServerError::mysql(
            1045,
            "28000",
            format!("Access denied for user 'app'@'10.0.0.7' (using password: {SECRET})"),
        );
        assert!(e.server_text().contains(SECRET));
        let g = e.into_guest();
        assert_eq!((g.code, g.sqlstate.as_str()), (1045, "28000"));
        assert!(!g.message.contains(SECRET) && !g.message.contains("10.0.0.7"));
        assert_eq!(
            g.message,
            "access denied (invalid authorization specification); the server's text is in the \
             node's log"
        );
    }

    #[test]
    fn a_sqlstate_is_five_characters_or_replaced() {
        // The code is the server's text too: anything but five characters
        // of 0-9 and A-Z is replaced, never passed on.
        for bad in [SECRET, "", "2350", "235050", "23a05", "23 05", "2350\u{e9}"] {
            let g = ServerError::postgres(bad, "m", None).into_guest();
            assert_eq!(g.sqlstate, PG_UNKNOWN, "{bad:?}");
            assert!(!g.message.contains(SECRET));
            let g = ServerError::mysql(1, bad, "m".into()).into_guest();
            assert_eq!(g.sqlstate, MYSQL_UNKNOWN, "{bad:?}");
            assert!(!g.message.contains(SECRET));
        }
        // An unknown class and code: a fixed word.
        let g = ServerError::postgres("ZZ999", "m", None).into_guest();
        assert_eq!(
            g.message,
            "server error; the server's text is in the node's log"
        );
    }

    #[test]
    fn the_server_text_is_bounded_on_a_character() {
        let e = ServerError::postgres("XX000", &"\u{e9}".repeat(4000), None);
        assert!(e.server_text().len() <= MAX_SERVER_TEXT);
        assert!(e.server_text().len() > MAX_SERVER_TEXT - 2);
    }

    /// A password of at least [`MIN_REPLACED`] bytes is replaced; a
    /// shorter one is not, or the marker would tell a guest that could
    /// read the log its guess was right (`SELECT 'guess'::int`).
    #[test]
    fn a_long_password_is_replaced_a_short_one_is_not() {
        let mut e = ServerError::postgres("23505", "pw=longsecret9 again longsecret9", None);
        e.redact("longsecret9");
        assert_eq!(e.server_text(), "pw=<password> again <password>");
        let mut e = ServerError::mysql(1045, "28000", "user=alice pw=alice".into());
        e.redact("alice");
        assert_eq!(e.server_text(), "user=alice pw=alice");
        let mut e = ServerError::postgres("23505", "pw=seven77", None);
        e.redact("seven77");
        assert_eq!(e.server_text(), "pw=seven77", "7 bytes");
        e.redact("");
        assert_eq!(e.server_text(), "pw=seven77");
    }

    /// A text cut at [`MAX_SERVER_TEXT`] that ends with the start of the
    /// password has that start replaced too; an uncut text keeps it.
    #[test]
    fn a_password_cut_at_the_bound_is_replaced_in_part() {
        let password = "longsecret9";
        for keep in 1..password.len() {
            let text = format!("{}{password} tail", "x".repeat(MAX_SERVER_TEXT - keep));
            let mut e = ServerError::postgres("22P02", &text, None);
            e.redact(password);
            let t = e.server_text();
            assert!(t.ends_with("x<password>"), "{keep}: {}", &t[t.len() - 20..]);
        }
        let mut e = ServerError::mysql(
            1366,
            "HY000",
            format!("{}longsec", "x".repeat(MAX_SERVER_TEXT)),
        );
        e.redact(password);
        assert!(e.server_text().ends_with("x"), "cut before the password");
        let mut e = ServerError::postgres("22P02", "ends with long", None);
        e.redact(password);
        assert_eq!(e.server_text(), "ends with long", "not cut");
    }

    #[test]
    fn the_nodes_own_error_keeps_its_text() {
        let g = ServerError::node("25P02", "rolled back").into_guest();
        assert_eq!(
            (g.sqlstate.as_str(), g.message.as_str()),
            ("25P02", "rolled back")
        );
    }
}

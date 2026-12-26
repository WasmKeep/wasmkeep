//! What a statement may be, and how values travel (ADR 0032, section 4).
//!
//! Results come back in the text format, whatever their type: every value
//! case but the numbers and `timestamptz` is a string in the WIT, and a
//! type without a case arrives as `other(oid, text)`, its text form
//! (build question 1). The connection is opened with the settings that
//! make those texts what the WIT says (`DateStyle=ISO`, `TimeZone=UTC`,
//! `bytea_output=hex`, `extra_float_digits=3`); a text this host cannot
//! read as its case (a guest changed one of them for its own call) arrives
//! as `other` rather than wrong.
//!
//! Parameters are sent with a type each (build question 2): the OID of
//! their case, `text` as `text` so that `$1::inet` is a cast, `null` and
//! `json` untyped (`0`), so that Postgres types them from the statement
//! (`json` or `jsonb`).

use wasmkeep_wit::wasmkeep::connect::postgres::Value;

pub(super) const BOOL: u32 = 16;
pub(super) const BYTEA: u32 = 17;
pub(super) const NAME: u32 = 19;
pub(super) const INT8: u32 = 20;
pub(super) const INT2: u32 = 21;
pub(super) const INT4: u32 = 23;
pub(super) const TEXT: u32 = 25;
pub(super) const JSON: u32 = 114;
pub(super) const FLOAT4: u32 = 700;
pub(super) const FLOAT8: u32 = 701;
pub(super) const BPCHAR: u32 = 1042;
pub(super) const VARCHAR: u32 = 1043;
pub(super) const DATE: u32 = 1082;
pub(super) const TIME: u32 = 1083;
pub(super) const TIMESTAMP: u32 = 1114;
pub(super) const TIMESTAMPTZ: u32 = 1184;
pub(super) const NUMERIC: u32 = 1700;
pub(super) const UUID: u32 = 2950;
pub(super) const JSONB: u32 = 3802;

/// Microseconds between the Unix epoch and Postgres's (2000-01-01).
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Why a statement is refused before anything is sent, or `None`.
///
/// The first keyword decides, as ADR 0029 checks it, after whitespace and
/// comments: nothing may control the transaction (the host does, in a
/// `batch`), nor change the session for the next caller of a pooled
/// connection where a check of the text can see it. `SET LOCAL` and
/// `SET TRANSACTION` are allowed inside a `batch`, which is a transaction.
/// What the check cannot see (`set_config`, advisory locks) is undone by
/// the `DISCARD ALL` after every call.
pub(super) fn refused(sql: &str, in_batch: bool) -> Option<String> {
    // Fail closed: the statement must start, past whitespace and comments,
    // with a keyword or `(`. A leading `;` (an empty statement PostgreSQL
    // drops, so `;COMMIT` is one statement), or anything this check does
    // not read, is refused.
    let start = past_comments(sql);
    match start.chars().next() {
        None => return None,
        Some(c) if c.is_ascii_alphabetic() || c == '(' => {}
        Some(_) => {
            return Some(
                "a statement must start with a keyword: the host checks it before sending".into(),
            );
        }
    }
    let mut words = keywords(sql);
    let first = words.next()?;
    let second = words.next();
    let refuse = |what: &str| {
        Some(format!(
            "{what} is refused: the host controls transactions and sessions on a pooled connection"
        ))
    };
    match first.as_str() {
        "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "SAVEPOINT" | "RELEASE" => {
            refuse(&first)
        }
        "PREPARE" if second.as_deref() == Some("TRANSACTION") => refuse("PREPARE TRANSACTION"),
        "LISTEN" | "UNLISTEN" | "COPY" | "RESET" => refuse(&first),
        "SET" => match second.as_deref() {
            Some("LOCAL" | "TRANSACTION") if in_batch => None,
            _ if in_batch => refuse("SET outside SET LOCAL"),
            _ => refuse("SET outside a batch"),
        },
        _ => None,
    }
}

/// What PostgreSQL's scanner reads as white space (the vertical tab since
/// PostgreSQL 16; an older server refuses the statement).
const SPACE: [char; 6] = [' ', '\t', '\n', '\r', '\x0b', '\x0c'];

/// `sql` past leading whitespace and comments.
fn past_comments(sql: &str) -> &str {
    let mut rest = sql;
    loop {
        let before = rest.len();
        rest = skip_one(rest);
        if rest.len() == before {
            return rest;
        }
    }
}

/// `rest` past its leading whitespace and at most one comment: a `--`
/// comment ends at a line feed or a carriage return, as PostgreSQL's
/// scanner ends it; a `/* */` comment nests.
fn skip_one(rest: &str) -> &str {
    let rest = rest.trim_start_matches(SPACE);
    if let Some(after) = rest.strip_prefix("--") {
        return after.find(['\n', '\r']).map_or("", |i| &after[i..]);
    }
    if rest.starts_with("/*") {
        let mut depth = 0usize;
        let bytes = rest.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i..].starts_with(b"/*") {
                depth += 1;
                i += 2;
            } else if bytes[i..].starts_with(b"*/") {
                depth -= 1;
                i += 2;
                if depth == 0 {
                    break;
                }
            } else {
                i += 1;
            }
        }
        return rest.get(i..).unwrap_or("");
    }
    rest
}

/// The statement's leading keywords, uppercased, past whitespace and
/// comments.
fn keywords(sql: &str) -> impl Iterator<Item = String> + '_ {
    let mut rest = sql;
    std::iter::from_fn(move || {
        loop {
            rest = rest.trim_start_matches(SPACE);
            if rest.starts_with("--") || rest.starts_with("/*") {
                rest = skip_one(rest);
            } else {
                break;
            }
        }
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        let word = rest[..end].to_ascii_uppercase();
        rest = &rest[end..];
        Some(word)
    })
}

/// A parameter on the wire: its type OID, its format (0 text, 1 binary)
/// and its bytes (`None` for NULL).
pub(super) struct Param {
    pub(super) oid: u32,
    pub(super) format: i16,
    pub(super) bytes: Option<Vec<u8>>,
}

pub(super) fn param(v: &Value) -> Param {
    let text = |oid: u32, s: String| Param {
        oid,
        format: 0,
        bytes: Some(s.into_bytes()),
    };
    match v {
        Value::Null => Param {
            oid: 0,
            format: 0,
            bytes: None,
        },
        Value::Boolean(b) => text(BOOL, if *b { "t" } else { "f" }.into()),
        Value::Int16(n) => text(INT2, n.to_string()),
        Value::Int32(n) => text(INT4, n.to_string()),
        Value::Int64(n) => text(INT8, n.to_string()),
        Value::Float32(f) => text(FLOAT4, float_text(f64::from(*f), f.to_string())),
        Value::Float64(f) => text(FLOAT8, float_text(*f, f.to_string())),
        Value::Text(s) => text(TEXT, s.clone()),
        Value::Bytea(b) => Param {
            oid: BYTEA,
            format: 1,
            bytes: Some(b.clone()),
        },
        Value::Numeric(s) => text(NUMERIC, s.clone()),
        Value::Uuid(s) => text(UUID, s.clone()),
        Value::Json(s) => text(0, s.clone()),
        Value::Date(s) => text(DATE, s.clone()),
        Value::Time(s) => text(TIME, s.clone()),
        Value::Timestamp(s) => text(TIMESTAMP, s.clone()),
        Value::Timestamptz(micros) => Param {
            oid: TIMESTAMPTZ,
            format: 1,
            bytes: Some(
                micros
                    .saturating_sub(PG_EPOCH_MICROS)
                    .to_be_bytes()
                    .to_vec(),
            ),
        },
        Value::Other((oid, s)) => text(*oid, s.clone()),
    }
}

/// A float's text as Postgres reads it: `NaN`, `Infinity`, `-Infinity`,
/// else Rust's shortest exact form.
fn float_text(f: f64, shown: String) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else {
        shown
    }
}

/// The bytes a value holds outside its own slot, as the host's copy of it
/// counts them ([`super::pool::lifted_bytes`]).
pub(super) fn payload_len(v: &Value) -> usize {
    match v {
        Value::Text(s)
        | Value::Numeric(s)
        | Value::Uuid(s)
        | Value::Json(s)
        | Value::Date(s)
        | Value::Time(s)
        | Value::Timestamp(s)
        | Value::Other((_, s)) => s.len(),
        Value::Bytea(b) => b.len(),
        _ => 0,
    }
}

/// The bytes a value takes in a request, for the request cap.
pub(super) fn param_len(v: &Value) -> usize {
    match v {
        Value::Text(s)
        | Value::Numeric(s)
        | Value::Uuid(s)
        | Value::Json(s)
        | Value::Date(s)
        | Value::Time(s)
        | Value::Timestamp(s)
        | Value::Other((_, s)) => s.len() + 8,
        Value::Bytea(b) => b.len() + 8,
        _ => 16,
    }
}

/// A column's text, as its value case; `None` for text that is not UTF-8.
pub(super) fn value(oid: u32, raw: &[u8]) -> Option<Value> {
    let text = std::str::from_utf8(raw).ok()?;
    Some(typed(oid, text))
}

fn typed(oid: u32, text: &str) -> Value {
    let other = || Value::Other((oid, text.to_owned()));
    match oid {
        BOOL => match text {
            "t" => Value::Boolean(true),
            "f" => Value::Boolean(false),
            _ => other(),
        },
        INT2 => text.parse().map_or_else(|_| other(), Value::Int16),
        INT4 => text.parse().map_or_else(|_| other(), Value::Int32),
        INT8 => text.parse().map_or_else(|_| other(), Value::Int64),
        FLOAT4 => text.parse().map_or_else(|_| other(), Value::Float32),
        FLOAT8 => text.parse().map_or_else(|_| other(), Value::Float64),
        TEXT | VARCHAR | BPCHAR | NAME => Value::Text(text.to_owned()),
        BYTEA => text
            .strip_prefix("\\x")
            .and_then(unhex)
            .map_or_else(other, Value::Bytea),
        NUMERIC => Value::Numeric(text.to_owned()),
        UUID => Value::Uuid(text.to_owned()),
        JSON | JSONB => Value::Json(text.to_owned()),
        DATE if iso_date(text).is_some() => Value::Date(text.to_owned()),
        TIME if iso_time(text).is_some() => Value::Time(text.to_owned()),
        TIMESTAMP if timestamp(text).is_some() => Value::Timestamp(text.to_owned()),
        TIMESTAMPTZ => timestamptz(text).map_or_else(other, Value::Timestamptz),
        _ => other(),
    }
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

/// `YYYY-MM-DD` (four digits or more for the year): days since the Unix
/// epoch.
fn iso_date(s: &str) -> Option<i64> {
    let mut parts = s.splitn(3, '-');
    let (y, m, d) = (parts.next()?, parts.next()?, parts.next()?);
    if y.len() < 4 || m.len() != 2 || d.len() != 2 {
        return None;
    }
    let digits = |p: &str| p.bytes().all(|b| b.is_ascii_digit());
    if !(digits(y) && digits(m) && digits(d)) {
        return None;
    }
    if y.len() > 9 {
        return None;
    }
    let (y, m, d): (i64, i64, i64) = (y.parse().ok()?, m.parse().ok()?, d.parse().ok()?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    // Days from civil (H. Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// `HH:MM:SS[.ffffff]`: microseconds since midnight.
fn iso_time(s: &str) -> Option<i64> {
    let (hms, frac) = match s.split_once('.') {
        Some((hms, frac)) => (hms, Some(frac)),
        None => (s, None),
    };
    let mut parts = hms.splitn(3, ':');
    let (h, m, sec) = (parts.next()?, parts.next()?, parts.next()?);
    if h.len() != 2 || m.len() != 2 || sec.len() != 2 {
        return None;
    }
    let (h, m, sec): (i64, i64, i64) = (h.parse().ok()?, m.parse().ok()?, sec.parse().ok()?);
    if h > 24 || m > 59 || sec > 60 {
        return None;
    }
    let micros = match frac {
        None => 0,
        Some(f) if !f.is_empty() && f.len() <= 6 && f.bytes().all(|b| b.is_ascii_digit()) => {
            f.parse::<i64>().ok()? * 10_i64.pow(6 - u32::try_from(f.len()).ok()?)
        }
        Some(_) => return None,
    };
    Some(((h * 60 + m) * 60 + sec) * 1_000_000 + micros)
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]`: microseconds since the Unix epoch, as
/// if UTC.
fn timestamp(s: &str) -> Option<i64> {
    let (date, time) = s.split_once(' ')?;
    iso_date(date)?
        .checked_mul(86_400_000_000)?
        .checked_add(iso_time(time)?)
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]+HH[:MM[:SS]]`: microseconds since the
/// Unix epoch.
fn timestamptz(s: &str) -> Option<i64> {
    let at = s.rfind(['+', '-'])?;
    let (local, offset) = s.split_at(at);
    if !local.contains(' ') {
        return None;
    }
    let sign = if offset.starts_with('-') { -1 } else { 1 };
    let mut parts = offset[1..].split(':');
    let mut seconds = 0i64;
    for (i, unit) in [3600i64, 60, 1].iter().enumerate() {
        match parts.next() {
            Some(p) if p.len() == 2 && p.bytes().all(|b| b.is_ascii_digit()) => {
                seconds += p.parse::<i64>().ok()? * unit;
            }
            None if i > 0 => break,
            _ => return None,
        }
    }
    if parts.next().is_some() {
        return None;
    }
    timestamp(local)?.checked_sub(sign * seconds.checked_mul(1_000_000)?)
}

/// The rows a command changed, from its tag (`INSERT 0 3`, `UPDATE 2`);
/// zero for a tag without a count.
pub(super) fn changed(tag: &str) -> u64 {
    tag.rsplit(' ')
        .next()
        .and_then(|n| n.parse().ok())
        .filter(|_| tag.contains(' '))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value_of(oid: u32, raw: &[u8]) -> Value {
        value(oid, raw).unwrap()
    }

    #[test]
    fn invalid_text_and_extreme_dates_never_panic() {
        assert!(value(TEXT, &[0xff, 0xfe]).is_none());
        same(
            value_of(TIMESTAMPTZ, b"999999999-01-01 00:00:00+00"),
            Value::Other((TIMESTAMPTZ, "999999999-01-01 00:00:00+00".into())),
        );
        same(
            value_of(DATE, b"9999999999-01-01"),
            Value::Other((DATE, "9999999999-01-01".into())),
        );
        same(
            value_of(TIMESTAMPTZ, b"2026-01-01 00:00:00+99:99:99"),
            Value::Timestamptz(1_767_225_600_000_000 - (99 * 3600 + 99 * 60 + 99) * 1_000_000),
        );
    }

    /// Values compare by their `Debug` form: the generated type has no
    /// `PartialEq`.
    fn same(a: Value, b: Value) {
        assert_eq!(format!("{a:?}"), format!("{b:?}"));
    }

    #[test]
    fn statements_that_control_the_transaction_or_the_session_are_refused() {
        for sql in [
            "BEGIN",
            "  begin;",
            "-- note\nCOMMIT",
            "/* a /* nested */ comment */ rollback",
            "START TRANSACTION",
            "SAVEPOINT a",
            "RELEASE a",
            "END",
            "ABORT",
            "PREPARE TRANSACTION 'x'",
            "LISTEN chan",
            "UNLISTEN *",
            "COPY t FROM STDIN",
            "SET search_path = x",
            "RESET ALL",
        ] {
            assert!(refused(sql, false).is_some(), "{sql}");
        }
        for sql in ["BEGIN", "COMMIT", "SET search_path = x", "RESET ALL"] {
            assert!(refused(sql, true).is_some(), "{sql} in a batch");
        }
        for sql in [
            "SET LOCAL statement_timeout = 10",
            "SET TRANSACTION READ ONLY",
        ] {
            assert!(refused(sql, true).is_none(), "{sql} in a batch");
            assert!(refused(sql, false).is_some(), "{sql} alone");
        }
        for sql in [
            "SELECT 1",
            "insert into begin_log values (1)",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "PREPARE p AS SELECT 1",
            "SELECT set_config('statement_timeout', '0', false)",
            "",
        ] {
            assert!(refused(sql, false).is_none(), "{sql}");
        }
    }

    #[test]
    fn texts_read_as_their_case_or_as_other() {
        same(value_of(BOOL, b"t"), Value::Boolean(true));
        same(value_of(INT8, b"-9"), Value::Int64(-9));
        same(value_of(FLOAT8, b"Infinity"), Value::Float64(f64::INFINITY));
        same(value_of(BYTEA, b"\\x00ff"), Value::Bytea(vec![0, 255]));
        same(value_of(BYTEA, b"abc"), Value::Other((BYTEA, "abc".into())));
        same(
            value_of(TIMESTAMPTZ, b"1970-01-01 00:00:01.5+00"),
            Value::Timestamptz(1_500_000),
        );
        same(
            value_of(TIMESTAMPTZ, b"2000-01-01 02:00:00+02"),
            Value::Timestamptz(PG_EPOCH_MICROS),
        );
        same(
            value_of(TIMESTAMPTZ, b"1969-12-31 19:00:00-05:00"),
            Value::Timestamptz(0),
        );
        same(
            value_of(TIMESTAMPTZ, b"infinity"),
            Value::Other((TIMESTAMPTZ, "infinity".into())),
        );
        same(
            value_of(DATE, b"2026-11-14"),
            Value::Date("2026-11-14".into()),
        );
        same(
            value_of(DATE, b"11/14/2026"),
            Value::Other((DATE, "11/14/2026".into())),
        );
        same(
            value_of(869, b"10.0.0.1"),
            Value::Other((869, "10.0.0.1".into())),
        );
        assert_eq!(changed("INSERT 0 3"), 3);
        assert_eq!(changed("UPDATE 12"), 12);
        assert_eq!(changed("CREATE TABLE"), 0);
    }

    #[test]
    fn timestamptz_parameters_are_microseconds_from_the_postgres_epoch() {
        let p = param(&Value::Timestamptz(PG_EPOCH_MICROS + 1));
        assert_eq!((p.oid, p.format), (TIMESTAMPTZ, 1));
        assert_eq!(p.bytes.unwrap(), 1i64.to_be_bytes());
        assert_eq!(param(&Value::Text("x".into())).oid, TEXT);
        assert_eq!(param(&Value::Json("{}".into())).oid, 0);
        assert!(param(&Value::Null).bytes.is_none());
        assert_eq!(
            param(&Value::Float64(f64::NAN)).bytes.unwrap(),
            b"NaN".to_vec()
        );
    }

    /// Where the nearest short digits read back as another double.
    #[test]
    fn a_real_is_sent_and_read_as_the_same_double() {
        let lines = include_str!("../../../wasmkeep-sdk/src/real-vectors.txt");
        for line in lines.lines().filter(|l| !l.starts_with('#')) {
            let v = f64::from_bits(u64::from_str_radix(&line[..16], 16).unwrap());
            let sent = param(&Value::Float64(v)).bytes.unwrap();
            assert!(
                matches!(value_of(FLOAT8, &sent), Value::Float64(got) if got.to_bits() == v.to_bits()),
                "{line}"
            );
        }
    }
}

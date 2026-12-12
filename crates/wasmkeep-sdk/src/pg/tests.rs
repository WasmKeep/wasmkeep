//! The shared vectors (`*-vectors.txt`, read by the TypeScript SDK too) and
//! the conversions. The host calls themselves need a node: the connector's
//! suites run them against PostgreSQL.

use super::*;

fn lines(s: &str) -> impl Iterator<Item = &str> {
    s.lines().filter(|s| !s.is_empty() && !s.starts_with('#'))
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

/// A wire value as the vectors write it: its case, a space, its payload.
fn wire(s: &str) -> Value {
    let (tag, rest) = s.split_once(' ').unwrap_or((s, ""));
    match tag {
        "null" => Value::Null,
        "boolean" => Value::Boolean(rest.parse().unwrap()),
        "int16" => Value::Int16(rest.parse().unwrap()),
        "int32" => Value::Int32(rest.parse().unwrap()),
        "int64" => Value::Int64(rest.parse().unwrap()),
        "float32" => Value::Float32(rest.parse().unwrap()),
        "float64" => Value::Float64(rest.parse().unwrap()),
        "text" => Value::Text(rest.into()),
        "bytea" => Value::Bytea(unhex(rest)),
        "numeric" => Value::Numeric(rest.into()),
        "uuid" => Value::Uuid(rest.into()),
        "json" => Value::Json(rest.into()),
        "date" => Value::Date(rest.into()),
        "time" => Value::Time(rest.into()),
        "timestamp" => Value::Timestamp(rest.into()),
        "timestamptz" => Value::Timestamptz(rest.parse().unwrap()),
        "other" => {
            let (oid, text) = rest.split_once(' ').unwrap();
            Value::Other((oid.parse().unwrap(), text.into()))
        }
        _ => panic!("unknown wire value {s}"),
    }
}

/// A parameter as Rust code writes it, through `params!`'s conversions.
fn native(s: &str) -> Value {
    let (tag, rest) = s.split_once(' ').unwrap_or((s, ""));
    match tag {
        "bool" => params![rest.parse::<bool>().unwrap()].remove(0),
        "int" | "big" => params![rest.parse::<i64>().unwrap()].remove(0),
        "float" => params![rest.parse::<f64>().unwrap()].remove(0),
        "text" => params![rest].remove(0),
        "bytes" => params![unhex(rest)].remove(0),
        "none" => params![None::<i64>].remove(0),
        "int16" => Value::from(rest.parse::<i16>().unwrap()),
        "int32" => Value::from(rest.parse::<i32>().unwrap()),
        "float32" => Value::from(rest.parse::<f32>().unwrap()),
        "float64" => Value::from(rest.parse::<f64>().unwrap()),
        // Typed values with no Rust type of their own: the case itself.
        _ => wire(s),
    }
}

#[test]
fn param_vectors() {
    let mut seen = 0;
    for line in lines(include_str!("param-vectors.txt")) {
        let (native_s, wire_s) = line.split_once('|').unwrap();
        assert_eq!(native(native_s), wire(wire_s), "{line}");
        seen += 1;
    }
    assert!(seen >= 20);
}

#[test]
fn value_vectors() {
    let mut seen = 0;
    for line in lines(include_str!("value-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let v = wire(p[0]);
        match p[1] {
            "null" => assert!(v.is_null(), "{line}"),
            "bool" => assert_eq!(v.as_bool(), Some(p[2] == "true"), "{line}"),
            "int" => assert_eq!(v.as_i64(), Some(p[2].parse().unwrap()), "{line}"),
            "float" => {
                let want: f64 = p[2].parse().unwrap();
                let got = v.as_f64().unwrap();
                assert!(got == want || (got.is_nan() && want.is_nan()), "{line}");
            }
            "text" => assert_eq!(v.as_str(), Some(p[2]), "{line}"),
            "bytes" => assert_eq!(v.as_bytes().map(hex).as_deref(), Some(p[2]), "{line}"),
            other => panic!("unknown class {other}"),
        }
        // Each class answers its own accessor only (ints also read as
        // floats where exact, as in the storage `Value`).
        if p[1] != "text" {
            assert_eq!(v.as_str(), None, "{line}");
        }
        if p[1] != "bytes" {
            assert_eq!(v.as_bytes(), None, "{line}");
        }
        if p[1] != "int" {
            assert_eq!(v.as_i64(), None, "{line}");
        }
        seen += 1;
    }
    assert!(seen >= 18);
}

#[test]
fn rows_vectors() {
    let mut seen = 0;
    for line in lines(include_str!("rows-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let columns = p[0]
            .split(',')
            .map(|c| {
                let (name, oid) = c.split_once(':').unwrap();
                Column {
                    name: name.into(),
                    type_oid: oid.parse().unwrap(),
                }
            })
            .collect();
        let values = p[1]
            .split('/')
            .map(|row| row.split(';').map(wire).collect())
            .collect();
        let rows = Rows { columns, values };
        let got = rows.get(p[2].parse().unwrap(), p[3]);
        let want = (p[4] != "-").then(|| wire(p[4]));
        assert_eq!(got, want.as_ref(), "{line}");
        seen += 1;
    }
    assert!(seen >= 6);
}

#[test]
fn error_vectors() {
    let none = |s: &str| (s != "-").then(|| s.to_owned());
    let mut seen = 0;
    for line in lines(include_str!("error-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let call = match p[0] {
            "query" => Call::Query,
            "exec" => Call::Exec,
            "batch" => Call::Batch,
            "transaction" => Call::Transaction,
            other => panic!("unknown call {other}"),
        };
        let text = p[2].to_owned();
        let e = match p[1] {
            "sql" => wit::Error::Sql(SqlError {
                sqlstate: p[3].into(),
                message: text,
                detail: none(p[5]),
                statement: none(p[4]).map(|s| s.parse().unwrap()),
            }),
            "not-allowed" => wit::Error::Connect(ConnectError::NotAllowed(text)),
            "unavailable" => wit::Error::Connect(ConnectError::Unavailable(text)),
            "timeout" => wit::Error::Connect(ConnectError::Timeout),
            "unknown-outcome" => wit::Error::Connect(ConnectError::UnknownOutcome(text)),
            "too-large" => wit::Error::Connect(ConnectError::TooLarge),
            other => panic!("unknown error {other}"),
        };
        let e = Error::lift(e, call);
        assert_eq!(e.kind(), p[6], "{line}");
        assert_eq!(e.is_unknown_outcome(), p[7] == "yes", "{line}");
        assert_eq!(e.is_safe_to_retry(), p[8] == "yes", "{line}");
        assert_eq!(e.to_string(), p[9], "{line}");
        assert_eq!(e.sqlstate(), none(p[3]).as_deref(), "{line}");
        seen += 1;
    }
    assert!(seen >= 18);
}

#[test]
fn statements_and_outcomes() {
    let s = exec_stmt("INSERT INTO t VALUES ($1, $2)", &params![1_i32, "a"]);
    assert!(!s.rows);
    assert_eq!(s.params, vec![Value::Int32(1), Value::Text("a".into())]);
    assert!(query_stmt("SELECT 1", &[]).rows);
    assert_eq!(Outcome::Changed(3).changed(), Some(3));
    assert_eq!(Outcome::Changed(3).rows(), None);
    assert_eq!(Options::timeout_ms(250).timeout_ms, Some(250));
    assert_eq!(Options::default().timeout_ms, None);
    // Widths kept; unsigned widened so that every value fits.
    assert_eq!(
        params![1_u8, 1_u16, u32::MAX, Some(true), None::<&str>],
        vec![
            Value::Int16(1),
            Value::Int32(1),
            Value::Int64(i64::from(u32::MAX)),
            Value::Boolean(true),
            Value::Null
        ]
    );
}

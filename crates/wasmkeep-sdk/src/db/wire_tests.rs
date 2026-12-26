//! The client's side of the wire, against the vectors that every SDK reads.

use super::*;

const VECTORS: &str = include_str!("wire-vectors.txt");

fn bytes(hex: &str) -> Vec<u8> {
    wire::unhex(hex).unwrap()
}

fn text(hex: &str) -> String {
    String::from_utf8(bytes(hex)).unwrap()
}

fn value(s: &str) -> Value {
    let Some((tag, v)) = s.split_once(':') else {
        assert_eq!(s, "null");
        return Value::Null;
    };
    match tag {
        "int" => Value::Integer(v.parse().unwrap()),
        "real" => Value::Real(f64::from_bits(u64::from_str_radix(v, 16).unwrap())),
        "text" => Value::Text(text(v)),
        "blob" => Value::Blob(bytes(v)),
        _ => panic!("{s}"),
    }
}

/// A value as the vectors write it (a NaN has one spelling).
fn spelled(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Integer(i) => format!("int:{i}"),
        Value::Real(r) if r.is_nan() => "real:7ff8000000000000".into(),
        Value::Real(r) => format!("real:{:016x}", r.to_bits()),
        Value::Text(s) => format!("text:{}", wire::hex(s.as_bytes())),
        Value::Blob(b) => format!("blob:{}", wire::hex(b)),
    }
}

fn joined<T>(items: &[T], one: impl Fn(&T) -> String) -> String {
    items.iter().map(one).collect::<Vec<_>>().join(",")
}

fn statements(s: &str) -> Vec<Statement> {
    s.split(" ;; ")
        .filter(|s| !s.is_empty())
        .map(|s| {
            let mut f = s.splitn(3, ' ');
            let (kind, values, sql) = (f.next(), f.next().unwrap(), f.next().unwrap());
            Statement {
                sql: sql.into(),
                params: match values {
                    "-" => vec![],
                    v => v.split(',').map(value).collect(),
                },
                rows: kind == Some("query"),
            }
        })
        .collect()
}

fn result(r: &Result<Vec<Outcome>, Error>) -> String {
    let e = match r {
        Ok(outcomes) => {
            return outcomes
                .iter()
                .map(|o| match o {
                    Outcome::Changes(n) => format!("changes {n}"),
                    Outcome::Rows(rows) => {
                        let columns = joined(&rows.columns, |c| wire::hex(c.as_bytes()));
                        let mut s = String::from("rows ");
                        s.push_str(if columns.is_empty() { "-" } else { &columns });
                        for row in &rows.values {
                            s.push(' ');
                            s.push_str(&joined(row, spelled));
                        }
                        s
                    }
                })
                .collect::<Vec<_>>()
                .join(" ;; ");
        }
        Err(e) => e,
    };
    let at = |i: Option<usize>| i.map_or("-".into(), |i| i.to_string());
    let (kind, sql, statement) = match e {
        Error::Sql {
            kind, statement, ..
        } => ("sql", kind_name(*kind), at(*statement)),
        Error::NotAllowed { statement, .. } => ("not-allowed", "-", at(Some(*statement))),
        Error::TooLarge(_) => ("too-large", "-", at(None)),
        Error::Call(_) => ("call", "-", at(None)),
        Error::Refused(..) => ("refused", "-", at(None)),
    };
    format!("error {kind} {sql} {statement} {e}")
}

#[test]
fn the_wire_is_the_one_of_every_sdk() {
    let mut seen = 0;
    let mut wrong = Vec::new();
    for line in VECTORS
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        seen += 1;
        let f: Vec<&str> = line.split('|').collect();
        let (got, want) = match f[..] {
            ["request", s, body] => {
                let sent = encode_request(&statements(s));
                if !s.is_empty() && sent == body {
                    let read = decode_request(body.as_bytes(), &Limits::default()).unwrap();
                    assert_eq!(encode_request(&read), body, "and the class reads it");
                }
                (sent, body)
            }
            ["answer", status, asked, body, want] => {
                let body = body
                    .strip_prefix("hex:")
                    .map_or_else(|| body.as_bytes().to_vec(), bytes);
                let asked: Vec<Statement> = asked
                    .split(',')
                    .filter(|a| *a != "-")
                    .map(|a| Statement {
                        sql: "x".into(),
                        params: vec![],
                        rows: a == "query",
                    })
                    .collect();
                let got = decode_reply(status.parse().unwrap(), &body, &asked);
                (result(&got), want)
            }
            _ => panic!("{line}"),
        };
        if got != want {
            wrong.push(format!("{line}\n  got {got}"));
        }
    }
    assert!(seen > 170, "{seen}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

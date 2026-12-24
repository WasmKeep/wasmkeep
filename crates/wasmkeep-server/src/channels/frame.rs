//! The channel socket's frame (ADR 0050, section 2): text messages are
//! control frames, one flat JSON object each; binary messages are data, a
//! kind byte and a channel number before the message.
//!
//! Everything here is pure: the socket's task decides what a frame does,
//! this module only says what it is, or why it closes the socket.

use super::{MAX_MESSAGE, MAX_PATH, MAX_REASON};

/// The largest control frame a side may send.
pub(crate) const MAX_CONTROL: usize = 16_384;
/// The most keys a control frame may have.
const MAX_KEYS: usize = 8;
/// A window's byte count, and a credit's: 1 to 4 MiB.
pub(crate) const MAX_WINDOW_BYTES: u32 = 4 * 1024 * 1024;
/// A window's message count, and a credit's: 1 to 256.
pub(crate) const MAX_WINDOW_MESSAGES: u32 = 256;

/// Why a frame closes the socket, with the close code it gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Violation {
    /// 1002: the frame breaks the protocol; the text says how.
    Protocol(&'static str),
    /// 1007: a data message marked text that is not UTF-8.
    NotUtf8,
    /// 1009: a data message over 1 MiB.
    TooBig,
}

impl Violation {
    /// The close code.
    pub(crate) fn code(self) -> u16 {
        match self {
            Self::Protocol(_) => 1002,
            Self::NotUtf8 => 1007,
            Self::TooBig => 1009,
        }
    }

    /// The close reason (short, and never the client's own bytes).
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Protocol(why) => why,
            Self::NotUtf8 => "data marked text is not UTF-8",
            Self::TooBig => "message too big",
        }
    }
}

/// A control frame from the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientFrame {
    /// Open channel `c` at path `p`, with the client's first window.
    Sub {
        c: u32,
        p: String,
        w: Option<u32>,
        m: Option<u32>,
    },
    /// End channel `c`, as a client's close frame does.
    Unsub {
        c: u32,
        code: Option<u16>,
        r: Option<String>,
    },
    /// The client can take `n` more bytes and `m` more messages on `c`.
    Credit { c: u32, n: u32, m: u32 },
    /// An unknown type: ignored, so version 1 can gain frames of the shape
    /// [`parse_object`] takes, and no other (ADR 0050, section 2).
    Ignored,
}

/// The kind of a data message: byte 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Binary,
    Text,
}

/// A JSON value in a control frame: only strings and integers exist.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Value {
    Str(String),
    /// Kept wide enough that no valid number overflows; anything larger
    /// is out of every range anyway.
    Int(i128),
}

/// Parses one control frame (a text message from the client).
pub(crate) fn parse_client(text: &str) -> Result<ClientFrame, Violation> {
    let fields = parse_object(text)?;
    let get = |key: &str| fields.iter().find(|(k, _)| k == key).map(|(_, v)| v);
    let t = match get("t") {
        Some(Value::Str(t)) => t.as_str(),
        Some(Value::Int(_)) => return Err(Violation::Protocol("t is not a string")),
        None => return Err(Violation::Protocol("a control frame without t")),
    };
    let int = |key: &'static str, lo: i128, hi: i128| -> Result<Option<i128>, Violation> {
        match get(key) {
            None => Ok(None),
            Some(Value::Int(n)) if (lo..=hi).contains(n) => Ok(Some(*n)),
            Some(Value::Int(_)) => Err(Violation::Protocol("a number out of range")),
            Some(Value::Str(_)) => Err(Violation::Protocol("a number that is a string")),
        }
    };
    let string = |key: &'static str| -> Result<Option<&str>, Violation> {
        match get(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.as_str())),
            Some(Value::Int(_)) => Err(Violation::Protocol("a string that is a number")),
        }
    };
    // Each conversion below is in range by the bounds checked first.
    let narrow = |n: i128| u32::try_from(n).unwrap_or(u32::MAX);
    let channel = || -> Result<u32, Violation> {
        int("c", 1, i128::from(u32::MAX))?
            .map(narrow)
            .ok_or(Violation::Protocol("a frame without c"))
    };
    let window_bytes = |key| int(key, 1, i128::from(MAX_WINDOW_BYTES));
    let window_messages = |key| int(key, 1, i128::from(MAX_WINDOW_MESSAGES));
    match t {
        "sub" => {
            let c = channel()?;
            let p = string("p")?.ok_or(Violation::Protocol("a sub without p"))?;
            if !is_path(p) {
                return Err(Violation::Protocol("p is not a path and query"));
            }
            Ok(ClientFrame::Sub {
                c,
                p: p.to_owned(),
                w: window_bytes("w")?.map(narrow),
                m: window_messages("m")?.map(narrow),
            })
        }
        "unsub" => {
            let c = channel()?;
            let code = match int("code", 1000, 4999)? {
                None => None,
                Some(code) if code == 1000 || code >= 3000 => u16::try_from(code).ok(),
                Some(_) => return Err(Violation::Protocol("a close code a client may not send")),
            };
            let r = string("r")?;
            if r.is_some_and(|r| r.len() > MAX_REASON) {
                return Err(Violation::Protocol("a reason over 123 bytes"));
            }
            Ok(ClientFrame::Unsub {
                c,
                code,
                r: r.map(str::to_owned),
            })
        }
        "credit" => {
            let c = channel()?;
            let n = window_bytes("n")?;
            let m = window_messages("m")?;
            if n.is_none() && m.is_none() {
                return Err(Violation::Protocol("a credit of nothing"));
            }
            Ok(ClientFrame::Credit {
                c,
                n: n.map_or(0, narrow),
                m: m.map_or(0, narrow),
            })
        }
        _ => Ok(ClientFrame::Ignored),
    }
}

/// Whether `p` is a path and query a `sub` may name: starts with `/`, at
/// most 8,192 bytes, and is its own parse (no fragment, nothing a URI
/// would rewrite).
pub(crate) fn is_path(p: &str) -> bool {
    p.starts_with('/')
        && p.len() <= MAX_PATH
        && p.parse::<hyper::http::uri::PathAndQuery>()
            .is_ok_and(|parsed| parsed.as_str() == p)
}

/// Parses a data message (a binary message on a channel socket): its
/// channel, its kind and the message. A text message's rest is checked to
/// be UTF-8, since the actor receives it as a string.
pub(crate) fn parse_data(bytes: &[u8]) -> Result<(u32, Kind, &[u8]), Violation> {
    let [kind, a, b, c, d, rest @ ..] = bytes else {
        return Err(Violation::Protocol("data shorter than its header"));
    };
    let kind = match kind {
        0 => Kind::Binary,
        1 => Kind::Text,
        _ => return Err(Violation::Protocol("data of an unknown kind")),
    };
    let channel = u32::from_be_bytes([*a, *b, *c, *d]);
    if channel == 0 {
        return Err(Violation::Protocol("data on channel 0"));
    }
    if rest.len() > MAX_MESSAGE {
        return Err(Violation::TooBig);
    }
    if kind == Kind::Text && std::str::from_utf8(rest).is_err() {
        return Err(Violation::NotUtf8);
    }
    Ok((channel, kind, rest))
}

/// A data message for the client: the header, then `payload`.
pub(crate) fn encode_data(channel: u32, kind: Kind, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(match kind {
        Kind::Binary => 0,
        Kind::Text => 1,
    });
    out.extend_from_slice(&channel.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// A control frame for the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServerFrame {
    /// The socket's limits and the window the host gives each channel.
    Hello {
        max: u32,
        pending: u32,
        w: u32,
        m: u32,
    },
    /// The actor accepted channel `c`.
    Open { c: u32 },
    /// Channel `c` was not opened: the status a hand-off would have got,
    /// its `Retry-After` (0: none), and a reason.
    Refused { c: u32, s: u16, a: u32, r: String },
    /// Channel `c` ended, with the code and reason of its socket's close.
    Closed { c: u32, code: u16, r: String },
    /// The host can take `n` more bytes and `m` more messages on `c`.
    Credit { c: u32, n: u32, m: u32 },
    /// The node closes this socket in `d` seconds.
    Going { d: u32 },
}

impl ServerFrame {
    /// The frame as the text message the client reads.
    pub(crate) fn to_json(&self) -> String {
        match self {
            Self::Hello { max, pending, w, m } => {
                format!(r#"{{"t":"hello","v":1,"max":{max},"pending":{pending},"w":{w},"m":{m}}}"#)
            }
            Self::Open { c } => format!(r#"{{"t":"open","c":{c}}}"#),
            Self::Refused { c, s, a, r } => format!(
                r#"{{"t":"refused","c":{c},"s":{s},"a":{a},"r":{}}}"#,
                quote(&cut_reason(r))
            ),
            Self::Closed { c, code, r } => format!(
                r#"{{"t":"closed","c":{c},"code":{code},"r":{}}}"#,
                quote(&cut_reason(r))
            ),
            Self::Credit { c, n, m } => {
                // A count of zero is left out: its range starts at 1.
                let mut out = format!(r#"{{"t":"credit","c":{c}"#);
                if *n > 0 {
                    out.push_str(&format!(r#","n":{n}"#));
                }
                if *m > 0 {
                    out.push_str(&format!(r#","m":{m}"#));
                }
                out.push('}');
                out
            }
            Self::Going { d } => format!(r#"{{"t":"going","d":{d}}}"#),
        }
    }
}

/// `reason` cut at a character boundary within 123 bytes.
pub(crate) fn cut_reason(reason: &str) -> String {
    let mut cut = reason.len().min(MAX_REASON);
    while !reason.is_char_boundary(cut) {
        cut -= 1;
    }
    reason[..cut].to_owned()
}

/// `s` as a JSON string.
fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Parses one flat JSON object: string keys, each once, at most eight;
/// every value a string or an integer (no fraction, no exponent). Every
/// reader of `wasmkeep.channels.v1` closes the socket on anything else, so
/// a frame of another shape belongs to a v2, under a token of its own.
fn parse_object(text: &str) -> Result<Vec<(String, Value)>, Violation> {
    if text.len() > MAX_CONTROL {
        return Err(Violation::Protocol("a control frame over 16384 bytes"));
    }
    let mut p = Parser {
        bytes: text.as_bytes(),
        at: 0,
    };
    let bad = Violation::Protocol("a control frame that is not one flat JSON object");
    p.space();
    p.expect(b'{').ok_or(bad)?;
    let mut fields: Vec<(String, Value)> = Vec::new();
    p.space();
    if p.peek() == Some(b'}') {
        p.at += 1;
    } else {
        loop {
            p.space();
            let key = p.string().ok_or(bad)?;
            p.space();
            p.expect(b':').ok_or(bad)?;
            p.space();
            let value = match p.peek() {
                Some(b'"') => Value::Str(p.string().ok_or(bad)?),
                Some(b'-' | b'0'..=b'9') => Value::Int(p.integer()?),
                _ => return Err(bad),
            };
            if fields.iter().any(|(k, _)| *k == key) {
                return Err(Violation::Protocol("a repeated key"));
            }
            if fields.len() == MAX_KEYS {
                return Err(Violation::Protocol("more than 8 keys"));
            }
            fields.push((key, value));
            p.space();
            match p.next() {
                Some(b',') => {}
                Some(b'}') => break,
                _ => return Err(bad),
            }
        }
    }
    p.space();
    if p.at != p.bytes.len() {
        return Err(bad);
    }
    Ok(fields)
}

struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }
    fn next(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.at += 1;
        Some(b)
    }
    fn expect(&mut self, b: u8) -> Option<()> {
        (self.next()? == b).then_some(())
    }
    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    /// A JSON integer: an optional minus, then `0` or a digit run not
    /// starting with `0`; a fraction or an exponent is refused.
    fn integer(&mut self) -> Result<i128, Violation> {
        let start = self.at;
        if self.peek() == Some(b'-') {
            self.at += 1;
        }
        let digits = self.at;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.at += 1;
        }
        let run = &self.bytes[digits..self.at];
        let malformed = Violation::Protocol("a number that is not a JSON integer");
        if run.is_empty() || (run.len() > 1 && run[0] == b'0') {
            return Err(malformed);
        }
        if matches!(self.peek(), Some(b'.' | b'e' | b'E')) {
            return Err(malformed);
        }
        // Over 30 digits is out of every range: no overflow to handle.
        if run.len() > 30 {
            return Err(Violation::Protocol("a number out of range"));
        }
        std::str::from_utf8(&self.bytes[start..self.at])
            .ok()
            .and_then(|s| s.parse::<i128>().ok())
            .ok_or(malformed)
    }

    /// A JSON string, its escapes decoded; `None` if malformed.
    fn string(&mut self) -> Option<String> {
        self.expect(b'"')?;
        let mut out = String::new();
        loop {
            let start = self.at;
            while let Some(b) = self.peek() {
                if b == b'"' || b == b'\\' || b < 0x20 {
                    break;
                }
                self.at += 1;
            }
            // The input is a &str and the run stops at ASCII: valid UTF-8.
            out.push_str(std::str::from_utf8(&self.bytes[start..self.at]).ok()?);
            match self.next()? {
                b'"' => return Some(out),
                b'\\' => {}
                _ => return None, // a raw control character
            }
            match self.next()? {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'/' => out.push('/'),
                b'b' => out.push('\u{8}'),
                b'f' => out.push('\u{c}'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => {
                    let high = self.hex4()?;
                    let ch = if (0xD800..0xDC00).contains(&high) {
                        self.expect(b'\\')?;
                        self.expect(b'u')?;
                        let low = self.hex4()?;
                        if !(0xDC00..0xE000).contains(&low) {
                            return None;
                        }
                        char::from_u32(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00))?
                    } else {
                        char::from_u32(high)?
                    };
                    out.push(ch);
                }
                _ => return None,
            }
        }
    }

    fn hex4(&mut self) -> Option<u32> {
        let s = self.bytes.get(self.at..self.at + 4)?;
        self.at += 4;
        // Four hex digits, never a sign (`from_str_radix` takes `+`).
        if !s.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        u32::from_str_radix(std::str::from_utf8(s).ok()?, 16).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip() {
        assert_eq!(
            parse_client(r#"{"t":"sub","c":7,"p":"/rooms/a?x=1","w":65536,"m":32}"#),
            Ok(ClientFrame::Sub {
                c: 7,
                p: "/rooms/a?x=1".into(),
                w: Some(65_536),
                m: Some(32),
            })
        );
        assert_eq!(
            parse_client(r#" { "t" : "credit" , "c" : 4294967295 , "n" : 1 } "#),
            Ok(ClientFrame::Credit {
                c: u32::MAX,
                n: 1,
                m: 0
            })
        );
        assert_eq!(
            parse_client(r#"{"t":"unsub","c":1,"code":4000,"r":"bye é"}"#),
            Ok(ClientFrame::Unsub {
                c: 1,
                code: Some(4000),
                r: Some("bye é".into())
            })
        );
        assert_eq!(
            parse_client(r#"{"t":"later","x":"y"}"#),
            Ok(ClientFrame::Ignored)
        );
        assert_eq!(
            parse_data(&encode_data(9, Kind::Text, "é".as_bytes())),
            Ok((9, Kind::Text, "é".as_bytes()))
        );
        let refused = ServerFrame::Refused {
            c: 2,
            s: 403,
            a: 0,
            r: "no \"x\"\n".into(),
        };
        assert_eq!(
            refused.to_json(),
            r#"{"t":"refused","c":2,"s":403,"a":0,"r":"no \"x\"\u000a"}"#
        );
        assert_eq!(
            ServerFrame::Credit { c: 3, n: 0, m: 4 }.to_json(),
            r#"{"t":"credit","c":3,"m":4}"#
        );
    }

    /// What the host writes keeps the shape every v1 reader takes, whatever
    /// its values: a frame that outgrows it is a v2 (ADR 0050, section 2).
    #[test]
    fn every_frame_written_keeps_the_v1_shape() {
        let (c, n) = (u32::MAX, u32::MAX);
        let r = "\u{1}\"\\é".repeat(60);
        for frame in [
            ServerFrame::Hello {
                max: n,
                pending: n,
                w: n,
                m: n,
            },
            ServerFrame::Open { c },
            ServerFrame::Refused {
                c,
                s: 503,
                a: n,
                r: r.clone(),
            },
            ServerFrame::Closed { c, code: 4999, r },
            ServerFrame::Credit { c, n, m: n },
            ServerFrame::Going { d: n },
        ] {
            // A new frame is added here, and above.
            match &frame {
                ServerFrame::Hello { .. }
                | ServerFrame::Open { .. }
                | ServerFrame::Refused { .. }
                | ServerFrame::Closed { .. }
                | ServerFrame::Credit { .. }
                | ServerFrame::Going { .. } => {}
            }
            let text = frame.to_json();
            assert!(parse_object(&text).is_ok(), "{text}");
        }
    }

    #[test]
    fn a_reason_is_cut_at_a_character_boundary() {
        let long = "é".repeat(100);
        let cut = cut_reason(&long);
        assert!(cut.len() <= 123 && cut.len() >= 121);
        assert!(cut.chars().all(|c| c == 'é'));
    }

    /// The shared file of malformed inputs (ADR 0050, section 2): every
    /// case for the server, with the outcome it must give.
    #[test]
    fn the_shared_malformed_inputs_give_their_outcomes() {
        let file = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/channels/frames.json"
        ))
        .expect("the shared cases");
        let cases: serde_json::Value = serde_json::from_str(&file).unwrap();
        let mut ran = 0;
        for case in cases["cases"].as_array().unwrap() {
            let dir = case["dir"].as_str().unwrap();
            if dir == "server" {
                continue; // what a client library reads
            }
            let name = case["name"].as_str().unwrap();
            let expect = &case["expect"];
            let outcome = match case["kind"].as_str().unwrap() {
                "text" => {
                    let text = match &case["input"] {
                        serde_json::Value::String(s) => s.clone(),
                        // A long input, generated: `repeat` times `unit`
                        // inside `before` and `after`.
                        g => format!(
                            "{}{}{}",
                            g["before"].as_str().unwrap(),
                            g["unit"]
                                .as_str()
                                .unwrap()
                                .repeat(g["repeat"].as_u64().unwrap() as usize),
                            g["after"].as_str().unwrap()
                        ),
                    };
                    match parse_client(&text) {
                        Ok(ClientFrame::Ignored) => serde_json::json!({"ignored": true}),
                        Ok(ClientFrame::Sub { c, p, w, m }) => {
                            serde_json::json!({"frame": {"t": "sub", "c": c, "p": p, "w": w, "m": m}})
                        }
                        Ok(ClientFrame::Unsub { c, code, r }) => {
                            serde_json::json!({"frame": {"t": "unsub", "c": c, "code": code, "r": r}})
                        }
                        Ok(ClientFrame::Credit { c, n, m }) => {
                            serde_json::json!({"frame": {"t": "credit", "c": c, "n": n, "m": m}})
                        }
                        Err(v) => serde_json::json!({"close": v.code()}),
                    }
                }
                "binary" => {
                    let bytes = match &case["input"] {
                        serde_json::Value::String(hex) => decode_hex(hex),
                        g => {
                            let mut b = decode_hex(g["head"].as_str().unwrap());
                            b.resize(b.len() + g["zeros"].as_u64().unwrap() as usize, 0);
                            b
                        }
                    };
                    match parse_data(&bytes) {
                        Ok((c, kind, rest)) => serde_json::json!({"data": {
                            "c": c,
                            "kind": if kind == Kind::Text { "text" } else { "binary" },
                            "len": rest.len(),
                        }}),
                        Err(v) => serde_json::json!({"close": v.code()}),
                    }
                }
                other => panic!("{name}: unknown kind {other}"),
            };
            // Only the keys the case states are compared.
            let matches = match (expect.as_object(), outcome.as_object()) {
                (Some(want), Some(got)) => want.iter().all(|(k, v)| match (v, &got.get(k)) {
                    (serde_json::Value::Object(w), Some(serde_json::Value::Object(g))) => {
                        w.iter().all(|(k, v)| g.get(k) == Some(v))
                    }
                    (v, g) => g.as_ref() == Some(&v),
                }),
                _ => false,
            };
            assert!(matches, "{name}: expected {expect}, got {outcome}");
            ran += 1;
        }
        assert!(ran >= 40, "only {ran} cases ran");
    }

    fn decode_hex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
}

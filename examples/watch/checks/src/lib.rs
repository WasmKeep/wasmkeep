//! What Watch's board and its probes share: the list of checks (the file an
//! operator writes), whose turn a check is, and the messages between them.

use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

/// The most checks one board takes.
pub const MAX_CHECKS: usize = 300;
/// The longest a check may take: a round has to end before the next one.
pub const MAX_TIMEOUT_S: u64 = 30;
/// A round starts its checks over this long, each at a moment of its own,
/// so that they do not all leave at once.
pub const SPREAD_MS: u64 = 20_000;
/// The shortest key accepted.
pub const MIN_KEY: usize = 32;
/// How far a probe's clock may be from the board's.
pub const MAX_CLOCK_SKEW_MS: u64 = 120_000;

/// The file: what to watch.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct List {
    pub checks: Vec<Check>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    /// A web address answers with an accepted status.
    Http,
    /// A TLS handshake, with a certificate that is valid.
    Tls,
    /// A port accepts a connection.
    Tcp,
    /// An SSH server says its name. No log-in.
    Ssh,
    /// A mail server greets. No log-in, no message.
    Smtp,
    Imap,
    Pop3,
    /// The machine answers an echo request.
    Ping,
    /// A name server answers a question.
    Dns,
    /// Several name servers give a zone the same serial number.
    DnsSerial,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Tls => "tls",
            Self::Tcp => "tcp",
            Self::Ssh => "ssh",
            Self::Smtp => "smtp",
            Self::Imap => "imap",
            Self::Pop3 => "pop3",
            Self::Ping => "ping",
            Self::Dns => "dns",
            Self::DnsSerial => "dns-serial",
        }
    }

    fn is_mail(self) -> bool {
        matches!(self, Self::Smtp | Self::Imap | Self::Pop3)
    }

    /// Servers that count connections without a log-in, and may block who
    /// makes many.
    fn is_touchy(self) -> bool {
        self.is_mail() || self == Self::Ssh
    }
}

/// When TLS starts on a mail connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tls {
    /// From the first byte (465, 993, 995).
    Implicit,
    /// After the greeting (25, 587, 143, 110).
    Starttls,
    /// Never.
    None,
}

/// A value in a JSON answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonRule {
    /// Where it is, as a JSON pointer: `/status`, `/checks/0/ok`.
    pub at: String,
    pub equals: serde_json::Value,
}

/// One thing to watch. Which fields it takes depends on its kind.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub id: String,
    pub name: String,
    /// `"Web"`, or `"Clients / Web"` for a group in a group.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub group: String,
    pub kind: Kind,
    /// Seconds between two checks, from all probes together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<u64>,
    /// Failures in a row that are not yet "down".
    #[serde(default = "two")]
    pub retries: u32,
    /// An answer is the failure: for what must not be reachable.
    #[serde(default, skip_serializing_if = "is_false")]
    pub invert: bool,
    /// For the reader of the file. Watch does nothing with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// `GET` (the default) or `HEAD`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// Statuses that are "up": `["200-299"]` by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept: Option<Vec<String>>,
    /// Redirects followed, 5 by default. With 0, a redirect is the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redirects: Option<u32>,
    /// Text the page must have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contains: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json: Option<JsonRule>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// Mail only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<Tls>,
    /// Days before a certificate ends at which Watch warns: 14 by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_days: Option<u32>,

    /// The name asked for (`dns`), or the zone (`dns-serial`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask: Option<String>,
    /// `A` (the default), `AAAA`, `CNAME`, `MX`, `NS`, `SOA` or `TXT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record: Option<String>,
    /// The name servers asked: one for `dns`, two or more for `dns-serial`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub servers: Option<Vec<String>>,
}

fn two() -> u32 {
    2
}

fn is_false(b: &bool) -> bool {
    !b
}

/// Record types a `dns` check may ask for, with their numbers.
pub const RECORDS: [(&str, u16); 7] = [
    ("A", 1),
    ("NS", 2),
    ("CNAME", 5),
    ("SOA", 6),
    ("MX", 15),
    ("TXT", 16),
    ("AAAA", 28),
];

impl Check {
    pub fn every_s(&self) -> u64 {
        let usual = if self.kind.is_touchy() { 300 } else { 60 };
        self.every_s.unwrap_or(usual)
    }

    pub fn timeout_s(&self) -> u64 {
        self.timeout_s.unwrap_or(10)
    }

    pub fn cert_days(&self) -> u32 {
        self.cert_days.unwrap_or(14)
    }

    /// What is checked, for the page.
    pub fn target(&self) -> String {
        let host = self.host.as_deref().unwrap_or_default();
        match self.kind {
            Kind::Http => self.url.clone().unwrap_or_default(),
            Kind::Ping => host.to_owned(),
            Kind::Dns | Kind::DnsSerial => format!(
                "{} {} at {}",
                self.ask.as_deref().unwrap_or_default(),
                if self.kind == Kind::DnsSerial {
                    "SOA"
                } else {
                    self.record.as_deref().unwrap_or("A")
                },
                self.servers.as_deref().unwrap_or_default().join(", ")
            ),
            _ => format!("{host}:{}", self.port.unwrap_or_default()),
        }
    }

    /// Whether `status` is one this check accepts.
    pub fn accepts(&self, status: u16) -> bool {
        match &self.accept {
            None => (200..300).contains(&status),
            Some(ranges) => ranges
                .iter()
                .filter_map(|r| status_range(r))
                .any(|(from, to)| (from..=to).contains(&status)),
        }
    }

    /// What is wrong with it, if anything.
    fn problem(&self) -> Option<String> {
        let k = self.kind;
        let web = k == Kind::Http;
        let dns = matches!(k, Kind::Dns | Kind::DnsSerial);
        let port = !(web || dns || k == Kind::Ping);
        let cert = web || k == Kind::Tls || k.is_mail();
        for (field, given, allowed) in [
            ("url", self.url.is_some(), web),
            ("method", self.method.is_some(), web),
            ("accept", self.accept.is_some(), web),
            ("redirects", self.redirects.is_some(), web),
            ("contains", self.contains.is_some(), web),
            ("json", self.json.is_some(), web),
            ("host", self.host.is_some(), !web && !dns),
            ("port", self.port.is_some(), port),
            ("tls", self.tls.is_some(), k.is_mail()),
            ("cert_days", self.cert_days.is_some(), cert),
            ("ask", self.ask.is_some(), dns),
            ("record", self.record.is_some(), k == Kind::Dns),
            ("servers", self.servers.is_some(), dns),
        ] {
            if given && !allowed {
                return Some(format!("{field:?} is not for kind {:?}", k.name()));
            }
        }
        if self.name.trim().is_empty() || self.name.len() > 200 || self.group.len() > 200 {
            return Some("\"name\" is needed; names and groups are up to 200 bytes".into());
        }
        let every = self.every_s();
        if every < 60 || !every.is_multiple_of(60) || every > 86_400 {
            return Some("\"every_s\" is a multiple of 60, from 60 to 86400".into());
        }
        if !(1..=MAX_TIMEOUT_S).contains(&self.timeout_s()) {
            return Some(format!("\"timeout_s\" is from 1 to {MAX_TIMEOUT_S}"));
        }
        if self.retries > 100 {
            return Some("\"retries\" is at most 100".into());
        }
        if web {
            let url = self.url.as_deref().unwrap_or_default();
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Some("\"url\" starts with http:// or https://".into());
            }
            if !matches!(self.method.as_deref(), None | Some("GET" | "HEAD")) {
                return Some("\"method\" is GET or HEAD".into());
            }
            if self.redirects.is_some_and(|r| r > 10) {
                return Some("\"redirects\" is at most 10".into());
            }
            if let Some(ranges) = &self.accept
                && (ranges.is_empty() || ranges.iter().any(|r| status_range(r).is_none()))
            {
                return Some("\"accept\" is a list like [\"200-299\", \"401\"]".into());
            }
            if self.method.as_deref() == Some("HEAD")
                && (self.contains.is_some() || self.json.is_some())
            {
                return Some("a HEAD answer has no body for \"contains\" or \"json\"".into());
            }
        }
        if !web && !dns && !self.host.as_deref().is_some_and(plain) {
            return Some("\"host\" is needed: a name or an address, alone".into());
        }
        if port && self.port.unwrap_or(0) == 0 {
            return Some("\"port\" is needed".into());
        }
        if k.is_mail() && self.tls.is_none() {
            return Some("\"tls\" is needed: \"implicit\", \"starttls\" or \"none\"".into());
        }
        if dns {
            if !self.ask.as_deref().is_some_and(plain) {
                return Some("\"ask\" is needed: the name to ask for".into());
            }
            let servers = self.servers.as_deref().unwrap_or_default();
            if !servers.iter().all(|s| plain(s)) {
                return Some("\"servers\" are names or addresses, alone".into());
            }
            let enough = if k == Kind::Dns {
                servers.len() == 1
            } else {
                (2..=8).contains(&servers.len())
            };
            if !enough {
                return Some("\"servers\" has one entry for dns, 2 to 8 for dns-serial".into());
            }
            if let Some(r) = &self.record
                && !RECORDS.iter().any(|(name, _)| name == r)
            {
                return Some("\"record\" is one of A, AAAA, CNAME, MX, NS, SOA, TXT".into());
            }
        }
        None
    }
}

/// A host name or an address, with nothing around it.
fn plain(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 253
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._:".contains(&b))
}

fn status_range(s: &str) -> Option<(u16, u16)> {
    let (from, to) = s.split_once('-').unwrap_or((s, s));
    let (from, to) = (from.trim().parse().ok()?, to.trim().parse().ok()?);
    (100 <= from && from <= to && to <= 599).then_some((from, to))
}

impl List {
    /// Reads and checks the file. The error names the check and the field.
    pub fn parse(text: &[u8]) -> Result<Self, String> {
        let list: Self = serde_json::from_slice(text).map_err(|e| e.to_string())?;
        list.validate()?;
        Ok(list)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.checks.is_empty() {
            return Err("no checks in the file".into());
        }
        if self.checks.len() > MAX_CHECKS {
            return Err(format!("at most {MAX_CHECKS} checks"));
        }
        let mut ids = std::collections::HashSet::new();
        let mut touchy = std::collections::HashSet::new();
        for c in &self.checks {
            let good_id = !c.id.is_empty()
                && c.id.len() <= 64
                && c.id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b));
            if !good_id {
                return Err(format!("check {:?}: ids are [a-z0-9_-], up to 64", c.id));
            }
            if !ids.insert(&c.id) {
                return Err(format!("check {:?}: the id is used twice", c.id));
            }
            if let Some(problem) = c.problem() {
                return Err(format!("check {:?}: {problem}", c.id));
            }
            if c.kind.is_touchy() && !touchy.insert((c.host.clone(), c.port)) {
                return Err(format!(
                    "check {:?}: another check asks the same mail or SSH port",
                    c.id
                ));
            }
        }
        Ok(())
    }
}

/// FNV-1a, for numbers that stay the same from one build to the next.
fn hash(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Which of `probes` probes makes this check in `minute`, if it is due: one
/// probe a time, each in turn.
pub fn turn(check: &Check, minute: u64, probes: usize) -> Option<usize> {
    let h = hash(&check.id);
    let period = (check.every_s() / 60).max(1);
    if minute % period != h % period || probes == 0 {
        return None;
    }
    usize::try_from((minute / period).wrapping_add(h >> 8) % probes as u64).ok()
}

/// When in a round this check starts: always the same moment, so that two
/// checks of one target stay a period apart whoever makes them.
pub fn offset_ms(id: &str) -> u64 {
    (hash(id) >> 16) % SPREAD_MS
}

/// The board's answer to a probe that asks what to do now.
#[derive(Debug, Serialize, Deserialize)]
pub struct Work {
    pub checks: Vec<Check>,
}

/// What a probe found.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub id: String,
    /// `None`: the probe could not make the check (no right to ping, say),
    /// which tells nothing about the target.
    pub ok: Option<bool>,
    pub ms: u64,
    #[serde(default)]
    pub detail: String,
    /// When the certificate ends, in seconds since 1970.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_until: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Report {
    pub results: Vec<Outcome>,
}

/// The headers of a probe's request.
pub const PROBE_HEADER: &str = "x-watch-probe";
pub const TIME_HEADER: &str = "x-watch-time";
pub const SIGNATURE_HEADER: &str = "x-watch-signature";

/// HMAC-SHA256 of a request, in hex: what is asked (`work` or `report`), by
/// whom, when (milliseconds since 1970), and the body.
pub fn sign(key: &str, what: &str, probe: &str, time: u64, body: &[u8]) -> String {
    hex(&mac(key, what, probe, time, body).finalize().into_bytes())
}

/// Whether `signature` is [`sign`]'s, in the same time for every wrong one.
pub fn signed(key: &str, what: &str, probe: &str, time: u64, body: &[u8], signature: &str) -> bool {
    unhex(signature).is_some_and(|s| mac(key, what, probe, time, body).verify_slice(&s).is_ok())
}

fn mac(key: &str, what: &str, probe: &str, time: u64, body: &[u8]) -> Hmac<Sha256> {
    // HMAC takes a key of any length: this never fails.
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes())
        .unwrap_or_else(|_| unreachable!("HMAC takes any key"));
    mac.update(format!("watch 1\n{what}\n{probe}\n{time}\n").as_bytes());
    mac.update(body);
    mac
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() != 64 || !s.is_ascii() {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(check: &str) -> Result<List, String> {
        List::parse(format!("{{\"checks\":[{check}]}}").as_bytes())
    }

    #[test]
    fn a_list_says_what_is_wrong_and_where() {
        assert!(
            list(r#"{"id":"a","name":"A","kind":"http","url":"https://example.com/"}"#).is_ok()
        );
        for (check, says) in [
            (
                r#"{"id":"A","name":"A","kind":"ping","host":"example.com"}"#,
                "ids are",
            ),
            (
                r#"{"id":"a","name":"A","kind":"ping"}"#,
                "\"host\" is needed",
            ),
            (
                r#"{"id":"a","name":"A","kind":"ping","host":"example.com","port":1}"#,
                "\"port\" is not for",
            ),
            (
                r#"{"id":"a","name":"A","kind":"ping","host":"example.com","every_s":30}"#,
                "multiple of 60",
            ),
            (
                r#"{"id":"a","name":"A","kind":"smtp","host":"example.com","port":25}"#,
                "\"tls\" is needed",
            ),
            (
                r#"{"id":"a","name":"A","kind":"http","url":"example.com"}"#,
                "http://",
            ),
            (
                r#"{"id":"a","name":"A","kind":"http","url":"http://example.com","accept":["2xx"]}"#,
                "\"accept\"",
            ),
            (
                r#"{"id":"a","name":"A","kind":"dns","ask":"example.com"}"#,
                "\"servers\"",
            ),
            (
                r#"{"id":"a","name":"A","kind":"http","url":"http://example.com","colour":"red"}"#,
                "colour",
            ),
        ] {
            let e = list(check).unwrap_err();
            assert!(e.contains(says), "{check}: {e}");
        }
        let ssh = |id: &str| {
            format!(r#"{{"id":"{id}","name":"A","kind":"ssh","host":"example.com","port":22}}"#)
        };
        let e = list(&format!("{},{}", ssh("a"), ssh("b"))).unwrap_err();
        assert!(e.contains("same mail or SSH port"), "{e}");
    }

    #[test]
    fn every_check_is_made_once_a_period_by_each_probe_in_turn() {
        for every in [60u64, 300] {
            for id in ["a", "b", "site-12"] {
                let check = list(&format!(
                    r#"{{"id":"{id}","name":"A","kind":"ping","host":"example.com","every_s":{every}}}"#
                ))
                .unwrap()
                .checks
                .remove(0);
                let period = every / 60;
                let turns: Vec<(u64, usize)> = (1000 * period..1006 * period)
                    .filter_map(|m| turn(&check, m, 3).map(|p| (m, p)))
                    .collect();
                assert_eq!(turns.len(), 6, "{turns:?}");
                for pair in turns.windows(2) {
                    assert_eq!(pair[1].0 - pair[0].0, period);
                    assert_eq!(pair[1].1, (pair[0].1 + 1) % 3);
                }
                assert!(offset_ms(id) < SPREAD_MS);
            }
        }
    }

    #[test]
    fn a_signature_covers_all_of_a_request() {
        let key = "k".repeat(32);
        let s = sign(&key, "report", "north", 1_700_000_000_000, b"{}");
        // The same value is in crates/wasmkeep-server/tests/watch_board.rs.
        assert_eq!(s.len(), 64);
        assert!(signed(
            &key,
            "report",
            "north",
            1_700_000_000_000,
            b"{}",
            &s
        ));
        assert!(!signed(&key, "work", "north", 1_700_000_000_000, b"{}", &s));
        assert!(!signed(
            &key,
            "report",
            "south",
            1_700_000_000_000,
            b"{}",
            &s
        ));
        assert!(!signed(
            &key,
            "report",
            "north",
            1_700_000_000_001,
            b"{}",
            &s
        ));
        assert!(!signed(
            &key,
            "report",
            "north",
            1_700_000_000_000,
            b"{ }",
            &s
        ));
        assert!(!signed(
            &"x".repeat(32),
            "report",
            "north",
            1_700_000_000_000,
            b"{}",
            &s
        ));
        assert!(!signed(
            &key,
            "report",
            "north",
            1_700_000_000_000,
            b"{}",
            "zz"
        ));
    }

    #[test]
    fn accepted_statuses_are_ranges() {
        let c = |accept: &str| {
            list(&format!(
                r#"{{"id":"a","name":"A","kind":"http","url":"http://example.com"{accept}}}"#
            ))
            .unwrap()
            .checks
            .remove(0)
        };
        assert!(c("").accepts(204) && !c("").accepts(301));
        let some = c(r#","accept":["300-399","401"]"#);
        assert!(some.accepts(302) && some.accepts(401) && !some.accepts(200));
    }
}

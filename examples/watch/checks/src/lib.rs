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
/// The least time between two connections to a [touchy](TOUCHY_PORTS) server.
pub const TOUCHY_EVERY_S: u64 = 300;
/// Ports of SSH and mail. Their servers count connections without a log-in,
/// and may block who makes many: whatever the kind of check, they get few.
pub const TOUCHY_PORTS: [u16; 8] = [22, 25, 110, 143, 465, 587, 993, 995];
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
    /// Whether it connects to a mail or SSH server, on whatever port, or to
    /// a port of one, whatever the kind.
    pub fn is_touchy(&self) -> bool {
        let port = match self.kind {
            Kind::Http => self.url.as_deref().and_then(url_port),
            _ => self.port,
        };
        self.kind.is_mail()
            || self.kind == Kind::Ssh
            || port.is_some_and(|p| TOUCHY_PORTS.contains(&p))
    }

    fn least_every_s(&self) -> u64 {
        if self.is_touchy() { TOUCHY_EVERY_S } else { 60 }
    }

    pub fn every_s(&self) -> u64 {
        self.every_s.unwrap_or_else(|| self.least_every_s())
    }

    /// The server a touchy check connects to, however its name is written.
    pub fn touchy_server(&self) -> Option<(String, u16)> {
        let host = self.host.as_deref()?.trim_end_matches('.');
        self.is_touchy()
            .then(|| (host.to_ascii_lowercase(), self.port.unwrap_or(0)))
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
        let least = self.least_every_s();
        if every < least || !every.is_multiple_of(60) || every > 86_400 {
            return Some(format!(
                "\"every_s\" is a multiple of 60, here from {least} to 86400"
            ));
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

/// The port written in a URL, if one is.
fn url_port(url: &str) -> Option<u16> {
    let rest = url.split_once("://")?.1;
    let host = rest.split(['/', '?', '#']).next()?;
    host.rsplit_once(':')?.1.parse().ok()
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
            if let Some(server) = c.touchy_server()
                && !touchy.insert(server)
            {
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

/// The minute a moment belongs to, in minutes since 1970. A timer may fire a
/// little before the minute it is meant for.
pub fn minute(ms: u64) -> u64 {
    (ms + 2_000) / 60_000
}

/// Whether a check is due in `minute`: once in each of its periods.
pub fn due(check: &Check, minute: u64) -> bool {
    let period = (check.every_s() / 60).max(1);
    minute % period == hash(&check.id) % period
}

/// Which of `probes` probes makes this check in `minute`, if it is due: one
/// probe a time, each in turn.
pub fn turn(check: &Check, minute: u64, probes: usize) -> Option<usize> {
    if probes == 0 || !due(check, minute) {
        return None;
    }
    let period = (check.every_s() / 60).max(1);
    let turn = (minute / period).wrapping_add(hash(&check.id) >> 8);
    usize::try_from(turn % probes as u64).ok()
}

/// When in a round this check starts: always the same moment, so that two
/// checks of one target stay a period apart whoever makes them.
pub fn offset_ms(id: &str) -> u64 {
    (hash(id) >> 16) % SPREAD_MS
}

/// The board's answer to a probe that asks what to do now.
#[derive(Debug, Serialize, Deserialize)]
pub struct Work {
    /// When it was given, in milliseconds since 1970: the turn's name.
    pub turn: u64,
    /// The board's own signature of the turn, the probe and the checks'
    /// ids. The board keeps nothing in memory for it, so a report is taken
    /// also by a board that was started again meanwhile.
    pub ticket: String,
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
    /// Of the [`Work`] it answers.
    pub turn: u64,
    pub ticket: String,
    /// The ids of the checks that were given, in their order.
    pub given: Vec<String>,
    pub results: Vec<Outcome>,
}

/// The headers of a probe's request.
pub const PROBE_HEADER: &str = "x-watch-probe";
pub const TIME_HEADER: &str = "x-watch-time";
pub const SIGNATURE_HEADER: &str = "x-watch-signature";

/// What a probe signs: all of a request but its body.
#[derive(Debug, Clone, Copy)]
pub struct Asked<'a> {
    pub method: &'a str,
    /// `Host`, as sent.
    pub host: &'a str,
    /// `work` or `report`.
    pub what: &'a str,
    pub probe: &'a str,
    /// Milliseconds since 1970.
    pub time: u64,
}

impl Asked<'_> {
    fn words(&self) -> String {
        let Self {
            method,
            host,
            what,
            probe,
            time,
        } = self;
        format!("watch 1\n{method}\n{host}\n{what}\n{probe}\n{time}")
    }

    pub fn sign(&self, key: &str, body: &[u8]) -> String {
        seal(key, &self.words(), body)
    }

    pub fn is_signed(&self, key: &str, body: &[u8], signature: &str) -> bool {
        is_sealed(key, &self.words(), body, signature)
    }
}

/// HMAC-SHA256 of `words`, a line end and `body`, in hex.
pub fn seal(key: &str, words: &str, body: &[u8]) -> String {
    hex(&mac(key, words, body).finalize().into_bytes())
}

/// Whether `seal` is [`seal`]'s, in the same time for every wrong one.
pub fn is_sealed(key: &str, words: &str, body: &[u8], seal: &str) -> bool {
    unhex(seal).is_some_and(|s| mac(key, words, body).verify_slice(&s).is_ok())
}

fn mac(key: &str, words: &str, body: &[u8]) -> Hmac<Sha256> {
    // HMAC takes a key of any length: this never fails.
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes())
        .unwrap_or_else(|_| unreachable!("HMAC takes any key"));
    mac.update(words.as_bytes());
    mac.update(b"\n");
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
        let asked = Asked {
            method: "POST",
            host: "watch.example.com",
            what: "report",
            probe: "north",
            time: 1_700_000_000_000,
        };
        let s = asked.sign(&key, b"{}");
        assert!(asked.is_signed(&key, b"{}", &s));
        for other in [
            Asked {
                method: "PUT",
                ..asked
            },
            Asked {
                host: "other.example.com",
                ..asked
            },
            Asked {
                what: "work",
                ..asked
            },
            Asked {
                probe: "south",
                ..asked
            },
            Asked {
                time: 1_700_000_000_001,
                ..asked
            },
        ] {
            assert!(!other.is_signed(&key, b"{}", &s), "{other:?}");
        }
        assert!(!asked.is_signed(&key, b"{ }", &s));
        assert!(!asked.is_signed(&"x".repeat(32), b"{}", &s));
        assert!(!asked.is_signed(&key, b"{}", "zz"));
    }

    #[test]
    fn mail_and_ssh_ports_get_few_connections_whatever_the_kind() {
        let one = |id: &str, kind: &str, port: u16, every: &str| {
            format!(
                r#"{{"id":"{id}","name":"A","kind":"{kind}","host":"mail.example.com","port":{port}{every}}}"#
            )
        };
        for port in TOUCHY_PORTS {
            for kind in ["tcp", "tls"] {
                let often = list(&one("a", kind, port, r#","every_s":240"#)).unwrap_err();
                assert!(often.contains("from 300"), "{kind} {port}: {often}");
                assert_eq!(
                    list(&one("a", kind, port, "")).unwrap().checks[0].every_s(),
                    300
                );
            }
        }
        // A mail server on a port of its own is still one.
        let mail = r#"{"id":"a","name":"A","kind":"smtp","host":"mail.example.com","port":2525,"tls":"none","every_s":60}"#;
        assert!(list(mail).unwrap_err().contains("from 300"));
        let web = r#"{"id":"a","name":"A","kind":"http","url":"http://mail.example.com:25/","every_s":60}"#;
        assert!(list(web).unwrap_err().contains("from 300"));
        assert_eq!(
            list(&one("a", "tcp", 443, "")).unwrap().checks[0].every_s(),
            60
        );
        // One connection a server, whatever the kinds and the spelling.
        let two = format!(
            "{},{}",
            one("a", "tcp", 993, ""),
            one("b", "tls", 993, "")
                .replace("mail.", "MAIL.")
                .replace(".com", ".com.")
        );
        assert!(list(&two).unwrap_err().contains("same mail or SSH port"));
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

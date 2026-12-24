//! One round: ask the board, make the checks, report.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use serde::Deserialize;
use tokio::net::TcpStream;
use url::Url;
use watch_checks::{
    Asked, Check, Kind, Outcome, PROBE_HEADER, Report, SIGNATURE_HEADER, TIME_HEADER, Work, due,
    minute, offset_ms,
};

use crate::net::{Policy, Stream, Tls};
use crate::{Found, Trouble, dns, lines, ping, web};

/// The probe's own file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The board: `http://127.0.0.1:8080/actor/board/main`.
    pub watch: String,
    /// `HOST:PORT` to connect to instead of the address's own: for a node
    /// that serves several apps and tells them apart by name.
    #[serde(default)]
    pub connect: Option<String>,
    /// This probe's name in the board's `PROBE_KEYS`.
    pub name: String,
    pub allow: Policy,
    /// A PEM file of certificate authorities, besides the public ones.
    #[serde(default)]
    pub ca: Option<std::path::PathBuf>,
}

/// Makes one check, in its time.
pub async fn one(check: &Check, policy: &Policy, tls: &Tls) -> Outcome {
    let started = Instant::now();
    let work = async {
        policy.kind(check.kind)?;
        match check.kind {
            Kind::Http => web::check(check, policy, tls).await,
            Kind::Ping => ping::check(check, policy).await,
            Kind::Dns | Kind::DnsSerial => dns::check(check, policy).await,
            _ => lines::check(check, policy, tls).await,
        }
    };
    let limit = Duration::from_secs(check.timeout_s());
    let found = tokio::time::timeout(limit, work).await.unwrap_or_else(|_| {
        Err(Trouble::Down(format!(
            "no answer in {} s",
            check.timeout_s()
        )))
    });
    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let (ok, found) = match found {
        Ok(found) => (Some(true), found),
        Err(Trouble::Down(detail)) => (
            Some(false),
            Found {
                detail,
                cert_until: None,
            },
        ),
        Err(Trouble::Unable(detail)) => (
            None,
            Found {
                detail,
                cert_until: None,
            },
        ),
    };
    let detail = if check.invert && ok == Some(true) {
        format!("{}, and should not", found.detail)
    } else {
        found.detail
    };
    Outcome {
        id: check.id.clone(),
        ok: ok.map(|ok| ok != check.invert),
        ms,
        detail,
        cert_until: found.cert_until,
    }
}

/// Makes every check at its own moment of `spread`, all in one round.
pub async fn all(checks: Vec<Check>, spread: Duration, policy: Policy, tls: Tls) -> Vec<Outcome> {
    let shared = Arc::new((policy, tls));
    let mut running = tokio::task::JoinSet::new();
    for check in checks {
        let shared = Arc::clone(&shared);
        let wait = spread.mul_f64(offset_ms(&check.id) as f64 / watch_checks::SPREAD_MS as f64);
        running.spawn(async move {
            tokio::time::sleep(wait).await;
            one(&check, &shared.0, &shared.1).await
        });
    }
    let mut outcomes = Vec::new();
    while let Some(done) = running.join_next().await {
        outcomes.extend(done.ok());
    }
    outcomes
}

/// `12 checks: 11 up, 1 down, 0 not made`: all that is printed of a round.
pub fn summary(outcomes: &[Outcome]) -> String {
    let count = |ok| outcomes.iter().filter(|o| o.ok == ok).count();
    format!(
        "{} checks: {} up, {} down, {} not made",
        outcomes.len(),
        count(Some(true)),
        count(Some(false)),
        count(None)
    )
}

fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0))
}

/// How far a turn may be from this clock for a check of a mail or SSH server.
const TURN_SKEW_MS: u64 = 10_000;

/// Whether this probe connects to a mail or SSH server now: only in a minute
/// in which the check is due, by its own reckoning too. A board that gives it
/// each minute does not make the probe knock each minute.
pub fn in_turn(check: &Check, turn: u64, now: u64) -> bool {
    !check.is_touchy() || (turn.abs_diff(now) <= TURN_SKEW_MS && due(check, minute(turn)))
}

/// Whether nobody on the way can read what is sent: TLS, or this machine.
fn is_closed(scheme: &str, peer: IpAddr) -> bool {
    scheme == "https" || peer.is_loopback()
}

/// The board, as the probe talks to it.
#[derive(Debug)]
pub struct Board<'a> {
    pub config: &'a Config,
    pub key: &'a str,
    pub tls: &'a Tls,
}

impl Board<'_> {
    /// Sends one signed request.
    async fn call(&self, what: &str, body: Vec<u8>) -> Result<Bytes, String> {
        let limit = Duration::from_secs(15);
        tokio::time::timeout(limit, self.send(what, body))
            .await
            .unwrap_or_else(|_| Err("no answer in 15 s".into()))
    }

    async fn send(&self, what: &str, body: Vec<u8>) -> Result<Bytes, String> {
        let config = self.config;
        let url = Url::parse(&config.watch).map_err(|_| "\"watch\" is not an address")?;
        let host = url.host_str().ok_or("\"watch\" is not an address")?;
        let port = url.port_or_known_default().unwrap_or(80);
        let to = config
            .connect
            .clone()
            .unwrap_or_else(|| format!("{host}:{port}"));
        // The operator's own file says where the board is: loopback is usual.
        let tcp = TcpStream::connect(to)
            .await
            .map_err(|e| crate::net::refusal(&e))?;
        // The list and the results would be read on the way.
        let peer = tcp.peer_addr().map_err(|e| crate::net::refusal(&e))?;
        if !is_closed(url.scheme(), peer.ip()) {
            return Err(
                "\"watch\" is http://, which is for this machine only: use https://".into(),
            );
        }
        let mut stream: Box<dyn Stream> = Box::new(tcp);
        let words = |t| match t {
            Trouble::Down(why) | Trouble::Unable(why) => why,
        };
        if url.scheme() == "https" {
            stream = self.tls.start(host, stream).await.map_err(words)?.0;
        }
        let host = url
            .port()
            .map_or_else(|| host.to_owned(), |p| format!("{host}:{p}"));
        let name = config.name.as_str();
        let asked = Asked {
            method: "POST",
            host: &host,
            what,
            probe: name,
            time: now_ms(),
        };
        let request = Request::builder()
            .method("POST")
            .uri(format!("{}/probe/{what}", url.path().trim_end_matches('/')))
            .header("host", host.as_str())
            .header("user-agent", web::USER_AGENT)
            .header("content-type", "application/json")
            .header("connection", "close")
            .header(PROBE_HEADER, name)
            .header(TIME_HEADER, asked.time)
            .header(SIGNATURE_HEADER, asked.sign(self.key, &body))
            .body(Full::from(body))
            .map_err(|e| e.to_string())?;
        let answer = web::send(stream, request).await.map_err(words)?;
        let status = answer.status().as_u16();
        if status != 200 {
            return Err(format!("HTTP {status}"));
        }
        web::body(answer, 1024 * 1024)
            .await
            .ok_or_else(|| "the answer did not end".into())
    }

    /// One round. Gives its summary.
    pub async fn round(&self) -> Result<String, String> {
        let work = self.call("work", Vec::new()).await;
        let work = work.map_err(|e| format!("asking the board: {e}"))?;
        let work: Work =
            serde_json::from_slice(&work).map_err(|_| "the board's answer is not a list")?;
        // The board checked the list; the probe does not take its word.
        if !work.checks.is_empty() {
            let list = watch_checks::List {
                checks: work.checks.clone(),
            };
            list.validate()?;
        }
        let given = work.checks.iter().map(|c| c.id.clone()).collect();
        let now = now_ms();
        let (make, leave): (Vec<Check>, Vec<Check>) = work
            .checks
            .into_iter()
            .partition(|c| in_turn(c, work.turn, now));
        let spread = Duration::from_millis(watch_checks::SPREAD_MS);
        let mut results = all(make, spread, self.config.allow.clone(), self.tls.clone()).await;
        results.extend(leave.into_iter().map(|c| Outcome {
            id: c.id,
            ok: None,
            ms: 0,
            detail: "not due by this probe's clock".into(),
            cert_until: None,
        }));
        let said = summary(&results);
        // Also with nothing to say: the report is the probe's sign of life.
        let report = Report {
            turn: work.turn,
            ticket: work.ticket,
            given,
            results,
        };
        let body = serde_json::to_vec(&report).map_err(|e| e.to_string())?;
        // The checks are made: one lost answer must not waste them. The
        // board takes a turn once, so sending it again is safe.
        if self.call("report", body.clone()).await.is_err() {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let second = self.call("report", body).await;
            second.map_err(|e| format!("reporting: {e}"))?;
        }
        Ok(said)
    }
}

#[cfg(test)]
mod tests {
    use super::{in_turn, is_closed};
    use watch_checks::{List, due, minute};

    #[test]
    fn the_board_is_spoken_to_in_clear_on_this_machine_only() {
        let ip = |s: &str| s.parse().unwrap();
        assert!(is_closed("http", ip("127.0.0.1")) && is_closed("http", ip("::1")));
        assert!(!is_closed("http", ip("10.0.0.5")) && !is_closed("http", ip("1.1.1.1")));
        assert!(is_closed("https", ip("1.1.1.1")));
    }

    #[test]
    fn a_board_that_gives_a_mail_check_each_minute_does_not_get_it_each_minute() {
        let list = r#"{"checks":[
            {"id":"mail","name":"A","kind":"tls","host":"mail.example.com","port":993},
            {"id":"web","name":"A","kind":"tls","host":"example.com","port":443}]}"#;
        let checks = List::parse(list.as_bytes()).unwrap().checks;
        let start = 1_700_000_000_000 / 300_000 * 300_000;
        let made = |i: usize, off: u64| {
            (0..10)
                .map(|m| start + m * 60_000)
                .filter(|&now| in_turn(&checks[i], now - off, now))
                .count()
        };
        assert_eq!((made(0, 0), made(1, 0)), (2, 10), "ten minutes");
        // Nor by calling another minute now.
        assert_eq!(made(0, 60_000), 0);
        let at = (0..5)
            .map(|m| start + m * 60_000)
            .find(|&t| due(&checks[0], minute(t)))
            .unwrap();
        assert!(in_turn(&checks[0], at, at + 3_000));
    }
}

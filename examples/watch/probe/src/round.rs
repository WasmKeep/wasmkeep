//! One round: ask the board, make the checks, report.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use serde::Deserialize;
use tokio::net::TcpStream;
use url::Url;
use watch_checks::{
    Check, Kind, Outcome, PROBE_HEADER, Report, SIGNATURE_HEADER, TIME_HEADER, Work, offset_ms,
    sign,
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
        let mut stream: Box<dyn Stream> = Box::new(tcp);
        let words = |t| match t {
            Trouble::Down(why) | Trouble::Unable(why) => why,
        };
        if url.scheme() == "https" {
            stream = self.tls.start(host, stream).await.map_err(words)?.0;
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let time = now.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0));
        let name = config.name.as_str();
        let request = Request::builder()
            .method("POST")
            .uri(format!("{}/probe/{what}", url.path().trim_end_matches('/')))
            .header(
                "host",
                url.port()
                    .map_or_else(|| host.to_owned(), |p| format!("{host}:{p}")),
            )
            .header("user-agent", web::USER_AGENT)
            .header("content-type", "application/json")
            .header("connection", "close")
            .header(PROBE_HEADER, name)
            .header(TIME_HEADER, time)
            .header(SIGNATURE_HEADER, sign(self.key, what, name, time, &body))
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
        let spread = Duration::from_millis(watch_checks::SPREAD_MS);
        let results = all(
            work.checks,
            spread,
            self.config.allow.clone(),
            self.tls.clone(),
        )
        .await;
        let said = summary(&results);
        // Also with nothing to say: the report is the probe's sign of life.
        let body = serde_json::to_vec(&Report { results }).map_err(|e| e.to_string())?;
        // The checks are made: one lost answer must not waste them. Taken
        // twice, a report counts once only if its time is the same, so the
        // second try is for a board that could not be reached at all.
        if let Err(first) = self.call("report", body.clone()).await {
            if first != "connection refused" {
                return Err(format!("reporting: {first}"));
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
            let second = self.call("report", body).await;
            second.map_err(|e| format!("reporting: {e}"))?;
        }
        Ok(said)
    }
}

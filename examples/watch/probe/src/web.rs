//! Web checks, and the requests to the board: HTTP/1.1, one connection each.

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{Request, Response, header};
use hyper_util::rt::TokioIo;
use url::Url;
use watch_checks::Check;

use crate::net::{Policy, Stream, Tls, connect, refusal};
use crate::{Checked, Found, Trouble};

/// How the probe names itself to the sites it checks.
pub const USER_AGENT: &str = concat!("wasmkeep-watch/", env!("CARGO_PKG_VERSION"));
/// The most of a page that `contains` and `json` look at.
const MAX_BODY: usize = 1024 * 1024;
const DEFAULT_REDIRECTS: u32 = 5;

/// Sends one request over `stream` and gives the head of the answer, with a
/// body that is not read yet.
pub async fn send(
    stream: Box<dyn Stream>,
    request: Request<Full<Bytes>>,
) -> Result<Response<hyper::body::Incoming>, Trouble> {
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| Trouble::Down(said(&e)))?;
    // Ends with the answer, or with the round.
    tokio::spawn(connection);
    sender
        .send_request(request)
        .await
        .map_err(|e| Trouble::Down(said(&e)))
}

fn said(e: &hyper::Error) -> String {
    let io = std::error::Error::source(e).and_then(|e| e.downcast_ref::<std::io::Error>());
    match io {
        Some(io) => refusal(io),
        None if e.is_incomplete_message() => "connection closed without an answer".into(),
        None => "not an HTTP answer".into(),
    }
}

/// The whole body, up to `limit` bytes.
pub async fn body(answer: Response<hyper::body::Incoming>, limit: usize) -> Option<Bytes> {
    let body = Limited::new(answer.into_body(), limit).collect().await;
    body.ok().map(http_body_util::Collected::to_bytes)
}

/// `Host` as a browser sends it: the port only if it is not the scheme's.
fn host_header(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    url.port()
        .map_or_else(|| host.to_owned(), |p| format!("{host}:{p}"))
}

pub async fn check(check: &Check, policy: &Policy, tls: &Tls) -> Checked {
    let mut url = Url::parse(check.url.as_deref().unwrap_or_default())
        .map_err(|_| Trouble::unable("not an address"))?;
    let mut cert_until = None;
    let mut left = check.redirects.unwrap_or(DEFAULT_REDIRECTS);
    let method = check.method.as_deref().unwrap_or("GET");
    loop {
        let host = url.host_str().unwrap_or_default().to_owned();
        // Each step again within what the probe may reach.
        let port = url.port_or_known_default().unwrap_or(0);
        let stream = connect(&host, port, policy).await?;
        let mut stream: Box<dyn Stream> = Box::new(stream);
        if url.scheme() == "https" {
            let (over, until) = tls.start(&host, stream).await?;
            stream = over;
            // The first certificate is the checked address's own.
            cert_until = cert_until.or(until);
        }
        let mut target = url.path().to_owned();
        if let Some(query) = url.query() {
            target.push('?');
            target.push_str(query);
        }
        let request = Request::builder()
            .method(method)
            .uri(target)
            .header(header::HOST, host_header(&url))
            .header(header::USER_AGENT, USER_AGENT)
            .header(header::ACCEPT, "*/*")
            .header(header::CONNECTION, "close")
            .body(Full::default())
            .map_err(|_| Trouble::unable("not an address"))?;
        let answer = send(stream, request).await?;
        let status = answer.status().as_u16();
        let next = answer
            .headers()
            .get(header::LOCATION)
            .filter(|_| matches!(status, 301 | 302 | 303 | 307 | 308))
            .and_then(|l| l.to_str().ok())
            .and_then(|l| url.join(l).ok());
        if check.redirects != Some(0)
            && let Some(next) = next
        {
            if left == 0 {
                return Err(Trouble::down("too many redirects"));
            }
            if !matches!(next.scheme(), "http" | "https") {
                return Err(Trouble::down(
                    "redirected to something else than a web page",
                ));
            }
            left -= 1;
            url = next;
            continue;
        }
        if !check.accepts(status) {
            return Err(Trouble::Down(format!("HTTP {status}")));
        }
        if check.contains.is_some() || check.json.is_some() {
            let body = body(answer, MAX_BODY)
                .await
                .ok_or_else(|| Trouble::down("the page did not end, or is over 1 MiB"))?;
            content(check, &body)?;
        }
        return Ok(Found {
            detail: format!("HTTP {status}"),
            cert_until,
        });
    }
}

fn content(check: &Check, body: &[u8]) -> Result<(), Trouble> {
    if let Some(wanted) = &check.contains
        && !String::from_utf8_lossy(body).contains(wanted.as_str())
    {
        return Err(Trouble::down("the text is not in the page"));
    }
    if let Some(rule) = &check.json {
        let value: serde_json::Value =
            serde_json::from_slice(body).map_err(|_| Trouble::down("the answer is not JSON"))?;
        if value.pointer(&rule.at) != Some(&rule.equals) {
            return Err(Trouble::Down(format!("{} is not the value", rule.at)));
        }
    }
    Ok(())
}

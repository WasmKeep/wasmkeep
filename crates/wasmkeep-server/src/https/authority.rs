//! The way to a certificate authority: where it is, whom it writes to, and the HTTPS client
//! that asks it.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use instant_acme::{BodyWrapper, BytesResponse, Error, HttpClient};
use rustls_platform_verifier::BuilderVerifierExt as _;

use super::ordering::MAX_ANSWER;

/// The names that stand for an authority, each with the address of its directory.
const KNOWN: [(&str, &str); 2] = [
    (
        "letsencrypt",
        "https://acme-v02.api.letsencrypt.org/directory",
    ),
    (
        "letsencrypt-staging",
        "https://acme-staging-v02.api.letsencrypt.org/directory",
    ),
];
/// Where Let's Encrypt has one for trials: no client trusts what it issues.
const TRIALS: &str = "acme-staging-v02.api.letsencrypt.org";
/// The longest that one request takes, its answer included.
const EACH: Duration = Duration::from_secs(30);
const CONNECT: Duration = Duration::from_secs(10);

/// The address of the directory of `authority`, which is a name that is known here or that
/// address itself.
///
/// # Errors
/// It is neither.
pub fn directory(authority: &str) -> Result<String, String> {
    if let Some((_, address)) = KNOWN.iter().find(|(name, _)| *name == authority) {
        return Ok((*address).to_owned());
    }
    check_directory(authority)?;
    Ok(authority.to_owned())
}

/// `mailto:` and the address in `contact`, with or without that word before it.
///
/// # Errors
/// It is not one e-mail address.
pub fn contact(contact: &str) -> Result<String, String> {
    let address = contact.strip_prefix("mailto:").unwrap_or(contact);
    let odd = |c: char| c.is_whitespace() || c.is_control() || ",?<>\"%".contains(c);
    match address.split_once('@') {
        Some((who, host))
            if !who.is_empty()
                && !host.contains('@')
                && !address.contains(odd)
                && super::bucket::check_host(&host.to_ascii_lowercase()).is_ok() =>
        {
            Ok(format!("mailto:{address}"))
        }
        _ => Err(format!(
            "{contact:?} is not one e-mail address (ops@example.com)"
        )),
    }
}

/// The directory that is asked unless another is named.
#[must_use]
pub fn letsencrypt() -> String {
    KNOWN[0].1.to_owned()
}

/// Whether what the authority at `directory` issues is for trials.
pub(super) fn is_for_trials(directory: &str) -> bool {
    let uri = directory.parse::<http::Uri>().ok();
    uri.is_some_and(|uri| uri.host().is_some_and(|h| h.eq_ignore_ascii_case(TRIALS)))
}

/// Refuses a directory that does not say where to ask: the ACME client does not come back
/// from an address that is none.
pub(super) fn check_named(directory: &[u8]) -> Result<(), String> {
    let said = serde_json::from_slice::<serde_json::Value>(directory);
    let said = said.map_err(|_| "it answered no directory".to_owned())?;
    for name in ["newNonce", "newAccount", "newOrder", "renewalInfo"] {
        let at = match &said[name] {
            serde_json::Value::Null if name == "renewalInfo" => continue,
            at => at.as_str().and_then(|at| at.parse().ok()),
        };
        if !at.is_some_and(|at| may_ask(&at)) {
            return Err(format!("its directory has no https address as {name}"));
        }
    }
    Ok(())
}

/// Refuses what is not the `https` address of a directory.
pub(super) fn check_directory(address: &str) -> Result<(), String> {
    let uri = address.parse::<http::Uri>().ok();
    // A word of a line of `order` too.
    let good =
        uri.is_some_and(|uri| may_ask(&uri)) && address.chars().all(|c| c.is_ascii_graphic());
    if good {
        return Ok(());
    }
    Err(format!(
        "{address:?} is not the https address of an authority's directory: use \"letsencrypt\", \
         \"letsencrypt-staging\", or the https:// address that the authority gives"
    ))
}

/// Whether a request may go to `uri`: over HTTPS. The tests' authority is on this machine
/// without it, which a release build refuses as any other.
fn may_ask(uri: &http::Uri) -> bool {
    let Some(at) = uri.authority().filter(|at| !at.as_str().contains('@')) else {
        return false;
    };
    let port = at.as_str().strip_prefix(at.host()).unwrap_or("?");
    if at.host().is_empty() || !(port.is_empty() || at.port_u16().is_some()) {
        return false;
    }
    match uri.scheme_str() {
        Some("https") => true,
        Some("http") => cfg!(debug_assertions) && at.host() == "127.0.0.1",
        _ => false,
    }
}

/// Asks an authority: with the system's trusted authorities, and ring. It follows no
/// redirect, takes no proxy from its surroundings, and reads no more than [`MAX_ANSWER`].
struct Client(reqwest::Client);

/// The client for an authority.
///
/// # Errors
/// The system has no trusted authorities, or the client could not be made.
pub fn client() -> Result<Arc<dyn HttpClient>, String> {
    let ring = Arc::new(rustls::crypto::ring::default_provider());
    let tls = rustls::ClientConfig::builder_with_provider(ring)
        .with_safe_default_protocol_versions()
        .and_then(|tls| tls.with_platform_verifier())
        .map_err(|e| {
            format!(
                "this system's trusted authorities (its ca-certificates) could not be read: {e}"
            )
        })?
        .with_no_client_auth();
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(CONNECT)
        .timeout(EACH)
        .user_agent(format!("wasmkeep/{}", wasmkeep_cluster::VERSION))
        .build()
        .map_err(|e| format!("the client for the authority could not be made: {e}"))?;
    Ok(Arc::new(Client(client)))
}

impl HttpClient for Client {
    fn request(
        &self,
        req: http::Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = Result<BytesResponse, Error>> + Send>> {
        let client = self.0.clone();
        Box::pin(async move {
            let (parts, body) = req.into_parts();
            // The authority names the addresses itself, beyond the first.
            if !may_ask(&parts.uri) {
                return Err(Error::Str("an https address"));
            }
            let body = body.collect().await.map_or(Bytes::new(), |b| b.to_bytes());
            let sent = client
                .request(parts.method, parts.uri.to_string())
                .headers(parts.headers)
                .body(body)
                .send();
            let mut said = sent.await.map_err(failed)?;
            let mut all = Vec::new();
            while let Some(more) = said.chunk().await.map_err(failed)? {
                if all.len() + more.len() > MAX_ANSWER {
                    return Err(Error::Str("an answer of a size that it can have"));
                }
                all.extend_from_slice(&more);
            }
            let mut answer = http::Response::new(Full::new(Bytes::from(all)));
            *answer.status_mut() = said.status();
            *answer.headers_mut() = std::mem::take(said.headers_mut());
            Ok(answer.into())
        })
    }
}

/// What went wrong, with its causes: "error sending request" alone helps nobody.
fn failed(e: reqwest::Error) -> Error {
    let e = e.without_url();
    let mut why = e.to_string();
    let mut cause = std::error::Error::source(&e);
    while let Some(of) = cause {
        why = format!("{why}: {of}");
        cause = of.source();
    }
    Error::Other(why.into())
}

/// Where the terms of service are that who has an account at the authority agrees to, by its
/// directory. `None`: it names none.
///
/// # Errors
/// It did not answer, or not with a directory.
pub async fn terms(client: &dyn HttpClient, directory: &str) -> Result<Option<String>, String> {
    let request = http::Request::get(directory).body(BodyWrapper::default());
    let request = request.map_err(|e| e.to_string())?;
    let mut said = client.request(request).await.map_err(|e| e.to_string())?;
    let body = said.body.into_bytes().await.map_err(|e| e.to_string())?;
    if said.parts.status != http::StatusCode::OK {
        return Err(format!("it answered {}", said.parts.status));
    }
    let said: serde_json::Value =
        serde_json::from_slice(&body).map_err(|_| "it answered no directory".to_owned())?;
    let terms = said["meta"]["termsOfService"].as_str();
    Ok(terms.map(super::bucket::plain))
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[test]
    fn an_authority_is_a_name_or_an_https_address() {
        for (given, address) in KNOWN
            .into_iter()
            .chain([("https://ca.test:14000/dir", "https://ca.test:14000/dir")])
        {
            assert_eq!(directory(given).unwrap(), address);
        }
        for odd in [
            "",
            "letsencrypt2",
            "ca.test/directory",
            "http://ca.test/directory",
            "http://127.0.0.2/directory",
            "http://localhost/directory",
            "ftp://ca.test",
            "https://",
            "https://a b/",
            "https://user:word@ca.test/directory",
            "https://[",
            "https://:443/directory",
            "https://ca.test:port/directory",
            "https://ca.test:70000/directory",
        ] {
            let e = directory(odd).unwrap_err();
            assert!(e.contains("letsencrypt-staging"), "{odd}: {e}");
        }
        // What the tests need is not in a release.
        let loopback = directory("http://127.0.0.1:80/directory");
        assert_eq!(loopback.is_ok(), cfg!(debug_assertions));
    }

    #[test]
    fn a_contact_is_one_address() {
        for given in ["ops@shop.test", "mailto:ops@shop.test"] {
            assert_eq!(contact(given).unwrap(), "mailto:ops@shop.test");
        }
        for odd in [
            "",
            "ops",
            "@shop.test",
            "ops@",
            "a@b.test,c@d.test",
            "a@b@c.test",
            "a b@c.test",
            "ops@c.test?subject=x",
            "https://shop.test",
        ] {
            assert!(contact(odd).is_err(), "{odd}");
        }
    }

    /// An authority that says `said` to each request, and then no more.
    async fn says(said: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("http://{}/directory", listener.local_addr().unwrap());
        let serving = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut asked = [0; 4096];
            let _ = tcp.read(&mut asked).await;
            let _ = tcp.write_all(&said).await;
        });
        (at, serving)
    }

    #[tokio::test]
    async fn the_terms_are_read_from_the_directory() {
        let client = client().unwrap();
        let answer = |status: &str, body: &str| {
            let len = body.len();
            format!("HTTP/1.1 {status}\r\nContent-Length: {len}\r\n\r\n{body}").into_bytes()
        };
        let named = r#"{"meta":{"termsOfService":"https://ca.test/terms"}}"#;
        for (said, want) in [
            (answer("200 OK", named), Ok(Some("https://ca.test/terms"))),
            (answer("200 OK", "{}"), Ok(None)),
            (answer("200 OK", "hello"), Err("no directory")),
            (answer("503 Busy", named), Err("503")),
            (
                b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/\r\nContent-Length: 0\r\n\r\n"
                    .to_vec(),
                Err("302"),
            ),
        ] {
            let (at, _serving) = says(said).await;
            let got = terms(client.as_ref(), &at).await;
            match (got, want) {
                (Ok(got), Ok(want)) => assert_eq!(got.as_deref(), want),
                (Err(got), Err(want)) => assert!(got.contains(want), "{got}"),
                (got, want) => panic!("{got:?}, not {want:?}"),
            }
        }
    }

    /// An answer without an end is not read into memory.
    #[tokio::test]
    async fn an_answer_is_bounded_while_it_is_read() {
        let client = client().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("http://{}/directory", listener.local_addr().unwrap());
        let serving = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let _ = tcp.read(&mut [0; 4096]).await;
            tcp.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
            let mut sent = 0;
            while tcp.write_all(&[b' '; 64 * 1024]).await.is_ok() {
                sent += 64 * 1024;
            }
            sent
        });
        let e = terms(client.as_ref(), &at).await.unwrap_err();
        assert!(e.contains("size"), "{e}");
        // It ends when the client hangs up, with what the sockets hold on its way.
        assert!(serving.await.unwrap() < 32 * MAX_ANSWER);
    }

    #[test]
    fn a_trial_is_known_by_its_host() {
        let of = |name: &str| directory(name).unwrap();
        assert!(is_for_trials(&of("letsencrypt-staging")));
        assert!(is_for_trials(
            "https://ACME-staging-v02.api.letsencrypt.org:443/"
        ));
        assert!(!is_for_trials(&of("letsencrypt")));
        assert!(!is_for_trials(
            "https://ca.test/acme-staging-v02.api.letsencrypt.org"
        ));
    }

    #[tokio::test]
    async fn an_authority_without_a_known_signer_is_not_asked() {
        let (at, _serving) = says(b"not TLS".to_vec()).await;
        let client = client().unwrap();
        let at = at.replace("http://", "https://");
        assert!(terms(client.as_ref(), &at).await.is_err());
        // Nor is another address that it names, without TLS.
        let named = http::Request::get("http://ca.test/new").body(BodyWrapper::default());
        assert!(client.request(named.unwrap()).await.is_err());
    }
}

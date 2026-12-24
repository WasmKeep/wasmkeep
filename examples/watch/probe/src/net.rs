//! Names, connections and TLS, within what this probe may reach.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{CertificateError, ClientConfig, RootCertStore};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use watch_checks::Kind;

use crate::Trouble;

/// What this probe may do, from its own file: the list comes from elsewhere,
/// and must not be able to send it anywhere.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub kinds: Vec<Kind>,
    /// The ports it may connect to. DNS asks port 53, and ping has none.
    pub ports: Vec<u16>,
    /// Private, loopback and other addresses that are not public.
    #[serde(default)]
    pub allow_private: bool,
}

impl Policy {
    pub fn kind(&self, kind: Kind) -> Result<(), Trouble> {
        if self.kinds.contains(&kind) {
            return Ok(());
        }
        Err(Trouble::unable(
            "this probe may not make this kind of check",
        ))
    }

    fn port(&self, port: u16) -> Result<(), Trouble> {
        if self.ports.contains(&port) {
            return Ok(());
        }
        Err(Trouble::unable(format!(
            "this probe may not use port {port}"
        )))
    }
}

/// Whether `ip` is a public address.
pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_documentation()
                || a == 0
                || a >= 224
                || (a == 100 && (64..128).contains(&b))
                || (a == 192 && b == 0 && c == 0)
                || (a == 198 && (b == 18 || b == 19)))
        }
        IpAddr::V6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return is_public(IpAddr::V4(v4));
            }
            // Global unicast, without the ranges that carry an IPv4 address
            // or stand in documents.
            let [a, b, ..] = ip.segments();
            (0x2000..0x4000).contains(&a)
                && a != 0x2002
                && !(a == 0x2001 && (b == 0 || b == 0xdb8))
                && !(a == 0x3fff && b < 0x1000)
        }
    }
}

/// The addresses of `host` that this probe may reach, IPv4 first.
pub async fn resolve(host: &str, port: u16, policy: &Policy) -> Result<Vec<SocketAddr>, Trouble> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let mut all: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| Trouble::down("the name has no address"))?
        .collect();
    if all.is_empty() {
        return Err(Trouble::down("the name has no address"));
    }
    all.retain(|a| policy.allow_private || is_public(a.ip()));
    if all.is_empty() {
        return Err(Trouble::unable(
            "this probe may not reach a private address",
        ));
    }
    all.sort_by_key(SocketAddr::is_ipv6);
    Ok(all)
}

/// Connects to the first address that answers, each with 5 s to do so.
pub async fn connect(host: &str, port: u16, policy: &Policy) -> Result<TcpStream, Trouble> {
    policy.port(port)?;
    let mut why = String::new();
    // Two are enough to tell: one check is not a scan of a large pool.
    for address in resolve(host, port, policy).await?.into_iter().take(2) {
        match tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(address)).await {
            Ok(Ok(stream)) => return Ok(stream),
            // The first is IPv4 if there is one: its reason says more.
            Ok(Err(e)) if why.is_empty() => why = refusal(&e),
            Err(_) if why.is_empty() => why = "no connection within 5 s".into(),
            _ => {}
        }
    }
    Err(Trouble::Down(why))
}

/// An error in a few words, without the address some of them carry.
pub fn refusal(e: &std::io::Error) -> String {
    use std::io::ErrorKind as K;
    match e.kind() {
        K::ConnectionRefused => "connection refused".into(),
        K::ConnectionReset | K::ConnectionAborted | K::BrokenPipe => "connection cut".into(),
        K::HostUnreachable | K::NetworkUnreachable => "no route".into(),
        K::TimedOut => "no answer in time".into(),
        K::UnexpectedEof => "connection closed too early".into(),
        _ => "connection failed".into(),
    }
}

/// Any connection a check talks over.
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// TLS as a browser checks it, against the public authorities and those the
/// operator adds.
#[derive(Debug, Clone)]
pub struct Tls {
    config: Arc<ClientConfig>,
}

/// When a certificate ends, in seconds since 1970.
fn until(cert: &CertificateDer<'_>) -> Option<i64> {
    let (_, cert) = x509_parser::parse_x509_certificate(cert).ok()?;
    Some(cert.validity().not_after.timestamp())
}

impl Tls {
    /// `ca`: a PEM file of more authorities, for private ones.
    pub fn new(ca: Option<&std::path::Path>) -> Result<Self, String> {
        let Some(ca) = ca else {
            return Self::trusting(Vec::new());
        };
        let more = CertificateDer::pem_file_iter(ca).and_then(Iterator::collect);
        Self::trusting(more.map_err(|e| format!("{}: {e}", ca.display()))?)
    }

    /// TLS that also trusts these authorities.
    pub fn trusting(more: Vec<CertificateDer<'static>>) -> Result<Self, String> {
        let mut roots = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        for ca in more {
            roots.add(ca).map_err(|e| e.to_string())?;
        }
        let config =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .with_root_certificates(roots)
                .with_no_client_auth();
        Ok(Self {
            config: Arc::new(config),
        })
    }

    /// Starts TLS on `stream`. Gives the encrypted stream and the end of the
    /// certificate.
    pub async fn start<S: Stream + 'static>(
        &self,
        host: &str,
        stream: S,
    ) -> Result<(Box<dyn Stream>, Option<i64>), Trouble> {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let name = ServerName::try_from(host.to_owned())
            .map_err(|_| Trouble::down("not a name TLS can check"))?;
        let stream = tokio_rustls::TlsConnector::from(Arc::clone(&self.config))
            .connect(name, stream)
            .await
            .map_err(|e| Trouble::Down(tls_error(&e)))?;
        let certificates = stream.get_ref().1.peer_certificates();
        let until = certificates.and_then(|c| until(c.first()?));
        Ok((Box::new(stream), until))
    }
}

fn tls_error(e: &std::io::Error) -> String {
    use rustls::Error as E;
    let inner = e.get_ref().and_then(|e| e.downcast_ref::<E>());
    match inner {
        Some(E::InvalidCertificate(why)) => match why {
            CertificateError::Expired | CertificateError::ExpiredContext { .. } => {
                "the certificate has expired"
            }
            CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
                "the certificate is not valid yet"
            }
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
                "the certificate is for another name"
            }
            CertificateError::UnknownIssuer => "the certificate's authority is not known",
            CertificateError::Revoked => "the certificate was revoked",
            _ => "the certificate is not valid",
        }
        .into(),
        Some(_) => "TLS failed".into(),
        None => format!("during TLS: {}", refusal(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::is_public;

    #[test]
    fn private_addresses_are_told_from_public_ones() {
        for ip in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "224.0.0.1",
            "255.255.255.255",
            "192.0.2.1",
            "198.18.0.1",
            "::1",
            "::",
            "fe80::1",
            "fd00::1",
            "::ffff:10.0.0.1",
            "2001:db8::1",
            "2002:a00:1::",
            "64:ff9b::a00:1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "1.1.1.1",
            "100.128.0.1",
            "172.32.0.1",
            "2606:4700::1111",
            "::ffff:1.1.1.1",
        ] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
    }
}

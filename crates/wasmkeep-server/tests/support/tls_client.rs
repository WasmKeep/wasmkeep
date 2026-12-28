//! A TLS client for the tests of the HTTPS port.

use std::sync::Arc;

/// A client that trusts `certs` (PEM) alone.
pub(crate) fn trusting(certs: &[&str]) -> Arc<rustls::ClientConfig> {
    use rustls::pki_types::{CertificateDer, pem::PemObject as _};
    let mut roots = rustls::RootCertStore::empty();
    for cert in certs {
        let cert = CertificateDer::from_pem_slice(cert.as_bytes()).unwrap();
        roots.add(cert).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    // Each handshake looks at the certificate.
    config.resumption = rustls::client::Resumption::disabled();
    Arc::new(config)
}

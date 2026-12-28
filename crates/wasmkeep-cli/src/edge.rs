//! The ports for clients from the internet (`--https-listen`), where no proxy is in front.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context as _;
use wasmkeep_server::https::{CertificateFiles, Certificates};

/// What the command line, or a node file, says of them.
#[derive(Debug, Clone, Default, clap::Args)]
pub(crate) struct EdgeArgs {
    /// Serve HTTPS on this address too (e.g. `0.0.0.0:443`), for a server
    /// without a proxy in front. Needs --tls-cert and --tls-key. The node
    /// tells the app where a client comes from (`X-Forwarded-*`), whatever
    /// the client says. HTTP/1.1 and WebSockets.
    #[arg(long, value_name = "ADDR", requires_all = ["tls_cert", "tls_key"])]
    pub(crate) https_listen: Option<SocketAddr>,

    /// The certificate of --https-listen and those that signed it, PEM
    /// (certbot's `fullchain.pem`). Read again every minute: a renewed one
    /// is taken without a restart. Repeatable, each with its --tls-key; a
    /// client gets the one for the name it asks for, else the first.
    #[arg(long, value_name = "FILE", requires = "https_listen")]
    pub(crate) tls_cert: Vec<PathBuf>,

    /// The private key of the --tls-cert in the same place, PEM. Refused if
    /// other users can read it: `0600`, or root's `0640` with the server's
    /// group.
    #[arg(long, value_name = "FILE", requires = "tls_cert")]
    pub(crate) tls_key: Vec<PathBuf>,

    /// Connections one client address may hold on --https-listen, beside its
    /// open WebSockets; more are closed at once. An IPv6 network of 64 bits
    /// is one client. 0: no limit.
    #[arg(long, value_name = "N", default_value_t = 256)]
    pub(crate) max_connections_per_address: usize,
}

/// Those ports, bound, with their certificates read. `hostnames`: the names that reach the
/// process's apps, if it has a table of them.
pub(crate) fn bind(
    args: &EdgeArgs,
    hostnames: Vec<String>,
) -> anyhow::Result<wasmkeep_server::Edge> {
    let mut edge = wasmkeep_server::Edge::default();
    let Some(addr) = args.https_listen else {
        return Ok(edge);
    };
    anyhow::ensure!(
        args.tls_cert.len() == args.tls_key.len(),
        "each --tls-cert needs its --tls-key: there are {} and {}",
        args.tls_cert.len(),
        args.tls_key.len()
    );
    let files = args.tls_cert.iter().zip(&args.tls_key);
    let files = files.map(|(cert, key)| CertificateFiles {
        cert: cert.clone(),
        key: key.clone(),
    });
    let certificates = Certificates::load(files.collect(), hostnames)
        .map_err(|why| anyhow::anyhow!("--https-listen: {why}"))?;
    let socket = wasmkeep_server::bind_port(addr).with_context(|| {
        format!(
            "binding {addr} for HTTPS (a port below 1024 needs CAP_NET_BIND_SERVICE: \
             docs/deploy/single-node.md)"
        )
    })?;
    edge.https = Some((socket, Arc::new(certificates)));
    Ok(edge)
}

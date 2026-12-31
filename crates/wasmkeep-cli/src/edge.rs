//! The ports for clients from the internet (`--https-listen`), where no proxy is in front.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context as _;
use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use wasmkeep_server::https::authority::letsencrypt;
use wasmkeep_server::https::bucket::{CertificateStore, check_host};
use wasmkeep_server::https::keeper::{Keeper, Kept};
use wasmkeep_server::https::ordering::Authority;
use wasmkeep_server::https::{CertificateFiles, Certificates};
use wasmkeep_server::secrets::SecretsKey;

/// What the command line, or a node file, says of them.
#[derive(Debug, Clone, Default, clap::Args)]
pub(crate) struct EdgeArgs {
    /// Serve HTTPS on this address too (e.g. `0.0.0.0:443`), for a server
    /// without a proxy in front. Needs --auto-certificates, or --tls-cert and
    /// --tls-key. The node tells the app where a client comes from
    /// (`X-Forwarded-*`), whatever the client says. HTTP/1.1 and WebSockets.
    #[arg(long, value_name = "ADDR")]
    pub(crate) https_listen: Option<SocketAddr>,

    /// Order a certificate for this hostname, and renew it in time, at Let's
    /// Encrypt: needs --http-listen, reached at port 80 of the name, and --app
    /// with a --secrets-key, which its private key is sealed with in the
    /// bucket. Repeatable. A --tls-cert for the same name is used instead.
    #[arg(long, value_name = "NAME", value_parser = public_name,
        requires_all = ["https_listen", "app"], conflicts_with = "no_secrets")]
    pub(crate) auto_certificates: Vec<String>,

    /// You agree to the terms of service of the certificate authority, for
    /// --auto-certificates. Without this the node does not start, and says
    /// where they are.
    #[arg(long, requires = "auto_certificates")]
    pub(crate) acme_terms_agreed: bool,

    /// `[certificates] auto` of a node file: for every hostname of its apps.
    #[arg(skip)]
    pub(crate) auto: bool,

    /// The directory of `[certificates] authority`, or Let's Encrypt.
    #[arg(skip)]
    pub(crate) authority: Option<String>,

    /// `[certificates] contact`, as `mailto:`.
    #[arg(skip)]
    pub(crate) contact: Option<String>,

    /// The certificate of --https-listen and those that signed it, PEM
    /// (certbot's `fullchain.pem`). Looked at every 15 s: a renewed one
    /// is taken without a restart. Repeatable, each with its --tls-key; a
    /// client gets the one for the name it asks for, else the first.
    #[arg(long, value_name = "FILE", requires = "https_listen")]
    pub(crate) tls_cert: Vec<PathBuf>,

    /// The private key of the --tls-cert in the same place, PEM. Refused if
    /// other users can read it: `0600`, or root's `0640` with the server's
    /// group.
    #[arg(long, value_name = "FILE", requires = "tls_cert")]
    pub(crate) tls_key: Vec<PathBuf>,

    /// Plain HTTP on this address too (e.g. `0.0.0.0:80`), which sends every
    /// client on to --https-listen, for the names its certificates are for.
    #[arg(long, value_name = "ADDR", requires = "https_listen")]
    pub(crate) http_listen: Option<SocketAddr>,

    /// The port that clients reach --https-listen at, where --http-listen
    /// sends them on: only behind an address that maps ports, such as a
    /// container's. By default the one of --https-listen.
    #[arg(long, value_name = "PORT", requires = "http_listen", value_parser = clap::value_parser!(u16).range(1..))]
    pub(crate) https_public_port: Option<u16>,

    /// Answer a certificate authority's challenges on --http-listen from this
    /// folder: the DIR of `certbot certonly --webroot -w DIR`.
    #[arg(long, value_name = "DIR", requires = "http_listen")]
    pub(crate) acme_webroot: Option<PathBuf>,

    /// Connections one client address may hold on --https-listen and
    /// --http-listen, beside its open WebSockets; more are closed at once. An IPv6 network of 64 bits
    /// is one client. 0: no limit.
    #[arg(long, value_name = "N", default_value_t = 256)]
    pub(crate) max_connections_per_address: usize,
}

/// An app whose hostnames may have certificates ordered.
pub(crate) struct Ordering {
    /// Where it keeps them, by the keys that open them.
    pub(crate) store: CertificateStore,
    pub(crate) hosts: Vec<String>,
    /// The key to seal with, if the node has one of the app's.
    pub(crate) key: Option<SecretsKey>,
    /// To name it: `TENANT/APP`.
    pub(crate) app: String,
}

/// The ports of [`bind`], and what keeps their certificates.
#[derive(Default)]
pub(crate) struct Bound {
    pub(crate) edge: wasmkeep_server::Edge,
    keeping: Option<(Arc<Keeper>, Arc<Certificates>)>,
    /// One for each app of [`bind`], in its order; `None`: it has nothing ordered.
    apps: Vec<Option<Kept>>,
}

impl Bound {
    /// Keeps the certificates of app `i` for as long as it is polled, if it has any ordered.
    /// `node`: this node's id. `trial`: the app is served as one, and has none ordered.
    /// `turn`: whether it is this node's to look more often.
    pub(crate) fn keep(
        &self,
        i: usize,
        node: &str,
        trial: bool,
        turn: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Option<BoxFuture<'static, ()>> {
        let (keeper, certificates) = self.keeping.clone()?;
        let app = self.apps.get(i)?.clone()?;
        let node = node.to_owned();
        Some(keeper.keep(certificates, app, node, trial, turn).boxed())
    }
}

impl EdgeArgs {
    /// Whether certificates are ordered here.
    fn orders(&self) -> bool {
        self.auto || !self.auto_certificates.is_empty()
    }

    /// What cannot be served as it is, found before anything is read.
    pub(crate) fn check(&self) -> Result<(), String> {
        if self.https_listen.is_some() && self.tls_cert.is_empty() && !self.orders() {
            return Err(
                "--https-listen needs a certificate: --auto-certificates NAME has the \
                        node order one, --tls-cert and --tls-key bring one"
                    .into(),
            );
        }
        if !self.auto_certificates.is_empty() && self.http_listen.is_none() {
            return Err(
                "--auto-certificates needs --http-listen (e.g. 0.0.0.0:80): the \
                        certificate authority asks there whether the name is yours"
                    .into(),
            );
        }
        Ok(())
    }
}

/// `host` as a name that a public authority gives certificates for.
fn public_name(host: &str) -> Result<String, String> {
    let name = crate::node_file::hostname(host);
    let name = name.ok_or_else(|| format!("{host:?} is not a hostname"))?;
    check_host(&name).map_err(|e| no_public(&name, &e))?;
    Ok(name)
}

/// Why no authority gives `host` a certificate, and what to do.
fn no_public(host: &str, e: &impl std::fmt::Display) -> String {
    format!(
        "no public authority gives a certificate for {host} ({e}): bring one of your own for \
         that name"
    )
}

/// Those ports, bound, with their certificates read. `hostnames`: the names that reach the
/// process's apps, if it has a table of them. `apps`: those that may have some ordered, which
/// are for the hostnames that no file has a certificate for.
pub(crate) async fn bind(
    args: &EdgeArgs,
    hostnames: Vec<String>,
    apps: Vec<Ordering>,
) -> anyhow::Result<Bound> {
    let mut all = Bound::default();
    let Some(addr) = args.https_listen else {
        return Ok(all);
    };
    args.check().map_err(anyhow::Error::msg)?;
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
    let ordered = if args.orders() { apps } else { Vec::new() };
    let followed = ordered.iter().flat_map(|app| {
        let public = app.hosts.iter().filter(|host| check_host(host).is_ok());
        public.map(|host| (app.store.clone(), host.clone()))
    });
    let certificates =
        Certificates::load_and_follow(files.collect(), hostnames, followed.collect())
            .map_err(|why| anyhow::anyhow!("--https-listen: {why}"))?;
    let certificates = Arc::new(certificates);
    for app in ordered {
        let hosts = app.hosts.into_iter();
        // Nothing of the bucket is read yet: what has one has it from a file.
        let hosts: Vec<_> = hosts.filter(|h| !certificates.a_file_covers(h)).collect();
        let Some(host) = hosts.first() else {
            all.apps.push(None);
            continue;
        };
        for host in &hosts {
            check_host(host)
                .map_err(|e| anyhow::anyhow!("{}: {}", app.app, no_public(host, &e)))?;
        }
        let Some(key) = app.key else {
            anyhow::bail!(
                "a certificate is ordered for {host}, and its private key is kept in the bucket, \
                 sealed with a secrets key of {}, which this node does not have. Make one \
                 (`wasmkeep secrets new-key --out FILE`) and give it to each node of the app \
                 (secrets-key in the node file, or --secrets-key); or bring a certificate for \
                 {host}",
                app.app
            );
        };
        all.apps.push(Some(Kept {
            store: app.store,
            hosts,
            key,
        }));
    }
    if all.apps.iter().any(Option::is_some) {
        let keeper = Keeper::new(Authority {
            directory: args.authority.clone().unwrap_or_else(letsencrypt),
            contact: args.contact.clone(),
            terms_agreed: args.acme_terms_agreed,
        });
        let keeper = keeper.map_err(anyhow::Error::msg)?;
        let how = if args.auto {
            "terms-agreed = true under [certificates]"
        } else {
            "--acme-terms-agreed"
        };
        keeper.agreed(how).await.map_err(anyhow::Error::msg)?;
        all.keeping = Some((Arc::new(keeper), Arc::clone(&certificates)));
    }
    all.edge.https = Some((bound(addr)?, certificates));
    if let Some(addr) = args.http_listen {
        all.edge.http = Some(wasmkeep_server::HttpPort {
            socket: bound(addr)?,
            acme_webroot: args.acme_webroot.clone(),
            https_port: args.https_public_port,
        });
    }
    Ok(all)
}

fn bound(addr: SocketAddr) -> anyhow::Result<tokio::net::TcpSocket> {
    wasmkeep_server::bind_port(addr).with_context(|| {
        format!(
            "binding {addr} (a port below 1024 needs CAP_NET_BIND_SERVICE: \
             docs/deploy/https.md)"
        )
    })
}

#[cfg(test)]
mod tests;

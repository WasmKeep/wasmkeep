//! The certificates of the HTTPS port: read from files, chosen by the name a client asks
//! for, and changed for renewed ones while connections stay open. A certificate counts at a
//! handshake only.
//!
//! No error here holds anything of a key file, nor does any `Debug`.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use zeroize::Zeroizing;

pub mod bucket;

/// How often the files are looked at.
const LOOK_EVERY: Duration = Duration::from_secs(15);
/// The largest file of certificates or of a key.
const MAX_FILE: u64 = 1024 * 1024;

/// The files of one certificate: the chain with the server's own first, and its private
/// key, both PEM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertificateFiles {
    /// As certbot's `fullchain.pem`.
    pub cert: PathBuf,
    /// As certbot's `privkey.pem`. Private, by the rule of [`crate::env::read_file`].
    pub key: PathBuf,
}

/// A certificate that is served.
struct Loaded {
    key: Arc<CertifiedKey>,
    /// The DNS names it is for, lowercase, wildcards as they are.
    names: Vec<String>,
    addresses: Vec<IpAddr>,
    /// Seconds since 1970.
    not_before: i64,
    not_after: i64,
    /// Its SHA-256, the way tools print it.
    fingerprint: String,
    /// It was signed by another, whose certificate is not in the file.
    alone: bool,
}

impl std::fmt::Debug for Loaded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loaded")
            .field("names", &self.names)
            .field("not_after", &self.not_after)
            .field("fingerprint", &self.fingerprint)
            .finish_non_exhaustive()
    }
}

/// One pair of files, with what is served of it.
#[derive(Debug)]
struct Pair {
    files: CertificateFiles,
    served: RwLock<Arc<Loaded>>,
    /// The SHA-256 of the two files that were looked at last, and why they are not served,
    /// if they are not.
    looked: std::sync::Mutex<Inspection>,
}

#[derive(Debug, Default)]
struct Inspection {
    print: [u8; 32],
    why: Option<String>,
    missing: Vec<String>,
}

/// Those of this process, once they are served, for its metrics page and its heartbeat.
static SERVED: std::sync::Mutex<std::sync::Weak<Certificates>> =
    std::sync::Mutex::new(std::sync::Weak::new());

/// The certificates that this process serves.
pub(crate) fn served() -> Option<Arc<Certificates>> {
    SERVED.lock().unwrap_or_else(|p| p.into_inner()).upgrade()
}

/// When the first of those ends, in seconds since 1970.
pub(crate) fn first_end() -> Option<u64> {
    let ends = served()?.states().into_iter().map(|s| s.not_after).min()?;
    u64::try_from(ends).ok()
}

/// One certificate, for the metrics page.
pub(crate) struct State {
    /// Its first name, or a name that a refused renewal would lose.
    pub(crate) name: String,
    pub(crate) not_after: i64,
    /// Its files hold another now, which is not taken.
    pub(crate) refused: bool,
}

/// How long before its end a certificate that is still served is told of, once a day.
const ENDS_SOON: i64 = 14 * 86_400;

/// The certificates of the HTTPS port.
#[derive(Debug)]
pub struct Certificates {
    pairs: Vec<Pair>,
    /// The hostnames of the process's apps, where it has a table of them.
    hostnames: Vec<String>,
    look_every: Duration,
}

impl Certificates {
    /// Reads every certificate. `hostnames`: what the process's apps are reached by, or none
    /// when it takes every name.
    ///
    /// # Errors
    /// There is none, or a file cannot be read, is not private, or does not hold what it
    /// should. An expired certificate is no error, but a warning.
    pub fn load(files: Vec<CertificateFiles>, hostnames: Vec<String>) -> Result<Self, String> {
        if files.is_empty() {
            return Err("HTTPS needs a certificate".into());
        }
        let mut pairs = Vec::new();
        for files in files {
            let (print, read) = look(&files);
            let loaded = read?;
            loaded.tell(&files, "serving");
            let now = now();
            if loaded.not_after <= now {
                tracing::warn!(cert = %files.cert.display(), "the certificate has expired: clients refuse it");
            } else if loaded.not_before > now {
                tracing::warn!(cert = %files.cert.display(), "the certificate is not valid yet");
            }
            if loaded.alone {
                tracing::warn!(
                    cert = %files.cert.display(),
                    "the file holds the server's certificate alone, without the one that signed \
                     it: some clients refuse that (certbot's fullchain.pem has both)"
                );
            }
            pairs.push(Pair {
                files,
                served: RwLock::new(Arc::new(loaded)),
                looked: std::sync::Mutex::new(Inspection {
                    print,
                    ..Default::default()
                }),
            });
        }
        let all = Self {
            pairs,
            hostnames,
            look_every: LOOK_EVERY,
        };
        for host in &all.hostnames {
            if !all.covers(host) {
                tracing::warn!(
                    host,
                    "no certificate covers this hostname: its clients refuse the first one"
                );
            }
        }
        Ok(all)
    }

    /// Looks at the files this often, for tests.
    #[must_use]
    pub fn looking_every(mut self, every: Duration) -> Self {
        self.look_every = every;
        self
    }

    /// The TLS of the HTTPS port: 1.3 and 1.2, `http/1.1`, no early data.
    pub(crate) fn server_config(self: &Arc<Self>) -> Result<Arc<rustls::ServerConfig>, String> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(|e| e.to_string())?
            .with_no_client_auth()
            .with_cert_resolver(Arc::clone(self) as Arc<dyn ResolvesServerCert>);
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        config.ticketer = rustls::crypto::ring::Ticketer::new().map_err(|e| e.to_string())?;
        Ok(Arc::new(config))
    }

    /// Whether a certificate that is served is for `host`.
    pub(crate) fn covers(&self, host: &str) -> bool {
        self.pairs.iter().any(|p| p.now().covers(host))
    }

    /// The certificate for `name`: that of the name itself, else of a wildcard, else the
    /// first.
    fn choose(&self, name: Option<&str>) -> Option<Arc<CertifiedKey>> {
        let all: Vec<_> = self.pairs.iter().map(Pair::now).collect();
        let named = name.map(|n| n.strip_suffix('.').unwrap_or(n).to_ascii_lowercase());
        let named = named.and_then(|name| {
            all.iter().find(|c| c.names.contains(&name)).or_else(|| {
                all.iter()
                    .find(|c| c.names.iter().any(|n| is_for(n, &name)))
            })
        });
        named.or(all.first()).map(|c| Arc::clone(&c.key))
    }

    pub(crate) fn states(&self) -> Vec<State> {
        let states = |p: &Pair| {
            let looked = p.looked.lock().unwrap_or_else(|p| p.into_inner());
            let of = p.now();
            let refused = looked.why.is_some();
            // Keep the existing series for the certificate. Also name each
            // host that would have lost coverage while the refusal lasts.
            let first = of
                .names
                .first()
                .cloned()
                .or_else(|| of.addresses.first().map(ToString::to_string))
                .unwrap_or_default();
            std::iter::once(first)
                .chain(looked.missing.clone())
                .map(move |name| State {
                    name,
                    not_after: of.not_after,
                    refused,
                })
        };
        // One line for a name: of two certificates for it, the one that ends first.
        let mut all: std::collections::BTreeMap<String, State> = Default::default();
        for new in self.pairs.iter().flat_map(states) {
            match all.get_mut(&new.name) {
                Some(known) => {
                    known.not_after = known.not_after.min(new.not_after);
                    known.refused |= new.refused;
                }
                None => {
                    all.insert(new.name.clone(), new);
                }
            }
        }
        all.into_values().collect()
    }

    /// Tells of each certificate that ends soon, or has.
    fn tell_ends(&self) {
        let now = now();
        for state in self.states() {
            if state.not_after - now < ENDS_SOON {
                tracing::warn!(
                    name = %state.name,
                    ends = %utc(state.not_after),
                    "a certificate ends soon, or has ended, and no newer one was taken from its files"
                );
            }
        }
    }

    /// Looks at the files again and again.
    pub(crate) async fn follow(self: Arc<Self>) {
        *SERVED.lock().unwrap_or_else(|p| p.into_inner()) = Arc::downgrade(&self);
        let mut told: Option<tokio::time::Instant> = None;
        loop {
            if told.is_none_or(|at| at.elapsed() >= Duration::from_secs(86_400)) {
                told = Some(tokio::time::Instant::now());
                self.tell_ends();
            }
            tokio::time::sleep(self.look_every).await;
            let this = Arc::clone(&self);
            let looked = tokio::task::spawn_blocking(move || this.look_again()).await;
            if let Err(e) = looked {
                tracing::warn!(error = %e, "looking at the certificates failed");
            }
        }
    }

    /// Takes what is new in the files and good, and keeps what is served otherwise.
    fn look_again(&self) {
        for pair in &self.pairs {
            let (print, read) = look(&pair.files);
            let mut looked = pair.looked.lock().unwrap_or_else(|p| p.into_inner());
            // One that was refused is judged again: its dates can be right by now.
            if looked.print == print && looked.why.is_none() {
                continue;
            }
            let old = pair.now();
            let mut missing = Vec::new();
            let taken = read.and_then(|new| {
                let now = now();
                if new.not_after <= now {
                    return Err("it has expired".into());
                }
                if new.not_before > now {
                    return Err("it is not valid yet".into());
                }
                missing = self.lost_names(pair, &old, &new, now);
                if !missing.is_empty() {
                    return Err(format!(
                        "it is not for {}, which the one before is for",
                        missing.join(", ")
                    ));
                }
                Ok(new)
            });
            let why = match taken {
                Ok(new) => {
                    // The same, written again.
                    if new.fingerprint != old.fingerprint {
                        new.tell(&pair.files, "a new certificate");
                    }
                    *pair.served.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(new);
                    None
                }
                Err(why) if looked.print == print && looked.why.as_ref() == Some(&why) => Some(why),
                Err(why) => {
                    tracing::warn!(
                        cert = %pair.files.cert.display(),
                        "the changed certificate is not taken, the one before is served on: {why}"
                    );
                    Some(why)
                }
            };
            *looked = Inspection {
                print,
                why,
                missing,
            };
        }
    }

    /// Check the set as it would be after this one swap. Without an app
    /// table, every DNS name (including wildcards) and IP SAN counts.
    fn lost_names(&self, pair: &Pair, old: &Loaded, new: &Loaded, now: i64) -> Vec<String> {
        let names = if self.hostnames.is_empty() {
            old.names
                .iter()
                .cloned()
                .chain(old.addresses.iter().map(ToString::to_string))
                .collect()
        } else {
            self.hostnames.clone()
        };
        names
            .into_iter()
            .filter(|host| {
                old.covers(host)
                    && !new.covers(host)
                    && !self
                        .pairs
                        .iter()
                        .filter(|other| !std::ptr::eq(pair, *other))
                        .map(Pair::now)
                        .any(|c| c.not_before <= now && now < c.not_after && c.covers(host))
            })
            .collect()
    }
}

impl ResolvesServerCert for Certificates {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.choose(hello.server_name())
    }
}

impl Pair {
    fn now(&self) -> Arc<Loaded> {
        Arc::clone(&self.served.read().unwrap_or_else(|p| p.into_inner()))
    }
}

// WebPKI enumerates DNS names but only tests individual IP addresses.
// Walk the parsed leaf's extensions to enumerate iPAddress (RFC 5280).
fn ip_addresses(leaf: &[u8]) -> Option<Vec<IpAddr>> {
    use crate::cluster_tls::pinning::der_element;
    let (cert, _) = der_element(leaf, 0x30)?;
    let (mut fields, _) = der_element(cert, 0x30)?;
    let mut addresses = Vec::new();
    while let Some(&tag) = fields.first() {
        let (field, rest) = der_element(fields, tag)?;
        fields = rest;
        // extensions [3] EXPLICIT
        if tag != 0xa3 {
            continue;
        }
        let (mut extensions, _) = der_element(field, 0x30)?;
        while !extensions.is_empty() {
            let (extension, rest) = der_element(extensions, 0x30)?;
            extensions = rest;
            let (oid, value) = der_element(extension, 0x06)?;
            // subjectAltName
            if oid != [0x55, 0x1d, 0x11] {
                continue;
            }
            let value = der_element(value, 0x01).map_or(value, |(_, rest)| rest); // critical
            let (encoded, _) = der_element(value, 0x04)?;
            let (mut names, _) = der_element(encoded, 0x30)?;
            while let Some(&kind) = names.first() {
                let (bytes, rest) = der_element(names, kind)?;
                names = rest;
                if kind == 0x87 {
                    addresses.push(match bytes.len() {
                        4 => IpAddr::from(<[u8; 4]>::try_from(bytes).ok()?),
                        16 => IpAddr::from(<[u8; 16]>::try_from(bytes).ok()?),
                        _ => return None,
                    });
                }
            }
        }
    }
    Some(addresses)
}

impl Loaded {
    fn covers(&self, host: &str) -> bool {
        let address = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = address.parse::<IpAddr>() {
            return self.is_for_address(ip);
        }
        self.names.iter().any(|n| is_for(n, host))
    }

    fn is_for_address(&self, address: IpAddr) -> bool {
        let address = rustls::pki_types::ServerName::IpAddress(address.into());
        self.key.cert.first().is_some_and(|cert| {
            webpki::EndEntityCert::try_from(cert)
                .is_ok_and(|cert| cert.verify_is_valid_for_subject_name(&address).is_ok())
        })
    }

    fn tell(&self, files: &CertificateFiles, what: &str) {
        tracing::info!(
            cert = %files.cert.display(),
            names = %self.names.join(", "),
            sha256 = %self.fingerprint,
            ends = %utc(self.not_after),
            "{what}"
        );
    }
}

/// Whether a certificate's name `name` is for `host`: a wildcard stands for one label.
fn is_for(name: &str, host: &str) -> bool {
    let wild = name.strip_prefix("*.").zip(host.split_once('.'));
    name == host || wild.is_some_and(|(parent, (label, rest))| !label.is_empty() && parent == rest)
}

/// `2027-03-01 12:00 UTC`.
fn utc(at: i64) -> String {
    let at = u64::try_from(at).unwrap_or(0);
    let (year, month, day) = crate::connect::s3::civil(at / 86_400);
    let (hour, minute) = (at % 86_400 / 3_600, at % 3_600 / 60);
    format!("{year}-{month:02}-{day:02} {hour:02}:{minute:02} UTC")
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .unwrap_or(0)
}

/// Reads the two files: what they hold, hashed, and the certificate if it is good.
fn look(files: &CertificateFiles) -> ([u8; 32], Result<Loaded, String>) {
    use sha2::Digest as _;
    let cert = read(&files.cert, false);
    let key = read(&files.key, true);
    let mut hash = sha2::Sha256::new();
    for file in [&cert, &key] {
        // An error is a state of the file too, told once.
        let (tag, bytes) = match file {
            Ok(bytes) => (0u8, bytes.as_slice()),
            Err(e) => (1, e.as_bytes()),
        };
        hash.update([tag]);
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    let loaded = cert.and_then(|cert| parse(files, &cert, &key?));
    (hash.finalize().into(), loaded)
}

fn read(path: &Path, private: bool) -> Result<Zeroizing<Vec<u8>>, String> {
    use std::io::Read as _;
    let shown = path.display();
    let failed = |e: std::io::Error| format!("{shown}: {e}");
    // Before opening: opening a fifo would block.
    if !std::fs::metadata(path).map_err(failed)?.is_file() {
        return Err(format!("{shown}: not a file"));
    }
    let file = std::fs::File::open(path).map_err(failed)?;
    if private {
        crate::env::check_key_file(&file, path)?;
        check_folders(path)?;
    }
    let size = file.metadata().map_err(failed)?.len();
    if size > MAX_FILE {
        return Err(format!("{shown}: larger than {MAX_FILE} bytes"));
    }
    // Room for all of it from the start: a buffer that grows leaves copies behind.
    let mut bytes = Zeroizing::new(Vec::with_capacity(size as usize + 1));
    file.take(MAX_FILE)
        .read_to_end(&mut bytes)
        .map_err(failed)?;
    Ok(bytes)
}

/// Refuses a key whose folder, or that of the file which a link leads to, others may write
/// in: they could put another in its place.
fn check_folders(path: &Path) -> Result<(), String> {
    let real = std::fs::canonicalize(path).map_err(|e| format!("{}: {e}", path.display()))?;
    for path in [path, &real] {
        let folder = match path.parent() {
            Some(folder) if !folder.as_os_str().is_empty() => folder,
            _ => Path::new("."),
        };
        crate::env::check_key_folder(folder)?;
    }
    Ok(())
}

fn parse(files: &CertificateFiles, cert: &[u8], key: &[u8]) -> Result<Loaded, String> {
    let (cert_at, key_at) = (files.cert.display(), files.key.display());
    let chain = CertificateDer::pem_slice_iter(cert)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| format!("{cert_at}: not whole, or not PEM"))?;
    let leaf = chain
        .first()
        .ok_or_else(|| format!("{cert_at}: no certificate in it"))?;
    // The parser's own errors can quote a line of the file.
    let key = PrivateKeyDer::from_pem_slice(key).map_err(|_| {
        format!("{key_at}: no whole private key in it (PEM; one with a passphrase cannot be read)")
    })?;
    let key = rustls::crypto::ring::sign::any_supported_type(&key).map_err(|_| {
        format!("{key_at}: a kind of key that is not supported (RSA, P-256, P-384 and Ed25519 are)")
    })?;
    let unreadable = || format!("{cert_at}: the certificate does not decode");
    let decoded = webpki::EndEntityCert::try_from(leaf).map_err(|_| unreadable())?;
    let names = decoded
        .valid_dns_names()
        .map(str::to_ascii_lowercase)
        .collect();
    let alone = chain.len() == 1 && decoded.issuer() != decoded.subject();
    let (not_before, not_after) =
        crate::cluster_tls::pinning::validity(leaf).ok_or_else(unreadable)?;
    let print = crate::cluster_tls::pinning::fingerprint(leaf);
    let fingerprint = print.iter().map(|b| format!("{b:02x}")).collect();
    let key = CertifiedKey::new(chain.clone(), key);
    // Nor is one of ours whose public half is not known.
    key.keys_match()
        .map_err(|_| format!("{key_at}: not the key of {cert_at}"))?;
    Ok(Loaded {
        key: Arc::new(key),
        names,
        addresses: ip_addresses(leaf).ok_or_else(unreadable)?,
        not_before,
        not_after,
        fingerprint,
        alone,
    })
}

#[cfg(test)]
mod tests;

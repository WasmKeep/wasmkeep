//! The certificates that nodes order, in the bucket: one for each hostname, owned by the app
//! that has the hostname.
//!
//! ```text
//! apps/<tenant>/<app>/tls/account                    # sealed: the account's key, and its authority
//! apps/<tenant>/<app>/tls/<host>/order               # who orders, how far it is, when to try again
//! apps/<tenant>/<app>/tls/<host>/key/<attempt>       # sealed: the key of an order under way
//! apps/<tenant>/<app>/tls/<host>/cert/<seq:016x>     # sealed: the chain and its key
//! apps/<tenant>/<app>/tls/<host>/current             # which of those is served
//! apps/<tenant>/<app>/tls/<host>/challenge/<token>   # what the authority is answered
//! ```
//!
//! Sealed objects have the form of the app's secrets
//! ([ADR 0016](../../../../docs/adr/0016-secrets-in-the-bucket.md)), under a key that is
//! derived for them alone, and with the name above as associated data: one that is moved to
//! another name, app or bucket prefix does not open. The others are lines of text, the first
//! of which says their form; what a later form says is refused, never guessed.
//!
//! Every write is conditional: it creates its object, or replaces the version that the writer
//! read. No key is in an error, nor in any `Debug`. Who writes them is [`super::ordering`].

use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt as _;
use object_store::path::Path as StorePath;
use object_store::{
    ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use rustls::pki_types::PrivatePkcs8KeyDer;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use zeroize::Zeroizing;

use crate::secret_store::bucket_description;
use crate::secrets::{
    Kind, Place, SecretsError, SecretsKey, object_name, parse_object_name, push_field,
};

/// The sealed objects here. A chain with its key has a few KiB.
const SEALED: Kind = Kind {
    salt: b"wasmkeep-tls",
    format: "wasmkeep-tls 1",
    most: 64 * 1024,
};
const ORDER: &str = "wasmkeep-tls-order 1";
const CURRENT: &str = "wasmkeep-tls-current 1";
const CHALLENGE: &str = "wasmkeep-tls-challenge 1";
/// More than any of the lines of text has.
const MAX_TEXT: usize = 8 * 1024;
/// The most that is kept of why an attempt failed.
const MAX_WHY: usize = 500;
/// Numbers tried for a certificate before giving up.
const ATTEMPTS: usize = 8;
/// The last certificates of a hostname that are kept, beside the current one.
const KEPT: usize = 3;
/// How long the answer to a challenge is kept. Authorities give an authorization up well
/// before, a week after it was made or sooner.
const ANSWER_FOR: Duration = Duration::from_secs(30 * 86_400);
/// How long the bucket's clock is counted on from one reading.
const CLOCK_FOR: Duration = Duration::from_secs(3600);

/// Why the bucket did not give or take one of these objects. Never holds a key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TlsError {
    /// The bucket refused or did not answer: what was written may be there or not.
    #[error("bucket: {0}")]
    Bucket(String),
    /// Not in a form that this version writes: damaged, or of a later one.
    #[error("{0}: not in a form that this version reads")]
    Unknown(String),
    /// It is named, and not there.
    #[error("{0} is missing")]
    Missing(String),
    /// It cannot be sealed, or does not open.
    #[error("{0}: {1}")]
    Sealed(String, SecretsError),
    /// A hostname, token or attempt that no object is named by.
    #[error("{0:?} cannot be a part of an object's name here")]
    BadName(String),
    /// So many are never there: they are not counted to the end.
    #[error("{0} has more than {1} objects")]
    TooMany(String, usize),
    /// Others kept taking the next number.
    #[error("{0}: other nodes keep storing certificates")]
    Busy(String),
}

/// A private key, PKCS#8 in DER. It is wiped when dropped, and `Debug` shows nothing of it.
#[derive(Clone, PartialEq, Eq)]
pub struct PrivateKey(Zeroizing<Vec<u8>>);

impl PrivateKey {
    /// The key with these bytes.
    #[must_use]
    pub fn new(der: Zeroizing<Vec<u8>>) -> Self {
        Self(der)
    }

    /// Its bytes, where they are.
    #[must_use]
    pub fn der(&self) -> PrivatePkcs8KeyDer<'_> {
        PrivatePkcs8KeyDer::from(self.0.as_slice())
    }
}

impl std::fmt::Debug for PrivateKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateKey(..)")
    }
}

/// An app's account at an authority. Its key is stored before the authority hears of it: who
/// registers it again finds the same account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account {
    /// The address of the authority's directory.
    pub directory: String,
    /// What the account signs with.
    pub key: PrivateKey,
}

/// A certificate as it was issued, with its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Certificate {
    /// The directory of the authority that it is from: one of a staging authority is not
    /// good enough once production is asked for.
    pub directory: String,
    /// PEM, the server's own first.
    pub chain: String,
    /// The key of the first.
    pub key: PrivateKey,
}

/// How the order of a hostname's certificate stands. It is never deleted: it is what keeps
/// a restart, or another node, from asking an authority too often. Times are milliseconds
/// since 1970 by the bucket's clock.
///
/// A node that does not know the form of one leaves the hostname to the nodes that do: it
/// writes nothing, and orders nothing. No more is needed while nodes of two versions run,
/// for a node serves by `current` alone and never looks here to do it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Order {
    /// The node that orders now.
    pub claim: Option<Claim>,
    /// What is under way. It stays when another node takes the order over, and names the key.
    pub attempt: Option<Attempt>,
    /// Attempts that failed since one went well.
    pub failures: u32,
    /// No new attempt before.
    pub not_before_ms: u64,
    /// The last certificates that were asked for, the oldest first.
    pub asked: Vec<Asked>,
    /// What the authority said of the renewal of a certificate.
    pub renewal: Option<Renewal>,
    /// Why the last attempt failed, or why none can be made. Line breaks become spaces, and
    /// a long text is cut.
    pub why: Option<String>,
    /// When the last attempt began.
    pub attempted_ms: Option<u64>,
    /// The number of the certificate that was current when a node looked last, and when that
    /// one ends. For who has no key to open it.
    pub serves: Option<(u64, u64)>,
    /// The number of a current certificate that an operator said to order another in place
    /// of ([`super::retry`]), whether it opens or not.
    pub given_up: Option<u64>,
}

/// Who orders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    /// The node's id.
    pub node: String,
    /// Drawn for this claim: a bucket whose versions are hashes of what they hold would
    /// else take two claims for one.
    pub id: String,
    /// When it was made.
    pub at_ms: u64,
}

/// One attempt at a certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    /// What its key is stored under. Drawn for each, and never used again.
    pub id: String,
    /// The directory of the authority that is asked.
    pub directory: String,
    /// Where the authority has the order, once it said so.
    pub address: Option<String>,
    /// The certificate was asked for, or was about to be: it is in [`Order::asked`].
    pub asked: bool,
}

/// A certificate that an authority was asked for, whether it came or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked {
    /// When.
    pub at_ms: u64,
    /// The authority's directory: each counts for itself.
    pub directory: String,
}

/// When an authority would have a certificate renewed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Renewal {
    /// The certificate's number.
    pub seq: u64,
    /// When to ask again.
    pub again_ms: u64,
    /// The moment, if it named one.
    pub at_ms: Option<u64>,
}

impl Order {
    fn text(&self) -> String {
        use std::fmt::Write as _;
        let mut out = format!("{ORDER}\n");
        if let Some(Claim { node, id, at_ms }) = &self.claim {
            let _ = writeln!(out, "claim {node} {id} {at_ms}");
        }
        if let Some(of) = &self.attempt {
            let _ = write!(out, "attempt {} {}", of.id, of.directory);
            if let Some(address) = &of.address {
                let _ = write!(out, " {address}{}", if of.asked { " asked" } else { "" });
            }
            out.push('\n');
        }
        let _ = writeln!(out, "failures {}", self.failures);
        let _ = writeln!(out, "not-before {}", self.not_before_ms);
        for Asked { at_ms, directory } in &self.asked {
            let _ = writeln!(out, "asked {at_ms} {directory}");
        }
        if let Some(of) = &self.renewal {
            let at = of.at_ms.map(|at| format!(" {at}")).unwrap_or_default();
            let _ = writeln!(out, "renewal {} {}{at}", of.seq, of.again_ms);
        }
        if let Some(why) = &self.why {
            let _ = writeln!(out, "why {}", plain(why));
        }
        if let Some(at) = self.attempted_ms {
            let _ = writeln!(out, "attempted {at}");
        }
        if let Some((seq, ends)) = self.serves {
            let _ = writeln!(out, "serves {seq} {ends}");
        }
        if let Some(seq) = self.given_up {
            let _ = writeln!(out, "given-up {seq}");
        }
        out
    }

    /// What [`Self::text`] writes, and nothing else.
    fn parse(text: &str) -> Option<Self> {
        let mut order = Self::default();
        for line in text.strip_prefix(ORDER)?.strip_prefix('\n')?.lines() {
            let (name, rest) = line.split_once(' ')?;
            let words: Vec<&str> = rest.split(' ').collect();
            match (name, words.as_slice()) {
                ("claim", &[node, id, at]) => {
                    order.claim = Some(Claim {
                        node: node.to_owned(),
                        id: id.to_owned(),
                        at_ms: at.parse().ok()?,
                    });
                }
                ("attempt", &[id, directory, ref rest @ ..]) => {
                    let (address, asked) = match rest {
                        [] => (None, false),
                        [address] => (Some((*address).to_owned()), false),
                        [address, "asked"] => (Some((*address).to_owned()), true),
                        _ => return None,
                    };
                    order.attempt = Some(Attempt {
                        id: id.to_owned(),
                        directory: directory.to_owned(),
                        address,
                        asked,
                    });
                }
                ("failures", &[n]) => order.failures = n.parse().ok()?,
                ("not-before", &[at]) => order.not_before_ms = at.parse().ok()?,
                ("asked", &[at, directory]) => order.asked.push(Asked {
                    at_ms: at.parse().ok()?,
                    directory: directory.to_owned(),
                }),
                ("renewal", &[seq, again, ref at @ ..]) if at.len() < 2 => {
                    let at = at.first().map(|at| at.parse()).transpose();
                    order.renewal = Some(Renewal {
                        seq: seq.parse().ok()?,
                        again_ms: again.parse().ok()?,
                        at_ms: at.ok()?,
                    });
                }
                ("why", _) => order.why = Some(rest.to_owned()),
                ("attempted", &[at]) => order.attempted_ms = Some(at.parse().ok()?),
                ("serves", &[seq, ends]) => {
                    order.serves = Some((seq.parse().ok()?, ends.parse().ok()?));
                }
                ("given-up", &[seq]) => order.given_up = Some(seq.parse().ok()?),
                _ => return None,
            }
        }
        // Each line once, in its place, and spelled as it is written.
        (order.text() == text).then_some(order)
    }
}

/// What became of an app's sealed objects when its secrets key was changed.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SealedAgain {
    /// Now under the new key.
    pub again: usize,
    /// Under it before.
    pub already: usize,
    /// Those that no key at hand opens, each with its name.
    pub left: Vec<TlsError>,
}

/// Every app under `prefix` (`tenant/app`) that has anything of a certificate, but those in
/// `known`, which are not looked at.
///
/// # Errors
/// The bucket's.
pub async fn other_apps_with_certificates(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    known: impl Fn(&str, &str) -> bool,
) -> Result<Vec<(String, String)>, TlsError> {
    let mut found = Vec::new();
    for (tenant, app) in crate::secret_store::apps_under(store, prefix)
        .await
        .map_err(bucket)?
    {
        let of =
            |t: &str, a: &str| CertificateStore::new(Arc::clone(store), prefix, t, a, Vec::new());
        if !known(&tenant, &app) && of(&tenant, &app).any().await? {
            found.push((tenant, app));
        }
    }
    Ok(found)
}

/// The certificates of one app in the bucket, and what orders them.
#[derive(Debug, Clone)]
pub struct CertificateStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    tenant: String,
    app: String,
    /// Those that open what is sealed.
    keys: Vec<SecretsKey>,
    /// The bucket's clock when it was read last, and when that was.
    clock: Arc<tokio::sync::Mutex<Option<(u64, tokio::time::Instant)>>>,
}

/// An object's body, and its version for a replace.
type Found<T> = Option<(T, UpdateVersion)>;

impl CertificateStore {
    /// App `tenant/app` under the bucket key prefix `prefix` (may be empty; slashes around it
    /// are ignored). `keys`: the node's secrets keys for the app.
    #[must_use]
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        tenant: &str,
        app: &str,
        keys: Vec<SecretsKey>,
    ) -> Self {
        Self {
            store: crate::counted_store::for_app(store, prefix, tenant, app),
            prefix: prefix.trim_matches('/').to_owned(),
            tenant: tenant.to_owned(),
            app: app.to_owned(),
            keys,
            clock: Arc::default(),
        }
    }

    /// The time by the bucket's clock, in milliseconds since 1970. It is read once an hour,
    /// for that writes: this machine counts on from there, whatever its own clock says.
    ///
    /// # Errors
    /// The bucket's. The machine's clock does not stand in for it.
    pub async fn now_ms(&self) -> Result<u64, TlsError> {
        let known = *self.clock.lock().await;
        match known {
            Some((read, at)) if at.elapsed() < CLOCK_FOR => {
                Ok(read.saturating_add(millis(at.elapsed())))
            }
            _ => self.read_clock().await,
        }
    }

    /// [`Self::now_ms`], read now: for what must hold on a machine that stood still
    /// meanwhile, whose steady clock did too.
    ///
    /// # Errors
    /// As [`Self::now_ms`].
    pub async fn read_clock(&self) -> Result<u64, TlsError> {
        let mut clock = self.clock.lock().await;
        let bucket = ObjectStoreBucket::new(Arc::clone(&self.store), &self.prefix);
        let read = bucket.clock_ms().await;
        let read = read.map_err(|e| TlsError::Bucket(e.to_string()))?;
        // Behind by the time that took, never ahead.
        *clock = Some((read, tokio::time::Instant::now()));
        Ok(read)
    }

    /// The app's account, if it has one.
    ///
    /// # Errors
    /// The bucket, or it does not open.
    pub async fn account(&self) -> Result<Found<Account>, TlsError> {
        let name = "tls/account";
        let Some((plain, version)) = self.open(name).await? else {
            return Ok(None);
        };
        let [directory, key] = parts(name, &plain)?;
        let account = Account {
            directory: text(name, directory)?,
            key: PrivateKey(key),
        };
        Ok(Some((account, version)))
    }

    /// Stores the account in place of `from`, sealed with `key`. `None`: another node was
    /// first, and its account is the app's.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn write_account(
        &self,
        key: &SecretsKey,
        account: &Account,
        from: Option<UpdateVersion>,
    ) -> Result<Option<UpdateVersion>, TlsError> {
        let plain = joined([account.directory.as_bytes(), &account.key.0]);
        self.seal("tls/account", key, &plain, from).await
    }

    /// The version of the account, if there is one that no key at hand opens.
    ///
    /// # Errors
    /// The bucket's.
    pub(super) async fn unopened_account(&self) -> Result<Option<UpdateVersion>, TlsError> {
        let name = "tls/account";
        let Some((sealed, version)) = self.get(name, SEALED.largest()).await? else {
            return Ok(None);
        };
        let opened = SEALED.open(&self.keys, &self.place(), name, &sealed);
        Ok(opened.is_err().then_some(version))
    }

    /// The hostnames that a node of the app ever ordered a certificate for, sorted.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn hosts(&self) -> Result<Vec<String>, TlsError> {
        let folder = self.path("tls");
        let listed = self.store.list_with_delimiter(Some(&folder)).await;
        let listed = listed.map_err(bucket)?;
        let names = listed.common_prefixes.iter().filter_map(|p| p.filename());
        let mut names: Vec<_> = names.map(str::to_owned).collect();
        names.sort_unstable();
        Ok(names)
    }

    /// How the order for `host` stands; `None`: none was ever begun.
    ///
    /// # Errors
    /// The bucket, or it is not in a form that this version reads.
    pub async fn order(&self, host: &str) -> Result<Found<Order>, TlsError> {
        let name = of_host(host, "order")?;
        let Some((body, version)) = self.get(&name, MAX_TEXT).await? else {
            return Ok(None);
        };
        let order = std::str::from_utf8(&body).ok().and_then(Order::parse);
        let order = order.ok_or(TlsError::Unknown(name))?;
        Ok(Some((order, version)))
    }

    /// Writes the order in place of `from`. `None`: it changed since, so who writes does not
    /// hold it any more.
    ///
    /// # Errors
    /// The bucket's, or a part of it cannot be written: nothing is then.
    pub async fn write_order(
        &self,
        host: &str,
        order: &Order,
        from: Option<UpdateVersion>,
    ) -> Result<Option<UpdateVersion>, TlsError> {
        let name = of_host(host, "order")?;
        let text = order.text();
        // One that nobody can read would stop the orders of this name for good.
        if text.len() > MAX_TEXT || Order::parse(&text).is_none() {
            return Err(TlsError::Unknown(name));
        }
        self.put(&name, text.into_bytes(), from).await
    }

    /// The key of `attempt`, if it came that far.
    ///
    /// # Errors
    /// The bucket, or it does not open.
    pub async fn order_key(
        &self,
        host: &str,
        attempt: &str,
    ) -> Result<Option<PrivateKey>, TlsError> {
        let name = of_host(host, &format!("key/{}", word(attempt, 1)?))?;
        let found = self.open(&name).await?;
        Ok(found.map(|(plain, _)| PrivateKey(plain)))
    }

    /// Stores the key of `attempt`, sealed with `key`. `false`: it has one already.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn create_order_key(
        &self,
        key: &SecretsKey,
        host: &str,
        attempt: &str,
        of_it: &PrivateKey,
    ) -> Result<bool, TlsError> {
        let name = of_host(host, &format!("key/{}", word(attempt, 1)?))?;
        let made = self.seal(&name, key, &of_it.0, None).await?;
        Ok(made.is_some())
    }

    /// The number of the certificate that `host` is served with.
    ///
    /// # Errors
    /// The bucket, or it is not in a form that this version reads.
    pub async fn current(&self, host: &str) -> Result<Found<u64>, TlsError> {
        let name = of_host(host, "current")?;
        let Some((body, version)) = self.get(&name, MAX_TEXT).await? else {
            return Ok(None);
        };
        let seq = line(CURRENT, &body).and_then(parse_object_name);
        Ok(Some((seq.ok_or(TlsError::Unknown(name))?, version)))
    }

    /// Has `host` served with certificate `seq` in place of `from`. `None`: another node was
    /// first.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn make_current(
        &self,
        host: &str,
        seq: u64,
        from: Option<UpdateVersion>,
    ) -> Result<Option<UpdateVersion>, TlsError> {
        let body = format!("{CURRENT}\n{}\n", object_name(seq));
        let name = of_host(host, "current")?;
        self.put(&name, body.into_bytes(), from).await
    }

    /// Certificate `seq` of `host`.
    ///
    /// # Errors
    /// The bucket, it is not there, or it does not open.
    pub async fn certificate(&self, host: &str, seq: u64) -> Result<Certificate, TlsError> {
        let name = certificate_name(host, seq)?;
        let Some((plain, _)) = self.open(&name).await? else {
            return Err(TlsError::Missing(name));
        };
        let [directory, chain, key] = parts(&name, &plain)?;
        Ok(Certificate {
            directory: text(&name, directory)?,
            chain: text(&name, chain)?,
            key: PrivateKey(key),
        })
    }

    /// Stores a certificate of `host`, sealed with `key`, under a number after every one
    /// that is there or current: one that a node left behind is skipped, never replaced. And
    /// after `now_ms`, by the bucket's clock: an app that is made again after its deletion
    /// finds none of the numbers that were given before. It is served once it is current
    /// ([`Self::make_current`]).
    ///
    /// # Errors
    /// The bucket's.
    pub async fn add_certificate(
        &self,
        key: &SecretsKey,
        host: &str,
        certificate: &Certificate,
        now_ms: u64,
    ) -> Result<u64, TlsError> {
        let plain = joined([
            certificate.directory.as_bytes(),
            certificate.chain.as_bytes(),
            &certificate.key.0,
        ]);
        let folder = self.path(&of_host(host, "cert")?);
        for _ in 0..ATTEMPTS {
            let current = self.current(host).await?.map_or(0, |(seq, _)| seq);
            let there: Vec<_> = self
                .store
                .list(Some(&folder))
                .try_collect()
                .await
                .map_err(bucket)?;
            let numbers = there.iter().filter_map(|m| m.location.filename());
            let highest = numbers.filter_map(parse_object_name).max().unwrap_or(0);
            let seq = highest.max(current).max(now_ms) + 1;
            let name = certificate_name(host, seq)?;
            if self.seal(&name, key, &plain, None).await?.is_some() {
                return Ok(seq);
            }
        }
        Err(TlsError::Busy(of_host(host, "cert")?))
    }

    /// What the authority is answered that asks `host` for `token`.
    ///
    /// # Errors
    /// The bucket, or it is not in a form that this version reads.
    pub async fn challenge(&self, host: &str, token: &str) -> Result<Option<String>, TlsError> {
        let name = challenge_name(host, token)?;
        let Some((body, _)) = self.get(&name, MAX_TEXT).await? else {
            return Ok(None);
        };
        let answer = line(CHALLENGE, &body).map(str::to_owned);
        answer.ok_or(TlsError::Unknown(name)).map(Some)
    }

    /// The tokens of `host` that there is an answer to.
    ///
    /// # Errors
    /// The bucket's: a listing that is not whole is none. More than `most` are too many to go
    /// on with.
    pub async fn challenges(
        &self,
        host: &str,
        most: usize,
    ) -> Result<std::collections::HashSet<String>, TlsError> {
        let folder = of_host(host, "challenge")?;
        let mut listed = self.store.list(Some(&self.path(&folder)));
        let mut tokens = std::collections::HashSet::new();
        while let Some(meta) = listed.try_next().await.map_err(bucket)? {
            if tokens.len() >= most {
                return Err(TlsError::TooMany(folder, most));
            }
            tokens.extend(meta.location.filename().map(str::to_owned));
        }
        Ok(tokens)
    }

    /// Stores the answer to `token`. `false`: there is another.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn create_challenge(
        &self,
        host: &str,
        token: &str,
        answer: &str,
    ) -> Result<bool, TlsError> {
        let name = challenge_name(host, token)?;
        let body = format!("{CHALLENGE}\n{answer}\n").into_bytes();
        if line(CHALLENGE, &body).is_none() || body.len() > MAX_TEXT {
            return Err(TlsError::Unknown(name));
        }
        Ok(self.put(&name, body, None).await?.is_some())
    }

    /// Deletes what is left of `host`'s attempts and certificates, each by its exact name,
    /// and says how much. A DELETE may be sent twice, or reach the bucket late, so only a
    /// name goes that nobody writes or needs again (the table in
    /// [ADR 0054](../../../../docs/adr/0054-ownership-records-that-are-removed.md)):
    ///
    /// - the key of an attempt that is not under way any more: each has an id of its own;
    /// - a certificate that is neither current nor one of the last [`KEPT`]: numbers only go
    ///   up, also those of an app that is made again;
    /// - an answer to a challenge that is [`ANSWER_FOR`] old. Not at once: an authority may
    ///   ask for the same token in the next attempt, while it holds the name unproven.
    ///
    /// # Errors
    /// The bucket's, or `order` or `current` is of a later form. Nothing is deleted unless
    /// the listing came whole.
    pub async fn tidy(&self, host: &str, now_ms: u64) -> Result<usize, TlsError> {
        let listed = self.listed(&of_host(host, "")?).await?;
        // After the listing: an attempt is in `order` before its key is there, so of a key
        // that was listed and is not the one named now, the attempt has ended.
        let under_way = self.order(host).await?.and_then(|(order, _)| order.attempt);
        let current = self.current(host).await?.map(|(seq, _)| seq);
        let mut seqs: Vec<_> = listed.iter().filter_map(|(n, _)| seq_of(n)).collect();
        seqs.sort_unstable();
        let last = seqs.split_off(seqs.len().saturating_sub(KEPT));
        let goes = |(name, written): &(String, u64)| match name.split('/').collect::<Vec<_>>()[..] {
            [_, _, "key", id] => under_way.as_ref().is_none_or(|a| a.id != id),
            [_, _, "cert", _] => {
                seq_of(name).is_some_and(|seq| !last.contains(&seq) && current != Some(seq))
            }
            [_, _, "challenge", _] => written.saturating_add(millis(ANSWER_FOR)) < now_ms,
            _ => false,
        };
        let mut deleted = 0;
        for (name, _) in listed.iter().filter(|each| goes(each)) {
            match self.store.delete(&self.path(name)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => deleted += 1,
                Err(e) => return Err(bucket(e)),
            }
        }
        Ok(deleted)
    }

    /// Whether anything of a certificate is there.
    ///
    /// # Errors
    /// The bucket's.
    pub async fn any(&self) -> Result<bool, TlsError> {
        let folder = self.path("tls");
        let mut there = self.store.list(Some(&folder));
        Ok(there.try_next().await.map_err(bucket)?.is_some())
    }

    /// Every object that can be sealed, by its name: all that are not known as text, so that
    /// none is passed over.
    ///
    /// # Errors
    /// The bucket's: a listing that is not whole is none.
    pub async fn sealed(&self) -> Result<Vec<String>, TlsError> {
        let names = self.listed("tls").await?.into_iter().map(|(name, _)| name);
        let text = |name: &str| {
            let parts: Vec<_> = name.split('/').collect();
            matches!(
                parts[..],
                ["tls", _, "order" | "current"] | ["tls", _, "challenge", _]
            )
        };
        Ok(names.filter(|n| !text(n)).collect())
    }

    /// Seals every sealed object again with `new`: the same, under the same name, each in
    /// place of the version that was opened. One that changes meanwhile is read again, and
    /// so is the listing, until all it holds is under `new` or [`SealedAgain::left`]: a node
    /// whose first key is another may write while this runs.
    ///
    /// # Errors
    /// The bucket's, or a node kept writing under another key. What was sealed again stays
    /// so, and a later run goes on from there.
    pub async fn seal_again(&self, new: &SecretsKey) -> Result<SealedAgain, TlsError> {
        let mut keys = self.keys.clone();
        keys.push(new.clone());
        let mut again = 0;
        for _ in 0..ATTEMPTS {
            let mut done = SealedAgain::default();
            for name in self.sealed().await? {
                match self.seal_one_again(&keys, new, &name).await {
                    // Deleted meanwhile.
                    Ok(None) => {}
                    Ok(Some(true)) => done.again += 1,
                    Ok(Some(false)) => done.already += 1,
                    Err(e @ (TlsError::Bucket(_) | TlsError::Busy(_))) => return Err(e),
                    Err(e) => done.left.push(e),
                }
            }
            again += done.again;
            if done.again == 0 {
                return Ok(SealedAgain {
                    again,
                    already: done.already.saturating_sub(again),
                    ..done
                });
            }
        }
        Err(TlsError::Busy("tls".into()))
    }

    /// Whether it had to be; `None`: it is gone.
    async fn seal_one_again(
        &self,
        keys: &[SecretsKey],
        new: &SecretsKey,
        name: &str,
    ) -> Result<Option<bool>, TlsError> {
        let of_it = |e| TlsError::Sealed(name.to_owned(), e);
        for _ in 0..ATTEMPTS {
            let Some((sealed, version)) = self.get(name, SEALED.largest()).await? else {
                return Ok(None);
            };
            // Under `new` already, it is opened all the same: that is what is told of it.
            let plain = SEALED.open(keys, &self.place(), name, &sealed);
            let plain = plain.map_err(of_it)?;
            if SEALED.sealed_with(&sealed).map_err(of_it)? == new.id() {
                return Ok(Some(false));
            }
            if self.seal(name, new, &plain, Some(version)).await?.is_some() {
                return Ok(Some(true));
            }
        }
        Err(TlsError::Busy(name.to_owned()))
    }

    /// The names of the objects under `folder`, sorted, and when each was written.
    async fn listed(&self, folder: &str) -> Result<Vec<(String, u64)>, TlsError> {
        let listed: Vec<_> = self
            .store
            .list(Some(&self.path(folder)))
            .try_collect()
            .await
            .map_err(bucket)?;
        let app = self.path("");
        let name = |m: &object_store::ObjectMeta| {
            let name = m.location.as_ref().strip_prefix(app.as_ref())?;
            let written = u64::try_from(m.last_modified.timestamp_millis()).unwrap_or(u64::MAX);
            Some((name.trim_start_matches('/').to_owned(), written))
        };
        let mut names: Vec<_> = listed.iter().filter_map(name).collect();
        names.sort_unstable();
        Ok(names)
    }

    fn place(&self) -> Place<'_> {
        Place::new(&self.prefix, &self.tenant, &self.app)
    }

    /// Where the object `name` of the app is.
    fn path(&self, name: &str) -> StorePath {
        let slash = if self.prefix.is_empty() { "" } else { "/" };
        let (prefix, tenant, app) = (&self.prefix, &self.tenant, &self.app);
        StorePath::from(format!("{prefix}{slash}apps/{tenant}/{app}/{name}"))
    }

    async fn get(&self, name: &str, most: usize) -> Result<Found<Vec<u8>>, TlsError> {
        let found = match self.store.get(&self.path(name)).await {
            Ok(found) => found,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(bucket(e)),
        };
        let version = UpdateVersion {
            e_tag: found.meta.e_tag.clone(),
            version: found.meta.version.clone(),
        };
        let body = crate::apps::bounded_bytes(found, most).await;
        match body.map_err(bucket)? {
            Some(body) => Ok(Some((body, version))),
            None => Err(TlsError::Sealed(name.to_owned(), SecretsError::TooLarge)),
        }
    }

    /// Creates the object, or replaces `from`. `None`: another writer was first.
    async fn put(
        &self,
        name: &str,
        body: Vec<u8>,
        from: Option<UpdateVersion>,
    ) -> Result<Option<UpdateVersion>, TlsError> {
        let how = PutOptions {
            mode: from.map_or(PutMode::Create, PutMode::Update),
            ..PutOptions::default()
        };
        let sent = PutPayload::from(body.clone());
        match self.store.put_opts(&self.path(name), sent, how).await {
            Ok(done) => Ok(Some(done.into())),
            // Or it was us: the client sends again what got no answer, and is refused for
            // what it did itself. No two writers write the same here, but where it is all one.
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. }
                | object_store::Error::NotFound { .. },
            ) => {
                let there = self.get(name, SEALED.largest()).await?;
                Ok(there.filter(|(there, _)| *there == body).map(|(_, v)| v))
            }
            Err(e) => Err(bucket(e)),
        }
    }

    async fn open(&self, name: &str) -> Result<Found<Zeroizing<Vec<u8>>>, TlsError> {
        let Some((sealed, version)) = self.get(name, SEALED.largest()).await? else {
            return Ok(None);
        };
        let plain = SEALED.open(&self.keys, &self.place(), name, &sealed);
        let plain = plain.map_err(|e| TlsError::Sealed(name.to_owned(), e))?;
        Ok(Some((plain, version)))
    }

    async fn seal(
        &self,
        name: &str,
        key: &SecretsKey,
        plain: &[u8],
        from: Option<UpdateVersion>,
    ) -> Result<Option<UpdateVersion>, TlsError> {
        let sealed = SEALED.seal(key, &self.place(), name, plain);
        let sealed = sealed.map_err(|e| TlsError::Sealed(name.to_owned(), e))?;
        self.put(name, sealed, from).await
    }
}

/// What somebody else says, as part of a line: without line breaks, and cut.
pub(super) fn plain(text: &str) -> String {
    let plain = |c: char| if c.is_control() { ' ' } else { c };
    text.chars().map(plain).take(MAX_WHY).collect()
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

fn bucket(e: object_store::Error) -> TlsError {
    TlsError::Bucket(bucket_description(&e))
}

/// Refuses a hostname that no object is named by.
///
/// # Errors
/// It is one label, an address or no name.
pub fn check_host(host: &str) -> Result<(), TlsError> {
    of_host(host, "current").map(drop)
}

/// `tls/<host>/<tail>`. A public authority certifies names of two labels at least, which
/// also keeps a host apart from `tls/account`.
fn of_host(host: &str, tail: &str) -> Result<String, TlsError> {
    let label = |l: &str| {
        !l.is_empty()
            && !l.starts_with('-')
            && !l.ends_with('-')
            && l.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    let last = host.rsplit('.').next().unwrap_or_default();
    let good = host.len() <= 253
        && host.contains('.')
        && host.split('.').all(label)
        // Not an address.
        && !last.bytes().all(|b| b.is_ascii_digit());
    if !good {
        return Err(TlsError::BadName(host.to_owned()));
    }
    Ok(format!("tls/{host}/{tail}"))
}

/// The number of a certificate by the name of its object.
fn seq_of(name: &str) -> Option<u64> {
    let (folder, seq) = name.rsplit_once('/')?;
    folder.ends_with("/cert").then(|| parse_object_name(seq))?
}

fn certificate_name(host: &str, seq: u64) -> Result<String, TlsError> {
    of_host(host, &format!("cert/{}", object_name(seq)))
}

/// Whether an authority may have made `token`: no object is named by another.
pub(super) fn is_token(token: &str) -> bool {
    word(token, 16).is_ok()
}

fn challenge_name(host: &str, token: &str) -> Result<String, TlsError> {
    of_host(host, &format!("challenge/{}", word(token, 16)?))
}

/// `word`, if it has `least` to 128 characters of the URL-safe alphabet.
fn word(word: &str, least: usize) -> Result<&str, TlsError> {
    let named = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_');
    if (least..=128).contains(&word.len()) && word.bytes().all(named) {
        return Ok(word);
    }
    Err(TlsError::BadName(word.to_owned()))
}

/// The one line under the line `form`.
fn line<'a>(form: &str, body: &'a [u8]) -> Option<&'a str> {
    let text = std::str::from_utf8(body).ok()?;
    let line = text.strip_prefix(form)?.strip_prefix('\n')?;
    let line = line.strip_suffix('\n')?;
    (!line.contains('\n')).then_some(line)
}

/// The parts of what is sealed, each after its length as 4 big-endian bytes.
fn joined<const N: usize>(parts: [&[u8]; N]) -> Zeroizing<Vec<u8>> {
    // Room for all of it from the start: a buffer that grows leaves copies behind.
    let room = parts.iter().map(|p| p.len() + 4).sum();
    let mut out = Zeroizing::new(Vec::with_capacity(room));
    for part in parts {
        push_field(&mut out, part);
    }
    out
}

/// What [`joined`] put together.
fn parts<const N: usize>(name: &str, plain: &[u8]) -> Result<[Zeroizing<Vec<u8>>; N], TlsError> {
    let mut rest = plain;
    let mut next = || {
        let (len, after) = rest.split_first_chunk::<4>()?;
        let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
        let (part, after) = after.split_at_checked(len)?;
        rest = after;
        Some(Zeroizing::new(part.to_vec()))
    };
    let all: Option<Vec<_>> = (0..N).map(|_| next()).collect();
    let all = all.filter(|_| rest.is_empty());
    all.and_then(|all| all.try_into().ok())
        .ok_or_else(|| TlsError::Unknown(name.to_owned()))
}

fn text(name: &str, part: Zeroizing<Vec<u8>>) -> Result<String, TlsError> {
    let text = std::str::from_utf8(&part).map(str::to_owned);
    text.map_err(|_| TlsError::Unknown(name.to_owned()))
}

#[cfg(test)]
mod tests;

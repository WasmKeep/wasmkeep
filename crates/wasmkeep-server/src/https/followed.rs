//! The certificate of one hostname as the bucket has it ([`super::bucket`]), taken into
//! memory when another is current and good.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use super::Loaded;
use super::bucket::{Certificate, CertificateStore, TlsError};

/// The longest that one look at the bucket takes.
const LOOK_WITHIN: Duration = Duration::from_secs(30);

/// A hostname whose certificate is in the bucket.
#[derive(Debug)]
pub(super) struct Followed {
    pub(super) store: CertificateStore,
    pub(super) host: String,
    served: RwLock<Option<Arc<Loaded>>>,
    looked: Mutex<Looked>,
    /// Attempts to order it that failed in a row, once this node looked.
    failures: Mutex<Option<u32>>,
}

#[derive(Debug, Default)]
struct Looked {
    /// The number of the one that is served.
    seq: Option<u64>,
    /// How many looks began.
    looks: u64,
    /// Which of them last found that one current.
    found_by: u64,
    why: Option<Kept>,
}

/// Why no other was taken.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Kept {
    /// What the bucket has could not be read.
    Unread(String),
    /// What it has is not good.
    Refused(String),
}

impl From<TlsError> for Kept {
    fn from(e: TlsError) -> Self {
        match e {
            TlsError::Bucket(_) => Self::Unread(e.to_string()),
            _ => Self::Refused(e.to_string()),
        }
    }
}

impl Followed {
    /// # Errors
    /// No object is named by `host`.
    pub(super) fn new(store: CertificateStore, host: String) -> Result<Self, String> {
        super::bucket::check_host(&host).map_err(|e| e.to_string())?;
        Ok(Self {
            store,
            host,
            served: RwLock::default(),
            looked: Mutex::default(),
            failures: Mutex::default(),
        })
    }

    pub(super) fn failures(&self) -> Option<u32> {
        *self.failures.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn orders_failed(&self, failures: u32) {
        *self.failures.lock().unwrap_or_else(|p| p.into_inner()) = Some(failures);
    }

    /// The one that is served, if there is one yet.
    pub(super) fn now(&self) -> Option<Arc<Loaded>> {
        self.served
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The current one is not good, and the one before is served on.
    pub(super) fn refused(&self) -> bool {
        let looked = self.looked.lock().unwrap_or_else(|p| p.into_inner());
        matches!(looked.why, Some(Kept::Refused(_)))
    }

    /// Takes the current certificate if it is another and good, and keeps what is served
    /// otherwise. One that was refused is judged again: its dates can be right by now.
    ///
    /// Two looks can run at once: the one of each minute, and one for a certificate that this
    /// node just ordered. What the one that began first found says nothing against what the
    /// other found, unless it is a later certificate.
    pub(super) async fn look(&self) {
        let (seq, this) = {
            let mut looked = self.looked.lock().unwrap_or_else(|p| p.into_inner());
            looked.looks += 1;
            (looked.seq, looked.looks)
        };
        let other = tokio::time::timeout(LOOK_WITHIN, self.other_than(seq)).await;
        let other = other.unwrap_or_else(|_| {
            let why = format!("the bucket did not answer within {LOOK_WITHIN:?}");
            Err(Kept::Unread(why))
        });
        let mut looked = self.looked.lock().unwrap_or_else(|p| p.into_inner());
        let later = matches!(&other, Ok(Some((seq, _))) if looked.seq < Some(*seq));
        if this < looked.found_by && !later {
            return;
        }
        if other.is_ok() {
            looked.found_by = looked.found_by.max(this);
        }
        looked.why = match other {
            Ok(None) => None,
            Ok(Some((seq, new))) => {
                new.tell(&format!("{} in the bucket", self.host), "a new certificate");
                looked.seq = Some(seq);
                *self.served.write().unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(new));
                None
            }
            Err(why) => {
                // Once for each reason.
                if looked.why.as_ref() != Some(&why) {
                    let (Kept::Unread(said) | Kept::Refused(said)) = &why;
                    tracing::warn!(
                        host = %self.host,
                        serving = looked.seq.is_some(),
                        "the certificate in the bucket is not taken, what is served stays: {said}"
                    );
                }
                Some(why)
            }
        };
    }

    /// The current certificate and its number, unless it is `seq`.
    async fn other_than(&self, seq: Option<u64>) -> Result<Option<(u64, Loaded)>, Kept> {
        let Some((current, _)) = self.store.current(&self.host).await? else {
            return match seq {
                None => Ok(None),
                Some(_) => Err(Kept::Unread("the bucket names none any more".into())),
            };
        };
        if seq == Some(current) {
            return Ok(None);
        }
        let certificate = self.store.certificate(&self.host, current).await?;
        let now = self.store.now_ms().await?;
        let good = good(&certificate, &self.host, now).map_err(Kept::Refused)?;
        Ok(Some((current, good)))
    }
}

/// `certificate`, if `host` can be served with it at `now_ms`: it is [`whole`], and valid.
/// The error holds nothing of the key.
pub(super) fn good(certificate: &Certificate, host: &str, now_ms: u64) -> Result<Loaded, String> {
    let loaded = whole(certificate, host)?;
    let now = i64::try_from(now_ms / 1000).unwrap_or(i64::MAX);
    loaded
        .valid_at(now)
        .map_err(|why| format!("{why} by the bucket's clock"))?;
    Ok(loaded)
}

/// `certificate`, if its chain parses, its key is its key, and `host` is on it.
pub(super) fn whole(certificate: &Certificate, host: &str) -> Result<Loaded, String> {
    let key = certificate.key.der().into();
    let chain = certificate.chain.as_bytes();
    let loaded = super::parse(&"the certificate", &"the key with it", chain, &key)?;
    for (n, each) in loaded.key.cert.iter().enumerate() {
        webpki::EndEntityCert::try_from(each)
            .map_err(|_| format!("certificate {} of the chain does not decode", n + 1))?;
    }
    if !loaded.covers(host) {
        return Err(format!("it is not for {host}"));
    }
    Ok(loaded)
}

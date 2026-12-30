//! What an operator changes by hand of how a hostname's certificate is ordered
//! (`wasmkeep certificate retry`). Each write is on the version that was read, as a node's
//! is, and nothing is deleted.

use super::bucket::{Account, CertificateStore, Order, TlsError};
use super::ordering::{full_until, new_key, taken_at};
use crate::secrets::SecretsKey;

/// What came of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Retried {
    /// No node ever ordered for this hostname.
    Unknown,
    /// This node orders right now, and has until then (milliseconds since 1970).
    Held(String, u64),
    /// Something else wrote meanwhile, and nothing was changed after that.
    Changed,
    /// A new account was asked for, and all that is there opens with the keys given.
    Opens,
    /// The next node that looks may order.
    Cleared(Cleared),
}

/// How the order stood.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cleared {
    /// Until when it would have waited, if it did.
    pub waited_until_ms: Option<u64>,
    /// Until when nothing is ordered all the same, for so many were in the last days.
    pub full_until_ms: Option<u64>,
    /// Attempts that failed in a row.
    pub failures: u32,
    /// Why the last did.
    pub why: Option<String>,
    /// There was an account that did not open, and there is a new one.
    pub new_account: bool,
    /// The number of the certificate that another is ordered in place of.
    pub given_up: Option<u64>,
}

/// What is replaced, beyond clearing the wait.
#[derive(Debug, Clone, Copy, Default)]
pub struct Replace<'a> {
    /// The account, if no key of the store opens it, by a new one that is sealed with this;
    /// and the current certificate, if none opens it.
    pub account: Option<&'a SecretsKey>,
    /// The current certificate, good or not: the nodes ask another authority than the one
    /// that issued it, or its key is no secret any more.
    pub certificate: bool,
}

/// Lets `host` be ordered for at once, and replaces what `replace` says.
///
/// # Errors
/// The bucket's.
pub async fn retry(
    store: &CertificateStore,
    host: &str,
    replace: Replace<'_>,
) -> Result<Retried, TlsError> {
    let (mut order, version) = match store.order(host).await? {
        Some((order, version)) => (order, Some(version)),
        None if replace.account.is_none() => return Ok(Retried::Unknown),
        None => (Order::default(), None),
    };
    let now = store.read_clock().await?;
    if let Some(claim) = order.claim.as_ref().filter(|c| now < taken_at(c)) {
        return Ok(Retried::Held(claim.node.clone(), taken_at(claim)));
    }
    let before = order.clone();
    let mut done = Cleared {
        waited_until_ms: Some(order.not_before_ms).filter(|until| now < *until),
        full_until_ms: full_until(&order, now),
        failures: order.failures,
        why: order.why.clone(),
        ..Cleared::default()
    };
    // Not "now": a node's own idea of the time may be a little behind.
    order.not_before_ms = 0;
    if replace.certificate {
        done.given_up = store.current(host).await?.map(|(seq, _)| seq);
        order.given_up = done.given_up.or(order.given_up);
    }
    if let Some(key) = replace.account {
        let unopened = store.unopened_account().await?;
        done.given_up = unopened_certificate(store, host).await?.or(done.given_up);
        if unopened.is_none() && done.given_up.is_none() {
            return Ok(Retried::Opens);
        }
        if let Some(version) = unopened {
            let known = order.attempt.as_ref().map(|a| &a.directory);
            let known = known.or(order.asked.last().map(|a| &a.directory));
            let account = Account {
                // A node that asks another authority makes one for that.
                directory: known.map_or_else(|| "unknown".to_owned(), Clone::clone),
                key: new_key().map_err(|()| {
                    TlsError::Sealed("tls/account".into(), crate::secrets::SecretsError::Random)
                })?,
            };
            let written = store.write_account(key, &account, Some(version)).await?;
            if written.is_none() {
                return Ok(Retried::Changed);
            }
            done.new_account = true;
            // It is the old account's.
            order.attempt = None;
        }
        order.given_up = done.given_up.or(order.given_up);
    }
    if order != before && store.write_order(host, &order, version).await?.is_none() {
        return Ok(Retried::Changed);
    }
    Ok(Retried::Cleared(done))
}

/// The number of the current certificate of `host`, if no key opens it.
async fn unopened_certificate(
    store: &CertificateStore,
    host: &str,
) -> Result<Option<u64>, TlsError> {
    let Some((seq, _)) = store.current(host).await? else {
        return Ok(None);
    };
    match store.certificate(host, seq).await {
        Ok(_) | Err(TlsError::Missing(_)) => Ok(None),
        Err(TlsError::Sealed(..)) => Ok(Some(seq)),
        Err(e) => Err(e),
    }
}

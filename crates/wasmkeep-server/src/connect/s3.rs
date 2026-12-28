//! A narrow client of the S3 API, for a bucket of the app's own: `head`, `get`, `put`,
//! `delete`, `list`, and links signed for a browser. The pool checks the bucket before any use.
//!
//! Written here rather than taken from `object_store`, the node's client of its own bucket,
//! so that:
//!
//! - every key can be named ([`key`]): one object `a//b` in somebody's bucket is an ordinary
//!   one, and not the end of a listing;
//! - no key leaves the binding's prefix: `.` and `..` as a segment are refused, and the path
//!   is sent as it was signed ([`sign`]), by nothing that could shorten it;
//! - the credentials are those of the binding's URL and no others ([`target`]): there is no
//!   environment, profile or machine to ask;
//! - each request goes out once, on a socket that the connection policy opened and checked
//!   ([`client`]). It is never sent again by itself, no redirect is followed, and what is
//!   said of its outcome is what is known: whether a byte of it has left;
//! - an answer is read under a cap whatever length it claims, and its XML ([`answer`]) by a
//!   reader that knows two documents.
//!
//! It answers in the connectors' words ([`super::Failure`]), with one difference: a request
//! that changes nothing is safe to send again, so where its outcome is not known it is
//! `unavailable`. That is said of a write only while no byte of it has left.

mod answer;
mod client;
mod guard;
mod host;
mod key;
mod sign;
mod target;
pub(crate) use answer::{civil, rfc3339};

#[cfg(test)]
mod tests;

/// One object through an event, and one request's body.
const MAX_BODY: usize = 16 * 1024 * 1024;
/// A page of a listing: a thousand keys of 1,024 bytes, each written as `%XX`, and the rest
/// of each entry.
const MAX_LIST: usize = 8 * 1024 * 1024;
/// What is read of an error's document.
const MAX_ERROR: usize = 64 * 1024;
/// A listing's page.
const MAX_KEYS: u32 = 1_000;

/// What the bucket keeps of an object.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Info {
    /// The whole object's, also in the answer to a range.
    size: u64,
    content_type: Option<String>,
    /// As it was sent, quotes and all: it goes back in `if_match`.
    etag: Option<String>,
    modified_ms: Option<u64>,
}

/// Why a call has no answer.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Error {
    /// The app or node cannot hold another body.
    Busy,
    /// As every connector says it.
    Connect(super::Failure),
    /// The condition of a `put` does not hold.
    Conflict,
    /// Only the status and code may reach the guest.
    Bucket {
        status: u16,
        code: String,
        text: String,
    },
}

impl Error {
    fn refused(why: &str) -> Self {
        Self::Connect(super::Failure::NotAllowed(why.to_owned()))
    }

    fn unavailable(why: &str) -> Self {
        Self::Connect(super::Failure::Unavailable(why.to_owned()))
    }
}

use super::{ConnectPolicy, Failure};
pub(crate) use client::Connection;
pub(crate) use guard::ClusterBucket;
pub use guard::check_bucket;
pub(super) use guard::checked;
pub(crate) use host::call;
use std::sync::Arc;
pub(crate) use target::Target;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use wasmkeep_wit::wasmkeep::connect::s3 as wit;

#[derive(Clone, Copy)]
pub(super) struct Log<'a> {
    pub(super) server: &'a super::server_error::ServerTextLog,
    pub(super) app: &'a str,
    pub(super) binding: &'a str,
}

fn clock(deadline: Instant, log: Option<Log<'_>>) -> client::Call<'_> {
    client::Call {
        deadline,
        log,
        now: std::time::UNIX_EPOCH
            .elapsed()
            .unwrap_or_default()
            .as_secs(),
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error {
            Error::Busy => Self::Unavailable("node busy".into()),
            Error::Connect(e) => e,
            Error::Conflict => Self::Conflict,
            // The provider can reflect anything in its message. Discard it.
            Error::Bucket { status, code, .. } => Self::Bucket(status, code),
        }
    }
}

impl From<Info> for wit::Info {
    fn from(i: Info) -> Self {
        Self {
            size: i.size,
            content_type: i.content_type,
            etag: i.etag,
            modified_ms: i.modified_ms,
        }
    }
}

pub(crate) enum Call {
    Head(String),
    Get(String, wit::GetOptions),
    Put(String, bytes::Bytes, wit::PutOptions),
    Delete(String),
    List(String, wit::ListOptions),
    Download(String, wit::DownloadOptions),
    Upload(String, wit::UploadOptions),
}

pub(crate) enum Answer {
    Head(Option<wit::Info>),
    Get(Option<wit::Object>),
    Put(Option<String>),
    Delete,
    List(wit::Page),
    Link(String),
}

// A signed URL grants access. Keep it and the object out of diagnostics.
impl std::fmt::Debug for Answer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3 answer")
    }
}

fn outside_binding() -> Failure {
    Failure::NotAllowed("the bucket is outside the binding's allow-connection".into())
}

struct Reservation {
    app: OwnedSemaphorePermit,
    node: OwnedSemaphorePermit,
}

fn take(pool: &Arc<Semaphore>, bytes: usize) -> Result<OwnedSemaphorePermit, Error> {
    Arc::clone(pool)
        .try_acquire_many_owned(u32::try_from(bytes).map_err(|_| Error::Busy)?)
        .map_err(|_| Error::Busy)
}

fn reserve(policy: &ConnectPolicy, bytes: usize) -> Result<Reservation, Error> {
    Ok(Reservation {
        app: take(&policy.app_bodies, bytes)?,
        node: take(&policy.bodies, bytes)?,
    })
}

impl Reservation {
    // Never wait for more bytes while holding a partial answer.
    fn grow(&mut self, bytes: usize) -> Result<(), Error> {
        let held = self.node.num_permits();
        if bytes > held {
            let app = take(self.app.semaphore(), bytes - held)?;
            let node = take(self.node.semaphore(), bytes - held)?;
            self.app.merge(app);
            self.node.merge(node);
        }
        Ok(())
    }
}

impl Call {
    pub(super) fn writes(&self) -> bool {
        matches!(self, Self::Put(..) | Self::Delete(_))
    }

    // Bound all guest-controlled text separately. A full body still fits.
    pub(super) fn check(&self) -> Result<(), Failure> {
        let len = |s: &Option<String>| s.as_ref().map_or(0, String::len);
        let bytes = match self {
            Self::Put(key, body, o) => {
                if body.len() > MAX_BODY {
                    return Err(Failure::TooLarge);
                }
                key.len() + len(&o.content_type) + len(&o.if_match)
            }
            Self::Head(k) | Self::Delete(k) | Self::Get(k, _) => k.len(),
            Self::List(k, o) => k.len() + len(&o.after),
            Self::Download(k, o) => k.len() + len(&o.content_type) + len(&o.content_disposition),
            Self::Upload(k, o) => k.len() + o.content_type.len(),
        };
        if bytes > 16 * 1024 {
            return Err(Failure::TooLarge);
        }
        Ok(())
    }

    pub(super) fn admit(&self, binding: &crate::apps::Connection) -> Result<(), Failure> {
        let refuse = |s: &str| Failure::NotAllowed(s.to_owned());
        match self {
            Self::Put(_, body, o) => {
                if o.if_absent && o.if_match.is_some() {
                    return Err(refuse("choose if-absent or if-match"));
                }
                if (o.if_absent || o.if_match.is_some()) && !binding.conditional_writes {
                    return Err(refuse(
                        "verify both conditions and set conditional-writes on the binding",
                    ));
                }
                if o.if_match
                    .as_deref()
                    .is_some_and(|s| s.trim().is_empty() || s.trim() == "*")
                {
                    return Err(refuse("if-match needs an ETag"));
                }
                if body.len() as u64 > binding.max_bytes {
                    return Err(Failure::TooLarge);
                }
            }
            Self::Get(_, o) if o.range.is_some_and(|r| r.length > MAX_BODY as u64) => {
                return Err(Failure::TooLarge);
            }
            Self::Upload(..) if !binding.signed_size => {
                return Err(refuse(
                    "verify upload lengths and set signed-size on the binding",
                ));
            }
            Self::List(_, o) if o.limit.is_some_and(|n| !(1..=MAX_KEYS).contains(&n)) => {
                return Err(refuse("a page has 1 to 1,000 keys"));
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) async fn link(
        &self,
        target: &Target,
        policy: &ConnectPolicy,
        end: Instant,
    ) -> Result<Option<Answer>, Failure> {
        let (key, link, seconds) = match self {
            Self::Download(k, o) => (
                k,
                sign::Link::Download {
                    content_type: o.content_type.as_deref(),
                    content_disposition: o.content_disposition.as_deref(),
                },
                o.seconds.unwrap_or(300),
            ),
            Self::Upload(k, o) => (
                k,
                sign::Link::Upload {
                    size: o.size,
                    content_type: &o.content_type,
                },
                o.seconds.unwrap_or(900),
            ),
            _ => return Ok(None),
        };
        let admission = policy
            .admission(&target.host, target.port, target.plain, end)
            .await;
        if admission == super::policy::Admission::OutsideBinding {
            return Err(outside_binding());
        }
        if admission != super::policy::Admission::Admitted
            || policy.is_revoked()
            || Instant::now() >= end
        {
            return Err(Failure::Unavailable(super::CONNECT_FAILED.into()));
        }
        let url = sign::presigned(
            target,
            &sign::Moment::at(clock(end, None).now),
            key,
            &link,
            seconds,
        )
        .map_err(|why| Failure::NotAllowed(why.into()))?;
        Ok(Some(Answer::Link(url)))
    }

    pub(super) async fn run(
        self,
        c: &mut Connection,
        end: Instant,
        (rows, bytes): (u64, u64),
        policy: &ConnectPolicy,
        log: Log<'_>,
    ) -> Result<Answer, Error> {
        let call = clock(end, Some(log));
        Ok(match self {
            Self::Head(key) => Answer::Head(c.head(&key, call).await?.map(Into::into)),
            Self::Get(key, o) => {
                let range = o.range.map(|r| (r.offset, r.length));
                let mut held = reserve(policy, 0)?;
                let object = c.get_bounded(&key, range, call, bytes, &mut held).await?;
                Answer::Get(object.map(|(info, body)| wit::Object {
                    info: info.into(),
                    body: body.into(),
                }))
            }
            Self::Put(key, body, o) => {
                let _held = reserve(policy, body.len())?;
                let condition = match o.if_match.as_deref() {
                    Some(etag) => client::Condition::Etag(etag),
                    None if o.if_absent => client::Condition::Absent,
                    None => client::Condition::Any,
                };
                Answer::Put(
                    c.put(
                        &key,
                        body,
                        o.content_type
                            .as_deref()
                            .unwrap_or("application/octet-stream"),
                        condition,
                        call,
                    )
                    .await?,
                )
            }
            Self::Delete(key) => {
                c.delete(&key, call).await?;
                Answer::Delete
            }
            Self::List(prefix, o) => {
                let mut held = reserve(policy, 0)?;
                let limit = o
                    .limit
                    .unwrap_or(MAX_KEYS)
                    .min(u32::try_from(rows).unwrap_or(MAX_KEYS));
                let page = c
                    .list(&prefix, o.after.as_deref(), limit, call, &mut held)
                    .await?;
                Answer::List(wit::Page {
                    next: page.next,
                    entries: page
                        .entries
                        .into_iter()
                        .map(|e| wit::Entry {
                            key: e.key,
                            size: e.size,
                            etag: e.etag,
                            modified_ms: e.modified_ms,
                        })
                        .collect(),
                })
            }
            Self::Upload(..) | Self::Download(..) => {
                return Err(Error::refused("expected an object request"));
            }
        })
    }
}

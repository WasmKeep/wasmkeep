//! Orders and renews the certificate of a hostname at an ACME authority (RFC 8555, by
//! HTTP-01), with all that it needs to go on in the bucket ([`super::bucket`]).
//!
//! | Step | Written first |
//! |---|---|
//! | 1. Claim the order | `order`: the claim, and an attempt |
//! | 2. The app's account | `account`, before the authority hears of it |
//! | 3. A new order | its address into `order` |
//! | 4. The answer to the challenge | `challenge/<token>` |
//! | 5. Have the name checked | nothing |
//! | 6. Ask for the certificate | `key/<attempt>`, then into `order` that it is asked for |
//! | 7. Judge what came | nothing |
//! | 8. Keep it | `cert/<seq>` |
//! | 9. Have it served | `current`, then `order` without the claim |
//! | 10. Tidy | nothing: it deletes |
//!
//! **One node at a time.** The claim is a conditional write, and may be taken after
//! [`TAKEN_AFTER`]; by the node that made it, started anew, once and after a minute. Its
//! holder gives itself [`Limits::all`], less than the first, from before it read the clock
//! for the claim. A machine that stood still does not notice, so nothing rests
//! on that alone: each write to `order` and `current` is on the version that the holder saw
//! last, and is refused once another has the claim. It stops there, and writes nothing more.
//! What it may still send to the authority in between does no harm twice, which is said
//! where it is sent.
//!
//! **Not too often**, whatever fails, for `order` is never deleted: [`AFTER_FAILURES`]
//! between attempts, [`AFTER_SUCCESS`] after a certificate, and at most [`MOST`] asked for
//! in [`WITHIN`]. "Now" is the bucket's clock.
//!
//! **Of one authority.** Nodes may be told of two, while a setting changes. A certificate
//! that is good stays until it is due, whoever issued it, so they do not take turns; but
//! one that is for trials gives way at once to a real one, and never the other way.
//!
//! Who looks, and how often, is [`super::keeper`].

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use instant_acme::{
    Account as Registered, AuthorizationStatus, BodyWrapper, BytesResponse, CertificateIdentifier,
    ChallengeType, Error, HttpClient, Identifier, Key, NewOrder, Order as AtAuthority, OrderStatus,
};
use object_store::UpdateVersion;
use rustls::pki_types::PrivatePkcs8KeyDer;
use tokio::time::Instant;
use zeroize::Zeroizing;

use super::Loaded;
use super::authority::{check_directory, check_named, is_for_trials};
use super::bucket::{
    Account, Asked, Attempt, Certificate, CertificateStore, Claim, Order, PrivateKey, Renewal,
    TlsError, check_host, plain,
};
use crate::cluster_tls::pinning::der_element;
use crate::secrets::{SecretsError, SecretsKey, hex};

/// A time that does not come.
const NEVER: u64 = u64::MAX;
const SECOND: u64 = 1_000;
const MINUTE: u64 = 60 * SECOND;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;

/// How old a claim is that another node may take.
const TAKEN_AFTER: u64 = 15 * MINUTE;
/// How long after a failure the next attempt is, by how many there were in a row; the last
/// goes on. An authority allows five failed checks of a name in an hour: here it is three.
const AFTER_FAILURES: [u64; 4] = [MINUTE, 10 * MINUTE, 100 * MINUTE, DAY];
/// How long after a certificate the next attempt is, whatever became of that one.
const AFTER_SUCCESS: u64 = 12 * HOUR;
/// The most certificates that are asked for of one authority within [`WITHIN`]: a public one
/// refuses the sixth.
const MOST: usize = 3;
/// A week, and an hour for what the clocks of the bucket and the authority differ by.
const WITHIN: u64 = 7 * DAY + HOUR;
/// How often an authority is asked at most when it would have a certificate renewed.
const ASK_RENEWAL_EVERY: u64 = 12 * HOUR;
/// The longest that it may put that off.
const ASK_RENEWAL_WITHIN: u64 = 3 * DAY;
/// The longest that a hostname is not looked at.
const LOOK_EVERY: Duration = Duration::from_secs(3_600);
/// How far ahead of the bucket's clock a certificate may begin: the authority has a clock
/// of its own, and the certificate is asked for once only.
const BEGINS_WITHIN: u64 = 5 * MINUTE;
/// How often a request without an answer is sent again within an attempt.
const TRIES: usize = 3;
/// The longest pause between two looks at an order under way.
const PAUSE: Duration = Duration::from_secs(15);
/// The largest answer of an authority.
pub(super) const MAX_ANSWER: usize = 1024 * 1024;
/// The longest that an authority may have a client wait: the ACME client adds what it says
/// to the time without a look at it.
const MAX_WAIT: Duration = Duration::from_secs(30 * 86_400);
/// The longest address of an order that is kept.
const MAX_ADDRESS: usize = 1024;

/// Whom certificates are ordered from, and as what.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authority {
    /// The address of its directory.
    pub directory: String,
    /// Whom it may write to (`mailto:ops@example.com`).
    pub contact: Option<String>,
    /// Its terms of service are agreed to. Nothing is asked of it before.
    pub terms_agreed: bool,
}

/// `GET` of an address, from here: the status and the start of the text.
pub type Ask =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<(u16, String), String>> + Send + Sync>;

/// How long a holder takes at most.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// For the whole of an attempt.
    all: Duration,
    /// For one request to the authority, and for what an attempt writes at its end.
    each: Duration,
}

const LIMITS: Limits = Limits {
    all: Duration::from_secs(10 * 60),
    each: Duration::from_secs(30),
};

/// What came of a look at a hostname.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The authority's terms are not agreed to.
    NotAgreed,
    /// Its certificate is good, and not due.
    NotDue,
    /// One is due, and it is too early to ask for it.
    TooEarly,
    /// Another node orders it.
    Held,
    /// Another node took the order over from this one.
    Lost,
    /// The bucket did not say, or what it has is not for this version, or not for the key
    /// that this node has. Nothing was ordered, or its end is not known.
    Unknown(String),
    /// The attempt failed.
    Failed(String),
    /// A new certificate is current, of this number.
    Ordered(u64),
}

/// What a look found, and when the next one is of use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Look {
    /// What came of it.
    pub outcome: Outcome,
    /// How long until the next.
    pub again: Duration,
}

impl Look {
    fn new(outcome: Outcome, again_ms: u64) -> Self {
        let again = Duration::from_millis(again_ms).clamp(Duration::from_secs(1), LOOK_EVERY);
        Self { outcome, again }
    }
}

/// Why an attempt ends without a certificate.
#[derive(Debug)]
enum Stop {
    /// Another node has the claim. It is told nothing, and nothing is written.
    Lost,
    /// The bucket did not answer. Who takes the claim over goes on.
    Unknown(TlsError),
    /// It cannot come to a good end: the next one begins anew.
    Over(String),
    /// It may yet, and the next one goes on with the same order.
    Stalled(String),
}

/// No key could be drawn.
impl From<()> for Stop {
    fn from((): ()) -> Self {
        Self::Stalled("no key could be drawn".into())
    }
}

impl From<TlsError> for Stop {
    fn from(e: TlsError) -> Self {
        match e {
            TlsError::Bucket(_) => Self::Unknown(e),
            _ => Self::Over(unopened(&e)),
        }
    }
}

impl Stop {
    fn of(what: &str, e: &Error) -> Self {
        let why = format!("the authority, asked {what}: {e}");
        if is_refusal(e) {
            Self::Over(why)
        } else {
            Self::Stalled(why)
        }
    }
}

/// Whether the authority answered, and would answer the same again.
fn is_refusal(e: &Error) -> bool {
    let Error::Api(problem) = e else {
        return false;
    };
    // Without a type it is of what stands before the authority.
    let Some(kind) = problem.r#type.as_deref().filter(|k| *k != "about:blank") else {
        return false;
    };
    let kind = kind.rsplit(':').next().unwrap_or_default();
    !matches!(kind, "rateLimited" | "serverInternal" | "badNonce")
        && problem.status.is_none_or(|s| s < 500)
}

/// The certificate that is current.
struct Current {
    seq: u64,
    version: UpdateVersion,
    /// What is there, if it is whole and for the hostname; and its authority's directory.
    good: Option<(Loaded, String)>,
}

/// A hostname that is due for a certificate, as the bucket had it.
struct Due {
    order: Order,
    version: Option<UpdateVersion>,
    current: Option<Current>,
}

/// An order whose claim this node has.
struct Holding {
    order: Order,
    /// The version that was written last. `None`: it is not known what became of a write.
    version: Option<UpdateVersion>,
    /// What this node was told when it asked for the answer itself.
    seen: Option<String>,
}

/// Orders the certificate of one hostname.
pub struct Orders {
    store: CertificateStore,
    host: String,
    /// The id of this node.
    node: String,
    /// What is stored is sealed with it.
    key: SecretsKey,
    authority: Authority,
    client: Arc<dyn HttpClient>,
    ask: Ask,
    limits: Limits,
    /// What was logged of a hostname that is left alone.
    told: Mutex<Option<String>>,
    /// What was logged of one that waits.
    noted: Mutex<Option<String>>,
    /// See [`Self::failures`].
    failures: AtomicU32,
}

impl std::fmt::Debug for Orders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Orders")
            .field("host", &self.host)
            .field("node", &self.node)
            .field("authority", &self.authority)
            .finish_non_exhaustive()
    }
}

impl Orders {
    /// For `host`, whose app has its certificates in `store`. `node`: this node's id. `key`:
    /// what the app's nodes seal with. `client`: the way to the authority; it bounds the
    /// size of an answer, and this the time. `ask`: how the node asks itself for the answer
    /// to a challenge ([`asking`]).
    ///
    /// # Errors
    /// No public certificate can be for `host`, or the directory is not an `https` address.
    pub fn new(
        store: CertificateStore,
        host: &str,
        node: &str,
        key: SecretsKey,
        authority: Authority,
        client: Arc<dyn HttpClient>,
        ask: Ask,
    ) -> Result<Self, String> {
        check_host(host).map_err(|e| e.to_string())?;
        check_directory(&authority.directory)?;
        if !is_word(node) {
            return Err(format!("{node:?} is not a node's id"));
        }
        Ok(Self {
            store,
            host: host.to_owned(),
            node: node.to_owned(),
            key,
            authority,
            client,
            ask,
            limits: LIMITS,
            told: Mutex::default(),
            noted: Mutex::default(),
            failures: AtomicU32::new(0),
        })
    }

    /// As a machine that stands still, and notices nothing of it.
    #[cfg(test)]
    pub(super) fn without_an_end(mut self) -> Self {
        let never = Duration::from_secs(1 << 30);
        self.limits = Limits {
            all: never,
            each: never,
        };
        self
    }

    /// Attempts that failed in a row, by the last look; at least one while nothing can be
    /// ordered.
    pub(super) fn failures(&self) -> u32 {
        self.failures.load(Relaxed)
    }

    /// Looks whether a certificate is due, and orders one if it is, nobody else does, and it
    /// is not too early. Not to be called again before it returned.
    pub async fn look(&self) -> Look {
        // What a fault leaves half done is in the bucket, as after a crash.
        let look = AssertUnwindSafe(self.look_once()).catch_unwind().await;
        look.unwrap_or_else(|panic| Look::new(Outcome::Unknown(fault(&*panic)), HOUR))
    }

    async fn look_once(&self) -> Look {
        if !self.authority.terms_agreed {
            return Look::new(Outcome::NotAgreed, HOUR);
        }
        let look = match tokio::time::timeout(self.limits.all, self.due()).await {
            Ok(Ok(Ok(due))) => self.order(due).await.map_err(|e| unopened(&e)),
            Ok(Ok(Err(look))) => Ok(look),
            Ok(Err(e)) => Err(unopened(&e)),
            Err(_) => Err("the bucket did not answer in time".to_owned()),
        };
        let mut told = self.told.lock().unwrap_or_else(|p| p.into_inner());
        match look {
            Ok(look) => {
                *told = None;
                look
            }
            Err(why) => {
                // Once for each reason.
                if told.as_ref() != Some(&why) {
                    tracing::warn!(
                        host = %self.host,
                        "nothing is ordered for this hostname while this lasts: {why}"
                    );
                    *told = Some(why.clone());
                }
                self.failures.fetch_max(1, Relaxed);
                Look::new(Outcome::Unknown(why), 5 * MINUTE)
            }
        }
    }

    /// What there is to go on with, if a certificate is due now; else what there is to say.
    async fn due(&self) -> Result<Result<Due, Look>, TlsError> {
        let (mut order, mut version) = match self.store.order(&self.host).await? {
            Some((order, version)) => (order, Some(version)),
            None => (Order::default(), None),
        };
        self.failures.store(order.failures, Relaxed);
        let now = self.store.now_ms().await?;
        let current = match self.current(&order).await {
            // Also for who looks from outside, without a key.
            Err(e @ TlsError::Sealed(..)) => {
                let why = plain(&format!("{e}. {LOST_KEY}"));
                let known = order.why.as_ref() == Some(&why);
                if !known && self.waits_for_another(&order, now).is_none() {
                    order.why = Some(why);
                    self.store.write_order(&self.host, &order, version).await?;
                }
                return Err(e);
            }
            current => current?,
        };
        if let Some(look) = self.waits_for_another(&order, now) {
            return Ok(Err(look));
        }
        let mut due_at = self.due_at(&order, current.as_ref(), now);
        if let Some(theirs) = self.elsewhere(current.as_ref())
            && due_at == NEVER
        {
            let ours = &self.authority.directory;
            self.note(format!(
                "nothing is ordered: its certificate is of {theirs}, and {ours}, which this \
                 node is set to, is for trials. Set this node to the real authority too"
            ));
            // What `order` says may be of a node that renews it.
            return Ok(Err(Look::new(Outcome::NotDue, HOUR)));
        }
        if let Some(of) = current.as_ref().filter(|_| now < due_at) {
            let changed = || Ok(Err(Look::new(Outcome::Held, MINUTE)));
            let before = order.clone();
            let ends = of
                .good
                .as_ref()
                .map_or(0, |(loaded, _)| ms(loaded.not_after));
            if order.claim.is_some() || order.attempt.is_some() {
                // Its holder did not come to its last write, or did not hear that `current`
                // was written. What it ordered is served.
                succeeded(&mut order, now);
            }
            // Whatever was wrong, nothing is now.
            (order.failures, order.why, order.given_up) = (0, None, None);
            order.serves = Some((of.seq, ends));
            self.failures.store(0, Relaxed);
            if order != before {
                version = self.store.write_order(&self.host, &order, version).await?;
                if version.is_none() {
                    return changed();
                }
            }
            let known = order.renewal.take().filter(|r| r.seq == of.seq);
            // The authority that issued it is the one to say.
            let ask = self.elsewhere(Some(of)).is_none()
                && known.as_ref().is_none_or(|r| r.again_ms <= now);
            order.renewal = known;
            if ask {
                // Before it is asked, so that of all nodes one does.
                order.renewal = Some(Renewal {
                    seq: of.seq,
                    again_ms: now + ASK_RENEWAL_EVERY,
                    at_ms: order.renewal.and_then(|r| r.at_ms),
                });
                version = self.store.write_order(&self.host, &order, version).await?;
                if version.is_none() {
                    return changed();
                }
                let before = order.renewal.clone();
                self.ask_renewal(of, &mut order, now).await;
                if order.renewal != before {
                    version = self.store.write_order(&self.host, &order, version).await?;
                    if version.is_none() {
                        return changed();
                    }
                }
                due_at = self.due_at(&order, Some(of), now);
            }
        }
        if now < due_at {
            self.tidy(now).await;
            return Ok(Err(Look::new(Outcome::NotDue, due_at - now)));
        }
        if let Some(look) = self.waits(&order, current.as_ref(), now) {
            return Ok(Err(look));
        }
        Ok(Ok(Due {
            order,
            version,
            current,
        }))
    }

    async fn current(&self, order: &Order) -> Result<Option<Current>, TlsError> {
        let Some((seq, version)) = self.store.current(&self.host).await? else {
            return Ok(None);
        };
        let good = match self.store.certificate(&self.host, seq).await {
            Ok(certificate) => super::followed::whole(&certificate, &self.host)
                .ok()
                .map(|loaded| (loaded, certificate.directory)),
            Err(TlsError::Sealed(..)) if order.given_up == Some(seq) => None,
            // Another node may well open it, and could not open what this one stores.
            Err(e @ (TlsError::Bucket(_) | TlsError::Sealed(_, SecretsError::UnknownKey(_)))) => {
                return Err(e);
            }
            Err(e) => {
                tracing::warn!(host = %self.host, "the current certificate is of no use: {e}");
                None
            }
        };
        Ok(Some(Current { seq, version, good }))
    }

    /// When the certificate is to be renewed, in milliseconds since 1970: at the moment that
    /// the authority names, or when a third of its life is left (a half of a short one),
    /// whichever is first. 0: there is none that is valid, or one for trials alone, or an
    /// operator would have another. Whoever
    /// issued it: see the head of this file. [`NEVER`]: it is a real one, and this node is
    /// set to an authority for trials.
    fn due_at(&self, order: &Order, current: Option<&Current>, now: u64) -> u64 {
        let of = current.and_then(|of| Some((of.seq, of.good.as_ref()?)));
        let Some((seq, (loaded, directory))) = of else {
            return 0;
        };
        let ends = ms(loaded.not_after);
        match (
            is_for_trials(directory),
            is_for_trials(&self.authority.directory),
        ) {
            // Also one that has ended: clients trust none of a trial's either, and the
            // real one is renewed by whoever is set to its authority.
            (false, true) => return NEVER,
            _ if now >= ends => return 0,
            (true, false) => return 0,
            _ if order.given_up == Some(seq) => return 0,
            _ => {}
        }
        let named = order.renewal.as_ref().filter(|r| r.seq == seq);
        let named = named.and_then(|r| r.at_ms).unwrap_or(u64::MAX);
        named.min(ends - left_when_renewed(loaded))
    }

    /// The directory that the current certificate is of, if it is not this node's.
    fn elsewhere<'a>(&self, current: Option<&'a Current>) -> Option<&'a str> {
        let (_, directory) = current?.good.as_ref()?;
        (*directory != self.authority.directory).then_some(directory.as_str())
    }

    /// Logs `what`, once.
    fn note(&self, what: String) {
        let mut noted = self.noted.lock().unwrap_or_else(|p| p.into_inner());
        if noted.as_ref() != Some(&what) {
            tracing::warn!(host = %self.host, "{what}");
            *noted = Some(what);
        }
    }

    /// Whether the order is claimed, and may not be taken over yet.
    ///
    /// A claim of this node's own is of an attempt that was cut off, or of a process that is
    /// about to end, whose writes are refused from then on. It goes on a minute after that
    /// began, as after a first failure. Only once for each attempt: the claim that it makes has
    /// not the attempt's id, so a process that dies each time then waits as another node does.
    fn waits_for_another(&self, order: &Order, now: u64) -> Option<Look> {
        let claim = order.claim.as_ref()?;
        let first = order.attempt.as_ref().is_some_and(|a| a.id == claim.id);
        let ends = if first && claim.node == self.node {
            claim.at_ms.saturating_add(AFTER_FAILURES[0])
        } else {
            taken_at(claim)
        };
        (now < ends).then(|| Look::new(Outcome::Held, ends - now))
    }

    /// Whether it is too early for another attempt.
    fn waits(&self, order: &Order, current: Option<&Current>, now: u64) -> Option<Look> {
        // From a trial to the real one. What failed counts whoever was asked: the name is
        // the same, and so is the reason.
        let moves = order.failures == 0 && self.elsewhere(current).is_some_and(is_for_trials);
        let hold = if moves { 0 } else { order.not_before_ms };
        let went_on = self.resumes(order).is_some_and(|attempt| attempt.asked);
        let asked = self.asked(order, now);
        let full = (!went_on).then_some(asked);
        let full = full.and_then(|asked| full_of(&asked)).unwrap_or(0);
        let until = hold.max(full);
        if now < full {
            self.note(format!(
                "nothing is ordered: {MOST} certificates in seven days, the next not before {}",
                utc_ms(until)
            ));
        }
        (now < until).then(|| Look::new(Outcome::TooEarly, until - now))
    }

    /// When this authority was asked for certificates lately.
    fn asked(&self, order: &Order, now: u64) -> Vec<u64> {
        asked_of(order, &self.authority.directory, now)
    }

    /// The attempt under way, if it is at this authority.
    fn resumes<'a>(&self, order: &'a Order) -> Option<&'a Attempt> {
        let attempt = order.attempt.as_ref();
        attempt.filter(|a| a.directory == self.authority.directory)
    }

    /// Claims the order, and does what is left of it.
    async fn order(&self, due: Due) -> Result<Look, TlsError> {
        let Due {
            mut order,
            version,
            current,
        } = due;
        // Before the clock is read, so that this ends before the claim does.
        let until = Instant::now() + self.limits.all;
        // Read anew: a claim is not taken, and an attempt not counted, by a clock that
        // stood still.
        let now = self.store.read_clock().await?;
        let waits = self.waits_for_another(&order, now);
        if let Some(look) = waits.or_else(|| self.waits(&order, current.as_ref(), now)) {
            return Ok(look);
        }
        let id = drawn().map_err(|e| TlsError::Sealed("a new attempt".into(), e))?;
        order.claim = Some(Claim {
            node: self.node.clone(),
            id: id.clone(),
            at_ms: now,
        });
        order.attempted_ms = Some(now);
        if self.resumes(&order).is_none() {
            order.attempt = Some(Attempt {
                id,
                directory: self.authority.directory.clone(),
                address: None,
                asked: false,
            });
        }
        order.asked.retain(|a| now < a.at_ms.saturating_add(WITHIN));
        let Some(version) = self.store.write_order(&self.host, &order, version).await? else {
            return Ok(Look::new(Outcome::Held, TAKEN_AFTER));
        };
        let mut held = Holding {
            order,
            version: Some(version),
            seen: None,
        };
        let attempt = AssertUnwindSafe(self.attempt(&mut held, current.as_ref()));
        let ended = match tokio::time::timeout_at(until, attempt.catch_unwind()).await {
            Ok(Ok(ended)) => ended,
            // What it was about to do is not known: the next one begins anew.
            Ok(Err(panic)) => Err(Stop::Over(fault(&*panic))),
            Err(_) => {
                let why = format!("no certificate within {:?}", self.limits.all);
                Err(Stop::Stalled(why))
            }
        };
        let ended = tokio::time::timeout(self.limits.each, self.end(&mut held, ended)).await;
        let look = ended.unwrap_or_else(|_| {
            let why = "the end of an attempt was not written in time".to_owned();
            Ok(Look::new(Outcome::Unknown(why), TAKEN_AFTER))
        })?;
        if let (Outcome::Ordered(_), Some(theirs)) =
            (&look.outcome, self.elsewhere(current.as_ref()))
        {
            tracing::warn!(
                host = %self.host,
                "its new certificate, of {}, took the place of one of {theirs}: this node is set \
                 to that authority",
                self.authority.directory
            );
        }
        if matches!(look.outcome, Outcome::Ordered(_) | Outcome::Failed(_)) {
            self.tidy(now).await;
        }
        Ok(look)
    }

    /// Writes how the attempt ended, and gives the claim back.
    async fn end(
        &self,
        held: &mut Holding,
        ended: Result<(u64, Loaded), Stop>,
    ) -> Result<Look, TlsError> {
        let (why, goes_on) = match ended {
            Ok((seq, new)) => {
                let now = self.store.read_clock().await?;
                // Refused, whoever has the claim now finds the certificate current, and
                // writes the same.
                let ends = ms(new.not_after);
                let written = self.write(held, |order| {
                    succeeded(order, now);
                    order.serves = Some((seq, ends));
                });
                written.await.ok();
                self.failures.store(0, Relaxed);
                tracing::info!(
                    "certificate {}: new, ends {}, next look for renewal about {}",
                    self.host,
                    super::utc(new.not_after),
                    utc_ms(ends - left_when_renewed(&new)),
                );
                return Ok(Look::new(Outcome::Ordered(seq), MINUTE));
            }
            Err(Stop::Lost) => return Ok(Look::new(Outcome::Lost, TAKEN_AFTER)),
            Err(Stop::Unknown(e)) => return Err(e),
            Err(Stop::Over(why)) => (why, false),
            Err(Stop::Stalled(why)) => (why, true),
        };
        let why = match held.seen.take() {
            Some(seen) => format!("{why}; {seen}"),
            None => why,
        };
        let why = plain(&why);
        let now = self.store.read_clock().await?;
        let failures = held.order.failures.saturating_add(1);
        let nth = usize::try_from(failures - 1).unwrap_or(usize::MAX);
        let wait = AFTER_FAILURES[nth.min(AFTER_FAILURES.len() - 1)];
        let written = self.write(held, |order| {
            order.claim = None;
            order.failures = failures;
            order.not_before_ms = now + wait;
            order.why = Some(why.clone());
            // One whose address was never known, or that led nowhere so often, is left. Not
            // so once the certificate was asked for, which may be there.
            let often = nth + 1 >= AFTER_FAILURES.len();
            order
                .attempt
                .take_if(|a| !goes_on || a.address.is_none() || (often && !a.asked));
        });
        match written.await {
            Ok(()) => self.failures.store(failures, Relaxed),
            Err(Stop::Unknown(e)) => return Err(e),
            Err(_) => return Ok(Look::new(Outcome::Lost, TAKEN_AFTER)),
        }
        tracing::warn!(
            host = %self.host,
            failures,
            next = %utc_ms(now + wait),
            "no certificate was ordered: {why}"
        );
        Ok(Look::new(Outcome::Failed(why), wait))
    }

    /// Changes the order that this node holds, on the version it wrote last.
    async fn write(&self, held: &mut Holding, change: impl FnOnce(&mut Order)) -> Result<(), Stop> {
        let mut next = held.order.clone();
        change(&mut next);
        // Until the answer is there, what the bucket has is not known; so also when this is
        // dropped.
        let from = held.version.take().ok_or(Stop::Lost)?;
        let written = self.store.write_order(&self.host, &next, Some(from)).await;
        held.version = Some(written?.ok_or(Stop::Lost)?);
        held.order = next;
        Ok(())
    }

    /// Steps 2 to 9 but the last write, from wherever the attempt is.
    async fn attempt(
        &self,
        held: &mut Holding,
        current: Option<&Current>,
    ) -> Result<(u64, Loaded), Stop> {
        let account = self.account(held).await?;
        let mut order = self.at_authority(held, &account, current).await?;
        let mut unheard = 0;
        let mut pause = Duration::from_secs(1);
        // What the last request was refused with, and how the order stood before it. If it
        // stands otherwise now, it was done: who asks twice is refused for that.
        let mut refused: Option<(OrderStatus, Stop)> = None;
        let mut checked = false;
        loop {
            let stood = order.state().status;
            match refused.take() {
                Some((at, why)) if at == stood => return Err(why),
                _ => {}
            }
            let sent = match stood {
                OrderStatus::Pending if !checked => {
                    Some(self.have_checked(held, &mut order).await?)
                }
                OrderStatus::Ready => Some(self.ask_for_it(held, &mut order).await?),
                OrderStatus::Pending | OrderStatus::Processing => None,
                OrderStatus::Invalid => {
                    let why = reason(&mut order).await;
                    return Err(Stop::Over(format!("the authority gave it up: {why}")));
                }
                OrderStatus::Valid => break,
            };
            match sent {
                Some(Ok(())) => match order.state().status {
                    OrderStatus::Pending => checked = true,
                    // It says so itself in its reply.
                    OrderStatus::Processing | OrderStatus::Valid => continue,
                    _ => {}
                },
                Some(Err(e)) if is_refusal(&e) => {
                    refused = Some((stood, Stop::of("to go on", &e)));
                }
                Some(Err(e)) => {
                    unheard += 1;
                    if unheard >= TRIES {
                        return Err(Stop::of("to go on", &e));
                    }
                }
                None => {}
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(PAUSE);
            // Only read: as often as one likes, and late too.
            if let Err(e) = order.refresh().await {
                unheard += 1;
                if is_refusal(&e) || unheard >= TRIES {
                    return Err(Stop::of("how the order stands", &e));
                }
            }
        }
        self.take(held, &mut order, current).await
    }

    /// Step 2. An account is in the bucket before the authority hears of it, and asking for
    /// it again finds the same one: neither a crash nor a node that is late makes a second.
    async fn account(&self, held: &Holding) -> Result<Registered, Stop> {
        // The second time it finds that of the node which was first.
        for _ in 0..2 {
            let there = self.store.account().await.map_err(|e| match e {
                TlsError::Sealed(..) => Stop::Over(format!("{e}. {LOST_KEY}")),
                e => e.into(),
            })?;
            let from = match there {
                Some((account, _)) if account.directory == self.authority.directory => {
                    return self.register(held, &account).await;
                }
                // It is of no use at another authority. The other's certificate is served on.
                Some((_, version)) => Some(version),
                None => None,
            };
            let account = Account {
                directory: self.authority.directory.clone(),
                key: new_key()?,
            };
            let stored = self.store.write_account(&self.key, &account, from).await?;
            if stored.is_some() {
                return self.register(held, &account).await;
            }
        }
        // Of a node that is told of another authority.
        Err(Stop::Lost)
    }

    async fn register(&self, held: &Holding, account: &Account) -> Result<Registered, Stop> {
        let der = account.key.der();
        let key = Key::from_pkcs8_der(der.clone_key())
            .map_err(|e| Stop::Over(format!("the account's key: {e}")))?;
        // The client keeps the key in memory that it does not wipe.
        let made = Registered::builder_with_http(self.http())
            .create_from_key((key, der.clone_key().into()), account.directory.clone())
            .await;
        let (registered, _) = made.map_err(|e| Stop::of("for the account", &e))?;
        let begins = held
            .order
            .attempt
            .as_ref()
            .is_none_or(|a| a.address.is_none());
        if let Some(contact) = self.authority.contact.as_deref().filter(|_| begins) {
            // It says the same each time. Nothing depends on it.
            if let Err(e) = registered.update_contacts(&[contact]).await {
                tracing::warn!(host = %self.host, "the authority did not take the contact: {}", plain(&e.to_string()));
            }
        }
        Ok(registered)
    }

    fn http(&self) -> Box<dyn HttpClient> {
        Box::new(Bounded {
            client: Arc::clone(&self.client),
            limit: self.limits.each,
            directory: self.authority.directory.clone(),
        })
    }

    /// Step 3: the order under way, or a new one.
    async fn at_authority(
        &self,
        held: &mut Holding,
        account: &Registered,
        current: Option<&Current>,
    ) -> Result<AtAuthority, Stop> {
        let known = held.order.attempt.as_ref().and_then(|a| a.address.clone());
        if let Some(address) = known {
            let order = account.order(address).await;
            return order.map_err(|e| Stop::of("for the order under way", &e));
        }
        let names = [Identifier::Dns(self.host.clone())];
        // An authority that renews by its own word refuses a second order in place of the
        // same certificate, whatever became of the first.
        let old = current
            .filter(|_| held.order.failures == 0)
            .and_then(|c| c.good.as_ref())
            .filter(|(_, directory)| *directory == self.authority.directory)
            .and_then(|(loaded, _)| identifier(loaded));
        let new = NewOrder::new(&names);
        // An order that nobody goes on with costs nothing but its place in a long row: one
        // whose reply is lost, or that a node makes which no longer has the claim.
        let order = match old {
            Some(old) => match account
                .new_order(&NewOrder::new(&names).replaces(old))
                .await
            {
                // It was not sent.
                Err(Error::Unsupported(_)) => account.new_order(&new).await,
                order => order,
            },
            None => account.new_order(&new).await,
        };
        let order = order.map_err(|e| Stop::of("for a new order", &e))?;
        let address = order.url().to_owned();
        if !is_word(&address) || address.len() > MAX_ADDRESS {
            return Err(Stop::Over("the authority gave the order no address".into()));
        }
        let into = |order: &mut Order| {
            if let Some(attempt) = &mut order.attempt {
                attempt.address = Some(address);
            }
        };
        self.write(held, into).await?;
        Ok(order)
    }

    /// Steps 4 and 5: stores the answer, and has the authority look for it. The outer error
    /// ends the attempt, the inner one is of the last request.
    async fn have_checked(
        &self,
        held: &mut Holding,
        order: &mut AtAuthority,
    ) -> Result<Result<(), Error>, Stop> {
        let mut all = order.authorizations();
        while let Some(one) = all.next().await {
            let mut one = match one {
                Ok(one) => one,
                Err(e) => return Ok(Err(e)),
            };
            if one.status != AuthorizationStatus::Pending {
                continue;
            }
            let Some(mut challenge) = one.challenge(ChallengeType::Http01) else {
                let why = "the authority does not check this name by HTTP (http-01)";
                return Err(Stop::Over(why.into()));
            };
            let token = challenge.token.clone();
            let answer = challenge.key_authorization().as_str().to_owned();
            // The answer to a token is the same whoever writes it.
            let there = self.store.create_challenge(&self.host, &token, &answer);
            if !there.await? {
                return Err(Stop::Over("the token has another answer already".into()));
            }
            held.seen = Some(self.asked_from_here(&token, &answer).await);
            // Twice, or late: the authority checks a name once for each order, and says how
            // that went to whoever asks again. A node without the claim can only have the
            // order checked that the holder goes on with, for which the answer is there; or
            // one that was left, which is one failed check for each claim that is lost.
            if let Err(e) = challenge.set_ready().await {
                return Ok(Err(e));
            }
        }
        Ok(Ok(()))
    }

    /// What this node is told when it asks as the authority will. It decides nothing: many a
    /// network does not reach its own public name from inside. It is for who reads why the
    /// authority refused.
    async fn asked_from_here(&self, token: &str, answer: &str) -> String {
        let url = format!("http://{}/.well-known/acme-challenge/{token}", self.host);
        let said = tokio::time::timeout(self.limits.each, (self.ask)(url)).await;
        let said = match said {
            Ok(Ok((200, text))) if text.trim_end() == answer => "the right answer".to_owned(),
            Ok(Ok((200, _))) => "200 and another text".to_owned(),
            Ok(Ok((status, _))) => status.to_string(),
            Ok(Err(why)) => format!("nothing ({why})"),
            Err(_) => "nothing in time".to_owned(),
        };
        format!("asked from here, port 80 of {} answered {said}", self.host)
    }

    /// Step 6: asks for the certificate, with the attempt's key. The errors are as of
    /// [`Self::have_checked`].
    async fn ask_for_it(
        &self,
        held: &mut Holding,
        order: &mut AtAuthority,
    ) -> Result<Result<(), Error>, Stop> {
        let attempt = held.order.attempt.clone().ok_or(Stop::Lost)?;
        let key = match self.store.order_key(&self.host, &attempt.id).await? {
            Some(key) => key,
            None if attempt.asked => return Err(no_key()),
            None => {
                let key = new_key()?;
                let created = self
                    .store
                    .create_order_key(&self.key, &self.host, &attempt.id, &key);
                if created.await? {
                    key
                } else {
                    // Of a node that lost the claim to this one, or took it: they have one key.
                    let theirs = self.store.order_key(&self.host, &attempt.id).await?;
                    theirs.ok_or_else(no_key)?
                }
            }
        };
        let request = request_for(&self.host, &key)?;
        let now = self.store.read_clock().await?;
        if !attempt.asked && self.asked(&held.order, now).len() >= MOST {
            return Err(Stop::Over(format!("{MOST} certificates in seven days")));
        }
        // Before it is asked for: a crash in between counts one too many, not too few. Each
        // time, in place of the time before: the authority counts from the one that it did.
        let directory = attempt.directory;
        let count = |order: &mut Order| {
            if attempt.asked {
                let before = order.asked.iter().rposition(|a| a.directory == directory);
                before.map(|at| order.asked.remove(at));
            }
            order.asked.push(Asked {
                at_ms: now,
                directory,
            });
            if let Some(attempt) = &mut order.attempt {
                attempt.asked = true;
            }
        };
        self.write(held, count).await?;
        // Twice, or late: an order has one certificate. Whoever goes on with this order has
        // this key, so it is theirs too; and who asks again is told that it was done.
        Ok(order.finalize_csr(&request).await)
    }

    /// Steps 7 to 9: fetches the certificate, and has it served if it is good.
    async fn take(
        &self,
        held: &Holding,
        order: &mut AtAuthority,
        current: Option<&Current>,
    ) -> Result<(u64, Loaded), Stop> {
        let mut tries = 0;
        let chain = loop {
            // Only read.
            match order.certificate().await {
                Ok(Some(chain)) => break chain,
                Ok(None) => {}
                Err(e) if is_refusal(&e) => return Err(Stop::of("for the certificate", &e)),
                Err(e) if tries + 1 >= TRIES => return Err(Stop::of("for the certificate", &e)),
                Err(_) => tries += 1,
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        let attempt = held.order.attempt.as_ref().ok_or(Stop::Lost)?;
        let key = self.store.order_key(&self.host, &attempt.id).await?;
        let certificate = Certificate {
            directory: attempt.directory.clone(),
            chain,
            key: key.ok_or_else(no_key)?,
        };
        let now = self.store.read_clock().await?;
        let good = super::followed::good(&certificate, &self.host, now + BEGINS_WITHIN);
        let good = good
            .map_err(|why| Stop::Over(format!("the authority's certificate is no good: {why}")))?;
        // A node that is late stores the same certificate a second time, which is tidied.
        let stored = self
            .store
            .add_certificate(&self.key, &self.host, &certificate, now);
        let seq = stored.await?;
        let from = current.map(|c| c.version.clone());
        // On what was current before the attempt: another who was first had this same order.
        let made = self.store.make_current(&self.host, seq, from).await?;
        made.map(|_| (seq, good)).ok_or(Stop::Lost)
    }

    /// Step 10, when nothing is under way too: what a crash left goes at the next look.
    async fn tidy(&self, now: u64) {
        let tidied = tokio::time::timeout(self.limits.each, self.store.tidy(&self.host, now));
        if let Ok(Err(e)) = tidied.await {
            tracing::debug!(host = %self.host, "old certificates were not tidied: {e}");
        }
    }

    /// Asks when the authority would have `of` renewed (RFC 9773), and when to ask again.
    /// Without an answer all stays: a third of its life decides, or a moment that was named
    /// before and is sooner.
    async fn ask_renewal(&self, of: &Current, order: &mut Order, now: u64) {
        let (Some((loaded, _)), Some(renewal)) = (&of.good, &mut order.renewal) else {
            return;
        };
        let asked = async {
            // It is asked without an account, and the client wants one: this key signs
            // nothing.
            let (_, key) = Key::generate_pkcs8()?;
            let account = Registered::builder_with_http(self.http())
                .from_parts("none".into(), key, self.authority.directory.clone())
                .await?;
            let id = identifier(loaded).ok_or(Error::Str("no identifier in the certificate"))?;
            account.renewal_info(&id).await
        };
        match asked.await {
            Ok((info, again)) => {
                let window = &info.suggested_window;
                let start = ms(window.start.unix_timestamp());
                let end = ms(window.end.unix_timestamp());
                // Kept while it is in the window: drawn again and again, it would be early.
                // Anywhere in it, so that not all ask at once.
                let kept = renewal.at_ms.filter(|at| (start..=end).contains(at));
                let drawn = || start + within(end.saturating_sub(start));
                renewal.at_ms = Some(kept.unwrap_or_else(drawn));
                let again = u64::try_from(again.as_millis()).unwrap_or(u64::MAX);
                renewal.again_ms = now + again.clamp(ASK_RENEWAL_EVERY, ASK_RENEWAL_WITHIN);
            }
            Err(e) => {
                let e = plain(&e.to_string());
                tracing::debug!(host = %self.host, "the authority named no time to renew: {e}");
            }
        }
    }
}

/// What to do about what no key at hand opens.
const LOST_KEY: &str = "Give the node the secrets key that it was sealed with; if that is \
                        lost, `wasmkeep certificate retry --new-account`";

/// When another node may take the claim.
pub(super) fn taken_at(claim: &Claim) -> u64 {
    claim.at_ms.saturating_add(TAKEN_AFTER)
}

/// When the authority `directory` was asked for certificates lately, the oldest first.
fn asked_of(order: &Order, directory: &str, now: u64) -> Vec<u64> {
    let of_it = order.asked.iter().filter(|a| a.directory == directory);
    of_it
        .map(|a| a.at_ms)
        .filter(|at| now < at.saturating_add(WITHIN))
        .collect()
}

/// Until when nothing more is asked for, if that is enough.
fn full_of(asked: &[u64]) -> Option<u64> {
    let more = asked.len().checked_sub(MOST)?;
    Some(asked[more].saturating_add(WITHIN))
}

/// Until when nothing more is asked of the authority that was asked last, if so.
pub(super) fn full_until(order: &Order, now: u64) -> Option<u64> {
    let last = order.asked.last()?;
    full_of(&asked_of(order, &last.directory, now))
}

/// How much of its life a certificate has left when it is renewed.
fn left_when_renewed(of: &Loaded) -> u64 {
    let life = ms(of.not_after).saturating_sub(ms(of.not_before));
    life / if life < 10 * DAY { 2 } else { 3 }
}

fn utc_ms(at: u64) -> String {
    super::utc(i64::try_from(at / 1000).unwrap_or(i64::MAX))
}

fn unopened(e: &TlsError) -> String {
    match e {
        TlsError::Sealed(_, SecretsError::UnknownKey(_)) => format!("{e}. {LOST_KEY}"),
        e => e.to_string(),
    }
}

/// How an order is after a certificate came.
fn succeeded(order: &mut Order, now: u64) {
    order.claim = None;
    order.attempt = None;
    order.failures = 0;
    order.not_before_ms = now + AFTER_SUCCESS;
    (order.why, order.given_up) = (None, None);
}

fn no_key() -> Stop {
    Stop::Over("the key of the certificate that was asked for is gone".into())
}

/// Why the authority gave an order up: what it says of the check of the name, if it does.
async fn reason(order: &mut AtAuthority) -> String {
    let of_order = order.state().error.as_ref().map(ToString::to_string);
    let mut all = order.authorizations();
    while let Some(Ok(mut one)) = all.next().await {
        let Ok(state) = one.refresh().await else {
            break;
        };
        let mut said = state.challenges.iter().filter_map(|c| c.error.as_ref());
        if let Some(e) = said.next() {
            return e.to_string();
        }
    }
    of_order.unwrap_or_else(|| "it did not say why".into())
}

/// A new P-256 key. `Err`: the system has no randomness.
pub(super) fn new_key() -> Result<PrivateKey, ()> {
    let made = ring::signature::EcdsaKeyPair::generate_pkcs8(
        &ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING,
        &ring::rand::SystemRandom::new(),
    );
    let made = made.map_err(drop)?;
    Ok(PrivateKey::new(Zeroizing::new(made.as_ref().to_vec())))
}

/// The request (RFC 2986) for a certificate for `host` with `key`.
fn request_for(host: &str, key: &PrivateKey) -> Result<Vec<u8>, Stop> {
    let failed = |e: rcgen::Error| Stop::Over(format!("the request for the certificate: {e}"));
    let of: PrivatePkcs8KeyDer<'_> = key.der();
    let key = rcgen::KeyPair::from_pkcs8_der_and_sign_algo(&of, &rcgen::PKCS_ECDSA_P256_SHA256);
    let mut params = rcgen::CertificateParams::new(vec![host.to_owned()]).map_err(failed)?;
    params.distinguished_name = rcgen::DistinguishedName::new();
    let request = params.serialize_request(&key.map_err(failed)?);
    Ok(request.map_err(failed)?.der().to_vec())
}

/// What a certificate is called when its renewal is asked for (RFC 9773, section 4.1).
fn identifier(of: &Loaded) -> Option<CertificateIdentifier<'static>> {
    let cert = of.key.cert.first()?;
    // authorityKeyIdentifier
    let ids = super::extensions(cert, &[0x55, 0x1d, 0x23])?;
    let (id, _) = der_element(ids.first()?, 0x30)?;
    let (issuer, _) = der_element(id, 0x80)?;
    let (fields, _) = der_element(cert, 0x30)?;
    let (fields, _) = der_element(fields, 0x30)?;
    let fields = der_element(fields, 0xa0).map_or(fields, |(_, rest)| rest); // the version
    let (serial, _) = der_element(fields, 0x02)?;
    Some(CertificateIdentifier::new(issuer.into(), serial.into()).into_owned())
}

/// One word of a line.
fn is_word(text: &str) -> bool {
    !text.is_empty() && !text.contains(|c: char| c.is_whitespace() || c.is_control())
}

/// Logs what panicked, and says that it did.
fn fault(panic: &(dyn std::any::Any + Send)) -> String {
    crate::http::panicked::report(panic, "ordering a certificate");
    "a fault in wasmkeep itself, which the log tells".into()
}

fn ms(seconds: i64) -> u64 {
    u64::try_from(seconds).unwrap_or(0).saturating_mul(1_000)
}

/// An id that was not given before.
fn drawn() -> Result<String, SecretsError> {
    let bytes = ring::rand::generate::<[u8; 8]>(&ring::rand::SystemRandom::new());
    Ok(hex(&bytes.map_err(|_| SecretsError::Random)?.expose()))
}

/// Something from 0 to `most`.
fn within(most: u64) -> u64 {
    let bytes = ring::rand::generate::<[u8; 8]>(&ring::rand::SystemRandom::new());
    let drawn = bytes.map_or(0, |b| u64::from_be_bytes(b.expose()));
    most.checked_add(1).map_or(drawn, |n| drawn % n)
}

/// A client whose every request ends in time, its answer included, and which passes on
/// nothing that the ACME client does not come back from.
struct Bounded {
    client: Arc<dyn HttpClient>,
    limit: Duration,
    directory: String,
}

impl HttpClient for Bounded {
    fn request(
        &self,
        req: http::Request<BodyWrapper<bytes::Bytes>>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<BytesResponse, Error>> + Send>> {
        let of_itself = self
            .directory
            .parse()
            .is_ok_and(|d: http::Uri| d == *req.uri());
        let (sent, limit) = (self.client.request(req), self.limit);
        Box::pin(async move {
            let whole = async {
                let mut said = sent.await?;
                let body = said.body.into_bytes().await.map_err(Error::Other)?;
                if body.len() > MAX_ANSWER {
                    return Err(Error::Str("an answer of a size that it can have"));
                }
                if of_itself && said.parts.status == http::StatusCode::OK {
                    check_named(&body).map_err(|why| Error::Other(why.into()))?;
                }
                let headers = &mut said.parts.headers;
                let wait = headers.get(http::header::RETRY_AFTER);
                let wait = wait.and_then(|w| w.to_str().ok()?.trim().parse::<u64>().ok());
                if wait.is_some_and(|s| s > MAX_WAIT.as_secs()) {
                    headers.remove(http::header::RETRY_AFTER);
                }
                Ok(BytesResponse {
                    parts: said.parts,
                    body: Box::new(body),
                })
            };
            let whole = tokio::time::timeout(limit, whole).await;
            whole.unwrap_or_else(|_| Err(Error::Other(format!("no answer in {limit:?}").into())))
        })
    }
}

/// How a node asks itself for the answer to a challenge: follows nothing, trusts no proxy
/// of its surroundings, and reads no more than an answer has.
///
/// # Errors
/// The client could not be made.
pub fn asking() -> Result<Ask, String> {
    const WITHIN: Duration = Duration::from_secs(5);
    const MOST: usize = 1024;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(WITHIN)
        .build()
        .map_err(|_| "the client that asks port 80 could not be made")?;
    Ok(Arc::new(move |url| {
        let client = client.clone();
        Box::pin(async move {
            let failed = |e: reqwest::Error| {
                let why = if e.is_timeout() {
                    "no answer in time"
                } else if e.is_connect() {
                    "no connection"
                } else {
                    "the answer broke off"
                };
                why.to_owned()
            };
            let mut said = client.get(url).send().await.map_err(failed)?;
            let mut text = Vec::new();
            while let Some(more) = said.chunk().await.map_err(failed)? {
                text.extend_from_slice(&more[..more.len().min(MOST - text.len())]);
                if text.len() == MOST {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&text).into_owned();
            Ok((said.status().as_u16(), text))
        })
    }))
}

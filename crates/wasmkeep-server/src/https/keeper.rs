//! Keeps certificates for the hostnames of a process's apps: looks when each is due, has it
//! ordered ([`super::ordering`]), and counts how that went.
//!
//! Every node can order, and the bucket lets one at a time. So that not all of them ask it
//! all day, the node that also collects an app's old files looks as often as it is of use,
//! and the others each [`OTHERS_EVERY`]: they matter where that node has no `[certificates]`
//! in its file, or no way to the authority.

use std::sync::Arc;
use std::time::Duration;

use instant_acme::HttpClient;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::Instant;

use super::Certificates;
use super::authority::{client, terms};
use super::bucket::CertificateStore;
use super::ordering::{Ask, Authority, Orders, Outcome, asking};
use crate::secrets::SecretsKey;

/// How often a node looks whose turn it is not.
const OTHERS_EVERY: Duration = Duration::from_secs(15 * 60);
/// How often it is asked whose turn it is.
const TURN_EVERY: Duration = Duration::from_secs(30);
/// How often a hostname is looked at that waits, or that nothing can be ordered for: a
/// person may have cleared the wait (`wasmkeep certificate retry`), or mended what is wrong.
const WAITS_EVERY: Duration = Duration::from_secs(60);
/// Hostnames that are looked at, or ordered for, at a time.
const AT_ONCE: usize = 8;
/// New accounts at once, and the time until there may be one more. A public authority takes
/// 10 of one address, and one more each 18 minutes.
const ACCOUNTS: u32 = 10;
const ACCOUNT_EVERY: Duration = Duration::from_secs(20 * 60);
/// The longest that the bucket is waited for to say whether there is an account.
const ACCOUNT_WITHIN: Duration = Duration::from_secs(30);

/// Orders the certificates of one process.
pub struct Keeper {
    authority: Authority,
    client: Arc<dyn HttpClient>,
    ask: Ask,
    looks: Semaphore,
    accounts: Accounts,
}

impl std::fmt::Debug for Keeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Keeper")
            .field("authority", &self.authority)
            .finish_non_exhaustive()
    }
}

/// An app that has certificates ordered.
#[derive(Debug, Clone)]
pub struct Kept {
    /// Where they are.
    pub store: CertificateStore,
    /// Those of its hostnames that are to have one.
    pub hosts: Vec<String>,
    /// What this node seals with.
    pub key: SecretsKey,
}

impl Keeper {
    /// # Errors
    /// The directory is not an `https` address, or this system has no trusted authorities.
    pub fn new(authority: Authority) -> Result<Self, String> {
        super::authority::check_directory(&authority.directory)?;
        Ok(Self::asking_by(authority, client()?, asking()?))
    }

    pub(super) fn asking_by(authority: Authority, client: Arc<dyn HttpClient>, ask: Ask) -> Self {
        Self {
            authority,
            client,
            ask,
            looks: Semaphore::new(AT_ONCE),
            accounts: Accounts::default(),
        }
    }

    /// Refuses to go on while the authority's terms are not agreed to, and says where they
    /// are. It is asked for that then, and for nothing else.
    ///
    /// # Errors
    /// As said.
    pub async fn agreed(&self, how: &str) -> Result<(), String> {
        if self.authority.terms_agreed {
            return Ok(());
        }
        let directory = &self.authority.directory;
        let read = match terms(self.client.as_ref(), directory).await {
            Ok(Some(terms)) => format!("read them at {terms}"),
            Ok(None) => format!("{directory} names none: ask the authority for them"),
            Err(why) => {
                format!("{directory} should say where they are, and could not be read: {why}")
            }
        };
        Err(format!(
            "certificates are ordered in your name once you agree to the authority's terms of \
             service. {read}. Then say so with {how}"
        ))
    }

    /// Keeps the certificates of `app` for as long as it is polled, from when `certificates`
    /// are served: the authority asks a port that listens. `node`: this node's id. `turn`:
    /// whether it is the one that looks more often. `trial`: the app is served as one, and
    /// what it has already is served; it asks nobody outside for more.
    pub async fn keep(
        self: Arc<Self>,
        certificates: Arc<Certificates>,
        app: Kept,
        node: String,
        trial: bool,
        turn: impl Fn() -> bool + Send + Sync + 'static,
    ) {
        if trial {
            tracing::info!(
                hosts = app.hosts.join(", "),
                "no certificate is ordered: this app is a trial. One that it has is served"
            );
            return;
        }
        certificates.listening().await;
        let turn: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(turn);
        let registered = Arc::<Mutex<bool>>::default();
        let mut keeping = tokio::task::JoinSet::new();
        for host in app.hosts {
            let orders = Orders::new(
                app.store.clone(),
                &host,
                &node,
                app.key.clone(),
                self.authority.clone(),
                Arc::clone(&self.client),
                Arc::clone(&self.ask),
            );
            let orders = match orders {
                Ok(orders) => orders,
                Err(why) => {
                    tracing::error!(host, "no certificate is ordered: {why}");
                    continue;
                }
            };
            let one = One {
                keeper: Arc::clone(&self),
                certificates: Arc::clone(&certificates),
                store: app.store.clone(),
                registered: Arc::clone(&registered),
                turn: Arc::clone(&turn),
                host,
                orders,
            };
            keeping.spawn(one.keep());
        }
        while keeping.join_next().await.is_some() {}
    }
}

/// One hostname.
struct One {
    keeper: Arc<Keeper>,
    certificates: Arc<Certificates>,
    store: CertificateStore,
    /// The app has an account, or its turn to make one.
    registered: Arc<Mutex<bool>>,
    turn: Arc<dyn Fn() -> bool + Send + Sync>,
    host: String,
    orders: Orders,
}

impl One {
    async fn keep(self) {
        let mut looked = Instant::now();
        let mut again = Duration::ZERO;
        loop {
            let every = if (self.turn)() {
                again
            } else {
                again.max(OTHERS_EVERY)
            };
            let left = every.saturating_sub(looked.elapsed());
            if !left.is_zero() {
                tokio::time::sleep(left.min(TURN_EVERY)).await;
                continue;
            }
            if self.waited_for_its_account().await {
                // That can take hours: whose turn is it now?
                continue;
            }
            again = self.look().await;
            looked = Instant::now();
        }
    }

    /// One look, and how long until the next.
    async fn look(&self) -> Duration {
        // Never closed.
        let _one_of = self.keeper.looks.acquire().await;
        let look = self.orders.look().await;
        let counts = |outcome| crate::metrics::certificate_order(&self.host, outcome);
        match look.outcome {
            Outcome::Ordered(_) => {
                counts("ordered");
                // Here at once, and on the other nodes within a minute.
                self.certificates.look_for(&self.host).await;
            }
            Outcome::Failed(_) => counts("failed"),
            _ => {}
        }
        self.certificates
            .orders_failed(&self.host, self.orders.failures());
        match look.outcome {
            Outcome::Failed(_) | Outcome::TooEarly | Outcome::Unknown(_) => {
                look.again.min(WAITS_EVERY)
            }
            _ => look.again,
        }
    }

    /// Waits until the app may have an account made, if it has none: `true` if that took any
    /// time. Once for an app, whatever number of hostnames it has.
    async fn waited_for_its_account(&self) -> bool {
        let mut registered = self.registered.lock().await;
        if *registered {
            return false;
        }
        let there = tokio::time::timeout(ACCOUNT_WITHIN, self.store.account()).await;
        let new = match there {
            Ok(Ok(Some((of, _)))) => of.directory != self.keeper.authority.directory,
            Ok(Ok(None)) => true,
            // The look says what is wrong, and makes no account.
            Ok(Err(_)) | Err(_) => return false,
        };
        let waited = new && self.keeper.accounts.next(&self.host).await;
        *registered = true;
        waited
    }
}

/// Spreads the accounts out that a process has made. Kept in memory: after a restart it
/// starts anew, and an authority that has enough then says so, which is a failed attempt as
/// any other.
#[derive(Default)]
struct Accounts(Mutex<Option<Instant>>);

impl Accounts {
    /// Waits for a turn, in the order of asking. `false`: there was one at once.
    async fn next(&self, host: &str) -> bool {
        // When all [`ACCOUNTS`] will be free again.
        let mut free = self.0.lock().await;
        let now = Instant::now();
        let then = free.map_or(now, |at| at.max(now)) + ACCOUNT_EVERY;
        let wait = (then - now).saturating_sub(ACCOUNT_EVERY * ACCOUNTS);
        if !wait.is_zero() {
            tracing::info!(
                host,
                "many apps are new at the authority, which takes few in an hour: this one's \
                 account is made in {} minutes",
                wait.as_secs().div_ceil(60)
            );
            tokio::time::sleep(wait).await;
        }
        *free = Some(then);
        !wait.is_zero()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn many_new_apps_are_spread_out() {
        let accounts = Accounts::default();
        let begun = Instant::now();
        let mut at = Vec::new();
        for n in 0..30 {
            assert_eq!(accounts.next("shop.test").await, n >= 10, "{n}");
            at.push(begun.elapsed().as_secs() / 60);
        }
        let mut want = vec![0; 10];
        want.extend((1..=20).map(|n| 20 * n));
        assert_eq!(at, want);
        // After a quiet day, ten at once again.
        tokio::time::sleep(Duration::from_secs(86_400)).await;
        for _ in 0..10 {
            assert!(!accounts.next("shop.test").await);
        }
        assert!(accounts.next("shop.test").await);
    }
}

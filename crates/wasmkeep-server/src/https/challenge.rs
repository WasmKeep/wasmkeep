//! What a certificate authority is answered that checks a name on port 80 (RFC 8555, section
//! 8.3), for the names whose certificates are ordered here ([`super::ordering`]).
//!
//! Whichever node is asked, the answer is in the bucket. Anybody can ask, with any token, and
//! nobody is known to be the authority: so what strangers ask must cost it nothing. The node
//! lists the answers of a hostname, and all who asked for that hostname before the list was
//! begun have their answer from it: ten thousand cost one list, as one does.
//!
//! - **Only a list that was begun after the request counts.** The node that orders stores the
//!   answer before it tells the authority that the name can be checked. So whatever the
//!   authority asks for is in such a list, and what is not in it is nobody's token.
//! - **One list at a time for a hostname**, [`APART`] from the last. For the process one each
//!   [`EVERY`], and hostnames that wait for one have it in turn: many requests for one do not
//!   keep another waiting. That holds up to some fifty hostnames that are asked for at once;
//!   with more, a turn comes later than the authority may wait.
//! - **Only a token in the list is read**, once, and its answer is remembered for
//!   [`REMEMBERED`]. That there is none is not remembered beyond the list that said so.
//! - A list or a read that failed says nothing: who waited for it is told to come again, and
//!   so is whoever has waited for [`WAITS`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures_util::StreamExt as _;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::bucket::{CertificateStore, is_token};

/// The time between two lists of one hostname.
const APART: Duration = Duration::from_millis(250);
/// The time between two lists of the process.
const EVERY: Duration = Duration::from_millis(50);
/// More answers than a hostname has: each attempt leaves one or two, for a month.
const MOST: usize = 1_000;
/// The longest that a request waits, and a list with what is read after it.
const WAITS: Duration = Duration::from_secs(3);
const REMEMBERED: Duration = Duration::from_secs(60);
/// Answers of one hostname that are read at a time.
const READS_AT_ONCE: usize = 8;

/// What the bucket has for a token.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    Text(String),
    None,
    /// It is not known: ask again.
    Later,
}

#[derive(Debug, Default)]
pub(super) struct Challenges(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    known: Mutex<Known>,
    /// A hostname waits for its turn.
    queued: Notify,
}

#[derive(Debug, Default)]
struct Known {
    hosts: HashMap<String, Host>,
    /// Hostnames that wait for a list, each once and none that is being listed.
    turns: VecDeque<String>,
    /// [`Shared::give_turns`] runs.
    giving: bool,
}

#[derive(Debug)]
struct Host {
    store: CertificateStore,
    /// Lists begun. The next has the number after it.
    begun: u64,
    listing: bool,
    queued: bool,
    not_before: Instant,
    /// The last list that ended, and what was in it; `None`: it failed.
    ended: Option<(u64, Option<HashSet<String>>)>,
    /// The tokens that are waited for, and by how many.
    wanted: HashMap<String, usize>,
    answers: HashMap<String, (Instant, String)>,
    changed: Arc<Notify>,
}

impl Host {
    fn new(store: &CertificateStore) -> Self {
        Self {
            store: store.clone(),
            begun: 0,
            listing: false,
            queued: false,
            not_before: Instant::now(),
            ended: None,
            wanted: HashMap::new(),
            answers: HashMap::new(),
            changed: Arc::default(),
        }
    }

    fn remembered(&self, token: &str) -> Option<&String> {
        let (at, answer) = self.answers.get(token)?;
        (at.elapsed() < REMEMBERED).then_some(answer)
    }

    /// What is known of `token` once list `needs`, or a later one, has ended.
    fn answer(&self, token: &str, needs: u64) -> Option<Answer> {
        if let Some(text) = self.remembered(token) {
            return Some(Answer::Text(text.clone()));
        }
        let (_, listed) = self.ended.as_ref().filter(|(n, _)| *n >= needs)?;
        // It is in the list and could not be read: that is not "none" either.
        let none = listed.as_ref().is_some_and(|l| !l.contains(token));
        Some(if none { Answer::None } else { Answer::Later })
    }
}

/// Whose turn it is.
enum Turn {
    Of(String, CertificateStore),
    NotBefore(Instant),
    Nobody,
}

impl Known {
    fn queue(&mut self, host: &str) {
        if let Some(of) = self.hosts.get_mut(host)
            && !of.queued
            && !of.listing
        {
            of.queued = true;
            self.turns.push_back(host.to_owned());
        }
    }

    /// The first hostname in the queue that may be listed now.
    fn turn(&mut self) -> Turn {
        let (hosts, now) = (&mut self.hosts, Instant::now());
        // Who asked may have gone.
        self.turns.retain(|host| {
            hosts.get_mut(host).is_some_and(|of| {
                of.queued = !of.wanted.is_empty();
                of.queued
            })
        });
        let mut first = None;
        for (i, host) in self.turns.iter().enumerate() {
            let Some(of) = hosts.get_mut(host) else {
                continue;
            };
            if of.not_before <= now {
                (of.queued, of.listing) = (false, true);
                of.begun += 1;
                let turn = Turn::Of(host.clone(), of.store.clone());
                self.turns.remove(i);
                return turn;
            }
            first = Some(first.map_or(of.not_before, |at: Instant| at.min(of.not_before)));
        }
        first.map_or(Turn::Nobody, Turn::NotBefore)
    }
}

impl Challenges {
    /// What `store` has for `token` of `host`.
    pub(super) async fn answer(&self, store: &CertificateStore, host: &str, token: &str) -> Answer {
        if !is_token(token) {
            return Answer::None;
        }
        let answer = self.0.answer(store, host, token);
        let answer = tokio::time::timeout(WAITS, answer).await;
        answer.unwrap_or(Answer::Later)
    }
}

impl Shared {
    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(|p| p.into_inner())
    }

    async fn answer(self: &Arc<Self>, store: &CertificateStore, host: &str, token: &str) -> Answer {
        let (changed, needs) = {
            let mut known = self.known();
            let of = known.hosts.entry(host.to_owned());
            let of = of.or_insert_with(|| Host::new(store));
            if let Some(text) = of.remembered(token) {
                return Answer::Text(text.clone());
            }
            *of.wanted.entry(token.to_owned()).or_default() += 1;
            // Not the one under way, which may have been begun before the answer was there.
            (Arc::clone(&of.changed), of.begun + 1)
        };
        let _waits = Waits {
            shared: self,
            host,
            token,
        };
        loop {
            let mut changes = std::pin::pin!(changed.notified());
            changes.as_mut().enable();
            {
                let mut known = self.known();
                let of = known.hosts.get(host);
                if let Some(answer) = of.and_then(|of| of.answer(token, needs)) {
                    return answer;
                }
                known.queue(host);
                if !std::mem::replace(&mut known.giving, true) {
                    tokio::spawn(Arc::clone(self).give_turns());
                }
            }
            self.queued.notify_one();
            changes.await;
        }
    }

    /// Has the hostnames in the queue listed, in turn, until it is empty.
    async fn give_turns(self: Arc<Self>) {
        loop {
            let turn = {
                let mut known = self.known();
                let turn = known.turn();
                known.giving = !matches!(turn, Turn::Nobody);
                turn
            };
            match turn {
                Turn::Of(host, store) => {
                    tokio::spawn(Arc::clone(&self).list(host, store));
                    tokio::time::sleep(EVERY).await;
                }
                Turn::NotBefore(at) => tokio::select! {
                    () = tokio::time::sleep_until(at) => {}
                    () = self.queued.notified() => {}
                },
                Turn::Nobody => return,
            }
        }
    }

    /// Lists the answers of `host`, and reads those that are waited for.
    async fn list(self: Arc<Self>, host: String, store: CertificateStore) {
        let until = Instant::now() + WAITS;
        let reads = tokio::spawn(Arc::clone(&self).read(host.clone(), store));
        let stop = reads.abort_handle();
        let listed = match tokio::time::timeout_at(until, reads).await {
            Ok(Ok(listed)) => listed,
            Ok(Err(_)) => None,
            Err(_) => {
                stop.abort();
                tracing::warn!(host, "a challenge's answer: the bucket is silent");
                None
            }
        };
        let mut known = self.known();
        if let Some(of) = known.hosts.get_mut(&host) {
            of.listing = false;
            of.not_before = Instant::now() + APART;
            of.ended = Some((of.begun, listed));
            of.changed.notify_waiters();
        }
    }

    async fn read(
        self: Arc<Self>,
        host: String,
        store: CertificateStore,
    ) -> Option<HashSet<String>> {
        let mut listed = match store.challenges(&host, MOST).await {
            Ok(listed) => listed,
            Err(e) => {
                tracing::warn!(host, "the answers to challenges could not be listed: {e}");
                return None;
            }
        };
        let wanted: Vec<String> = {
            let known = self.known();
            let of = known.hosts.get(&host)?;
            let new = |token: &&String| listed.contains(*token) && of.remembered(token).is_none();
            of.wanted.keys().filter(new).cloned().collect()
        };
        let read = wanted.into_iter().map(|token| {
            let (store, host) = (&store, &host);
            async move { (store.challenge(host, &token).await, token) }
        });
        let mut reads =
            std::pin::pin!(futures_util::stream::iter(read).buffer_unordered(READS_AT_ONCE));
        while let Some((read, token)) = reads.next().await {
            match read {
                Ok(Some(answer)) => {
                    let mut known = self.known();
                    let of = known.hosts.get_mut(&host)?;
                    of.answers.retain(|_, (at, _)| at.elapsed() < REMEMBERED);
                    of.answers.insert(token, (Instant::now(), answer));
                    of.changed.notify_waiters();
                }
                // Tidied away since.
                Ok(None) => drop(listed.remove(&token)),
                Err(e) => {
                    tracing::warn!(host, "a challenge's answer could not be read: {e}");
                }
            }
        }
        Some(listed)
    }
}

/// A request that waits. It may be dropped at any time: its client went away.
struct Waits<'a> {
    shared: &'a Shared,
    host: &'a str,
    token: &'a str,
}

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        let mut known = self.shared.known();
        let Some(of) = known.hosts.get_mut(self.host) else {
            return;
        };
        if let Some(waiting) = of.wanted.get_mut(self.token) {
            *waiting -= 1;
            if *waiting == 0 {
                of.wanted.remove(self.token);
            }
        }
        if of.wanted.is_empty() {
            of.ended = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use super::super::hooked_bucket::{Op, Shared as Bucket, When, lost};
    use super::*;

    const HOST: &str = "shop.test";
    const OTHER: &str = "blog.test";
    const TOKEN: &str = "a-token-of-the-authority";

    /// What becomes of the requests to the bucket.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        No,
        /// The end of a list, after some of its names, or a read.
        Fails(Op),
        Silent,
    }

    struct Setup {
        bucket: Arc<Bucket>,
        store: CertificateStore,
        lists: Arc<AtomicUsize>,
        gets: Arc<AtomicUsize>,
        /// How long a list takes, in milliseconds.
        takes: Arc<AtomicU64>,
        fault: Arc<Mutex<Fault>>,
        challenges: Challenges,
    }

    fn setup() -> Arc<Setup> {
        let bucket = Bucket::new(0);
        let (lists, gets) = (Arc::<AtomicUsize>::default(), Arc::<AtomicUsize>::default());
        let takes = Arc::new(AtomicU64::new(30));
        let fault = Arc::new(Mutex::new(Fault::No));
        let (count, count_gets) = (Arc::clone(&lists), Arc::clone(&gets));
        let (long, wrong) = (Arc::clone(&takes), Arc::clone(&fault));
        let hooked = bucket.hooked(move |op, _, when| {
            let long = Duration::from_millis(long.load(Ordering::SeqCst));
            match (op, when) {
                (Op::List, When::Before) => drop(count.fetch_add(1, Ordering::SeqCst)),
                (Op::Get, When::Before) => drop(count_gets.fetch_add(1, Ordering::SeqCst)),
                (Op::List | Op::Get, When::After) => {}
                _ => panic!("a request does nothing but read"),
            }
            let fault = *wrong.lock().unwrap();
            Box::pin(async move {
                if when == When::Before {
                    return Ok(());
                }
                tokio::time::sleep(long).await;
                match fault {
                    Fault::Fails(of) if of == op => Err(lost()),
                    Fault::Silent => std::future::pending().await,
                    _ => Ok(()),
                }
            })
        });
        Arc::new(Setup {
            store: CertificateStore::new(hooked, "p", "acme", "shop", vec![]),
            bucket,
            lists,
            gets,
            takes,
            fault,
            challenges: Challenges::default(),
        })
    }

    impl Setup {
        async fn ask(&self, host: &str, token: &str) -> Answer {
            self.challenges.answer(&self.store, host, token).await
        }

        async fn stored(&self, token: &str, answer: &str) {
            let by = CertificateStore::new(self.bucket.plain(), "p", "acme", "shop", vec![]);
            assert!(by.create_challenge(HOST, token, answer).await.unwrap());
        }

        fn asked(&self) -> (usize, usize) {
            let of = |n: &AtomicUsize| n.load(Ordering::SeqCst);
            (of(&self.lists), of(&self.gets))
        }

        /// 10,000 strangers over five seconds, each with a token and an address of its own,
        /// who ask for `hosts`.
        fn flood(self: &Arc<Self>, hosts: &[String]) -> tokio::task::JoinSet<Answer> {
            let mut flood = tokio::task::JoinSet::new();
            for n in 0..10_000 {
                let (s, host) = (Arc::clone(self), hosts[n % hosts.len()].clone());
                flood.spawn(async move {
                    tokio::time::sleep(Duration::from_millis(n as u64 / 2)).await;
                    s.ask(&host, &format!("a-token-of-stranger-{n}")).await
                });
            }
            flood
        }
    }

    fn the_answer() -> Answer {
        Answer::Text("the answer".into())
    }

    async fn millis(n: u64) {
        tokio::time::sleep(Duration::from_millis(n)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_read_once_and_only_a_token_is_looked_for() {
        let s = setup();
        s.stored(TOKEN, "the answer").await;
        for _ in 0..10 {
            assert_eq!(s.ask(HOST, TOKEN).await, the_answer());
        }
        assert_eq!(s.asked(), (1, 1));
        assert_eq!(s.ask(HOST, "another-token-of-it").await, Answer::None);
        assert_eq!(s.asked(), (2, 1));
        for odd in [
            "",
            "short",
            "../../../secrets/current",
            "a token of a guest",
            "a%2f..",
            &"x".repeat(129),
        ] {
            assert_eq!(s.ask(HOST, odd).await, Answer::None);
        }
        assert_eq!(s.asked(), (2, 1));
        tokio::time::advance(REMEMBERED).await;
        assert_eq!(s.ask(HOST, TOKEN).await, the_answer());
        assert_eq!(s.asked(), (3, 2));
    }

    /// The authority asks once, at the worst of a flood for the same name, for another, or for
    /// thirty others: it has its answer in time, and the bucket is asked no more than it is
    /// without them, a list each 250 ms for a name.
    #[tokio::test(start_paused = true)]
    async fn strangers_do_not_keep_the_authority_from_its_answer() {
        let many: Vec<_> = (0..30).map(|n| format!("n{n}.test")).collect();
        let floods = [
            (vec![HOST.to_owned()], 700),
            (vec![OTHER.to_owned()], 200),
            (many, 2_000),
        ];
        for (hosts, within) in floods {
            let s = setup();
            let begun = Instant::now();
            let mut flood = s.flood(&hosts);
            millis(1_040).await;
            s.stored(TOKEN, "the answer").await;
            let asks = Instant::now();
            assert_eq!(s.ask(HOST, TOKEN).await, the_answer());
            let took = asks.elapsed();
            assert!(took <= Duration::from_millis(within), "{hosts:?}: {took:?}");
            while let Some(answer) = flood.join_next().await {
                assert_eq!(answer.unwrap(), Answer::None);
            }
            let (lists, gets) = s.asked();
            let took = begun.elapsed().as_millis();
            assert!(took < 7_000, "{took}");
            let most = (took / 250 * hosts.len() as u128).min(took / 50);
            assert!(lists as u128 <= most + 2, "{lists} lists in {took} ms");
            assert_eq!(gets, 1);
        }
    }

    /// A list that is under way when the answer is stored may not have it: the authority that
    /// asks then waits for the next.
    #[tokio::test(start_paused = true)]
    async fn only_a_list_begun_after_the_request_says_that_there_is_none() {
        let s = setup();
        s.takes.store(500, Ordering::SeqCst);
        let stranger = Arc::clone(&s);
        let stranger =
            tokio::spawn(async move { stranger.ask(HOST, "a-token-of-a-stranger").await });
        millis(100).await;
        assert_eq!(s.asked(), (1, 0));
        s.stored(TOKEN, "the answer").await;
        assert_eq!(s.ask(HOST, TOKEN).await, the_answer());
        assert_eq!(s.asked(), (2, 1));
        assert_eq!(stranger.await.unwrap(), Answer::None);
    }

    /// The bucket did not answer, or not to the end: that is not taken for "there is none",
    /// and nobody waits for it longer than three seconds.
    #[tokio::test(start_paused = true)]
    async fn a_list_or_a_read_that_failed_is_not_none() {
        for fault in [Fault::Fails(Op::List), Fault::Fails(Op::Get), Fault::Silent] {
            let s = setup();
            s.stored(TOKEN, "the answer").await;
            *s.fault.lock().unwrap() = fault;
            let begun = Instant::now();
            assert_eq!(s.ask(HOST, TOKEN).await, Answer::Later, "{fault:?}");
            if fault != Fault::Fails(Op::Get) {
                let other = s.ask(HOST, "another-token-of-it").await;
                assert_eq!(other, Answer::Later, "{fault:?}");
            }
            assert!(begun.elapsed() <= 2 * WAITS, "{fault:?}");
            *s.fault.lock().unwrap() = Fault::No;
            assert_eq!(s.ask(HOST, TOKEN).await, the_answer(), "{fault:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn more_answers_than_a_name_has_are_an_error() {
        let s = setup();
        for n in 0..MOST {
            s.stored(&format!("an-old-token-of-it-{n}"), "x").await;
        }
        assert_eq!(s.ask(HOST, "another-token-of-it").await, Answer::None);
        s.stored(TOKEN, "the answer").await;
        assert_eq!(s.ask(HOST, TOKEN).await, Answer::Later);
        let e = s.store.challenges(HOST, MOST).await.unwrap_err();
        assert!(e.to_string().contains("more than 1000"), "{e}");
    }

    /// Clients that went away cost nothing more, and leave nothing behind.
    #[tokio::test(start_paused = true)]
    async fn who_goes_away_is_forgotten() {
        let s = setup();
        assert_eq!(s.ask(HOST, "a-token-of-a-stranger").await, Answer::None);
        for n in 0..100 {
            let token = format!("a-token-of-stranger-{n}");
            let asks = tokio::time::timeout(Duration::from_millis(1), s.ask(HOST, &token));
            assert!(asks.await.is_err());
        }
        millis(1_000).await;
        assert_eq!(s.asked(), (1, 0));
        let known = s.challenges.0.known();
        assert!(known.turns.is_empty() && !known.giving);
        let of = &known.hosts[HOST];
        assert!(of.wanted.is_empty() && of.ended.is_none());
    }
}

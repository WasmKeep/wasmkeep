//! What a certificate authority is answered that checks a name on port 80 (RFC 8555, section
//! 8.3), for the names whose certificates are ordered here ([`super::ordering`]).
//!
//! Whichever node is asked, the answer is in the bucket. Anybody can ask, so what that costs
//! is bounded: [`READS`] GETs a second for the process, [`READS_FOR_ONE`] for one address.
//! Who asks for more waits, and is told to come again after [`WAITS`]. No request does more
//! than read one object by its exact name.
//!
//! What was read is remembered for [`REMEMBERED`], also that there was none. That cannot
//! hide an answer that is stored later: the authority draws a token and tells it to the node
//! that ordered, which stores the answer before it says that the name can be checked. Until
//! then nobody else knows the token, and nobody can have asked for it. A read that failed is
//! not remembered.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use super::bucket::{CertificateStore, TlsError};

/// The most reads of the bucket in a second.
const READS: usize = 20;
/// Those of one address: a single stranger does not keep an authority from its answer.
const READS_FOR_ONE: usize = 5;
/// How long who asks for more waits.
const WAITS: Duration = Duration::from_secs(3);
const LOOKS_AGAIN: Duration = Duration::from_millis(100);
const REMEMBERED: Duration = Duration::from_secs(60);
/// More than can be read while one is remembered.
const MOST: usize = 2 * READS * 60;

/// What the bucket has for a token.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    Text(String),
    None,
    /// It is not known: ask again.
    Later,
}

#[derive(Debug, Default)]
pub(super) struct Challenges(Mutex<Known>);

#[derive(Debug, Default)]
struct Known {
    /// By hostname and token.
    answers: HashMap<(String, String), (Instant, Option<String>)>,
    /// When the second began that `reads` is of.
    second: Option<Instant>,
    reads: usize,
    of: HashMap<IpAddr, usize>,
}

impl Known {
    fn answer(&self, key: &(String, String)) -> Option<Answer> {
        let (at, answer) = self.answers.get(key)?;
        let answer = answer.clone().map_or(Answer::None, Answer::Text);
        (at.elapsed() < REMEMBERED).then_some(answer)
    }

    fn may_read(&mut self, from: IpAddr) -> bool {
        if self
            .second
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
        {
            self.second = Some(Instant::now());
            self.reads = 0;
            self.of.clear();
        }
        let of = self.of.get(&from).copied().unwrap_or(0);
        if self.reads >= READS || of >= READS_FOR_ONE {
            return false;
        }
        self.reads += 1;
        self.of.insert(from, of + 1);
        true
    }

    fn remember(&mut self, key: (String, String), answer: Option<String>) {
        if self.answers.len() >= MOST {
            self.answers.retain(|_, (at, _)| at.elapsed() < REMEMBERED);
        }
        if self.answers.len() < MOST {
            self.answers.insert(key, (Instant::now(), answer));
        }
    }
}

impl Challenges {
    /// What `store` has for `token` of `host`, for one who asks from the address `from`.
    pub(super) async fn answer(
        &self,
        store: &CertificateStore,
        host: &str,
        token: &str,
        from: IpAddr,
    ) -> Answer {
        let key = (host.to_owned(), token.to_owned());
        let begun = Instant::now();
        loop {
            {
                let mut known = self.0.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(answer) = known.answer(&key) {
                    return answer;
                }
                if known.may_read(from) {
                    break;
                }
            }
            if begun.elapsed() >= WAITS {
                return Answer::Later;
            }
            tokio::time::sleep(LOOKS_AGAIN).await;
        }
        let read = tokio::time::timeout(super::FIRST_LOOK, store.challenge(host, token)).await;
        let answer = match read {
            Ok(Ok(answer)) => answer,
            // No token: nothing was read.
            Ok(Err(TlsError::BadName(_))) => return Answer::None,
            Ok(Err(e)) => {
                tracing::warn!(host, "a challenge's answer could not be read: {e}");
                return Answer::Later;
            }
            Err(_) => return Answer::Later,
        };
        let mut known = self.0.lock().unwrap_or_else(|p| p.into_inner());
        known.remember(key, answer.clone());
        answer.map_or(Answer::None, Answer::Text)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::super::hooked_bucket::{Op, Shared, When, lost};
    use super::*;

    const HOST: &str = "shop.test";

    struct Setup {
        shared: Arc<Shared>,
        store: CertificateStore,
        gets: Arc<AtomicUsize>,
        down: Arc<AtomicBool>,
        challenges: Challenges,
    }

    fn setup() -> Setup {
        let shared = Shared::new(0);
        let (gets, down) = (Arc::<AtomicUsize>::default(), Arc::<AtomicBool>::default());
        let (count, is_down) = (Arc::clone(&gets), Arc::clone(&down));
        let bucket = shared.hooked(move |op, _, when| {
            assert_eq!(op, Op::Get, "a request does nothing but read");
            if when == When::Before {
                count.fetch_add(1, Ordering::SeqCst);
            }
            let down = is_down.load(Ordering::SeqCst);
            Box::pin(std::future::ready(if down { Err(lost()) } else { Ok(()) }))
        });
        Setup {
            store: CertificateStore::new(bucket, "p", "acme", "shop", vec![]),
            shared,
            gets,
            down,
            challenges: Challenges::default(),
        }
    }

    impl Setup {
        async fn ask(&self, token: &str, from: u32) -> Answer {
            let from = IpAddr::V4(from.into());
            self.challenges.answer(&self.store, HOST, token, from).await
        }

        async fn stored(&self, token: &str, answer: &str) {
            let by = CertificateStore::new(self.shared.plain(), "p", "acme", "shop", vec![]);
            assert!(by.create_challenge(HOST, token, answer).await.unwrap());
        }

        fn gets(&self) -> usize {
            self.gets.load(Ordering::SeqCst)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_read_once_and_a_token_without_one_too() {
        let s = setup();
        let there = "a-token-of-the-authority";
        s.stored(there, "the answer").await;
        for from in 0..10 {
            assert_eq!(s.ask(there, from).await, Answer::Text("the answer".into()));
            assert_eq!(s.ask("another-token-of-it", from).await, Answer::None);
        }
        assert_eq!(s.gets(), 2);
        // What no token is, is not looked for.
        for odd in [
            "",
            "short",
            "../../../secrets/current",
            "a token of a guest",
            "a%2f..",
        ] {
            assert_eq!(s.ask(odd, 1).await, Answer::None);
        }
        assert_eq!(s.ask(&"x".repeat(129), 1).await, Answer::None);
        assert_eq!(s.gets(), 2);
    }

    /// The bucket did not answer: that is not taken for "there is none".
    #[tokio::test(start_paused = true)]
    async fn a_read_that_failed_is_not_remembered() {
        let s = setup();
        let token = "a-token-of-the-authority";
        s.stored(token, "the answer").await;
        s.down.store(true, Ordering::SeqCst);
        assert_eq!(s.ask(token, 1).await, Answer::Later);
        s.down.store(false, Ordering::SeqCst);
        assert_eq!(s.ask(token, 1).await, Answer::Text("the answer".into()));
    }

    /// 10,000 strangers with a token each cost twenty reads a second and no more; and one
    /// address alone does not keep the others out.
    #[tokio::test(start_paused = true)]
    async fn strangers_cost_a_bounded_number_of_reads() {
        let s = Arc::new(setup());
        let begun = Instant::now();
        let mut asking = tokio::task::JoinSet::new();
        for n in 0..10_000u32 {
            let s = Arc::clone(&s);
            asking.spawn(async move { s.ask(&format!("a-token-of-stranger-{n}"), n).await });
        }
        let mut later = 0;
        while let Some(answer) = asking.join_next().await {
            later += usize::from(answer.unwrap() == Answer::Later);
        }
        assert!(begun.elapsed() < Duration::from_secs(4));
        assert!(s.gets() <= 5 * READS, "{}", s.gets());
        assert_eq!(later, 10_000 - s.gets());

        let s = Arc::new(setup());
        s.stored("a-token-of-the-authority", "the answer").await;
        let mut flood = tokio::task::JoinSet::new();
        for n in 0..1_000 {
            let s = Arc::clone(&s);
            flood.spawn(async move { s.ask(&format!("a-token-of-stranger-{n}"), 7).await });
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let begun = Instant::now();
        let answer = s.ask("a-token-of-the-authority", 8).await;
        assert_eq!(answer, Answer::Text("the answer".into()));
        assert!(begun.elapsed() < Duration::from_millis(10));
    }

    #[test]
    fn what_is_remembered_is_bounded() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut known = Known::default();
            for n in 0..3 * MOST {
                known.remember((HOST.into(), n.to_string()), None);
            }
            assert_eq!(known.answers.len(), MOST);
            tokio::time::advance(REMEMBERED).await;
            known.remember((HOST.into(), "new".into()), None);
            assert_eq!(known.answers.len(), 1);
        });
    }
}

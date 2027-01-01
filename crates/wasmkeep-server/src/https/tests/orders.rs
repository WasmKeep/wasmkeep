//! Certificates ordered at the made-up authority, by nodes that share a bucket. The time is
//! the test's: days pass at once.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use instant_acme::{BodyWrapper, BytesResponse, Error, HttpClient};
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use tokio::sync::Notify;

use super::acme::{Authority as MadeUp, Fault, Issues, Step};
use super::bucket::{Account, Attempt, Certificate, CertificateStore, Order, PrivateKey};
use super::hooked_bucket::{Op, Shared, When, lost};
use super::ordering::{Ask, Authority, Look, Orders, Outcome};
use super::*;
use crate::secrets::SecretsKey;

mod by_hand;
mod keeping;

const HOST: &str = "shop.test";
/// That of Let's Encrypt for trials.
const STAGING: &str = "https://acme-staging-v02.api.letsencrypt.org/directory";
const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// Where a node is held, or what it does not hear: each request, to the bucket and to the
/// authority, counts twice, before it is done and after.
#[derive(Default)]
struct Gate {
    passed: AtomicUsize,
    /// Held there, until `go`.
    stop: Option<usize>,
    /// Fails there, and goes on.
    fail: Option<usize>,
    down: AtomicBool,
    reached: Notify,
    go: Notify,
    /// What was sent to the authority, and what it said.
    traffic: Mutex<Vec<Vec<u8>>>,
}

impl Gate {
    fn stop(at: usize) -> Arc<Self> {
        Arc::new(Self {
            stop: Some(at),
            ..Self::default()
        })
    }

    fn fail(at: usize) -> Arc<Self> {
        Arc::new(Self {
            fail: Some(at),
            ..Self::default()
        })
    }

    /// `false`: the request, or its answer, is lost.
    async fn pass(&self) -> bool {
        let n = self.passed.fetch_add(1, Ordering::SeqCst);
        if self.stop == Some(n) {
            self.reached.notify_one();
            self.go.notified().await;
        }
        self.fail != Some(n)
    }
}

struct Client {
    at: MadeUp,
    gate: Arc<Gate>,
}

impl HttpClient for Client {
    fn request(
        &self,
        req: http::Request<BodyWrapper<bytes::Bytes>>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<BytesResponse, Error>> + Send>> {
        let (http, gate) = (self.at.http(), Arc::clone(&self.gate));
        let lost = || Error::Other("no answer".into());
        Box::pin(async move {
            use http_body_util::BodyExt as _;
            let (parts, body) = req.into_parts();
            let sent = body.collect().await.unwrap().to_bytes().to_vec();
            gate.traffic.lock().unwrap().push(sent.clone());
            if !gate.pass().await {
                return Err(lost());
            }
            let said = http.request(http::Request::from_parts(parts, sent.into()));
            let mut said = said.await?;
            let body = said.body.into_bytes().await.unwrap();
            gate.traffic.lock().unwrap().push(body.to_vec());
            said.body = Box::new(body);
            if !gate.pass().await {
                return Err(lost());
            }
            Ok(said)
        })
    }
}

/// A bucket and an authority.
struct World {
    bucket: Arc<Shared>,
    at: MadeUp,
    key: SecretsKey,
    /// Port 80 of the name leads to a node.
    leads_here: Arc<AtomicBool>,
}

fn directory() -> String {
    MadeUp::directory()
}

impl World {
    fn new() -> Self {
        Self::ahead(0)
    }

    /// The clocks of the two are ahead of this machine's by so many seconds.
    fn ahead(ahead: i64) -> Self {
        let bucket = Shared::new(ahead);
        let key = SecretsKey::generate().unwrap();
        let leads_here = Arc::new(AtomicBool::new(true));
        let at = Self::authority(&bucket, &key, &leads_here);
        Self {
            bucket,
            at,
            key,
            leads_here,
        }
    }

    fn authority(bucket: &Arc<Shared>, key: &SecretsKey, leads: &Arc<AtomicBool>) -> MadeUp {
        let (web, leads) = (store_of(&bucket.plain(), key), Arc::clone(leads));
        // As a node on port 80 will: it has it from the bucket, whoever ordered.
        let at = MadeUp::new(move |name, token| {
            let (web, leads) = (web.clone(), leads.load(Ordering::SeqCst));
            Box::pin(async move {
                web.challenge(&name, &token)
                    .await
                    .unwrap()
                    .filter(|_| leads)
            })
        });
        let clock = Arc::clone(bucket);
        at.by_clock(move || clock.now());
        // It has nothing to say of renewals unless a test says so.
        at.behave(|b| b.retry_after = None);
        at
    }

    /// Another authority, in the same world.
    fn another(&self, directory: &str) -> MadeUp {
        let at = Self::authority(&self.bucket, &self.key, &self.leads_here);
        at.found_at(directory.strip_suffix("/directory").unwrap())
    }

    /// A node whose settings name the authority `at`, at `directory`.
    fn node_of(&self, name: &str, at: &MadeUp, directory: &str) -> Orders {
        let gate = Arc::default();
        let client = Client {
            at: at.clone(),
            gate: Arc::clone(&gate),
        };
        let authority = Authority {
            directory: directory.to_owned(),
            contact: None,
            terms_agreed: true,
        };
        let ask: Ask = Arc::new(|_| Box::pin(async { Err("not reached".into()) }));
        let (store, key) = (self.store(), self.key.clone());
        Orders::new(store, HOST, name, key, authority, Arc::new(client), ask).unwrap()
    }

    fn store(&self) -> CertificateStore {
        store_of(&self.bucket.plain(), &self.key)
    }

    fn node(&self, name: &str) -> Orders {
        self.gated(name, &Arc::default())
    }

    fn gated(&self, name: &str, gate: &Arc<Gate>) -> Orders {
        self.gated_for(HOST, name, gate)
    }

    fn gated_for(&self, host: &'static str, name: &str, gate: &Arc<Gate>) -> Orders {
        let of = Arc::clone(gate);
        let bucket = self.bucket.hooked(move |_, _, _| {
            let gate = Arc::clone(&of);
            async move {
                let heard = gate.pass().await && !gate.down.load(Ordering::SeqCst);
                if heard { Ok(()) } else { Err(lost()) }
            }
            .boxed()
        });
        self.asking_by_for(host, name, &bucket, gate, self.ask(host))
    }

    /// As a node asks port 80 of `host`.
    fn ask(&self, host: &'static str) -> Ask {
        let leads = Arc::clone(&self.leads_here);
        let web = self.store();
        Arc::new(move |url| -> BoxFuture<'static, _> {
            let (web, leads) = (web.clone(), leads.load(Ordering::SeqCst));
            async move {
                let (_, token) = url.rsplit_once('/').unwrap();
                let said = web.challenge(host, token).await.unwrap();
                let said = said.filter(|_| leads);
                Ok(said.map_or((404, "gone".into()), |text| (200, text)))
            }
            .boxed()
        })
    }

    fn asking_by(
        &self,
        name: &str,
        bucket: &Arc<dyn ObjectStore>,
        gate: &Arc<Gate>,
        ask: Ask,
    ) -> Orders {
        self.asking_by_for(HOST, name, bucket, gate, ask)
    }

    fn asking_by_for(
        &self,
        host: &str,
        name: &str,
        bucket: &Arc<dyn ObjectStore>,
        gate: &Arc<Gate>,
        ask: Ask,
    ) -> Orders {
        let client = Arc::new(Client {
            at: self.at.clone(),
            gate: Arc::clone(gate),
        });
        let authority = Authority {
            directory: directory(),
            contact: Some("mailto:ops@shop.test".into()),
            terms_agreed: true,
        };
        let store = store_of(bucket, &self.key);
        Orders::new(store, host, name, self.key.clone(), authority, client, ask).unwrap()
    }

    async fn order(&self) -> Order {
        self.store().order(HOST).await.unwrap().unwrap().0
    }

    /// The certificate that is current, and its number, if it is good now.
    async fn served(&self) -> Option<(u64, Loaded)> {
        let store = self.store();
        let (seq, _) = store.current(HOST).await.unwrap()?;
        let certificate = store.certificate(HOST, seq).await.ok()?;
        let now = u64::try_from(self.bucket.now()).unwrap() * 1_000;
        let good = followed::good(&certificate, HOST, now).ok()?;
        Some((seq, good))
    }

    /// How many certificates of [`HOST`] there are up to the one that was ordered. Their
    /// numbers follow the clock.
    async fn place(&self, outcome: Outcome) -> usize {
        self.place_of(HOST, outcome).await
    }

    async fn place_of(&self, host: &str, outcome: Outcome) -> usize {
        let Outcome::Ordered(seq) = outcome else {
            panic!("{outcome:?}");
        };
        let last = format!("cert/{seq:016x}");
        let names = self.names_of(host).await;
        assert!(names.contains(&last), "{last} of {names:?}");
        let certs = names.iter().filter(|n| n.starts_with("cert/"));
        certs.filter(|n| **n <= last).count()
    }

    async fn served_place(&self) -> usize {
        let (seq, _) = self.served().await.unwrap();
        self.place(Outcome::Ordered(seq)).await
    }

    async fn names(&self) -> Vec<String> {
        self.names_of(HOST).await
    }

    async fn names_of(&self, host: &str) -> Vec<String> {
        use futures_util::TryStreamExt as _;
        let store = self.bucket.plain();
        let under = StorePath::from(format!("p/apps/acme/shop/tls/{host}"));
        let all: Vec<_> = store.list(Some(&under)).try_collect().await.unwrap();
        let name = |m: &object_store::ObjectMeta| {
            let name = m.location.as_ref().strip_prefix(under.as_ref()).unwrap();
            name[1..].to_owned()
        };
        let mut names: Vec<_> = all.iter().map(name).collect();
        names.sort();
        names
    }

    /// One certificate was ordered with one account, it is served, and nothing is left under
    /// way.
    async fn is_well(&self, what: &str) {
        assert!(self.served().await.is_some(), "{what}");
        assert_eq!(self.at.accounts(), 1, "{what}");
        assert_eq!(self.at.issued().len(), 1, "{what}");
        assert_eq!(self.at.failed_checks(), 0, "{what}");
        let order = self.order().await;
        assert_eq!((&order.claim, &order.attempt), (&None, &None), "{what}");
        assert_eq!((order.failures, order.asked.len()), (0, 1), "{what}");
        // Of the attempt nothing is left but the answer, for a while.
        let left = self.names().await;
        assert!(
            !left.iter().any(|n| n.starts_with("key/")),
            "{what}: {left:?}"
        );
    }
}

fn store_of(bucket: &Arc<dyn ObjectStore>, key: &SecretsKey) -> CertificateStore {
    CertificateStore::new(Arc::clone(bucket), "p", "acme", "shop", vec![key.clone()])
}

async fn seconds(n: i64) {
    tokio::time::sleep(Duration::from_secs(n.try_into().unwrap())).await;
}

/// Looks as often as `node` says to, for `time` seconds.
async fn looks_for(node: &Orders, time: i64) -> Vec<Look> {
    let end = tokio::time::Instant::now() + Duration::from_secs(time.try_into().unwrap());
    let mut looks = Vec::new();
    while tokio::time::Instant::now() < end {
        let look = node.look().await;
        let again = look.again;
        looks.push(look);
        tokio::time::sleep(again).await;
    }
    looks
}

/// Looks until there is a good certificate, and once more, within a day.
async fn looks_until_served(world: &World, node: &Orders, what: &str) {
    let begun = tokio::time::Instant::now();
    loop {
        let look = node.look().await;
        if look.outcome == Outcome::NotDue {
            return;
        }
        let served = world.served().await.is_some();
        assert!(
            begun.elapsed() < Duration::from_secs(86_400),
            "{what}: {look:?} {served}"
        );
        tokio::time::sleep(look.again).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_certificate_is_ordered_kept_and_served() {
    let world = World::new();
    let node = world.node("a");
    let look = node.look().await;
    assert_eq!(world.place(look.outcome).await, 1);
    world.is_well("first").await;
    for step in Step::ALL {
        let most = match step {
            // To register, and the contact.
            Step::Account => 2,
            Step::Order | Step::Nonce => 4,
            Step::Renewal => 0,
            _ => 1,
        };
        assert!(world.at.asked(step) <= most, "{step:?}");
    }
    let order = world.order().await;
    let hour = u64::try_from(HOUR).unwrap() * 1_000;
    let from = order.not_before_ms - order.asked[0].at_ms;
    assert!((12 * hour..13 * hour).contains(&from), "{from}");
    // Another node, and this one started anew, find it.
    for name in ["b", "a"] {
        assert_eq!(world.node(name).look().await.outcome, Outcome::NotDue);
    }
    assert_eq!(world.at.asked(Step::NewOrder), 1);
}

#[tokio::test(start_paused = true)]
async fn nothing_is_asked_before_the_terms_are_agreed_to() {
    let world = World::new();
    let gate = Arc::<Gate>::default();
    let client = Arc::new(Client {
        at: world.at.clone(),
        gate: Arc::clone(&gate),
    });
    let authority = Authority {
        directory: directory(),
        contact: None,
        terms_agreed: false,
    };
    let ask: Ask = Arc::new(|_| Box::pin(async { Err("not asked".into()) }));
    let new = |host: &str, node: &str, authority: &Authority| {
        let (store, key) = (world.store(), world.key.clone());
        let (client, ask) = (Arc::clone(&client), Arc::clone(&ask));
        Orders::new(store, host, node, key, authority.clone(), client, ask)
    };
    let look = new(HOST, "a", &authority).unwrap().look().await;
    assert_eq!(look.outcome, Outcome::NotAgreed);
    assert_eq!(world.at.asked(Step::Directory), 0);
    assert!(world.names().await.is_empty());
    assert!(new("localhost", "a", &authority).is_err());
    assert!(new(HOST, "a node", &authority).is_err());
    for directory in [
        "http://authority.test",
        "https://a b",
        "",
        "https://",
        "https://[",
        "https://:443/directory",
        "https://a.test:port/directory",
    ] {
        let directory = directory.to_owned();
        let other = Authority {
            directory,
            ..authority.clone()
        };
        assert!(new(HOST, "a", &other).is_err());
    }
}

/// Two nodes find no certificate at the same moment: one of them orders.
#[tokio::test(start_paused = true)]
async fn two_nodes_at_once_order_one() {
    let world = World::new();
    // Each has read that there is no order before either writes one.
    let both = Arc::new(tokio::sync::Barrier::new(2));
    let node = |name: &str| {
        let (both, first) = (Arc::clone(&both), Arc::new(AtomicBool::new(true)));
        let bucket = world.bucket.hooked(move |op, at, when| {
            let begins = op == Op::Put && when == When::Before && at.ends_with("/order");
            let waits = begins && first.swap(false, Ordering::SeqCst);
            let both = Arc::clone(&both);
            async move {
                if waits {
                    both.wait().await;
                }
                Ok(())
            }
            .boxed()
        });
        world.asking_by(name, &bucket, &Arc::default(), world.ask(HOST))
    };
    let (a, b) = (node("a"), node("b"));
    let (a, b) = tokio::join!(a.look(), b.look());
    let outcomes = [a.outcome, b.outcome];
    assert!(
        outcomes.iter().any(|o| matches!(o, Outcome::Ordered(_))),
        "{outcomes:?}"
    );
    assert!(outcomes.contains(&Outcome::Held), "{outcomes:?}");
    assert_eq!(world.at.orders(), 1);
    world.is_well("two").await;
}

/// The node dies at each request, before it is done and after: another goes on from there
/// once the claim is old, with the same key, and no second certificate.
#[tokio::test(start_paused = true)]
async fn whoever_goes_on_after_a_crash_gets_the_same_certificate() {
    let mut cuts = 0;
    for at in 0.. {
        let world = World::new();
        let gate = Gate::stop(at);
        let a = world.gated("a", &gate);
        let ended = tokio::select! {
            look = a.look() => Some(look),
            () = gate.reached.notified() => None,
        };
        if let Some(look) = ended {
            assert_eq!(world.place(look.outcome).await, 1);
            break;
        }
        cuts += 1;
        let b = world.node("b");
        looks_until_served(&world, &b, &format!("cut at {at}")).await;
        world.is_well(&format!("cut at {at}")).await;
    }
    assert!(cuts > 60, "{cuts}");
}

/// The same node started anew does not wait for the claim of its own process that died: it
/// goes on a minute after that, wherever it was cut off.
#[tokio::test(start_paused = true)]
async fn a_node_goes_on_soon_after_it_was_restarted() {
    for at in 0.. {
        let what = format!("cut at {at}");
        let world = World::new();
        let gate = Gate::stop(at);
        let first = world.gated("a", &gate);
        tokio::select! {
            _ = first.look() => break,
            () = gate.reached.notified() => {}
        }
        let begun = tokio::time::Instant::now();
        looks_until_served(&world, &world.node("a"), &what).await;
        let took = begun.elapsed();
        assert!(took < Duration::from_secs(3 * 60), "{what}: {took:?}");
        world.is_well(&what).await;
    }
}

/// A process that dies at each attempt, and is started again after 10 seconds, goes on early
/// once. Then it waits as any other node does.
#[tokio::test(start_paused = true)]
async fn a_node_that_dies_again_and_again_does_not_hammer_the_authority() {
    let world = World::new();
    // At the authority, with the order under way: each attempt sends the same again.
    world.at.behave(|b| b.processing = 1_000);
    let begun = tokio::time::Instant::now();
    let mut claims = Vec::new();
    while begun.elapsed() < Duration::from_secs(2 * 3_600) {
        let node = world.node("a");
        // It dies 20 s after its start.
        let _ = tokio::time::timeout(Duration::from_secs(20), node.look()).await;
        let claim = world.order().await.claim.unwrap();
        if claims.last() != Some(&claim.at_ms) {
            claims.push(claim.at_ms);
        }
        seconds(10).await;
    }
    let gaps: Vec<_> = claims.windows(2).map(|w| (w[1] - w[0]) / 1_000).collect();
    assert!((60..120).contains(&gaps[0]), "{gaps:?}");
    let quarter = 15 * 60;
    assert!(
        gaps[1..]
            .iter()
            .all(|gap| (quarter..quarter + 60).contains(gap)),
        "{gaps:?}"
    );
    assert_eq!((world.at.orders(), world.at.accounts()), (1, 1));
    assert!(gaps.len() > 5, "{gaps:?}");
}

/// The node is held at each request while another takes its claim and ends the order, or the
/// same one started anew; then it wakes. It notices by its own time that it is late; or, if it
/// stood still as a whole, it does not, and what it then sends and writes does no harm.
#[tokio::test(start_paused = true)]
async fn a_node_that_wakes_up_late_does_no_harm() {
    for (still, by) in [(false, "b"), (true, "b"), (false, "a"), (true, "a")] {
        let mut wakes = 0;
        for at in 0.. {
            let what = format!("held at {at}, still: {still}, taken by {by}");
            let world = World::new();
            let gate = Gate::stop(at);
            let mut a = world.gated("a", &gate);
            if still {
                a = a.without_an_end();
            }
            let held = tokio::spawn(async move { a.look().await });
            tokio::select! {
                () = gate.reached.notified() => {}
                () = seconds(HOUR) => {}
            }
            if held.is_finished() {
                break;
            }
            wakes += 1;
            looks_until_served(&world, &world.node(by), &what).await;
            world.is_well(&what).await;
            let (served, _) = world.served().await.unwrap();
            gate.go.notify_one();
            let late = held.await.unwrap().outcome;
            // By its own time it may have ended before the other took over; or it was the
            // one who had it served, and did not hear so.
            let quiet = match late {
                Outcome::Held | Outcome::Lost | Outcome::NotDue | Outcome::Unknown(_) => true,
                Outcome::Ordered(seq) => seq == served,
                _ => false,
            };
            assert!(quiet || !still, "{what}: {late:?}");
            assert_eq!(world.served().await.unwrap().0, served, "{what}");
            // What it left is gone after the next look.
            looks_until_served(&world, &world.node("c"), &what).await;
            world.is_well(&what).await;
        }
        assert!(wakes > 60, "{wakes}");
    }
}

/// The authority does not come to an end: the node does, before its claim may be taken, and
/// goes on with the same order next time.
#[tokio::test(start_paused = true)]
async fn a_node_stops_before_its_claim_can_be_taken() {
    let world = World::new();
    world.at.behave(|b| b.processing = 60);
    let node = world.node("a");
    let begun = tokio::time::Instant::now();
    let other = world.node("b");
    let (look, early) = tokio::join!(node.look(), async {
        seconds(9 * MINUTE).await;
        other.look().await
    });
    assert!(begun.elapsed() < Duration::from_secs(11 * 60));
    assert_eq!(early.outcome, Outcome::Held);
    assert!(matches!(&look.outcome, Outcome::Failed(why) if why.contains("within 600s")));
    let order = world.order().await;
    assert_eq!((order.claim, order.failures), (None, 1));
    assert!(order.attempt.unwrap().asked);
    looks_until_served(&world, &node, "slow").await;
    world.is_well("slow").await;
}

/// The machine stands still for a while, its clocks too: what it then writes has the time of
/// the bucket, by which others judge it.
#[tokio::test(start_paused = true)]
async fn a_claim_has_the_buckets_time_after_the_machine_stood_still() {
    let world = World::new();
    let node = world.node("a");
    world.at.fail(Step::NewOrder, Fault::Refused("malformed"));
    assert!(matches!(node.look().await.outcome, Outcome::Failed(_)));
    seconds(2 * MINUTE).await;
    world.bucket.passes(40 * MINUTE);
    let now = u64::try_from(world.bucket.now()).unwrap() * 1_000;
    let look = node.look();
    tokio::pin!(look);
    let claim = loop {
        tokio::select! {
            biased;
            look = &mut look => panic!("{look:?}"),
            () = tokio::task::yield_now() => {}
        }
        if let Some(claim) = world.order().await.claim {
            break claim;
        }
    };
    assert!(claim.at_ms.abs_diff(now) < 60_000, "{}", now - claim.at_ms);
    assert_eq!(world.place(look.await.outcome).await, 1);
}

/// Each reply of the authority is lost, or never comes, or is an error of its own.
#[tokio::test(start_paused = true)]
async fn a_lost_reply_costs_no_second_certificate() {
    let faults = [
        Fault::ReplyLost,
        Fault::Silence,
        Fault::Refused("serverInternal"),
        Fault::Refused("rateLimited"),
    ];
    for step in Step::ALL {
        for fault in faults {
            let what = format!("{step:?} {fault:?}");
            let world = World::new();
            world.at.fail(step, fault);
            looks_until_served(&world, &world.node("a"), &what).await;
            world.is_well(&what).await;
        }
    }
}

/// So does the bucket: a request is refused, or its answer lost.
#[tokio::test(start_paused = true)]
async fn a_bucket_that_fails_once_costs_no_second_certificate() {
    for at in 0.. {
        let what = format!("fails at {at}");
        let world = World::new();
        let gate = Gate::fail(at);
        looks_until_served(&world, &world.gated("a", &gate), &what).await;
        world.is_well(&what).await;
        if gate.passed.load(Ordering::SeqCst) <= at {
            break;
        }
    }
}

/// The most that are within `time` seconds of each other.
fn most_within(all: &[i64], time: i64) -> usize {
    let from = |first: &i64| {
        all.iter()
            .filter(|at| (*first..*first + time).contains(at))
            .count()
    };
    all.iter().map(from).max().unwrap_or(0)
}

/// The name leads elsewhere for eight days, and the node is another one at each look.
#[tokio::test(start_paused = true)]
async fn failed_checks_stay_under_what_an_authority_allows() {
    let world = World::new();
    world.leads_here.store(false, Ordering::SeqCst);
    let begun = world.bucket.now();
    let mut looks = Vec::new();
    let mut attempts = BTreeSet::new();
    while world.bucket.now() < begun + 8 * DAY {
        let node = world.node(&format!("node-{}", looks.len()));
        let look = node.look().await;
        if let Some(attempt) = world.order().await.attempt {
            attempts.insert(attempt.id);
        }
        looks.push(look.clone());
        // Sooner than it says too.
        tokio::time::sleep(look.again / 3).await;
    }
    assert!(attempts.is_empty(), "{attempts:?}");
    let failed = world.at.failed_at();
    assert!(most_within(&failed, HOUR) <= 3, "{failed:?}");
    let gaps: Vec<_> = failed.windows(2).map(|w| w[1] - w[0]).collect();
    for (gap, want) in gaps
        .iter()
        .zip([MINUTE, 10 * MINUTE, 100 * MINUTE, DAY, DAY])
    {
        assert!((want..want + want / 2 + MINUTE).contains(gap), "{gaps:?}");
    }
    assert!((10..=12).contains(&failed.len()), "{failed:?}");
    assert!(world.at.issued().is_empty());
    let order = world.order().await;
    let why = order.why.unwrap();
    for part in [
        "the answer was not there",
        "asked from here, port 80 of shop.test answered 404",
    ] {
        assert!(why.contains(part), "{why}");
    }
    let told = looks
        .iter()
        .any(|l| matches!(&l.outcome, Outcome::Failed(said) if *said == why));
    assert!(told);

    world.leads_here.store(true, Ordering::SeqCst);
    looks_for(&world.node("a"), 2 * DAY).await;
    assert!(world.served().await.is_some());
    assert_eq!(world.order().await.failures, 0);
}

/// The same while nodes die, each at the same request of its look, wherever that is: the
/// check was asked for, and nobody wrote that it failed.
#[tokio::test(start_paused = true)]
async fn nodes_that_die_have_no_more_checks_fail_than_an_authority_allows() {
    let mut most = 0;
    for at in 0.. {
        let mut died = 0;
        // Each of them, or every second one.
        for every in [1, 2] {
            let world = World::new();
            world.leads_here.store(false, Ordering::SeqCst);
            let begun = world.bucket.now();
            for n in 0.. {
                if world.bucket.now() >= begun + 5 * HOUR {
                    break;
                }
                let gate = if n % every == 0 {
                    Gate::stop(at)
                } else {
                    Arc::default()
                };
                let node = world.gated(&format!("node-{n}"), &gate);
                let again = tokio::select! {
                    look = node.look() => look.again,
                    () = gate.reached.notified() => {
                        died += 1;
                        Duration::from_secs(60)
                    }
                };
                tokio::time::sleep(again).await;
            }
            let failed = world.at.failed_at();
            assert!(most_within(&failed, HOUR) <= 5, "{at} {every}: {failed:?}");
            most = most.max(most_within(&failed, HOUR));
        }
        if died == 0 {
            assert!(at > 40, "{at}");
            break;
        }
    }
    assert!(most >= 3, "{most}");
}

/// What the authority issues is of no use, each time: a good pair is not replaced, none of
/// these is kept, and not more than three are asked for in any seven days.
#[tokio::test(start_paused = true)]
async fn bad_certificates_are_not_taken_nor_asked_for_again_and_again() {
    for (issues, why) in [
        (Issues::OtherKey, "not the key of"),
        (Issues::OtherName, "not for shop.test"),
        (Issues::Expired, "it has expired"),
        (Issues::HalfOfIt, "not whole"),
    ] {
        let world = World::new();
        world.at.behave(|b| b.lifetime = 20 * DAY);
        looks_until_served(&world, &world.node("a"), "first").await;
        world.at.behave(|b| b.issues = issues);
        let begun = world.bucket.now();
        let mut n = 0;
        while world.bucket.now() < begun + 19 * DAY {
            let again = world.node(&format!("node-{n}")).look().await.again;
            assert_eq!(world.served_place().await, 1, "{issues:?}");
            n += 1;
            tokio::time::sleep(again).await;
        }
        let order = world.order().await;
        assert!(order.why.as_ref().unwrap().contains(why), "{order:?}");
        let certs = |names: &[String]| names.iter().filter(|n| n.starts_with("cert/")).count();
        assert_eq!(certs(&world.names().await), 1);
        let at: Vec<_> = world.at.issued()[1..].iter().map(|i| i.at).collect();
        assert_eq!(most_within(&at, 7 * DAY), 3, "{issues:?}: {at:?}");
        world.at.behave(|b| b.issues = Issues::Good);
        looks_for(&world.node("a"), 8 * DAY).await;
        assert!(world.served().await.unwrap().0 > 1);
    }
}

/// The settings name another authority than before, as from a trial to the real one.
#[tokio::test(start_paused = true)]
async fn another_authority_begins_anew_and_the_old_certificate_is_served_on() {
    let world = World::new();
    // As it is after an attempt at the other one, and one more that did not end.
    let store = world.store();
    let (chain, key) = made(&[HOST], (-1, 80));
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap();
    let key = PrivateKey::new(Zeroizing::new(key.secret_der().to_vec()));
    let certificate = Certificate {
        directory: STAGING.into(),
        chain,
        key: key.clone(),
    };
    let seq = store
        .add_certificate(&world.key, HOST, &certificate, 0)
        .await
        .unwrap();
    store.make_current(HOST, seq, None).await.unwrap().unwrap();
    let theirs = Account {
        directory: STAGING.into(),
        key,
    };
    store
        .write_account(&world.key, &theirs, None)
        .await
        .unwrap()
        .unwrap();
    let now = u64::try_from(world.bucket.now()).unwrap() * 1_000;
    let order = Order {
        attempt: Some(Attempt {
            id: "a1".into(),
            directory: STAGING.into(),
            address: Some("https://acme-staging-v02.api.letsencrypt.org/order/1".into()),
            asked: true,
        }),
        not_before_ms: now + DAY_MS / 2,
        asked: [now - DAY_MS, now - 1_000, now]
            .map(|at_ms| bucket::Asked {
                at_ms,
                directory: STAGING.into(),
            })
            .into(),
        ..Order::default()
    };
    store
        .write_order(HOST, &order, None)
        .await
        .unwrap()
        .unwrap();

    let gate = Gate::stop(60);
    let node = world.gated("a", &gate);
    let look = node.look();
    tokio::pin!(look);
    tokio::select! {
        look = &mut look => panic!("{look:?}"),
        () = gate.reached.notified() => {}
    }
    assert_eq!(world.served_place().await, 1);
    gate.go.notify_one();
    assert_eq!(world.place(look.await.outcome).await, 2);
    assert_eq!(world.served_place().await, 2);
    let (account, _) = world.store().account().await.unwrap().unwrap();
    assert_eq!(account.directory, directory());
    assert_eq!(
        world
            .store()
            .certificate(HOST, world.served().await.unwrap().0)
            .await
            .unwrap()
            .directory,
        directory()
    );
    assert_eq!(world.at.issued()[0].replaces, None);
    // Those of the other count for the other.
    assert_eq!(world.order().await.asked.len(), 4);
}

const DAY_MS: u64 = 86_400_000;

/// While a setting changes from node to node, two nodes are told of two authorities: they
/// do not take turns. Each looks each minute, sooner than it says.
#[tokio::test(start_paused = true)]
async fn two_nodes_told_of_two_authorities_come_to_an_end() {
    const OTHER: &str = "https://ca.other.test/directory";
    let ours = directory();
    for (first, second, most, ends) in [
        (STAGING, ours.as_str(), 2, Some(ours.as_str())),
        (ours.as_str(), STAGING, 1, Some(ours.as_str())),
        // Two real ones: whoever was first, until it is due.
        (OTHER, ours.as_str(), 1, None),
        (ours.as_str(), OTHER, 1, None),
    ] {
        let what = format!("{first}, then {second}");
        let world = World::new();
        let authority = |directory: &str| world.another(directory);
        let all = [first, second].map(|d| (authority(d), d));
        let nodes =
            [("a", &all[0]), ("b", &all[1])].map(|(name, (at, d))| world.node_of(name, at, d));
        for _ in 0..8 * DAY / (2 * MINUTE) {
            for node in &nodes {
                node.look().await;
                seconds(MINUTE).await;
            }
        }
        let issued: usize = all.iter().map(|(at, _)| at.issued().len()).sum();
        assert_eq!(issued, most, "{what}");
        let (seq, _) = world.served().await.unwrap();
        let of = world.store().certificate(HOST, seq).await.unwrap();
        assert_eq!(of.directory, ends.unwrap_or(first), "{what}");
        let accounts: usize = all.iter().map(|(at, _)| at.accounts()).sum();
        assert_eq!(accounts, most, "{what}");
    }
}

/// A node set to try things out leaves a real certificate as it is, also when that has ended;
/// and says so once, with what to do. Set to another real one, it renews there, in time.
#[tokio::test(start_paused = true)]
async fn a_real_certificate_is_not_replaced_by_one_of_a_trial() {
    let logs = Logs::default();
    let _guard = logs.catch();
    let world = World::new();
    looks_until_served(&world, &world.node("a"), "real").await;
    let trial = world.another(STAGING);
    let node = world.node_of("b", &trial, STAGING);
    for look in looks_for(&node, 120 * DAY).await {
        assert_eq!(look.outcome, Outcome::NotDue);
    }
    assert_eq!(trial.asked(Step::Directory), 0);
    let said = logs.text();
    assert_eq!(said.matches("is for trials").count(), 1, "{said}");
    assert!(said.contains(STAGING) && said.contains(&directory()));

    let world = World::new();
    looks_until_served(&world, &world.node("a"), "real").await;
    const OTHER: &str = "https://ca.other.test/directory";
    let other = world.another(OTHER);
    let node = world.node_of("b", &other, OTHER);
    looks_for(&node, 58 * DAY).await;
    assert_eq!(other.asked(Step::Directory), 0);
    looks_for(&node, 3 * DAY).await;
    assert_eq!((world.at.issued().len(), other.issued().len()), (1, 1));
    let said = logs.text();
    let replaced = format!("took the place of one of {}", directory());
    assert_eq!(said.matches(&replaced).count(), 1, "{said}");
}

/// A real certificate is due, and its renewal asked for but not there yet: a node that is
/// set to a trial looks in between, and changes nothing of how that stands.
#[tokio::test(start_paused = true)]
async fn a_trial_changes_nothing_of_a_renewal_under_way() {
    let world = World::new();
    let real = world.node("a");
    looks_until_served(&world, &real, "first").await;
    looks_for(&real, 58 * DAY).await;
    for _ in 0..3 {
        world
            .at
            .fail(Step::Finalize, Fault::Refused("serverInternal"));
    }
    let before = loop {
        let look = real.look().await;
        let order = world.order().await;
        if order.failures > 0 {
            break order;
        }
        assert_eq!(look.outcome, Outcome::NotDue);
        seconds(HOUR).await;
    };
    assert!(
        before.attempt.as_ref().is_some_and(|a| a.asked),
        "{before:?}"
    );
    let trial = world.another(STAGING);
    let node = world.node_of("b", &trial, STAGING);
    assert_eq!(node.look().await.outcome, Outcome::NotDue);
    assert_eq!(world.order().await, before);
    looks_for(&real, DAY).await;
    assert_eq!((world.at.issued().len(), world.at.orders()), (2, 2));
}

/// Three were asked for in seven days: the log says until when nothing more is, once.
#[tokio::test(start_paused = true)]
async fn a_full_week_is_told() {
    let logs = Logs::default();
    let _guard = logs.catch();
    let world = World::new();
    world.at.behave(|b| b.issues = Issues::OtherName);
    looks_for(&world.node("a"), 6 * DAY).await;
    let order = world.order().await;
    assert_eq!(order.asked.len(), 3);
    let until = order.asked[0].at_ms + 7 * DAY_MS + DAY_MS / 24;
    let until = utc(i64::try_from(until / 1_000).unwrap());
    let said = logs.text();
    let full = format!("3 certificates in seven days, the next not before {until}");
    assert_eq!(said.matches(&full).count(), 1, "{full} in {said}");
}

/// What an authority says cannot stop the loop that orders: nor what it says of itself, nor
/// how long it would have a node wait, nor a fault that nobody thought of.
#[tokio::test(start_paused = true)]
async fn an_authority_cannot_bring_a_node_down() {
    let logs = Logs::default();
    let _guard = logs.catch();
    let world = World::new();
    world.at.behave(|b| {
        b.order_after = Some(u64::MAX);
        b.retry_after = Some(u64::MAX);
        b.processing = 1;
    });
    looks_until_served(&world, &world.node("a"), "a long wait").await;
    world.is_well("a long wait").await;
    looks_for(&world.node("a"), 2 * DAY).await;
    assert!(world.at.asked(Step::Renewal) > 0);

    for (what, at) in [
        ("newNonce", "https://["),
        ("newAccount", "nowhere"),
        ("newOrder", ""),
        ("renewalInfo", "http://authority.test/renewal"),
    ] {
        let world = World::new();
        world.at.behave(|b| b.misnames = Some((what, at)));
        let look = world.node("a").look().await;
        let Outcome::Failed(why) = look.outcome else {
            panic!("{what}: {look:?}");
        };
        assert!(why.contains(what), "{what}: {why}");
        assert_eq!(world.at.asked(Step::Nonce), 0, "{what}");
    }

    // In an attempt: it is counted, and the next one begins anew.
    let world = World::new();
    world.at.fail(Step::Authorization, Fault::Panic);
    let look = world.node("a").look().await;
    assert!(
        matches!(&look.outcome, Outcome::Failed(why) if why.contains("a fault")),
        "{look:?}"
    );
    let order = world.order().await;
    assert_eq!(
        (order.claim, order.attempt, order.failures),
        (None, None, 1)
    );
    looks_until_served(&world, &world.node("a"), "after a fault").await;
    world.is_well("after a fault").await;
    // And before one: it looks again, in a while.
    world.at.behave(|b| b.retry_after = Some(1));
    seconds(DAY).await;
    world.at.fail(Step::Renewal, Fault::Panic);
    let look = world.node("a").look().await;
    assert!(
        matches!(&look.outcome, Outcome::Unknown(why) if why.contains("a fault")),
        "{look:?}"
    );
    assert!(look.again >= Duration::from_secs(300));
    assert_eq!(world.node("a").look().await.outcome, Outcome::NotDue);
    assert!(logs.text().contains("made up"));
}

/// A request that is refused because it was done before: the order says how it stands.
#[tokio::test(start_paused = true)]
async fn a_refusal_of_what_was_done_ends_nothing() {
    for step in [Step::Challenge, Step::Finalize] {
        let world = World::new();
        world.at.fail(step, Fault::DoneAndRefused("malformed"));
        let look = world.node("a").look().await;
        assert_eq!(world.place(look.outcome).await, 1, "{step:?}");
        world.is_well("refused what was done").await;
    }
    // Refused, and not done.
    for step in [Step::Challenge, Step::Finalize] {
        let world = World::new();
        world.at.fail(step, Fault::Refused("malformed"));
        let look = world.node("a").look().await;
        assert!(matches!(look.outcome, Outcome::Failed(_)), "{step:?}");
        assert_eq!(world.order().await.attempt, None);
    }
}

/// An answer of what stands before the authority, which says no type, is not its own: the
/// attempt goes on.
#[tokio::test(start_paused = true)]
async fn an_error_without_a_type_is_not_a_refusal() {
    for step in [Step::Order, Step::Certificate, Step::Finalize] {
        let world = World::new();
        world.at.behave(|b| b.processing = 1);
        world.at.fail(step, Fault::Untyped(403));
        let look = world.node("a").look().await;
        assert_eq!(world.place(look.outcome).await, 1, "{step:?}");
    }
}

/// The certificate is asked for, and the authority has no time for days: the attempt is not
/// left for another, however often, and what counts for the seven days is the last asking.
#[tokio::test(start_paused = true)]
async fn what_was_asked_for_is_not_left_for_a_passing_failure() {
    let world = World::new();
    // For less than a week: what was asked for before that does not count.
    for _ in 0..24 {
        world
            .at
            .fail(Step::Finalize, Fault::Refused("serverInternal"));
    }
    let node = world.node("a");
    node.look().await;
    let attempt = world.order().await.attempt.unwrap();
    assert!(attempt.asked);
    looks_for(&node, 5 * DAY).await;
    let order = world.order().await;
    assert_eq!(order.attempt.as_ref(), Some(&attempt));
    assert!(order.failures > 4, "{order:?}");
    looks_for(&node, 5 * DAY).await;
    let issued = world.at.issued();
    assert_eq!((issued.len(), world.at.orders()), (1, 1));
    let order = world.order().await;
    assert_eq!(order.asked.len(), 1);
    let counted = i64::try_from(order.asked[0].at_ms / 1_000).unwrap();
    let gap = issued[0].at - counted;
    assert!((-1..60).contains(&gap), "{gap}");
}

/// An order that the authority does not know any more ends the attempt; one that is done
/// and whose key is gone, or another, is given up too. The next has a key and an order of
/// its own.
#[tokio::test(start_paused = true)]
async fn an_order_that_leads_nowhere_is_given_up() {
    for gone in ["order", "key", "another key"] {
        // After the certificate was asked for: the authority is not heard from there on.
        let world = World::new();
        world.at.behave(|b| b.processing = 1);
        for _ in 0..3 {
            world.at.fail(Step::Certificate, Fault::ReplyLost);
        }
        let look = world.node("a").look().await;
        assert!(matches!(look.outcome, Outcome::Failed(_)), "{look:?}");
        let before = world.order().await.attempt.unwrap();
        assert!(before.asked);
        let key = format!("p/apps/acme/shop/tls/{HOST}/key/{}", before.id);
        let (key, store) = (StorePath::from(key), world.bucket.plain());
        if gone == "order" {
            world.at.forget_orders();
        } else {
            store.delete(&key).await.unwrap();
        }
        if gone == "another key" {
            let (_, other) = made(&[HOST], (-1, 90));
            let other = PrivateKeyDer::from_pem_slice(other.as_bytes()).unwrap();
            let other = PrivateKey::new(Zeroizing::new(other.secret_der().to_vec()));
            let made = world.store();
            let made = made.create_order_key(&world.key, HOST, &before.id, &other);
            assert!(made.await.unwrap());
        }
        seconds(MINUTE).await;
        let look = world.node("b").look().await;
        let Outcome::Failed(why) = look.outcome else {
            panic!("{gone}: {look:?}");
        };
        let said = match gone {
            "order" => "for the order under way",
            "key" => "is gone",
            _ => "not the key of",
        };
        assert!(why.contains(said), "{gone}: {why}");
        assert_eq!(world.order().await.attempt, None);
        looks_until_served(&world, &world.node("a"), gone).await;
        assert_eq!(world.at.issued().len(), 2, "{gone}");
        assert_eq!(world.order().await.asked.len(), 2);
    }
}

/// Nothing is asked of the authority while the bucket is down, and the certificate that is
/// served stays; the order that was under way goes on after.
#[tokio::test(start_paused = true)]
async fn a_bucket_that_is_down_for_a_day_orders_nothing() {
    for at in [0, 20, 40, 60] {
        let world = World::new();
        let gate = Gate::stop(at);
        let node = world.gated("a", &gate);
        let look = node.look();
        tokio::pin!(look);
        tokio::select! {
            look = &mut look => panic!("{look:?}"),
            () = gate.reached.notified() => {}
        }
        gate.down.store(true, Ordering::SeqCst);
        gate.go.notify_one();
        let look = look.await;
        assert!(
            matches!(look.outcome, Outcome::Unknown(_)),
            "{at}: {look:?}"
        );
        let asked = || Step::ALL.map(|s| world.at.asked(s));
        let before = asked();
        for look in looks_for(&node, DAY).await {
            assert!(
                matches!(look.outcome, Outcome::Unknown(_)),
                "{at}: {look:?}"
            );
        }
        assert_eq!(asked(), before);
        gate.down.store(false, Ordering::SeqCst);
        looks_until_served(&world, &node, "back").await;
        world.is_well(&format!("down at {at}")).await;
    }
}

/// By its lifetime, whatever that is: with a third of it left, or a half of a short one.
#[tokio::test(start_paused = true)]
async fn a_certificate_is_renewed_in_time_whatever_its_life() {
    for (life, after) in [(90, 60), (45, 30), (6, 3)] {
        let world = World::new();
        world.at.behave(|b| b.lifetime = life * DAY);
        let begun = world.bucket.now();
        while world.bucket.now() < begun + 4 * life * DAY {
            let again = world.node("a").look().await.again;
            assert!(world.served().await.is_some(), "{life}");
            tokio::time::sleep(again).await;
        }
        let at: Vec<_> = world.at.issued().iter().map(|i| i.at).collect();
        for pair in at.windows(2) {
            let gap = pair[1] - pair[0];
            assert!(
                ((after * DAY - 3 * HOUR)..=after * DAY).contains(&gap),
                "{life}: {gap}"
            );
        }
        // Only the last ones are kept.
        let names = world.names().await;
        let certs = names.iter().filter(|n| n.starts_with("cert/")).count();
        assert_eq!(certs, 3, "{names:?}");
        assert_eq!(world.at.failed_checks(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn the_authority_can_name_an_earlier_time() {
    let world = World::new();
    let begun = world.bucket.now();
    world.at.behave(|b| {
        b.window = (begun + 10 * DAY, begun + 12 * DAY);
        b.retry_after = Some(3_600);
    });
    let node = world.node("a");
    looks_for(&node, 5 * DAY).await;
    // It asks to be asked each hour, and is asked twice a day, whoever does.
    let asked = world.at.asked(Step::Renewal);
    assert!((9..=11).contains(&asked), "{asked}");
    let named = world.order().await.renewal.unwrap().at_ms.unwrap();
    let named = i64::try_from(named / 1_000).unwrap();
    assert!((begun + 10 * DAY..=begun + 12 * DAY).contains(&named));
    // What it named holds, also when it says nothing any more.
    world.at.behave(|b| b.retry_after = None);
    looks_for(&world.node("b"), 8 * DAY).await;
    let issued = world.at.issued();
    assert_eq!(issued.len(), 2);
    assert!(
        (named..named + 2 * HOUR).contains(&issued[1].at),
        "{} {named}",
        issued[1].at
    );
    assert_eq!(issued[1].replaces.as_ref(), Some(&issued[0].id));
}

/// One that would have each certificate renewed at once is asked for three a week.
#[tokio::test(start_paused = true)]
async fn an_authority_that_asks_for_too_much_does_not_get_it() {
    let world = World::new();
    world.at.behave(|b| {
        b.window = (0, 1);
        b.retry_after = Some(60);
    });
    looks_for(&world.node("a"), 20 * DAY).await;
    let at: Vec<_> = world.at.issued().iter().map(|i| i.at).collect();
    assert_eq!(most_within(&at, 7 * DAY), 3, "{at:?}");
    assert!(world.served().await.is_some());
}

/// A certificate in place of another whose order was lost: the authority refuses a second
/// one in place of the same, and is asked without that.
#[tokio::test(start_paused = true)]
async fn a_renewal_whose_order_is_lost_is_ordered_plainly() {
    let world = World::new();
    world.at.behave(|b| b.lifetime = 30 * DAY);
    looks_until_served(&world, &world.node("a"), "first").await;
    let first = world.at.issued()[0].id.clone();
    // Another order in its place went well, and nobody here knows of it.
    world
        .at
        .fail(Step::NewOrder, Fault::Refused("alreadyReplaced"));
    looks_for(&world.node("a"), 21 * DAY).await;
    let issued = world.at.issued();
    assert_eq!(issued.len(), 2);
    assert_eq!(
        (issued[1].replaces.as_ref(), issued[0].id == first),
        (None, true)
    );
}

/// The bucket's clock and the authority's are a year from this machine's.
#[tokio::test(start_paused = true)]
async fn the_nodes_own_clock_decides_nothing() {
    for ahead in [365 * DAY, -365 * DAY] {
        let world = World::ahead(ahead);
        looks_until_served(&world, &world.node("a"), "a year off").await;
        world.is_well("a year off").await;
        let looks = looks_for(&world.node("a"), 50 * DAY).await;
        assert!(looks.iter().all(|l| l.outcome == Outcome::NotDue));
        assert_eq!(world.at.issued().len(), 1);
        looks_for(&world.node("a"), 12 * DAY).await;
        assert_eq!(world.at.issued().len(), 2);
    }
}

/// An `order` of a later version, and a certificate under a key that this node does not
/// have: left as they are, and said once.
#[tokio::test(start_paused = true)]
async fn what_this_node_cannot_read_is_left_alone() {
    let logs = Logs::default();
    let _guard = logs.catch();
    for what in ["order", "current"] {
        let world = World::new();
        let store = world.bucket.plain();
        if what == "order" {
            let at = StorePath::from("p/apps/acme/shop/tls/shop.test/order");
            store
                .put(&at, "wasmkeep-tls-order 2\nlater\n".into())
                .await
                .unwrap();
        } else {
            let (chain, key) = made(&[HOST], (-80, 1));
            let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap();
            let theirs = Certificate {
                directory: directory(),
                chain,
                key: PrivateKey::new(Zeroizing::new(key.secret_der().to_vec())),
            };
            let other = SecretsKey::generate().unwrap();
            let seq = world
                .store()
                .add_certificate(&other, HOST, &theirs, 0)
                .await
                .unwrap();
            world
                .store()
                .make_current(HOST, seq, None)
                .await
                .unwrap()
                .unwrap();
        }
        let before = world.names().await;
        let node = world.node("a");
        let looks = looks_for(&node, DAY).await;
        assert!(looks.len() > 20);
        assert!(
            looks
                .iter()
                .all(|l| matches!(l.outcome, Outcome::Unknown(_)))
        );
        assert_eq!(world.at.asked(Step::Directory), 0);
        let mut after = world.names().await;
        if what == "current" {
            // Why is there to be read without a key; and nothing else.
            let order = world.order().await;
            let why = order.why.clone().unwrap();
            assert!(why.contains("/current") || why.contains("/cert/"), "{why}");
            assert!(why.contains("--new-account"), "{why}");
            let only = Order {
                why: order.why.clone(),
                ..Order::default()
            };
            assert_eq!(order, only);
            after.retain(|n| n != "order");
        }
        assert_eq!(after, before);
        assert!(node.failures() > 0, "{what}");
    }
    let said = logs.text();
    assert_eq!(said.matches("nothing is ordered").count(), 2, "{said}");
    assert!(said.contains("Give the node the secrets key"), "{said}");
}

/// Its own port 80 cannot be reached from inside, as in many a network: the authority is
/// asked all the same.
#[tokio::test(start_paused = true)]
async fn a_node_that_does_not_reach_itself_orders_all_the_same() {
    let asks: [Ask; 3] = [
        Arc::new(|_| Box::pin(async { Err("no connection".into()) })),
        Arc::new(|_| Box::pin(async { Ok((200, "a login page".into())) })),
        Arc::new(|_| Box::pin(std::future::pending())),
    ];
    for ask in asks {
        let world = World::new();
        let node = world.asking_by("a", &world.bucket.plain(), &Arc::default(), ask);
        assert_eq!(world.place(node.look().await.outcome).await, 1);
        world.is_well("not reached").await;
    }
}

/// The last three certificates stay, the current one, the key and the record of what is
/// under way, and an answer for a month. A listing that breaks off deletes nothing.
#[tokio::test(start_paused = true)]
async fn only_what_nobody_needs_again_is_deleted() {
    let world = World::new();
    let store = world.store();
    let (chain, key) = made(&[HOST], (-1, 90));
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap();
    let key = PrivateKey::new(Zeroizing::new(key.secret_der().to_vec()));
    let certificate = Certificate {
        directory: directory(),
        chain,
        key: key.clone(),
    };
    for _ in 0..6 {
        store
            .add_certificate(&world.key, HOST, &certificate, 0)
            .await
            .unwrap();
    }
    store.make_current(HOST, 2, None).await.unwrap().unwrap();
    for id in ["ended", "under-way"] {
        assert!(
            store
                .create_order_key(&world.key, HOST, id, &key)
                .await
                .unwrap()
        );
    }
    let order = Order {
        attempt: Some(Attempt {
            id: "under-way".into(),
            directory: directory(),
            address: None,
            asked: false,
        }),
        ..Order::default()
    };
    store
        .write_order(HOST, &order, None)
        .await
        .unwrap()
        .unwrap();
    store
        .create_challenge(HOST, "a-token-of-long-ago", "x")
        .await
        .unwrap();
    seconds(31 * DAY).await;
    store
        .create_challenge(HOST, "a-token-of-the-month", "x")
        .await
        .unwrap();
    seconds(29 * DAY).await;
    let now = || u64::try_from(world.bucket.now()).unwrap() * 1_000;

    let before = world.names().await;
    let deletes = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&deletes);
    let broken = world.bucket.hooked(move |op, _, when| {
        if op == Op::Delete {
            seen.fetch_add(1, Ordering::SeqCst);
        }
        let broken = op == Op::List && when == When::After;
        std::future::ready(if broken { Err(lost()) } else { Ok(()) }).boxed()
    });
    let e = store_of(&broken, &world.key).tidy(HOST, now()).await;
    assert!(e.is_err());
    assert_eq!(
        (world.names().await, deletes.load(Ordering::SeqCst)),
        (before, 0)
    );

    assert_eq!(store.tidy(HOST, now()).await.unwrap(), 4);
    assert_eq!(
        world.names().await,
        [
            "cert/0000000000000002",
            "cert/0000000000000004",
            "cert/0000000000000005",
            "cert/0000000000000006",
            "challenge/a-token-of-the-month",
            "current",
            "key/under-way",
            "order",
        ]
    );
    // The next number is one that was never given.
    let next = store
        .add_certificate(&world.key, HOST, &certificate, 0)
        .await;
    assert_eq!(next.unwrap(), 7);
}

/// An app was deleted with all it had, and one of the same name was made: a DELETE of the
/// first one's certificate that comes late finds no certificate of the second, and a node that
/// serves one never takes the other for the same.
#[tokio::test(start_paused = true)]
async fn an_app_made_again_gives_no_number_a_second_time() {
    let world = World::new();
    let mut last = 0;
    for _ in 0..3 {
        let look = world.node("a").look().await;
        let Outcome::Ordered(seq) = look.outcome else {
            panic!("{look:?}");
        };
        assert!(seq > last, "{seq} after {last}");
        last = seq;
        let store = world.bucket.plain();
        for name in world.names().await {
            let name = format!("p/apps/acme/shop/tls/shop.test/{name}");
            store.delete(&StorePath::from(name)).await.unwrap();
        }
        seconds(MINUTE).await;
    }
}

/// `secret` in `text` as code writes bytes: as they are, in hex, as a list, or in base64 of
/// either alphabet, from each of the three places a group of it begins at.
fn holds(text: &[u8], secret: &[u8]) -> bool {
    use base64::Engine as _;
    use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE_NO_PAD};
    let listed = format!("{secret:?}");
    let listed = listed.trim_matches(['[', ']']);
    let mut ways = vec![
        secret.to_vec(),
        crate::secrets::hex(secret).into_bytes(),
        listed.into(),
    ];
    for from in 0..3 {
        let whole = &secret[from..][..(secret.len() - from) / 3 * 3];
        ways.push(STANDARD_NO_PAD.encode(whole).into());
        ways.push(URL_SAFE_NO_PAD.encode(whole).into());
    }
    ways.iter()
        .any(|way| text.windows(16).any(|w| w == &way[..16]))
}

/// The authority, the log, the errors and the listing of the bucket: none has a private key,
/// neither the account's nor a certificate's, also when things go wrong.
#[tokio::test(start_paused = true)]
async fn no_private_key_leaves_the_node() {
    use base64::Engine as _;
    let logs = Logs::default();
    let _guard = logs.catch();
    let world = World::new();
    let gate = Arc::<Gate>::default();
    let node = world.gated("a", &gate);
    let mut said = format!("{node:?}");
    let bad = [Issues::OtherKey, Issues::HalfOfIt, Issues::Good];
    let mut secrets = Vec::new();
    for issues in bad {
        world.at.behave(|b| b.issues = issues);
        world.at.fail(Step::Finalize, Fault::Refused("badCSR"));
        for look in looks_for(&node, 9 * DAY).await {
            said.push_str(&format!("{look:?}"));
        }
        said.push_str(&format!("{:?}", world.store().order(HOST).await));
    }
    let (seq, _) = world.served().await.unwrap();
    let (account, _) = world.store().account().await.unwrap().unwrap();
    let certificate = world.store().certificate(HOST, seq).await.unwrap();
    for key in [&account.key, &certificate.key] {
        // The private number, in the PKCS#8 of a P-256 key.
        let der = key.der().secret_pkcs8_der().to_vec();
        let at = der.windows(2).position(|w| w == [0x04, 0x20]).unwrap() + 2;
        secrets.push(der[at..at + 32].to_vec());
    }
    said.push_str(&logs.text());
    said.push_str(&world.names().await.join(" "));
    let mut all = std::mem::take(&mut *gate.traffic.lock().unwrap());
    assert!(all.len() > 40);
    // What is signed is in base64 itself.
    for sent in all.clone() {
        let Ok(sent) = serde_json::from_slice::<serde_json::Value>(&sent) else {
            continue;
        };
        for part in ["protected", "payload", "signature"] {
            if let Some(text) = sent[part].as_str() {
                let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
                all.push(engine.decode(text).unwrap());
            }
        }
    }
    all.push(said.into_bytes());
    for secret in secrets {
        assert!(holds(format!("{secret:?}").as_bytes(), &secret));
        for text in &all {
            assert!(!holds(text, &secret), "{}", String::from_utf8_lossy(text));
        }
    }
}

/// The node asks itself with a client of its own: it follows nothing, and reads no more than
/// it needs.
#[tokio::test]
async fn asking_from_here_follows_nothing_and_reads_little() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&asked);
    let mut serving = tokio::task::JoinSet::new();
    serving.spawn(async move {
        loop {
            let (mut to, _) = listener.accept().await.unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
            let mut request = vec![0; 1024];
            let n = to.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..n]).into_owned();
            let reply = if request.starts_with("GET /moved ") {
                "HTTP/1.1 302 Found\r\nLocation: /answer\r\nContent-Length: 0\r\n\r\n".to_owned()
            } else {
                let text = "x".repeat(100_000);
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{text}",
                    text.len()
                )
            };
            let _ = to.write_all(reply.as_bytes()).await;
        }
    });
    let ask = ordering::asking().unwrap();
    let said = ask(format!("http://{at}/moved")).await;
    assert_eq!(said, Ok((302, String::new())));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    let (status, text) = ask(format!("http://{at}/answer")).await.unwrap();
    assert_eq!((status, text.len()), (200, 1024));
    drop(serving);
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = closed.local_addr().unwrap();
    drop(closed);
    let said = ask(format!("http://{at}/")).await;
    assert_eq!(said, Err("no connection".into()));
}

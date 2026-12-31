//! The loop that keeps the certificates of a process's hostnames.

use super::super::keeper::{Keeper, Kept};
use super::*;

const WWW: &str = "www.test";

/// Two hostnames of an app that has no account yet, each ordered by another node, with the
/// one held wherever it can be while the other does all it does: one account, and a
/// certificate each.
#[tokio::test(start_paused = true)]
async fn two_hostnames_at_once_make_one_account() {
    let mut held_somewhere = 0;
    for at in 0.. {
        let world = World::new();
        let gate = Gate::stop(at);
        let (first, second) = (
            world.gated_for(HOST, "a", &gate),
            world.gated_for(WWW, "b", &Arc::default()),
        );
        let first = tokio::spawn(async move { first.look().await });
        tokio::select! {
            () = gate.reached.notified() => held_somewhere += 1,
            () = seconds(HOUR) => {}
        }
        let done = first.is_finished();
        assert_eq!(
            world.place_of(WWW, second.look().await.outcome).await,
            1,
            "{at}"
        );
        gate.go.notify_one();
        assert_eq!(world.place(first.await.unwrap().outcome).await, 1, "{at}");
        assert_eq!(world.at.accounts(), 1, "{at}");
        let issued = world.at.issued();
        let names: BTreeSet<_> = issued.iter().flat_map(|i| i.names.clone()).collect();
        assert_eq!(issued.len(), 2, "{at}");
        assert_eq!(names, [HOST, WWW].map(String::from).into());
        if done {
            break;
        }
    }
    assert!(held_somewhere > 30, "{held_somewhere}");
}

struct Node {
    certificates: Arc<Certificates>,
    turn: Arc<AtomicBool>,
    /// Stopped with this.
    _keeping: tokio::task::JoinSet<()>,
}

impl World {
    /// A node that keeps the certificates of `hosts`, its ports closed yet.
    fn keeps(&self, name: &str, hosts: &[&str], turn: bool) -> Node {
        self.keeps_of(false, name, hosts, turn)
    }

    fn keeps_of(&self, trial: bool, name: &str, hosts: &[&str], turn: bool) -> Node {
        let hosts: Vec<String> = hosts.iter().map(|h| (*h).to_owned()).collect();
        let followed = hosts.iter().map(|h| (self.store(), h.clone()));
        let certificates = Certificates::load_and_follow(vec![], vec![], followed.collect());
        let certificates = Arc::new(certificates.unwrap());
        let authority = Authority {
            directory: directory(),
            contact: None,
            terms_agreed: true,
        };
        let client = Arc::new(Client {
            at: self.at.clone(),
            gate: Arc::default(),
        });
        let keeper = Keeper::asking_by(authority, client, self.ask(HOST));
        let app = Kept {
            store: self.store(),
            hosts,
            key: self.key.clone(),
        };
        let turn = Arc::new(AtomicBool::new(turn));
        let mine = Arc::clone(&turn);
        let mut keeping = tokio::task::JoinSet::new();
        keeping.spawn(Arc::new(keeper).keep(
            Arc::clone(&certificates),
            app,
            name.to_owned(),
            trial,
            move || mine.load(Ordering::SeqCst),
        ));
        Node {
            certificates,
            turn,
            _keeping: keeping,
        }
    }
}

impl Node {
    /// Opens the ports.
    fn listens(&mut self) {
        self._keeping.spawn(Arc::clone(&self.certificates).follow());
    }
}

#[tokio::test(start_paused = true)]
async fn it_orders_once_the_ports_listen_and_serves_at_once() {
    let logs = Logs::default();
    let _guard = logs.catch();
    let world = World::new();
    let mut node = world.keeps("a", &[HOST, WWW], true);
    seconds(HOUR).await;
    assert_eq!(world.at.asked(Step::Directory), 0);
    assert!(node.certificates.waits(HOST) && node.certificates.orders().is_empty());
    node.listens();
    seconds(30).await;
    for host in [HOST, WWW] {
        assert!(node.certificates.covers(host), "{host}");
        assert!(!node.certificates.waits(host), "{host}");
    }
    assert_eq!(node.certificates.orders(), [(HOST, 0), (WWW, 0)]);
    assert_eq!(world.at.accounts(), 1);
    let order = world.order().await;
    let (seq, ends) = order.serves.unwrap();
    let served = world.served().await.unwrap();
    assert_eq!((seq, ends), (served.0, (served.1.not_after * 1_000) as u64));
    assert!(order.attempted_ms.is_some() && order.why.is_none());
    let said = logs.text();
    assert_eq!(said.matches(".test: new, ends ").count(), 2, "{said}");
    // And in time again.
    seconds(70 * DAY).await;
    let of = |host: &str| {
        let issued = world.at.issued();
        issued.iter().filter(|i| i.names == [host]).count()
    };
    assert_eq!((of(HOST), of(WWW)), (2, 2));
}

/// A copy of an app that is served as a trial has the hostnames of the app itself: nothing is
/// asked of an authority for it and nothing written, now or later. What it has is served.
#[tokio::test(start_paused = true)]
async fn nothing_is_ordered_for_a_trial() {
    let logs = Logs::default();
    let _guard = logs.catch();
    let world = World::new();
    let mut node = world.keeps_of(true, "a", &[HOST, WWW], true);
    node.listens();
    seconds(DAY).await;
    let asked: usize = Step::ALL.iter().map(|step| world.at.asked(*step)).sum();
    assert_eq!((asked, world.at.accounts()), (0, 0));
    let written: Vec<_> = futures_util::TryStreamExt::try_collect(world.bucket.plain().list(None))
        .await
        .unwrap();
    assert!(written.is_empty(), "{written:?}");
    let said = logs.text();
    assert_eq!(said.matches("is a trial").count(), 1, "{said}");
    drop(node);

    let mut of_the_app = world.keeps("b", &[HOST], true);
    of_the_app.listens();
    seconds(30).await;
    drop(of_the_app);
    let mut node = world.keeps_of(true, "a", &[HOST], true);
    let asked = world.at.asked(Step::Directory);
    node.listens();
    seconds(100 * DAY).await;
    assert!(node.certificates.covers(HOST));
    assert_eq!(world.at.asked(Step::Directory), asked);
    assert_eq!(world.at.issued().len(), 1);
}

/// The node whose turn it is orders. If that one does not, another does all the same, later:
/// it may have no `[certificates]` in its file.
#[tokio::test(start_paused = true)]
async fn another_node_orders_if_the_one_whose_turn_it_is_does_not() {
    let world = World::new();
    let mut other = world.keeps("b", &[HOST], false);
    other.listens();
    seconds(14 * MINUTE).await;
    assert_eq!(world.at.asked(Step::Directory), 0);
    seconds(2 * MINUTE).await;
    assert!(other.certificates.covers(HOST));

    // It gets the turn: it does not wait for the quarter of an hour.
    let world = World::new();
    let mut other = world.keeps("b", &[HOST], false);
    other.listens();
    seconds(MINUTE).await;
    other.turn.store(true, Ordering::SeqCst);
    seconds(MINUTE).await;
    assert!(other.certificates.covers(HOST));
}

/// What fails is counted for whoever watches, and what an operator clears is seen within a
/// minute.
#[tokio::test(start_paused = true)]
async fn failures_are_told_and_a_retry_is_seen_soon() {
    let world = World::new();
    world.leads_here.store(false, Ordering::SeqCst);
    let mut node = world.keeps("a", &[HOST], true);
    node.listens();
    seconds(6 * HOUR).await;
    assert_eq!(node.certificates.orders(), [(HOST, 4)]);
    world.leads_here.store(true, Ordering::SeqCst);
    seconds(HOUR).await;
    assert_eq!(node.certificates.orders(), [(HOST, 4)]);
    super::super::retry::retry(&world.store(), HOST, Default::default())
        .await
        .unwrap();
    seconds(70).await;
    assert_eq!(node.certificates.orders(), [(HOST, 0)]);
    assert!(node.certificates.covers(HOST));
    let counted = |outcome: &str| format!("{{name=\"{HOST}\",outcome=\"{outcome}\"}}");
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    assert!(page.contains(&format!("{} 4", counted("failed"))), "{page}");
    assert!(
        page.contains(&format!("{} 1", counted("ordered"))),
        "{page}"
    );
}

/// Forty new apps on one address: the authority is asked for ten accounts, and then for one
/// each twenty minutes; and an app with an account waits for nobody.
#[tokio::test(start_paused = true)]
async fn new_accounts_are_spread_out_and_known_ones_do_not_wait() {
    let world = World::new();
    let authority = Authority {
        directory: directory(),
        contact: None,
        terms_agreed: true,
    };
    let client = Arc::new(Client {
        at: world.at.clone(),
        gate: Arc::default(),
    });
    let keeper = Arc::new(Keeper::asking_by(authority, client, world.ask(HOST)));
    let mut keeping = tokio::task::JoinSet::new();
    let start = |app: &str, keeping: &mut tokio::task::JoinSet<()>| {
        let store = CertificateStore::new(
            world.bucket.plain(),
            "p",
            "acme",
            app,
            vec![world.key.clone()],
        );
        let followed = vec![(store.clone(), HOST.to_owned())];
        let certificates = Certificates::load_and_follow(vec![], vec![], followed);
        let certificates = Arc::new(certificates.unwrap());
        keeping.spawn(Arc::clone(&certificates).follow());
        let app = Kept {
            store,
            hosts: vec![HOST.to_owned()],
            key: world.key.clone(),
        };
        keeping.spawn(Arc::clone(&keeper).keep(certificates, app, "a".into(), false, || true));
    };
    for n in 0..40 {
        start(&format!("app-{n}"), &mut keeping);
    }
    seconds(10 * MINUTE).await;
    assert_eq!(world.at.accounts(), 10);
    seconds(3 * HOUR).await;
    assert_eq!(world.at.accounts(), 19);
    // One that has an account: it was started anew.
    let asked = world.at.orders();
    let known = Account {
        directory: directory(),
        key: super::super::ordering::new_key().unwrap(),
    };
    let store = CertificateStore::new(world.bucket.plain(), "p", "acme", "known", vec![]);
    store
        .write_account(&world.key, &known, None)
        .await
        .unwrap()
        .unwrap();
    start("known", &mut keeping);
    seconds(MINUTE).await;
    assert!(world.at.orders() > asked);
}

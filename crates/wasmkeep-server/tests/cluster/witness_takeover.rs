//! ADR 0046 on three real nodes: writes acknowledged once a witness holds
//! them, and the takeover that resolves what the witness holds before it
//! restores. The class `t` is `peer-held`; the witness answers on the
//! cluster port only, so these run in the copy of the suite over TLS (the
//! plain copy returns at once).
//!
//! A node is "killed" by cutting it off from the bucket: it can no longer
//! renew its lease, upload or publish its heartbeat, so the others take its
//! actors over after its lease and grace, and drop it from their view.
//!
//! - The owner killed under writes, its uploads held: the next owner seals
//!   the witness, uploads what it held and serves every acknowledged write.
//! - The witness killed: writes go on (strict), none lost.
//! - The taker killed between its acquisition and its upload: the record
//!   keeps the tail, and the next taker (the witness itself, sealing its
//!   own store) serves every acknowledged write.
//! - The owner and the witness both killed: the actor answers 503 naming
//!   its witness, then serves what the bucket holds once the loss is
//!   accepted. The owner back later keeps its file, which has the writes
//!   given up: in place until the actor wakes there, set aside then.
//! - The opt-in itself, on a deployed app: a deploy of a `peer-held` class
//!   is refused until the upgrade is finalized, then accepted; the nodes
//!   follow it, and the owner killed under writes loses nothing.
//!
//! The observability the level adds is read on the way: the tenure gauge
//! (at the level, then strict once the witness is killed), and the line
//! and counter of a takeover that sealed a tail and starts its uploads.
//! The three nodes share one process, so the metrics page is theirs
//! together.

use super::*;

use object_store::path::Path as StorePath;
use wasmkeep_cluster::node_lease::OwnerRecord;

#[path = "history_by_record.rs"]
pub(crate) mod by_record;
#[path = "witness_owed.rs"]
mod owed;
#[path = "witness_rewrite.rs"]
mod rewrite;
#[path = "witness_stamp.rs"]
mod stamp;
#[path = "witness_sweep.rs"]
mod sweep;

const PATH: &str = "/actor/t/x/durable";

struct Trio {
    nodes: Vec<Node>,
    flaky: Vec<Arc<Flaky>>,
    shared: Arc<dyn ObjectStore>,
    _dirs: Vec<tempfile::TempDir>,
}

impl Trio {
    fn index(&self, id: &str) -> usize {
        ["a", "b", "c"].iter().position(|n| *n == id).unwrap()
    }
    fn node(&self, id: &str) -> &Node {
        &self.nodes[self.index(id)]
    }
    /// Cuts `id` off from the bucket.
    fn kill(&self, id: &str) {
        self.flaky[self.index(id)]
            .down
            .store(true, Ordering::SeqCst);
    }
}

/// Three nodes `a`, `b`, `c` of the implicit app, which writes the
/// recorded-head format, each reaching the bucket through a `Flaky`, with
/// the class `t` marked `peer-held` and placement off.
async fn trio() -> Trio {
    trio_withholding(None).await
}

/// Every log line of this process's nodes, kept for the assertions on the
/// takeover's line, and printed as the test writer would.
static LOGS: std::sync::Mutex<Vec<u8>> = std::sync::Mutex::new(Vec::new());

/// The writer of [`LOGS`].
struct Logs;

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        LOGS.lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend_from_slice(buf);
        eprint!("{}", String::from_utf8_lossy(buf));
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The lines logged so far that contain every one of `parts`.
fn logged(parts: &[&str]) -> Vec<String> {
    let logs = LOGS.lock().unwrap_or_else(|p| p.into_inner());
    String::from_utf8_lossy(&logs)
        .lines()
        .filter(|l| parts.iter().all(|p| l.contains(p)))
        .map(str::to_owned)
        .collect()
}

/// What a takeover that sealed a tail logs before its uploads.
const TAIL_STARTED: &str = "sealed the actor's tail on its witness";

/// This process's metrics page.
async fn metrics_page() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve_metrics(
        listener,
        None,
        std::future::pending(),
    ));
    get_raw(addr, "/metrics").await.1
}

/// The value of the series `series` (its name and labels) on `page`.
fn value(page: &str, series: &str) -> u64 {
    page.lines()
        .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no {series} in\n{page}"))
        .trim()
        .parse()
        .unwrap()
}

/// The tenures of the class `t` at the level, and those strict because
/// the level ended, on `page`.
fn tenures(page: &str) -> (u64, u64) {
    let series = |rest: &str| {
        format!("wasmkeep_witness_tenures{{tenant=\"default\",app=\"default\",class=\"t\",{rest}}}")
    };
    (
        value(page, &series("level=\"peer\"")),
        value(page, &series("level=\"strict\",reason=\"ended\"")),
    )
}

/// [`trio`], node `withheld` (if any) started with the word `witness`
/// withheld (`serve --no-witness`).
async fn trio_withholding(withheld: Option<&str>) -> Trio {
    trio_configured(withheld, None).await
}

/// [`trio_withholding`], each node's witness store swept at `sweep_age`
/// (if given) instead of an hour.
async fn trio_configured(withheld: Option<&str>, sweep_age: Option<Duration>) -> Trio {
    trio_adjusted(withheld, sweep_age, |_| {}).await
}

/// For nodes that bear a machine that stands still for two seconds, or a disk that
/// does. A test that holds the uploads and expects a write to be answered is not
/// about how fast a busy machine is, and with the usual settings of these suites the
/// write under way then ended in `503`, as it should: after a second without its
/// witness's answer, or with a bucket 2 s behind, only the bucket may answer; and
/// after half a second without a heartbeat (three of 100 ms, and the skew) no node
/// trusts another's certificate. For every node of a test, one started again too: how
/// long a heartbeat counts is reckoned by who reads it. Written every 2.5 s, it counts for
/// 7.6 s; and read every 2.5 s, the one that a peer knows can be 5 s old already, which
/// leaves 2.6 s for a stop. (With 1.5 s it was 1.6 s, and a stop of 2 s at the wrong moment
/// ended the trust.) The lease, renewed with it, holds for 7.8 s: with the usual 3 s a stop
/// of 2 s could end every hold.
fn patient(config: &mut ActorConfig) {
    let cluster = config.cluster.as_mut().unwrap();
    let wait = Duration::from_secs(20);
    cluster.witness_patience = wasmkeep_cluster::witness::Patience {
        answer: wait,
        backlog: wait,
    };
    cluster.heartbeat = Duration::from_millis(2_500);
    cluster.lease = LeaseConfig::new(8_000, 200, 200, 100).unwrap();
    let counts = wasmkeep_server::heartbeat_horizon_ms(cluster.heartbeat, &cluster.lease);
    assert!(
        counts >= 2 * 2_500 + 2_500,
        "a stop of 2.5 s ends the trust"
    );
}

/// [`trio_configured`], `adjust` applied last to each node's configuration.
async fn trio_adjusted(
    withheld: Option<&str>,
    sweep_age: Option<Duration>,
    adjust: fn(&mut ActorConfig),
) -> Trio {
    trio_on(Arc::new(InMemory::new()), withheld, sweep_age, &adjust).await
}

/// [`trio_adjusted`], on a bucket that may hold something already.
async fn trio_on(
    shared: Arc<dyn ObjectStore>,
    withheld: Option<&str>,
    sweep_age: Option<Duration>,
    adjust: &dyn Fn(&mut ActorConfig),
) -> Trio {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=info")
        .with_writer(|| Logs)
        .with_ansi(false)
        .try_init();
    use object_store::ObjectStoreExt as _;
    shared
        .put(
            &StorePath::from(wasmkeep_cluster::app_format::key("", "default", "default")),
            wasmkeep_cluster::app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let mut nodes = Vec::new();
    let mut flaky = Vec::new();
    let mut dirs = Vec::new();
    let start = async |id: &'static str| {
        let f = Arc::new(Flaky::new(
            Arc::clone(&shared),
            Arc::new(AtomicBool::new(false)),
        ));
        let store: Arc<dyn ObjectStore> = Arc::clone(&f) as Arc<dyn ObjectStore>;
        let dir = tempfile::tempdir().unwrap();
        let node = node_configured(
            id,
            dir.path(),
            &store,
            Duration::from_secs(30),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                no_placement(config);
                config.peer_held.insert("t".into());
                let cluster = config.cluster.as_mut().unwrap();
                cluster.withhold_witness = withheld == Some(id);
                if let Some(age) = sweep_age {
                    cluster.witness_sweep_age = age;
                }
                patient(config);
                adjust(config);
            },
        )
        .await;
        (node, f, dir)
    };
    // Each waits as long as a lease lasts: the two later ones together.
    let first = start("a").await;
    let (second, third) = tokio::join!(start("b"), start("c"));
    for (node, f, dir) in [first, second, third] {
        nodes.push(node);
        flaky.push(f);
        dirs.push(dir);
    }
    settle().await;
    Trio {
        nodes,
        flaky,
        shared,
        _dirs: dirs,
    }
}

/// The actor's ownership record.
async fn record(store: &Arc<dyn ObjectStore>) -> Option<OwnerRecord> {
    record_at(store, &test_key(Family::Owners, "t/x")).await
}

/// The ownership record at `key`.
async fn record_at(store: &Arc<dyn ObjectStore>, key: &str) -> Option<OwnerRecord> {
    use object_store::ObjectStoreExt as _;
    let key = StorePath::from(key);
    match store.get(&key).await {
        Ok(r) => OwnerRecord::decode(&r.bytes().await.unwrap()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

/// The record at `key` once it names a witness: a `peer-held` tenure's
/// holder names it by a second write of its record about a second after
/// its restore (#581), well before the 10 s any later rewrite waits for.
async fn named_at(store: &Arc<dyn ObjectStore>, key: &str) -> OwnerRecord {
    let started = std::time::Instant::now();
    loop {
        let rec = record_at(store, key).await;
        if let Some(rec) = rec.as_ref().filter(|r| r.witness().is_some()) {
            return rec.clone();
        }
        assert!(
            started.elapsed() < Duration::from_secs(7),
            "the tenure never named a witness: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until a tenure of the class `t` of `app` is at the level: its
/// record named the witness, and the holder took that write.
async fn level_started(app: &str) {
    let series = format!(
        "wasmkeep_witness_tenures{{tenant=\"default\",app=\"{app}\",class=\"t\",level=\"peer\"}} "
    );
    let started = std::time::Instant::now();
    loop {
        let page = metrics_page().await;
        let at = page
            .lines()
            .find_map(|l| l.strip_prefix(series.as_str()))
            .map_or(0, |v| v.trim().parse::<u64>().unwrap());
        if at > 0 {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the level never started:\n{page}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `x` acquired on `a`, with one write in the bucket, its record naming a
/// witness (`b` or `c`) and the level on it: the witness and the third
/// node.
async fn owned_by_a(t: &Trio) -> (&'static str, &'static str) {
    let r = send_reachable(t.node("a").addr, "POST", PATH, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("a")),
        "{}",
        r.body
    );
    let rec = named_at(&t.shared, &test_key(Family::Owners, "t/x")).await;
    let w = rec.witness().unwrap().node.as_str().to_owned();
    level_started("default").await;
    if w == "b" { ("b", "c") } else { ("c", "b") }
}

/// One more write on `a`, which must answer `expected`.
async fn write_on_a(t: &Trio, expected: u32) {
    let r = send(t.node("a").addr, "POST", PATH, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, expected.to_string().as_str(), Some("a")),
        "{}",
        r.body
    );
}

/// Every node has read a deploy of the class as `gated`.
fn deployed_as_gated(t: &Trio) {
    let none = std::collections::BTreeSet::new();
    for node in &t.nodes {
        let component = node.service.runtime().compile(test_actor_wasm()).unwrap();
        node.service
            .apply_deployed(
                2,
                &[("t".into(), component, test_actor_wasm().to_vec())],
                &Default::default(),
                &Default::default(),
                &Default::default(),
                &none,
                &none,
                &["t".to_owned()].into(),
                None,
                &Default::default(),
            )
            .unwrap();
    }
}

/// The class is deployed as `gated` while an actor of it acknowledges on its witness, and
/// somebody always writes to it: it never sleeps. The actor is let go between two events
/// and taken again with a gate, and no count is lost or told twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_peer_held_actor_runs_gated_soon_after_its_class_does() {
    if !over_tls() {
        return;
    }
    let t = trio().await;
    owned_by_a(&t).await;
    assert_eq!(tenures(&metrics_page().await), (1, 0));
    deployed_as_gated(&t);
    let started = std::time::Instant::now();
    let mut count = 1;
    while tenures(&metrics_page().await) != (0, 0) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "after {count} writes the actor still runs in its old mode"
        );
        count += 1;
        write_on_a(&t, count).await;
    }
    // A plain write is told only once the bucket has it: the gate.
    write_on_a(&t, count + 1).await;
    t.flaky[0].hold_wal_puts.send_replace(true);
    let addr = t.node("a").addr;
    let held = tokio::spawn(async move { send(addr, "POST", "/actor/t/x/plain", "").await });
    eventually("its upload is at the bucket", async || {
        t.flaky[0].held_wal_puts.load(Ordering::SeqCst) > 0
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!held.is_finished(), "told before the bucket had it");
    t.flaky[0].hold_wal_puts.send_replace(false);
    let r = held.await.unwrap();
    // The first of its own count.
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    write_on_a(&t, count + 2).await;
}

/// The same with a client connected and a bucket that answers nothing for a while: nobody is
/// sent away for a change that cannot come yet. Once the bucket answers, it comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_mode_closes_no_socket_while_the_bucket_is_slow() {
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    if !over_tls() {
        return;
    }
    let t = trio().await;
    owned_by_a(&t).await;
    let url = format!("ws://{}/actor/t/x", t.node("a").addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    backlog_on_a(&t, 3).await;
    deployed_as_gated(&t);
    write_on_a(&t, 4).await;
    // Two, for the first could be ahead of what the deploy began.
    for echo in ["one", "two"] {
        ws.send(Message::text(echo)).await.unwrap();
        let said = tokio::time::timeout(Duration::from_secs(8), ws.next()).await;
        let said = said.expect("no echo").expect("closed");
        assert_eq!(said.unwrap(), Message::text(echo));
    }
    assert_eq!(tenures(&metrics_page().await).0, 1, "it changed already");
    t.flaky[0].hold_wal_puts.send_replace(false);
    let started = std::time::Instant::now();
    let mut count = 4;
    while tenures(&metrics_page().await) != (0, 0) {
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "after {count} writes the actor still runs in its old mode"
        );
        count += 1;
        write_on_a(&t, count).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Now its socket was closed, once, and the count goes on.
    let said = tokio::time::timeout(Duration::from_secs(5), ws.next()).await;
    assert!(matches!(said, Ok(Some(Ok(Message::Close(_))))), "{said:?}");
    write_on_a(&t, count + 1).await;
}

/// Writes on `a` while its uploads are held: acknowledged on the witness, since the
/// bucket answers none.
async fn backlog_on_a(t: &Trio, to: u32) {
    t.flaky[0].hold_wal_puts.send_replace(true);
    for expected in 2..=to {
        let r = send(t.node("a").addr, "POST", PATH, "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, expected.to_string().as_str(), Some("a")),
            "{}",
            r.body
        );
    }
    assert!(t.flaky[0].held_wal_puts.load(Ordering::SeqCst) > 0);
    stand_still();
}

/// Where a pause of the machine does most harm: writes are on the witness alone, and
/// nothing was killed yet. With `WASMKEEP_TEST_STILL_MS` the whole process is stopped
/// there for so long, from outside; without it, as in CI, nothing happens.
#[cfg(unix)]
fn stand_still() {
    let Ok(ms) = std::env::var("WASMKEEP_TEST_STILL_MS") else {
        return;
    };
    let stops = Stops::watch();
    let (me, ms) = (std::process::id(), ms.parse::<u64>().unwrap());
    let script = format!(
        "kill -STOP {me}; sleep {}; kill -CONT {me}",
        ms as f64 / 1e3
    );
    let done = std::process::Command::new("sh")
        .arg("-c")
        .arg(script)
        .status();
    assert!(done.unwrap().success());
    assert!(
        stops.longest_ms() >= ms * 9 / 10,
        "{} ms",
        stops.longest_ms()
    );
}

#[cfg(not(unix))]
fn stand_still() {}

/// From now on `node` cannot take `x` over, whatever it is asked and whoever it finds
/// dead, until [`kill_both`] is done: the bucket refuses its write of the record.
fn keep_from_taking(t: &Trio, node: &str) {
    let mut refused = t.flaky[t.index(node)].fail_puts_of.lock().unwrap();
    *refused = Some(test_key(Family::Owners, "t/x"));
}

/// Kills `a` and its witness, and returns once `other`, kept from taking `x` over since
/// before the writes, finds both dead. A witness that is only cut off from the bucket
/// still answers: whoever finds the owner dead first gets its writes, as it should, and
/// loses nothing. So the order is held, and is the worst there is: the witness is the
/// last to be heard of.
async fn kill_both(t: &Trio, witness: &str, other: &str) {
    use object_store::ObjectStoreExt as _;
    let heard = async |node: &str| {
        let key = StorePath::from(format!("nodes/{node}"));
        let body = t.shared.get(&key).await.unwrap().bytes().await.unwrap();
        wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&body)
            .unwrap()
            .written_at_ms
    };
    t.kill("a");
    let last = heard("a").await;
    eventually("the witness is heard of a second after a", async || {
        heard(witness).await > last + 1_000
    })
    .await;
    t.kill(witness);
    // By the fence that `other` alone can still write: a node's lease lasts longer than
    // its heartbeat counts ([`patient`]).
    eventually("both are found dead", async || {
        ["a", witness]
            .iter()
            .all(|dead| !logged(&["fenced a node", &format!(" node={dead} ")]).is_empty())
    })
    .await;
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.generation, 1, "taken over meanwhile: {rec:?}");
    *t.flaky[t.index(other)].fail_puts_of.lock().unwrap() = None;
}

/// The machine stands still for two seconds while writes are acknowledged on the
/// witness: with these nodes' patience each is answered all the same, so no test
/// that holds the uploads blames the node for it. (With the default, the write
/// under way has no answer after a second, and then only the held bucket has one.) If it
/// stood still for longer than it was told to, the witness's heartbeat may have run out,
/// and then `503` is right ([`the_witness_not_trusted_for_a_while_loses_no_write`]): such
/// a run judges nothing, and says so.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_that_stands_still_for_seconds_fails_no_test_of_these() {
    if !over_tls() {
        return;
    }
    let t = trio().await;
    owned_by_a(&t).await;
    // Not by `backlog_on_a`: this test has its own stop, and one alone.
    t.flaky[0].hold_wal_puts.send_replace(true);
    write_on_a(&t, 2).await;
    let stops = Stops::watch();
    // Stopped and continued from outside: nothing here runs meanwhile.
    let me = std::process::id();
    let mut still = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!(
            "sleep 0.3; kill -STOP {me}; sleep 2; kill -CONT {me}"
        ))
        .spawn()
        .unwrap();
    let mut n = 2;
    while still.try_wait().unwrap().is_none() {
        n += 1;
        let r = send(t.node("a").addr, "POST", PATH, "").await;
        let stood = stops.longest_ms();
        if r.status != 200 && stood > 2_500 {
            eprintln!("the machine stood still for {stood} ms: nothing judged");
            still.wait().unwrap();
            return;
        }
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, n.to_string().as_str(), Some("a")),
            "after a stop of {stood} ms: {}",
            r.body
        );
    }
    assert!(stops.longest_ms() >= 1_800, "{} ms", stops.longest_ms());
    assert!(t.flaky[0].held_wal_puts.load(Ordering::SeqCst) > 0);
}

/// Writes on `a`, one after the other, until one is not answered with `200` or `stop`:
/// that answer, if there was one. `acked` is the last number acknowledged. Not as fast as
/// it can: each segment that lands is told to the witness in a call of its own, and with
/// 2,000 landing at once the owner's connections were all that its port takes (1,024),
/// for the 20 s that they are kept: no other node reached it meanwhile.
fn writing_on_a(
    t: &Trio,
    acked: &Arc<std::sync::atomic::AtomicU32>,
    stop: &Arc<AtomicBool>,
) -> tokio::task::JoinHandle<Option<Reply>> {
    let (addr, acked, stop) = (t.node("a").addr, Arc::clone(acked), Arc::clone(stop));
    tokio::spawn(async move {
        while !stop.load(Ordering::SeqCst) {
            let r = send(addr, "POST", PATH, "").await;
            if r.status != 200 {
                return Some(r);
            }
            let next = acked.fetch_add(1, Ordering::SeqCst) + 1;
            assert_eq!(r.body.trim(), next.to_string());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        None
    })
}

/// The witness's heartbeat runs out for the owner, which cannot read it for a while, and
/// the bucket takes no segment meanwhile: the write under way is not acknowledged. The
/// witness is soon trusted again, but the level comes back only with every segment in the
/// bucket, so that write is not sent to it again. If the bucket takes them in time
/// (`lands`), it is answered then, and the level comes back; if not, it is refused, and
/// the actor given up. Either way each acknowledged write is served.
async fn not_trusted_for_a_while(lands: bool) {
    let t = trio().await;
    let (_, other) = owned_by_a(&t).await;
    let owner = &t.flaky[0];
    owner.hold_wal_puts.send_replace(true);
    let acked = Arc::new(std::sync::atomic::AtomicU32::new(1));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = writing_on_a(&t, &acked, &stop);
    owner.fail_node_gets.store(true, Ordering::SeqCst);
    // Refused before it is sent, or its answer not believed: which, is chance.
    let refused = ["the witness answered with an error", "actor=t/x"];
    eventually("the witness's heartbeat runs out", async || {
        !logged(&refused).is_empty()
    })
    .await;
    owner.fail_node_gets.store(false, Ordering::SeqCst);
    let before = acked.load(Ordering::SeqCst);
    assert!(before > 1, "none was acknowledged on the witness");
    eventually("every node is trusted again", async || all_seen()).await;
    let back = ["the witness answers again", "actor=t/x"];
    if lands {
        // Longer than the first wait before the level is asked to come back.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(acked.load(Ordering::SeqCst), before, "by whom?");
        assert!(logged(&back).is_empty(), "with segments not in the bucket");
        stop.store(true, Ordering::SeqCst);
        owner.hold_wal_puts.send_replace(false);
        let end = writer.await.unwrap();
        assert!(end.is_none(), "refused: {}", end.unwrap().body);
        assert_eq!(acked.load(Ordering::SeqCst), before + 1);
        eventually("the level comes back", async || !logged(&back).is_empty()).await;
        owner.hold_wal_puts.send_replace(true);
        write_on_a(&t, before + 2).await;
        t.kill("a");
        let r = served_by(&t, other, Duration::from_secs(20)).await;
        assert_eq!(r.body.trim(), (before + 2).to_string());
        return;
    }
    let end = writer.await.unwrap().unwrap();
    assert_eq!(end.status, 503, "{}", end.body);
    assert!(end.body.contains("not durable"), "{}", end.body);
    assert_eq!(acked.load(Ordering::SeqCst), before, "none after it");
    assert!(logged(&back).is_empty(), "with segments not in the bucket");
    owner.hold_wal_puts.send_replace(false);
    // The refused one may be there or not: nobody was told.
    let mut served = 0;
    eventually("x is served again", async || {
        let r = poll_get(t.node("a").addr, PATH).await;
        served = r.body.trim().parse().unwrap_or(0);
        r.status == 200
    })
    .await;
    assert!([before, before + 1].contains(&served), "{served}: {before}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_witness_not_trusted_for_a_while_loses_no_write() {
    if !over_tls() {
        return;
    }
    not_trusted_for_a_while(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_level_comes_back_once_the_bucket_has_every_segment() {
    if !over_tls() {
        return;
    }
    not_trusted_for_a_while(true).await;
}

/// Polls `GET` on `node` until it serves `x` itself; its reply.
async fn served_by(t: &Trio, node: &str, within: Duration) -> Reply {
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(t.node(node).addr, PATH).await;
        if r.status == 200 && r.node.as_deref() == Some(node) {
            return r;
        }
        assert!(
            started.elapsed() < within,
            "{node} never served x: {} {}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_owner_killed_under_writes_loses_nothing_acknowledged() {
    if !over_tls() {
        return;
    }
    let t = trio().await;
    let (_witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    t.kill("a");
    // The third node takes over: it seals the witness, uploads what it
    // held, and only then restores.
    let r = served_by(&t, other, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
    // Its tenure carried the tail and resolved it: released, the record
    // keeps neither field.
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.holder.as_ref().map(|(n, _)| n.as_str()), Some(other));
    assert_eq!(rec.witness(), None, "rule 4: the taker's tenure is strict");
    // The takeover said so before its uploads: the actor, the tail's
    // generation (the first tenure's), its store's node, and what it
    // sealed; counted once, and resolved.
    let lines = logged(&[TAIL_STARTED, "actor=t/x", " generation=1 "]);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains(&format!("witness={_witness}")),
        "{}",
        lines[0]
    );
    let sealed: u64 = lines[0]
        .split_once("segments=")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no segments in {}", lines[0]));
    let page = metrics_page().await;
    assert!(sealed >= 1, "{}", lines[0]);
    assert_eq!(
        value(&page, "wasmkeep_witness_tail_segments_total"),
        sealed,
        "what was sealed is what was uploaded"
    );
    assert_eq!(value(&page, "wasmkeep_witness_tails_started_total"), 1);
    assert_eq!(
        value(&page, "wasmkeep_witness_tails_total{outcome=\"uploaded\"}"),
        1
    );
    // What the pause was made of, on the page: the fence, the actor taken, and the
    // parts of its restore. The tail's listing is its own.
    let count = |series: &str| {
        let (name, labels) = series.split_once('{').unwrap();
        value(&page, &format!("{name}_count{{{labels}"))
    };
    assert_eq!(count("wasmkeep_takeover_seconds{step=\"fenced\"}"), 1);
    assert_eq!(count("wasmkeep_takeover_seconds{step=\"taken\"}"), 1);
    assert_eq!(count("wasmkeep_restore_part_seconds{part=\"tail\"}"), 1);
    let restores = |part| count(&format!("wasmkeep_restore_part_seconds{{part=\"{part}\"}}"));
    assert_eq!(restores("whole"), 2, "the first owner's, and the taker's");
    assert!(restores("list") >= 2 && restores("read") == 1);
    // The taker's tenure is strict because it carried the tail.
    assert_eq!(
        value(
            &page,
            "wasmkeep_witness_tenures{tenant=\"default\",app=\"default\",class=\"t\",level=\"strict\",reason=\"tail\"}"
        ),
        1,
        "{page}"
    );
}

/// A restore of the whole app that the owner counted (ADR 0058), with that count held by
/// the witness alone when the owner dies: the taker brings the tail to the bucket before
/// it looks at the head, so it finds the count, refuses none of the owed writes, and
/// counts nothing again.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_held_by_the_witness_alone_is_found_by_the_next_owner() {
    use object_store::ObjectStoreExt as _;
    if !over_tls() {
        return;
    }
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let idle = Duration::from_secs(30);
    let first = node_with("first", dir.path(), &shared, idle, "t", test_actor_wasm()).await;
    for n in ["1", "2"] {
        let r = send_reachable(first.addr, "POST", PATH, "").await;
        assert_eq!((r.status, r.body.trim()), (200, n), "{}", r.body);
    }
    stop_listening(first).await;
    // What `backup restore` writes, of a history that ends in this generation.
    let generation = record(&shared).await.unwrap().generation;
    let restored = wasmkeep_cluster::restored_to::RestoredTo {
        generation,
        at_ms: 5,
        id: "a".into(),
    };
    let root = StateRoot::new("", "default", "default");
    let key = StorePath::from(wasmkeep_cluster::restored_to::key(&root));
    shared.put(&key, restored.encode().into()).await.unwrap();

    let t = trio_on(shared, None, None, &|_| {}).await;
    // Taken by a move, which runs nothing of the actor and writes nothing, so that the
    // level is on before the first write: the count.
    request_move(&t.shared, "x", "a").await;
    let owned = test_key(Family::Owners, "t/x");
    eventually("a takes x", async || {
        let holder = record(&t.shared).await.and_then(|r| r.holder);
        holder.is_some_and(|(node, _)| node.as_str() == "a")
    })
    .await;
    let witness = named_at(&t.shared, &owned).await;
    let witness = witness.witness().unwrap().node.as_str().to_owned();
    level_started("default").await;
    t.flaky[0].hold_wal_puts.send_replace(true);

    let env = "/actor/t/x/env?name=WASMKEEP_HOST_INCARNATION";
    let told = send(t.node("a").addr, "GET", env, "").await;
    assert_eq!(
        (told.status, told.node.as_deref()),
        (200, Some("a")),
        "{}",
        told.body
    );
    assert!(told.body.trim().ends_with(".1 wasi=unset"), "{}", told.body);
    assert!(
        t.flaky[0].held_wal_puts.load(Ordering::SeqCst) > 0,
        "not in the bucket"
    );
    let r = send(t.node("a").addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
    t.kill("a");

    let other = if witness == "b" { "c" } else { "b" };
    let r = served_by(&t, other, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "3", "every acknowledged write survived");
    let again = send(t.node(other).addr, "GET", env, "").await;
    assert_eq!(
        (again.status, &again.body),
        (200, &told.body),
        "counted once"
    );
    let r = send(t.node(other).addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "4"), "{}", r.body);
    assert_eq!(
        logged(&[TAIL_STARTED, "actor=t/x"]).len(),
        1,
        "no tail taken home"
    );
    let refused = logged(&["before the restore of the app is counted"]);
    assert!(refused.is_empty(), "{refused:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_witness_killed_leaves_writes_strict_and_whole() {
    if !over_tls() {
        return;
    }
    let t = trio().await;
    let (witness, other) = owned_by_a(&t).await;
    // The tenure acknowledges at the level.
    assert_eq!(tenures(&metrics_page().await), (1, 0));
    t.kill(witness);
    // Writes go on: once the witness fails or goes silent, every one waits
    // for the bucket, and the tenure counts as strict.
    let mut expected = 2;
    let started = std::time::Instant::now();
    loop {
        let r = send(t.node("a").addr, "POST", PATH, "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, expected.to_string().as_str(), Some("a"))
        );
        expected += 1;
        if expected > 5 && tenures(&metrics_page().await) == (0, 1) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the tenure never turned strict: {:?}",
            tenures(&metrics_page().await)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let expected = expected - 1;
    // The owner stops cleanly: its backlog is empty, so its release names
    // neither field, and the third node serves every write. The public
    // listener closes before the actors stop and release (`serve`'s
    // shutdown order), so the release is waited for, not assumed.
    let other_addr = t.node(other).addr;
    let Trio {
        mut nodes,
        flaky: _flaky,
        shared,
        _dirs,
    } = t;
    stop_listening(nodes.remove(0)).await;
    let started = std::time::Instant::now();
    let rec = loop {
        let rec = record(&shared).await.unwrap();
        if rec.holder.is_none() {
            break rec;
        }
        assert!(
            // The connections' grace, then the actors' (10 s each).
            started.elapsed() < Duration::from_secs(25),
            "a's clean stop never released x: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(
        !rec.carries(),
        "a drained release names neither field: {rec:?}"
    );
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(other_addr, PATH).await;
        if r.status == 200 && r.node.as_deref() == Some(other) {
            assert_eq!(r.body.trim(), expected.to_string(), "every write survived");
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{other} never served x: {} {}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(nodes);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_taker_killed_before_its_upload_keeps_the_tail() {
    if !over_tls() {
        return;
    }
    let t = trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    t.kill("a");
    // The third node takes over with its own uploads held: it acquires,
    // seals the witness and stops before anything lands.
    let taker = t.index(other);
    t.flaky[taker].hold_wal_puts.send_replace(true);
    // Requests to it, in the background: its resolution holds one.
    let addr = t.node(other).addr;
    let asking = tokio::spawn(async move {
        loop {
            let _ = poll_get(addr, PATH).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let started = std::time::Instant::now();
    while t.flaky[taker].held_wal_puts.load(Ordering::SeqCst) == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the taker never started its uploads: {:?}",
            record(&t.shared).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    asking.abort();
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.holder.as_ref().map(|(n, _)| n.as_str()), Some(other));
    let tail = *rec
        .tail()
        .expect("rule 1: the taker's record carries the tail");
    assert_eq!(tail.node.as_str(), witness);
    // Provable from the logs and the counters: a takeover sealed the tail
    // and started its uploads, and none resolved it.
    assert_eq!(logged(&[TAIL_STARTED, "actor=t/x"]).len(), 1);
    let page = metrics_page().await;
    assert_eq!(value(&page, "wasmkeep_witness_tails_started_total"), 1);
    assert_eq!(
        value(&page, "wasmkeep_witness_tails_total{outcome=\"uploaded\"}"),
        0
    );
    t.kill(other);
    // The witness takes over last: it seals its own store again and
    // uploads what it holds.
    let r = served_by(&t, witness, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}

/// The owner's own upload of a segment that its witness holds too, sent before it
/// was lost, lands while the taker is uploading the tail: one key, one content.
/// The taker finds its own segment there, and the tail counts as uploaded.
#[tokio::test(flavor = "multi_thread")]
async fn an_owners_late_upload_beside_the_tails_is_the_same_segment() {
    if !over_tls() {
        return;
    }
    let t = trio().await;
    let (_witness, other) = owned_by_a(&t).await;
    // Sent, and on its way for as long as the test says.
    let owner = &t.flaky[0];
    owner.strand_wal_puts.store(1, Ordering::SeqCst);
    for expected in 2..=4u32 {
        let r = send(t.node("a").addr, "POST", PATH, "").await;
        assert_eq!((r.status, r.body.trim()), (200, &*expected.to_string()));
    }
    assert_eq!(owner.strand_wal_puts.load(Ordering::SeqCst), 0, "sent");
    let before = history_of(&t.shared, "x").await;
    t.kill("a");
    let taker = &t.flaky[t.index(other)];
    taker.hold_wal_puts.send_replace(true);
    let addr = t.node(other).addr;
    let asking = tokio::spawn(async move {
        loop {
            let _ = poll_get(addr, PATH).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let started = std::time::Instant::now();
    while taker.held_wal_puts.load(Ordering::SeqCst) == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the taker never started its uploads"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    asking.abort();
    assert_eq!(history_of(&t.shared, "x").await, before, "nothing landed");
    owner.land_stranded.send_replace(true);
    while owner.stranded_landed.load(Ordering::SeqCst) == 0 {
        assert!(started.elapsed() < Duration::from_secs(20), "never landed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_ne!(history_of(&t.shared, "x").await, before, "the owner's");
    taker.hold_wal_puts.send_replace(false);
    let r = served_by(&t, other, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
    let page = metrics_page().await;
    let uploaded = "wasmkeep_witness_tails_total{outcome=\"uploaded\"}";
    assert_eq!(value(&page, uploaded), 1);
    // At its first try: not refused, then resolved by a second takeover.
    assert_eq!(value(&page, "wasmkeep_witness_tails_started_total"), 1);
}

/// The owner had claimed a restore, and was lost with its replacement on the way. The
/// taker refuses the request: only once the bucket has its fence, which its witness
/// acknowledges long before.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_waits_until_the_bucket_has_its_fence() {
    use super::restore::{actor_restore_stage, actor_restore_submit, restore_ended};
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::restore_state::{self, State};
    if !over_tls() {
        return;
    }
    let t = trio().await;
    owned_by_a(&t).await;
    // Moved, the actor is at the level on `b` before it has written anything there.
    super::request_move(&t.shared, "x", "b").await;
    let moved = std::time::Instant::now();
    loop {
        let r = poll_get(t.node("b").addr, PATH).await;
        if r.status == 200 && r.node.as_deref() == Some("b") {
            break;
        }
        assert!(moved.elapsed() < Duration::from_secs(30), "never moved");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let level = ["acknowledged on it from now", "actor=t/x", "generation=2"];
    while logged(&level).is_empty() {
        assert!(moved.elapsed() < Duration::from_secs(40), "no level at b");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let id = "00000000000000f4";
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "default");
    let key = wasmkeep_cluster::control::checked_restore_key(&root, "t", "x", id).unwrap();
    let claim = State::Claimed {
        generation: 1,
        node: "a".into(),
    };
    let at = StorePath::from(restore_state::key(&key));
    t.shared.put(&at, claim.encode().into()).await.unwrap();
    let mut stage = actor_restore_stage(&t.shared, "x").await;
    stage.1.checksum ^= 1;
    let takers = &t.flaky[1..];
    for taker in takers {
        taker.hold_wal_puts.send_replace(true);
    }
    actor_restore_submit(&t.shared, "x", id, &stage).await;
    let held = || {
        takers
            .iter()
            .any(|t| t.held_wal_puts.load(Ordering::SeqCst) > 0)
    };
    let started = std::time::Instant::now();
    while !held() {
        assert!(started.elapsed() < Duration::from_secs(40), "no fence sent");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(restore_ended(&t.shared, &key).await, None);
    for taker in takers {
        taker.hold_wal_puts.send_replace(false);
    }
    while restore_ended(&t.shared, &key).await.is_none() {
        assert!(started.elapsed() < Duration::from_secs(80), "never ended");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (outcome, why) = restore_ended(&t.shared, &key).await.unwrap();
    assert_eq!(outcome, "refused", "{why}");
}

#[tokio::test(flavor = "multi_thread")]
async fn both_killed_the_actor_waits_until_the_loss_is_accepted() {
    if !over_tls() {
        return;
    }
    let mut t = trio().await;
    let (witness, other) = owned_by_a(&t).await;
    keep_from_taking(&t, other);
    backlog_on_a(&t, 3).await;
    kill_both(&t, witness, other).await;
    // The third node waits: it acquires, cannot reach the witness, and
    // releases keeping the tail (503 meanwhile, never served).
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(t.node(other).addr, PATH).await;
        assert_ne!(r.status, 200, "served without the witness: {}", r.body);
        let rec = record(&t.shared).await.unwrap();
        if r.status == 503 && rec.holder.is_none() && rec.generation >= 2 {
            assert_eq!(
                rec.tail().map(|t| t.node.as_str().to_owned()).as_deref(),
                Some(witness),
                "the record keeps the tail while it waits"
            );
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "never waited for the witness: {} {} {rec:?}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Still waiting, by the metric that names the reason.
    let r = poll_get(t.node(other).addr, PATH).await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert!(
        r.body
            .contains("waits for a node that may have its last writes"),
        "{}",
        r.body
    );
    for private in [witness, "accept-loss", "witness"] {
        assert!(!r.body.contains(private), "{private}: {}", r.body);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve_metrics(
        listener,
        None,
        std::future::pending(),
    ));
    let (_, page) = get_raw(metrics, "/metrics").await;
    let waits: u64 = page
        .lines()
        .find_map(|l| {
            l.strip_prefix("wasmkeep_witness_takeover_waits_total{reason=\"no_answer\"} ")
        })
        .unwrap_or_else(|| panic!("no witness waits in\n{page}"))
        .trim()
        .parse()
        .unwrap();
    assert!(waits >= 1, "{waits}");
    // The operator accepts the loss (what `wasmkeep actor accept-loss`
    // writes): one generation up, naming nobody, neither field.
    let given_up = by_record::accept_loss(&t.shared, by_record::is_open()).await;
    let rec = record(&t.shared).await.unwrap();
    assert!(!rec.carries());
    if by_record::is_open() {
        // ADR 0068: the head and stamp that the bucket has, and whose writes are gone.
        let (head, set_at) = by_record::head_and_stamp(&rec);
        assert_ne!(head, wasmkeep_cluster::recorded_head::Position::Unknown);
        assert_eq!(set_at, given_up);
        assert_eq!(rec.recorded.unwrap().loss_accepted, Some(given_up));
    } else {
        assert_eq!(
            rec.recorded,
            Some(wasmkeep_cluster::recorded_head::RecordedHead::UNKNOWN)
        );
    }
    // It serves what the bucket holds: the first write only.
    let r = served_by(&t, other, Duration::from_secs(40)).await;
    assert_eq!(
        r.body.trim(),
        "1",
        "the writes held by both lost nodes are gone"
    );
    // The history goes on, under the numbers of the writes given up.
    let r = send(t.node(other).addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"), "{}", r.body);

    // The witness comes back with its disk: it says that what it has was given
    // up, not that a takeover may need it.
    let i = t.index(witness);
    let back = t.nodes.remove(i);
    stop_listening(back).await;
    let data = t._dirs[i].path().to_owned();
    after_stopped(&data).await;
    t.flaky[i].down.store(false, Ordering::SeqCst);
    let store: Arc<dyn ObjectStore> = t.flaky[i].clone();
    let peer_held = |config: &mut ActorConfig| {
        no_placement(config);
        config.peer_held.insert("t".into());
        patient(config);
    };
    let (idle, wall) = (Duration::from_secs(30), Duration::from_secs(30));
    let wasm = test_actor_wasm();
    let _back = node_configured(
        witness,
        &data,
        &store,
        idle,
        &["t"],
        wasm,
        wall,
        "",
        peer_held,
    );
    let _back = _back.await;
    eventually("the witness says what was given up", async || {
        !logged(&["whose loss was accepted while the node was away", "t/x"]).is_empty()
    })
    .await;

    // The node that ran the actor comes back with its disk: its own file still
    // has the writes given up, and once the actor is back there, that file is
    // set aside whole beside the new one, and the log says so.
    let a = t.nodes.remove(0);
    stop_listening(a).await;
    let data = t._dirs[0].path().to_owned();
    after_stopped(&data).await;
    let folder = data.join(test_dir("t"));
    let count = |file: &Path| {
        let sql = "SELECT value FROM config WHERE key = 'durable'";
        format!(
            "{:?}",
            wasmkeep_storage::readonly::query(file, sql).unwrap()
        )
    };
    let own = folder.join("x.db");
    // As the page tells an operator to: a copy, taken before the node starts.
    let copies = tempfile::tempdir().unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let from = folder.join(format!("x.db{suffix}"));
        if from.exists() {
            std::fs::copy(&from, copies.path().join(format!("x.db{suffix}"))).unwrap();
        }
    }
    let copied = count(&copies.path().join("x.db"));
    assert!(copied.contains('3'), "the writes given up: {copied}");
    assert!(own.exists());
    t.flaky[0].down.store(false, Ordering::SeqCst);
    t.flaky[0].hold_wal_puts.send_replace(false);
    let store: Arc<dyn ObjectStore> = t.flaky[0].clone();
    let a = node_configured("a", &data, &store, idle, &["t"], wasm, wall, "", peer_held).await;
    settle().await;
    let files = wasmkeep_storage::ActorFiles::new(&own);
    assert!(own.exists() && files.copies().unwrap().is_empty());
    request_move(&t.shared, "x", "a").await;
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(a.addr, PATH).await;
        if r.status == 200 && r.node.as_deref() == Some("a") {
            assert_eq!(r.body.trim(), "2", "the bucket's, not the old file's");
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "never moved");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let aside = files.copies().unwrap();
    assert_eq!(aside.len(), 1, "{aside:?}");
    let aside = files.with(&aside[0].1);
    assert_eq!(count(&aside), copied, "set aside whole");
    assert!(!logged(&["set aside the local database it replaced", "x.db"]).is_empty());
}

/// Three nodes of the deployed app `default/shop`, as `serve --app` runs
/// them (following the app every 200 ms), each reaching the bucket through
/// a `Flaky`, placement off.
async fn shop_trio(shared: &Arc<dyn ObjectStore>) -> Trio {
    let app = AppRef::new(Arc::clone(shared), "", "default", "shop");
    let mut nodes = Vec::new();
    let mut flaky = Vec::new();
    let mut dirs = Vec::new();
    for id in ["a", "b", "c"] {
        let f = Arc::new(Flaky::new(
            Arc::clone(shared),
            Arc::new(AtomicBool::new(false)),
        ));
        let store: Arc<dyn ObjectStore> = Arc::clone(&f) as Arc<dyn ObjectStore>;
        let dir = tempfile::tempdir().unwrap();
        let node = node_configured(
            id,
            dir.path(),
            &store,
            Duration::from_secs(30),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| {
                no_placement(config);
                config.app = "shop".into();
                let cluster = config.cluster.as_mut().unwrap();
                cluster.app = "default/shop".into();
                cluster.follows_app = true;
            },
        )
        .await;
        let current = app.current().await.unwrap().unwrap();
        node.service.set_deploy_seq(current.seq);
        tokio::spawn(
            app.clone()
                .follow(node.service.clone(), Duration::from_millis(200)),
        );
        nodes.push(node);
        flaky.push(f);
        dirs.push(dir);
    }
    settle().await;
    Trio {
        nodes,
        flaky,
        shared: Arc::clone(shared),
        _dirs: dirs,
    }
}

/// ADR 0046, the gate opened: on an app finalized at the previous minor
/// version, with every node of this build, a deploy of a `peer-held`
/// class is refused naming the floor while that floor is below the
/// release that brought `peer-held` (0.12); after `cluster upgrade finalize` it
/// is accepted (manifest format 9), the nodes follow it, the class's next
/// tenure names a witness, and the owner killed under writes loses no
/// acknowledged write. Without a cluster listener no node announces
/// `witness`, and the deploy is refused naming each of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_held_class_deployed_after_the_finalize_loses_nothing() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::app_format::floor;
    use wasmkeep_cluster::upgrade::{self, Finalize};
    use wasmkeep_server::apps::{Changes, Writes};
    let this = upgrade::this_minor().unwrap();
    // An older floor than this is not taken over: at that version itself there
    // is nothing left to raise.
    let before = this.previous().unwrap().max(floor::OLDEST);
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The app as the upgrade before this one left it: finalized at the
    // previous minor version, on the recorded-head format, its markers
    // cleaned.
    shared
        .put(
            &"formats/default/shop/floor".into(),
            floor::encode(before).into(),
        )
        .await
        .unwrap();
    shared
        .put(
            &StorePath::from(wasmkeep_cluster::app_format::key("", "default", "shop")),
            wasmkeep_cluster::app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    markers_cleaned(&shared, "default", "shop").await;
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&shared), "");
    let floor = async || {
        let read = shared.get(&"formats/default/shop/floor".into()).await;
        read.unwrap().bytes().await.unwrap()
    };
    assert_eq!(
        floor().await,
        floor::encode(before),
        "as the fixture left it"
    );
    let rt = deploy_runtime();
    let app = AppRef::new(Arc::clone(&shared), "", "default", "shop");
    let strict = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![("t".to_owned(), test_actor_wasm().to_vec())]),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    let t = shop_trio(&shared).await;
    let peer_held = || Changes {
        writes: vec![("t".into(), Writes::PeerHeld)],
        ..Changes::default()
    };
    if !over_tls() {
        // No cluster listener: no node announces the word.
        let e = app
            .deploy_changes(&rt, peer_held())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            ["a (", "b (", "c ("].iter().all(|n| e.contains(n)) && e.contains("cluster listener"),
            "{e}"
        );
        return;
    }
    assert_eq!(app.current().await.unwrap().unwrap(), strict.current);
    // The finalize, as `wasmkeep cluster upgrade finalize --yes` writes it.
    // No deploy and no node's start raised it: only an operator does.
    assert_eq!(
        floor().await,
        floor::encode(before),
        "raised without a finalize"
    );
    let (now, horizon) = (now_ms(), super::upgrade::horizon());
    assert_eq!(
        upgrade::finalize_write(&bucket, "default", "shop", this, now, horizon).await,
        Ok(if before < this {
            Finalize::Raise(Some(before), this)
        } else {
            Finalize::Already(this)
        })
    );
    // Finalized, every node announcing the word, the gate open: a class
    // still strict names no witness.
    let path = "/actor/t/y/durable";
    let r = send_reachable(t.node("a").addr, "POST", path, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let key = StateRoot::new("", "default", "shop").bucket_key(Family::Owners, "t/y");
    let rec = record_at(&shared, &key).await.unwrap();
    assert_eq!(rec.witness(), None, "a strict class is strict: {rec:?}");
    assert!(!rec.carries(), "{rec:?}");
    let deployed = app.deploy_changes(&rt, peer_held()).await.unwrap();
    assert_eq!(
        app.manifest(&deployed.current.version)
            .await
            .unwrap()
            .format_number(),
        9
    );
    assert_eq!(
        deployed.diff.writes,
        vec!["t: strict -> peer-held".to_owned()]
    );
    let started = std::time::Instant::now();
    while t
        .nodes
        .iter()
        .any(|n| n.service.deploy_seq() < deployed.current.seq)
    {
        assert!(started.elapsed() < Duration::from_secs(10), "not followed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The first write acquires on `a`, naming a witness.
    let key = StateRoot::new("", "default", "shop").bucket_key(Family::Owners, "t/x");
    let path = "/actor/t/x/durable";
    let r = send_reachable(t.node("a").addr, "POST", path, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("a")),
        "{}",
        r.body
    );
    let rec = named_at(&shared, &key).await;
    let witness = rec.witness().unwrap().node.as_str().to_owned();
    level_started("shop").await;
    let other = if witness == "b" { "c" } else { "b" };
    backlog_on_a(&t, 4).await;
    t.kill("a");
    let r = served_by(&t, other, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
}

/// ADR 0046: a node started with the word withheld (`serve --no-witness`)
/// announces no `witness` and opens no store, and while it is live the
/// app's gate is closed: a `peer-held` class's tenure names no witness and
/// acknowledges at the bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_withheld_word_closes_the_gate() {
    if !over_tls() {
        return;
    }
    let t = trio_withholding(Some("c")).await;
    use object_store::ObjectStoreExt as _;
    let heartbeat = |id: &'static str| {
        let shared = Arc::clone(&t.shared);
        async move {
            let body = shared
                .get(&StorePath::from(format!("nodes/{id}")))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            wasmkeep_cluster::membership::NodeInfo::decode(&body).unwrap()
        }
    };
    assert!(heartbeat("a").await.can_witness);
    let c = heartbeat("c").await;
    assert!(!c.can_witness && c.witness_store.is_none(), "{c:?}");
    assert!(
        !t._dirs[2].path().join("witness").exists(),
        "a node that withholds the word opens no store"
    );
    for expected in 1..=3 {
        let r = send_reachable(t.node("a").addr, "POST", PATH, "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, expected.to_string().as_str()),
            "{}",
            r.body
        );
    }
    let rec = record(&t.shared).await.unwrap();
    assert_eq!(rec.witness(), None, "the gate is closed: {rec:?}");
    assert!(!rec.carries(), "{rec:?}");
}

/// The owner of an actor of a sealed app killed under writes (ADR 0051): what
/// its witness held is sealed on the witness's disk, goes to the bucket as it is
/// and opens there, and no acknowledged write is lost.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_killed_in_a_sealed_app_loses_nothing_acknowledged() {
    use futures_util::TryStreamExt as _;
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::state_keys::Use;
    if !over_tls() {
        return;
    }
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = wasmkeep_server::secrets::SecretsKey::generate().unwrap();
    let app: Arc<dyn ObjectStore> = Arc::new(super::prefixed::Prefixed(Arc::clone(&shared)));
    let root = StateRoot::new(
        &format!("{}/", super::prefixed::PREFIX),
        "default",
        "default",
    );
    super::sealed_app::seal_app(&app, &root, &key, Use::SealedOnly).await;
    let sealing = wasmkeep_server::SealingConfig {
        secrets: vec![key],
        // As a later release: this one serves no sealed app.
        serves: true,
        on: true,
        ..Default::default()
    };
    let adjust =
        |config: &mut ActorConfig| config.cluster.as_mut().unwrap().sealing = sealing.clone();
    let t = trio_on(shared, None, None, &adjust).await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    let held = held_bodies(t._dirs[t.index(witness)].path());
    assert!(!held.is_empty());
    let sealed = |body: &[u8]| body.windows(8).any(|w| w == b"WKSEAL\0\x01");
    assert!(held.iter().all(|body| sealed(body)));
    t.kill("a");
    let r = served_by(&t, other, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
    let wrote = t.node(other).service.wrote_sealed();
    assert!(wrote.contains(&"witness tail"), "{wrote:?}");
    let folder = StorePath::from(test_key(Family::History, "t/x"));
    let listed: Vec<_> = t.shared.list(Some(&folder)).try_collect().await.unwrap();
    for one in listed {
        let body = t.shared.get(&one.location).await.unwrap();
        let body = body.bytes().await.unwrap();
        assert!(body.starts_with(b"WKSEAL"), "{}", one.location);
    }
}

/// What a node's witness store holds of segments, file by file.
fn held_bodies(dir: &std::path::Path) -> Vec<Vec<u8>> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let of = |path: std::path::PathBuf| {
        if path.is_dir() {
            held_bodies(&path)
        } else if path.extension().is_some_and(|e| e == "ltx") {
            vec![std::fs::read(path).unwrap()]
        } else {
            Vec::new()
        }
    };
    entries.flat_map(|e| of(e.unwrap().path())).collect()
}

/// The segments under a node's witness store.
fn held_segments(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .map(|e| e.unwrap().path())
        .map(|p| {
            if p.is_dir() {
                held_segments(&p)
            } else {
                usize::from(p.extension().is_some_and(|e| e == "ltx"))
            }
        })
        .sum()
}

/// A node stops serving its app for a restore's fence as it does for a
/// delete, and a restore can be called off: what its witness store holds
/// (here writes acknowledged on it that the bucket lacks) stays. Only the
/// stop for a tombstone that was read removes it. One trio per test: the
/// tenure gauge `owned_by_a` waits on is the process's.
async fn fence_or_tombstone(tombstoned: bool) {
    let t = trio().await;
    let (w, _) = owned_by_a(&t).await;
    backlog_on_a(&t, 3).await;
    let store = t._dirs[t.index(w)].path().join("witness");
    assert!(held_segments(&store) > 0, "nothing held on {w}");
    let service = &t.node(w).service;
    if tombstoned {
        service.stop_for_tombstoned_app().await;
        assert_eq!(held_segments(&store), 0, "a deleted app's writes stayed");
    } else {
        service.stop_for_deleted_app().await;
        assert!(
            held_segments(&store) > 0,
            "the fence removed acknowledged writes"
        );
        for dir in &t._dirs {
            all_private(dir.path());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_fence_keeps_what_the_witness_holds() {
    if !over_tls() {
        return;
    }
    fence_or_tombstone(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tombstone_drops_what_the_witness_holds() {
    if !over_tls() {
        return;
    }
    fence_or_tombstone(true).await;
}

/// #719 (ADR 0054, amendment 25): writes acknowledged on the witness alone
/// (the uploads held) are in the holder's local file, whose sidecar is at
/// the witness's answer, before the bucket has them. With the app's
/// generation floor far above that position and the reclaim passing every
/// 300 ms, the holder's file is kept (its record names the holder and the
/// witness), and every acknowledged write is served once the uploads go.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_held_backlog_is_not_reclaimed() {
    if !over_tls() {
        return;
    }
    let t = trio_adjusted(None, None, |config| {
        let cluster = config.cluster.as_mut().unwrap();
        cluster.expiry_every = Duration::from_millis(300);
        cluster.ended_record_age = Duration::from_secs(1);
    })
    .await;
    owned_by_a(&t).await;
    backlog_on_a(&t, 3).await;
    // The generation floor far above the backlog's position.
    use object_store::ObjectStoreExt as _;
    let root = StateRoot::new("", "default", "default");
    let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
        generation: 1_000,
        markers: wasmkeep_cluster::generation_floor::Markers::Kept,
    };
    t.shared
        .put(
            &StorePath::from(format!(
                "{}{}",
                root.prefix(),
                wasmkeep_cluster::generation_floor::key(&root)
            )),
            floor.encode().into(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let db = t._dirs[0].path().join(test_dir("t")).join("x.db");
    assert!(
        db.exists(),
        "the holder's file with the backlog was removed"
    );
    assert!(
        record(&t.shared)
            .await
            .is_some_and(|r| r.witness().is_some())
    );
    t.flaky[0].hold_wal_puts.send_replace(false);
    let r = send(t.node("a").addr, "GET", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
}

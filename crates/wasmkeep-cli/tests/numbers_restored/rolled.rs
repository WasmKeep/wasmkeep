//! Two nodes, and an app that is deployed anew: from TypeScript's classes of a room, a tree
//! and a database to those that a release has as components. One node hears of it late, so for
//! a while both versions serve, and then it gets actors that the new classes have run.
//! Clients write all the while.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::*;

/// The schema of TypeScript's class (tests/guests/ts-released/src/notes.ts), which the
/// client has too.
const SCHEMA: [&str; 3] = [
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
    "CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
    "CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
];

/// A node of the app; `late`: it hears of a deploy when the bucket lets it.
struct Node {
    id: &'static str,
    late: bool,
    addr: std::net::SocketAddr,
    process: Option<Child>,
}

impl Node {
    fn start(&mut self, live: &S3, dir: &Path) {
        let log = self.log(dir);
        let file = std::fs::File::options()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let settings = if self.late {
            live.late_settings()
        } else {
            live.settings()
        };
        let mut node = command(live);
        node.envs(settings)
            .args(["serve", "--app", "acme/shop", "--bucket", BUCKET[1]])
            .args(["--listen", &self.addr.to_string(), "--node-id", self.id])
            .args(["--advertise", &format!("http://{}", self.addr)])
            .args(["--cluster-plaintext", "accept", "--blob-links", "node"])
            .arg("--data-dir")
            .arg(dir.join(self.id))
            .stderr(file)
            .stdout(Stdio::null())
            .env("RUST_LOG", "info");
        let from = std::fs::read_to_string(&log).unwrap_or_default().len();
        let mut process = node.spawn().unwrap();
        support::listening_on_since(&mut process, &log, Duration::from_secs(120), from);
        self.process = Some(process);
    }

    fn log(&self, dir: &Path) -> PathBuf {
        dir.join(format!("{}.log", self.id))
    }

    /// As a service manager ends it: its actors are handed to the other node.
    fn stop(&mut self) {
        let mut process = self.process.take().unwrap();
        let pid = process.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        assert!(process.wait().unwrap().success());
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}

/// What a writer had answered, and what it may have written without an answer.
#[derive(Default)]
struct Written {
    acknowledged: Mutex<Vec<u64>>,
    unknown: AtomicU64,
    /// The longest that it went without an answer that says yes.
    pause: Mutex<Duration>,
    refusals: Mutex<std::collections::BTreeMap<String, u32>>,
}

/// Writes one after the other, at one node and then at the other: `write` says yes, no
/// (nothing was written), or neither.
fn writer(
    stop: &Arc<AtomicBool>,
    nodes: [std::net::SocketAddr; 2],
    write: impl Fn(std::net::SocketAddr, u64) -> Result<(), (bool, String)> + Send + 'static,
) -> (Arc<Written>, std::thread::JoinHandle<()>) {
    let (stop, written) = (Arc::clone(stop), Arc::<Written>::default());
    let kept = Arc::clone(&written);
    let thread = std::thread::spawn(move || {
        let mut last = Instant::now();
        for n in 1.. {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            match write(nodes[usize::try_from(n % 2).unwrap()], n) {
                Ok(()) => {
                    let mut pause = kept.pause.lock().unwrap();
                    *pause = last.elapsed().max(*pause);
                    last = Instant::now();
                    kept.acknowledged.lock().unwrap().push(n);
                }
                Err((nothing, why)) => {
                    if !nothing {
                        kept.unknown.fetch_add(1, Ordering::Relaxed);
                    }
                    let why = why.chars().take(120).collect();
                    *kept.refusals.lock().unwrap().entry(why).or_default() += 1;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    });
    (written, thread)
}

impl Written {
    fn count(&self) -> usize {
        self.acknowledged.lock().unwrap().len()
    }
    fn say(&self, what: &str) {
        eprintln!(
            "{what}: {} written, {} unknown, longest pause {:?}, refused: {:?}",
            self.count(),
            self.unknown.load(Ordering::Relaxed),
            self.pause.lock().unwrap(),
            self.refusals.lock().unwrap()
        );
    }
}

/// Waits until each writer has written `more`.
fn all_write(written: &[&Written], more: usize, dirs: &str) {
    let from: Vec<_> = written.iter().map(|w| w.count()).collect();
    let begun = Instant::now();
    while written
        .iter()
        .zip(&from)
        .any(|(w, from)| w.count() < from + more)
    {
        if begun.elapsed().as_secs() > 90 {
            for w in written {
                w.say("stuck");
            }
            panic!("{dirs}: somebody does not write");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The actors are at the node that hears of it late: the old classes run on, and the new
/// front, pusher and clients at the other node talk to them.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_moves_to_the_released_classes_with_its_actors_at_the_late_node() {
    rolls(true).await;
}

/// They are at the other one: the new classes run them, and then the late node gets them.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_moves_to_the_released_classes_and_its_actors_come_to_the_late_node() {
    rolls(false).await;
}

async fn rolls(at_the_late_one: bool) {
    // The last TypeScript SDK that has these classes.
    let guests = "crates/wasmkeep-server/tests/guests/ts-released";
    let [room, tree, database] =
        ["big-room", "tree", "notes"].map(|w| repository(&format!("{guests}/{w}-0.21.0.wasm")));
    let front = repository("examples/ts-big-room/front.wasm");
    let there = [&room, &tree, &database, &front].map(|w| skips::is_built(w));
    if there.contains(&false) || !skips::language(super::groups::node(), "node") {
        return;
    }
    let directory = prebuilt::guest("examples/sharded-kv/directory", "sharded_kv_directory");
    let driver = prebuilt::guest(
        "crates/wasmkeep-sdk/tests/aggregate-guest",
        "aggregate_guest",
    );
    let app = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/test-actor",
        "test_actor",
    );
    let parts = [
        prebuilt::guest("examples/patterns/big-room", "patterns_big_room"),
        prebuilt::guest("examples/patterns/tree", "patterns_tree"),
        prebuilt::guest("examples/patterns/db", "patterns_db"),
    ];
    let live = S3::start("live", "us-east-1").await;
    let dir = tempfile::tempdir().unwrap();
    let settings = dir.path().join("room.env");
    std::fs::write(&settings, "CAPACITY=150\n").unwrap();
    let deploy = |[room, tree, database]: [&PathBuf; 3], config: bool| {
        let mut deploy = command(&live);
        deploy.args(["deploy", "--app", "acme/shop"]).args(BUCKET);
        deploy.arg("--front").arg(&front);
        for (class, wasm) in [
            ("room", room),
            ("pusher", room),
            ("edge", room),
            ("relay", room),
            ("leaf", tree),
            ("sum", tree),
            ("db", database),
            ("directory", &directory),
            ("driver", &driver),
            ("app", &app),
        ] {
            deploy.args(["--actor", &format!("{class}={}", wasm.display())]);
            if config && wasm == room {
                deploy.args(["--config", &format!("{class}={}", settings.display())]);
            }
        }
        done(&deploy.output().unwrap());
    };
    deploy([&room, &tree, &database], false);
    let mut a = Node {
        id: "a",
        late: false,
        addr: support::picked_port(),
        process: None,
    };
    let mut b = Node {
        id: "b",
        late: true,
        addr: support::picked_port(),
        process: None,
    };
    let nodes = [a.addr, b.addr];
    // An actor is where somebody asks for it first.
    if at_the_late_one {
        b.start(&live, dir.path());
    } else {
        a.start(&live, dir.path());
    }

    // Each at both nodes, one after the other.
    let stop = Arc::new(AtomicBool::new(false));
    let ask = |addr, method: &str, path: &str, body: &str| {
        support::request(addr, method, path, JSON, body).unwrap_or((0, "no answer".into()))
    };
    let (room_written, room_thread) = writer(&stop, nodes, move |addr, n| {
        let body = format!(r#"{{"body":"m{n}","id":"m{n}"}}"#);
        match ask(addr, "POST", "/rooms/lobby/publish?name=writer", &body) {
            (200, _) => Ok(()),
            (status, said) => Err((false, format!("{status} {said}"))),
        }
    });
    let (tree_written, tree_thread) = writer(&stop, nodes, move |addr, _| {
        let path = |what: &str| format!("/actor/driver/d/test/{what}");
        let (status, said) = ask(addr, "POST", &path("cmd/durable/tree"), "");
        if status != 200 {
            // Not even asked, or the driver was, and nobody says so.
            return Err((false, format!("{status} {said}")));
        }
        for _ in 0..300 {
            match ask(addr, "POST", &path("result"), "") {
                (200, said) if said == "ok" => return Ok(()),
                (200, said) if said != "pending" => return Err((false, said)),
                (200, _) => std::thread::sleep(Duration::from_millis(50)),
                // Its node went meanwhile: nobody knows, and the next one asks the other.
                (status, said) => return Err((false, format!("{status} {said}"))),
            }
        }
        Err((false, "no result".into()))
    });
    let (db_written, db_thread) = writer(&stop, nodes, move |addr, n| {
        let sql = format!("INSERT INTO notes (id, body) VALUES ({n}, 'n{n}')");
        let body = [&[sql.as_str()], &SCHEMA[..]].concat().join("\u{1}");
        match ask(addr, "POST", "/actor/app/w/db-client?do=exec", &body) {
            (200, said) if said == "1" => Ok(()),
            (status, said) => Err((
                said.contains("409") || said.contains("400:"),
                format!("{status} {said}"),
            )),
        }
    });
    let written = [&*room_written, &*tree_written, &*db_written];
    all_write(&written, 5, "one node");
    if at_the_late_one {
        a.start(&live, dir.path());
    } else {
        b.start(&live, dir.path());
    }
    let clients = [
        super::groups::Clients::at(a.addr, "/rooms/lobby/join?name=", 0..10),
        super::groups::Clients::at(b.addr, "/rooms/lobby/join?name=", 10..20),
    ];
    all_write(&written, 20, "both have the old version");

    // `a` has the new version, `b` hears nothing of it.
    live.hold_version(Some("prod/apps/acme/shop")).await;
    deploy([&parts[0], &parts[1], &parts[2]], true);
    let stats = |addr| support::request(addr, "GET", "/stats?name=reader", "", "");
    let begun = Instant::now();
    while !std::fs::read_to_string(a.log(dir.path()))
        .unwrap()
        .contains("seq=2")
    {
        assert!(
            begun.elapsed().as_secs() < 60,
            "a does not take the new version"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    all_write(&written, 50, "a is new, b is old");
    tokio::time::sleep(Duration::from_secs(5)).await;
    for (w, what) in written.iter().zip(["room", "tree", "database"]) {
        w.say(&format!("both versions, {what}"));
    }

    // Everything goes to `b`: also what the new classes have run.
    a.stop();
    tokio::time::sleep(Duration::from_secs(8)).await;
    for (w, what) in written.iter().zip(["room", "tree", "database"]) {
        w.say(&format!("only the old node, {what}"));
    }
    live.hold_version(None).await;
    let heard = Instant::now();
    all_write(&written, 10, "b hears of the new version");
    eprintln!(
        "each has written 10 more {:?} after b could hear",
        heard.elapsed()
    );
    a.start(&live, dir.path());
    all_write(&written, 20, "both have the new version");
    stop.store(true, Ordering::Relaxed);
    for thread in [room_thread, tree_thread, db_thread] {
        thread.join().unwrap();
    }
    for (w, what) in written.iter().zip(["room", "tree", "database"]) {
        w.say(what);
    }
    // The host's rule: no older code on what newer code has run. The late node says 503 to
    // the clients until it has the new version; the old classes run nothing.
    for w in &written {
        let refusals = w.refusals.lock().unwrap();
        let refused = refusals.keys().any(|why| why.starts_with("503"));
        assert_eq!(refused, !at_the_late_one, "{refusals:?}");
    }
    let begun = Instant::now();
    while !stats(b.addr).is_some_and(|(_, said)| said.contains(r#""capacity":150"#)) {
        assert!(begun.elapsed().as_secs() < 30, "{:?}", stats(b.addr));
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    eprintln!("the settings after {:?}", begun.elapsed());

    // Nothing that was acknowledged is missing, and nothing is there twice.
    let count = |addr, sql: &str| {
        let body = [&[sql], &SCHEMA[..]].concat().join("\u{1}");
        let (_, said) =
            support::request(addr, "POST", "/actor/app/r/db-client?do=query", "", &body).unwrap();
        said.parse::<usize>().unwrap_or_else(|_| panic!("{said}"))
    };
    let ids: Vec<_> = db_written
        .acknowledged
        .lock()
        .unwrap()
        .iter()
        .map(u64::to_string)
        .collect();
    let known = format!("SELECT count(*) FROM notes WHERE id IN ({})", ids.join(","));
    assert_eq!(count(b.addr, &known), ids.len());

    let least = tree_written.count();
    let most = least + usize::try_from(tree_written.unknown.load(Ordering::Relaxed)).unwrap();
    let begun = Instant::now();
    let paid = loop {
        let (_, said) = drive(b.addr, "read/tree");
        let paid: usize = said
            .split(',')
            .nth(2)
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        if paid >= least || begun.elapsed().as_secs() > 60 {
            break paid;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        (least..=most).contains(&paid),
        "{paid} counted, {least} to {most} added"
    );
    let (_, tree_stats) = drive(b.addr, "stats/tree");
    assert_eq!(
        tree_stats.split(',').nth(3),
        Some("0"),
        "no gaps: {tree_stats}"
    );

    let last = |body: &str| {
        body.split(r#""n":"#)
            .last()
            .and_then(|n| n.split(['}', ',']).next()?.parse().ok())
    };
    let (_, said) = support::request(
        b.addr,
        "POST",
        "/rooms/lobby/publish?name=writer",
        JSON,
        r#"{"body":"end","id":"end"}"#,
    )
    .unwrap();
    let last: u64 = last(&said).unwrap_or_else(|| panic!("{said}"));
    let begun = Instant::now();
    while clients.iter().any(|c| c.have() < last) {
        assert!(begun.elapsed().as_secs() < 90, "clients do not have {last}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let published = usize::try_from(last).unwrap();
    assert!(
        published > room_written.count(),
        "{published} numbers, {} acknowledged",
        room_written.count()
    );
    // The history has every text that was acknowledged.
    let mut texts = std::collections::BTreeSet::new();
    let mut after = "&after=1.0".to_owned();
    loop {
        let path = format!("/rooms/lobby/history?name=reader&limit=256{after}");
        let (status, page) = support::request(b.addr, "GET", &path, "", "").unwrap();
        assert_eq!(status, 200, "{page}");
        let page: serde_json::Value = serde_json::from_str(&page).unwrap();
        let messages = page["messages"].as_array().unwrap();
        for m in messages {
            assert!(
                texts.insert(m["body"].as_str().unwrap().to_owned()),
                "twice: {m}"
            );
            let at = &m["position"];
            after = format!("&after={}.{}", at["e"], at["n"]);
        }
        if page["more"] != true {
            break;
        }
    }
    for n in room_written.acknowledged.lock().unwrap().iter() {
        assert!(
            texts.contains(&format!("writer: m{n}")),
            "m{n} was acknowledged"
        );
    }
}

/// Asks the tree's driver and waits for what it says.
fn drive(addr: std::net::SocketAddr, what: &str) -> (u16, String) {
    let ask = |path: &str| {
        support::request(
            addr,
            "POST",
            &format!("/actor/driver/r/test/{path}"),
            "",
            "",
        )
        .unwrap()
    };
    assert_eq!(ask(&format!("cmd/{what}")).0, 200);
    for _ in 0..600 {
        let answer = ask("result");
        if answer.1 != "pending" {
            return answer;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("{what}: no answer");
}

//! The group of a big room, its pusher, directory and edges, when a part of it is put back
//! or deleted alone, or the whole app comes from a backup taken while the room split
//! (ADR 0040, amendment of 2026-12-26). Before, clients of one edge were refused for good,
//! or connected and heard nothing.

use super::*;

/// Clients of one room, in both halves of its space, that join again when they are closed.
pub(super) struct Clients {
    process: Child,
    said: std::sync::Arc<std::sync::Mutex<String>>,
}

impl Drop for Clients {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Clients {
    fn join(app: &App, room: &Room, names: std::ops::Range<u32>) -> Self {
        Self::at(app.addr, room.join, names)
    }

    pub(super) fn at(addr: std::net::SocketAddr, join: &str, names: std::ops::Range<u32>) -> Self {
        use std::io::BufRead as _;
        let script = repository("crates/wasmkeep-cli/tests/fixtures/room_clients.mjs");
        let mut process = Command::new("node")
            .arg(script)
            .arg(format!("ws://{addr}{join}"))
            .args([names.start.to_string(), names.end.to_string()])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = std::io::BufReader::new(process.stdout.take().unwrap()).lines();
        let said = std::sync::Arc::<std::sync::Mutex<String>>::default();
        let last = said.clone();
        std::thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                *last.lock().unwrap() = line;
            }
        });
        Self { process, said }
    }

    /// The last message that everybody has, in the half that is behind.
    pub(super) fn have(&self) -> u64 {
        let said = self.said.lock().unwrap().clone();
        let numbers: Vec<_> = said.split(' ').filter_map(|n| n.parse().ok()).collect();
        match numbers[..] {
            [_, _, _, lower, _, _, _, upper] => std::cmp::min(lower, upper),
            _ => 0,
        }
    }
}

/// How a front serves its room.
struct Room {
    name: &'static str,
    join: &'static str,
    publish: (&'static str, &'static str),
    /// Answers something with the number of the edges in it.
    edges: &'static str,
    two: fn(&str) -> bool,
}

/// The rooms of the Rust test front, at most 5 clients an edge.
const QUIET: Room = Room {
    name: "quiet",
    join: "/r6/join?room=quiet&n=0&c=",
    publish: ("GET", "/r6/publish?room=quiet"),
    edges: "/r6/children?room=quiet",
    two: |names| names.split(',').count() == 2,
};
const LEGACY: Room = Room {
    name: "legacy",
    join: "/r6/join?room=legacy&n=0&c=",
    publish: ("GET", "/r6/publish?room=legacy"),
    edges: "/r6/children?room=legacy",
    two: |names| names.split(',').count() == 2,
};
/// The TypeScript example's, at most 150.
const LOBBY: Room = Room {
    name: "lobby",
    join: "/rooms/lobby/join?name=",
    publish: ("POST", "/rooms/lobby/publish?name=writer"),
    edges: "/stats?name=reader",
    two: |stats| stats.contains(r#""edges":2"#),
};

impl Room {
    fn publish(&self, app: &App) -> u64 {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (method, path) = self.publish;
        let body = format!(r#"{{"body":"m","id":"m{id}"}}"#);
        let (status, said) = app.ask(method, path, &body);
        assert_eq!(status, 200, "{said}");
        // The number, or the positions as JSON.
        let digits = |s: &str| {
            s.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
        };
        let n = said.split(r#""n":"#).last().map(digits).unwrap();
        n.parse().unwrap_or_else(|_| panic!("{said}"))
    }

    /// Clients come until the room has a second edge; then they go.
    async fn splits(&self, app: &App, clients: std::ops::Range<u32>) {
        let more = Clients::join(app, self, clients);
        let begun = Instant::now();
        while !(self.two)(&app.ask("GET", self.edges, "").1) {
            self.publish(app);
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert!(
                begun.elapsed().as_secs() < 90,
                "{} does not split",
                self.name
            );
        }
        // The last step gives the first edge its smaller range.
        self.reaches(app, &more, 60, "after the split").await;
        drop(more);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// What is published from now on reaches every one of `clients` within `secs`.
    async fn reaches(&self, app: &App, clients: &Clients, secs: u64, when: &str) {
        let begun = Instant::now();
        let first = self.publish(app);
        while clients.have() < first {
            let said = clients.said.lock().unwrap().clone();
            let log = std::fs::read_to_string(app.dir.path().join("node.log")).unwrap();
            let group = log.lines().filter(|l| l.contains("room "));
            let group: Vec<_> = group.map(|l| l.split("line=").last().unwrap()).collect();
            assert!(
                begun.elapsed().as_secs() < secs,
                "{} {when}: message {first} did not reach all: {said}\n{}",
                self.name,
                group[group.len().saturating_sub(12)..].join("\n")
            );
            self.publish(app);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

async fn rust_rooms() -> App {
    let parts = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/room-scaling",
        "room_scaling_guest",
    );
    let front = prebuilt::guest(
        "crates/wasmkeep-server/tests/guests/room-scaling-front",
        "room_scaling_front",
    );
    let classes =
        ["room", "pusher", "edge", "relay", "directory"].map(|class| (class, parts.clone()));
    let app = App::start(&classes, Some(front)).await;
    for room in [&QUIET, &LEGACY] {
        room.publish(&app);
        // An empty edge stays, for as long as the test.
        let hold = format!("/r6/hysteresis?room={}&ms=3600000", room.name);
        assert_eq!(app.ask("GET", &hold, "").0, 200);
    }
    app
}

/// Each part by itself. An actor that was put back does not run for 31 s.
#[tokio::test(flavor = "multi_thread")]
async fn a_room_reaches_everybody_after_one_of_its_parts_was_put_back() {
    if !skips::language(node(), "node") {
        return;
    }
    let app = rust_rooms().await;
    let before = quiet_moment().await;
    // Two stay, one in each half: the room is not empty, so nothing but the refusal of its
    // edge tells the pusher.
    let stay = Clients::join(&app, &QUIET, 0..2);
    QUIET.splits(&app, 2..5).await;
    LEGACY.splits(&app, 0..5).await;
    app.restore("directory/bg:quiet", &before);
    app.restore("pusher/legacy", &before);
    let quiet = Clients::join(&app, &QUIET, 0..3);
    let legacy = Clients::join(&app, &LEGACY, 0..3);
    QUIET
        .reaches(&app, &quiet, 90, "its directory put back")
        .await;
    LEGACY
        .reaches(&app, &legacy, 90, "its pusher put back")
        .await;
    // The directory was brought forward: nobody had to change the edge.
    let edges = app.ask("GET", QUIET.edges, "").1;
    assert_eq!(edges, "edge/quiet.e1,edge/quiet.e3");
    drop((quiet, stay, legacy));

    app.delete("pusher/quiet");
    app.delete("edge/legacy.e3");
    let quiet = Clients::join(&app, &QUIET, 0..3);
    let legacy = Clients::join(&app, &LEGACY, 0..3);
    QUIET.reaches(&app, &quiet, 60, "its pusher deleted").await;
    LEGACY.reaches(&app, &legacy, 90, "an edge deleted").await;
    drop(quiet);

    // Its edges are left, with ranges from later numbers than a new pusher counts.
    app.delete("directory/bg:quiet");
    app.delete("pusher/quiet");
    let quiet = Clients::join(&app, &QUIET, 0..3);
    QUIET.reaches(&app, &quiet, 60, "only its edges left").await;
}

/// The backup lists the directory before the room splits, and the pusher and the edges
/// after: they come back as they never were at one moment. A real bucket ends a page after
/// 1,000 objects; this one does where it matters.
#[tokio::test(flavor = "multi_thread")]
async fn a_room_reaches_everybody_after_a_backup_of_the_app_taken_while_it_split() {
    if !skips::language(node(), "node") {
        return;
    }
    let mut app = rust_rooms().await;
    let two = Clients::join(&app, &QUIET, 0..2);
    QUIET.reaches(&app, &two, 60, "before").await;
    app.live
        .page_after("prod/state/acme/shop/actors/directory/");
    let mut backup = command(&app.live);
    backup.args(["backup", "create", "--app", "acme/shop"]);
    backup.args(BUCKET).args(["--to", "s3://live/archive"]);
    let backup = std::thread::spawn(move || backup.output().unwrap());
    app.live.first_page_sent().await;
    drop(two);
    QUIET.splits(&app, 0..5).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    app.live.next_page();
    done(&backup.join().unwrap());

    app.kill();
    let mut restore = command(&app.live);
    restore.args(["backup", "restore", "--app", "acme/shop"]);
    restore.args(["--bucket", "s3://live/again", "--from", "s3://live/archive"]);
    done(&restore.args(["--deploy", "backup"]).output().unwrap());
    app.serve_from("s3://live/again");
    let clients = Clients::join(&app, &QUIET, 0..3);
    QUIET.reaches(&app, &clients, 60, "restored").await;
    drop(clients);
    // And it goes on growing.
    let many = Clients::join(&app, &QUIET, 0..9);
    QUIET.reaches(&app, &many, 90, "grown").await;
    let edges = app.ask("GET", QUIET.edges, "").1;
    assert!(edges.split(',').count() > 2, "{edges}");
}

/// The room, pusher and edges of the last TypeScript SDK that has them.
#[tokio::test(flavor = "multi_thread")]
async fn a_typescript_room_reaches_everybody_after_one_of_its_parts_was_put_back() {
    let Some((classes, front)) = typescript_rooms() else {
        return;
    };
    let app = App::start(&classes, Some(front)).await;
    LOBBY.publish(&app);
    let before = quiet_moment().await;
    // Some stay, so that no edge is empty: a minute later the room would do without it.
    let stay = Clients::join(&app, &LOBBY, 0..20);
    LOBBY.splits(&app, 20..140).await;
    app.restore("directory/bg:lobby", &before);
    let new = Clients::join(&app, &LOBBY, 20..40);
    LOBBY
        .reaches(&app, &new, 90, "its directory put back")
        .await;
    app.delete("pusher/lobby");
    LOBBY.reaches(&app, &new, 60, "its pusher deleted").await;
    LOBBY
        .reaches(&app, &stay, 10, "who was there from the start")
        .await;
}

type Classes = Vec<(&'static str, PathBuf)>;

/// These four, and the directory of a release, the same for every language.
fn classes(of_the_room: &std::path::Path) -> Classes {
    let directory = prebuilt::guest("examples/sharded-kv/directory", "sharded_kv_directory");
    let own = ["room", "pusher", "edge", "relay"].map(|name| (name, of_the_room.to_owned()));
    own.into_iter().chain([("directory", directory)]).collect()
}

/// The classes of the last TypeScript SDK that has them, and the example's front.
fn typescript_rooms() -> Option<(Classes, PathBuf)> {
    let front = repository("examples/ts-big-room/front.wasm");
    let room = repository("crates/wasmkeep-server/tests/guests/ts-released/big-room-0.21.0.wasm");
    let there = skips::is_built(&front) && skips::is_built(&room);
    (there && skips::language(node(), "node")).then(|| (classes(&room), front))
}

/// The released classes take the place of TypeScript's by one deploy: nobody is closed, the
/// room goes on with its edges, and grows. Then the way back, and what a node sees that has
/// the old classes still: TypeScript's pusher refuses what the released one has written.
#[tokio::test(flavor = "multi_thread")]
async fn a_typescript_room_goes_on_with_the_released_classes() {
    let Some((typescript, front)) = typescript_rooms() else {
        return;
    };
    let released = prebuilt::guest("examples/patterns/big-room", "patterns_big_room");
    let released = classes(&released);
    let app = App::start(&typescript, Some(front.clone())).await;
    let config = app.dir.path().join("room.env");
    std::fs::write(&config, "CAPACITY=150\n").unwrap();
    let deploy = |classes: &Classes, config| {
        App::deploy_with(&app.live, classes, Some(front.clone()), config);
    };
    let edges = || app.ask("GET", LOBBY.edges, "").1;
    // TypeScript's pusher over the released one's rows answers nothing.
    let refuses = || {
        let stats = support::request(app.addr, "GET", LOBBY.edges, "", "");
        stats.is_some_and(|(status, _)| status >= 500)
    };
    LOBBY.publish(&app);
    let stay = Clients::join(&app, &LOBBY, 0..20);
    LOBBY.splits(&app, 20..140).await;

    // How often a client was refused or closed.
    let lost = || {
        let said = stay.said.lock().unwrap().clone();
        let n: Vec<u64> = said.split(' ').filter_map(|n| n.parse().ok()).collect();
        n[1] + n[2] + n[5] + n[6]
    };
    LOBBY.reaches(&app, &stay, 60, "before").await;
    let before = lost();
    deploy(&released, Some(&config));
    app.wait_for(|| edges().contains("changing"), "the released pusher");
    LOBBY.reaches(&app, &stay, 30, "deployed over").await;
    assert!((LOBBY.two)(&edges()), "{}", edges());
    let settings = r#""settings":{"capacity":150,"hysteresisMs":60000,"confirm":false,"directory":"directory/bg:lobby","fixedEdges":0}"#;
    assert!(edges().contains(settings), "{}", edges());
    assert_eq!(lost(), before, "a client was closed or refused");
    let more = Clients::join(&app, &LOBBY, 20..300);
    app.wait_for(|| !(LOBBY.two)(&edges()), "a third edge");
    LOBBY.reaches(&app, &more, 60, "grown").await;
    drop(more);

    // Back: publishing goes on, and nobody hears of it.
    deploy(&typescript, None);
    app.wait_for(refuses, "TypeScript's pusher");
    tokio::time::sleep(Duration::from_secs(12)).await;
    let unheard = LOBBY.publish(&app);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        stay.have() < unheard,
        "TypeScript's pusher took the rows over"
    );
    let new = Clients::join(&app, &LOBBY, 20..30);
    tokio::time::sleep(Duration::from_secs(3)).await;
    eprintln!(
        "meanwhile: {} | new: {}",
        stay.said.lock().unwrap(),
        new.said.lock().unwrap()
    );
    // The room grew meanwhile, which closes those that move: so only from here on.
    let before = lost();
    let gaps = || {
        let said = stay.said.lock().unwrap().clone();
        said.split("gaps=").nth(1).unwrap().to_owned()
    };
    let missed = gaps();
    // Forward again: what was published meanwhile arrives with the next message. Without one
    // the room waits for its pusher's alarm: a minute, or up to five if it came due while the
    // old class could not start.
    deploy(&released, Some(&config));
    app.wait_for(
        || edges().contains("changing"),
        "the released pusher, again",
    );
    let begun = Instant::now();
    LOBBY.reaches(&app, &stay, 60, "forward again").await;
    LOBBY.reaches(&app, &new, 60, "forward again, new").await;
    eprintln!("forward: all have it after {:?}", begun.elapsed());
    assert_eq!(gaps(), missed, "message {unheard} did not reach all");
    assert_eq!(lost(), before, "a client was closed or refused");

    // Or the way back for good: a pusher made anew goes by the directory.
    deploy(&typescript, None);
    app.wait_for(refuses, "TypeScript's pusher");
    app.delete("pusher/lobby");
    LOBBY
        .reaches(&app, &stay, 90, "its pusher deleted, back in TypeScript")
        .await;
}

/// The directory does not know of the new edge yet.
#[tokio::test(flavor = "multi_thread")]
async fn a_split_before_its_directory_knows_is_ended_by_the_released_classes() {
    a_split_goes_on("directory/", 1).await;
}

/// The directory knows, and the first edge has all of its range still.
#[tokio::test(flavor = "multi_thread")]
async fn a_split_before_the_first_edge_knows_is_ended_by_the_released_classes() {
    a_split_goes_on("edge/lobby.e1", 2).await;
}

/// TypeScript's pusher splits, and the bucket keeps this `actor`'s write waiting: so the
/// change stands at `step` when the released classes take over.
async fn a_split_goes_on(actor: &str, step: u32) {
    let Some((typescript, front)) = typescript_rooms() else {
        return;
    };
    let released = prebuilt::guest("examples/patterns/big-room", "patterns_big_room");
    let app = App::start(&typescript, Some(front.clone())).await;
    let config = app.dir.path().join("room.env");
    std::fs::write(&config, "CAPACITY=150\n").unwrap();
    LOBBY.publish(&app);
    let stay = Clients::join(&app, &LOBBY, 0..20);
    LOBBY.reaches(&app, &stay, 60, "before").await;
    let held = format!("prod/state/acme/shop/actors/{actor}");
    app.live.hold_puts(Some(&held));
    let more = Clients::join(&app, &LOBBY, 20..140);
    let at = format!("step: {step}");
    let sql = "SELECT 'step: ' || step FROM wasmkeep_room_ops";
    let stands = || {
        let mut ask = command(&app.live);
        ask.args(["actor", "sql", "acme/shop", "pusher/lobby", sql]);
        let output = ask.args(BUCKET).output().unwrap();
        String::from_utf8_lossy(&output.stdout).contains(&at) && app.live.held() > 0
    };
    app.wait_for(stands, "the split at its step");
    App::deploy_with(&app.live, &classes(&released), Some(front), Some(&config));
    let edges = || app.ask("GET", LOBBY.edges, "").1;
    app.wait_for(|| edges().contains("changing"), "the released pusher");
    let under_way = edges();
    app.live.hold_puts(None);
    app.wait_for(
        || edges().contains(r#""changing":null"#),
        "the end of the split",
    );
    eprintln!("taken over at {under_way}, then {}", edges());
    assert!((LOBBY.two)(&edges()), "{}", edges());
    LOBBY.reaches(&app, &more, 60, "after the split").await;
    LOBBY.reaches(&app, &stay, 30, "after the split").await;
    let log = std::fs::read_to_string(app.dir.path().join("node.log")).unwrap();
    let group: Vec<_> = log.lines().filter(|l| l.contains("room group")).collect();
    eprintln!("{}", group.join("\n"));
}

pub(super) fn node() -> bool {
    let version = Command::new("node").arg("--version").output();
    version.is_ok_and(|o| o.status.success())
}

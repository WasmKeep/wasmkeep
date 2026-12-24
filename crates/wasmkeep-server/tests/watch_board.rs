//! Watch's private board (examples/watch/board) on one node: closed without
//! its keys, whatever the path; checks given to the probes in turn; down when
//! two of them say so; alerts that name nothing unless told to.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorEnv, ActorService};

#[path = "support/fuel.rs"]
mod fuel;
#[path = "support/guests.rs"]
mod guests;

const OWNER: &str = "owner-key-owner-key-owner-key-0001";
const PROBES: [(&str, &str); 3] = [
    ("north", "north-key-north-key-north-key-0001"),
    ("south", "south-key-south-key-south-key-0001"),
    ("west", "west-key-west-key-west-key-west-01"),
];

fn wasm() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("../../examples/watch/board", "watch_board"))
}

struct Node {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    service: ActorService,
}

async fn start(data: &std::path::Path, settings: &str) -> Node {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 8,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, wasm());
    let mut config = ActorConfig::new(data);
    config.egress = wasmkeep_server::EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
    let mut env = ActorEnv::default();
    env.extend("board", wasmkeep_server::env::parse(settings).unwrap());
    config.env = env;
    config.access.apply("board", "existing:main").unwrap();
    let classes = vec![("board".to_owned(), component, wasm().to_vec())];
    let service = ActorService::new(runtime, config, classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(wasmkeep_server::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));
    Node {
        addr,
        stop,
        service,
    }
}

async fn stop(node: Node) {
    node.service.shutdown(Duration::from_secs(5)).await;
    let _ = node.stop.send(());
}

fn settings(more: &str) -> String {
    let probes: Vec<String> = PROBES.iter().map(|(n, k)| format!("{n}:{k}")).collect();
    format!("WATCH_KEY={OWNER}\nPROBE_KEYS={}\n{more}", probes.join(","))
}

struct Answer {
    status: u16,
    head: String,
    body: String,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|_| panic!("{} {}", self.status, self.body))
    }
}

/// One request to `board/main`; `headers` are lines ending in `\r\n`.
async fn ask(addr: SocketAddr, method: &str, path: &str, headers: &str, body: &str) -> Answer {
    raw(
        addr,
        method,
        &format!("/actor/board/main{path}"),
        headers,
        body,
    )
    .await
}

async fn raw(addr: SocketAddr, method: &str, path: &str, headers: &str, body: &str) -> Answer {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let host = if headers.contains("Host: ") {
        ""
    } else {
        "Host: t\r\n"
    };
    let request = format!(
        "{method} {path} HTTP/1.1\r\n{host}{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (head, mut rest) = raw.split_once("\r\n\r\n").unwrap();
    let mut body = String::new();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        while let Some((size, tail)) = rest.split_once("\r\n") {
            let n = usize::from_str_radix(size, 16).unwrap();
            if n == 0 {
                break;
            }
            body.push_str(&tail[..n]);
            rest = &tail[n + 2..];
        }
    } else {
        rest.clone_into(&mut body);
    }
    Answer {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        head: head.to_owned(),
        body,
    }
}

fn bearer(key: &str) -> String {
    format!("Authorization: Bearer {key}\r\n")
}

fn now() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(now.as_millis()).unwrap()
}

/// As examples/watch/checks seals: HMAC-SHA256 of `words`, a line end and
/// `body`, in hex.
fn seal(key: &str, words: &str, body: &str) -> String {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key.as_bytes());
    let tag = ring::hmac::sign(&key, format!("{words}\n{body}").as_bytes());
    tag.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn signed_as(name: &str, key: &str, what: &str, time: u64, body: &str) -> String {
    let words = format!("watch 1\nPOST\nt\n{what}\n{name}\n{time}");
    let signature = seal(key, &words, body);
    format!("X-Watch-Probe: {name}\r\nX-Watch-Time: {time}\r\nX-Watch-Signature: {signature}\r\n")
}

fn signed(probe: usize, what: &str, time: u64, body: &str) -> String {
    let (name, key) = PROBES[probe];
    signed_as(name, key, what, time, body)
}

/// A moment later than every one before it, for the times and the turns.
fn later() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = now();
    let next = |last: u64| Some(now.max(last + 1));
    let last = LAST
        .try_update(Ordering::SeqCst, Ordering::SeqCst, next)
        .unwrap();
    now.max(last + 1)
}

/// What the board signs when it gives `ids` to `probe`.
fn turn_of(probe: usize, turn: u64, ids: &[&str]) -> Value {
    let words = format!("ticket\n{}\n{turn}", PROBES[probe].0);
    json!({"turn": turn, "ticket": seal(OWNER, &words, &ids.join("\n")), "given": ids})
}

/// Sends `results` as `probe`, as the answer to a turn that gave their ids.
async fn report(addr: SocketAddr, probe: usize, results: Value) -> Answer {
    let ids: Vec<&str> = results
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    let mut body = turn_of(probe, later(), &ids);
    body["results"] = results.clone();
    send(addr, probe, &body).await
}

async fn send(addr: SocketAddr, probe: usize, report: &Value) -> Answer {
    // Not before the turn: the board refuses one that is still to come.
    tokio::time::sleep(Duration::from_millis(3)).await;
    let body = report.to_string();
    let headers = signed(probe, "report", later(), &body);
    ask(addr, "POST", "/probe/report", &headers, &body).await
}

fn fails(id: &str) -> Value {
    json!([{"id": id, "ok": false, "ms": 5, "detail": "HTTP 500"}])
}

fn works(id: &str) -> Value {
    json!([{"id": id, "ok": true, "ms": 5, "detail": "HTTP 200"}])
}

fn list(n: usize) -> String {
    let checks: Vec<Value> = (0..n)
        .map(|i| {
            json!({"id": format!("site-{i}"), "name": format!("Quince {i}"), "group": "Orchard / Web",
                   "kind": "http", "url": format!("https://quince-{i}.example.com/")})
        })
        .collect();
    json!({ "checks": checks }).to_string()
}

async fn put_list(addr: SocketAddr, list: &str) -> Value {
    let put = ask(addr, "PUT", "/list", &bearer(OWNER), list).await;
    assert_eq!(put.status, 200, "{}", put.body);
    put.json()
}

async fn status(addr: SocketAddr) -> Value {
    let status = ask(addr, "GET", "/status", &bearer(OWNER), "").await;
    assert_eq!(status.status, 200, "{}", status.body);
    status.json()
}

/// Every path of the board, and some it does not have.
const PATHS: [(&str, &str); 16] = [
    ("GET", "/"),
    ("HEAD", "/"),
    ("GET", ""),
    ("GET", "/status"),
    ("GET", "/check?id=site-0"),
    ("GET", "/check?id=none"),
    ("GET", "/list"),
    ("PUT", "/list"),
    ("DELETE", "/list"),
    ("GET", "/page.js"),
    ("GET", "/login"),
    ("POST", "/logout"),
    ("GET", "/nothing"),
    ("GET", "/probe/work"),
    ("POST", "/probe/work"),
    ("POST", "/probe/report"),
];

/// That `answer` says nothing of what the board watches, or that it is one.
fn names_nothing(what: &str, answer: &Answer) {
    let all = format!("{}{}", answer.head, answer.body).to_lowercase();
    for word in [
        "quince",
        "orchard",
        "example.com",
        "site-0",
        "north",
        "south",
        "west",
        "probe",
    ] {
        assert!(!all.contains(word), "{what} says {word:?}: {all}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_key_no_path_says_anything() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(2)).await;
    for probe in 0..3 {
        assert_eq!(report(addr, probe, works("site-0")).await.status, 200);
    }

    let past = now() - 1;
    let expired = format!("{past}.{}", seal(OWNER, &format!("session\n0\n{past}"), ""));
    let forged = format!("{}.{}", now() + 90_000, "0".repeat(64));
    let north = bearer(PROBES[0].1);
    let strangers = [
        String::new(),
        "Authorization: Basic b3duZXI6a2V5\r\n".to_owned(),
        bearer(""),
        bearer(&OWNER[1..]),
        // A probe's key is not the owner's.
        north,
        format!("Cookie: watch_session={expired}\r\n"),
        format!("Cookie: watch_session={forged}\r\n"),
        "X-Wasmkeep-Caller: default/board/main\r\n".to_owned(),
    ];
    for headers in &strangers {
        for (method, path) in PATHS {
            let answer = ask(addr, method, path, headers, "").await;
            let what = format!("{method} {path} {headers:?}");
            assert!(
                matches!(answer.status, 401 | 404),
                "{what}: {}",
                answer.status
            );
            names_nothing(&what, &answer);
        }
    }
    // No other board can be made from outside, and nothing else is served.
    for path in [
        "/",
        "/actor/board/other/",
        "/actor/board/",
        "/actor/hub/main/",
        "/list",
    ] {
        let answer = raw(addr, "GET", path, "", "").await;
        assert!(
            matches!(answer.status, 400 | 404),
            "{path}: {}",
            answer.status
        );
        names_nothing(path, &answer);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_configuration_shows_nothing_at_all() {
    let north = format!("north:{}", PROBES[0].1);
    for settings in [
        String::new(),
        format!("WATCH_KEY={OWNER}"),
        format!("PROBE_KEYS={north}"),
        format!("WATCH_KEY=\nPROBE_KEYS={north}"),
        format!("WATCH_KEY=short\nPROBE_KEYS={north}"),
        format!("WATCH_KEY={OWNER}\nPROBE_KEYS="),
        format!("WATCH_KEY={OWNER}\nPROBE_KEYS=north:short"),
        format!("WATCH_KEY={OWNER}\nPROBE_KEYS={north},{north}"),
        format!("WATCH_KEY={OWNER}\nPROBE_KEYS=north:{OWNER}"),
    ] {
        // A board that was open before, with something to show.
        let data = tempfile::tempdir().unwrap();
        let good = start(data.path(), &self::settings("")).await;
        put_list(good.addr, &list(1)).await;
        stop(good).await;
        let node = start(data.path(), &settings).await;
        for headers in [String::new(), bearer(OWNER), bearer(""), bearer("short")] {
            for (method, path) in PATHS {
                let answer = ask(node.addr, method, path, &headers, "").await;
                assert_eq!(answer.status, 503, "{method} {path} with {settings:?}");
                names_nothing(path, &answer);
            }
        }
        let login = ask(node.addr, "POST", "/login", "", "key=").await;
        assert_eq!(login.status, 503);
        stop(node).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_in_gives_a_cookie_that_reads_only() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(1)).await;
    let form = "Content-Type: application/x-www-form-urlencoded\r\n";
    let wrong = ask(addr, "POST", "/login", form, "key=wrong").await;
    assert_eq!(wrong.status, 401);
    assert!(!wrong.head.to_lowercase().contains("set-cookie"));

    let good = ask(addr, "POST", "/login", form, &format!("key={OWNER}")).await;
    assert_eq!(good.status, 303, "{}", good.body);
    assert!(!good.head.contains(OWNER), "the cookie is not the key");
    let cookie = good
        .head
        .lines()
        .find_map(|l| {
            l.to_lowercase()
                .starts_with("set-cookie:")
                .then(|| l[11..].trim())
        })
        .unwrap();
    for part in [
        "HttpOnly",
        "Secure",
        "SameSite=Strict",
        "Path=/actor/board/main",
        "Max-Age=2592000",
    ] {
        assert!(cookie.contains(part), "{part} in {cookie}");
    }
    let sent = format!("Cookie: a=b; {}\r\n", cookie.split(';').next().unwrap());
    for path in ["/", "/status", "/list", "/page.js", "/check?id=site-0"] {
        let answer = ask(addr, "GET", path, &sent, "").await;
        assert_eq!(answer.status, 200, "{path}");
        assert!(
            answer
                .head
                .to_lowercase()
                .contains("cache-control: no-store")
        );
    }
    // Another site could make a browser send it: it changes nothing.
    let put = ask(addr, "PUT", "/list", &sent, &list(2)).await;
    assert_eq!(put.status, 401);
    assert_eq!(status(addr).await["checks"].as_array().unwrap().len(), 1);

    // No number of wrong keys shuts the owner out: any page in his browser
    // could send them.
    for _ in 0..30 {
        let wrong = ask(addr, "POST", "/login", form, "key=wrong").await;
        assert_eq!(wrong.status, 401);
        assert_eq!(
            ask(addr, "GET", "/status", &bearer("wrong"), "")
                .await
                .status,
            401
        );
    }
    let again = ask(addr, "POST", "/login", form, &format!("key={OWNER}")).await;
    assert_eq!(again.status, 303);
    status(addr).await;

    // Signing out ends the session itself, and so every copy of the cookie.
    let stranger = ask(addr, "POST", "/logout", "", "").await;
    assert_eq!(stranger.status, 401);
    assert_eq!(ask(addr, "GET", "/status", &sent, "").await.status, 200);
    assert_eq!(ask(addr, "POST", "/logout", &sent, "").await.status, 303);
    assert_eq!(ask(addr, "GET", "/status", &sent, "").await.status, 401);
    let new = ask(addr, "POST", "/login", form, &format!("key={OWNER}")).await;
    assert_eq!(new.status, 303);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_needs_its_own_signature() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(1)).await;
    let mut report = turn_of(0, now(), &["site-0"]);
    report["results"] = fails("site-0");
    let body = &report.to_string();
    let time = now() + 5;
    let good = signed(0, "report", time, body);
    // Signed for this host, and sent to another one's name.
    let moved = format!("Host: u\r\n{good}");
    let answer = ask(addr, "POST", "/probe/report", &moved, body).await;
    assert_eq!(answer.status, 401);
    let signature = |words: String| {
        format!(
            "X-Watch-Probe: north\r\nX-Watch-Time: {time}\r\nX-Watch-Signature: {}\r\n",
            seal(PROBES[0].1, &words, body)
        )
    };
    for (what, headers, body, wanted) in [
        ("another body", good.clone(), "{\"results\":[]}", 401),
        ("another name", good.replace("north", "south"), body, 401),
        (
            "a name nobody has",
            good.replace("north", "east"),
            body,
            401,
        ),
        (
            "a name nobody has, with the key that stands in for it",
            signed_as(
                "east",
                "no probe has this key, whatever the name",
                "report",
                time,
                body,
            ),
            body,
            401,
        ),
        ("for another path", signed(0, "work", time, body), body, 401),
        (
            "for another host",
            signature(format!("watch 1\nPOST\nu\nreport\nnorth\n{time}")),
            body,
            401,
        ),
        (
            "with another method",
            signature(format!("watch 1\nPUT\nt\nreport\nnorth\n{time}")),
            body,
            401,
        ),
        ("old", signed(0, "report", time - 600_000, body), body, 409),
        ("good", good.clone(), body, 200),
        ("a replay", good, body, 409),
        // The same turn at another time: a probe whose answer was lost.
        ("again", signed(0, "report", time + 1, body), body, 200),
        (
            "not a report",
            signed(0, "report", time + 2, "[]"),
            "[]",
            400,
        ),
    ] {
        let answer = ask(addr, "POST", "/probe/report", &headers, body).await;
        assert_eq!(answer.status, wanted, "{what}: {}", answer.body);
    }
    // One failure, not two.
    assert_eq!(fails_kept(data.path(), "north"), 1);

    // Work is not given twice for one request either.
    let headers = signed(0, "work", now() + 100, "");
    assert_eq!(
        ask(addr, "POST", "/probe/work", &headers, "").await.status,
        200
    );
    assert_eq!(
        ask(addr, "POST", "/probe/work", &headers, "").await.status,
        409
    );
}

fn db(data: &std::path::Path) -> rusqlite::Connection {
    rusqlite::Connection::open(data.join("state/default/default/actors/board/main.db")).unwrap()
}

/// Failures in a row that `probe` saw of `site-0`.
fn fails_kept(data: &std::path::Path, probe: &str) -> i64 {
    let sql = "SELECT fails FROM seen WHERE id = 'site-0' AND probe = ?1";
    db(data).query_row(sql, [probe], |r| r.get(0)).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_report_speaks_once_of_what_was_given_and_of_nothing_else() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(3)).await;
    let result = |id: &str| json!({"id": id, "ok": false, "ms": 1, "detail": "HTTP 500"});
    // Twenty words on one check, and one on a check it was not given.
    let mut report = turn_of(0, later(), &["site-0", "site-2"]);
    let mut results = vec![result("site-0"); 20];
    results.push(result("site-1"));
    report["results"] = results.into();
    assert_eq!(send(addr, 0, &report).await.status, 200);
    assert_eq!(fails_kept(data.path(), "north"), 1);
    let one = ask(addr, "GET", "/check?id=site-1", &bearer(OWNER), "").await;
    assert_eq!(one.json()["seen"], json!([]));
    // A turn that the board did not give, to this probe, lately.
    let mut wider = turn_of(0, later(), &["site-0"]);
    wider["results"] = json!([result("site-0")]);
    wider["given"] = json!(["site-0", "site-1"]);
    let mut other = turn_of(1, later(), &["site-0"]);
    other["results"] = json!([result("site-0")]);
    let mut old = turn_of(0, now() - 200_000, &["site-0"]);
    old["results"] = json!([result("site-0")]);
    let mut early = turn_of(0, now() + 60_000, &["site-0"]);
    early["results"] = json!([result("site-0")]);
    for (what, report) in [
        ("wider", wider),
        ("another's", other),
        ("old", old),
        ("early", early),
    ] {
        assert_eq!(send(addr, 0, &report).await.status, 400, "{what}");
    }
    assert_eq!(fails_kept(data.path(), "north"), 1);
    // What the board gives, it takes.
    let headers = signed(2, "work", later(), "");
    let work = ask(addr, "POST", "/probe/work", &headers, "").await.json();
    let given: Vec<Value> = work["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].clone())
        .collect();
    let results: Vec<Value> = given
        .iter()
        .map(|id| result(id.as_str().unwrap()))
        .collect();
    let answer =
        json!({"turn": work["turn"], "ticket": work["ticket"], "given": given, "results": results});
    assert_eq!(send(addr, 2, &answer).await.status, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_check_goes_to_one_probe_a_minute() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(60)).await;
    for probe in 0..3 {
        report(addr, probe, json!([])).await;
    }
    // Not across the change of a minute, which would give them all again.
    let left = 60_000 - (now() + 2_000) % 60_000;
    if left < 5_000 {
        tokio::time::sleep(Duration::from_millis(left + 100)).await;
    }
    let mut given: Vec<String> = Vec::new();
    for round in 0..2 {
        for probe in 0..3 {
            let headers = signed(probe, "work", later(), "");
            let work = ask(addr, "POST", "/probe/work", &headers, "").await;
            assert_eq!(work.status, 200, "{}", work.body);
            let checks = work.json()["checks"].as_array().unwrap().clone();
            // The second time in one minute there is nothing left to do.
            assert_eq!(checks.is_empty(), round == 1, "round {round}");
            given.extend(checks.iter().map(|c| c["id"].as_str().unwrap().to_owned()));
        }
    }
    given.sort();
    let all = given.len();
    given.dedup();
    assert_eq!((all, given.len()), (60, 60), "every check once");
}

/// A webhook that takes everything, and keeps the bodies.
async fn webhook() -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    strict_webhook(Arc::new(AtomicU16::new(204))).await
}

/// One that answers `status`, and like Discord 400 to a message of more than
/// 2,000 characters. It keeps the bodies it took.
async fn strict_webhook(status: Arc<AtomicU16>) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&bodies);
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut buffer = [0u8; 4096];
            let body = loop {
                let n = stream.read(&mut buffer).await.unwrap();
                raw.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&raw).into_owned();
                if n == 0 || text.ends_with('}') || text.ends_with("}\r\n0\r\n\r\n") {
                    break text;
                }
            };
            let json = body.split_once("\r\n\r\n").unwrap().1;
            let json = &json[json.find('{').unwrap()..=json.rfind('}').unwrap()];
            let said = serde_json::from_str::<Value>(json).unwrap()["content"]
                .as_str()
                .unwrap()
                .to_owned();
            let mut code = status.load(Ordering::SeqCst);
            if said.chars().count() > 2_000 {
                code = 400;
            }
            if code < 300 {
                kept.lock().unwrap().push(said);
            }
            let answer =
                format!("HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    });
    (addr, bodies)
}

async fn wait_for(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < limit, "{what} within {limit:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn down_is_what_two_probes_see_and_one_message_tells_it() {
    let data = tempfile::tempdir().unwrap();
    let (hook, sent) = webhook().await;
    let node = start(
        data.path(),
        &settings(&format!("WEBHOOK_URL=http://{hook}/hook")),
    )
    .await;
    let addr = node.addr;
    put_list(addr, &list(3)).await;
    let state =
        |status: &Value, i: usize| status["checks"][i]["state"].as_str().unwrap().to_owned();
    for probe in 0..3 {
        report(addr, probe, works("site-0")).await;
    }
    let before = status(addr).await;
    assert_eq!(
        (state(&before, 0), state(&before, 1)),
        ("up".into(), "unknown".into())
    );

    // One place that cannot reach it: up, and said so.
    for _ in 0..5 {
        report(addr, 0, fails("site-0")).await;
    }
    let alone = status(addr).await;
    assert_eq!(state(&alone, 0), "up");
    assert_eq!(alone["checks"][0]["failing"], 1);
    assert_eq!(alone["checks"][0]["detail"], "HTTP 500");
    // A second one: down.
    report(addr, 1, fails("site-0")).await;
    assert_eq!(state(&status(addr).await, 0), "down");
    // Up again once fewer than two see it fail.
    report(addr, 1, works("site-0")).await;
    let after = status(addr).await;
    assert_eq!(state(&after, 0), "up");
    let events: Vec<&str> = after["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["state"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["up", "down"], "newest first");

    // The three alerts of these seconds come as one message, without a name.
    let soon = i64::try_from(now() / 1_000).unwrap() + 86_400;
    let ends =
        json!([{"id": "site-1", "ok": true, "ms": 1, "detail": "HTTP 200", "cert_until": soon}]);
    report(addr, 2, ends).await;
    wait_for("the message", Duration::from_secs(20), || {
        !sent.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let sent = sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        sent[0].contains(
            "Watch: 1 down, 1 up again, 1 with a certificate that ends soon. Open Watch for the names."
        ),
        "{sent:?}"
    );
    assert!(!sent[0].to_lowercase().contains("quince"), "{sent:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_probe_is_told_and_its_word_no_longer_counts() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    put_list(node.addr, &list(1)).await;
    for probe in 0..3 {
        report(node.addr, probe, works("site-0")).await;
    }
    stop(node).await;
    // Two of them said nothing for almost four minutes.
    let changed = db(data.path())
        .execute(
            "UPDATE probes SET news = news - 235000 WHERE name <> 'north'",
            [],
        )
        .unwrap();
    assert_eq!(changed, 2);
    let (hook, sent) = webhook().await;
    let names = format!("ALERT_NAMES=yes\nWEBHOOK_URL=http://{hook}/hook");
    let node = start(data.path(), &settings(&names)).await;
    let addr = node.addr;
    tokio::time::sleep(Duration::from_secs(6)).await;
    // The one that is left is enough, and the message says that it is one.
    for _ in 0..3 {
        report(addr, 0, fails("site-0")).await;
    }
    // A silent one that asks for work gets none until it reports again.
    let work = ask(
        addr,
        "POST",
        "/probe/work",
        &signed(1, "work", later(), ""),
        "",
    )
    .await;
    assert_eq!(work.json()["checks"], json!([]));
    let now = status(addr).await;
    assert_eq!(now["checks"][0]["state"], "down");
    assert_eq!(now["probes"][1]["silent"], true, "{}", now["probes"]);
    wait_for("the message", Duration::from_secs(20), || {
        !sent.lock().unwrap().is_empty()
    })
    .await;
    let message = sent.lock().unwrap()[0].clone();
    for part in [
        "No news from probe south for 4 minutes.",
        "No news from probe west for 4 minutes.",
        "DOWN: Quince 0 (Orchard / Web): HTTP 500. Seen by one place only.",
    ] {
        assert!(message.contains(part), "{part} in {message}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_list_is_taken_whole_or_not_at_all() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    let said = put_list(addr, &list(3)).await;
    assert_eq!(
        said,
        json!({"checks": 3, "added": 3, "changed": 0, "removed": 0})
    );
    let mut wrong: Value = serde_json::from_str(&list(4)).unwrap();
    wrong["checks"][3]["every_s"] = 5.into();
    let put = ask(addr, "PUT", "/list", &bearer(OWNER), &wrong.to_string()).await;
    assert_eq!(put.status, 400);
    assert!(
        put.body.contains("site-3") && put.body.contains("every_s"),
        "{}",
        put.body
    );
    let empty = ask(addr, "PUT", "/list", &bearer(OWNER), "{\"checks\":[]}").await;
    assert_eq!(empty.status, 400);
    assert_eq!(status(addr).await["checks"].as_array().unwrap().len(), 3);

    report(addr, 0, works("site-0")).await;
    let said = put_list(addr, &list(1).replace("Quince 0", "Pear")).await;
    assert_eq!(
        said,
        json!({"checks": 1, "added": 0, "changed": 1, "removed": 2})
    );
    // The name changed, not the target: its history stays.
    let after = status(addr).await;
    assert_eq!(after["checks"][0]["name"], "Pear");
    assert_eq!(after["checks"][0]["d30"], "1:0");
    let read = ask(addr, "GET", "/list", &bearer(OWNER), "").await;
    assert_eq!(
        put_list(addr, &read.body).await["changed"],
        0,
        "the list can be sent back"
    );
}

/// A report on `n` checks that all work, or all fail.
fn all(n: usize, ok: bool) -> Value {
    let soon = now() / 1_000 + 5 * 86_400;
    let one = |i| json!({"id": format!("site-{i}"), "ok": ok, "ms": 5, "detail": "HTTP 500", "cert_until": soon});
    (0..n).map(one).collect()
}

/// When everything falls, it is in one report: the largest one must stay far
/// from an event's limits. Neither measure depends on this machine's speed:
/// the statements, which cost time in the host, must be as many for 300
/// checks as for 3, and no event may use a fifth of the fuel that 50 ms of
/// CPU, the budget by default, is counted as (500 million, as in big_room.rs).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_costs_no_more_statements_when_everything_falls() {
    let mut counts = Vec::new();
    for n in [3, 300] {
        let data = tempfile::tempdir().unwrap();
        let node = start(data.path(), &settings("")).await;
        let addr = node.addr;
        let list = list(n).replace("\"kind\"", "\"retries\":0,\"kind\"");
        put_list(addr, &list).await;
        let mut count = Vec::new();
        for (ok, state) in [(true, "up"), (false, "down"), (true, "up")] {
            for probe in 0..3 {
                let answer = report(addr, probe, all(n, ok)).await;
                assert_eq!(answer.status, 200, "{}", answer.body);
                count.push(answer.json()["statements"].as_u64().unwrap());
            }
            let now = status(addr).await;
            let checks = now["checks"].as_array().unwrap();
            assert_eq!(checks.iter().filter(|c| c["state"] == state).count(), n);
        }
        // Everything moves elsewhere, and goes.
        put_list(addr, &list.replace("example.com", "example.net")).await;
        put_list(addr, &self::list(1)).await;
        counts.push(count);
    }
    // Three more in the first report of an hour: old history goes.
    let mut pairs = counts[0].iter().zip(&counts[1]);
    assert!(pairs.all(|(few, many)| *many <= few + 3), "{counts:?}");
    assert!(counts[1].iter().all(|n| *n <= 30), "{counts:?}");
    fuel::assert_ceiling(100_000_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_message_does_not_hold_up_the_next_ones() {
    let data = tempfile::tempdir().unwrap();
    let code = Arc::new(AtomicU16::new(204));
    let (hook, sent) = strict_webhook(Arc::clone(&code)).await;
    let names = format!("ALERT_NAMES=yes\nWEBHOOK_URL=http://{hook}/hook");
    let node = start(data.path(), &settings(&names)).await;
    let addr = node.addr;
    // A machine falls with forty checks, whose names are long.
    let mut checks: Value = serde_json::from_str(&list(41)).unwrap();
    for check in checks["checks"].as_array_mut().unwrap() {
        check["name"] = format!("{} {}", check["name"].as_str().unwrap(), "x".repeat(150)).into();
        check["retries"] = 0.into();
    }
    put_list(addr, &checks.to_string()).await;
    let all: Vec<Value> = (0..40)
        .map(|i| fails(&format!("site-{i}"))[0].clone())
        .collect();
    for probe in 0..2 {
        assert_eq!(report(addr, probe, all.clone().into()).await.status, 200);
    }
    let limit = Duration::from_secs(20);
    wait_for("the long message", limit, || {
        !sent.lock().unwrap().is_empty()
    })
    .await;
    let message = sent.lock().unwrap()[0].clone();
    assert!(
        message.chars().count() <= 1_900,
        "{}",
        message.chars().count()
    );
    let named = message.lines().filter(|l| l.starts_with("DOWN: ")).count();
    assert!(named > 5, "{message}");
    assert!(
        message.ends_with(&format!("And {} more.", 40 - named)),
        "{message}"
    );

    // One that the webhook refuses is given up, and the page says so.
    code.store(400, Ordering::SeqCst);
    for probe in 0..2 {
        report(addr, probe, works("site-0")).await;
    }
    let started = Instant::now();
    while status(addr).await["refused"] != 1 {
        assert!(started.elapsed() < limit, "the refusal shows");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // One that is only busy is asked again; a later alert comes with it.
    code.store(503, Ordering::SeqCst);
    for probe in 0..2 {
        report(addr, probe, fails("site-40")).await;
    }
    tokio::time::sleep(Duration::from_secs(12)).await;
    let now = status(addr).await;
    assert_eq!((&now["waiting"], &now["refused"]), (&1.into(), &1.into()));
    // Half a minute later, brought forward.
    stop(node).await;
    db(data.path())
        .execute("UPDATE settings SET v = 0 WHERE k = 'retry_at'", [])
        .unwrap();
    code.store(204, Ordering::SeqCst);
    let node = start(data.path(), &settings(&names)).await;
    report(node.addr, 0, json!([])).await;
    wait_for("the next message", limit, || {
        sent.lock().unwrap().len() == 2
    })
    .await;
    let next = sent.lock().unwrap()[1].clone();
    assert!(next.starts_with("DOWN: Quince 40 "), "{next}");
    assert_eq!(next.lines().count(), 1, "not the refused one: {next}");
}

/// Alerts kept, by kind.
fn alerts_kept(data: &std::path::Path, kind: &str) -> i64 {
    let sql = "SELECT count(*) FROM alerts WHERE kind = ?1";
    db(data).query_row(sql, [kind], |r| r.get(0)).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_is_told_once_a_day_whichever_machine_answers() {
    let data = tempfile::tempdir().unwrap();
    // No webhook: the warning must not be used up by that.
    let node = start(data.path(), &settings("")).await;
    put_list(node.addr, &list(1)).await;
    let soon = i64::try_from(now() / 1_000).unwrap() + 5 * 86_400;
    let ends =
        |at: i64| json!([{"id": "site-0", "ok": true, "ms": 1, "detail": "", "cert_until": at}]);
    // Two machines behind one name, with certificates of their own.
    for i in 0..6 {
        report(node.addr, 0, ends(soon + i % 2 * 86_400)).await;
    }
    assert_eq!(alerts_kept(data.path(), "certificate"), 1);
    // The day after, it still is not renewed.
    stop(node).await;
    db(data.path())
        .execute("UPDATE checks SET cert_told = cert_told - 86400000", [])
        .unwrap();
    let node = start(data.path(), &settings("")).await;
    for _ in 0..2 {
        report(node.addr, 0, ends(soon)).await;
    }
    assert_eq!(alerts_kept(data.path(), "certificate"), 2);
    // Renewed.
    stop(node).await;
    db(data.path())
        .execute("UPDATE checks SET cert_told = cert_told - 86400000", [])
        .unwrap();
    let node = start(data.path(), &settings("")).await;
    report(node.addr, 0, ends(soon + 90 * 86_400)).await;
    assert_eq!(alerts_kept(data.path(), "certificate"), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_no_probe_can_make_is_told_once() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(2)).await;
    let unable =
        json!([{"id": "site-0", "ok": null, "ms": 0, "detail": "this probe may not ping"}]);
    // One can: the check is watched.
    report(addr, 2, works("site-0")).await;
    for _ in 0..3 {
        for probe in 0..2 {
            report(addr, probe, unable.clone()).await;
        }
    }
    assert_eq!(alerts_kept(data.path(), "unable"), 0);
    for _ in 0..3 {
        for probe in 0..3 {
            report(addr, probe, unable.clone()).await;
        }
    }
    assert_eq!(alerts_kept(data.path(), "unable"), 1);
    let now = status(addr).await;
    assert_eq!(now["checks"][0]["unable"], true);
    assert_eq!(now["checks"][0]["detail"], "this probe may not ping");
    // Once one can again, it is watched, and a next time is told again.
    report(addr, 0, works("site-0")).await;
    assert_eq!(status(addr).await["checks"][0]["unable"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn after_the_board_was_away_it_blames_no_probe_and_hears_two() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    put_list(
        node.addr,
        &list(20).replace("\"kind\"", "\"retries\":0,\"kind\""),
    )
    .await;
    let all = |ok: bool| -> Value {
        let one = |i| json!({"id": format!("site-{i}"), "ok": ok, "ms": 1, "detail": "HTTP 500"});
        (0..20).map(one).collect()
    };
    for probe in 0..3 {
        report(node.addr, probe, all(true)).await;
    }
    stop(node).await;
    // An hour passes.
    let db = db(data.path());
    db.execute("UPDATE probes SET news = news - 3600000", [])
        .unwrap();
    db.execute("UPDATE seen SET at = at - 3600000", []).unwrap();
    drop(db);
    let (hook, sent) = webhook().await;
    let names = format!("ALERT_NAMES=yes\nWEBHOOK_URL=http://{hook}/hook");
    let node = start(data.path(), &settings(&names)).await;
    let addr = node.addr;
    // The first to come back has lost its way out: it alone judges nothing.
    for _ in 0..4 {
        assert_eq!(report(addr, 0, all(false)).await.status, 200);
    }
    let now = status(addr).await;
    let up = now["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["state"] == "up")
        .count();
    assert_eq!(up, 20);
    assert!(
        now["probes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["silent"] == false),
        "{}",
        now["probes"]
    );
    wait_for("the message", Duration::from_secs(20), || {
        !sent.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let sent = sent.lock().unwrap().clone();
    assert_eq!(sent, ["Watch itself was away for about 60 minutes."]);
    // A second one that sees it is enough again.
    report(addr, 1, all(false)).await;
    assert_eq!(status(addr).await["checks"][0]["state"], "down");
}

//! Watch's private board (examples/watch/board) on one node: closed without
//! its keys, whatever the path; checks given to the probes in turn; down when
//! two of them say so; alerts that name nothing unless told to.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorEnv, ActorService};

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
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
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

/// As examples/watch/checks signs a probe's request.
fn sign(key: &str, what: &str, probe: &str, time: u64, body: &str) -> String {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key.as_bytes());
    let text = format!("watch 1\n{what}\n{probe}\n{time}\n{body}");
    let tag = ring::hmac::sign(&key, text.as_bytes());
    tag.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn signed(probe: usize, what: &str, time: u64, body: &str) -> String {
    let (name, key) = PROBES[probe];
    let signature = sign(key, what, name, time, body);
    format!("X-Watch-Probe: {name}\r\nX-Watch-Time: {time}\r\nX-Watch-Signature: {signature}\r\n")
}

/// Sends `results` as `probe`, each report later than the one before.
async fn report(addr: SocketAddr, probe: usize, results: Value) -> Answer {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let time = LAST.fetch_max(now(), Ordering::SeqCst).max(now()) + 1;
    LAST.store(time, Ordering::SeqCst);
    let body = json!({ "results": results }).to_string();
    let headers = signed(probe, "report", time, &body);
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

    let expired = format!(
        "{}.{}",
        now() - 1,
        sign(OWNER, "session", "", now() - 1, "")
    );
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
        // The paths of a header are few enough not to reach the limit of
        // wrong keys: that has a test of its own.
        let paths = if headers.contains("Bearer") {
            &PATHS[..5]
        } else {
            &PATHS[..]
        };
        for (method, path) in paths {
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

    // Wrong keys run out, for the form and for the header alike; the cookie
    // and the probes are not held up by them.
    let mut last = 0;
    for i in 0..25 {
        last = if i % 2 == 0 {
            ask(addr, "POST", "/login", form, "key=wrong").await.status
        } else {
            ask(addr, "GET", "/status", &bearer("wrong"), "")
                .await
                .status
        };
    }
    assert_eq!(last, 429);
    let right = ask(addr, "POST", "/login", form, &format!("key={OWNER}")).await;
    assert_eq!(right.status, 429, "no guess is looked at any more");
    assert_eq!(ask(addr, "GET", "/status", &sent, "").await.status, 200);
    assert_eq!(report(addr, 0, works("site-0")).await.status, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_needs_its_own_signature() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(1)).await;
    let body = json!({ "results": fails("site-0") }).to_string();
    let time = now();
    let good = signed(0, "report", time, &body);
    for (what, headers, body, wanted) in [
        ("another body", good.clone(), "{\"results\":[]}", 401),
        ("another name", good.replace("north", "south"), &body, 401),
        (
            "a name nobody has",
            good.replace("north", "east"),
            &body,
            401,
        ),
        (
            "for another path",
            signed(0, "work", time, &body),
            &body,
            401,
        ),
        (
            "old",
            signed(0, "report", time - 600_000, &body),
            &body,
            409,
        ),
        ("not a report", signed(0, "report", time, "[]"), "[]", 400),
        ("good", good.clone(), &body, 200),
        // Taken once: sent again, it is not a second failure.
        ("again", good.clone(), &body, 200),
        ("again", good, &body, 200),
    ] {
        let answer = ask(addr, "POST", "/probe/report", &headers, body).await;
        assert_eq!(answer.status, wanted, "{what}: {}", answer.body);
    }
    let one = ask(addr, "GET", "/check?id=site-0", &bearer(OWNER), "").await;
    assert_eq!(one.json()["seen"].as_array().unwrap().len(), 1);
    assert_eq!(status(addr).await["checks"][0]["state"], "unknown");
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
            let headers = signed(probe, "work", now(), "");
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

/// A webhook that keeps the bodies it gets.
async fn webhook() -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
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
            kept.lock().unwrap().push(body);
            let _ = stream
                .write_all(b"HTTP/1.1 204 X\r\nConnection: close\r\n\r\n")
                .await;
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
    assert_eq!(events, ["up", "down", "up"]);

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
    // Two of them stop talking ten minutes ago.
    let db = data
        .path()
        .join("state/default/default/actors/board/main.db");
    {
        let db = rusqlite::Connection::open(&db).unwrap();
        let changed = db
            .execute(
                "UPDATE probes SET news = news - 600000 WHERE name <> 'north'",
                [],
            )
            .unwrap();
        assert_eq!(changed, 2);
    }
    let (hook, sent) = webhook().await;
    let names = format!("ALERT_NAMES=yes\nWEBHOOK_URL=http://{hook}/hook");
    let node = start(data.path(), &settings(&names)).await;
    let addr = node.addr;
    // The one that is left is enough, and the message says that it is one.
    for _ in 0..3 {
        report(addr, 0, fails("site-0")).await;
    }
    // A silent one that asks for work gets none until it reports again.
    let time = self::now();
    let work = ask(
        addr,
        "POST",
        "/probe/work",
        &signed(1, "work", time, ""),
        "",
    )
    .await;
    assert_eq!(work.body, r#"{"checks":[]}"#);
    let now = status(addr).await;
    assert_eq!(now["checks"][0]["state"], "down");
    assert_eq!(now["probes"][1]["silent"], true, "{}", now["probes"]);
    wait_for("the message", Duration::from_secs(20), || {
        !sent.lock().unwrap().is_empty()
    })
    .await;
    let message = sent.lock().unwrap()[0].clone();
    for part in [
        "No news from probe south for 10 minutes.",
        "No news from probe west for 10 minutes.",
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

/// The largest list, all in one report: within the event's limits.
#[tokio::test(flavor = "multi_thread")]
async fn the_largest_list_fits_in_one_report() {
    let data = tempfile::tempdir().unwrap();
    let node = start(data.path(), &settings("")).await;
    let addr = node.addr;
    put_list(addr, &list(300)).await;
    let results: Vec<Value> = (0..300)
        .map(|i| json!({"id": format!("site-{i}"), "ok": false, "ms": 5, "detail": "HTTP 500", "cert_until": 4_000_000_000u64}))
        .collect();
    for _ in 0..4 {
        for probe in 0..2 {
            let answer = report(addr, probe, results.clone().into()).await;
            assert_eq!(answer.status, 200, "{}", answer.body);
        }
    }
    let all = status(addr).await;
    let down = all["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["state"] == "down")
        .count();
    assert_eq!(down, 300);
}

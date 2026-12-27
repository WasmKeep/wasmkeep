//! A front written with the Rust SDK, for the script that every SDK's front must
//! answer alike: tests/front_langs.rs says what each route is asked, and holds the
//! answers. The other languages have the same routes (ts-fetch/src/front.ts).

use wasmkeep_sdk::front::actors::CallError;
use wasmkeep_sdk::front::{self, Caller, actors, calls, env};
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::{db, directory, kv, params, queue, room, shard, workflow};

struct Front;

fn param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    let pairs = query.split('&').filter_map(|p| p.split_once('='));
    pairs.filter(|(n, _)| *n == name).map(|(_, v)| v).next()
}

/// The names that the script asks for, as they are.
fn decoded(name: &str) -> String {
    name.replace("%20", " ").replace("%C3%A9", "é")
}

fn get(path: &str) -> actors::Request {
    actors::Request {
        method: "GET".into(),
        path: path.into(),
        headers: Vec::new(),
        body: Vec::new(),
    }
}

fn kind(e: &CallError) -> &'static str {
    match e {
        CallError::InvalidAddress(_) => "invalid-address",
        CallError::Reentrant => "reentrant",
        CallError::TooLarge => "too-large",
        CallError::Timeout => "timeout",
        CallError::Failed(_) => "failed",
    }
}

fn said(r: Result<actors::Response, CallError>) -> String {
    match r {
        Ok(r) => format!(
            "{}:{}",
            r.status,
            String::from_utf8_lossy(&r.body).trim_end()
        ),
        Err(e) => kind(&e).into(),
    }
}

/// A key-value store: a version, what was put, a condition that does not hold, the keys.
fn stores() -> Result<String, kv::Error> {
    let store = kv::Client::new("kv", 2);
    let version = store.put("a", "one")?;
    let got = store
        .get("a")?
        .map(|e| String::from_utf8_lossy(&e.value).into_owned());
    let stale = store
        .compare_and_set("a", Some(version + 7), "two")
        .unwrap_err();
    let keys = store.list("", None, 10)?.len();
    Ok(format!(
        "{version} {} | {stale} | {keys}",
        got.unwrap_or_default()
    ))
}

fn queues() -> Result<String, queue::Error> {
    let inbox = queue::Client::new("queue/inbox");
    let id = inbox.send("hello")?;
    let leased = inbox.lease(10, 5_000)?;
    let body = String::from_utf8_lossy(&leased[0].body).into_owned();
    Ok(format!(
        "{id} {body} {} {}",
        inbox.ack(&leased[0])?,
        inbox.ack(&leased[0])?
    ))
}

fn workflows() -> Result<String, workflow::Error> {
    let orders = workflow::Client::new("orders");
    let none = orders.status("nobody").unwrap_err();
    let started = orders.start("o-1", "item=tea")?;
    let ended = orders.cancel("o-1")?.state;
    let ended = if ended == workflow::State::Cancelled {
        "cancelled"
    } else {
        "goes on"
    };
    Ok(format!(
        "{none} | {} | {ended}",
        started.state.is_finished()
    ))
}

/// A database that one actor keeps: values that arrive as they were, and one refused.
fn database() -> Result<String, db::Error> {
    let main = db::Client::new("db/main")
        .migrations(&["CREATE TABLE front (n INTEGER UNIQUE, r REAL, b BLOB)"]);
    let add = "INSERT INTO front VALUES (?, ?, ?)";
    let n = main.exec(
        add,
        &params![9_007_199_254_740_993_i64, 0.5, b"ab".as_slice()],
    )?;
    let again = main.exec(add, &params![9_007_199_254_740_993_i64, 0.5, None::<i64>]);
    let rows = main.query("SELECT CAST(n AS TEXT), r * 2, length(b) FROM front", &[])?;
    let [big, double, len] = &rows.values[0][..] else {
        return Ok(format!("{rows:?}"));
    };
    let (big, double) = (big.as_str().unwrap_or("?"), double.as_f64());
    let again = again.map_or_else(|e| e.to_string(), |n| format!("ran: {n}"));
    Ok(format!(
        "{n} {big} {} {} | {again}",
        double.unwrap_or(-1.0),
        len.as_i64().unwrap_or(-1)
    ))
}

/// What a map's directory and its keeper say of a map that is not there.
fn no_map() -> String {
    let d = directory::Client::new("directory/none")
        .entries()
        .unwrap_err();
    let a = shard::Admin::new("kv", "none").summary().unwrap_err();
    format!("{d} | {a}")
}

impl http::Guest for Front {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let full = request.path_with_query().unwrap_or_default();
        let (path, query) = full.split_once('?').unwrap_or((&full, ""));
        let headers = http::request_headers(&request);
        // Who asks for a room of a page: `?name=`.
        let who = |room: &str, _: &IncomingRequest| match param(query, "name") {
            None => room::Access::SignIn,
            Some("nothing") => room::Access::Read(String::new()),
            Some("fails") => panic!("sdk-test-secret"),
            Some("reader") if room == "new" => room::Access::Read("reader".into()),
            Some("ann") if room == "new" => room::Access::Write("ann".into()),
            Some(_) => room::Access::Refuse,
        };
        let rooms = room::Rooms::at("/rooms/")
            .origin("https://app.example")
            .message(|text, name, room| (text != "no").then(|| format!("{name}@{room}: {text}")));
        let Some((request, out)) = rooms.serve(request, out, who) else {
            return;
        };
        let text = |out, body: &str| http::respond(out, 200, "text/plain", body.as_bytes());
        if let Some(name) = path.strip_prefix("/ws/") {
            let name = decoded(name);
            if !front::is_websocket(&request) {
                return http::respond(out, 404, "text/plain", b"no websocket");
            }
            let to = param(query, "to").unwrap_or("/ws?from=front");
            let class = param(query, "class").unwrap_or("r");
            return http::respond_with(out, &front::hand_off(class, &name, to));
        }
        if let Some(name) = path.strip_prefix("/sub/") {
            if !front::is_channel(&request) {
                return http::respond(out, 404, "text/plain", b"no channel");
            }
            if headers.get("cookie") != Some("session=1") {
                return http::respond(out, 401, "text/plain", b"who are you");
            }
            return http::respond_with(out, &front::hand_off("r", name, "/ws?from=channel"));
        }
        match path {
            "/who" => {
                let who = match front::caller(&request) {
                    Caller::Front => "front",
                    Caller::Actor(_) => "actor",
                    Caller::Outside => "outside",
                };
                let host = front::host(&request).unwrap_or_default();
                text(out, &format!("{who} {host} {}", front::scheme(&request)));
            }
            "/self" => {
                let a = actors::self_address();
                text(out, &format!("{}/{}/{}", a.tenant, a.class, a.name));
            }
            "/random" => {
                use std::hash::{BuildHasher, RandomState};
                text(out, &RandomState::new().hash_one(0).to_string());
            }
            "/env" => {
                let of = |name| env::get(name).unwrap_or_else(|| "none".into());
                text(out, &format!("{} {}", of("GREETING"), of("NOT_SET")));
            }
            "/call" => {
                let to = param(query, "to").unwrap_or_default();
                let path = param(query, "path").unwrap_or("/");
                text(out, &said(actors::call(&decoded(to), &get(path))));
            }
            "/calls" => {
                let all = ["t/one", "nowhere/x", "_front/main", "t/two"];
                let all = all.map(|a| (a.to_owned(), get("/opened")));
                let all: Vec<_> = calls::call_many(&all).into_iter().map(said).collect();
                text(out, &all.join(" | "));
            }
            "/unavailable" => match actors::call("nowhere/x", &get("/")) {
                Ok(_) => text(out, "ran"),
                Err(e) => http::respond_with(out, &front::unavailable(&e)),
            },
            "/fetch" => {
                let url = param(query, "url").unwrap_or_default();
                let got = http::fetch("GET", url, &[], b"", std::time::Duration::ZERO, 0);
                let got = got.map(|r| {
                    let twice = r.headers.get("x-twice").unwrap_or("none").to_owned();
                    format!("{}:{} {twice}", r.status, String::from_utf8_lossy(&r.body))
                });
                text(out, &got.unwrap_or_else(String::from));
            }
            "/kv" => text(out, &stores().unwrap_or_else(|e| e.to_string())),
            "/kv-map" => {
                let e = kv::Client::on_map("kv", "nowhere").get("a").unwrap_err();
                text(out, &e.to_string());
            }
            "/db" => text(out, &database().unwrap_or_else(|e| e.to_string())),
            "/no-map" => text(out, &no_map()),
            "/queue" => text(out, &queues().unwrap_or_else(|e| e.to_string())),
            "/workflow" => text(out, &workflows().unwrap_or_else(|e| e.to_string())),
            "/twice" => text(out, headers.get("x-twice").unwrap_or("none")),
            "/headers" => {
                let all = [
                    ("content-type", "a/b"),
                    ("x-good", "1"),
                    ("bad name", "2"),
                    ("x-after", "3"),
                ];
                http::respond_headers(out, 200, &all.into_iter().collect(), b"ok");
            }
            "/echo" => {
                let body = http::read_body(&request, 1 << 20).unwrap_or_default();
                http::respond(out, 201, headers.get("content-type").unwrap_or(""), &body);
            }
            "/fails" => panic!("sdk-test-secret"),
            // Without a look at what the request is: the node says no.
            "/hand-off-anything" => http::respond_with(out, &front::hand_off("r", "x", "/ws")),
            "/channels" => {
                let answer = front::accept_channels(&request, &["/sub/*", "/rooms/*"], &["cookie"]);
                http::respond_with(out, &answer);
            }
            "/disconnect" => {
                let done = room::Rooms::disconnect("new", param(query, "name").unwrap_or_default());
                let done = done.map(|d| format!("{},{}", d.closed, d.moved));
                text(out, &done.unwrap_or_else(|e| e));
            }
            "/join" => {
                let at = |name| param(query, name).and_then(|v| v.parse().ok());
                let at = at("e").zip(at("n")).map(|(e, n)| room::Position { e, n });
                let room = param(query, "room").unwrap_or("r");
                let client = param(query, "c").unwrap_or_default();
                let joined = room::Client::new(format!("room/{room}"));
                let directory = format!("directory/bg:{room}");
                let directory = param(query, "directory").unwrap_or(&directory);
                match joined.join(directory, client, at) {
                    Ok(answer) => http::respond_with(out, &answer),
                    Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
                }
            }
            _ => http::respond(out, 404, "text/plain", b"not found"),
        }
    }
}

wasmkeep_sdk::export_front!(Front);

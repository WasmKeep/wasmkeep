//! Deterministic P1..P8 cuts in the real SDK, through its public Env seam.
//! Only fixture tables are written here. The source is suspended inside
//! the event, after a real flush or successful call, until its node dies;
//! a cut armed with `/release` instead waits until the observer releases
//! its mark, so the source goes on after another node (the target's) dies.
use wasmkeep_sdk::{
    Value, actors, env, http, params,
    shard::{
        self,
        node::{Config, Db, Env, Host, Me},
    },
    storage,
};

pub fn config() -> Config {
    Config {
        page_rows: 8,
        clean_rows: 8,
        ..Config::default()
    }
}
pub struct Hook {
    host: Host,
    cut: String,
    /// Resume when the observer releases the mark, instead of never.
    release: bool,
}
impl Hook {
    pub fn new() -> Self {
        let armed = storage::query("SELECT step FROM test_cut WHERE fired = 0", &[])
            .ok()
            .and_then(|r| r.values.first()?.first()?.as_str().map(str::to_owned))
            .unwrap_or_default();
        let (cut, release) = match armed.split_once('/') {
            Some((step, "release")) => (step.to_owned(), true),
            _ => (armed, false),
        };
        Self {
            host: Host,
            cut,
            release,
        }
    }
    fn hit(&mut self, step: &str) -> Result<(), String> {
        if self.cut.is_empty() || self.cut != step {
            return Ok(());
        }
        // One-shot and durable: restoration must not pause at the same cut.
        self.host
            .exec_durable("UPDATE test_cut SET fired = 1", &[])?;
        self.host.flush()?;
        let mark = format!(
            "{} {step} {}",
            self.host.me().name,
            env::get("NODE").unwrap_or_default()
        );
        // Told until it is heard: the cut fires once, and its node may refuse a call to a
        // node that it has not heard of for a moment.
        while !actors::call(
            "driver/observer",
            &actors::Request {
                method: "POST".into(),
                path: "/matrix/seen".into(),
                headers: vec![],
                body: mark.clone().into_bytes(),
            },
        )
        .is_ok_and(|r| r.status == 200)
        {
            wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(50_000_000).block();
        }
        loop {
            if self.release {
                let r = actors::call(
                    "driver/observer",
                    &actors::Request {
                        method: "GET".into(),
                        path: "/matrix/released".into(),
                        headers: vec![],
                        body: vec![],
                    },
                );
                if r.is_ok_and(|r| r.status == 200 && r.body == mark.as_bytes()) {
                    return Ok(());
                }
            }
            let wait = if self.release {
                50_000_000
            } else {
                1_000_000_000
            };
            wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(wait).block();
        }
    }
}
impl Db for Hook {
    fn exec(&mut self, s: &str, p: &[Value]) -> Result<u64, String> {
        self.host.exec(s, p)
    }
    fn exec_durable(&mut self, s: &str, p: &[Value]) -> Result<u64, String> {
        self.host.exec_durable(s, p)
    }
    fn query(&mut self, s: &str, p: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        self.host.query(s, p)
    }
    fn flush(&mut self) -> Result<(), String> {
        self.host.flush()?;
        if self.cut == "P1" || self.cut == "P4" {
            let rows = self.host.query(
                "SELECT step FROM wasmkeep_shard_change WHERE role = 'source'",
                &[],
            )?;
            match rows.first().and_then(|r| r.first()).and_then(Value::as_str) {
                Some("asked") => self.hit("P1")?,
                Some("closed") => self.hit("P4")?,
                _ => {}
            }
        }
        Ok(())
    }
}
impl Env for Hook {
    fn now_ms(&mut self) -> u64 {
        self.host.now_ms()
    }
    fn random(&mut self) -> [u8; 16] {
        self.host.random()
    }
    fn alarm(&mut self) -> Option<u64> {
        self.host.alarm()
    }
    fn set_alarm(&mut self, at: Option<u64>) {
        self.host.set_alarm(at);
    }
    fn me(&self) -> Me {
        self.host.me()
    }
    fn call(&mut self, to: &str, op: &str, body: Vec<u8>) -> Result<(u16, Vec<u8>), String> {
        let step = match op {
            "begin" => "P2",
            "page" => {
                if shard::Page::decode(&body).map_err(|e| e.to_string())?.last == 0 {
                    "P3"
                } else {
                    "P5"
                }
            }
            "commit" => "P6",
            "open" => "P7",
            "done" => "P8",
            _ => "",
        };
        let result = self.host.call(to, op, body)?;
        if result.0 == 200 {
            self.hit(step)?;
        }
        Ok(result)
    }
}
fn call(to: &str, path: &str, body: Vec<u8>) -> Result<actors::Response, String> {
    actors::call(
        to,
        &actors::Request {
            method: "POST".into(),
            path: path.into(),
            headers: vec![],
            body,
        },
    )
    .map_err(|e| e.to_string())
}
fn run(r: &http::IncomingRequest) -> Result<(u16, Vec<u8>), String> {
    let path = r.path_with_query().unwrap_or_default();
    let me = actors::self_address();
    if path == "/matrix/seen" && me.class == "driver" {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS test_seen (id INTEGER PRIMARY KEY, mark TEXT)",
            &[],
        )
        .map_err(|e| e.to_string())?;
        if matches!(r.method(), http::Method::Post) {
            let mark = String::from_utf8(http::read_body(r, 1024).ok_or("body")?)
                .map_err(|e| e.to_string())?;
            storage::exec_durable(
                "INSERT OR REPLACE INTO test_seen VALUES (1, ?1)",
                &params![mark],
            )
            .map_err(|e| e.to_string())?;
        }
        let rows = storage::query("SELECT mark FROM test_seen", &[]).map_err(|e| e.to_string())?;
        return Ok((
            200,
            rows.values
                .first()
                .and_then(|r| r.first())
                .and_then(Value::as_str)
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
        ));
    }
    // The mark a released cut may resume from (POST sets it).
    if path == "/matrix/released" && me.class == "driver" {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS test_released (id INTEGER PRIMARY KEY, mark TEXT)",
            &[],
        )
        .map_err(|e| e.to_string())?;
        if matches!(r.method(), http::Method::Post) {
            let mark = String::from_utf8(http::read_body(r, 1024).ok_or("body")?)
                .map_err(|e| e.to_string())?;
            storage::exec_durable(
                "INSERT OR REPLACE INTO test_released VALUES (1, ?1)",
                &params![mark],
            )
            .map_err(|e| e.to_string())?;
        }
        let rows =
            storage::query("SELECT mark FROM test_released", &[]).map_err(|e| e.to_string())?;
        return Ok((
            200,
            rows.values
                .first()
                .and_then(|r| r.first())
                .and_then(Value::as_str)
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
        ));
    }
    // Which node this actor runs on (waking it here when it runs nowhere).
    if path == "/matrix/node" {
        return Ok((200, env::get("NODE").unwrap_or_default().into_bytes()));
    }
    // `/matrix/node-of/ADDRESS`: which node runs another actor, asked from
    // this one (so an actor that runs nowhere wakes on this node).
    if let Some(address) = path.strip_prefix("/matrix/node-of/") {
        let reply = call(address, "/matrix/node", vec![])?;
        return Ok((reply.status, reply.body));
    }
    if let Some(step) = path.strip_prefix("/matrix/arm/") {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS test_cut (step TEXT, fired INTEGER)",
            &[],
        )
        .map_err(|e| e.to_string())?;
        storage::exec("DELETE FROM test_cut", &[]).map_err(|e| e.to_string())?;
        storage::exec_durable("INSERT INTO test_cut VALUES (?1, 0)", &params![step])
            .map_err(|e| e.to_string())?;
        return Ok((200, env::get("NODE").unwrap_or_default().into_bytes()));
    }
    if let Some(spec) = path.strip_prefix("/matrix/prepare/") {
        // `SOURCE/STEP`, or `SOURCE/STEP/release` for a cut that resumes.
        let (source, step) = spec.split_once('/').ok_or("source/step")?;
        let reply = call(
            &format!("kv/users.{source}"),
            &format!("/matrix/arm/{step}"),
            vec![],
        )?;
        return Ok((reply.status, reply.body));
    }
    if path == "/matrix/warm" {
        for n in 0..2 {
            let r = call(
                &format!("kv/users.{n}"),
                "/wasmkeep-shard/v1/status",
                vec![],
            )?;
            if r.status != 200 {
                return Err(format!("warm: {}", r.status));
            }
        }
        return Ok((200, b"ok".to_vec()));
    }
    if let Some(spec) = path.strip_prefix("/matrix/probe/") {
        let (source, key) = spec.split_once('/').ok_or("source/key")?;
        let source: u64 = source
            .parse()
            .map_err(|e: std::num::ParseIntError| e.to_string())?;
        // Read the destination first, then the source. The reverse order
        // can observe two successes straddling a perfectly valid handoff.
        let hex: String = key.bytes().map(|b| format!("{b:02x}")).collect();
        let (mut served, mut why) = (0, String::new());
        for n in [1 - source, source] {
            let r = actors::call(
                &format!("kv/users.{n}"),
                &actors::Request {
                    method: "GET".into(),
                    path: format!("/wasmkeep-shard/v1/kv/k/{hex}"),
                    headers: vec![],
                    body: vec![],
                },
            )
            .map_err(|e| e.to_string())?;
            match r.status {
                200 | 404 => served += 1,
                // The shard's own refusals.
                409 => why.push_str(&format!("; users.{n}: moved")),
                503 if r.body.starts_with(b"\0\0\0\x06closed") => {
                    why.push_str(&format!("; users.{n}: closed"));
                }
                // The host's, or "ask again": it says nothing of the key.
                503 => return Err(String::from_utf8_lossy(&r.body).into_owned()),
                s => return Err(format!("probe answered {s}")),
            }
        }
        return Ok((
            if served > 1 { 500 } else { 200 },
            // None: what each said instead.
            match served {
                0 => format!("0{why}"),
                n => n.to_string(),
            }
            .into_bytes(),
        ));
    }
    if path == "/matrix/keys" {
        let mut keys = Vec::new();
        for upper in [false, true] {
            keys.extend(
                (0..1000)
                    .map(|i| format!("k{i}"))
                    .filter(|k| (wasmkeep_sdk::directory::point(k.as_bytes()) >= 1 << 63) == upper)
                    .take(8),
            );
        }
        return Ok((200, keys.join("\n").into_bytes()));
    }
    if path == "/matrix/map" {
        let m = shard::Admin::new("kv", "users")
            .entries()
            .map_err(|e| e.to_string())?;
        let idle = shard::Admin::new("kv", "users")
            .status()
            .map_err(|e| e.to_string())?
            .keeper
            .current
            .is_none();
        // Also require the source's final cleanup, after the keeper's end.
        let mut done = idle;
        for n in 0..2 {
            let r = call(&format!("kv/users.{n}"), "/matrix/done", vec![])?;
            done &= r.status == 200 && r.body == b"yes";
        }
        return Ok((200, format!("{} {done}", m.entries.len()).into_bytes()));
    }
    if path == "/matrix/done" {
        let rows = storage::query("SELECT 1 FROM wasmkeep_shard_change", &[])
            .map_err(|e| e.to_string())?;
        return Ok((
            200,
            if rows.values.is_empty() {
                b"yes".to_vec()
            } else {
                b"no".to_vec()
            },
        ));
    }
    Ok((404, b"unknown matrix command".to_vec()))
}
pub fn handle(r: http::IncomingRequest, out: http::ResponseOutparam) {
    let (s, b) = run(&r).unwrap_or_else(|e| (503, e.into_bytes()));
    http::respond(out, s, "text/plain", &b);
}

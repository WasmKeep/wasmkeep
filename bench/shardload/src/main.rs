//! Load generator for the sharded key-value example (`examples/sharded-kv`;
//! see `bench/shardload/README.md`).
//!
//! ```text
//! shardload run    --target http://HOST:PORT [--target ...] --keys N
//!                  --rate WRITES_PER_S --duration SECS --log FILE [...]
//! shardload status --target http://HOST:PORT [--target ...] --out FILE
//!                  [--interval-ms MS] [--until STEP] [...]
//! ```
//!
//! `run` writes keys `PREFIX0` to `PREFIX(N-1)` through the app's data API
//! (`PUT PATH/ACTOR/kv/KEY`), one write in flight per key, `--rate` writes a
//! second over all keys. Write `n` of a key carries the value `GEN-KEY-n`,
//! so every value is unique and a key's values are ordered. A failed attempt
//! (a connection error, a timeout or a 5xx) is sent again with the **same
//! value**, to the next target, after `--retry-ms`, until it is acknowledged
//! or `--give-up-secs` have passed; any other answer is not retried. Each
//! key starts on its own target and the next write moves on to the next.
//! One JSON object per line (`--log`, which must not exist), times in Unix
//! seconds:
//!
//! ```text
//! {"t":"start", "time", settings...}
//! {"t":"sent",  "time", "key", "n", "value"}                    first attempt
//! {"t":"ack",   "time", "key", "n", "value", "version", "target", "attempts"}
//! {"t":"err",   "time", "key", "n", "value", "target", "reason"} an attempt failed
//! {"t":"end",   "time", counts...}
//! ```
//!
//! An `err` with reason `gave-up` ends that write unacknowledged; one with
//! `refused-STATUS` is an answer that is not retried. `bench/shardcheck.py`
//! reads these files.
//!
//! `status` polls the app's `GET PATH/ACTOR/admin/status` every
//! `--interval-ms` (the operator token from `--token-file` or the
//! environment variable `--token-env`, never from the command line) and
//! writes a line each time the answer changes, and one for each failed
//! poll:
//!
//! ```text
//! {"t":"status", "time", "target", "raw", "op", "source", "step", "shard", "last_ended"}
//! {"t":"poll-err", "time", "target", "reason"}
//! ```
//!
//! `step` is the source's step, `unknown` once the source has finished and
//! before the keeper has ended the change, or `idle`; `shard` is the
//! change's target shard. With `--until STEP` it exits with status 0 once a
//! poll shows that step, so a script can act inside a step, and with status
//! 3 if `--duration` runs out first.

// A benchmark harness: a broken setup should stop the run loudly.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Parser)]
#[command(about = "Load generator for the sharded key-value example")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Writes keys and logs every value sent and acknowledged.
    Run(RunArgs),
    /// Polls the change in progress and logs each new answer.
    Status(StatusArgs),
}

#[derive(Debug, Args)]
struct Common {
    /// A node, `http://HOST:PORT`; repeat for each node.
    #[arg(long = "target", required = true)]
    targets: Vec<String>,
    /// The app class's path, before the actor name.
    #[arg(long, default_value = "actor/app")]
    path: String,
    /// Milliseconds to wait for one answer.
    #[arg(long, default_value_t = 5000)]
    timeout_ms: u64,
}

#[derive(Debug, Args)]
struct RunArgs {
    #[command(flatten)]
    common: Common,
    /// Keys, named `PREFIX0` to `PREFIX(N-1)`.
    #[arg(long, default_value_t = 256)]
    keys: usize,
    /// Prefix of the key names (simple URL-safe text).
    #[arg(long, default_value = "key-")]
    key_prefix: String,
    /// App actors the writes go through, named `ACTOR_PREFIX0` to
    /// `ACTOR_PREFIX(N-1)`; key `i` uses actor `i % N`.
    #[arg(long, default_value_t = 8)]
    actors: usize,
    /// Prefix of the app actor names.
    #[arg(long, default_value = "writer")]
    actor_prefix: String,
    /// Writes a second, over all keys.
    #[arg(long, default_value_t = 50.0)]
    rate: f64,
    /// Seconds during which new writes start.
    #[arg(long, default_value_t = 60)]
    duration: u64,
    /// This generator's id, the first part of every value. Give each
    /// generator writing the same keys its own.
    #[arg(long = "gen", default_value = "g0")]
    generator: String,
    /// Milliseconds to wait before a retry.
    #[arg(long, default_value_t = 250)]
    retry_ms: u64,
    /// Seconds after which a write is given up.
    #[arg(long, default_value_t = 120)]
    give_up_secs: u64,
    /// The log file (NDJSON); it must not exist.
    #[arg(long)]
    log: PathBuf,
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[command(flatten)]
    common: Common,
    /// The app actor asked.
    #[arg(long, default_value = "status")]
    actor: String,
    /// Milliseconds between polls.
    #[arg(long, default_value_t = 200)]
    interval_ms: u64,
    /// A file holding the operator token, raw or as an `ADMIN_TOKEN=` line
    /// (the example's env file).
    #[arg(long)]
    token_file: Option<PathBuf>,
    /// The environment variable holding the token, without `--token-file`.
    #[arg(long, default_value = "ADMIN_TOKEN")]
    token_env: String,
    /// Exit (status 0) once a poll shows this step (`idle`: no change in
    /// progress); status 3 if `--duration` runs out first.
    #[arg(long)]
    until: Option<String>,
    /// Seconds after which polling stops (0: never).
    #[arg(long, default_value_t = 0)]
    duration: u64,
    /// The log file (NDJSON); it must not exist. `-` writes to standard
    /// output.
    #[arg(long)]
    out: PathBuf,
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

/// One attempt's result: the status and body, or why there was none.
async fn request(
    target: &str,
    method: &str,
    path: &str,
    headers: &str,
    body: &[u8],
    timeout: Duration,
) -> Result<(u16, String), String> {
    let host = target
        .strip_prefix("http://")
        .ok_or("target must be http://HOST:PORT")?
        .trim_end_matches('/');
    let attempt = async {
        let mut stream = TcpStream::connect(host)
            .await
            .map_err(|e| format!("connect:{}", e.kind()))?;
        let mut message = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        message.extend_from_slice(body);
        stream
            .write_all(&message)
            .await
            .map_err(|e| format!("write:{}", e.kind()))?;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .await
            .map_err(|e| format!("read:{}", e.kind()))?;
        parse(&raw)
    };
    tokio::time::timeout(timeout, attempt)
        .await
        .map_err(|_| "timeout".to_string())?
}

/// Status and body of a `Connection: close` response (chunked bodies too).
fn parse(raw: &[u8]) -> Result<(u16, String), String> {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = text.split_once("\r\n\r\n").ok_or("truncated")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or("no-status")?;
    let chunked = head
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("transfer-encoding:") && l.contains("chunked"));
    let body = if chunked {
        dechunk(body).ok_or("bad-chunks")?
    } else {
        body.to_string()
    };
    Ok((status, body))
}

fn dechunk(mut rest: &str) -> Option<String> {
    let mut out = String::new();
    loop {
        let (size, after) = rest.split_once("\r\n")?;
        let size = usize::from_str_radix(size.split(';').next()?.trim(), 16).ok()?;
        if size == 0 {
            return Some(out);
        }
        out.push_str(after.get(..size)?);
        rest = after.get(size..)?.strip_prefix("\r\n")?;
    }
}

/// `PATH/ACTOR/ENDPOINT`, with a leading slash.
fn actor_path(path: &str, actor: &str, endpoint: &str) -> String {
    [
        "",
        path.trim_matches('/'),
        actor,
        endpoint.trim_start_matches('/'),
    ]
    .join("/")
}

/// A log of one JSON object per line, written whole.
#[derive(Clone)]
struct Log(Arc<Mutex<Box<dyn std::io::Write + Send>>>);

impl std::fmt::Debug for Log {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Log")
    }
}

impl Log {
    fn create(path: &PathBuf) -> Self {
        let out: Box<dyn std::io::Write + Send> = if path.as_os_str() == "-" {
            Box::new(std::io::stdout())
        } else {
            Box::new(
                std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path)
                    .unwrap_or_else(|e| panic!("{}: {e}", path.display())),
            )
        };
        Self(Arc::new(Mutex::new(out)))
    }
    fn line(&self, mut value: Value) {
        value["time"] = json!((now() * 1e6).round() / 1e6);
        let mut out = self.0.lock().unwrap();
        // One write per line, so a killed generator leaves whole lines.
        out.write_all(format!("{value}\n").as_bytes()).unwrap();
        out.flush().unwrap();
    }
}

#[derive(Debug, Default)]
struct Counts {
    sent: AtomicU64,
    acked: AtomicU64,
    errors: AtomicU64,
    gave_up: AtomicU64,
    refused: AtomicU64,
}

/// Key `index`'s writes, one at a time, every `interval`, from `start`.
async fn key_writer(
    args: Arc<RunArgs>,
    log: Log,
    counts: Arc<Counts>,
    index: usize,
    start: Instant,
    end: Instant,
) {
    let common = &args.common;
    let key = format!("{}{index}", args.key_prefix);
    let actor = format!("{}{}", args.actor_prefix, index % args.actors);
    let path = actor_path(&common.path, &actor, &format!("kv/{key}"));
    let interval = Duration::from_secs_f64(args.keys as f64 / args.rate);
    let timeout = Duration::from_millis(common.timeout_ms);
    let mut next = start;
    let mut node = index;
    let mut n: u64 = 0;
    while next < end {
        tokio::time::sleep_until(next.into()).await;
        next = (next + interval).max(Instant::now());
        n += 1;
        let value = format!("{}-{key}-{n}", args.generator);
        log.line(json!({"t": "sent", "key": key, "n": n, "value": value}));
        counts.sent.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + Duration::from_secs(args.give_up_secs);
        let mut attempts = 0;
        loop {
            attempts += 1;
            let target = &common.targets[node % common.targets.len()];
            let err = |reason: &str| {
                log.line(json!({
                    "t": "err", "key": key, "n": n, "value": value,
                    "target": target, "reason": reason,
                }));
            };
            match request(target, "PUT", &path, "", value.as_bytes(), timeout).await {
                Ok((200, body)) => {
                    let version = body.trim().parse::<u64>().ok();
                    log.line(json!({
                        "t": "ack", "key": key, "n": n, "value": value,
                        "version": version, "target": target, "attempts": attempts,
                    }));
                    counts.acked.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                Ok((status, _)) if status < 500 => {
                    err(&format!("refused-{status}"));
                    counts.refused.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                Ok((status, _)) => err(&format!("http-{status}")),
                Err(reason) => err(&reason),
            }
            counts.errors.fetch_add(1, Ordering::Relaxed);
            node += 1;
            if Instant::now() >= deadline {
                err("gave-up");
                counts.gave_up.fetch_add(1, Ordering::Relaxed);
                break;
            }
            tokio::time::sleep(Duration::from_millis(args.retry_ms)).await;
        }
        node += 1;
    }
}

async fn run(args: RunArgs) {
    assert!(args.rate > 0.0, "--rate must be positive");
    assert!(
        args.keys > 0 && args.actors > 0,
        "--keys and --actors must be positive"
    );
    let log = Log::create(&args.log);
    log.line(json!({
        "t": "start",
        "gen": args.generator,
        "targets": args.common.targets,
        "path": args.common.path,
        "keys": args.keys,
        "key_prefix": args.key_prefix,
        "actors": args.actors,
        "actor_prefix": args.actor_prefix,
        "rate": args.rate,
        "duration": args.duration,
        "retry_ms": args.retry_ms,
        "give_up_secs": args.give_up_secs,
        "timeout_ms": args.common.timeout_ms,
    }));
    let counts = Arc::new(Counts::default());
    let args = Arc::new(args);
    let begin = Instant::now();
    let end = begin + Duration::from_secs(args.duration);
    let spread = Duration::from_secs_f64(args.keys as f64 / args.rate);
    let mut tasks = Vec::new();
    for index in 0..args.keys {
        // Keys start spread over one interval, not all at once.
        let start = begin + spread.mul_f64(index as f64 / args.keys as f64);
        tasks.push(tokio::spawn(key_writer(
            args.clone(),
            log.clone(),
            counts.clone(),
            index,
            start,
            end,
        )));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let summary = json!({
        "t": "end",
        "sent": counts.sent.load(Ordering::Relaxed),
        "acked": counts.acked.load(Ordering::Relaxed),
        "errors": counts.errors.load(Ordering::Relaxed),
        "gave_up": counts.gave_up.load(Ordering::Relaxed),
        "refused": counts.refused.load(Ordering::Relaxed),
        "seconds": begin.elapsed().as_secs_f64(),
    });
    log.line(summary.clone());
    eprintln!("{summary}");
}

/// The operator token: the file's `ADMIN_TOKEN=` line, or its whole text.
fn token_from_file(text: &str) -> Option<String> {
    let line = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("ADMIN_TOKEN="))
        .unwrap_or(text);
    Some(line.trim().to_owned()).filter(|t| !t.is_empty())
}

/// The fields of a status answer: `op=N source=S step=STEP target=T`, or
/// `idle last_ended=N`.
fn status_fields(raw: &str) -> Value {
    let raw = raw.trim();
    let mut fields = json!({"raw": raw});
    if let Some(rest) = raw.strip_prefix("idle") {
        fields["step"] = json!("idle");
        for word in rest.split_whitespace() {
            if let Some(n) = word.strip_prefix("last_ended=") {
                fields["last_ended"] = json!(n.parse::<u64>().ok());
            }
        }
        return fields;
    }
    for word in raw.split_whitespace() {
        match word.split_once('=') {
            Some(("op", v)) => fields["op"] = json!(v.parse::<u64>().ok()),
            Some(("source", v)) => fields["source"] = json!(v),
            Some(("step", v)) => fields["step"] = json!(v),
            Some(("target", v)) => fields["shard"] = json!(v),
            _ => {}
        }
    }
    fields
}

/// Polls until `--duration` (false when `--until` was given and never
/// seen) or until the `--until` step (true).
async fn status(args: StatusArgs) -> bool {
    let token = match &args.token_file {
        Some(path) => token_from_file(
            &std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display())),
        ),
        None => std::env::var(&args.token_env)
            .ok()
            .filter(|t| !t.is_empty()),
    }
    .expect("no operator token (--token-file, or the variable --token-env names)");
    let headers = format!("Authorization: Bearer {token}\r\n");
    let common = &args.common;
    let path = actor_path(&common.path, &args.actor, "admin/status");
    let timeout = Duration::from_millis(common.timeout_ms);
    let interval = Duration::from_millis(args.interval_ms);
    let stop = (args.duration > 0).then(|| Instant::now() + Duration::from_secs(args.duration));
    let log = Log::create(&args.out);
    let mut last: Option<String> = None;
    let mut node = 0;
    loop {
        let started = Instant::now();
        // A node that does not answer is skipped for the next, in the same poll.
        for _ in 0..common.targets.len() {
            let target = &common.targets[node % common.targets.len()];
            match request(target, "GET", &path, &headers, b"", timeout).await {
                Ok((200, body)) => {
                    let fields = status_fields(&body);
                    let step = fields["step"].as_str().map(str::to_owned);
                    if last.as_deref() != Some(body.trim()) {
                        let mut line = fields;
                        line["t"] = json!("status");
                        line["target"] = json!(target);
                        log.line(line);
                        last = Some(body.trim().to_owned());
                    }
                    if args.until.is_some() && step == args.until {
                        return true;
                    }
                    break;
                }
                Ok((status, body)) => {
                    let reason = format!("http-{status} {}", body.trim());
                    log.line(json!({"t": "poll-err", "target": target, "reason": reason}));
                    // A refused token is not a node down.
                    assert!(status != 403, "{target}: the operator token was refused");
                }
                Err(reason) => {
                    log.line(json!({"t": "poll-err", "target": target, "reason": reason}));
                }
            }
            node += 1;
        }
        if stop.is_some_and(|s| Instant::now() >= s) {
            return args.until.is_none();
        }
        tokio::time::sleep_until((started + interval).into()).await;
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    match Cli::parse().command {
        Command::Run(args) => runtime.block_on(run(args)),
        Command::Status(args) => {
            let until = args.until.clone();
            if !runtime.block_on(status(args)) {
                eprintln!("shardload status: --duration ran out before step {until:?}");
                std::process::exit(3);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_chunked_answers() {
        let plain = b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\n42\n";
        assert_eq!(parse(plain).unwrap(), (200, "42\n".into()));
        let chunked =
            b"HTTP/1.1 503 Service Unavailable\r\ntransfer-encoding: chunked\r\n\r\n6\r\nretry:\r\n2\r\n x\r\n0\r\n\r\n";
        assert_eq!(parse(chunked).unwrap(), (503, "retry: x".into()));
        assert_eq!(parse(b"HTTP/1.1 200 OK\r\n").unwrap_err(), "truncated");
    }

    #[test]
    fn reads_the_token_from_an_env_file_or_raw() {
        assert_eq!(
            token_from_file("# x\nADMIN_TOKEN=abc\n").as_deref(),
            Some("abc")
        );
        assert_eq!(token_from_file("  abc\n").as_deref(), Some("abc"));
        assert_eq!(token_from_file("\n"), None);
    }

    #[test]
    fn splits_a_status_answer() {
        let busy = status_fields("op=3 source=users.0 step=copying target=users.1\n");
        assert_eq!(busy["op"], 3);
        assert_eq!(busy["source"], "users.0");
        assert_eq!(busy["step"], "copying");
        assert_eq!(busy["shard"], "users.1");
        let idle = status_fields("idle last_ended=4\n");
        assert_eq!(idle["step"], "idle");
        assert_eq!(idle["last_ended"], 4);
    }

    #[test]
    fn builds_actor_paths() {
        assert_eq!(
            actor_path("/actor/app/", "w0", "kv/k1"),
            "/actor/app/w0/kv/k1"
        );
        assert_eq!(
            actor_path("actor/app", "status", "/admin/status"),
            "/actor/app/status/admin/status"
        );
    }
}

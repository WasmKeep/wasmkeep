//! Load generator for the ledger guest (`bench/ledger`; see
//! `bench/ledger/README.md`).
//!
//! ```text
//! ledgerload run    --target http://HOST:PORT [--target ...] --path actor/ledger
//!                   --actors N --rate OPS_PER_S --duration SECS --log FILE [...]
//! ledgerload export --target http://HOST:PORT [--target ...] --path actor/ledger
//!                   --actors N --out-dir DIR [...]
//! ```
//!
//! `run` starts one task per actor. Each sends `--rate` operations a second
//! to its own ledger (`POST PATH/ACTOR/op?id=ID`) for `--duration` seconds
//! and logs one line per event, with the time in Unix seconds:
//!
//! ```text
//! sent <time> <actor> <id>          first attempt of an operation
//! ack  <time> <actor> <id> <seq>    the node answered 200 with a number
//! err  <time> <actor> <id> <reason> an attempt failed (it is retried)
//! ```
//!
//! An attempt that fails with a connection error, a timeout or a 5xx is sent
//! again with the same id, to the next target, after `--retry-ms`, until
//! it is acknowledged or `--give-up-secs` have passed (the last `err` then
//! says `gave-up`; the operation stays sent and not acknowledged). Any other
//! answer is not retried. Ids are `GEN-ACTOR-N`, unique across generators
//! that have different `--gen` values.
//!
//! `export` reads `PATH/ACTOR/export` for each actor, retrying the same way,
//! and writes `DIR/ACTOR.txt`, the `seq id` lines `bench/ledger_check.py`
//! reads.

// A benchmark harness: a broken setup should stop the run loudly.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "../../ledger/src/batch.rs"]
mod batch;
mod hot;
mod measure;

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Args, Parser, Subcommand};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Parser)]
#[command(about = "Load generator for the ledger guest")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Sends operations and logs what was sent and acknowledged.
    Run(RunArgs),
    /// Closed-loop writers on one warm ledger.
    Hot(hot::Options),
    /// Fixed count over persistent HTTP connections.
    Measure(measure::Options),
    /// Writes each actor's `seq id` lines to a file.
    Export(ExportArgs),
}

#[derive(Args)]
struct Common {
    /// A node, `http://HOST:PORT`; repeat for each node.
    #[arg(long = "target", required = true)]
    targets: Vec<String>,
    /// The `Host` to send, for nodes that serve several apps by hostname
    /// (the target's address by default).
    #[arg(long)]
    host: Option<String>,
    /// The ledger class's path, before the actor name.
    #[arg(long, default_value = "actor/ledger")]
    path: String,
    /// Actors, named `PREFIX0` to `PREFIX(N-1)`.
    #[arg(long, default_value_t = 4)]
    actors: usize,
    /// Prefix of the actor names.
    #[arg(long, default_value = "a")]
    actor_prefix: String,
    /// Milliseconds to wait for one answer.
    #[arg(long, default_value_t = 5000)]
    timeout_ms: u64,
    /// Milliseconds to wait before a retry.
    #[arg(long, default_value_t = 250)]
    retry_ms: u64,
    /// Seconds after which an operation (or export) is given up.
    #[arg(long, default_value_t = 120)]
    give_up_secs: u64,
}

#[derive(Args)]
struct RunArgs {
    #[command(flatten)]
    common: Common,
    /// Operations a second, for each actor.
    #[arg(long, default_value_t = 2.0)]
    rate: f64,
    /// Seconds during which new operations start.
    #[arg(long, default_value_t = 30)]
    duration: u64,
    /// This generator's id, the first part of every operation id. Give each
    /// generator running against the same ledgers its own.
    #[arg(long = "gen", default_value = "g0")]
    generator: String,
    /// The log file.
    #[arg(long)]
    log: PathBuf,
}

#[derive(Args)]
struct ExportArgs {
    #[command(flatten)]
    common: Common,
    /// Directory for `ACTOR.txt`, one file per actor.
    #[arg(long)]
    out_dir: PathBuf,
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
    host: Option<&str>,
    method: &str,
    path: &str,
    timeout: Duration,
) -> Result<(u16, String), String> {
    let address = target
        .strip_prefix("http://")
        .ok_or("target must be http://HOST:PORT")?
        .trim_end_matches('/');
    let host = host.unwrap_or(address);
    let attempt = async {
        let mut stream = TcpStream::connect(address)
            .await
            .map_err(|e| format!("connect:{}", e.kind()))?;
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream
            .write_all(head.as_bytes())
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

/// The request path of an actor's `endpoint`: the class path, the actor, the
/// endpoint, with a leading slash.
fn actor_path(common: &Common, actor: &str, endpoint: &str) -> String {
    ["", common.path.trim_matches('/'), actor, endpoint].join("/")
}

/// Retries `method path` over the targets, starting at `first`, until a
/// non-5xx answer or `give_up`. Each failure goes to `on_error`.
async fn retrying(
    common: &Common,
    first: usize,
    method: &str,
    path: &str,
    mut on_error: impl FnMut(&str),
) -> Result<(u16, String), ()> {
    let deadline = Instant::now() + Duration::from_secs(common.give_up_secs);
    let timeout = Duration::from_millis(common.timeout_ms);
    let mut node = first;
    loop {
        let target = &common.targets[node % common.targets.len()];
        match request(target, common.host.as_deref(), method, path, timeout).await {
            Ok((status, body)) if status < 500 => return Ok((status, body)),
            Ok((status, _)) => on_error(&format!("http-{status}")),
            Err(reason) => on_error(&reason),
        }
        if Instant::now() >= deadline {
            on_error("gave-up");
            return Err(());
        }
        node += 1;
        tokio::time::sleep(Duration::from_millis(common.retry_ms)).await;
    }
}

type Log = Arc<Mutex<std::fs::File>>;

fn log_line(log: &Log, line: &str) {
    let mut file = log.lock().unwrap();
    // One write per line, so a killed generator leaves whole lines.
    file.write_all(format!("{line}\n").as_bytes()).unwrap();
}

async fn actor(args: Arc<RunArgs>, log: Log, index: usize) {
    let common = &args.common;
    let name = format!("{}{index}", common.actor_prefix);
    let interval = Duration::from_secs_f64(1.0 / args.rate);
    let end = Instant::now() + Duration::from_secs(args.duration);
    let mut next = Instant::now();
    let mut n: u64 = 0;
    // Actors start on different nodes.
    let mut node = index;
    while next < end {
        tokio::time::sleep_until(next.into()).await;
        next = (next + interval).max(Instant::now());
        n += 1;
        let id = format!("{}-{name}-{n}", args.generator);
        let path = actor_path(common, &name, &format!("op?id={id}"));
        log_line(&log, &format!("sent {:.6} {name} {id}", now()));
        let result = retrying(common, node, "POST", &path, |reason| {
            log_line(&log, &format!("err {:.6} {name} {id} {reason}", now()));
        })
        .await;
        match result {
            Ok((200, body)) => {
                let seq = body.trim();
                log_line(&log, &format!("ack {:.6} {name} {id} {seq}", now()));
            }
            Ok((status, _)) => {
                log_line(
                    &log,
                    &format!("err {:.6} {name} {id} refused-{status}", now()),
                );
            }
            Err(()) => {}
        }
        node += 1;
    }
}

async fn run(args: RunArgs) {
    assert!(args.rate > 0.0, "--rate must be positive");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&args.log)
        .unwrap_or_else(|e| panic!("{}: {e}", args.log.display()));
    let log: Log = Arc::new(Mutex::new(file));
    let actors = args.common.actors;
    let args = Arc::new(args);
    let mut tasks = Vec::new();
    for index in 0..actors {
        tasks.push(tokio::spawn(actor(args.clone(), log.clone(), index)));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

async fn export(args: ExportArgs) {
    std::fs::create_dir_all(&args.out_dir).unwrap();
    let common = &args.common;
    for index in 0..common.actors {
        let name = format!("{}{index}", common.actor_prefix);
        let path = actor_path(common, &name, "export");
        let result = retrying(common, index, "GET", &path, |reason| {
            eprintln!("export {name}: {reason}");
        })
        .await;
        match result {
            Ok((200, body)) => {
                let file = args.out_dir.join(format!("{name}.txt"));
                std::fs::write(&file, body).unwrap();
                eprintln!("wrote {}", file.display());
            }
            Ok((status, _)) => panic!("export {name}: http {status}"),
            Err(()) => panic!("export {name}: gave up"),
        }
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    match Cli::parse().command {
        Command::Measure(args) => runtime.block_on(measure::run(args)),
        Command::Hot(args) => runtime.block_on(hot::run(args)),
        Command::Run(args) => runtime.block_on(run(args)),
        Command::Export(args) => runtime.block_on(export(args)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `--host` names the app and never changes where the request goes.
    #[tokio::test]
    async fn the_host_sent_is_the_one_asked_for() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut heads = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(stream.read_u8().await.unwrap());
                }
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n17\r\n0\r\n\r\n")
                    .await
                    .unwrap();
                heads.push(String::from_utf8(head).unwrap());
            }
            heads
        });
        for host in [Some("held"), None] {
            let answer = request(&target, host, "GET", "/", Duration::from_secs(5)).await;
            assert_eq!(answer, Ok((200, "17".to_string())));
        }
        let heads = server.await.unwrap();
        assert!(heads[0].contains("\r\nHost: held\r\n"), "{}", heads[0]);
        let address = format!("\r\nHost: {}\r\n", target.trim_start_matches("http://"));
        assert!(heads[1].contains(&address), "{}", heads[1]);
    }
}

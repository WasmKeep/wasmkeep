//! Each worker owns its pipe and can get only two frames ahead.
//! Hold one head per active stream. An idle follower yields its turn.
use super::*;
use chrono::{DateTime, Utc};
use std::process::Stdio;
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::Command,
    sync::mpsc,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(6);

enum Frame {
    Event(DateTime<Utc>, Value),
    Idle,
    End,
    Failed(&'static str),
}

async fn worker(node: Node, q: Query, tx: &mpsc::Sender<Frame>) -> Result<Frame> {
    let mut cmd = if let Some(host) = node.host {
        let mut ssh = Command::new("ssh");
        // Never request a login shell on a misconfigured host. This
        // literal command lacks scope and fails unless the key pins it.
        ssh.args([
            "-T",
            "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes",
            "-oClearAllForwardings=yes",
            "-oForwardAgent=no",
            "--",
            &host,
            "wasmkeep logs --read-journal",
        ]);
        ssh
    } else {
        let mut local = Command::new(std::env::current_exe()?);
        local.args(["logs", "--read-journal", "--app", &q.app, "--unit", &q.unit]);
        local
    };
    let mut child = cmd
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut stdin = child.stdin.take().context("missing reader input")?;
    timeout(WAIT, stdin.write_all(q.request().to_string().as_bytes())).await??;
    drop(stdin);
    let mut input = BufReader::new(child.stdout.take().context("missing reader output")?);
    loop {
        let Some(s) = timeout(WAIT, line(&mut input, 64 * 1024)).await?? else {
            let status = timeout(WAIT, child.wait()).await??;
            return Ok(Frame::Failed(if status.code() == Some(2) {
                "unsupported"
            } else {
                "unreachable"
            }));
        };
        let frame = match s.as_str() {
            "unsupported" => return Ok(Frame::Failed("unsupported")),
            "gap" => return Ok(Frame::Failed("journal gap")),
            "done" if !q.follow => {
                ensure!(
                    timeout(WAIT, child.wait()).await??.success(),
                    "reader failed"
                );
                return Ok(Frame::End);
            }
            "idle" if q.follow => Frame::Idle,
            "more" => continue,
            _ => {
                let row: Value = serde_json::from_str(&s)?;
                ensure!(
                    q.matches(&row) && row["text"].is_string() && event::encode(&row) == s,
                    "bad reader frame"
                );
                let time = row["time"].as_str().context("missing time")?.parse()?;
                Frame::Event(time, row)
            }
        };
        tx.send(frame)
            .await
            .map_err(|_| anyhow::anyhow!("closed"))?;
    }
}

struct Stream {
    name: String,
    rx: mpsc::Receiver<Frame>,
    head: Option<Frame>,
}

impl Stream {
    async fn fill(&mut self, wait_idle: bool) {
        if matches!(self.head, Some(Frame::Idle)) && !wait_idle {
            match self.rx.try_recv() {
                Ok(f) => self.head = Some(f),
                Err(mpsc::error::TryRecvError::Empty) => (),
                Err(_) => self.head = Some(Frame::Failed("unreachable")),
            }
        } else if self.head.is_none() || matches!(self.head, Some(Frame::Idle)) {
            self.head = Some(self.rx.recv().await.unwrap_or(Frame::Failed("unreachable")));
        }
    }
}

fn show(node: &str, time: DateTime<Utc>, mut row: Value, json: bool) {
    row["node"] = node.into();
    if json {
        println!("{}", event::encode(&row));
        return;
    }
    let actor = match (row["class"].as_str(), row["actor"].as_str()) {
        (Some(c), Some(n)) => format!("{c}/{n}"),
        (_, Some(n)) => n.to_owned(),
        _ => "-".into(),
    };
    let label = |s: &str| {
        if s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-/".contains(&b))
        {
            s.to_owned()
        } else {
            event::encode(&json!(s))
        }
    };
    let mut extra = String::new();
    for field in ["trace_id", "dropped"] {
        if !row[field].is_null() {
            extra.push_str(&format!(" {field}={}", event::encode(&row[field])))
        }
    }
    println!(
        "{} {node} {} {} {}{extra} {}",
        time.format("%H:%M:%S"),
        label(&actor),
        label(row["stream"].as_str().unwrap_or("host")),
        row["level"].as_str().unwrap_or_default(),
        event::encode(&row["text"])
    );
}

pub(super) async fn run(args: Args, nodes: Vec<Node>) -> Result<()> {
    let mut streams = Vec::new();
    for node in nodes {
        let q = Query {
            app: args.app.clone(),
            unit: node.unit.clone(),
            since: args.since.as_secs(),
            follow: args.follow,
            actor: args.actor.clone(),
            level: args.level.clone(),
        };
        q.validate()?;
        let (tx, rx) = mpsc::channel(2);
        streams.push(Stream {
            name: node.name.clone(),
            rx,
            head: None,
        });
        tokio::spawn(async move {
            let end = worker(node, q, &tx)
                .await
                .unwrap_or(Frame::Failed("unreachable"));
            let _ = tx.send(end).await;
        });
    }
    let mut partial = false;
    let mut last = None;
    while !streams.is_empty() {
        let idle = streams.iter().all(|s| matches!(s.head, Some(Frame::Idle)));
        tokio::select! {
            _ = tokio::signal::ctrl_c(), if args.follow => break,
            _ = futures_util::future::join_all(streams.iter_mut().map(|s| s.fill(idle))) => {}
        }
        streams.retain(|s| match s.head {
            Some(Frame::Failed(reason)) => {
                eprintln!("{} {reason}, partial", s.name);
                partial = true;
                false
            }
            Some(Frame::End) => false,
            _ => true,
        });
        let first = streams
            .iter()
            .enumerate()
            .filter_map(|(index, s)| {
                if let Some(Frame::Event(t, _)) = s.head {
                    Some((t, &s.name, index))
                } else {
                    None
                }
            })
            .min()
            .map(|(_, _, index)| index);
        if let Some(index) = first {
            let stream = &mut streams[index];
            let Some(Frame::Event(time, row)) = stream.head.take() else {
                continue;
            };
            if last.is_some_and(|prev| time < prev) {
                eprintln!("{} clock skew or late event", stream.name)
            }
            last = Some(time);
            show(&stream.name, time, row, args.json);
        }
    }
    ensure!(!partial, "incomplete logs");
    Ok(())
}

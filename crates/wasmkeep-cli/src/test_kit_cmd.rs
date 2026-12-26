//! `wasmkeep test-kit`: an app of a `wasmkeep.toml` on a node that can be killed at a
//! write, for a developer's own tests. The library of a language starts it, and speaks to
//! it in lines of JSON: one request on standard input, one answer on standard output.
//!
//! - First it says `{"ready":{"url":...,"app":...}}`. The URL stays: a request that comes
//!   while a node is dead waits for the next one.
//! - `{"do":"die","at":"before-save","actor":"orders/main"}` kills the node at that actor's
//!   next durable write, before it is in the bucket; `after-save`, once it is; `now`, at
//!   once. The next node starts by itself, with an empty disk unless `"disk":"kept"`.
//! - `{"do":"disarm"}` takes a death back that has not come.
//! - `{"do":"status"}` says what is armed, the deaths so far, and how often this machine
//!   stood still for longer than a lease (`stalls`). It answers once the node is there.
//! - `{"do":"stop"}`, or the end of the input, ends it.
//!
//! An answer is `{"ok":...}` or `{"error":"..."}`.

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, watch};
use wasmkeep_cli::test_kit::bucket::{Server, Sprung, Trap};
use wasmkeep_cli::test_kit::{BUCKET_URL, handoff};

use crate::project::{self, Project};

#[derive(Debug, Clone, clap::Args)]
pub(crate) struct Args {
    /// The project file: a `wasmkeep.toml`, or its directory (default: this one).
    #[arg(long, value_name = "PATH")]
    project: Option<PathBuf>,
    /// Flags of `serve` for its node, such as `--allow-outbound 127.0.0.1`.
    #[arg(last = true)]
    serve: Vec<OsString>,
}

/// How long a node may take until it is ready.
const START: Duration = Duration::from_secs(60);
/// What the node logs when its lease ran out. The kit's own nodes release theirs never:
/// this machine, or the kit's bucket on it, stood still.
const LAPSED: &str = "this node's lease ran out";
/// What it says when somebody took its port between the choice and the start.
const TAKEN: &str = "another program uses port";

pub(crate) fn run(args: Args) -> anyhow::Result<()> {
    let project = project::discover(args.project.as_deref(), false, false)?
        .context("no wasmkeep.toml here: give --project PATH")?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let mut kit = Kit::start(project, args.serve).await?;
            let ended = kit.serve_lines().await;
            kit.kill().await;
            ended
        })
}

/// Where in an actor's life the node dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum At {
    BeforeSave,
    AfterSave,
    Now,
}

impl At {
    fn read(said: &str) -> Option<Self> {
        [Self::BeforeSave, Self::AfterSave, Self::Now]
            .into_iter()
            .find(|at| at.as_str() == said)
    }
    fn as_str(self) -> &'static str {
        match self {
            Self::BeforeSave => "before-save",
            Self::AfterSave => "after-save",
            Self::Now => "now",
        }
    }
}

/// A death that is to come, or came.
#[derive(Debug, Clone)]
struct Death {
    at: At,
    /// `class/name`; empty for one at once.
    actor: String,
    keep_disk: bool,
}

impl Death {
    fn json(&self) -> Value {
        let disk = if self.keep_disk { "kept" } else { "empty" };
        json!({"at": self.at.as_str(), "actor": self.actor, "disk": disk})
    }
}

struct Kit {
    project: Project,
    serve: Vec<OsString>,
    bucket: Arc<Server>,
    springs: mpsc::UnboundedReceiver<Sprung>,
    secret: String,
    dir: tempfile::TempDir,
    /// Compiled components, kept between runs.
    cache: PathBuf,
    node: Child,
    /// The node ends when this closes.
    node_input: ChildStdin,
    /// Where the node listens; `None` while there is none.
    target: watch::Sender<Option<SocketAddr>>,
    url: String,
    armed: Option<Death>,
    deaths: Vec<Death>,
    heard: Arc<Heard>,
}

/// What the nodes' logs said.
#[derive(Default)]
struct Heard {
    stalls: AtomicU64,
    port_taken: AtomicBool,
}

impl Kit {
    async fn start(project: Project, serve: Vec<OsString>) -> anyhow::Result<Self> {
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
        let secret: String = secret.iter().map(|b| format!("{b:02x}")).collect();
        let (bucket, springs) = Server::start(secret.clone()).await?;
        deploy(&project, &bucket).await?;
        let cache = project.dir.join(".wasmkeep/test-kit-cache");
        std::fs::create_dir_all(&cache).with_context(|| format!("creating {}", cache.display()))?;
        let cache = cache.canonicalize()?;
        let (target, _) = watch::channel(None);
        let url = proxy(target.subscribe()).await?;
        let dir = tempfile::Builder::new()
            .prefix("wasmkeep-test-kit-")
            .tempdir()?;
        let heard = Arc::new(Heard::default());
        let spec = Spec {
            project: &project,
            serve: &serve,
            line: handoff(bucket.port(), &secret),
            data: &dir.path().join("data"),
            cache: &cache,
            heard: &heard,
        };
        let (node, node_input, addr) = spec.start().await?;
        target.send_replace(Some(addr));
        Ok(Self {
            project,
            serve,
            bucket,
            springs,
            secret,
            dir,
            cache,
            node,
            node_input,
            target,
            url,
            armed: None,
            deaths: Vec::new(),
            heard,
        })
    }

    /// Answers a line for each line, and kills the node when a write springs the trap.
    async fn serve_lines(&mut self) -> anyhow::Result<()> {
        let app = format!("{}/{}", self.project.tenant, self.project.name);
        say(&json!({"ready": {"url": self.url, "app": app}})).await?;
        let mut lines = lines_of_stdin();
        loop {
            tokio::select! {
                // First: what follows a death asks about it.
                biased;
                Some(sprung) = self.springs.recv() => {
                    let Some(death) = self.armed.take() else { continue };
                    self.die(death, Some(sprung)).await?;
                }
                status = self.node.wait() => {
                    anyhow::bail!("the node ended by itself ({}): its log is above", status?);
                }
                line = lines.recv() => {
                    let Some(line) = line else { return Ok(()) };
                    let asked: Value = match serde_json::from_str(&line) {
                        Ok(asked) => asked,
                        Err(e) => {
                            say(&json!({"error": format!("not a line of JSON: {e}")})).await?;
                            continue;
                        }
                    };
                    let stop = asked["do"] == "stop";
                    let answer = match self.answer(&asked).await? {
                        Ok(said) => json!({"ok": said}),
                        Err(why) => json!({"error": why}),
                    };
                    say(&answer).await?;
                    if stop {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// The outer error ends the kit; the inner one is the request's.
    async fn answer(&mut self, asked: &Value) -> anyhow::Result<Result<Value, String>> {
        Ok(match asked["do"].as_str() {
            Some("die") => match self.death_of(asked) {
                Err(why) => Err(why),
                Ok(death) if death.at == At::Now => {
                    self.die(death, None).await?;
                    Ok(self.status())
                }
                Ok(death) => {
                    self.arm(death);
                    Ok(self.status())
                }
            },
            Some("disarm") => {
                self.bucket.trap(None);
                self.armed = None;
                Ok(self.status())
            }
            Some("status") => Ok(self.status()),
            Some("stop") => Ok(Value::Null),
            other => Err(format!(
                "no such request: {} (die, disarm, status, stop)",
                other.unwrap_or("nothing in `do`")
            )),
        })
    }

    fn death_of(&self, asked: &Value) -> Result<Death, String> {
        let at = asked["at"].as_str().and_then(At::read);
        let at = at.ok_or("`at` is before-save, after-save or now")?;
        let actor = asked["actor"].as_str().unwrap_or_default().to_owned();
        let keep_disk = match asked["disk"].as_str() {
            None | Some("empty") => false,
            Some("kept") => true,
            Some(_) => return Err("`disk` is empty or kept".into()),
        };
        if at != At::Now {
            if let Some(armed) = &self.armed {
                return Err(format!(
                    "a death is armed already, {} of {}: one at a time",
                    armed.at.as_str(),
                    armed.actor
                ));
            }
            let class = actor.split_once('/').filter(|(_, name)| !name.is_empty());
            let class = class.ok_or("`actor` is CLASS/NAME, as orders/main")?.0;
            if !self.project.classes.contains_key(class) {
                let classes: Vec<_> = self.project.classes.keys().map(String::as_str).collect();
                return Err(format!(
                    "no class {class} in {} (its classes: {})",
                    self.project.path.display(),
                    classes.join(", ")
                ));
            }
        }
        Ok(Death {
            at,
            actor,
            keep_disk,
        })
    }

    fn arm(&mut self, death: Death) {
        let (class, name) = death.actor.split_once('/').unwrap_or_default();
        let app = (&self.project.tenant, &self.project.name);
        let root = wasmkeep_server::StateRoot::new("", app.0, app.1);
        self.bucket.trap(Some(Trap {
            folder: wasmkeep_server::history_folder(&root, class, name),
            landed: death.at == At::AfterSave,
        }));
        self.armed = Some(death);
    }

    fn status(&self) -> Value {
        json!({
            "url": self.url,
            "armed": self.armed.as_ref().map(Death::json),
            "deaths": self.deaths.iter().map(Death::json).collect::<Vec<_>>(),
            "stalls": self.heard.stalls.load(Ordering::Relaxed),
        })
    }

    /// Kills the node; what waits for it at the proxy goes to the next one.
    async fn kill(&mut self) {
        self.target.send_replace(None);
        let _ = self.node.kill().await;
    }

    async fn die(&mut self, death: Death, sprung: Option<Sprung>) -> anyhow::Result<()> {
        self.kill().await;
        if let Some(sprung) = sprung {
            let _ = sprung.dead.send(());
        }
        let data = self.dir.path().join("data");
        if !death.keep_disk && data.exists() {
            std::fs::remove_dir_all(&data).context("emptying the dead node's disk")?;
        }
        self.deaths.push(death);
        let spec = Spec {
            project: &self.project,
            serve: &self.serve,
            line: handoff(self.bucket.port(), &self.secret),
            data: &data,
            cache: &self.cache,
            heard: &self.heard,
        };
        let (node, input, addr) = spec.start().await?;
        self.node = node;
        self.node_input = input;
        self.target.send_replace(Some(addr));
        Ok(())
    }
}

async fn say(line: &Value) -> anyhow::Result<()> {
    let mut out = tokio::io::stdout();
    out.write_all(format!("{line}\n").as_bytes()).await?;
    out.flush().await?;
    Ok(())
}

/// The lines of standard input, read by a thread: it ends with the process, where a read
/// of tokio's would hold the runtime's end up.
fn lines_of_stdin() -> mpsc::UnboundedReceiver<String> {
    let (tx, rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                return;
            }
        }
    });
    rx
}

fn this_binary() -> anyhow::Result<PathBuf> {
    std::env::current_exe().context("finding the wasmkeep binary")
}

/// Nothing of the kit's goes through a proxy that the environment names.
fn no_proxy(command: &mut Command) {
    for name in ["NO_PROXY", "no_proxy"] {
        let mut hosts = std::env::var(name).unwrap_or_default();
        if !hosts.is_empty() {
            hosts.push(',');
        }
        hosts.push_str("127.0.0.1");
        command.env(name, hosts);
    }
}

/// Builds and deploys the project into the kit's bucket, as `wasmkeep deploy` does.
async fn deploy(project: &Project, bucket: &Server) -> anyhow::Result<()> {
    let mut command = Command::new(this_binary()?);
    command
        .args(["deploy", "--bucket", BUCKET_URL, "--project"])
        .arg(&project.path);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("AWS_") {
            command.env_remove(name);
        }
    }
    command.envs(bucket.settings());
    no_proxy(&mut command);
    // The kit's own standard output has its lines alone.
    let status = command
        .stdin(Stdio::null())
        .stdout(std::io::stderr())
        .kill_on_drop(true)
        .status()
        .await?;
    anyhow::ensure!(
        status.success(),
        "the app does not deploy: its log is above"
    );
    Ok(())
}

/// What a node is started with.
struct Spec<'a> {
    project: &'a Project,
    serve: &'a [OsString],
    line: String,
    data: &'a Path,
    cache: &'a Path,
    heard: &'a Arc<Heard>,
}

impl Spec<'_> {
    /// A node, once it is ready, and where it listens.
    async fn start(&self) -> anyhow::Result<(Child, ChildStdin, SocketAddr)> {
        let mut tries = 0;
        loop {
            tries += 1;
            match self.start_once().await {
                Err(_) if tries < 3 && self.heard.port_taken.swap(false, Ordering::Relaxed) => {}
                started => return started,
            }
        }
    }

    async fn start_once(&self) -> anyhow::Result<(Child, ChildStdin, SocketAddr)> {
        let addr = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let mut command = Command::new(this_binary()?);
        let app = format!("{}/{}", self.project.tenant, self.project.name);
        command
            .args(["test-kit-node", "--app", &app, "--bucket", BUCKET_URL])
            .args(["--node-id", "test-kit", "--cluster-plaintext", "accept"])
            .args(["--listen", &addr.to_string()])
            .args(["--advertise", &format!("http://{addr}")])
            .arg("--data-dir")
            .arg(self.data)
            .arg("--cache-dir")
            .arg(self.cache);
        // The local values, as `wasmkeep dev` gives them to the front and every class.
        let values = &self.project.dev.env;
        if self.project.dev.env_named || values.exists() {
            for class in self.project.classes.keys() {
                let mut given = OsString::from(format!("{class}="));
                given.push(values);
                command.arg("--env").arg(given);
            }
            if self.project.front.is_some() {
                command.arg("--front-env").arg(values);
            }
        }
        command.args(self.serve);
        let asked =
            std::env::var("RUST_LOG").unwrap_or_else(|_| "warn,wasmkeep::guest=info".into());
        command.env(
            "RUST_LOG",
            format!("{asked},wasmkeep_server::cluster::node_lease_task=warn"),
        );
        no_proxy(&mut command);
        let mut node = command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("starting a node")?;
        // Taken: a wait for the child would close it, and the node would end.
        let mut input = node.stdin.take().context("the node's input")?;
        input.write_all(self.line.as_bytes()).await?;
        input.flush().await?;
        let log = node.stderr.take().context("the node's log")?;
        let heard = Arc::clone(self.heard);
        tokio::spawn(async move {
            let mut lines = BufReader::new(log).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.contains(LAPSED) {
                    heard.stalls.fetch_add(1, Ordering::Relaxed);
                }
                if line.contains(TAKEN) {
                    heard.port_taken.store(true, Ordering::Relaxed);
                }
                eprintln!("{line}");
            }
        });
        let ready = format!("http://{addr}{}", wasmkeep_server::READY_PATH);
        let client = reqwest::Client::builder().no_proxy().build()?;
        let started = Instant::now();
        let mut said = "it does not listen".to_owned();
        loop {
            if let Some(status) = node.try_wait()? {
                anyhow::bail!("the node ended before it was ready ({status}): its log is above");
            }
            if let Ok(answer) = client.get(&ready).timeout(START).send().await {
                if answer.status().is_success() {
                    return Ok((node, input, addr));
                }
                said = answer.text().await.unwrap_or_default().trim().to_owned();
            }
            anyhow::ensure!(
                started.elapsed() < START,
                "the node was not ready in {} s: {said}",
                START.as_secs()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Listens at an address that stays, and passes each connection to the node of the
/// moment. One that comes while there is none waits. The URL.
async fn proxy(target: watch::Receiver<Option<SocketAddr>>) -> anyhow::Result<String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            let mut target = target.clone();
            tokio::spawn(async move {
                let mut node = loop {
                    let Ok(addr) = target.wait_for(Option::is_some).await.map(|a| *a) else {
                        return;
                    };
                    let Some(addr) = addr else { continue };
                    match tokio::net::TcpStream::connect(addr).await {
                        Ok(node) => break node,
                        // It died just now: the next one is on its way.
                        Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                    }
                };
                let _ = client.set_nodelay(true);
                let _ = node.set_nodelay(true);
                let _ = tokio::io::copy_bidirectional(&mut client, &mut node).await;
            });
        }
    });
    Ok(url)
}

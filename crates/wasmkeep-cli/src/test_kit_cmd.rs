//! `wasmkeep test-kit`: an app of a `wasmkeep.toml` on a node that can be killed at a
//! write, for a developer's own tests. The library of a language starts it, and speaks to
//! it in lines of JSON: one request on standard input, one answer on standard output.
//!
//! - First it says `{"ready":{"url":...,"form":1,...}}`, `form` being that of these lines.
//!   The URL stays: a request that comes while a node is dead waits for the next one.
//! - `{"do":"die","at":"before-save","actor":"orders/main"}` kills the node at that actor's
//!   next durable write, before it is in the bucket; `after-save`, once it is; `now`, at
//!   once. The next node starts by itself, with an empty disk unless `"disk":"kept"`.
//! - `{"do":"disarm"}` takes a death back that has not come.
//! - `{"do":"status"}` says what is armed, the deaths so far, and how often this machine
//!   stood still for longer than a lease (`stalls`). It answers once the node is there.
//! - `{"do":"case"}` is a step of a test that is run once for each death that can come. The
//!   first answer is `{"case":{"number":0}}`: the app is as it was deployed, and no death is
//!   armed. The test runs, and asks again: the next cases arm one, before the first write
//!   that an actor saved in the first run, after it, before the second, and so on, each
//!   with the app as it was deployed. (Number 0 comes twice: both have to save the same.)
//!   `{"case":null,...}` is the end. With `"failed":true`, the test did: the answer has the
//!   same case `again` if this machine stood still meanwhile, and otherwise `failed`, which
//!   says where the node died. `{"says":"..."}`: the test proves nothing, and why.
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
use wasmkeep_cli::test_kit::bucket::{Contents, Server, Sprung, Trap};
use wasmkeep_cli::test_kit::{BUCKET_URL, handoff};

use crate::project::{self, Project};

#[derive(Debug, Clone, clap::Args)]
pub(crate) struct Args {
    /// The project file: a `wasmkeep.toml`, or its directory (default: this one).
    #[arg(long, value_name = "PATH")]
    project: Option<PathBuf>,
    /// A value for the front and every class, over that of `.env.local`. Repeatable.
    #[arg(long = "value", value_name = "NAME=VALUE", value_parser = value)]
    values: Vec<(String, String)>,
    /// Flags of `serve` for its node, such as `--allow-outbound 127.0.0.1`.
    #[arg(last = true)]
    serve: Vec<OsString>,
}

fn value(said: &str) -> Result<(String, String), String> {
    let (name, value) = said.split_once('=').ok_or("give NAME=VALUE")?;
    // A line of a file is what a node reads.
    if name.is_empty() || value.contains(['\n', '\r']) {
        return Err("give NAME=VALUE, on one line".into());
    }
    Ok((name.to_owned(), value.to_owned()))
}

/// The form of the lines: a library that knows another says so.
const FORM: u32 = 1;
/// How long a node may take until it is ready.
const START: Duration = Duration::from_secs(60);
/// What the node logs when its lease ran out. The kit's own nodes release theirs never:
/// this machine, or the kit's bucket on it, stood still.
const LAPSED: &str = "this node's lease ran out";
/// What it says when somebody took its port between the choice and the start.
const TAKEN: &str = "another program uses port";
/// The same, where both had bound it and the other was the first to listen.
const TAKEN_LATE: &str = "listening on 127.0.0.1:";
/// How many ports are tried. The choice is a guess: a node takes its port a second after it,
/// and other tests' nodes choose theirs meanwhile.
const PORTS: u32 = 10;

pub(crate) fn run(args: Args) -> anyhow::Result<()> {
    let project = project::discover(args.project.as_deref(), false, false)?
        .context("no wasmkeep.toml here: give --project PATH")?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let mut kit = Kit::start(project, args.values, args.serve).await?;
            let ended = kit.serve_lines().await;
            kit.kill().await;
            // Of a case that was made again it was said then.
            let stalls = kit.heard.stalls.load(Ordering::Relaxed);
            if stalls > 0 && !kit.by_cases {
                eprintln!(
                    "test kit: this machine stood still, or was too busy, {stalls} times during \
                     this test, for longer than a node's lease. If it failed, that may be why: run \
                     it again"
                );
            }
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

/// How often a case is run again where this machine stood still.
const TRIES: u32 = 3;

/// A test that is run once for each death that can come.
struct Cases {
    /// The actors of the writes that the first run saved, in its order; `None` during it.
    saves: Option<Vec<String>>,
    /// Whether a second run saved the same.
    counted: bool,
    /// The case that runs: 0 is a run without a death, made twice, then two for each write.
    number: usize,
    /// Which try of it.
    tries: u32,
    /// The stalls that were counted before it.
    stalls: u64,
}

impl Default for Cases {
    fn default() -> Self {
        Self {
            saves: None,
            counted: false,
            number: 0,
            tries: 1,
            stalls: 0,
        }
    }
}

/// `.wasmkeep/test-kit` of the project, held by one kit at a time while it builds and
/// deploys: `cargo test` runs a project's tests side by side, and a build that writes a
/// component must not be read half way. The cache of compiled components bears many nodes.
struct Home {
    dir: PathBuf,
    /// Locked.
    _lock: std::fs::File,
}

/// A kit's own folder: the disk of its node, and the values that its test gave. It goes with
/// the kit; that of one that was killed, with the next.
struct Run {
    path: PathBuf,
    /// Locked for as long as the kit runs.
    _alive: std::fs::File,
}

impl Drop for Run {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

impl Home {
    fn enter(project: &Project) -> anyhow::Result<Self> {
        let dir = project.dir.join(".wasmkeep/test-kit");
        let made = std::fs::create_dir_all(dir.join("cache")).and_then(|()| dir.canonicalize());
        let dir = made.with_context(|| format!("creating {}", dir.display()))?;
        let lock = std::fs::File::create(dir.join("lock"))?;
        lock.lock()
            .context("waiting for another test of this project")?;
        Ok(Self { dir, _lock: lock })
    }

    fn run(&self) -> anyhow::Result<Run> {
        for entry in std::fs::read_dir(&self.dir)?.flatten() {
            let path = entry.path();
            if !entry.file_name().to_string_lossy().starts_with("run-") {
                continue;
            }
            let dead = std::fs::File::open(path.join("alive")).map(|f| f.try_lock().is_ok());
            if dead.unwrap_or(true) {
                let _ = std::fs::remove_dir_all(&path);
            }
        }
        let mut name = [0; 8];
        getrandom::fill(&mut name).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
        let name: String = name.iter().map(|b| format!("{b:02x}")).collect();
        let path = self.dir.join(format!("run-{name}"));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&path)?;
        let alive = std::fs::File::create(path.join("alive"))?;
        alive.lock()?;
        Ok(Run {
            path,
            _alive: alive,
        })
    }
}

struct Kit {
    project: Project,
    serve: Vec<OsString>,
    /// The id of each of its nodes, one after the other.
    name: String,
    bucket: Arc<Server>,
    springs: mpsc::UnboundedReceiver<Sprung>,
    secret: String,
    dir: Run,
    /// The files with the values of the front and every class, later ones over the others.
    values: Vec<PathBuf>,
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
    /// The bucket right after the deploy.
    deployed: Contents,
    cases: Option<Cases>,
    /// Whether this is a test of every death.
    by_cases: bool,
    heard: Arc<Heard>,
}

/// What the nodes' logs said.
#[derive(Default)]
struct Heard {
    stalls: AtomicU64,
    port_taken: AtomicBool,
}

impl Kit {
    async fn start(
        project: Project,
        values: Vec<(String, String)>,
        serve: Vec<OsString>,
    ) -> anyhow::Result<Self> {
        let home = Home::enter(&project)?;
        let dir = home.run()?;
        let values = value_files(&project, &values, &dir.path)?;
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
        let secret: String = secret.iter().map(|b| format!("{b:02x}")).collect();
        let (bucket, springs) = Server::start(secret.clone()).await?;
        deploy(&project, &bucket, &secret).await?;
        let deployed = bucket.contents();
        let cache = home.dir.join("cache");
        // The next test of this project may build now.
        drop(home);
        let (target, _) = watch::channel(None);
        let url = proxy(target.subscribe()).await?;
        let heard = Arc::new(Heard::default());
        let mut own = [0; 4];
        getrandom::fill(&mut own).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
        let name = format!("test-kit-{:08x}", u32::from_be_bytes(own));
        let spec = Spec {
            project: &project,
            serve: &serve,
            line: handoff(bucket.port(), &secret),
            data: &dir.path.join("data"),
            cache: &cache,
            values: &values,
            name: &name,
            heard: &heard,
        };
        let (node, node_input, addr) = spec.start().await?;
        target.send_replace(Some(addr));
        Ok(Self {
            project,
            serve,
            name,
            bucket,
            springs,
            secret,
            dir,
            values,
            cache,
            node,
            node_input,
            target,
            url,
            armed: None,
            deaths: Vec::new(),
            deployed,
            cases: None,
            by_cases: false,
            heard,
        })
    }

    /// Answers a line for each line, and kills the node when a write springs the trap.
    async fn serve_lines(&mut self) -> anyhow::Result<()> {
        let app = format!("{}/{}", self.project.tenant, self.project.name);
        say(&json!({"ready": {"url": self.url, "app": app, "form": FORM, "version": wasmkeep_server::VERSION}})).await?;
        let mut lines = lines_of_stdin();
        loop {
            tokio::select! {
                // First: what follows a death asks about it.
                biased;
                Some(sprung) = self.springs.recv() => {
                    self.sprung(sprung).await?;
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
            Some("case") => self.case(asked["failed"] == true).await?,
            Some("stop") => Ok(Value::Null),
            other => Err(format!(
                "no such request: {} (die, disarm, status, case, stop)",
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

    fn root(&self) -> wasmkeep_server::StateRoot {
        wasmkeep_server::StateRoot::new("", &self.project.tenant, &self.project.name)
    }

    fn histories(&self) -> String {
        let history = wasmkeep_cluster::state_root::Family::History;
        format!("{}/", self.root().base(history))
    }

    /// `class/name` of the actor whose history has this key, its name encoded as there.
    fn actor_of(&self, key: &str) -> String {
        let of = |histories: &str| {
            let (actor, _) = key.strip_prefix(histories)?.split_once("/wal/")?;
            Some(actor.to_owned())
        };
        of(&self.histories()).unwrap_or_else(|| key.to_owned())
    }

    /// The outer error ends the kit; the inner one is the test's.
    ///
    /// To a run that failed the answer is where the node had died, a case (the same once
    /// more), or why it says nothing of the app: a client that gets none of the three fails.
    async fn case(&mut self, failed: bool) -> anyhow::Result<Result<Value, String>> {
        self.by_cases = true;
        let Some(mut cases) = self.cases.take() else {
            if failed {
                return Ok(Err("no case runs".into()));
            }
            return self.run_case(Cases::default(), false).await.map(Ok);
        };
        // A plain write is saved after its answer, so the test can be done before it.
        if !failed && (cases.number == 0 || self.armed.is_some()) {
            self.settle().await?;
        }
        let mut wrong = None;
        if cases.number == 0 && !failed {
            let saves = self.bucket.saves();
            let saves: Vec<String> = saves.iter().map(|key| self.actor_of(key)).collect();
            match &cases.saves {
                None => cases.saves = Some(saves),
                Some(first) if alike(first, &saves) => cases.counted = true,
                Some(first) => {
                    let first = first.join(", ");
                    wrong = Some(format!(
                        "this test does not save the same each time it runs: [{first}], and then [{}]",
                        saves.join(", ")
                    ));
                }
            }
        } else if self.armed.is_some() && !failed {
            wrong = Some(format!(
                "a save did not come at which the node was to die ({}): this test does not save \
                 the same each time it runs",
                cases.place()
            ));
        }
        let place = cases.place();
        if failed || wrong.is_some() {
            if self.heard.stalls.load(Ordering::Relaxed) == cases.stalls {
                let Some(mut wrong) = wrong else {
                    return Ok(Ok(json!({"failed": place})));
                };
                if self.batches() {
                    wrong.push_str(
                        ". A class with `writes = \"batched\"` answers before it saves, and saves \
                         several answers at once: test it with TestApp and one death at a time",
                    );
                }
                return Ok(Ok(json!({"says": wrong})));
            }
            let still = "this machine stood still, or was too busy, for longer than a node's lease";
            if cases.tries == TRIES {
                return Ok(Ok(json!({"says": format!(
                    "{still}, in each of {TRIES} tries ({place}): this says nothing of the app"
                )})));
            }
            eprintln!("test kit: {still} ({place}): the same once more");
            // The second count is made again, not the first.
            if wrong.is_some() && cases.number == 0 {
                cases.counted = false;
            }
            cases.tries += 1;
            return self.run_case(cases, true).await.map(Ok);
        }
        if cases.tries > 1 {
            eprintln!("test kit: it passed at try {} ({place})", cases.tries);
        }
        cases.tries = 1;
        cases.number += usize::from(cases.counted);
        self.run_case(cases, false).await.map(Ok)
    }

    /// Begins this case, with the app as it was deployed; or says that there is none.
    async fn run_case(&mut self, mut cases: Cases, again: bool) -> anyhow::Result<Value> {
        self.armed = None;
        self.bucket.trap(None);
        let total = cases.counted.then(|| cases.deaths());
        if total.is_some_and(|total| cases.number > total) {
            return Ok(json!({"case": null, "deaths": total}));
        }
        // As it was deployed: no actor has anything, and no node was ever there.
        self.kill().await;
        self.bucket.go_back(&self.deployed);
        self.empty_disk()?;
        self.next_node().await?;
        self.bucket.saves();
        cases.stalls = self.heard.stalls.load(Ordering::Relaxed);
        let mut said = json!({"number": cases.number, "of": total, "again": again});
        if let Some((save, at)) = cases.death() {
            let saves = cases.saves.as_deref().unwrap_or_default();
            let (actor, before) = of_its_actor(saves, save);
            said["at"] = at.as_str().into();
            said["save"] = (save + 1).into();
            said["actor"] = actor.into();
            self.bucket.trap(Some(Trap {
                folder: format!("{}{actor}/", self.histories()),
                skip: before,
                landed: at == At::AfterSave,
            }));
            self.armed = Some(Death {
                at,
                actor: String::new(),
                keep_disk: false,
            });
        }
        self.cases = Some(cases);
        Ok(json!({"case": said}))
    }

    /// Whether a class answers before it saves, by its own choice.
    fn batches(&self) -> bool {
        let batched = wasmkeep_server::apps::Writes::Batched;
        self.project.classes.values().any(|c| c.writes == batched)
    }

    /// Waits until no save has come for a while, or the death that is armed has.
    async fn settle(&mut self) -> anyhow::Result<()> {
        // A batched write waits behind the one before it, half a second at most.
        let quiet = Duration::from_millis(if self.batches() { 1_000 } else { 300 });
        let (mut saved, mut since) = (self.bucket.saved(), Instant::now());
        while since.elapsed() < quiet {
            let wait = Duration::from_millis(10);
            if let Ok(Some(sprung)) = tokio::time::timeout(wait, self.springs.recv()).await {
                return self.sprung(sprung).await;
            }
            let now = self.bucket.saved();
            if now != saved {
                (saved, since) = (now, Instant::now());
            }
        }
        Ok(())
    }

    /// The write came at which the node is to die.
    async fn sprung(&mut self, sprung: Sprung) -> anyhow::Result<()> {
        let Some(mut death) = self.armed.take() else {
            // Disarmed as it came.
            let _ = sprung.dead.send(());
            return Ok(());
        };
        if death.actor.is_empty() {
            death.actor = self.actor_of(&sprung.key);
        }
        self.die(death, Some(sprung)).await
    }

    fn arm(&mut self, death: Death) {
        let (class, name) = death.actor.split_once('/').unwrap_or_default();
        self.bucket.trap(Some(Trap {
            folder: folder_in_bucket(&wasmkeep_server::history_folder(&self.root(), class, name)),
            skip: 0,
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
        if !death.keep_disk {
            self.empty_disk()?;
        }
        self.deaths.push(death);
        self.next_node().await
    }

    fn data(&self) -> PathBuf {
        self.dir.path.join("data")
    }

    fn empty_disk(&self) -> anyhow::Result<()> {
        let data = self.data();
        if data.exists() {
            std::fs::remove_dir_all(data).context("emptying the dead node's disk")?;
        }
        Ok(())
    }

    async fn next_node(&mut self) -> anyhow::Result<()> {
        let data = self.data();
        let spec = Spec {
            project: &self.project,
            serve: &self.serve,
            line: handoff(self.bucket.port(), &self.secret),
            data: &data,
            cache: &self.cache,
            values: &self.values,
            name: &self.name,
            heard: &self.heard,
        };
        let (node, input, addr) = spec.start().await?;
        self.node = node;
        self.node_input = input;
        self.target.send_replace(Some(addr));
        Ok(())
    }
}

/// A history's folder as the bucket's keys have it: the store escapes the `%` of a name that is
/// encoded already, such as `room-1%3A2027-03-12`.
fn folder_in_bucket(folder: &str) -> String {
    format!("{}/", object_store::path::Path::from(folder))
}

/// Whether two runs saved the same: each actor as often. Two actors at work at once save in
/// no order that a test could promise.
fn alike(first: &[String], second: &[String]) -> bool {
    let sorted = |saves: &[String]| {
        let mut saves = saves.to_vec();
        saves.sort_unstable();
        saves
    };
    sorted(first) == sorted(second)
}

/// The actor of this save, and how many it had before. A node dies at a save counted
/// among its actor's own, which other actors do not move.
fn of_its_actor(saves: &[String], save: usize) -> (&str, u64) {
    let Some(actor) = saves.get(save) else {
        return ("", save as u64);
    };
    let before = saves[..save].iter().filter(|other| *other == actor).count();
    (actor, before as u64)
}

impl Cases {
    /// How many deaths there are.
    fn deaths(&self) -> usize {
        2 * self.saves.as_ref().map_or(0, Vec::len)
    }

    /// The write at which the node dies in this case, from 0.
    fn death(&self) -> Option<(usize, At)> {
        let n = self.number.checked_sub(1)?;
        let at = if n % 2 == 0 {
            At::BeforeSave
        } else {
            At::AfterSave
        };
        Some((n / 2, at))
    }

    /// The same in words.
    fn place(&self) -> String {
        let Some((save, at)) = self.death() else {
            return "no node died: it fails, or passes, by itself".to_owned();
        };
        let saves = self.saves.as_deref().unwrap_or_default();
        let actor = saves.get(save).map_or("an actor", String::as_str);
        let when = if at == At::BeforeSave {
            "before"
        } else {
            "after"
        };
        format!(
            "the node died {when} save {} of {} was in the bucket, one of {actor}",
            save + 1,
            saves.len()
        )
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

/// `.env.local`, as `wasmkeep dev` gives it to the front and every class, and `given` in a
/// file of `dir`, which only this user can open.
///
/// # Errors
/// A name that the project requires has no value: the app would answer 503 for ever.
fn value_files(
    project: &Project,
    given: &[(String, String)],
    dir: &Path,
) -> anyhow::Result<Vec<PathBuf>> {
    let local = &project.dev.env;
    let mut files = Vec::new();
    let mut names: std::collections::BTreeSet<String> = Default::default();
    if project.dev.env_named || local.exists() {
        let (vars, _) = wasmkeep_server::env::read_local_file(local)
            .map_err(|e| anyhow::anyhow!("[dev] env: {e}"))?;
        names.extend(vars.keys().cloned());
        files.push(local.clone());
    }
    if !given.is_empty() {
        let path = dir.join("values.env");
        let mut open = std::fs::OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut open, 0o600);
        let lines: String = given.iter().map(|(n, v)| format!("{n}={v}\n")).collect();
        std::io::Write::write_all(&mut open.open(&path)?, lines.as_bytes())?;
        names.extend(given.iter().map(|(name, _)| name.clone()));
        files.push(path);
    }
    for (what, item) in project::items(project) {
        // One that its configuration has is there without us.
        let config = item.config.as_deref().map(std::fs::read_to_string);
        let config = config.and_then(Result::ok).unwrap_or_default();
        let there = |name: &String| {
            let line = |l: &str| l.split_once('=').is_some_and(|(n, _)| n.trim() == name);
            names.contains(name) || config.lines().any(line)
        };
        let missing: Vec<&str> = item
            .requires
            .iter()
            .filter(|n| !there(n))
            .map(String::as_str)
            .collect();
        anyhow::ensure!(
            missing.is_empty(),
            "{what} requires {}, which has no value here: give the test one, or put it into {}",
            missing.join(", "),
            local.display()
        );
    }
    Ok(files)
}

/// Builds and deploys the project into the kit's bucket, as `wasmkeep deploy` does.
async fn deploy(project: &Project, bucket: &Server, secret: &str) -> anyhow::Result<()> {
    let mut command = Command::new(this_binary()?);
    command
        // `--yes`: nobody is there to be asked about the static files.
        .args([
            "test-kit-deploy",
            "--yes",
            "--bucket",
            BUCKET_URL,
            "--project",
        ])
        .arg(&project.path);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("AWS_") {
            command.env_remove(name);
        }
    }
    no_proxy(&mut command);
    // Use the same proof and clients as a kit node. A bucket name alone
    // must never turn off recording for a real deploy.
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(std::io::stderr())
        .kill_on_drop(true)
        .spawn()?;
    child
        .stdin
        .take()
        .context("kit deploy input")?
        .write_all(handoff(bucket.port(), secret).as_bytes())
        .await?;
    let status = child.wait().await?;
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
    values: &'a [PathBuf],
    /// The node's id, which no other kit's node has.
    name: &'a str,
    heard: &'a Arc<Heard>,
}

impl Spec<'_> {
    /// A node, once it is ready, and where it listens.
    async fn start(&self) -> anyhow::Result<(Child, ChildStdin, SocketAddr)> {
        let mut tries = 0;
        loop {
            tries += 1;
            match self.start_once().await {
                Err(_) if tries < PORTS && self.heard.port_taken.swap(false, Ordering::Relaxed) => {
                }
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
            .args(["--node-id", self.name, "--cluster-plaintext", "accept"])
            .args(["--listen", &addr.to_string()])
            .args(["--advertise", &format!("http://{addr}")])
            .arg("--data-dir")
            .arg(self.data)
            .arg("--cache-dir")
            .arg(self.cache);
        for values in self.values {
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
        let mut read = tokio::spawn(async move {
            let mut lines = BufReader::new(log).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.contains(LAPSED) {
                    heard.stalls.fetch_add(1, Ordering::Relaxed);
                }
                if line.contains(TAKEN) || line.contains(TAKEN_LATE) && line.contains("in use") {
                    heard.port_taken.store(true, Ordering::Relaxed);
                }
                eprintln!("{line}");
            }
        });
        let ready = format!("http://{addr}{}", wasmkeep_server::READY_PATH);
        let client = reqwest::Client::builder().no_proxy().build()?;
        match until_ready(&client, &ready, self.name, START, || node.try_wait()).await? {
            First::Ready => Ok((node, input, addr)),
            First::Stranger => {
                self.heard.port_taken.store(true, Ordering::Relaxed);
                anyhow::bail!("another node answers at {addr}");
            }
            First::Ended(status) => {
                // Its last lines say whether another port helps.
                let _ = tokio::time::timeout(Duration::from_secs(5), &mut read).await;
                anyhow::bail!("the node ended before it was ready ({status}): its log is above");
            }
        }
    }
}

/// What came first of a node that was started.
#[derive(Debug)]
enum First {
    Ready,
    Stranger,
    Ended(std::process::ExitStatus),
}

/// Asks until the node called `name` is ready, for `limit` in all, however long one request
/// takes.
async fn until_ready(
    client: &reqwest::Client,
    ready: &str,
    name: &str,
    limit: Duration,
    mut ended: impl FnMut() -> std::io::Result<Option<std::process::ExitStatus>>,
) -> anyhow::Result<First> {
    let started = Instant::now();
    let mut said = "it does not listen".to_owned();
    loop {
        if let Some(status) = ended()? {
            return Ok(First::Ended(status));
        }
        let left = limit.saturating_sub(started.elapsed());
        match who_is_ready(client, ready, name, left).await {
            Asked::Ready => return Ok(First::Ready),
            Asked::Stranger => return Ok(First::Stranger),
            Asked::NotYet(Some(why)) => said = why,
            Asked::NotYet(None) => {}
        }
        anyhow::ensure!(
            started.elapsed() < limit,
            "the node was not ready in {} s: {said}",
            limit.as_secs()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// What a node said that was asked whether it is ready.
#[derive(Debug, PartialEq, Eq)]
enum Asked {
    Ready,
    /// Why not, if it said so.
    NotYet(Option<String>),
    /// It is ready, and is not the node called `name`: that of another test, which had the
    /// same port in mind. Taken for this kit's, it would answer for an app that has nothing.
    Stranger,
}

async fn who_is_ready(
    client: &reqwest::Client,
    ready: &str,
    name: &str,
    within: Duration,
) -> Asked {
    let Ok(answer) = client.get(ready).timeout(within).send().await else {
        return Asked::NotYet(None);
    };
    if !answer.status().is_success() {
        let why = answer.text().await.unwrap_or_default();
        return Asked::NotYet(Some(why.trim().to_owned()));
    }
    let of = answer.headers().get("x-wasmkeep-node");
    if of.is_some_and(|of| of.as_bytes() == name.as_bytes()) {
        Asked::Ready
    } else {
        Asked::Stranger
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
                        // Not if its node died meanwhile: another test's may have the port.
                        Ok(node) if *target.borrow() == Some(addr) => break node,
                        Ok(_) => {}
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A node that said for most of its time that it is not ready, and then hangs: the last
    /// request has what is left of the time, not the whole of it again.
    #[tokio::test]
    async fn a_node_that_hangs_has_no_longer_than_the_limit() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let limit = Duration::from_secs(2);
        let node = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.read(&mut [0; 4096]).await.unwrap();
            tokio::time::sleep(limit * 3 / 4).await;
            let wait = b"HTTP/1.1 503 No\r\ncontent-length: 4\r\nconnection: close\r\n\r\nwait";
            stream.write_all(wait).await.unwrap();
            drop(stream);
            let _hangs = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        };
        let started = Instant::now();
        let said = tokio::select! {
            said = until_ready(&client, &url, "test-kit-1", limit, || Ok(None)) => said,
            () = node => unreachable!(),
        };
        let took = started.elapsed();
        assert!(took < limit * 3 / 2, "{took:?}");
        let said = said.unwrap_err().to_string();
        assert_eq!(said, "the node was not ready in 2 s: wait");
    }

    /// Two tests at once can have the same port in mind. The node of the other one is ready
    /// there, and is not taken for this kit's.
    #[tokio::test]
    async fn a_node_of_another_test_is_not_taken_for_its_own() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (status, of, wanted) in [
            ("200 OK", "x-wasmkeep-node: test-kit-1\r\n", Asked::Ready),
            ("200 OK", "x-wasmkeep-node: test-kit-2\r\n", Asked::Stranger),
            ("200 OK", "", Asked::Stranger),
            ("503 No", "", Asked::NotYet(Some("wait".into()))),
        ] {
            let answers = async {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = stream.read(&mut [0; 4096]).await.unwrap();
                let answer = format!(
                    "HTTP/1.1 {status}\r\n{of}content-length: 5\r\nconnection: close\r\n\r\nwait\n"
                );
                stream.write_all(answer.as_bytes()).await.unwrap();
            };
            let (said, ()) =
                tokio::join!(who_is_ready(&client, &url, "test-kit-1", START), answers);
            assert_eq!(said, wanted, "{status} {of}");
        }
        drop(listener);
        let said = who_is_ready(&client, &url, "test-kit-1", START).await;
        assert_eq!(said, Asked::NotYet(None));
    }

    /// A node dies at the save of an actor whose name the bucket's keys do not have as it is.
    #[test]
    fn the_folder_of_a_name_that_is_encoded() {
        let root = wasmkeep_server::StateRoot::new("", "acme", "booking");
        let folder = |name| folder_in_bucket(&wasmkeep_server::history_folder(&root, "day", name));
        assert!(folder("room-1").ends_with("/day/room-1/"));
        assert!(folder("room-1:2027-03-12").ends_with("/day/room-1%253A2027-03-12/"));
    }

    /// Two actors that work at once save in one order and in the other. Each save has
    /// its deaths all the same, and none has them twice.
    #[test]
    fn saves_of_two_actors_at_once_are_alike_in_any_order() {
        let saves = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
        let first = saves(&["orders/one", "orders/one", "app/main", "orders/one"]);
        assert!(alike(
            &first,
            &saves(&["orders/one", "app/main", "orders/one", "orders/one"])
        ));
        for other in [
            &["orders/one", "orders/one", "orders/one", "orders/one"][..],
            &["orders/one", "app/main", "orders/one"],
            &["orders/one", "app/main", "app/main", "orders/one"],
        ] {
            assert!(!alike(&first, &saves(other)), "{other:?}");
        }
        let places: Vec<_> = (0..first.len()).map(|n| of_its_actor(&first, n)).collect();
        assert_eq!(
            places,
            [
                ("orders/one", 0),
                ("orders/one", 1),
                ("app/main", 0),
                ("orders/one", 2)
            ]
        );
    }
}

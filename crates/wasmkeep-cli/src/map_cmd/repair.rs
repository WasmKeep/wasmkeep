//! `wasmkeep map repair`: after a restore, an app's sharded maps are held, repaired by
//! their operators, and opened again (ADR 0049, section 9). Everything between two steps of
//! a repair rests on the hold: only it keeps clients from two shards that would serve one
//! range. So a map is opened only once this run has seen it clean under the hold; whatever
//! goes wrong before, it stays held, and the last lines say so.
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use serde_json::{Value, json};
use wasmkeep_cluster::app_format::floor::Minor;
use wasmkeep_cluster::control;
use wasmkeep_server::apps::hold::{self, HOLD};
use wasmkeep_server::apps::{AppRef, Changes, DeployError};
use wasmkeep_server::env::Vars;

use super::nodes::{self, Asked, Node, Said};
use super::note::{Held, Note, SetBy};
use super::{App, Map, operator_there, wire};

/// What a component has in it whose shards know that they were put back (the SDK of 0.19
/// or later, in Rust): the table where each keeps what it last ran as.
const KNOWS_A_RESTORE: &[u8] = b"wasmkeep_shard_life";
const OLDER: &str = "https://docs.wasmkeep.dev/operate/backup-and-restore.html\
     #if-map-repair-leaves-a-map-alone";
/// How often a call to an operator that failed, or a repair that did not end, is made
/// again.
const TRIES: usize = 5;
/// How long a map may take to be clean where that can take a moment: a part that was put
/// back answers nobody for some 31 s, and shards look at the hold again every 10 s.
const PATIENCE: Duration = Duration::from_secs(90);
const PAUSE: Duration = Duration::from_secs(5);

#[derive(Debug, clap::Args)]
pub(crate) struct RepairArgs {
    #[command(flatten)]
    pub(super) record: crate::RecordArgs,
    /// The app, TENANT/APP.
    #[arg(value_name = "TENANT/APP", value_parser = crate::parse_app)]
    app: (String, String),

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from the AWS_*
    /// environment variables).
    #[arg(long)]
    bucket: String,

    /// Only this map, by its keeper: the class of its shards, and its name. Repeatable.
    #[arg(long = "map", value_name = "CLASS/MAP")]
    maps: Vec<String>,

    /// Go on with exactly the rows that this file lists, which a repair wrote when it
    /// stopped at them: they are set aside, and the map serves the others. Repeatable.
    #[arg(long, value_name = "FILE")]
    accept: Vec<PathBuf>,

    /// Take over from a run that was killed. Not while it may still run.
    #[arg(long)]
    take_over: bool,

    /// Do it. Without this it says what it would do, and changes nothing.
    #[arg(long)]
    yes: bool,

    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
}

/// How a map came out of it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Ends {
    /// Clean under the hold; not opened yet, or the hold is not this command's.
    Clean,
    /// Clean, and open.
    Open,
    /// It needs somebody.
    Stopped(Vec<String>),
}

pub(super) async fn run(args: &RepairArgs) -> anyhow::Result<bool> {
    let app = App::open(&args.app, &args.bucket, &args.secrets).await?;
    let accepted = accepted(&args.accept, &app.named)?;
    let found = app.maps(&args.maps).await?;
    if found.is_empty() {
        println!("{} has no sharded map in the bucket", app.named);
        return Ok(true);
    }
    found.iter().for_each(|map| println!("{}", map.found()));
    for map in accepted.keys() {
        let known = found.iter().any(|m| m.keeper() == *map);
        anyhow::ensure!(
            known,
            "--accept: its file is of {map}, which is not among these maps"
        );
    }
    let (deploy, classes) = operator_there(&app).await?;
    let (maps, older): (Vec<Map>, Vec<Map>) = found.into_iter().partition(|map| {
        let shards = classes.iter().find(|(class, _)| *class == map.class);
        shards.is_some_and(|(_, wasm)| has(wasm, KNOWS_A_RESTORE))
    });
    for map in &older {
        println!(
            "{}: left alone: its shards are not of the Rust SDK of 0.19 or later, and do not \
             know that they were put back. Follow {OLDER}",
            map.keeper()
        );
    }
    if maps.is_empty() {
        return Ok(false);
    }
    if let Some(waits) = restoring(&app, &maps).await? {
        bail!("{waits}. Nothing was changed");
    }
    let nodes = nodes::of_app(&app).await?;
    if let Some(older) = older_nodes(&app, &nodes).await? {
        bail!("{older}. Nothing was changed");
    }
    let holds = Holds::read(&app, &maps).await?;
    let asked = app.asked();
    // A map that is clean and open is left alone: a hold would cost its clients something
    // for nothing. Without a node nobody can tell.
    let mut maps = maps;
    if nodes.iter().any(|n| n.live) {
        let says = super::check_each(&asked, &nodes, deploy, &maps).await?;
        let mut says = says.into_iter().map(|(said, _)| said);
        maps.retain(|map| {
            let clean = says.next().is_some_and(|s| s.is_ok_and(|a| a.clean));
            let nothing = clean && !holds.has(&map.keeper());
            if nothing {
                println!("{}: clean, open: nothing to do", map.keeper());
            }
            !nothing
        });
    }
    if maps.is_empty() {
        return Ok(older.is_empty());
    }
    for node in nodes.iter().filter(|n| !n.live) {
        println!(
            "{}. Until then this waits, with the maps held",
            node.silent()
        );
    }
    for line in holds.plan(&maps) {
        println!("{line}");
    }
    if !args.yes {
        println!("Nothing was changed. Pass --yes to do it.");
        return Ok(false);
    }

    let change = args.record.recording().change(
        &app.store,
        app.root.prefix(),
        Some((&args.app.0, &args.app.1)),
        crate::Operation::MapRepair(maps.len()),
    );
    change.begin().await?;
    let result = async {
        let who = std::env::var("USER").unwrap_or_else(|_| "-".into());
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
        let by = format!(
            "{who} at {} on {}",
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            host.trim()
        );
        let mut note = Note::begin(&app.keys, &app.root, &asked.run, by, args.take_over).await?;
        if let Some(before) = &note.before {
            asked.forget_run(before).await;
        }
        // One that was opened since is nobody's hold now, or somebody else's.
        let still = Holds::still_ours(&app.app_ref, note.maps()).await?;
        note.set(still).await?;
        let switching = Arc::new(AtomicBool::new(false));
        let mut run = Run {
            app: &app,
            asked,
            note,
            deploy,
            accepted,
            ends: BTreeMap::new(),
            nodes,
            held: Vec::new(),
            switching: Arc::clone(&switching),
        };
        let done = {
            // Boxed: it holds each deploy's manifest.
            let mut all = Box::pin(run.all(&maps));
            let mut stop = std::pin::pin!(tokio::signal::ctrl_c());
            let mut asked_to = false;
            loop {
                tokio::select! {
                    done = &mut all => break done,
                    _ = &mut stop, if !asked_to => {
                        asked_to = true;
                        println!("Stopping. Once more to end at once, without the last words");
                        tokio::spawn(async {
                            let _ = tokio::signal::ctrl_c().await;
                            wasmkeep_cli::server_log::exit(130);
                        });
                    }
                    () = tokio::time::sleep(Duration::from_millis(50)), if asked_to => {}
                }
                // Not between a deploy and its note.
                if asked_to && !switching.load(Ordering::SeqCst) {
                    break Err(anyhow::anyhow!("stopped by you"));
                }
            }
        };
        let own = run.asked.run.clone();
        run.asked.forget_run(&own).await;
        // Whatever came of it, what is held now is said last.
        let clean = older.is_empty()
            && maps
                .iter()
                .all(|m| run.ends.get(&m.keeper()) == Some(&Ends::Open));
        let ends = run.say(&maps).await;
        done?;
        ends?;
        Ok(clean)
    }
    .await;
    change.finish_checked(&result, |clean| *clean).await;
    result
}

fn has(wasm: &[u8], text: &[u8]) -> bool {
    wasm.windows(text.len()).any(|w| w == text)
}

/// A restore that has not ended puts a part of a map back in the middle of its repair:
/// what to say of one.
async fn restoring(app: &App, maps: &[Map]) -> anyhow::Result<Option<String>> {
    let classes: BTreeSet<&str> = maps
        .iter()
        .flat_map(|m| [m.class.as_str(), m.directory.as_str()])
        .collect();
    for class in classes {
        let waiting = control::pending_restores(&app.keys, &app.root, class).await;
        let waiting = waiting.map_err(|e| anyhow::anyhow!("listing the restores: {e}"))?;
        if let Some(name) = waiting.first() {
            return Ok(Some(format!(
                "a restore of {class}/{name} has not ended yet. Wait until `actor restore` says \
                 that it is done, then run this again"
            )));
        }
    }
    Ok(None)
}

/// A node from before this version answers nothing, and one whose object cannot be read
/// is of another version: nobody could tell what runs there. What to say of those.
async fn older_nodes(app: &App, nodes: &[Node]) -> anyhow::Result<Option<String>> {
    let unread = nodes::unread(app).await?;
    if let Some(key) = unread.first() {
        return Ok(Some(format!(
            "{key} in the bucket is of a node that this version cannot read: upgrade it, or see \
             `wasmkeep cluster status`"
        )));
    }
    let this = wasmkeep_cluster::upgrade::this_minor().map_err(|e| anyhow::anyhow!(e))?;
    let older = |n: &&Node| Minor::of_version(&n.info.version).is_none_or(|minor| minor < this);
    let (names, fence): (Vec<String>, Vec<String>) = nodes
        .iter()
        .filter(older)
        .map(|n| (n.named(), n.fence()))
        .unzip();
    Ok((!names.is_empty()).then(|| {
        format!(
            "every node of the app must run {this} or later for this, and {} does not. Upgrade \
             it, or if it is gone: {}",
            names.join(", "),
            fence.join("; ")
        )
    }))
}

/// A process of a node that is there now and was not before: it may have read the version
/// from before the hold when it started.
fn came_since<'a>(before: &[Node], now: &'a [Node]) -> Option<&'a Node> {
    let id = |n: &Node| (n.info.id.clone(), n.info.instance.clone());
    let known: BTreeSet<_> = before.iter().map(id).collect();
    now.iter().find(|n| !known.contains(&id(n)))
}

/// The rows that the files list, by map.
fn accepted(files: &[PathBuf], app: &str) -> anyhow::Result<BTreeMap<String, Vec<u8>>> {
    let mut accepted = BTreeMap::new();
    for file in files {
        let shown = file.display();
        let text = std::fs::read(file).with_context(|| format!("reading {shown}"))?;
        let v: Value = serde_json::from_slice(&text).unwrap_or_default();
        let (Some(of), Some(map), Some(rows)) =
            (v["app"].as_str(), v["map"].as_str(), v["accept"].as_str())
        else {
            bail!("--accept {shown}: not a list that `map repair` wrote");
        };
        anyhow::ensure!(of == app, "--accept {shown}: a list of {of}, not of {app}");
        let rows = wasmkeep_server::asks::unhex(rows)
            .with_context(|| format!("--accept {shown}: its list is damaged"))?;
        if accepted.insert(map.to_owned(), rows).is_some() {
            bail!("--accept: two lists of {map}");
        }
    }
    Ok(accepted)
}

/// What is held under the current deploy.
struct Holds {
    /// The configuration of each class with these maps, whole.
    config: BTreeMap<String, Vars>,
}
impl Holds {
    async fn read(app: &App, maps: &[Map]) -> anyhow::Result<Self> {
        let mut config = BTreeMap::new();
        for map in maps {
            if !config.contains_key(&map.class) {
                let vars = app.app_ref.deployed_config(&map.class).await?;
                config.insert(map.class.clone(), vars.unwrap_or_default());
            }
        }
        let all = config
            .iter()
            .find(|(_, vars)| hold::held(vars).contains("*"));
        if let Some((class, _)) = all {
            bail!(
                "class {class} holds every map ({HOLD}=*), and one map cannot be lifted out of \
                 that. Name the maps instead, in the class's configuration, and deploy with \
                 --lift-hold {class}: then run this again. Nothing was changed"
            );
        }
        Ok(Self { config })
    }
    /// Those of `noted`, of whichever class, whose hold is the one that the command set: every
    /// version has held the map, from that deploy to the current one. Where one did not, or
    /// where the versions between cannot all be read, a hold is somebody else's.
    async fn still_ours(app: &AppRef, noted: &Held) -> anyhow::Result<Held> {
        let (mut left, mut ours) = (noted.clone(), Held::new());
        let current = app.current().await?;
        let mut at = current.map(|current| (current.version, current.seq));
        while let Some((version, seq)) = at.take() {
            // One that was set after this version, and not by any that was met.
            left.retain(|_, by| by.seq <= seq);
            if left.is_empty() {
                break;
            }
            let (config, previous) = match app.configured(&version).await {
                Ok(configured) => configured,
                // Tidied away since, or of a later `wasmkeep`.
                Err(DeployError::Corrupt(_)) => break,
                Err(e) => return Err(e.into()),
            };
            left.retain(|map, by| {
                let (class, name) = map.split_once('/').unwrap_or_default();
                let vars = config.get(class);
                let held = vars.is_some_and(|vars| hold::held(vars).contains(name));
                if held && by.seq == seq && by.version == version {
                    ours.insert(map.clone(), by.clone());
                }
                held && by.seq < seq
            });
            // Each deploy has the next number. A rollback leaves versions out, and so does not
            // come to the one that is noted under its number.
            at = previous.zip(seq.checked_sub(1));
        }
        Ok(ours)
    }
    fn has(&self, map: &str) -> bool {
        let (class, name) = map.split_once('/').unwrap_or_default();
        let vars = self.config.get(class);
        vars.is_some_and(|vars| hold::held(vars).contains(name))
    }
    /// The configuration of each class in which these maps are held, or not.
    fn with(&self, maps: &BTreeSet<String>, held: bool) -> Vec<(String, Option<Vars>)> {
        let mut changed = Vec::new();
        for (class, before) in &self.config {
            let mut names = hold::held(before);
            for name in maps
                .iter()
                .filter_map(|m| m.strip_prefix(class)?.strip_prefix('/'))
            {
                if held {
                    names.insert(name.to_owned());
                } else {
                    names.remove(name);
                }
            }
            if names == hold::held(before) {
                continue;
            }
            let mut vars = before.clone();
            if names.is_empty() {
                vars.remove(HOLD);
            } else {
                let names: Vec<_> = names.into_iter().collect();
                vars.insert(HOLD.to_owned(), names.join(","));
            }
            changed.push((class.clone(), Some(vars)));
        }
        changed
    }
    fn plan(&self, maps: &[Map]) -> Vec<String> {
        let (held, open): (Vec<String>, Vec<String>) =
            maps.iter().map(Map::keeper).partition(|m| self.has(m));
        let count = |n: usize| {
            if n == 1 {
                "1 map".to_owned()
            } else {
                format!("{n} maps")
            }
        };
        let mut plan = Vec::new();
        if !open.is_empty() {
            plan.push(format!(
                "To hold, repair and open again: {}, {}. The clients of each get 503 from the \
                 first deploy to the last: about a minute if nothing is wrong, and until somebody \
                 has decided where it stops. The app's other classes and maps go on",
                count(open.len()),
                open.join(", ")
            ));
        }
        if !held.is_empty() {
            plan.push(format!(
                "To repair: {}, {}, held already. A hold that this command set is lifted once \
                 the map is clean; another one stays",
                count(held.len()),
                held.join(", ")
            ));
        }
        plan
    }
}

struct Run<'a> {
    app: &'a App,
    asked: Asked<'a>,
    note: Note<'a>,
    /// The deploy that everything is done under: this run's last one, or the one that it
    /// found. With another one current, it stops.
    deploy: u64,
    accepted: BTreeMap<String, Vec<u8>>,
    ends: BTreeMap<String, Ends>,
    nodes: Vec<Node>,
    /// The maps that this round repairs, all of them held: what each node has said, it has
    /// said of all.
    held: Vec<String>,
    /// Between a deploy and its note.
    switching: Arc<AtomicBool>,
}

impl Run<'_> {
    async fn all(&mut self, maps: &[Map]) -> anyhow::Result<()> {
        let mut maps: Vec<Map> = maps.to_vec();
        // A map that is not clean once it is open is held again and repaired once more.
        for again in [false, true] {
            self.hold(&maps).await?;
            for map in &maps {
                let ends = self.repair(map).await?;
                self.ends.insert(map.keeper(), ends);
            }
            let clean = |m: &&Map| self.ends.get(&m.keeper()) == Some(&Ends::Clean);
            let ours: Vec<Map> = maps
                .iter()
                .filter(clean)
                .filter(|m| self.note.maps().contains_key(&m.keeper()))
                .cloned()
                .collect();
            // Each was seen clean while others were still repaired: once more, just before
            // they are opened together. A part that was put back since stays under the hold.
            let mut not_clean = Vec::new();
            let mut still = Vec::new();
            for map in ours {
                if let Some(waits) = restoring(self.app, std::slice::from_ref(&map)).await? {
                    self.ends.insert(map.keeper(), Ends::Stopped(vec![waits]));
                    continue;
                }
                let left = match self.check(&map).await? {
                    Ok(answer) if answer.clean => {
                        still.push(map);
                        continue;
                    }
                    Ok(answer) => told(&answer),
                    Err(why) => vec![why],
                };
                println!("{}: not clean any more, and not opened", map.keeper());
                self.ends.insert(map.keeper(), Ends::Stopped(left));
                not_clean.push(map);
            }
            let ours = still;
            if !ours.is_empty() {
                self.lift(&ours).await?;
            }
            for map in ours {
                match self.clean_in_the_open(&map).await? {
                    None => {
                        self.ends.insert(map.keeper(), Ends::Open);
                    }
                    Some(why) => {
                        println!("{}: not clean without the hold: held again", map.keeper());
                        self.ends.insert(map.keeper(), Ends::Stopped(why));
                        not_clean.push(map);
                    }
                }
            }
            if not_clean.is_empty() {
                return Ok(());
            }
            if again {
                return self.hold(&not_clean).await;
            }
            maps = not_clean;
        }
        Ok(())
    }

    /// Holds what is not held yet, and returns once no node runs anything of before, and no
    /// call of before can arrive any more.
    async fn hold(&mut self, maps: &[Map]) -> anyhow::Result<()> {
        let holds = Holds::read(self.app, maps).await?;
        let names: BTreeSet<String> = maps.iter().map(Map::keeper).collect();
        let open: BTreeSet<String> = names.iter().filter(|m| !holds.has(m)).cloned().collect();
        if !open.is_empty() {
            println!("Holding {}", list(&open));
            self.switching.store(true, Ordering::SeqCst);
            let held = self.deploy(holds.with(&open, true), BTreeSet::new()).await;
            let noted = match held {
                Ok(by) => {
                    let mut noted = self.note.maps().clone();
                    noted.extend(open.into_iter().map(|map| (map, by.clone())));
                    self.note.set(noted).await
                }
                Err(e) => Err(e),
            };
            self.switching.store(false, Ordering::SeqCst);
            noted?;
        }
        self.held = names.into_iter().collect();
        self.settled(&self.held.clone()).await
    }

    async fn lift(&mut self, maps: &[Map]) -> anyhow::Result<()> {
        let holds = Holds::read(self.app, maps).await?;
        let names: BTreeSet<String> = maps.iter().map(Map::keeper).collect();
        println!("Lifting the hold of {}", list(&names));
        let before = self.note.maps().clone();
        self.switching.store(true, Ordering::SeqCst);
        let mut left = before.clone();
        left.retain(|map, _| !names.contains(map));
        let lifted = async {
            self.note.set(left).await?;
            let lifted = self.deploy(holds.with(&names, false), names).await;
            lifted.map(drop)
        }
        .await;
        if lifted.is_err() {
            // Held still, by this command.
            let held = Holds::still_ours(&self.app.app_ref, &before).await;
            let _ = self.note.set(held.unwrap_or_default()).await;
        }
        self.switching.store(false, Ordering::SeqCst);
        lifted
    }

    /// A deploy that changes these values alone, on the very version that this run knows.
    async fn deploy(
        &mut self,
        config: Vec<(String, Option<Vars>)>,
        lift_hold: BTreeSet<String>,
    ) -> anyhow::Result<SetBy> {
        self.note.still_mine().await?;
        let changes = Changes {
            config,
            lift_hold,
            only_on: Some(self.deploy),
            ..Changes::default()
        };
        let runtime = wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig::default())?;
        let app_ref = &self.app.app_ref;
        let deployed = app_ref.deploy_changes(&runtime, changes).await;
        let deployed = match deployed {
            Err(DeployError::Conflict) => return self.another_deploy().await,
            deployed => deployed?,
        };
        for line in deployed.diff.lines() {
            println!("  {line}");
        }
        println!("  deploy {}", deployed.current.seq);
        self.deploy = deployed.current.seq;
        Ok(SetBy {
            version: deployed.current.version,
            seq: deployed.current.seq,
        })
    }

    /// Stops if the current deploy is not the one of this run.
    async fn still_current(&self) -> anyhow::Result<()> {
        let current = self.app.app_ref.current().await?;
        if current.is_some_and(|c| c.seq == self.deploy) {
            return Ok(());
        }
        self.another_deploy().await
    }

    async fn another_deploy<T>(&self) -> anyhow::Result<T> {
        let app_ref = &self.app.app_ref;
        let Some(current) = app_ref.current().await? else {
            bail!("the app has no current version any more: this run stops");
        };
        let lifted = app_ref.lifted_holds(&current.version).await?;
        let lifted = lifted.map_or_else(
            || "It does not say that it lifted a hold".to_owned(),
            |maps| {
                format!(
                    "It lifted holds on purpose: {}",
                    maps.trim().replace('\n', "; ")
                )
            },
        );
        bail!(
            "another version was deployed meanwhile (deploy {}, and this run is at {}). {lifted}. \
             This run stops: stop what deploys, look at what is held below, and run this again",
            current.seq,
            self.deploy
        )
    }

    /// Waits until every node that may run says that nothing of before the hold runs on it,
    /// then as long as a call that one of them had sent may still arrive.
    async fn settled(&mut self, maps: &[String]) -> anyhow::Result<()> {
        let mut said = BTreeSet::new();
        let mut tell = |line: String| {
            if said.insert(line.clone()) {
                println!("{line}");
            }
        };
        loop {
            self.still_current().await?;
            let nodes = nodes::of_app(self.app).await?;
            if let Some(older) = older_nodes(self.app, &nodes).await? {
                bail!("{older}");
            }
            if !nodes.iter().any(|n| n.live) {
                tell(
                    "The maps are held, and no node of the app is live: start the nodes now".into(),
                );
                tokio::time::sleep(PAUSE).await;
                continue;
            }
            for node in nodes.iter().filter(|n| !n.live) {
                tell(node.silent());
            }
            let until = Instant::now() + nodes::WAIT;
            let answers = self
                .asked
                .ask(&nodes, self.deploy, maps, None, until)
                .await?;
            let last = tokio::time::Instant::now();
            let mut waits = false;
            for node in &nodes {
                let why = match answers.get(&node.info.id).map(|a| (a.deploy, &a.settled)) {
                    Some((deploy, Some(Ok(())))) if deploy == self.deploy => continue,
                    // It is about to: no word about that.
                    Some((deploy, _)) if deploy < self.deploy => None,
                    Some((_, Some(Err(why)))) => Some(format!("{}: {why}", node.named())),
                    Some(_) => None,
                    None if node.live => Some(format!("{} does not answer yet", node.named())),
                    None => Some(node.silent()),
                };
                waits = true;
                why.into_iter().for_each(&mut tell);
            }
            if waits {
                tokio::time::sleep(PAUSE).await;
                continue;
            }
            let margin = wasmkeep_server::restored_actor_waits();
            println!(
                "Every node runs with the hold. Waiting {} s for calls from before it",
                margin.as_secs()
            );
            tokio::time::sleep_until(last + margin).await;
            // One that came meanwhile is looked at like the others.
            let now = nodes::of_app(self.app).await?;
            if came_since(&nodes, &now).is_none() {
                self.nodes = now;
                return Ok(());
            }
        }
    }

    /// Repairs a map under the hold until it is clean, or needs somebody.
    async fn repair(&mut self, map: &Map) -> anyhow::Result<Ends> {
        let keeper = map.keeper();
        println!("Repairing {keeper}");
        if let Some(waits) = restoring(self.app, std::slice::from_ref(map)).await? {
            return Ok(Ends::Stopped(vec![waits]));
        }
        // As the bucket has it now that nothing splits any more.
        let map = &super::with_highest(&self.app.bucket(), map.clone()).await?;
        let Some(highest) = map.highest else {
            return Ok(Ends::Stopped(vec![
                "it has no shard in the bucket: nothing to repair. If it was never set up, delete \
                 its keeper and its directory"
                    .into(),
            ]));
        };
        let names = (
            map.class.as_str(),
            map.name.as_str(),
            map.directory.as_str(),
        );
        let accept = self.accepted.get(&keeper).cloned().unwrap_or_default();
        let (mut again, mut waits) = (Vec::new(), String::new());
        let (mut failed, mut unclean) = (0, 0);
        let mut before = Vec::new();
        loop {
            self.note.still_mine().await?;
            self.still_current().await?;
            if let Some(node) = came_since(&self.nodes, &nodes::of_app(self.app).await?) {
                println!("  {} has started: asked first", node.named());
                self.settled(&self.held.clone()).await?;
            }
            let body = wire::repair(names, highest, &accept, &again);
            let said = self.call(map, "repair", body).await?;
            let answer = match said {
                Ok(answer) => {
                    failed = 0;
                    answer
                }
                // A part that was put back answers nobody at first, and a call that failed
                // may have done its part: a repair is made again until it ends.
                Err(why) => {
                    failed += 1;
                    again = Vec::new();
                    if failed == TRIES * 3 {
                        return Ok(Ends::Stopped(vec![format!("its operator failed: {why}")]));
                    }
                    if failed % TRIES == 1 {
                        println!("  {why}; tried again");
                    }
                    tokio::time::sleep(PAUSE).await;
                    continue;
                }
            };
            if answer.clean {
                println!("  clean");
                return Ok(Ends::Clean);
            }
            if !answer.newer.is_empty() {
                // Where the list says nothing of what to do with them, `check` does.
                let advice = match answer.advice.is_empty() {
                    false => answer.advice.clone(),
                    true => match self.check(map).await? {
                        Ok(said) => said.advice,
                        Err(why) => vec![why],
                    },
                };
                return Ok(self.stop_at_rows(&keeper, &answer, advice));
            }
            if !answer.again.is_empty() {
                if answer.waits != waits {
                    println!("  waits for {}", answer.waits);
                }
                (again, waits) = (answer.again, answer.waits);
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            // It ended, and something is left that it does not do. The same again and
            // again is for somebody to look at.
            again = Vec::new();
            unclean = if answer.lines == before {
                unclean + 1
            } else {
                1
            };
            before.clone_from(&answer.lines);
            if unclean == TRIES {
                return Ok(Ends::Stopped(told(&answer)));
            }
            tokio::time::sleep(PAUSE).await;
        }
    }

    async fn call(&self, map: &Map, op: &str, body: Vec<u8>) -> anyhow::Result<Said> {
        let call = self
            .asked
            .call(&self.nodes, self.deploy, &map.name, op, body);
        Ok(call.await?.0)
    }

    /// Rows that the map leaves behind: it goes no further without a word on them.
    fn stop_at_rows(&self, keeper: &str, answer: &wire::Answer, advice: Vec<String>) -> Ends {
        let mut says = vec![
            "it stopped: shards have rows that the map leaves behind, newer ones or keys that \
             were deleted since. Nothing was done to them:"
                .to_owned(),
        ];
        says.extend(
            answer
                .newer
                .iter()
                .flat_map(|t| t.lines().map(str::to_owned)),
        );
        says.extend(advice);
        let list = json!({
            "app": self.app.named,
            "map": keeper,
            "rows": answer.newer,
            "accept": wasmkeep_server::asks::hex(&answer.accept),
        });
        let file = format!(
            "map-repair-{}-{}.json",
            keeper.replace('/', "-"),
            self.asked.run
        );
        // It has keys of the app in it: for its owner alone.
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let written = options
            .open(&file)
            .and_then(|mut f| f.write_all(format!("{list:#}\n").as_bytes()));
        says.push(match written {
            Ok(()) => format!(
                "If the lines above name a way that loses nothing, take that. Otherwise export \
                 the shards that they name (`wasmkeep actor export`) and compare. To go on, and \
                 leave exactly these rows aside: run this again with --map {keeper} --accept {file}"
            ),
            Err(e) => format!(
                "The list of these rows could not be written to {file} ({e}): run this again in a \
                 folder where it can, to have it"
            ),
        });
        Ends::Stopped(says)
    }

    async fn check(&self, map: &Map) -> anyhow::Result<Said> {
        let map = &super::with_highest(&self.app.bucket(), map.clone()).await?;
        let body = wire::check(&map.class, &map.name, &map.directory, map.highest);
        self.call(map, "check", body).await
    }

    /// Whether an open map is clean, once its shards serve again; else what is left.
    async fn clean_in_the_open(&mut self, map: &Map) -> anyhow::Result<Option<Vec<String>>> {
        let mut until = Instant::now() + PATIENCE;
        loop {
            self.still_current().await?;
            let said = self.check(map).await?;
            // Read after the answer: one of before it says nothing of what waits.
            let left = match (restoring(self.app, std::slice::from_ref(map)).await?, said) {
                (Some(waits), _) => {
                    until = Instant::now() + PATIENCE;
                    println!("{}: {waits}", map.keeper());
                    vec![waits]
                }
                (None, Ok(answer)) if answer.clean => {
                    println!("{}: clean, and open", map.keeper());
                    return Ok(None);
                }
                (None, Ok(answer)) => told(&answer),
                (None, Err(why)) => vec![why],
            };
            if Instant::now() >= until {
                return Ok(Some(left));
            }
            tokio::time::sleep(PAUSE).await;
        }
    }

    /// The last words: how each map came out, what is held now, by whom, and what to do.
    async fn say(self, maps: &[Map]) -> anyhow::Result<()> {
        println!();
        let holds = Holds::read(self.app, maps).await;
        let again = "To go on, and open it once it is clean: run this again";
        for map in maps {
            let keeper = map.keeper();
            let ours = self.note.maps().contains_key(&keeper);
            let (held, next) = match &holds {
                Ok(holds) if !holds.has(&keeper) => ("open", String::new()),
                Ok(_) if ours => ("HELD by this command", format!(". {again}")),
                Ok(_) => (
                    "HELD by the deployed configuration, not by this command",
                    format!(". To open it once it is clean: wasmkeep deploy --lift-hold {keeper}"),
                ),
                Err(_) => (
                    "not known to be open",
                    ". The bucket did not answer: run this without --yes to see".into(),
                ),
            };
            match self.ends.get(&keeper) {
                Some(Ends::Open) => println!("{keeper}: clean, open"),
                Some(Ends::Clean) if held == "open" => println!(
                    "{keeper}: clean under the hold, open, and not checked since: wasmkeep map check"
                ),
                Some(Ends::Clean) => println!("{keeper}: clean, {held}{next}"),
                Some(Ends::Stopped(why)) => {
                    println!("{keeper}: NOT CLEAN, {held}");
                    why.iter().for_each(|line| println!("  {line}"));
                    if ours && !why.iter().any(|line| line.contains("run this again")) {
                        println!(
                            "  Once that is done: run this again. It opens the map once it is clean"
                        );
                    }
                }
                None => println!("{keeper}: not repaired, {held}{next}"),
            }
        }
        // Held by a run before this one, which was about others.
        let named: BTreeSet<String> = maps.iter().map(Map::keeper).collect();
        let mut rest = self.note.maps().clone();
        rest.retain(|map, _| !named.contains(map));
        match Holds::still_ours(&self.app.app_ref, &rest).await {
            Ok(rest) => rest.keys().for_each(|map| {
                println!(
                    "{map}: not of this run, HELD by this command since another one. To go on: \
                     run this again with --map {map}"
                );
            }),
            Err(e) => {
                let rest = rest.into_keys().collect();
                println!("{}: held by a run before; now: {e}", list(&rest));
            }
        }
        self.note.end().await
    }
}

/// What is left to somebody, in lines.
fn told(answer: &wire::Answer) -> Vec<String> {
    let lines = answer.lines.iter().map(|(_, text)| text.clone());
    lines.chain(answer.advice.iter().cloned()).collect()
}

fn list(maps: &BTreeSet<String>) -> String {
    maps.iter().cloned().collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory};
    use sha2::{Digest as _, Sha256};

    /// Whether the command's hold of `kv/users`, set by version `v2` at sequence 2, is still
    /// its own when these versions came one after the other: each with the one before it and
    /// what it holds, the last of them current at `seq`.
    async fn ours(versions: &[(&str, Option<&str>, &str)], seq: u64) -> bool {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let put = async |name: String, text: String| {
            let at = format!("wk/apps/acme/shop/{name}");
            store.put(&at.as_str().into(), text.into()).await.unwrap();
        };
        for (id, previous, held) in versions {
            let config = format!("{HOLD}={held}\n");
            let digest = Sha256::digest(config.as_bytes());
            let digest: String = digest.iter().map(|b| format!("{b:02x}")).collect();
            let previous = previous.map(|p| format!("previous {p}\n"));
            let previous = previous.unwrap_or_default();
            let manifest =
                format!("wasmkeep-manifest 2\n{previous}class kv {digest}\nconfig kv {digest}\n");
            put(format!("{id}/manifest"), manifest).await;
            put(format!("{id}/kv.config"), config).await;
            put("current".into(), format!("{id} {seq} 3\n")).await;
        }
        let set_by = SetBy {
            version: "v2".into(),
            seq: 2,
        };
        let noted = Held::from([("kv/users".to_owned(), set_by)]);
        let app = AppRef::new(Arc::clone(&store), "wk", "acme", "shop");
        let ours = Holds::still_ours(&app, &noted).await.unwrap();
        assert!(ours.is_empty() || ours == noted);
        !ours.is_empty()
    }

    /// A hold is the command's for as long as every version since has it.
    #[tokio::test]
    async fn a_hold_is_the_commands_only_while_it_was_never_lifted() {
        let v2 = ("v2", Some("v1"), "users");
        let v3 = ("v3", Some("v2"), "orders,users");
        assert!(ours(&[v2], 2).await, "as it was set");
        assert!(ours(&[v2, v3, ("v4", Some("v3"), "users")], 4).await);
        let lifted = ("v3", Some("v2"), "orders");
        assert!(!ours(&[v2, lifted], 3).await, "open now");
        assert!(!ours(&[v2, lifted, ("v4", Some("v3"), "users")], 4).await);
        // To a version from before, which somebody had held the map in.
        assert!(!ours(&[v2, ("v1", None, "users")], 3).await);
        // Back to its own, over one that may have opened the map.
        assert!(!ours(&[("v1", None, "users"), v2], 4).await);
        // One between is gone, or the numbers do not fit: nobody can tell.
        assert!(!ours(&[v2, ("v4", Some("v3"), "users")], 4).await);
        assert!(!ours(&[v2, v3], 5).await);
    }
}

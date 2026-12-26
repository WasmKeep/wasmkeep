//! `wasmkeep map check`: the sharded maps of an app, found in its bucket, and what the
//! operator of each says (ADR 0049, section 9). The operator is a class of the app: a
//! node calls it, asked through the bucket ([`wasmkeep_server::asks`]). It changes no map.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path as Key;
use serde_json::json;
use wasmkeep_cluster::control::{self, Keys as _};
use wasmkeep_cluster::membership::{self, NodeInfo};
use wasmkeep_cluster::node_lease::NodeState;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_runtime::ActorAddress;
use wasmkeep_server::asks::{self, Answer, Ask, Call, Called};
use wasmkeep_storage::{ActorDb, SqlValue};

use crate::delete_guard::Bucket;

mod wire;

/// Requests that wait at once.
const TOGETHER: usize = 4;
/// How long a node may take to find a request, and to claim its call.
const CLAIM_WITHIN: Duration = Duration::from_secs(30);
/// How long the answers are waited for: the claim, then the call, which its node ends
/// after 30 s if nothing else is set.
const WAIT: Duration = Duration::from_secs(75);
/// How often the nodes are told of a request again: the word may have been lost.
const AGAIN: Duration = Duration::from_secs(10);
/// The exit code for a map that needs something, or gave no answer.
const NOT_CLEAN: i32 = 2;

#[derive(Debug, clap::Subcommand)]
pub(crate) enum MapCommand {
    /// Find an app's sharded maps in its bucket, and run `check` of each through its
    /// operator, on a node of the app. Changes nothing in them. Exit code 0: all are
    /// clean; 2: at least one needs something, or gave no answer.
    Check(CheckArgs),
}

#[derive(Debug, clap::Args)]
pub(crate) struct CheckArgs {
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

    /// Print JSON instead of lines, for scripts.
    #[arg(long)]
    json: bool,

    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
}

pub(crate) fn run(command: &MapCommand) -> anyhow::Result<()> {
    let MapCommand::Check(args) = command;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    if !rt.block_on(check(args))? {
        std::process::exit(NOT_CLEAN);
    }
    Ok(())
}

/// A map, as the bucket has it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Map {
    /// The class of its shards and its keeper.
    class: String,
    name: String,
    /// The class of its directory.
    directory: String,
    /// The highest number of a shard.
    highest: Option<u64>,
}
impl Map {
    fn keeper(&self) -> String {
        format!("{}/{}", self.class, self.name)
    }
}

/// What a map's operator said, or why it did not.
type Said = Result<wire::Answer, String>;

async fn check(args: &CheckArgs) -> anyhow::Result<bool> {
    let (tenant, app) = &args.app;
    let named = format!("{tenant}/{app}");
    let (store, prefix) = wasmkeep_cli::open_bucket_unchecked(&args.bucket)?;
    crate::answers_async(&args.bucket, &store, &prefix).await?;
    crate::refuse_deleted_async(&store, &prefix, tenant, app).await?;
    let root = StateRoot::new(&prefix, tenant, app);
    let opener = wasmkeep_cli::history_opener(&store, &root, args.secrets.load()?).await?;
    let bucket = Bucket {
        store: &store,
        root: &root,
        opener,
    };
    let maps = if args.maps.is_empty() {
        find(&bucket).await?
    } else {
        named_maps(&bucket, &args.maps).await?
    };
    if maps.is_empty() {
        if args.json {
            println!("{}", json!({ "app": named, "maps": [] }));
        } else {
            println!("{named} has no sharded map in the bucket");
        }
        return Ok(true);
    }
    // On stderr with --json: what comes takes a while.
    let tell = |line: String| match args.json {
        true => eprintln!("{line}"),
        false => println!("{line}"),
    };
    for map in &maps {
        let highest = map.highest.map_or_else(
            || "no shard in the bucket".to_owned(),
            |n| format!("highest shard number {n}"),
        );
        tell(format!(
            "Found {}, {highest}, directory {}/shard:{}",
            map.keeper(),
            map.directory,
            map.name
        ));
    }
    let deploy = operator_there(&store, &prefix, &args.app).await?;
    let keys = ObjectStoreBucket::new(Arc::clone(&store), prefix.clone());
    let nodes = nodes_of(&keys, &named).await?;
    anyhow::ensure!(
        nodes.iter().any(|n| n.live),
        "no node of {named} is live, and a map's operator runs on one. Start a node, and run \
         this again (`wasmkeep cluster status` shows them)"
    );
    let asked = Asked {
        keys: &keys,
        root: &root,
        run: control::new_request_id(),
        deploy,
        nodes: &nodes,
    };
    let answers: Vec<(Said, BTreeMap<String, Answer>)> = futures_util::stream::iter(&maps)
        .map(|map| asked.check(map))
        .buffered(TOGETHER)
        .try_collect()
        .await?;
    let mut answered = BTreeMap::new();
    let mut all_clean = true;
    let mut shown = Vec::new();
    for (map, (said, nodes)) in maps.iter().zip(answers) {
        answered.extend(nodes);
        all_clean &= said.as_ref().is_ok_and(|a| a.clean);
        if args.json {
            shown.push(as_json(map, &said));
        } else {
            lines(map, &said).iter().for_each(|line| println!("{line}"));
        }
    }
    let missing = nodes_say(&nodes, &answered, deploy);
    missing.iter().for_each(|line| eprintln!("warning: {line}"));
    if args.json {
        println!("{:#}", json!({ "app": named, "maps": shown }));
    }
    Ok(all_clean)
}

/// The maps of the app: every actor named `shard:MAP` that is a directory, whose table
/// names the keeper of the map.
async fn find(bucket: &Bucket<'_>) -> anyhow::Result<Vec<Map>> {
    let folder = Key::from(bucket.root.bucket_base(Family::History));
    let classes = wasmkeep_server::history::list_with_delimiter(bucket.store, &folder)
        .await
        .map_err(|e| anyhow::anyhow!("listing {folder}: {e}"))?;
    let mut maps = Vec::new();
    for class in &classes.common_prefixes {
        let Some(class) = class.filename() else {
            continue;
        };
        for name in bucket.names_from(class, "shard:").await? {
            let directory = ActorAddress::new(bucket.root.tenant(), class, &name)?;
            let shown = format!("{class}/{name}");
            let read = bucket.read(&directory, owner_of).await;
            let read =
                read.with_context(|| format!("reading {shown}, which may be a map's directory"))?;
            // Deleted, or of no map: the group of a room has a directory too.
            let Some((false, Some(owner))) = read else {
                continue;
            };
            if let Some(map) = kept_by(&owner, class, &name) {
                maps.push(with_highest(bucket, map).await?);
            }
        }
    }
    maps.sort_by_key(Map::keeper);
    Ok(maps)
}

/// The map whose directory `class/name` belongs to `owner` (`TENANT/CLASS/MAP`).
fn kept_by(owner: &str, class: &str, name: &str) -> Option<Map> {
    let map = name.strip_prefix("shard:")?;
    let (_, keeper) = owner.split_once('/')?;
    let (shards, kept) = keeper.split_once('/')?;
    (kept == map).then(|| Map {
        class: shards.to_owned(),
        name: map.to_owned(),
        directory: class.to_owned(),
        highest: None,
    })
}

/// The maps that `--map` names.
async fn named_maps(bucket: &Bucket<'_>, named: &[String]) -> anyhow::Result<Vec<Map>> {
    let mut maps: Vec<Map> = Vec::new();
    for keeper in named {
        let (class, name) = keeper
            .split_once('/')
            .with_context(|| format!("--map {keeper}: expected CLASS/MAP"))?;
        let address = ActorAddress::new(bucket.root.tenant(), class, name)
            .with_context(|| format!("--map {keeper}"))?;
        let read = bucket.read(&address, directory_of).await;
        let read = read.with_context(|| format!("reading {keeper}"))?;
        // `CLASS/shard:MAP`
        let directory = match &read {
            Some((false, Some(directory))) => directory.split_once('/').map(|(class, _)| class),
            _ => None,
        };
        let directory = directory.with_context(|| {
            format!(
                "--map {keeper}: this actor is not the keeper of a sharded map in the bucket. \
                 Without --map, every map is found by its directory"
            )
        })?;
        let map = Map {
            class: class.to_owned(),
            name: name.to_owned(),
            directory: directory.to_owned(),
            highest: None,
        };
        if !maps.iter().any(|m| m.keeper() == *keeper) {
            maps.push(with_highest(bucket, map).await?);
        }
    }
    Ok(maps)
}

async fn with_highest(bucket: &Bucket<'_>, mut map: Map) -> anyhow::Result<Map> {
    let keeper = ActorAddress::new(bucket.root.tenant(), &map.class, &map.name)?;
    let shards = bucket.shards(&keeper).await?;
    let number = |shard: &String| shard.rsplit_once('.')?.1.parse().ok();
    map.highest = shards.iter().filter_map(number).max();
    Ok(map)
}

/// The one text that `query` finds in a table that this SDK's tables have.
fn text_in(db: &mut ActorDb, table: &str, column: &str) -> anyhow::Result<Option<String>> {
    let named = "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1";
    let there = db.query(named, &[SqlValue::Text(table.to_owned())])?;
    if there.values.is_empty() {
        return Ok(None);
    }
    let rows = db.query(&format!("SELECT {column} FROM {table} LIMIT 1"), &[])?;
    let found = rows.values.into_iter().flatten().next();
    Ok(match found {
        Some(SqlValue::Text(text)) => Some(text),
        _ => None,
    })
}
/// Whose a directory is.
fn owner_of(db: &mut ActorDb) -> anyhow::Result<Option<String>> {
    text_in(db, "wasmkeep_directory_map", "owner")
}
/// The directory of a keeper's map.
fn directory_of(db: &mut ActorDb) -> anyhow::Result<Option<String>> {
    text_in(db, "wasmkeep_shard_keeper", "directory")
}

/// The deploy in force, once it is known to have a map's operator.
async fn operator_there(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    (tenant, app): &(String, String),
) -> anyhow::Result<u64> {
    let app_ref = wasmkeep_server::apps::AppRef::new(Arc::clone(store), prefix, tenant, app);
    let current = app_ref.current().await?;
    let current = current.with_context(|| format!("nothing is deployed for {tenant}/{app}"))?;
    let version = app_ref.version(&current.version).await?;
    anyhow::ensure!(
        crate::map_operator::is_in(&version.classes),
        "{tenant}/{app} has no operator for its maps: no class `operator` that is \
         map-operator.wasm of the release. Nothing was asked. Deploy it with the app \
         (`--actor operator=map-operator.wasm --access operator=internal`, or in the project \
         file); not while a map is under repair or an actor of it is being restored"
    );
    Ok(current.seq)
}

/// A node of the app that may run: live by its heartbeat, or silent with no proof that
/// it has stopped.
struct Node {
    info: NodeInfo,
    live: bool,
}

async fn nodes_of(keys: &ObjectStoreBucket, app: &str) -> anyhow::Result<Vec<Node>> {
    let lease = wasmkeep_server::LeaseConfig::default_safe();
    let horizon = wasmkeep_server::heartbeat_horizon_ms(wasmkeep_server::DEFAULT_HEARTBEAT, &lease);
    let now = crate::status::now_ms();
    let all = membership::all_heartbeats(keys).await;
    let all = all.map_err(|e| anyhow::anyhow!("listing the heartbeats: {e}"))?;
    let stopped = |n: &NodeInfo| matches!(n.lease, Some(NodeState::Released | NodeState::Fenced));
    let of_app = all
        .into_iter()
        .filter(|n| membership::serves(n, app) && !stopped(n));
    Ok(of_app
        .map(|info| Node {
            live: membership::is_live(&info, now, horizon),
            info,
        })
        .collect())
}

/// What to say of nodes that did not answer, or that run another deploy.
fn nodes_say(nodes: &[Node], answered: &BTreeMap<String, Answer>, deploy: u64) -> Vec<String> {
    let mut says = Vec::new();
    for Node { info, live } in nodes {
        let node = format!("node {} ({})", info.id, info.version);
        match answered.get(&info.id) {
            Some(a) if a.deploy != deploy => says.push(format!(
                "{node} runs deploy {}, and the current one is {deploy}",
                a.deploy
            )),
            Some(_) => {}
            None if *live => says.push(format!(
                "{node} did not answer: a node from before 0.21 does not, nor one that cannot \
                 reach the bucket"
            )),
            None => says.push(format!(
                "{node} is silent, and nothing shows that it has stopped. If it has: \
                 wasmkeep cluster fence {}",
                info.id
            )),
        }
    }
    says
}

/// One run's requests to the nodes.
struct Asked<'a> {
    keys: &'a ObjectStoreBucket,
    root: &'a StateRoot,
    run: String,
    deploy: u64,
    nodes: &'a [Node],
}

impl Asked<'_> {
    /// `check` of `map` by its operator, and what each node answered. The request's
    /// objects are gone afterwards.
    async fn check(&self, map: &Map) -> anyhow::Result<(Said, BTreeMap<String, Answer>)> {
        let ask = Ask {
            run: self.run.clone(),
            deploy: self.deploy,
            within_ms: u64::try_from(CLAIM_WITHIN.as_millis())?,
            call: Call {
                map: map.name.clone(),
                op: "check".into(),
                body: wire::check(&map.class, &map.name, &map.directory, map.highest),
            },
        };
        let folder = asks::folder(self.root);
        let until = Instant::now() + WAIT;
        let answered = loop {
            let key = asks::key(self.root, &control::new_ordered_request_id());
            let answered = self.answers(&folder, &key, &ask, until).await;
            self.forget(&folder, &key).await;
            let answered = answered?;
            // All have answered, and none runs the current deploy yet: they are asked
            // again once they had a moment to take it.
            let called = answered.values().any(|a| a.called.is_some());
            if called || Instant::now() >= until {
                break answered;
            }
        };
        let called = answered.values().find_map(|a| a.called.as_ref());
        let said = match called {
            Some(Called::Answered(200, body)) => wire::Answer::decode(body)
                .ok_or_else(|| "the operator's answer is not one that this version reads".into()),
            Some(Called::Answered(status, body)) => {
                let why = String::from_utf8_lossy(body);
                Err(format!("the operator answered {status}: {}", why.trim()))
            }
            Some(Called::Failed(why)) => Err(why.clone()),
            None if answered.is_empty() => Err("no node answered".into()),
            None if answered.values().any(|a| a.deploy > self.deploy) => {
                Err("another version was deployed meanwhile: run this again".into())
            }
            None => Err(format!(
                "no node made the call: none runs deploy {} yet, or the one that took it stopped",
                self.deploy
            )),
        };
        Ok((said, answered))
    }

    /// Files the request, and reads the answers until each live node has given one, and
    /// the call's is there if a node took it, or until `until`.
    async fn answers(
        &self,
        folder: &str,
        key: &str,
        ask: &Ask,
        until: Instant,
    ) -> anyhow::Result<BTreeMap<String, Answer>> {
        crate::file_request(self.keys, key, &ask.encode())
            .await
            .context("writing the request to the nodes")?;
        let mut answered: BTreeMap<String, Answer> = BTreeMap::new();
        let begun = Instant::now();
        let mut told = None;
        while Instant::now() < until {
            if told.is_none_or(|at: Instant| at.elapsed() >= AGAIN) {
                crate::announce_intent_async(self.keys).await;
                told = Some(Instant::now());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            // A read that fails is made again: the answers stay there.
            let Ok(listed) = self.keys.list_keys(folder).await else {
                continue;
            };
            for (listed, _) in &listed {
                let Some(node) = asks::answered_by(key, listed) else {
                    continue;
                };
                if answered.contains_key(node) {
                    continue;
                }
                if let Ok(Some(body)) = self.keys.get_body(listed).await
                    && let Some(answer) = Answer::decode(&body)
                {
                    answered.insert(node.to_owned(), answer);
                }
            }
            let live = self.nodes.iter().filter(|n| n.live);
            let called = answered.values().any(|a| a.called.is_some());
            let claim = asks::claim_key(key);
            let taken = listed.iter().any(|(listed, _)| *listed == claim);
            if (called || !taken) && live.into_iter().all(|n| answered.contains_key(&n.info.id)) {
                break;
            }
            // Nobody else is waited for once the call is over, but for a moment.
            if called && begun.elapsed() > AGAIN {
                break;
            }
        }
        Ok(answered)
    }

    /// Takes the request and all that came of it out of the bucket: best effort, the
    /// nodes delete what is left.
    async fn forget(&self, folder: &str, key: &str) {
        let _ = self.keys.delete(key).await;
        for (listed, _) in self.keys.list_keys(folder).await.unwrap_or_default() {
            if listed.starts_with(key) {
                let _ = self.keys.delete(&listed).await;
            }
        }
    }
}

/// A map in lines: the first says whether it is clean.
fn lines(map: &Map, said: &Said) -> Vec<String> {
    let keeper = map.keeper();
    let answer = match said {
        Ok(answer) => answer,
        Err(why) => return vec![format!("{keeper}: not checked: {why}")],
    };
    let mut lines = vec![format!(
        "{keeper}: {}",
        if answer.clean { "clean" } else { "NOT CLEAN" }
    )];
    lines.extend(answer.lines.iter().map(|(_, text)| format!("  {text}")));
    // What a clean map says of the next step is for a repair.
    if !answer.clean {
        lines.extend(answer.advice.iter().map(|text| format!("  {text}")));
    }
    lines
}

fn as_json(map: &Map, said: &Said) -> serde_json::Value {
    let mut shown = json!({
        "map": map.keeper(),
        "directory": map.directory,
        "highest": map.highest,
        "clean": said.as_ref().is_ok_and(|a| a.clean),
    });
    match said {
        Ok(answer) => {
            let line = |(blocks, text): &(bool, String)| json!({"text": text, "blocks": blocks});
            shown["lines"] = answer.lines.iter().map(line).collect();
            shown["advice"] = json!(answer.advice);
        }
        Err(why) => shown["not_checked"] = json!(why),
    }
    shown
}

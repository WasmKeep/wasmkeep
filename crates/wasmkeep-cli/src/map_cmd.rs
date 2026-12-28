//! `wasmkeep map`: the sharded maps of an app, found in its bucket. `check` has the operator
//! of each say how it stands (ADR 0049, section 9), and changes no map; `repair` holds
//! them, has the operator repair each, and lifts the hold ([`repair`]). The operator is a
//! class of the app: a node calls it, asked through the bucket ([`nodes`]).
use std::sync::Arc;

use anyhow::Context as _;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path as Key;
use serde_json::json;
use wasmkeep_cluster::control;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_runtime::ActorAddress;
use wasmkeep_server::apps::AppRef;
use wasmkeep_storage::{ActorDb, SqlValue};

use crate::delete_guard::Bucket;
use nodes::{Answers, Asked, Said};

mod nodes;
mod note;
mod repair;
mod wire;

/// Requests that wait at once.
const TOGETHER: usize = 4;
/// The exit code for a map that needs something, or gave no answer.
const NOT_CLEAN: i32 = 2;

#[derive(Debug, clap::Subcommand)]
pub(crate) enum MapCommand {
    /// Find an app's sharded maps in its bucket, and run `check` of each through its
    /// operator, on a node of the app. Changes nothing in them. Exit code 0: all are
    /// clean; 2: at least one needs something, or gave no answer.
    Check(CheckArgs),
    /// Repair an app's sharded maps after a restore: hold them, have the operator of each
    /// repair it, and lift the hold of those that are clean. Without --yes it says what it
    /// would do. It never leaves rows behind that you have not accepted, nor lifts a hold
    /// that it did not set. Exit code 0: all are clean and open; 2: at least one is not.
    Repair(repair::RepairArgs),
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
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let clean = match command {
        MapCommand::Check(args) => rt.block_on(check(args))?,
        MapCommand::Repair(args) => args.record.report(rt.block_on(repair::run(args)))?,
    };
    if !clean {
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
    fn found(&self) -> String {
        let highest = self.highest.map_or_else(
            || "no shard in the bucket".to_owned(),
            |n| format!("highest shard number {n}"),
        );
        format!(
            "Found {}, {highest}, directory {}/shard:{}",
            self.keeper(),
            self.directory,
            self.name
        )
    }
}

/// The app, in its bucket.
struct App {
    /// `TENANT/APP`.
    named: String,
    /// The bucket, as it was given.
    url: String,
    store: Arc<dyn object_store::ObjectStore>,
    keys: ObjectStoreBucket,
    root: StateRoot,
    app_ref: AppRef,
    opener: Arc<wasmkeep_server::history::Opener>,
    asker: wasmkeep_server::asks::Asker,
}
impl App {
    async fn open(
        (tenant, app): &(String, String),
        bucket: &str,
        secrets: &wasmkeep_cli::SecretsKeyArgs,
    ) -> anyhow::Result<Self> {
        let (store, prefix) = wasmkeep_cli::open_bucket_unchecked(bucket)?;
        crate::answers_async(bucket, &store, &prefix).await?;
        crate::refuse_deleted_async(&store, &prefix, tenant, app).await?;
        // It writes what a node of the app reads: as every command that writes, not below
        // the app's upgrade floor.
        let readers =
            wasmkeep_server::apps::Readers::read(Arc::clone(&store), &prefix, tenant, app);
        let readers = readers.await?;
        wasmkeep_cluster::upgrade::this_minor()
            .and_then(|this| readers.writer(this))
            .map_err(|why| anyhow::anyhow!("{tenant}/{app}: {why}. Nothing was asked"))?;
        let root = StateRoot::new(&prefix, tenant, app);
        let secrets = secrets.load()?;
        let asker = wasmkeep_server::asks::Asker::new(&store, &root, secrets.clone());
        let opener = wasmkeep_cli::history_opener(&store, &root, secrets).await?;
        Ok(Self {
            named: format!("{tenant}/{app}"),
            url: bucket.to_owned(),
            keys: ObjectStoreBucket::new(Arc::clone(&store), prefix.clone()),
            app_ref: AppRef::new(Arc::clone(&store), &prefix, tenant, app),
            store,
            root,
            opener: Arc::new(opener),
            asker,
        })
    }
    fn bucket(&self) -> Bucket<'_> {
        Bucket {
            store: &self.store,
            root: &self.root,
            opener: Arc::clone(&self.opener),
        }
    }
    /// The maps that `--map` names, or all.
    async fn maps(&self, named: &[String]) -> anyhow::Result<Vec<Map>> {
        if named.is_empty() {
            find(&self.bucket()).await
        } else {
            named_maps(&self.bucket(), named).await
        }
    }
    fn asked(&self) -> Asked<'_> {
        Asked {
            keys: &self.keys,
            root: &self.root,
            run: control::new_request_id(),
            app: &self.named,
            bucket: &self.url,
            asker: &self.asker,
        }
    }
}

async fn check(args: &CheckArgs) -> anyhow::Result<bool> {
    let app = App::open(&args.app, &args.bucket, &args.secrets).await?;
    let named = &app.named;
    let maps = app.maps(&args.maps).await?;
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
        tell(map.found());
    }
    let (deploy, _) = operator_there(&app).await?;
    let nodes = nodes::of_app(&app).await?;
    anyhow::ensure!(
        nodes.iter().any(|n| n.live),
        "no node of {named} is live, and a map's operator runs on one. Start a node, and run \
         this again (`wasmkeep cluster status` shows them)"
    );
    let asked = app.asked();
    let answers = check_each(&asked, &nodes, deploy, &maps).await?;
    let mut answered = Answers::new();
    let mut all_clean = true;
    let mut shown = Vec::new();
    for (map, (said, by)) in maps.iter().zip(answers) {
        answered.extend(by);
        all_clean &= said.as_ref().is_ok_and(|a| a.clean);
        if args.json {
            shown.push(as_json(map, &said));
        } else {
            lines(map, &said).iter().for_each(|line| println!("{line}"));
        }
    }
    let missing = nodes::say(&nodes, &answered, deploy);
    missing.iter().for_each(|line| eprintln!("warning: {line}"));
    if args.json {
        println!("{:#}", json!({ "app": named, "maps": shown }));
    }
    Ok(all_clean)
}

/// What the operator of each map says of it.
async fn check_each(
    asked: &Asked<'_>,
    nodes: &[nodes::Node],
    deploy: u64,
    maps: &[Map],
) -> anyhow::Result<Vec<(Said, Answers)>> {
    let checked = |map: &Map| {
        let body = wire::check(&map.class, &map.name, &map.directory, map.highest);
        let name = map.name.clone();
        async move { asked.call(nodes, deploy, &name, "check", body).await }
    };
    futures_util::stream::iter(maps)
        .map(checked)
        .buffered(TOGETHER)
        .try_collect()
        .await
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

/// The deploy in force and its components, once it is known to have a map's operator.
async fn operator_there(app: &App) -> anyhow::Result<(u64, Vec<(String, Vec<u8>)>)> {
    let named = &app.named;
    let current = app.app_ref.current().await?;
    let current = current.with_context(|| format!("nothing is deployed for {named}"))?;
    let version = app.app_ref.version(&current.version).await?;
    anyhow::ensure!(
        crate::map_operator::is_in(&version.classes),
        "{named} has no operator for its maps: no class `operator` that is map-operator.wasm of \
         the release. Nothing was asked, and nothing changed. Deploy it with the app (`--actor \
         operator=map-operator.wasm --access operator=internal`, or in the project file); not \
         while a map is under repair or an actor of it is being restored"
    );
    // Before a map is held for nothing.
    let config = app.app_ref.deployed_config("operator").await?;
    let callers = config
        .as_ref()
        .and_then(|vars| vars.get("OPERATOR_CALLERS"));
    let named_there = |v: &String| v.split([',', ' ']).any(|c| c == "_command");
    anyhow::ensure!(
        callers.is_none_or(named_there),
        "the operator would refuse it: OPERATOR_CALLERS, in the configuration of class `operator`, \
         names who may call, and a `wasmkeep` command calls as `_command`. Add `_command` there, \
         and deploy. Nothing was asked, and nothing changed"
    );
    Ok((current.seq, version.classes))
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

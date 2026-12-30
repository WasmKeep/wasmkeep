//! `wasmkeep state` ([ADR 0051](../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md)):
//! an app's data keys, under which its state is encrypted in the bucket. The
//! work is in `wasmkeep_server::state_keys`, for a node to call too; here are
//! the flags, what is asked of the operator and what is printed. No key is
//! ever printed: ids, numbers and ages only.

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use clap::{Args, Subcommand};
use wasmkeep_cli::changes::{Change, Operation, RecordArgs};
use wasmkeep_cluster::upgrade::OLD_FILES_SEALING_BUILT;
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{
    FilesStep, FilesUse, Finish, Finished, Lost, Operator, StateKeyError, StateKeys, Tried, Use,
    Wait, WithoutARecord,
};

#[derive(Debug, Subcommand)]
pub(crate) enum StateCommand {
    /// Show whether an app's state is encrypted in the bucket, and its data
    /// keys: the number and age of each, the ids of the secrets keys that wrap
    /// it, and what is missing or damaged. It says whether the app's files are
    /// encrypted too (`wasmkeep deploy --encrypt`); static assets never are.
    /// Never a key. It reads only, and works without a secrets key, saying
    /// what it then could not check. Exits with an error when something is
    /// missing or damaged.
    Status(StatusArgs),
    /// Encrypt the state of an app's actors in the bucket from now on, for good. Its files come
    /// after that, with `--files`; static assets are not encrypted. Every live node must be able to serve it then; it
    /// waits until each says that all it writes is encrypted. Run again, it goes on from
    /// where it was. `--finish` ends it, once the nodes have written again what was there
    /// before.
    /// Without `--yes` it says what the nodes will do afterwards, and exits with 2.
    /// With `--rewrite-current`: write the object that says how the app stands
    /// again, once lost or damaged.
    Seal(SealArgs),
    /// Try a copy of the secrets key, brought back from where it is kept: whether it alone
    /// opens the app's data keys. It leaves the date beside them, which `state status`
    /// shows. Do it after each change of the key, and with each trial of a backup.
    TryCopy(CopyArgs),
    /// Draw a new data key for an encrypted app: new state is encrypted under it, and what
    /// is there stays under the keys before until `--finish`. It waits until every
    /// live node encrypts under it. Without `--yes` it says what the nodes will do
    /// afterwards, and exits with 2. To change the secrets key: `secrets rotate-key`.
    RotateKey(RotateArgs),
    /// Say that this app was restored as a
    /// whole (`backup restore`) by a `wasmkeep` before 0.20, when `--finish` names actors
    /// without an ownership record. Such a restore left nothing that tells its actors from
    /// those that were removed, so the nodes leave alone each that has not run since. With
    /// this they take all that are there now, which also brings back an actor that was
    /// removed, if its removal left a history that opens. Without `--yes` it names them,
    /// and exits with 2. It runs no actor.
    WasRestored(WasRestoredArgs),
    /// Leave an app as it was, that `state seal`
    /// began to encrypt and did not: it was stopped, or cannot go on. From when it marked the
    /// app's upgrade floor, a node that starts may refuse the app. This takes that mark off,
    /// and those nodes serve the app again by themselves. Only while nothing is encrypted: it
    /// reads the first bytes of all of the app's history, and asks what each live node saw. Not
    /// beside a restore. Do not run it while a `state seal` runs. Backups are not looked at:
    /// one is encrypted only if the app was.
    /// An app that is encrypted stays so, for good. Without `--yes` it only looks, and exits
    /// with 2.
    GiveUpSealing(GiveUpArgs),
}

#[derive(Debug, Args)]
pub(crate) struct Of {
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,
    /// The app, as TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    app: (String, String),
}

/// Of the commands after which the nodes write every actor again.
#[derive(Debug, Args)]
pub(crate) struct Again {
    /// Go on; without it, say what the nodes will do and exit with 2.
    #[arg(long)]
    yes: bool,
    /// Do not list the app's whole history to say how much that is: it takes
    /// minutes for a very large app.
    #[arg(long)]
    no_estimate: bool,
    /// How long to wait for the nodes, in seconds. What they have not done by then
    /// is named, and they go on with it.
    #[arg(long, value_name = "SECS", default_value_t = 600)]
    wait: u64,
}

#[derive(Debug, Args)]
pub(crate) struct StatusArgs {
    #[command(flatten)]
    of: Of,
    /// The secrets key file, to check that the data keys open and to tell
    /// their age. Repeatable, during a change of secrets key.
    #[arg(long = "secrets-key", value_name = "FILE")]
    secrets_keys: Vec<PathBuf>,
    /// Also count the plain and the encrypted objects of the history, by data
    /// key, by the first bytes of each: none is opened, so this proves nothing
    /// of their content. It lists the app's whole history and sends one small
    /// GET per object.
    #[arg(long)]
    history: bool,
    /// Print it as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct SealArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    #[command(flatten)]
    of: Of,
    /// The secrets key file, which wraps the data key. Give each one the nodes
    /// hold, during a change of secrets key.
    #[arg(long = "secrets-key", value_name = "FILE", required = true)]
    secrets_keys: Vec<PathBuf>,
    /// A copy of the secrets key file, brought back from where it is kept, away from the
    /// nodes and from the bucket. Required: whoever loses that key loses the state of every
    /// encrypted app, and every backup of it, for good. It is checked that this copy holds
    /// the same key, and opens the app's data key, before anything is encrypted. That proves
    /// that it is good now, not that it will last: try it again from time to time with
    /// `state try-copy`.
    #[arg(long, value_name = "COPY", conflicts_with = "rewrite_current")]
    key_is_backed_up: Option<PathBuf>,
    /// Say that every machine that runs `wasmkeep backup` for this bucket is at 0.19
    /// or later and has the app's secrets key. Required: another one refuses an app
    /// that is encrypted, and then completes no backup of any app it covers. This
    /// command cannot check it: nothing in the cluster says where the backups go.
    /// `wasmkeep backup list --from ARCHIVE` shows which version wrote each run.
    #[arg(long, conflicts_with = "rewrite_current")]
    backups_are_upgraded: bool,
    /// Say that the app's files (`wasmkeep:actor/blobs`) stay readable in the
    /// bucket: only what actors keep in their databases is encrypted. Required for
    /// an app whose deployed version can use files, or that has no deployed version
    /// to look at. A component in TypeScript or Python always can.
    #[arg(long, conflicts_with = "rewrite_current")]
    files_stay_plain: bool,
    #[command(flatten)]
    again: Again,
    /// The last step, once the nodes have written all that was there before again: from
    /// then on the app takes encrypted objects only, for good. It waits for the nodes (two
    /// minutes at least), then looks at the first bytes of every object of the app's
    /// history: a small GET each, minutes to hours for a large app, which goes on being
    /// served. It refuses, and says why for each actor, while one is in the clear, or while
    /// an `actor restore` is asked for. Then nothing changed, and it can be run again.
    #[arg(
        long,
        conflicts_with_all = [
            "rewrite_current", "key_is_backed_up", "backups_are_upgraded",
            "files_stay_plain", "yes", "no_estimate",
        ]
    )]
    finish: bool,
    /// The files (`wasmkeep:actor/blobs`) of an app whose state is encrypted already, and that
    /// has some in the clear. In three steps, each a run of this command: with `--links-only`;
    /// an hour later without it, for good; and with `--finish` once the nodes have written back
    /// encrypted what was there before. Each waits for the nodes, and refuses while a file is in
    /// its way, which it names. `wasmkeep app files` says beforehand which files are, and how
    /// much is read and written once more.
    #[arg(
        long,
        hide = !OLD_FILES_SEALING_BUILT,
        conflicts_with_all = ["rewrite_current", "files_stay_plain", "no_estimate"]
    )]
    files: bool,
    /// The first step: links to files lead to a node from now on, never to the bucket itself,
    /// and nodes look at how each file begins. Nothing is encrypted by it, and `--give-up` takes
    /// it back.
    #[arg(
        long,
        requires = "files",
        hide = !OLD_FILES_SEALING_BUILT,
        conflicts_with_all = ["finish", "key_is_backed_up", "yes"]
    )]
    links_only: bool,
    /// Take the first step back. Once files are encrypted there is no way back.
    #[arg(
        long,
        requires = "files",
        hide = !OLD_FILES_SEALING_BUILT,
        conflicts_with_all = [
            "links_only", "finish", "key_is_backed_up", "backups_are_upgraded", "yes",
        ]
    )]
    give_up: bool,
    /// Say that this node has stopped for good: its process ended, or its machine is deleted. The
    /// last step of the files refuses while the bucket names a node that went away without a clean
    /// end, and names each. Once for every one. A name that the bucket does not show changes nothing.
    #[arg(
        long,
        value_name = "NODE",
        requires_all = ["files", "finish"],
        conflicts_with_all = ["links_only", "give_up"],
        hide = !OLD_FILES_SEALING_BUILT
    )]
    node_has_ended: Vec<String>,
    /// Write `state-keys/current` again, once lost or damaged. Refused while it
    /// is there and authentic, and when a higher data key than those that open
    /// was in use. Without `--oldest` it only shows what there is, and
    /// names the number that live nodes remember, if any does.
    #[arg(long)]
    rewrite_current: bool,
    /// The oldest data key number the app accepts. It has no default: the
    /// command cannot know what the lost object said.
    #[arg(long, value_name = "NUMBER", requires = "rewrite_current")]
    oldest: Option<u64>,
    /// Give up, for good, the objects of the history that are encrypted under a
    /// lower number than `--oldest`: they can never be read again.
    #[arg(long, requires = "oldest")]
    give_up_older_objects: bool,
    /// Say that the lost object said `sealed-only`: plain history is refused.
    /// Only if you are sure; without it, plain history is read again. Refused
    /// while the history holds a plain object.
    #[arg(long, requires = "oldest")]
    sealed_only: bool,
    /// Say that the lost object said that the app's files are encrypted, and the oldest data key
    /// number that one may be under: 0, or for an app that was created again with `deploy
    /// --recreate` the number that was drawn then. No rotation raises it, so too high a number gives
    /// up files that are the app's own. Required if one is there encrypted and no live node says it.
    #[arg(long, value_name = "NUMBER", requires = "oldest")]
    files_oldest: Option<u64>,
}

#[derive(Debug, Args)]
pub(crate) struct CopyArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    #[command(flatten)]
    of: Of,
    /// The copy of the secrets key file: not the file that the nodes have.
    #[arg(value_name = "COPY")]
    copy: PathBuf,
}

#[derive(Debug, Args)]
pub(crate) struct RotateArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    #[command(flatten)]
    of: Of,
    /// The secrets key file, which opens the current data key and wraps the
    /// new one. While the secrets key is being changed, give both files, until
    /// `secrets rotate-key --finish` has removed the old copies: with one of
    /// them only, it is refused.
    #[arg(long = "secrets-key", value_name = "FILE", required = true)]
    secrets_keys: Vec<PathBuf>,
    #[command(flatten)]
    again: Again,
    /// The last step, once the nodes have written everything again under the new data key:
    /// from then on the app takes nothing under an older one, for good. No data key is
    /// deleted. It waits and looks as `state seal --finish` does, and refuses while an
    /// object is under an older data key; one in the clear is not in its way.
    #[arg(long, conflicts_with_all = ["yes", "no_estimate"])]
    finish: bool,
}

#[derive(Debug, Args)]
pub(crate) struct WasRestoredArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    #[command(flatten)]
    of: Of,
    /// Go on; without it, name the actors and exit with 2.
    #[arg(long)]
    yes: bool,
}

#[derive(Debug, Args)]
pub(crate) struct GiveUpArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    #[command(flatten)]
    of: Of,
    /// Go on; without it, only look, and exit with 2.
    #[arg(long)]
    yes: bool,
}

pub(crate) fn load_keys(paths: &[PathBuf]) -> anyhow::Result<Vec<SecretsKey>> {
    let mut keys: Vec<SecretsKey> = Vec::new();
    for path in paths {
        let key = SecretsKey::load(path)?;
        // The same file twice is one key.
        if keys.iter().all(|held| !held.is_same(&key)) {
            keys.push(key);
        }
    }
    Ok(keys)
}

fn runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// `wasmkeep state`.
pub(crate) fn run(command: StateCommand) -> anyhow::Result<()> {
    match command {
        StateCommand::Status(args) => status(&args),
        StateCommand::Seal(args) => args.record.report(seal(&args)),
        StateCommand::RotateKey(args) => args.record.report(rotate(&args)),
        StateCommand::TryCopy(args) => args.record.report(try_copy(&args)),
        StateCommand::WasRestored(args) => args.record.report(was_restored(&args)),
        StateCommand::GiveUpSealing(args) => args.record.report(give_up_sealing(&args)),
    }
}

fn status(args: &StatusArgs) -> anyhow::Result<()> {
    let secrets = load_keys(&args.secrets_keys)?;
    let (store, prefix) = crate::open_bucket(&args.of.bucket)?;
    let (tenant, app) = &args.of.app;
    let keys = StateKeys::new(store, &prefix, tenant, app);
    let report = runtime()?.block_on(async {
        let history = match args.history {
            true => Some(keys.history(None).await?),
            false => None,
        };
        keys.report(&secrets, history, now_ms()).await
    })?;
    if args.json {
        println!("{:#}", report.to_json());
    } else {
        print!("{}", report.to_text());
    }
    anyhow::ensure!(
        report.problems.is_empty(),
        "{tenant}/{app}: {} thing(s) missing or damaged",
        report.problems.len()
    );
    Ok(())
}

/// The operator of `of`'s app. Refused before the bucket is opened by a build
/// that does not seal state.
fn operator(
    of: &Of,
    record: &RecordArgs,
) -> anyhow::Result<(Operator, impl Fn(Operation) -> std::sync::Arc<Change>)> {
    // Nothing is sent before the check: any store will do for it.
    let nowhere = std::sync::Arc::new(object_store::memory::InMemory::new());
    let (tenant, app) = &of.app;
    Operator::new(nowhere, "", tenant, app).check_built()?;
    let (store, prefix) = crate::open_bucket(&of.bucket)?;
    let operator = Operator::new(store.clone(), &prefix, tenant, app);
    Ok((operator, move |op| {
        record
            .recording()
            .change(&store, &prefix, Some((tenant, app)), op)
    }))
}

fn seal(args: &SealArgs) -> anyhow::Result<()> {
    let secrets = load_keys(&args.secrets_keys)?;
    let (operator, change) = operator(&args.of, &args.record)?;
    let (tenant, app) = &args.of.app;
    if args.rewrite_current {
        return rewrite(
            args,
            &operator,
            &secrets,
            &change(Operation::StateRewriteCurrent),
        );
    }
    if args.files {
        return seal_files(args, &operator, &secrets, &change);
    }
    if args.finish {
        let what = Finish::Conversion;
        return finish(
            &args.of,
            &operator,
            &secrets,
            &args.again,
            what,
            &change(Operation::StateSealFinish),
        );
    }
    let backed_up = args.key_is_backed_up.as_deref();
    let (copy, says) = key_is_backed_up(&secrets, &args.secrets_keys, backed_up)?;
    println!("{says}");
    let release = wasmkeep_cluster::upgrade::BACKS_UP_SEALED;
    backups_are_upgraded(&args.of.bucket, release, args.backups_are_upgraded)?;
    let rt = runtime()?;
    files_stay_plain(rt.block_on(operator.uses_files())?, args.files_stay_plain)?;
    before(&rt, &operator, &args.again, false)?;
    let done = rt.block_on(
        change(Operation::StateSeal)
            .run(async { Ok(operator.seal(&secrets, &copy, waiting(&args.again)).await?) }),
    )?;
    if done.already {
        println!("{tenant}/{app}: already sealed; nothing changed.");
    } else {
        println!(
            "{tenant}/{app}: sealed, for good. New state is encrypted under data key {}. What was \
             there before stays plain until it is converted: `wasmkeep state status --history` \
             counts it. Files (`wasmkeep:actor/blobs`) and static assets are not encrypted.",
            done.current.number
        );
    }
    follow(&done.waiting, done.current.number)
}

/// `state seal --files`: one of its three steps, or the first one back.
fn seal_files(
    args: &SealArgs,
    operator: &Operator,
    secrets: &[SecretsKey],
    change: &impl Fn(Operation) -> std::sync::Arc<Change>,
) -> anyhow::Result<()> {
    let (tenant, app) = &args.of.app;
    let app = format!("{tenant}/{app}");
    let rt = runtime()?;
    let wait = waiting(&args.again);
    if args.give_up {
        let change = change(Operation::StateSealFilesGiveUp);
        let given = async { Ok(operator.give_links_up(secrets).await?) };
        match rt.block_on(change.run(given))? {
            true => println!("{app}: links to files may lead to the bucket itself again."),
            false => println!("{app}: there is nothing to take back. Nothing written."),
        }
        return Ok(());
    }
    if args.finish {
        let change = change(Operation::StateSealFilesFinish);
        let done = async {
            Ok(operator
                .finish_files(secrets, &args.node_has_ended, wait)
                .await?)
        };
        let done = rt.block_on(change.run(done))?;
        print!("{}", files_finished(&args.of.app, &done));
        return Ok(());
    }
    if args.links_only {
        let release = wasmkeep_cluster::upgrade::OLD_FILES_SEALING_RELEASE;
        backups_are_upgraded(&args.of.bucket, release, args.backups_are_upgraded)?;
        let change = change(Operation::StateSealFilesLinks);
        let done = async { Ok(operator.links(secrets, wait).await?) };
        let done = rt.block_on(change.run(done))?;
        if done.current.files.is_some() {
            println!("{app}: its files are encrypted already; nothing changed.");
        } else {
            println!(
                "{app}: links to files lead to the nodes from now on. Nothing is encrypted yet, \
                 and `wasmkeep state seal --files --give-up` takes this back."
            );
        }
        return next_step(
            &done,
            "run `wasmkeep state seal --files --key-is-backed-up COPY`",
        );
    }
    let backed_up = args.key_is_backed_up.as_deref();
    let (copy, says) = key_is_backed_up(secrets, &args.secrets_keys, backed_up)?;
    println!("{says}");
    if !args.again.yes {
        println!(
            "{app}: files are encrypted from then on, for good. The nodes then read each file that \
             is there, and write it back encrypted: each gets another ETag and time. `wasmkeep app \
             files` says how many there are.\nNothing is written. Run it again with --yes to go on."
        );
        wasmkeep_cli::server_log::exit(2);
    }
    let change = change(Operation::StateSealFiles);
    let done = async { Ok(operator.seal_files(secrets, &copy, wait).await?) };
    let done = rt.block_on(change.run(done))?;
    println!(
        "{app}: {}each file that is written from now on is encrypted, for good. NOT DONE yet: those \
         that were there before are in the clear in the bucket until the nodes have written them \
         back, and are read so.",
        if done.already {
            "it was so before: "
        } else {
            ""
        }
    );
    next_step(
        &done,
        "the nodes write back encrypted what was there before. `wasmkeep app files` counts what is \
         left. Once nothing is, run `wasmkeep state seal --files --finish`",
    )
}

/// What an operator should know once no file is in the clear, several lines.
fn files_finished((tenant, app): &(String, String), done: &FilesStep) -> String {
    let ended =
        format!("{tenant}/{app}: every file is encrypted, and the app takes no other from now on.");
    if done.already {
        return format!("{ended} It was so before.\n");
    }
    let folder = format!("state/{tenant}/{app}/blobs/");
    let mut out = format!(
        "{ended}\nWhat was there in the clear before is still in every copy: in backups made before, \
         and, if the bucket keeps old versions, in those of each file. Parts of unfinished uploads \
         can be in the clear too. Let rules of the bucket remove old versions and unfinished \
         uploads under {folder}.\n"
    );
    if done.elsewhere > 0 {
        out.push_str(&format!(
            "{} objects there are none of the app's files now, as those from before it was restored \
             or created again. They were not looked at, and can be in the clear. The nodes remove \
             what the app does not use any more.\n",
            done.elsewhere
        ));
    }
    out
}

/// What to do about nodes that went away without a word before `--files --finish` comes.
fn silent_nodes(nodes: &[String]) -> Option<String> {
    (!nodes.is_empty()).then(|| {
        format!(
            "These nodes went away without a clean end: {}. Before `--files --finish`, end the \
             process of each, and delete a suspended machine instead of waking it: what it still \
             had to send could cost a file then.",
            nodes.join(", ")
        )
    })
}

/// What comes after a step. An error while nodes do not follow, though the step is made.
fn next_step(done: &FilesStep, next: &str) -> anyhow::Result<()> {
    if let Some(silent) = silent_nodes(&done.silent) {
        println!("{silent}");
    }
    anyhow::ensure!(
        done.waiting.is_empty(),
        "it is done, but it is not known yet that every node follows: {}. Until this command found \
         that once, nothing goes on. Run the same command again to wait for them: it changes \
         nothing more",
        done.waiting.join(", ")
    );
    if done
        .current
        .files
        .is_some_and(|files| files.used == FilesUse::SealedOnly)
    {
        println!("There is nothing left to do.");
        return Ok(());
    }
    let minutes = done.next_in.as_secs().div_ceil(60);
    match minutes {
        0 => println!("Every node follows. Next: {next}."),
        _ => println!("Every node follows. In {minutes} min: {next}."),
    }
    Ok(())
}

/// Says what the nodes will do once the command is done, and ends it there
/// without `--yes`.
fn before(
    rt: &tokio::runtime::Runtime,
    operator: &Operator,
    again: &Again,
    rotates: bool,
) -> anyhow::Result<()> {
    if again.no_estimate {
        println!("The nodes will write each actor once more, in the background.");
    } else {
        print!("{}", rt.block_on(operator.estimate())?.to_text(rotates));
    }
    if !again.yes {
        println!("Nothing is written. Run it again with --yes to go on.");
        wasmkeep_cli::server_log::exit(2);
    }
    Ok(())
}

fn waiting(again: &Again) -> Wait<'static> {
    Wait {
        most: std::time::Duration::from_secs(again.wait),
        say: &|line| println!("{line}"),
    }
}

/// The end of a command that changed what nodes encrypt under: an error while
/// `nodes` do not follow, though what was asked is done.
fn follow(nodes: &[String], number: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        nodes.is_empty(),
        "it is done, but these live nodes did not say in time that all they write is encrypted \
         under data key {number}: {}. They may still be sending what they had begun, or not have \
         read of it yet. Run the same command again to wait for them: it changes nothing more",
        nodes.join(", ")
    );
    println!("Every live node encrypts under data key {number}.");
    Ok(())
}

/// What `--files-stay-plain` says: refused without it for an app that can use
/// files, `uses` being what its deployed version says.
fn files_stay_plain(uses: Option<bool>, said: bool) -> anyhow::Result<()> {
    let why = match uses {
        Some(false) => return Ok(()),
        Some(true) => "the app's deployed version can use files (`wasmkeep:actor/blobs`)",
        None => "the app has no deployed version, so it cannot be seen whether it uses files",
    };
    anyhow::ensure!(
        said,
        "{why}. Files are not encrypted by this: whoever can read the bucket reads them, as today. \
         If that will do, pass --files-stay-plain. Nothing written"
    );
    Ok(())
}

/// The oldest number that `--rewrite-current` writes: the one given, and none
/// without `--oldest`, which only shows. `Err`: what live nodes remember, to
/// name it.
fn oldest_to_write(given: Option<u64>, seen: Option<u64>) -> Result<u64, Option<u64>> {
    given.ok_or(seen)
}

fn rewrite(
    args: &SealArgs,
    operator: &Operator,
    secrets: &[SecretsKey],
    change: &Change,
) -> anyhow::Result<()> {
    let (tenant, app) = &args.of.app;
    let rt = runtime()?;
    let plan = rt.block_on(operator.plan_rewrite(secrets, now_ms()))?;
    print!("{}", plan.to_text());
    let oldest = match oldest_to_write(args.oldest, plan.seen.map(|seen| seen.oldest)) {
        Ok(oldest) => oldest,
        Err(Some(seen)) => {
            println!(
                "{tenant}/{app}: live nodes remember that the oldest data key the app accepts \
                 is {seen}. Pass --oldest {seen} to write the line with it. Nothing written."
            );
            return Ok(());
        }
        Err(None) => anyhow::bail!("{}", plan.oldest_help()),
    };
    let lost = Lost {
        oldest,
        give_up_older: args.give_up_older_objects,
        sealed_only: args.sealed_only,
        files: args.files_oldest,
    };
    plan.check(lost)?;
    let line =
        rt.block_on(change.run(async { Ok(operator.rewrite(secrets, &plan, lost).await?) }))?;
    println!(
        "{tenant}/{app}: state-keys/current is written: data key {}, oldest accepted {}, {}.",
        line.number,
        line.oldest,
        match line.used {
            Use::SealedOnly => "sealed-only",
            Use::Sealed => "sealed: plain history is read too",
            Use::Unused => "unused: the app is not encrypted",
        }
    );
    Ok(())
}

fn rotate(args: &RotateArgs) -> anyhow::Result<()> {
    let secrets = load_keys(&args.secrets_keys)?;
    let (operator, change) = operator(&args.of, &args.record)?;
    let (tenant, app) = &args.of.app;
    if args.finish {
        let what = Finish::Rotation;
        return finish(
            &args.of,
            &operator,
            &secrets,
            &args.again,
            what,
            &change(Operation::StateRotateFinish),
        );
    }
    let rt = runtime()?;
    before(&rt, &operator, &args.again, true)?;
    let done = rt.block_on(change(Operation::StateRotateKey).run(async {
        Ok(operator
            .rotate(&secrets, None, waiting(&args.again))
            .await?)
    }))?;
    match done.from {
        Some(from) => println!(
            "{tenant}/{app}: new state is encrypted under data key {}. What is there stays under \
             data key {from} or before, which still open it and are kept.",
            done.to
        ),
        None => println!(
            "{tenant}/{app}: no data key was drawn: nodes did not follow the last change yet, to \
             data key {}. Run the command again for another one.",
            done.to
        ),
    }
    follow(&done.waiting, done.to)
}

fn try_copy(args: &CopyArgs) -> anyhow::Result<()> {
    let copy = SecretsKey::load(&args.copy)?;
    let (store, prefix) = crate::open_bucket(&args.of.bucket)?;
    let (tenant, app) = &args.of.app;
    let change = args.record.recording().change(
        &store,
        &prefix,
        Some((tenant, app)),
        Operation::StateTryCopy,
    );
    let keys = StateKeys::new(store, &prefix, tenant, app);
    let tried = runtime()?.block_on(change.run(async {
        keys.try_copy(&copy).await.map_err(|e| match e {
            StateKeyError::Missing(0) => {
                anyhow::anyhow!("{tenant}/{app} has no data key: it is not encrypted")
            }
            e => anyhow::anyhow!("THIS COPY WOULD NOT SAVE {tenant}/{app}: {e}"),
        })
    }))?;
    print!("{}", copy_opens(&args.of.app, &tried));
    Ok(())
}

fn was_restored(args: &WasRestoredArgs) -> anyhow::Result<()> {
    let (operator, change) = operator(&args.of, &args.record)?;
    let rt = runtime()?;
    let found = rt.block_on(operator.without_a_record())?;
    print!("{}", without_a_record(&args.of.app, &found));
    if found.actors == 0 {
        return Ok(());
    }
    if !args.yes {
        println!("Nothing is written. Run it again with --yes to go on.");
        wasmkeep_cli::server_log::exit(2);
    }
    rt.block_on(
        change(Operation::StateWasRestored(found.actors))
            .run(async { Ok(operator.was_restored().await?) }),
    )?;
    println!(
        "{} actor(s) are had back. The nodes take them now, as any that they seal again: \
         `wasmkeep cluster status` says how far they are. Then run the --finish again.",
        found.actors
    );
    Ok(())
}

fn give_up_sealing(args: &GiveUpArgs) -> anyhow::Result<()> {
    let (operator, change) = operator(&args.of, &args.record)?;
    let (tenant, app) = &args.of.app;
    let rt = runtime()?;
    let begun = match args.yes {
        true => rt.block_on(
            change(Operation::StateGiveUpSealing).run(async { Ok(operator.give_up().await?) }),
        )?,
        false => rt.block_on(operator.can_give_up())?,
    };
    if !begun {
        println!(
            "{tenant}/{app} is not encrypted, and nothing says that it was about to be. Nothing written."
        );
        return Ok(());
    }
    if !args.yes {
        println!(
            "{tenant}/{app}: nothing of it is encrypted, and its upgrade floor says that it was \
             about to be. Nothing is written. Run it again with --yes to take that off."
        );
        wasmkeep_cli::server_log::exit(2);
    }
    println!(
        "{tenant}/{app} is not encrypted, as before. A node that refused it serves it again within \
         some minutes. `wasmkeep state seal` begins anew whenever you want."
    );
    Ok(())
}

/// The actors that `state was-restored` is about.
fn without_a_record((tenant, app): &(String, String), found: &WithoutARecord) -> String {
    if found.actors == 0 {
        return format!(
            "{tenant}/{app}: every actor whose history opens has an ownership record, or is known \
             to be restored. There is nothing to say; nothing written.\n"
        );
    }
    let more = if found.actors > found.named.len() as u64 {
        ", ..."
    } else {
        ""
    };
    format!(
        "{tenant}/{app}: {} actor(s) have a history that opens and no ownership record: {}{more}\n\
         They were restored with the whole app by a `wasmkeep` before 0.20 and have not run \
         since, or were removed. If the app was restored, go on: each is had back as it is, and \
         none is run. If it never was, do not: these were removed, and would be back.\n",
        found.actors,
        found.named.join(", ")
    )
}

/// What a copy that is good opens, and what it does not.
fn copy_opens((tenant, app): &(String, String), tried: &Tried) -> String {
    let numbers = |all: &[u64]| {
        let all: Vec<String> = all.iter().map(u64::to_string).collect();
        all.join(", ")
    };
    let mut out = format!(
        "{tenant}/{app}: this copy holds secrets key {}, and opens data key {} with nothing else. \
         `wasmkeep state status` shows the date.\n",
        tried.id,
        numbers(&tried.opens)
    );
    if !tried.other.is_empty() {
        out.push_str(&format!(
            "Data key {} is wrapped under another secrets key: keep a copy of that one for as \
             long as you keep a backup from then.\n",
            numbers(&tried.other)
        ));
    }
    out
}

/// The `--finish` of either command.
fn finish(
    of: &Of,
    operator: &Operator,
    secrets: &[SecretsKey],
    again: &Again,
    what: Finish,
    change: &Change,
) -> anyhow::Result<()> {
    let done = runtime()?.block_on(
        change.run(async { Ok(operator.finish(what, secrets, waiting(again)).await?) }),
    )?;
    print!("{}", finished(&of.app, what, &done));
    Ok(())
}

/// What an operator should know once it is over, several lines.
fn finished((tenant, app): &(String, String), what: Finish, done: &Finished) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let already = if done.already {
        " It was so before"
    } else {
        ""
    };
    let _ = match what {
        Finish::Conversion => writeln!(
            out,
            "{tenant}/{app}: the conversion is over, for good. The app takes encrypted objects \
             only: one in the clear is refused.{already}"
        ),
        Finish::Rotation => writeln!(
            out,
            "{tenant}/{app}: the rotation is over, for good. The app takes nothing under a data \
             key below {}. Those before it are kept, since its backups need them.{already}",
            done.current.oldest
        ),
    };
    let history = &done.history;
    if !done.already {
        if what == Finish::Conversion {
            let _ = writeln!(
                out,
                "What was there in the clear before is still in every copy: in backups made \
                 before, and, if the bucket keeps old versions, in those of the app's state. Let a \
                 rule of the bucket remove old versions under state/{tenant}/{app}/, never under \
                 formats/."
            );
        }
        let _ = writeln!(out, "{} objects were looked at.", history.total());
    }
    if history.plain > 0 {
        let _ = writeln!(
            out,
            "{} of them are in the clear, and are still taken: until `wasmkeep state seal \
             --finish`, whoever may write to the bucket can put one there without any key.",
            history.plain
        );
    }
    if history.other > 0 {
        let _ = writeln!(
            out,
            "{} objects in the actors' folders are no history, and no reader opens them: {}.",
            history.other,
            history.other_named.join(", ")
        );
    }
    if !done.silent.is_empty() {
        let _ = writeln!(
            out,
            "These nodes had ended without a word, and count as gone by the time that passed: {}. \
             If the clock of such a machine had stood still (a virtual machine paused by its \
             host), it may have sent one more object since. Run `wasmkeep cluster verify --app \
             {tenant}/{app} --secrets-key FILE` again tomorrow: it names such an object, and says \
             what to do.",
            done.silent.join(", ")
        );
    }
    out
}

/// The copy of the secrets key that `--key-is-backed-up` names, and what to say of it:
/// refused without one, and unless that is another file than those given that holds one of
/// their keys. `paths` are the files of `keys`.
pub(crate) fn key_is_backed_up(
    keys: &[SecretsKey],
    paths: &[PathBuf],
    copy: Option<&Path>,
) -> anyhow::Result<(SecretsKey, String)> {
    let ids = keys.iter().map(SecretsKey::id).collect::<Vec<_>>();
    let ids = ids.join(", ");
    let Some(copy) = copy else {
        anyhow::bail!(
            "the app's data key is wrapped under secrets key {ids}. Whoever loses that key file \
             loses the state of EVERY app sealed with it, AND every backup of them, for good: \
             nothing else opens them, and nobody can help. Keep a copy away from the nodes and \
             from the bucket, bring it back from there to this machine, and pass it as \
             --key-is-backed-up COPY. Nothing written"
        );
    };
    let held = SecretsKey::load(copy).context("the backed up secrets key")?;
    for path in paths {
        anyhow::ensure!(
            !same_file(path, copy)?,
            "{} is the secrets key file itself, not a copy of it",
            copy.display()
        );
    }
    anyhow::ensure!(
        keys.iter().any(|key| key.is_same(&held)),
        "{} holds another key ({}), not secrets key {ids}: it opens nothing of this app. Nothing \
         written",
        copy.display(),
        held.id()
    );
    let mut said = format!(
        "{} holds secrets key {}, and is tried on the app's data key before anything is \
         encrypted. That proves that this copy is good now, and no more: not that it is on \
         another machine, nor that it will last.",
        copy.display(),
        held.id()
    );
    for other in keys.iter().filter(|key| !key.is_same(&held)) {
        said.push_str(&format!(
            " Secrets key {} was not checked: back it up too, or finish the change of key.",
            other.id()
        ));
    }
    Ok((held, said))
}

/// What `--backups-are-upgraded` says: refused without it, before anything is
/// written. A backup that stops is noticed late, so a page is not enough.
fn backups_are_upgraded(
    bucket: &str,
    release: wasmkeep_cluster::app_format::floor::Minor,
    said: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        said,
        "a `wasmkeep backup` older than {release}, or without the app's --secrets-key, refuses an \
         encrypted app, and then completes no backup of ANY app it covers, from the next run on. \
         This command cannot see which version \
         makes the backups of {bucket}. `wasmkeep backup list --from ARCHIVE` says which one wrote \
         each run: start there, but it knows nothing of a machine that writes to another archive, \
         or has not run since. So look on every machine that makes them (`wasmkeep --version`), \
         upgrade those below {release} and give each the key file, then pass \
         --backups-are-upgraded, which says that every machine that runs `wasmkeep backup` for \
         this bucket is at {release} or later and has the key. Nothing written"
    );
    Ok(())
}

/// Whether two paths lead to one file, through links of either kind.
fn same_file(one: &Path, other: &Path) -> std::io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let (one, other) = (std::fs::metadata(one)?, std::fs::metadata(other)?);
        Ok(one.dev() == other.dev() && one.ino() == other.ino())
    }
    #[cfg(not(unix))]
    {
        Ok(std::fs::canonicalize(one)? == std::fs::canonicalize(other)?)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use clap::Parser as _;

    use super::*;

    fn parse(args: &[&str]) -> Result<StateCommand, clap::Error> {
        let of = ["--bucket", "s3://nowhere/p", "--app", "acme/shop"];
        let line = [&["wasmkeep", "state"], &args[..1], &of, &args[1..]].concat();
        crate::Cli::try_parse_from(line).map(|cli| match cli.command {
            crate::Command::State(command) => command,
            other => panic!("{other:?}"),
        })
    }

    /// Without `--oldest`, `--rewrite-current` has no number to write, whatever
    /// live nodes remember: it names theirs, and writes nothing.
    #[test]
    fn a_rewrite_without_oldest_has_nothing_to_write() {
        assert_eq!(oldest_to_write(None, Some(2)), Err(Some(2)));
        assert_eq!(oldest_to_write(None, None), Err(None));
        assert_eq!(oldest_to_write(Some(3), Some(2)), Ok(3));
    }

    /// A key file that is not there is named before the bucket is asked for anything.
    #[test]
    fn sealing_and_rotating_begin_with_the_key() {
        for args in [
            &[
                "seal",
                "--secrets-key",
                "/nonexistent",
                "--key-is-backed-up",
                "/copy",
            ][..],
            &["seal", "--secrets-key", "/nonexistent", "--rewrite-current"],
            &["rotate-key", "--secrets-key", "/nonexistent"],
            &["seal", "--secrets-key", "/nonexistent", "--finish"],
            &["rotate-key", "--secrets-key", "/nonexistent", "--finish"],
        ] {
            let refused = format!("{:#}", run(parse(args).unwrap()).unwrap_err());
            assert!(refused.contains("/nonexistent"), "{args:?}: {refused}");
        }
    }

    /// Every one is in the help, and says of files that they stay as they are where it
    /// encrypts.
    #[test]
    fn the_help_shows_what_this_version_does() {
        use clap::CommandFactory as _;
        let cli = crate::Cli::command();
        let state = cli.find_subcommand("state").unwrap();
        let shown = state.get_subcommands().filter(|c| !c.is_hide_set());
        let shown: Vec<_> = shown.map(clap::Command::get_name).collect();
        let all = [
            "status",
            "seal",
            "try-copy",
            "rotate-key",
            "was-restored",
            "give-up-sealing",
        ];
        assert_eq!(shown, all);
        let seal = state.find_subcommand("seal").unwrap();
        let about = seal.get_about().unwrap().to_string();
        assert!(about.contains("static assets are not encrypted"), "{about}");
    }

    #[test]
    fn flags_that_mean_nothing_together_are_refused() {
        let key = ["seal", "--secrets-key", "k"];
        for (more, allowed) in [
            (&["--key-is-backed-up"][..], false),
            (&["--key-is-backed-up", "copy"], true),
            (&["--rewrite-current"], true),
            (&["--rewrite-current", "--oldest", "2"], true),
            (&["--rewrite-current", "--key-is-backed-up", "copy"], false),
            (
                &["--key-is-backed-up", "copy", "--backups-are-upgraded"],
                true,
            ),
            (&["--rewrite-current", "--backups-are-upgraded"], false),
            (&["--rewrite-current", "--files-stay-plain"], false),
            (&["--files-stay-plain", "--yes", "--wait", "5"], true),
            (&["--oldest", "2"], false),
            (&["--rewrite-current", "--give-up-older-objects"], false),
            (&["--rewrite-current", "--sealed-only"], false),
            (&["--finish", "--wait", "5"], true),
            (&["--finish", "--rewrite-current"], false),
            (&["--finish", "--files-stay-plain"], false),
            (&["--finish", "--yes"], false),
        ] {
            assert_eq!(
                parse(&[&key[..], more].concat()).is_ok(),
                allowed,
                "{more:?}"
            );
        }
        assert!(parse(&["seal"]).is_err(), "no secrets key");
        assert!(parse(&["status"]).is_ok(), "status needs none");
    }

    /// What is said at the end: what is over, what is still taken, and which nodes were
    /// counted as gone.
    #[test]
    fn the_end_says_what_is_left_and_who_was_silent() {
        use wasmkeep_server::state_keys::{Current, History};
        let done = |already| Finished {
            current: Current {
                number: 2,
                oldest: 2,
                used: Use::Sealed,
                files: None,
                turn: wasmkeep_server::state_keys::Turn::default(),
            },
            already,
            history: History {
                plain: 7,
                other: 1,
                other_named: vec!["a/b/notes".into()],
                ..History::default()
            },
            silent: vec!["n1".into(), "n2".into()],
        };
        let app = ("acme".to_owned(), "shop".to_owned());
        let said = finished(&app, Finish::Rotation, &done(false));
        for part in [
            "acme/shop: the rotation is over",
            "below 2",
            "7 of them are in the clear",
            "a/b/notes",
            "n1, n2",
            "cluster verify --app acme/shop",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        assert!(!said.contains("It was so before"));
        assert!(!said.contains("old versions"), "it was encrypted before");
        let said = finished(&app, Finish::Conversion, &done(false));
        for part in [
            "old versions under state/acme/shop/",
            "never under formats/",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        let nothing = Finished {
            history: History::default(),
            silent: Vec::new(),
            ..done(true)
        };
        let said = finished(&app, Finish::Conversion, &nothing);
        assert_eq!(said.lines().count(), 1, "{said}");
        assert!(said.contains("takes encrypted objects only") && said.contains("before"));
    }

    /// `--node-has-ended` belongs to the last step of the files, and can come more than once.
    #[test]
    fn only_the_end_of_the_files_takes_nodes_that_have_ended() {
        let of = ["seal", "--secrets-key", "k"];
        let takes = |more: &[&str]| parse(&[&of[..], more].concat()).is_ok();
        let nodes = ["--node-has-ended", "n1", "--node-has-ended", "n2"];
        assert!(takes(&[&["--files", "--finish"][..], &nodes].concat()));
        for step in [
            &["--files"][..],
            &["--finish"],
            &["--files", "--give-up"],
            &["--files", "--links-only"],
        ] {
            assert!(!takes(&[step, &nodes].concat()), "{step:?}");
        }
        let said = silent_nodes(&["n1".to_owned(), "n2".to_owned()]).unwrap();
        assert!(said.contains("n1, n2") && said.contains("suspended machine"));
        assert_eq!(silent_nodes(&[]), None);
    }

    /// A bucket keeps more than the files as they are now, and the end of their conversion does
    /// not reach it.
    #[test]
    fn the_end_of_the_files_says_where_they_are_still_in_the_clear() {
        let done = |already, elsewhere| FilesStep {
            current: wasmkeep_server::state_keys::Current {
                number: 0,
                oldest: 0,
                used: Use::Sealed,
                files: None,
                turn: wasmkeep_server::state_keys::Turn::default(),
            },
            already,
            waiting: Vec::new(),
            next_in: std::time::Duration::ZERO,
            elsewhere,
            silent: Vec::new(),
        };
        let app = ("acme".to_owned(), "shop".to_owned());
        let said = files_finished(&app, &done(false, 3));
        for part in [
            "backups",
            "old versions",
            "unfinished uploads",
            "state/acme/shop/blobs/",
            "3 objects",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        assert!(!files_finished(&app, &done(false, 0)).contains("objects"));
        let said = files_finished(&app, &done(true, 0));
        assert_eq!(said.lines().count(), 1, "{said}");
        assert!(said.contains("It was so before"));
    }

    #[test]
    fn a_copy_that_opens_says_what_it_does_not() {
        let app = ("acme".to_owned(), "shop".to_owned());
        let mut tried = Tried {
            id: "00112233445566aa".into(),
            opens: vec![1, 2],
            other: Vec::new(),
        };
        let said = copy_opens(&app, &tried);
        assert!(said.contains("opens data key 1, 2") && said.lines().count() == 1);
        tried.other.push(0);
        assert!(copy_opens(&app, &tried).contains("Data key 0 is wrapped under another"));
    }

    /// The operator says that files stay as they are, unless it is seen that the app
    /// has none.
    #[test]
    fn an_app_that_can_use_files_asks_for_a_word() {
        for (uses, said, good) in [
            (Some(false), false, true),
            (Some(true), false, false),
            (None, false, false),
            (Some(true), true, true),
            (None, true, true),
        ] {
            let answer = files_stay_plain(uses, said);
            assert_eq!(answer.is_ok(), good, "{uses:?} {said}");
            if let Err(e) = answer {
                let e = e.to_string();
                assert!(e.contains("--files-stay-plain") && e.contains("Nothing written"));
            }
        }
        assert!(follow(&[], 1).is_ok());
        let slow = follow(&["n1".into()], 1).unwrap_err().to_string();
        assert!(slow.contains("n1") && slow.contains("data key 1"), "{slow}");
    }

    /// The operator says that no older version makes the backups, having read
    /// what one would do.
    #[test]
    fn the_version_that_makes_the_backups_is_asked_for() {
        let release = wasmkeep_cluster::upgrade::BACKS_UP_SEALED;
        let refused = backups_are_upgraded("s3://b/p", release, false).unwrap_err();
        let refused = refused.to_string();
        for part in [
            "--backups-are-upgraded",
            "ANY app",
            "s3://b/p",
            "wasmkeep backup list --from",
            &format!("at {release} or later and has the key"),
            "--secrets-key",
            "Nothing written",
        ] {
            assert!(refused.contains(part), "{part}: {refused}");
        }
        backups_are_upgraded("s3://b/p", release, true).unwrap();
    }

    /// The operator says that the key is backed up, having read what losing it
    /// costs. A copy given is checked, and no more is claimed than that.
    #[test]
    fn a_backed_up_key_is_said_and_a_copy_is_checked() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        let [one, two] = [(); 2].map(|()| SecretsKey::generate().unwrap());
        one.write_new(&at("one")).unwrap();
        one.write_new(&at("copy")).unwrap();
        two.write_new(&at("two")).unwrap();
        let (keys, paths) = (std::slice::from_ref(&one), [at("one")]);
        let say = |name: Option<&str>| {
            let said = key_is_backed_up(keys, &paths, name.map(at).as_deref());
            said.map(|(copy, said)| {
                assert!(copy.is_same(&one));
                said
            })
        };

        let refused = say(None).unwrap_err().to_string();
        for part in ["EVERY app", "every backup", "for good", one.id()] {
            assert!(refused.contains(part), "{part}: {refused}");
        }
        let good = say(Some("copy")).unwrap();
        assert!(
            good.contains(one.id()) && good.contains("and no more"),
            "{good}"
        );
        let other = say(Some("two")).unwrap_err().to_string();
        assert!(
            other.contains("another key") && other.contains(two.id()),
            "{other}"
        );
        assert!(say(Some("absent")).is_err());

        // The file itself is no copy, whatever its name.
        std::fs::hard_link(at("one"), at("hard")).unwrap();
        let mut same = vec!["one", "hard"];
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(at("one"), at("soft")).unwrap();
            same.push("soft");
        }
        for name in same {
            let refused = say(Some(name)).unwrap_err().to_string();
            assert!(refused.contains("not a copy"), "{name}: {refused}");
        }

        // During a change of key, the one that was not looked at is named.
        let both = [one.clone(), two.clone()];
        let paths = [at("one"), at("two")];
        let (_, half) = key_is_backed_up(&both, &paths, Some(&at("copy"))).unwrap();
        assert!(
            half.contains(&format!("{} was not checked", two.id())),
            "{half}"
        );
        for path in ["one", "two"] {
            let text = std::fs::read_to_string(at(path)).unwrap();
            for said in [&refused, &good, &other, &half] {
                assert!(!said.contains(&text[..8]), "a key was printed");
            }
        }
    }
}

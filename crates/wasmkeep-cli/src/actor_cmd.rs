//! `wasmkeep actor`: move and delete (the other subcommands live in their own modules).

use super::*;
use wasmkeep_cli::changes::Actor;

#[derive(Debug, Subcommand)]
pub(super) enum ActorCommand {
    /// Find copies of an actor without writing or contacting a node.
    Copies(wasmkeep_cli::actor_copies::Args),
    /// List retained history without taking ownership.
    History(actor_read::HistoryArgs),
    /// Export a verified, portable SQLite database from bucket history. No node or hold.
    Export(actor_read::ExportArgs),
    /// Run one read-only SQL statement on a temporary, verified actor export.
    Sql(actor_read::SqlArgs),
    /// Move an actor to NODE (ADR 0017): its owner hands it over, or NODE
    /// takes it if nobody holds it, within a few seconds. NODE must serve
    /// the same app and not be draining. The actor is not pinned there: once
    /// idle, its next event may claim it elsewhere. The request expires
    /// after 5 minutes.
    Move(MoveArgs),
    /// Delete an actor (ADR 0028): its owner, or any node serving its
    /// class if nobody holds it, closes its WebSockets with 1000, removes
    /// its data and alarm, and records the delete in the bucket. The next
    /// event to the address starts a new, empty actor. Waits until the
    /// delete is recorded (60 s by default); the request stays for an
    /// hour otherwise. Refused for the keeper of a sharded map, and for a
    /// directory, while an actor they name is still there. Cannot be undone.
    Delete(DeleteArgs),
    /// Restore historical state as a new write by the current owner.
    Restore(actor_restore::RestoreArgs),
    /// Give up the writes a lost witness may still hold (ADR 0046): for an
    /// actor whose takeover waits because the node that may hold its last
    /// acknowledged writes is gone, write its ownership record one
    /// generation up, naming nobody, with no witness, no tail and no
    /// recorded head (one that the bucket has stays, in an app that goes by
    /// its ownership records). Its next event serves what the bucket holds. With
    /// `--node`, every actor of the app whose record names that node's
    /// store. Cannot be undone: writes acknowledged on that node and not in
    /// the bucket are lost.
    AcceptLoss(AcceptLossArgs),
    /// Show which node owns each actor, whether that node is live and since
    /// when (read from the actor's ownership record and the heartbeats; an
    /// actor with no owner is "not placed"). Read-only: it claims nothing
    /// and wakes no actor.
    Where(actor_where::WhereArgs),
    /// List the actors of one class whose history the bucket holds, from
    /// the bucket's listing alone; with `--map`, the shards of a sharded
    /// map and the highest shard number, which `Admin::check` takes after
    /// a restore (ADR 0049). Read-only: it claims nothing and wakes no
    /// actor.
    List(actor_list::ListArgs),
}

#[derive(Debug, Args)]
pub(super) struct DeleteArgs {
    #[command(flatten)]
    pub(super) record: crate::RecordArgs,
    /// Resume this operation ID without submitting another request.
    #[arg(long)]
    resume: Option<String>,
    /// The actor: CLASS/NAME with `--app`, or `default/CLASS/NAME` for
    /// the implicit app `default/default` (the name may contain `/`).
    actor: String,

    /// The actor's app, TENANT/APP; `default/default` (classes given on
    /// the command line) when the actor is written `default/CLASS/NAME`.
    #[arg(long, value_parser = parse_app)]
    app: Option<(String, String)>,

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,

    /// How long to wait for the delete to be recorded, in seconds (at most
    /// 3000: the request expires after an hour).
    #[arg(
        long,
        default_value_t = 60,
        conflicts_with = "no_wait",
        value_parser = clap::value_parser!(u64).range(0..=3000)
    )]
    wait: u64,

    /// Write the request and return at once.
    #[arg(long)]
    no_wait: bool,

    /// Delete the keeper of a sharded map, or a directory, though actors that it
    /// names are still there: nobody finds them any more, and their rows stay in
    /// the bucket. Also an actor of which it could not be read whether it is one.
    #[arg(long)]
    accept_orphans: bool,

    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
}

#[derive(Debug, Args)]
pub(super) struct AcceptLossArgs {
    #[command(flatten)]
    pub(super) record: crate::RecordArgs,
    /// The actor: CLASS/NAME with `--app`, or `default/CLASS/NAME` for
    /// the implicit app `default/default`. With `--node` too, only if it
    /// is this node that the actor waits for.
    #[arg(required_unless_present = "node")]
    actor: Option<String>,

    /// Without an actor, every actor of the app whose record names this node
    /// as its witness or tail: after the node and the owners it witnessed
    /// were lost together. Each is shown first with since when nobody has it.
    #[arg(long)]
    node: Option<String>,

    /// The actor's app, TENANT/APP; `default/default` when the actor is
    /// written `default/CLASS/NAME`, or with `--node` and no `--app`.
    #[arg(long, value_parser = parse_app)]
    app: Option<(String, String)>,

    /// Give the writes up without the question that the command asks. Needed
    /// without a terminal, where nobody can answer it. What would be given up
    /// is shown either way.
    #[arg(long, short)]
    yes: bool,

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,
}

#[derive(Debug, Args)]
pub(super) struct MoveArgs {
    #[command(flatten)]
    pub(super) record: crate::RecordArgs,
    /// The actor: CLASS/NAME with `--app`, or `default/CLASS/NAME` for
    /// the implicit app `default/default` (the name may contain `/`).
    actor: String,

    /// The actor's app, TENANT/APP; `default/default` (classes given on
    /// the command line) when the actor is written `default/CLASS/NAME`.
    #[arg(long, value_parser = parse_app)]
    app: Option<(String, String)>,

    /// The node to move it to.
    #[arg(long)]
    to: String,

    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,

    /// Write the request even though no live node has the id (one about to
    /// start, say).
    #[arg(long)]
    force: bool,
}

/// Writes the actor's move request (ADR 0017), under its app's root.
/// A request written whose outcome the nodes decide exits with
/// [`MOVE_UNDECIDED_EXIT`].
pub(super) fn actor_move(args: &MoveArgs) -> anyhow::Result<()> {
    let settle = Settle {
        poll: std::time::Duration::from_millis(500),
        limit: std::time::Duration::from_secs(15),
    };
    match actor_move_on(args, || open_bucket_unchecked(&args.bucket), settle) {
        Err(e) if e.downcast_ref::<MoveUndecided>().is_some() => {
            eprintln!("Error: {e}");
            args.record.report(Ok(()))?;
            wasmkeep_cli::server_log::exit(MOVE_UNDECIDED_EXIT);
        }
        done => done,
    }
}

/// `actor move`'s exit code for a request written whose outcome the nodes
/// decide (ADR 0017, amendment of 2026-11-28): another writer's request
/// stood beside it, or the listing after the write failed. Asking again is
/// safe ([`ASK_AGAIN`]).
pub(super) const MOVE_UNDECIDED_EXIT: i32 = 3;

/// What to say after a request whose outcome the nodes decide (ADR 0017,
/// amendment of 2026-12-10).
const ASK_AGAIN: &str = "Check where the actor is held in a few seconds: the nodes may keep \
     another writer's request, or, rarely, none. Asking again is safe: each request has a key of \
     its own, so no node deletes a new one by a listing taken before it";

/// A move request written, whose outcome the nodes decide
/// ([`MOVE_UNDECIDED_EXIT`]).
#[derive(Debug)]
pub(super) struct MoveUndecided(String);

impl std::fmt::Display for MoveUndecided {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MoveUndecided {}

/// How `actor move` waits for the nodes to keep one of two requests: a
/// listing every `poll`, for at most `limit` (a few heartbeat periods).
#[derive(Debug, Clone, Copy)]
pub(super) struct Settle {
    pub(super) poll: std::time::Duration,
    pub(super) limit: std::time::Duration,
}

/// Lists the actor's requests until one is left, or `settle.limit`; what
/// stands, in words. `listed` is what the listing after the write gave.
pub(super) async fn settle_move(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    key: &str,
    to: &str,
    mut listed: Vec<wasmkeep_cluster::control::MoveIntent>,
    settle: Settle,
) -> String {
    use wasmkeep_cluster::control;
    let deadline = tokio::time::Instant::now() + settle.limit;
    while listed.len() > 1 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(settle.poll).await;
        if let Ok(now) = control::actor_moves(keys, key).await {
            listed = now;
        }
    }
    match listed.as_slice() {
        [] => "no request is left; it may have been carried out or replaced by another writer"
            .to_owned(),
        [one] if one.key() == key => format!("they kept this one, to {to}"),
        [one] => format!("they kept the one to {}, and dropped this one", one.target),
        _ => {
            let (kept, _) = control::newest_moves(listed);
            let kept = kept.first().map_or("", |m| m.target.as_str());
            format!(
                "they have not yet, and by their rule keep the one to {kept} (the newest, or \
                 on a tie the target that sorts first)"
            )
        }
    }
}

/// [`actor_move`] on the bucket `open` gives (opened once the request is
/// valid): the start check `serve` runs
/// first (ADR 0022), so that a request for a tenant left in the layout
/// before 0.4.0 is refused (migrate with 0.8.x first) rather than written
/// where no node reads it. That check refuses a migration in progress as
/// well, so `open` need not.
pub(super) fn actor_move_on(
    args: &MoveArgs,
    open: impl FnOnce() -> anyhow::Result<(std::sync::Arc<dyn object_store::ObjectStore>, String)>,
    settle: Settle,
) -> anyhow::Result<()> {
    use wasmkeep_cluster::control::{self, Keys as _};
    let ((tenant, app), class, name) = move_target(&args.actor, args.app.as_ref())?;
    if let Some(warning) = move_target_warning(&args.actor, args.app.as_ref()) {
        eprintln!("warning: {warning}");
    }
    let (tenant, class, name) = (&tenant, &class, &name);
    let root = wasmkeep_cluster::state_root::StateRoot::new("", tenant.as_str(), app.as_str());
    let id = control::new_request_id();
    let key = control::checked_move_key_with_id(&root, class, name, &args.to, &id)?;
    let (store, prefix) = open()?;
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        std::sync::Arc::clone(&store),
        prefix.clone(),
    );
    // One runtime for every request: see `refuse_deleted_async`.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let to = &args.to;
    rt.block_on(async {
        crate::answers_async(&args.bucket, &store, &prefix).await?;
        refuse_deleted_async(&store, &prefix, tenant, &app).await?;
        let readers =
            wasmkeep_server::apps::Readers::read(store.clone(), &prefix, tenant, &app).await?;
        wasmkeep_cluster::upgrade::this_minor()
            .and_then(|this| readers.writer(this))
            .map_err(|why| anyhow::anyhow!("{tenant}/{app}: {why}; nothing written"))?;
        match live_node(&keys, to).await? {
            None if !args.force => anyhow::bail!(
                "no live node has the id {to} (see `wasmkeep cluster status`). Pass --force to \
                 write the request anyway (it expires in 5 minutes)"
            ),
            None => {}
            Some(node) => {
                for warning in move_warnings(&node, &format!("{tenant}/{app}")) {
                    eprintln!("warning: {warning}");
                }
            }
        }
        // Replaces the actor's requests to other targets: the nodes order
        // requests by the bucket's whole seconds (ADR 0017, amendment of
        // 2026-11-28).
        let change = args.record.recording().change(
            &store,
            &prefix,
            Some((tenant, &app)),
            Operation::ActorMove(Actor(class.clone(), name.clone()), to.clone()),
        );
        change
            .run(async {
                let written = control::write_move(&keys, &key).await;
                // Deleted meanwhile (ADR 0028): the request is taken back.
                if let Err(e) = refuse_deleted_async(&store, &prefix, tenant, &app).await {
                    let _ = keys.delete(&key).await;
                    return Err(e);
                }
                announce_intent_async(&keys).await;
                let actor = format!("{tenant}/{class}/{name}");
                if written.is_ok() {
                    change.requested();
                }
                match written {
                    Err(e) => Err(anyhow::anyhow!(
                        "the move request was not written: {e}. An earlier request for {actor} to \
                         another target may have been removed already"
                    )),
                    Ok(control::MoveWrite::Alone) => anyhow::Ok(()),
                    Ok(control::MoveWrite::Unverified(e)) => Err(MoveUndecided(format!(
                        "the move request for {actor} to {to} was written, but the listing after it \
                         failed ({e}): whether another request stands beside it is not known. \
                         {ASK_AGAIN}"
                    ))
                    .into()),
                    Ok(control::MoveWrite::Concurrent(listed)) => {
                        if !listed.iter().any(|m| m.key() == key) {
                            let outcome = settle_move(&keys, &key, to, listed, settle).await;
                            return Err(MoveUndecided(format!(
                                "the move request for {actor} to {to} was written but is no longer listed: \
                                 {outcome}. {ASK_AGAIN}"
                            ))
                            .into());
                        }
                        let others: Vec<&str> = listed
                            .iter()
                            .filter(|m| m.key() != key)
                            .map(|m| m.target.as_str())
                            .collect();
                        let others = others.join(", ");
                        let outcome = settle_move(&keys, &key, to, listed, settle).await;
                        Err(MoveUndecided(format!(
                            "another move request for {actor} was written at the same time (to \
                             {others}), and the nodes decide which counts: {outcome}. {ASK_AGAIN}"
                        ))
                        .into())
                    }
                }
            })
            .await
    })?;
    println!(
        "Asked the owner of {tenant}/{class}/{name} to move it to {} (expires in 5 minutes).",
        args.to
    );
    Ok(())
}

/// Writes the actor's delete request (ADR 0028), under its app's root, and
/// waits for a node to carry it out.
pub(super) fn actor_delete(args: &DeleteArgs) -> anyhow::Result<()> {
    actor_delete_on(
        args,
        || open_bucket_unchecked(&args.bucket),
        std::time::Duration::from_millis(500),
    )?;
    let ((tenant, app), class, name) = move_target(&args.actor, args.app.as_ref())?;
    println!(
        "To see what is left of it: wasmkeep actor copies {} --app {tenant}/{app} --bucket {}",
        wasmkeep_cli::shell_word(&format!("{class}/{name}")),
        wasmkeep_cli::shell_word(&args.bucket)
    );
    Ok(())
}

/// [`actor_delete`] on the bucket `open` gives, looking every `poll`.
/// Refuses an actor with no history in the bucket (nothing is written),
/// and a tenant left in the layout before 0.4.0 (that check refuses a
/// migration in progress as well, so `open` need not). Done once the request's
/// key is gone: a node deletes it only after the delete is recorded.
pub(super) fn actor_delete_on(
    args: &DeleteArgs,
    open: impl FnOnce() -> anyhow::Result<(std::sync::Arc<dyn object_store::ObjectStore>, String)>,
    poll: std::time::Duration,
) -> anyhow::Result<()> {
    use wasmkeep_cluster::control::{self, Keys as _};
    let ((tenant, app), class, name) = move_target(&args.actor, args.app.as_ref())?;
    if let Some(warning) = move_target_warning(&args.actor, args.app.as_ref()) {
        eprintln!("warning: {warning}");
    }
    let root = wasmkeep_cluster::state_root::StateRoot::new("", tenant.as_str(), app.as_str());
    let id = args
        .resume
        .clone()
        .unwrap_or_else(control::new_ordered_request_id);
    let key = control::checked_delete_key(&root, &class, &name, &id)?;
    let (store, prefix) = open()?;
    // One runtime for every request: see `refuse_deleted_async`.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(crate::answers_async(&args.bucket, &store, &prefix))?;
    if args.resume.is_none() {
        rt.block_on(refuse_deleted_async(&store, &prefix, &tenant, &app))?;
    }
    let (app_store, app_prefix) = (std::sync::Arc::clone(&store), prefix.clone());
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, prefix);
    let actor = format!("{class}/{name} of {tenant}/{app}");
    let history = wasmkeep_server::history_folder(&root, &class, &name);
    // Listed by its folder: a listing of a key itself shows only what is
    // under it.
    let folder = format!("{}/", key.rsplit_once('/').map_or("", |(f, _)| f));
    let listed = |keys: &wasmkeep_cluster::object_store::ObjectStoreBucket| {
        rt.block_on(keys.list_keys(&folder))
    };
    if args.resume.is_none() {
        anyhow::ensure!(
            !rt.block_on(keys.list_keys(&history))?.is_empty(),
            "no such actor: {actor} has nothing in the bucket (nothing was written)"
        );
        if !args.accept_orphans {
            let root = wasmkeep_cluster::state_root::StateRoot::new(&app_prefix, &tenant, &app);
            let address = wasmkeep_runtime::ActorAddress::new(&tenant, &class, &name)?;
            let check = crate::delete_guard::check(&app_store, &root, &args.secrets, &address);
            rt.block_on(check)?;
        }
    }
    let dropped = || {
        anyhow::anyhow!(
            "the request to delete {actor} was dropped without an outcome (expired by a \
             node's clock, or not an actor address): nothing is known to be deleted"
        )
    };
    // One that nobody knows is refused, and leaves no record.
    if args.resume.is_some()
        && !listed(&keys)?
            .iter()
            .any(|(k, _)| *k == key || control::DeleteOutcome::of(k, &key).is_some())
    {
        return Err(dropped());
    }
    let actor_name = Actor(class.clone(), name.clone());
    let op = if args.resume.is_some() {
        Operation::ActorDeleteResume(actor_name)
    } else {
        Operation::ActorDelete(actor_name)
    };
    let change = args
        .record
        .recording()
        .change(&app_store, &app_prefix, Some((&tenant, &app)), op);
    change.run_blocking(&rt, || {
        if args.resume.is_none() {
            // Before the request is filed: it may stand though the write of it fails.
            println!("Operation ID: {id}");
            rt.block_on(crate::file_request(&keys, &key, &[]))
                .with_context(|| {
                    format!(
                        "writing the delete request got no answer. It may have been filed, and \
                         {actor} be deleted: run this command again with --resume {id} to see"
                    )
                })?;

            // Deleted meanwhile (ADR 0028): the request is taken back.
            if let Err(e) = rt.block_on(refuse_deleted_async(&app_store, &app_prefix, &tenant, &app)) {
                let _ = rt.block_on(keys.delete(&key));
                return Err(e);
            }
            // Nodes list the requests when `control/changed` changes (ADR 0014,
            // amendment of 2026-11-14).
            rt.block_on(announce_intent_async(&keys));
        } else {
            println!("Operation ID: {id}");
        }
        let written = listed(&keys)?
            .into_iter()
            .find(|(k, _)| *k == key)
            .map(|(_, at)| at);
        let until = written.map_or_else(
            || "an hour from now".to_owned(),
            |at| {
                format!(
                    "{} ms since the epoch, the bucket's clock",
                    at + control::DELETE_TTL_MS
                )
            },
        );
        if args.no_wait && args.resume.is_none() {
            change.requested();
            println!("Asked the cluster to delete {actor} (the request expires at {until}).");
            return Ok(());
        }
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_secs(if args.no_wait { 0 } else { args.wait });
        loop {
            // The node that carried the request out writes its outcome beside
            // it before deleting it: the key going away alone (it expires)
            // says nothing.
            let now = listed(&keys)?;
            // Of two outcomes, of two nodes that acted on it, the one that
            // deleted: "nothing was deleted" is not true then.
            let outcomes = || {
                now.iter()
                    .filter_map(|(k, _)| control::DeleteOutcome::of(k, &key))
            };
            let done = outcomes().find(|o| *o == control::DeleteOutcome::Done);
            let outcome = done.or_else(|| outcomes().next());
            if let Some(outcome) = outcome {
                match outcome {
                    control::DeleteOutcome::Done => {
                        println!("Deleted {actor}: the delete is recorded in the bucket.");
                        return Ok(());
                    }
                    control::DeleteOutcome::Superseded => anyhow::bail!(
                        "delete {id} superseded: target incarnation changed; nothing deleted"
                    ),
                    control::DeleteOutcome::Expired => anyhow::bail!(
                        "delete {id} expired: a node came to it more than an hour after it was made, \
                         by this machine's clock or the bucket's, and did not carry it out. Nothing \
                         says whether another node had: look at the actor, and delete it again if it \
                         is still there. If you had only just asked, this machine's clock is behind"
                    ),
                    control::DeleteOutcome::Absent => anyhow::bail!(
                        "no such actor: the node found nothing for {actor}; nothing was deleted"
                    ),
                }
            }
            if !now.iter().any(|(k, _)| *k == key) {
                return Err(dropped());
            }
            if std::time::Instant::now() >= deadline {
                change.requested();
                anyhow::bail!(
                    "requested; {actor} is not deleted yet after {} s. The cluster keeps trying \
                     until {until}; resume with --resume {id} (a \
                     node of the app must serve class {class} and be able to hold the actor)",
                    args.wait
                );
            }
            std::thread::sleep(poll);
        }
    })
}

/// A warning for `actor move --app TENANT/APP TENANT/CLASS/NAME`, the
/// syntax before `--app` with the tenant kept in front: it names class
/// `TENANT`, which is allowed (a class may share its tenant's name) but
/// most likely a mistake.
pub(super) fn move_target_warning(actor: &str, app: Option<&(String, String)>) -> Option<String> {
    let (tenant, _) = app?;
    let rest = actor.strip_prefix(tenant.as_str())?.strip_prefix('/')?;
    rest.contains('/').then(|| {
        format!(
            "{actor} names class {tenant} of the app: with --app, the actor is CLASS/NAME. \
             Did you mean {rest}?"
        )
    })
}

/// Why a live move target may not take the actor of `app` (`tenant/app`):
/// the request is written anyway (the owner keeps the actor, or another
/// node takes it).
pub(super) fn move_warnings(
    node: &wasmkeep_cluster::membership::NodeInfo,
    app: &str,
) -> Vec<String> {
    use wasmkeep_cluster::membership::DrainState;
    let mut warnings = Vec::new();
    // A node serves one app (`tenant/app`; `default/default` for classes
    // given on the command line); `tenant/` from the version before, empty
    // from nodes that predate both.
    if !node.app.is_empty() && node.app != app {
        warnings.push(format!(
            "{} serves {}, not {app}: it refuses to take the actor",
            node.id, node.app
        ));
    }
    if node.drain.is_some_and(|d| d != DrainState::Serving) {
        warnings.push(format!(
            "{} is draining: it takes no actors until undrained",
            node.id
        ));
    }
    warnings
}

/// `wasmkeep actor accept-loss` (ADR 0046, the second amendment's
/// "Accepting a loss").
pub(super) fn actor_accept_loss(args: &AcceptLossArgs) -> anyhow::Result<()> {
    let (store, prefix) = open_bucket(&args.bucket)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // Each change is printed as it is made: an error at a later actor must
    // not hide what was already given up, which cannot be undone. A line
    // that cannot be written stops the command before the next actor.
    // Without a terminal nobody can answer: then only --yes gives anything up.
    let person = std::io::IsTerminal::is_terminal(&std::io::stdin())
        && std::io::IsTerminal::is_terminal(&std::io::stderr());
    let mut ask = || {
        use std::io::Write as _;
        if !person {
            return Err(std::io::Error::other(
                "there is no terminal to ask in: nothing given up. To give these writes up, run \
                 it again with --yes",
            ));
        }
        eprint!("Give them up? This cannot be undone. Type yes: ");
        std::io::stderr().flush()?;
        let mut answer = String::new();
        std::io::stdin().read_line(&mut answer)?;
        Ok(answer.trim() == "yes")
    };
    let mut operator = Operator {
        out: &mut |line| {
            use std::io::Write as _;
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout, "{line}")?;
            stdout.flush()
        },
        // Beside what a script reads, as every warning is.
        say: &mut |line| eprintln!("{line}"),
        ask: if args.yes { None } else { Some(&mut ask) },
    };
    let history = wasmkeep_cli::open_bucket_once(&args.bucket)?;
    rt.block_on(accept_loss_recorded(
        args,
        store,
        &prefix,
        &mut operator,
        &history,
    ))
}

/// Who runs `actor accept-loss`.
pub(super) struct Operator<'a> {
    /// What was done, a line for each actor.
    pub(super) out: &'a mut dyn FnMut(&str) -> std::io::Result<()>,
    /// What to know before and after.
    pub(super) say: &'a mut dyn FnMut(&str),
    /// Whether to go on; `None`: nobody is asked.
    pub(super) ask: Option<&'a mut dyn FnMut() -> std::io::Result<bool>>,
}

/// Records shown before they are given up; the rest are counted.
const LOSSES_SHOWN: usize = 20;

/// [`actor_accept_loss`] on `store`: what it did, one line per actor,
/// given to `operator.out` as each actor is done. An error from it stops it
/// before the next actor, and the error carries the line it could not
/// write: a loss already accepted cannot be read back from its record.
#[cfg(test)]
pub(super) async fn accept_loss_on(
    args: &AcceptLossArgs,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    operator: &mut Operator<'_>,
) -> anyhow::Result<()> {
    accept_loss_recorded(args, store.clone(), prefix, operator, &store).await
}

async fn accept_loss_recorded(
    args: &AcceptLossArgs,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    operator: &mut Operator<'_>,
    history: &std::sync::Arc<dyn object_store::ObjectStore>,
) -> anyhow::Result<()> {
    use wasmkeep_cluster::replication::Listing;
    use wasmkeep_cluster::state_root::{Family, StateRoot};
    use wasmkeep_cluster::takeover::{Kept, Loss, accept_loss, accept_loss_by_record, pointer};
    let Operator { out, say, ask } = operator;
    let mut out = |line: String| {
        out(&line).map_err(|e| {
            anyhow::anyhow!(
                "writing the output: {e}; stopped before the next actor; unwritten: {line}"
            )
        })
    };
    let ((tenant, app), one) = match (&args.actor, &args.node) {
        (Some(actor), _) => {
            let (app, class, name) = move_target(actor, args.app.as_ref())?;
            (app, Some((class, name)))
        }
        (None, Some(node)) => {
            wasmkeep_cluster::membership::validate_node_id(node)
                .map_err(|e| anyhow::anyhow!("invalid node id {node:?}: {e}"))?;
            (
                args.app.clone().unwrap_or_else(|| {
                    (
                        wasmkeep_server::IMPLICIT_APP_NAME.to_owned(),
                        wasmkeep_server::IMPLICIT_APP_NAME.to_owned(),
                    )
                }),
                None,
            )
        }
        (None, None) => anyhow::bail!("name an actor, or a node with --node"),
    };
    let readers =
        wasmkeep_server::apps::Readers::read(store.clone(), prefix, &tenant, &app).await?;
    wasmkeep_cluster::upgrade::this_minor()
        .and_then(|this| readers.writer(this))
        .map_err(|why| anyhow::anyhow!("{tenant}/{app}: {why}; nothing written"))?;
    let by_record =
        wasmkeep_cluster::upgrade::history_by_record(readers.floor().clone(), readers.live())
            .is_ok();
    let bucket =
        wasmkeep_cluster::object_store::ObjectStoreBucket::new(store.clone(), prefix.to_owned());
    let root = StateRoot::new("", tenant.as_str(), app.as_str());
    let owners = format!("{}/", root.base(Family::Owners));
    let keys: Vec<String> = match &one {
        Some((class, name)) => vec![
            root.key(
                Family::Owners,
                &format!("{class}/{}", wasmkeep_storage::encode_segment(name)),
            )
            .into(),
        ],
        None => wasmkeep_cluster::store::Store::list(&bucket, &owners)
            .await
            .map_err(|e| anyhow::anyhow!("listing {owners}: {e:?}"))?
            .into_iter()
            .map(|m| m.key)
            .collect(),
    };
    let lease = wasmkeep_server::LeaseConfig::default_safe();
    // What there is to give up, shown first: each record is written only as it
    // was shown.
    let named_by = |r: &wasmkeep_cluster::node_lease::OwnerRecord| {
        pointer(r).filter(|(p, _, _)| args.node.as_deref().is_none_or(|n| p.as_str() == n))
    };
    let mut shown = std::collections::BTreeMap::new();
    let mut unread = std::collections::BTreeSet::new();
    // Since when nobody has each, and what is known of the node it names: a
    // node lease is read once.
    let mut since = std::collections::BTreeMap::new();
    let mut leases = Leases::default();
    let now = status::now_ms();
    for key in &keys {
        let (body, modified_ms) = match bucket.get_body_modified(key).await {
            Ok(Some(read)) => read,
            Ok(None) => continue,
            // Read again at its turn, where a second failure stops the command
            // after what was done for those before it.
            Err(_) => {
                unread.insert(key.clone());
                continue;
            }
        };
        let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body);
        if let Some((record, pointer)) = record.and_then(|r| named_by(&r).map(|p| (r, p))) {
            shown.insert(key.clone(), pointer);
            since.insert(
                key.clone(),
                leases.since(&bucket, &record, modified_ms, now).await,
            );
        }
    }
    if !shown.is_empty() {
        say(&format!(
            "These actors of {tenant}/{app} lose the writes that only the node named may have:"
        ));
        for (key, (node, _, generation)) in shown.iter().take(LOSSES_SHOWN) {
            say(&format!(
                "  {}: writes of generation {generation} on {}; {}",
                key.strip_prefix(&owners).unwrap_or(key),
                node.as_str(),
                since.get(key).map_or("", String::as_str)
            ));
        }
        if shown.len() > LOSSES_SHOWN {
            say(&format!("  ... and {} more", shown.len() - LOSSES_SHOWN));
        }
        let named: std::collections::BTreeSet<_> = shown
            .values()
            .map(|(node, store, _)| (*node, *store))
            .collect();
        for (node, store) in named {
            if let Some(line) = leases.witness(&bucket, node, store, now).await {
                say(&line);
            }
        }
        if args.actor.is_none() && shown.len() > 1 {
            say(
                "They may not all wait for the same reason or since the same moment. To give up \
                 the writes of one alone, name it: CLASS/NAME beside --node, or without.",
            );
        }
        say(
            "How many writes cannot be known from here: only that node, or the one that ran the \
             actor, can tell. At most 4 MiB and 2 s of each actor's writes; none, if they had all \
             reached the bucket. The 2 s are how far an actor's acknowledged writes may run ahead \
             of the bucket, not how old they are. If the witness's data directory still exists, \
             as it was and not as an older copy of the disk, start that node instead.",
        );
        for key in &unread {
            say(&format!(
                "  {}: its record could not be read: left alone",
                key.strip_prefix(&owners).unwrap_or(key)
            ));
        }
        if let Some(ask) = ask
            && !ask()?
        {
            anyhow::bail!("not confirmed: nothing given up");
        }
    }
    let actor = one.clone().map(|(class, name)| Actor(class, name));
    let change = args.record.recording().change(
        history,
        prefix,
        Some((&tenant, &app)),
        Operation::ActorAcceptLoss(actor, args.node.clone(), shown.len()),
    );
    change.run(async {
        let still = Still::default();
        let mut named = 0;
        let mut accepted = 0;
        for key in keys {
            let actor = key.strip_prefix(&owners).unwrap_or(&key).to_owned();
            let was = shown.get(&key).copied();
            let names =
                |r: &wasmkeep_cluster::node_lease::OwnerRecord| was.is_some() && pointer(r) == was;
            let free = async |holder: &str, instance: &str| {
                holder_free(&bucket, holder, instance, &lease, &still).await
            };
            let listed = async || {
                let folder = format!("{}/", root.key(Family::History, &actor));
                let objects = wasmkeep_cluster::store::Store::list(&bucket, &folder).await?;
                // One that is listed and cannot be told is not one that is not there.
                let of = |o| {
                    let wasmkeep_cluster::store::ObjectMeta { key, .. } = o;
                    let name = key.strip_prefix(&folder).map(str::to_owned);
                    name.ok_or_else(|| wasmkeep_cluster::lease::BucketError::Unavailable(format!("{key}: not in {folder}")))
                };
                let names = objects.into_iter().map(of);
                let names = names.collect::<Result<Vec<_>, _>>()?;
                Ok(Listing::from_keys(names.iter().map(String::as_str)))
            };
            let outcome = if by_record {
                accept_loss_by_record(&bucket, &key, names, free, listed).await
            } else {
                accept_loss(&bucket, &key, names, free).await
            }
            .map_err(|e| anyhow::anyhow!("{actor}: {e:?}; run the command again"))?;
            match outcome {
                Loss::Accepted(given) => {
                    named += 1;
                    accepted += 1;
                    let store: String = given.store.0.iter().map(|b| format!("{b:02x}")).collect();
                    out(format!(
                        "{actor}: gave up the writes of generation {} that {} (store {store}) may hold; \
                         its record is now at generation {}, naming nobody, {}.",
                        given.generation,
                        given.node.as_str(),
                        given.written_at,
                        match given.head {
                            Kept::Recorded => "with the recorded head it had, which the bucket has",
                            Kept::InBucket =>
                                "with the last head that the bucket had confirmed before those writes",
                            Kept::Unknown => "with no recorded head",
                        }
                    ))?;
                }
                Loss::Held { node } => {
                    named += 1;
                    out(format!(
                        "{actor}: left alone: its holder {node} is live (its takeover resolves the \
                         witness itself, or `wasmkeep cluster fence {node}` first)."
                    ))?;
                }
                // It reads now: given up only once it was shown, and asked about.
                Loss::NotNamed if unread.contains(&key) => {
                    named += 1;
                    out(format!(
                        "{actor}: its record could not be read when the others were shown: left alone; \
                         run the command again."
                    ))?;
                }
                Loss::NotNamed if was.is_some() => {
                    named += 1;
                    out(format!(
                        "{actor}: its record is not the one shown: left alone; run the command again."
                    ))?;
                }
                Loss::Changed => {
                    named += 1;
                    out(format!(
                        "{actor}: its record changed while it was checked: left alone; run the command again."
                    ))?;
                }
                Loss::NotWhole(why) => {
                    named += 1;
                    out(format!(
                        "{actor}: left alone: the history in the bucket is not whole ({why}), and what would \
                         be given up may be what it lacks. Run the command again; if it says so again, see \
                         `wasmkeep verify`."
                    ))?;
                }
                Loss::Corrupt => out(format!("{actor}: its record cannot be read: left alone."))?,
                Loss::NotNamed if one.is_some() => {
                    named += 1;
                    out(format!(
                        "{actor}: its record does not name {}: left alone.",
                        args.node.as_deref().unwrap_or("that node")
                    ))?;
                }
                Loss::Absent if one.is_some() => {
                    out(format!("{actor}: no ownership record: nothing to give up."))?;
                }
                Loss::NoPointer if one.is_some() => out(format!(
                    "{actor}: its record names no witness and carries no tail: nothing to give up."
                ))?,
                Loss::Absent | Loss::NoPointer | Loss::NotNamed => {}
            }
        }
        if let Some(node) = &args.node
            && one.is_none()
            && named == 0
        {
            out(format!(
                "No record of {tenant}/{app} names {node} as its witness or tail: nothing to give up."
            ))?;
        }
        if accepted > 0 {
            say(
                "An actor given up can answer 503 for another 30 s: a node that waited for it asks \
                 again less and less often. The writes may still be in the actor's local file on the \
                 node that ran it. Before that node starts again, copy the file: see \"An actor that \
                 waits for its witness\" in docs/operate/cluster-operations.md.",
            );
        }
        Ok(())
    }).await
}

/// The node leases that `accept-loss` read for what it says before it asks:
/// nothing is decided by them.
#[derive(Debug, Default)]
struct Leases(std::collections::HashMap<String, Result<Option<Vec<u8>>, ()>>);

impl Leases {
    async fn read(
        &mut self,
        bucket: &wasmkeep_cluster::object_store::ObjectStoreBucket,
        node: &str,
    ) -> Result<Option<Vec<u8>>, ()> {
        use wasmkeep_cluster::lease::Bucket as _;
        if let Some(read) = self.0.get(node) {
            return read.clone();
        }
        let read = match bucket.get(&format!("nodes/{node}")).await {
            Ok(read) => Ok(read.map(|(body, _)| body)),
            Err(_) => Err(()),
        };
        self.0.insert(node.to_owned(), read.clone());
        read
    }

    /// Since when nobody has the actor of `record`, last written at
    /// `modified_ms`, as far as the bucket tells.
    async fn since(
        &mut self,
        bucket: &wasmkeep_cluster::object_store::ObjectStoreBucket,
        record: &wasmkeep_cluster::node_lease::OwnerRecord,
        modified_ms: u64,
        now: u64,
    ) -> String {
        use wasmkeep_cli::waiting::{self, ago};
        use wasmkeep_cluster::node_lease::NodeLeaseObject;
        let Some((holder, instance)) = &record.holder else {
            // Written again at every try: the last one, not the first.
            return format!(
                "no node has the actor, last tried {}",
                ago(now.saturating_sub(modified_ms))
            );
        };
        let Ok(body) = self.read(bucket, holder).await else {
            return format!("its node {holder} could not be looked up");
        };
        if waiting::holder_live(record, body.as_deref(), now) {
            return format!("its node {holder} is live and has it: it waits for nobody");
        }
        match body.as_deref().and_then(NodeLeaseObject::decode) {
            Some(lease) if lease.instance.as_deref() == Some(instance) => format!(
                "its node {holder} is gone since {}",
                ago(now.saturating_sub(lease.written_at_ms))
            ),
            _ => format!(
                "its node {holder} was gone or restarted since; it had taken the actor {}",
                ago(now.saturating_sub(modified_ms))
            ),
        }
    }

    /// What is known of the witness `node`, whose store is `store`; `None` if its
    /// lease could not be read.
    async fn witness(
        &mut self,
        bucket: &wasmkeep_cluster::object_store::ObjectStoreBucket,
        node: wasmkeep_cluster::recorded_head::NodeName,
        store: wasmkeep_cluster::recorded_head::StoreId,
        now: u64,
    ) -> Option<String> {
        use wasmkeep_cli::waiting::{Heard, ago};
        let awaited = wasmkeep_cluster::takeover::Awaited {
            node,
            store,
            generation: 0,
        };
        let name = node.as_str().to_owned();
        let body = self.read(bucket, &name).await.ok()?;
        match Heard::of(body.as_deref(), &awaited, now) {
            Heard::Live { .. } => Some(format!(
                "{name} is LIVE, with the store that has these writes: do not give them up. The \
                 next request for an actor brings them back, and a node of 0.19.1 does so by \
                 itself within some minutes."
            )),
            Heard::Replaced { older: true } => Some(format!(
                "{name} is live, but was started from an older copy of its disk. If the right one \
                 still exists, put it back instead: it has these writes."
            )),
            Heard::Replaced { older: false } => Some(format!(
                "{name} is live with another store: it started without its old data directory."
            )),
            Heard::Gone { written_at_ms, .. } => Some(format!(
                "{name} is gone since {}.",
                ago(now.saturating_sub(written_at_ms))
            )),
            Heard::Absent => Some(format!("{name} has no lease in the bucket.")),
            Heard::Unknown => None,
        }
    }
}

/// The node leases seen unchanged for a lease and its grace on this process's own
/// clock, by node id, as they were seen.
#[derive(Debug, Default)]
struct Still(std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>);

impl Still {
    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, Vec<u8>>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// Whether a record naming `instance` of `node` is free by the evidence an
/// acquisition needs (ADR 0020): its node lease, read now, names another
/// live process, or ended more than a lease and its grace ago, by this
/// machine's clock and by the bucket's time for the lease's last write.
///
/// This machine's clock may be fast, and nothing checks it. So a lease that only a
/// clock calls ended is also watched: its object unchanged for a lease and its
/// grace, once for each node. A process that still renews it writes it within that
/// time, and one that was fenced has stopped by its end.
async fn holder_free(
    bucket: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    node: &str,
    instance: &str,
    lease: &wasmkeep_server::LeaseConfig,
    still: &Still,
) -> Result<bool, wasmkeep_cluster::lease::BucketError> {
    use wasmkeep_cluster::lease::Bucket as _;
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState, bucket_time_ms, frees};
    let key = format!("nodes/{node}");
    let Some((body, _)) = bucket.get(&key).await? else {
        return Ok(false);
    };
    let Some(obj) = NodeLeaseObject::decode(&body) else {
        return Ok(false);
    };
    let now = status::now_ms();
    if !frees(instance, Some(&obj), now, lease) {
        return Ok(false);
    }
    // Another process of that node id lives: it waited for the end of this one.
    if obj.state == NodeState::Live && obj.instance.as_deref() != Some(instance) {
        return Ok(true);
    }
    if obj.state != NodeState::Live {
        let Some(modified) = bucket.modified_ms(&key).await? else {
            return Ok(false);
        };
        let free_at = bucket_time_ms(modified, lease)
            .saturating_add(lease.ttl_ms())
            .saturating_add(lease.grace_ms());
        if now <= free_at {
            return Ok(false);
        }
    }
    if still.lock().get(node) == Some(&body) {
        return Ok(true);
    }
    let wait = std::time::Duration::from_millis(lease.ttl_ms().saturating_add(lease.grace_ms()));
    eprintln!(
        "Watching node {node}'s lease for {} s, to be sure that it has stopped.",
        wait.as_secs()
    );
    // From here: the answer above is there.
    tokio::time::sleep(wait).await;
    let unchanged = bucket
        .get(&key)
        .await?
        .is_some_and(|(after, _)| after == body);
    if unchanged {
        still.lock().insert(node.to_owned(), body);
    }
    Ok(unchanged)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // test code
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use wasmkeep_cluster::lease::Bucket as _;
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};

    /// The clock of the machine that runs `accept-loss` may be fast, and then calls a
    /// lease ended that a process still renews, or that was fenced a moment ago. Only
    /// a lease that does not change for a lease and its grace frees its records.
    #[tokio::test]
    async fn a_holder_is_free_once_its_lease_was_seen_unchanged() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, String::new());
        // Ended long ago by this machine's clock, and by the bucket's time once the
        // object is 1.3 s old (it may give whole seconds only).
        let lease = wasmkeep_server::LeaseConfig::new_unchecked(200, 100, 50, 0);
        let body = |state, instance: &str, written_at_ms| {
            NodeLeaseObject {
                state,
                instance: Some(instance.to_owned()),
                written_at_ms,
            }
            .encode()
        };
        let fenced = body(NodeState::Fenced, "old", 1);
        let version = bucket.create("nodes/a", fenced).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        // Written once more while it is watched: not free.
        let still = Still::default();
        let (free, ()) = tokio::join!(holder_free(&bucket, "a", "old", &lease, &still), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            bucket
                .replace("nodes/a", body(NodeState::Fenced, "old", 2), &version)
                .await
                .unwrap();
        });
        assert!(!free.unwrap());
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        // Unchanged: free after the watch, and at once for its next record.
        let started = std::time::Instant::now();
        assert!(
            holder_free(&bucket, "a", "old", &lease, &still)
                .await
                .unwrap()
        );
        assert!(started.elapsed() >= Duration::from_millis(300));
        let started = std::time::Instant::now();
        assert!(
            holder_free(&bucket, "a", "old", &lease, &still)
                .await
                .unwrap()
        );
        assert!(started.elapsed() < Duration::from_millis(300));

        // Another process of that node id lives: at once. The live one's own
        // records are not free.
        let live = body(NodeState::Live, "new", 3);
        bucket.create("nodes/b", live).await.unwrap();
        let started = std::time::Instant::now();
        assert!(
            holder_free(&bucket, "b", "old", &lease, &still)
                .await
                .unwrap()
        );
        assert!(started.elapsed() < Duration::from_millis(300));
        assert!(
            !holder_free(&bucket, "b", "new", &lease, &still)
                .await
                .unwrap()
        );
        assert!(
            !holder_free(&bucket, "gone", "old", &lease, &still)
                .await
                .unwrap()
        );
    }
}

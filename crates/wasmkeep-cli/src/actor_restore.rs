//! Bucket-only operator restore staging and outcome waiting (ADR 0033).
use crate::restore_guard;
use anyhow::{Context, bail, ensure};
use clap::Args;
use wasmkeep_cluster::{
    control::{self, Keys as _},
    replication::SegmentId,
    restore_state::{self, State},
    state_root::StateRoot,
};
use wasmkeep_server::apps::Writes;
use wasmkeep_server::history::{self, Point, standing::Standing};

#[derive(Debug, Args)]
pub(crate) struct RestoreArgs {
    #[command(flatten)]
    pub(super) record: crate::RecordArgs,
    /// Resume this operation ID without submitting another request.
    #[arg(long, conflicts_with_all = ["txid", "at", "from", "from_env", "run", "if_head"])]
    resume: Option<String>,
    /// CLASS/NAME (or default/CLASS/NAME without --app).
    actor: String,
    /// The app, TENANT/APP. Default: the implicit app `default/default`.
    #[arg(long, value_parser = crate::parse_app)]
    app: Option<(String, String)>,
    /// The cluster's bucket, s3://BUCKET[/PREFIX]. Credentials, region and endpoint come
    /// from the AWS_* environment variables.
    #[arg(long)]
    bucket: String,
    /// Go back to this transaction, by its number in `actor history`. Or --at, or --from.
    #[arg(long, conflicts_with = "at", value_parser = clap::value_parser!(u64).range(1..))]
    txid: Option<u64>,
    /// Go back to this moment: a time (RFC 3339, 2027-01-31T09:30:00Z) or an age (-15m,
    /// -2h, -1d).
    #[arg(long, allow_hyphen_values = true)]
    at: Option<String>,
    /// Backup destination instead of live history.
    #[arg(long)]
    from: Option<String>,
    /// The archive's AWS_* settings, for an archive under other credentials, region or endpoint than the live bucket, which keeps the environment's.
    #[arg(long, value_name = "FILE", requires = "from")]
    from_env: Option<std::path::PathBuf>,
    /// With --from: the run to take the actor from, by its id from `backup list`.
    /// Default: the latest.
    #[arg(long, requires = "from")]
    run: Option<String>,
    /// With --from: restore an actor that the run marks as provisional: it may lack the last writes that a node had told, or hold a branch that the app left out.
    #[arg(long, requires = "from")]
    accept_provisional: bool,
    /// Refuse if the owner's flushed head changed (GEN:TXID).
    #[arg(long)]
    if_head: Option<String>,
    /// Seconds to wait for an outcome (maximum 3000); requests expire after 50 minutes.
    #[arg(long, default_value_t = 120, conflicts_with = "no_wait", value_parser = clap::value_parser!(u64).range(0..=control::RESTORE_TTL_MS / 1000))]
    wait: u64,
    /// Return immediately; the request remains live for 50 minutes.
    #[arg(long)]
    no_wait: bool,
    /// Restore a shard, the keeper or the directory of a sharded map though the map is not held, or to a moment in the middle of a split or a merge: acknowledged writes can be lost, and two shards can serve one range.
    #[arg(long)]
    accept_lost_writes: bool,
    /// Restore a shard or the directory of a sharded map to before a split or a merge it was in: old rows may be served, or healthy shards lose their ranges, and nothing can tell; or two parts of a map may serve the same range.
    #[arg(long)]
    accept_old_rows: bool,
    #[command(flatten)]
    secrets: wasmkeep_cli::SecretsKeyArgs,
    /// With --from: the secrets key file that the backup's app had, when it is
    /// not the live one's. Repeatable.
    #[arg(long = "from-secrets-key", value_name = "FILE", requires_all = ["from", "files"])]
    from_secrets: Vec<std::path::PathBuf>,
}

/// The largest database the command reads.
const LARGEST: u64 = 2 << 30;

pub(crate) fn run(args: &RestoreArgs) -> anyhow::Result<()> {
    let ((tenant, app), class, name) = crate::move_target(&args.actor, args.app.as_ref())?;
    ensure!(
        args.resume.is_some() || args.txid.is_some() || args.at.is_some() || args.from.is_some(),
        "choose --txid, --at, or --from"
    );
    let point = match (&args.at, args.txid) {
        (Some(at), _) => Point::At(crate::actor_read::parse_at(at)?),
        (_, Some(txid)) => Point::Txid(txid),
        _ => Point::Head,
    };
    let if_head = args
        .if_head
        .as_ref()
        .map(|s| -> anyhow::Result<SegmentId> {
            let (generation, txid) = s.split_once(':').context("--if-head needs GEN:TXID")?;
            Ok(SegmentId {
                generation: generation.parse()?,
                txid: txid.parse()?,
            })
        })
        .transpose()?;
    // The archive, opened under its own settings before any request; the live
    // bucket is then the store those were checked against.
    let (archive, (store, prefix)) = match (&args.from, &args.from_env) {
        (Some(from), Some(file)) => {
            let (archive, live) =
                wasmkeep_cli::backup::open_actor_restore(from, file, &args.bucket)?;
            crate::answers(&args.bucket, &live.0, &live.1)?;
            (Some(archive), live)
        }
        (from, _) => {
            let live = crate::open_bucket(&args.bucket)?;
            let archive = from
                .as_deref()
                .map(wasmkeep_cli::backup::open_actor_archive);
            (archive.transpose()?, live)
        }
    };
    if args.resume.is_none() {
        crate::refuse_deleted(&store, &prefix, &tenant, &app)?;
    }
    crate::actor_read::run(execute(
        args, archive, store, prefix, tenant, app, class, name, point, if_head,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn execute(
    args: &RestoreArgs,
    // `--from`'s; the rest is of the live bucket.
    archive: Option<wasmkeep_cli::backup::ActorArchive>,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: String,
    tenant: String,
    app: String,
    class: String,
    name: String,
    point: Point,
    if_head: Option<SegmentId>,
) -> anyhow::Result<()> {
    use wasmkeep_cli::changes::{Actor, Operation};
    let actor = Actor(class.clone(), name.clone());
    let run = match &archive {
        Some(archive) => Some(archive.run_id(args.run.as_deref()).await?),
        None => None,
    };
    let op = if args.resume.is_some() {
        Operation::ActorRestoreResume(actor)
    } else {
        Operation::ActorRestore(actor, run.clone())
    };
    let change = args
        .record
        .recording()
        .change(&store, &prefix, Some((&tenant, &app)), op);
    let result = execute_in(
        args,
        archive,
        store,
        prefix,
        tenant,
        app,
        class,
        name,
        point,
        if_head,
        &change,
        run.as_deref(),
    )
    .await;
    change.finish(&result).await;
    result
}

#[allow(clippy::too_many_arguments)]
async fn execute_in(
    args: &RestoreArgs,
    // `--from`'s; the rest is of the live bucket.
    archive: Option<wasmkeep_cli::backup::ActorArchive>,
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: String,
    tenant: String,
    app: String,
    class: String,
    name: String,
    point: Point,
    mut if_head: Option<SegmentId>,
    change: &wasmkeep_cli::changes::Change,
    run: Option<&str>,
) -> anyhow::Result<()> {
    let root = StateRoot::new(&prefix, &tenant, &app);
    let address = wasmkeep_runtime::ActorAddress::new(&tenant, &class, &name)?;
    let keys =
        wasmkeep_cluster::object_store::ObjectStoreBucket::new(store.clone(), prefix.clone());
    if let Some(id) = &args.resume {
        let key = control::checked_restore_key(&root, &class, &name, id)?;
        println!("Operation ID: {id}");
        // Without the request there is nothing to write: this only looks for its end.
        if keys.get_body(&key).await?.is_some() {
            change.begin().await?;
            let _ = crate::announce_with_retry(&keys, crate::ANNOUNCE_RETRY).await;
        }
        if wait(args, &keys, &key, id, None).await? {
            change.requested();
        }
        return Ok(());
    }
    let served = format!("{tenant}/{app}");
    // As every other command that writes: not below the app's upgrade floor.
    let readers =
        wasmkeep_server::apps::Readers::read(store.clone(), &prefix, &tenant, &app).await?;
    wasmkeep_cluster::upgrade::this_minor()
        .and_then(|this| readers.writer(this))
        .map_err(|why| anyhow::anyhow!("{served}: {why}; nothing written"))?;
    // Which app this is, before anything of the actor is read: one that is deleted and
    // created again from here on is another, whatever its actors are called.
    let app_ref = wasmkeep_server::apps::AppRef::new(store.clone(), &prefix, &tenant, &app);
    let of_app = epoch_of(&keys, &tenant, &app).await?;
    // After the markers: a restore of the whole app writes its own first and removes its
    // fence last, so what is read from here on is of the app that they name.
    app_ref.check_not_deleted().await?;
    ensure!(
        !keys
            .list_keys(&wasmkeep_server::history_folder(&root, &class, &name))
            .await?
            .is_empty(),
        "no such actor: nothing of {class}/{name} is in the bucket. That is so a day or more after \
         a delete. To bring it back from a backup, send it a request that writes something first, \
         then run this again with --from"
    );
    // How the app stands, before anything is read of it: what is staged for an
    // encrypted app is encrypted, so not to know is no reason to go on.
    let secrets = args.secrets.load()?;
    let (opener, unread) = opener_of(&store, &root, &secrets, &served).await?;
    let encrypted = opener.look().await?;
    if unread.is_none() {
        wasmkeep_cli::print_warning(&opener).await;
    }
    let scratch = wasmkeep_cli::backup::ActorScratch::new()?;
    let temp = scratch.tempdir()?;
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(temp.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: tenant.clone(),
        },
    );
    let path = storage.db_path(&class, &name);
    std::fs::create_dir_all(path.parent().context("scratch path has no parent")?)?;
    let (export, source, run) = if let Some(archive) = &archive {
        let mut opens = secrets.clone();
        opens.extend(wasmkeep_cli::load_secrets_keys(&args.from_secrets)?);
        // Export pins this exact run in the archive: refused, a change leaves no pin there.
        change.begin().await?;
        let from = wasmkeep_cli::backup::export_actor(
            archive,
            run,
            &tenant,
            &app,
            &class,
            &name,
            point,
            &path,
            &opens,
            (&store, &prefix),
            &scratch,
        )
        .await?;
        if let Some(missing) = unread.filter(|_| from.encrypted) {
            bail!(
                "{served} is encrypted in backup {}: the actor would be written to the bucket in \
                 the clear. {missing}. Nothing was changed",
                from.run
            );
        }
        ensure!(
            encrypted || !from.encrypted,
            "{served} is encrypted in backup {}, and the live app is not: the actor would be \
             written to the bucket in the clear. Restore the whole app, which is encrypted then \
             (`wasmkeep backup restore`). Nothing was changed",
            from.run
        );
        if let Some(why) = &from.provisional {
            ensure!(
                args.accept_provisional,
                "{}/{} is provisional in backup {}: {why}. It may lack the last writes that a node \
                 had told, or hold a branch that the app left out. Take another run with --run, or \
                 restore it all the same with --accept-provisional. Nothing was changed",
                address.class(),
                address.name(),
                from.run
            );
        }
        // Whoever asks for an earlier moment does not miss them.
        if let Some(node) = from.on_witness.filter(|_| matches!(point, Point::Head)) {
            eprintln!(
                "Warning: {}/{} in backup {} may lack its last writes: only its witness, {node}, \
                 had them when the run was made",
                address.class(),
                address.name(),
                from.run
            );
        }
        (
            from.export,
            format!("backup {}", from.run),
            Some(from.began_ms),
        )
    } else {
        let export =
            history::export_raw_with(&store, &opener, &address, point, &path, LARGEST).await?;
        if let Some(why) = export.standing.why() {
            bail!(
                "the history of {}/{} is provisional: {why}. It may lack the last writes that a \
                 node had told, or hold a branch that the app leaves out, so nothing is restored \
                 from it. The actor's next write settles it, or its next sleep after a wake: ask \
                 again then. Nothing was changed",
                address.class(),
                address.name()
            );
        }
        (export, "live".to_owned(), None)
    };
    if class == wasmkeep_server::apps::jobs::SCHEDULER_CLASS {
        let state = wasmkeep_cli::backup::scheduler_state(&path, &export.verification, &app)?;
        let current = app_ref
            .current()
            .await?
            .context("scheduler restore needs a deployed version")?;
        let manifest = app_ref.manifest(&current.version).await?;
        state.check(&name, &manifest, current.seq)?;
    }
    let (bytes, page_size, checksum, member) =
        tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let mut db = storage.open(&class, &name)?;
            // Not an error of the restore: an app's own table can bear one of
            // these names.
            let member = restore_guard::member(&mut db, &class, &name);
            db.start_capture()?;
            let all = db.snapshot()?;
            Ok((
                all.to_ltx(1, export.position.txid, export.timestamp_ms)?,
                all.page_size,
                all.post_apply.value(),
                member,
            ))
        })
        .await??;
    // Before anything is written. The staged copy on disk is done with.
    drop(temp);
    let of = || {
        let (class, name) = (address.class().to_owned(), address.name().to_owned());
        move |db: &mut wasmkeep_storage::ActorDb| restore_guard::member(db, &class, &name)
    };
    let member = match member {
        Ok(Some(member)) => Ok(Some(member)),
        // What it is now; not whether a change ran at the moment asked for.
        then => {
            let now = read_at(&scratch, &store, &opener, &address, Point::Head, of()).await;
            match now {
                Ok(Some(mut m)) => {
                    m.changing = false;
                    m.done = None;
                    Ok(Some(m))
                }
                // Neither shows a part: what could not be read then is said.
                Ok(None) => then,
                Err(e) => Err(e),
            }
        }
    };
    let member = match member {
        Ok(member) => member,
        Err(e) => {
            let actor = format!("{}/{}", address.class(), address.name());
            let accepted = args.accept_lost_writes && args.accept_old_rows;
            restore_guard::unknown(&actor, address.name(), &format!("{e:#}"), accepted)?;
            None
        }
    };
    let mut hold = None;
    if let Some(member) = member {
        // Before anything is read of the map: whatever is deployed from here on is
        // found out by the node that carries the request out.
        let deploy = app_ref.current().await.ok().flatten().map(|c| c.seq);
        // Then what this part of the map has been through, before the keeper's list: a
        // change that is in neither comes later, and the node finds it out.
        let directory = member.is_directory();
        let read = move |db: &mut wasmkeep_storage::ActorDb| {
            let follows = if directory {
                restore_guard::takes_notes(db)
            } else {
                restore_guard::follows(db)
            };
            let state = wasmkeep_server::map_state::of(db).map_err(|e| e.to_string());
            Ok((matches!(follows, Ok(true)), state))
        };
        let itself = read_at(&scratch, &store, &opener, &address, Point::Head, read).await;
        let (itself_follows, part) = match itself {
            Ok((follows, state)) => (follows, state),
            Err(e) => (false, Err(format!("{e:#}"))),
        };
        let (class, map) = member.keeper();
        let keeper = wasmkeep_runtime::ActorAddress::new(&tenant, class, map)?;
        // Each as it is now: what was put back is no matter.
        let read = |db: &mut wasmkeep_storage::ActorDb| {
            let follows = matches!(restore_guard::follows(db), Ok(true));
            Ok((restore_guard::Changes::of(db), follows))
        };
        let now = read_at(&scratch, &store, &opener, &keeper, Point::Head, read).await;
        let (changes, follows) = match now {
            Ok((changes, follows)) => (changes, follows),
            Err(e) => (Err(e), false),
        };
        let mut lawless = Vec::new();
        if keeper != address && !itself_follows {
            lawless.push(format!("{}/{}", address.class(), address.name()));
        }
        if !follows {
            lawless.push(format!("{class}/{map}"));
        }
        let mut moment = restore_guard::Moment {
            ms: moment_of(point, export.timestamp_ms, run),
            changes: changes.map_err(|e| e.to_string()),
            actor: format!("{}/{}", address.class(), address.name()),
            last: false,
            ahead: false,
        };
        // Whether the map took a change that the keeper does not say, or whether the
        // directory is put forward, where the keeper cannot say: the directory
        // tells. One that does not answer leaves it open, and so does
        // one whose writes may be on another node and not in the bucket yet: read
        // here, it could show the version from before a change that it took.
        let itself = member.is_directory() && moment.untold(&member).is_some();
        let asks = match &moment.changes {
            _ if itself => moment.actor.split_once('/'),
            Ok(changes) => changes.asks(&moment.actor),
            Err(_) => None,
        };
        if let Some((class, name)) = asks
            && let Ok(at) = wasmkeep_runtime::ActorAddress::new(&tenant, class, name)
            && let Ok(Some(Writes::Strict | Writes::Batched | Writes::Gated)) =
                app_ref.deployed_writes(class).await
        {
            let of = restore_guard::Directory::of;
            match read_at(&scratch, &store, &opener, &at, Point::Head, of).await {
                Ok(directory) => {
                    moment.ahead = itself && member.version > Some(directory.version);
                    if let Ok(changes) = &mut moment.changes {
                        changes.settle(&directory);
                    }
                }
                Err(e) => eprintln!("warning: the map's directory could not be read: {e}"),
            }
        }
        if archive.is_none() && !args.accept_old_rows && moment.needs_old_rows(&member) {
            let head = head_of(&scratch, &store, &opener, &address).await;
            moment.last = head.is_ok_and(|head| head == export.position);
        }
        // It loses nothing only while it is the last: the node that carries the
        // request out looks again, since the map may run on until then.
        if moment.last {
            let last = export.position;
            let at = format!("{}:{}", last.generation, last.txid);
            ensure!(
                if_head.is_none_or(|asked| asked == last),
                "--if-head names another position than {at}, where the actor is. What has changed \
                 in the map since cannot be told, so it is put back only while it is there. \
                 Nothing was changed."
            );
            if_head = Some(last);
            println!(
                "Asked for only while the actor is still at {at}: if it has written since, this \
                 ends as a conflict and changes nothing. Run the command again then."
            );
        }
        // Offered only if this actor's history has it, and by its database
        // too no change ran then. An archive's history is another.
        let mut others = moment.others(&member, restore_guard::now_ms());
        let accepted =
            args.accept_lost_writes && (args.accept_old_rows || !moment.needs_old_rows(&member));
        for other in &mut others {
            let Some(ms) = other.filter(|_| archive.is_none() && !accepted) else {
                *other = None;
                continue;
            };
            let then = read_at(&scratch, &store, &opener, &address, Point::At(ms), of()).await;
            let good =
                |m: &restore_guard::Member| !moment.changing(m) && moment.unfinished(m).is_none();
            if !matches!(then, Ok(Some(m)) if good(&m)) {
                *other = None;
            }
        }
        let asked = restore_guard::Asked {
            app: &app_ref,
            app_name: &served,
            bucket: &args.bucket,
            actor: &format!("{}/{}", address.class(), address.name()),
            moment,
            others,
            accepted: args.accept_lost_writes,
            accepts_old: args.accept_old_rows,
            directory: member.is_directory(),
            lawless,
        };
        if restore_guard::check(&asked, &member).await? {
            let seq = deploy.context("the deploy that holds the map could not be read")?;
            if let Err(e) = &part {
                let actor = format!("{}/{}", address.class(), address.name());
                let accepted = args.accept_lost_writes && args.accept_old_rows;
                restore_guard::unread_member(&actor, e, accepted)?;
            }
            let part = part.ok();
            if part
                .as_deref()
                .is_some_and(wasmkeep_server::map_state::is_thin)
            {
                eprintln!(
                    "warning: {}/{} does not keep all the counters that show a change of the map: \
                     its class is built with an SDK from before them. If a repair of the map runs \
                     before this restore is done, it may not be found out.",
                    address.class(),
                    address.name()
                );
            }
            hold = Some(wasmkeep_cluster::actor_restore::Hold { seq, part });
        }
    }
    let id = control::new_ordered_request_id();
    let key = control::checked_restore_key(&root, address.class(), address.name(), &id)?;
    let staged = format!("{key}.ltx");
    let bytes = if encrypted {
        seal_staged(&store, &root, &secrets, &staged, bytes).await?
    } else {
        bytes
    };
    let mut request = wasmkeep_cluster::actor_restore::Request {
        source: format!(
            "{source} {}:{}",
            export.position.generation, export.position.txid
        ),
        size: bytes.len() as u64,
        page_size,
        checksum,
        if_head,
        app: Some(of_app),
        // An archive's history is its own. An app that goes by the listing has none that a
        // record says: its nodes would not read the line either.
        origin: (archive.is_none() && export.standing == Standing::Certified).then_some(
            wasmkeep_cluster::actor_restore::Origin {
                end: export.position,
                checksum: export.raw_checksum,
            },
        ),
        hold,
        moment: match point {
            Point::At(ms) if archive.is_none() => Some(wasmkeep_cluster::actor_restore::Moment {
                ms,
                last: export.position,
            }),
            _ => None,
        },
    };
    // The database first: a node may read the request as soon as it is there.
    if archive.is_none() {
        change.begin().await?;
    }
    if let Err(e) = keys.put_large(&staged, bytes).await {
        let _ = keys.delete(&staged).await;
        return Err(anyhow::Error::from(e).context("sending the staged database"));
    }
    // Reading the actor and sending it took their time. The app last: with an older node
    // there, nobody looks at it after this.
    let look = async {
        let old = nodes_that_refuse_its_app(&store, &prefix, (&tenant, &app)).await?;
        still_the_app(&app_ref, &keys, (&tenant, &app), request.app.as_deref()).await?;
        anyhow::Ok(old)
    };
    match look.await {
        Ok(None) => {}
        // None starts in an app that goes by its records.
        Ok(Some(old)) if request.origin.is_some() => {
            let _ = keys.delete(&staged).await;
            anyhow::bail!(
                "these nodes do not read a request that says what was read of the history: {old}. \
                 Stop them. Nothing was asked for"
            );
        }
        Ok(Some(old)) => {
            eprintln!(
                "warning: this restore does not say which app it is for, since these nodes would \
                 refuse it: {old}. Until it has ended, do not delete and create {served} again, nor \
                 restore the whole app: it would still be carried out then, over an actor of the \
                 new app. From 0.26.1 on nodes look."
            );
            request.app = None;
        }
        Err(e) => {
            let _ = keys.delete(&staged).await;
            return Err(e.context("Nothing was asked for"));
        }
    }
    // Before the request: whatever fails from here on, a node may carry it out.
    println!("Operation ID: {id}");
    let filed = async {
        crate::file_request(&keys, &key, &request.encode())
            .await
            .context("writing the restore request")?;
        app_ref.check_not_deleted().await?;
        // Written again after a conflict, as for a move (`announce_with_retry`).
        crate::announce_with_retry(&keys, crate::ANNOUNCE_RETRY)
            .await
            .map_err(|e| anyhow::anyhow!("announcing restore failed: {e}"))
    }
    .await;
    // Not taken back: a node that has read it carries it out all the same. Only the
    // data of a request that is not there goes, and one that lands later without it
    // changes nothing.
    if filed.is_err() && matches!(keys.get_body(&key).await, Ok(None)) {
        let _ = keys.delete(&staged).await;
    }
    filed.with_context(|| {
        format!(
            "this restore may have been asked for all the same, and may still be carried out. Do \
             not ask for another: it could replace what is written after the first. Ask what \
             became of it: `wasmkeep actor restore {}/{} --app {served} --bucket {} --resume {id}`",
            address.class(),
            address.name(),
            args.bucket
        )
    })?;
    if wait(args, &keys, &key, &id, Some(export.position)).await? {
        change.requested();
    }
    Ok(())
}

/// Refused if the app is not the one whose epoch was `epoch` any more, or is deleted or
/// restored now. The markers first: whoever changes one has the tombstone or the fence there
/// from before that until after it.
async fn still_the_app(
    of: &wasmkeep_server::apps::AppRef,
    keys: &impl control::Keys,
    (tenant, app): (&str, &str),
    epoch: Option<&str>,
) -> anyhow::Result<()> {
    let now = epoch_of(keys, tenant, app).await?;
    of.check_not_deleted().await?;
    ensure!(
        epoch == Some(now.as_str()),
        "{tenant}/{app} was deleted and created again, or restored as a whole, while the actor was \
         read: ask again if the restore is still needed"
    );
    Ok(())
}

/// The live nodes of the app that would refuse a request which says which app it is for,
/// named; `None`: every one reads it.
async fn nodes_that_refuse_its_app(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    (tenant, app): (&str, &str),
) -> anyhow::Result<Option<String>> {
    let readers = wasmkeep_server::apps::Readers::read(store.clone(), prefix, tenant, app).await?;
    let old = readers
        .live()
        .filter(|node| !wasmkeep_cluster::actor_restore::reads_app(&node.version));
    let old: Vec<_> = old
        .map(|node| format!("{} ({})", node.id, node.version))
        .collect();
    Ok((!old.is_empty()).then(|| old.join(", ")))
}

/// Which app `tenant/app` is now: its epoch, by its markers.
async fn epoch_of(keys: &impl control::Keys, tenant: &str, app: &str) -> anyhow::Result<String> {
    let marker = async |name| keys.get_body(&format!("apps/{tenant}/{app}/{name}")).await;
    let (recreated, restored) = (marker("recreated").await?, marker("restored").await?);
    Ok(wasmkeep_server::blobs::epoch(
        recreated.as_deref(),
        restored.as_deref(),
    ))
}

/// Opens the history of the app that an actor is restored into, and says what the
/// credentials lack if they may not read how it is encrypted. One that was never
/// encrypted is restored into all the same, with a warning; nothing is staged for
/// one that is, or that may be.
async fn opener_of(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    root: &StateRoot,
    secrets: &[wasmkeep_server::secrets::SecretsKey],
    app: &str,
) -> anyhow::Result<(history::Opener, Option<String>)> {
    use wasmkeep_server::state_keys::{StateKeys, Unread};
    let found = wasmkeep_cli::history_opener(store, root, secrets.to_vec()).await;
    match found {
        Ok(opener) if opener.denied().await.is_none() => return Ok((opener, None)),
        Err(e) if !matches!(e.downcast_ref(), Some(history::Error::Denied(_))) => return Err(e),
        _ => {}
    }
    let keys = StateKeys::new(store.clone(), root.prefix(), root.tenant(), root.app());
    let unread = keys.unread().await;
    let unread =
        unread.with_context(|| format!("whether {app} is encrypted in the bucket is not known"))?;
    let missing = match &unread {
        Unread::Never(missing) => missing.clone(),
        _ => String::new(),
    };
    match unread.plain(app) {
        Ok(warning) => eprintln!("Warning: {warning}"),
        Err(why) => bail!("{why}. Nothing was changed"),
    }
    // Without a key: it opens nothing of an app that is not encrypted.
    let opener = wasmkeep_cli::history_opener(store, root, Vec::new()).await?;
    Ok((opener, Some(missing)))
}

/// The staged database of an app that is encrypted, sealed as the object
/// `staged` under the app's current data key.
async fn seal_staged(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    root: &StateRoot,
    secrets: &[wasmkeep_server::secrets::SecretsKey],
    staged: &str,
    ltx: Vec<u8>,
) -> anyhow::Result<Vec<u8>> {
    use wasmkeep_server::{sealed, state_keys::StateKeys};
    let keys = StateKeys::new(store.clone(), root.prefix(), root.tenant(), root.app());
    let current = keys.read_current(secrets).await?;
    let (_, key) = current.context("the app's data keys are gone since they were read")?;
    let folder = format!(
        "{}/",
        root.base(wasmkeep_cluster::state_root::Family::Restores)
    );
    let tail = staged
        .strip_prefix(&folder)
        .context("a restore request outside of the app")?;
    Ok(sealed::seal(
        &key,
        &sealed::ObjectName::staged(root, tail),
        ltx,
    )?)
}

/// Where an actor's history ends.
async fn head_of(
    scratch: &wasmkeep_cli::backup::ActorScratch,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    opener: &history::Opener,
    address: &wasmkeep_runtime::ActorAddress,
) -> anyhow::Result<SegmentId> {
    let temp = scratch.tempdir()?;
    let path = temp.path().join("head.db");
    let head =
        history::export_raw_with(store, opener, address, Point::Head, &path, LARGEST).await?;
    Ok(head.position)
}

/// What `read` finds in an actor's database as it was at `point`.
async fn read_at<T: Send + 'static>(
    scratch: &wasmkeep_cli::backup::ActorScratch,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    opener: &history::Opener,
    address: &wasmkeep_runtime::ActorAddress,
    point: Point,
    read: impl FnOnce(&mut wasmkeep_storage::ActorDb) -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    let temp = scratch.tempdir()?;
    let storage = wasmkeep_storage::Storage::new(
        wasmkeep_storage::StorageConfig::new(temp.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: address.tenant().to_owned(),
        },
    );
    let (class, name) = (address.class().to_owned(), address.name().to_owned());
    let path = storage.db_path(&class, &name);
    std::fs::create_dir_all(path.parent().context("scratch path has no parent")?)?;
    history::export_raw_with(store, opener, address, point, &path, LARGEST).await?;
    tokio::task::spawn_blocking(move || read(&mut storage.open(&class, &name)?)).await?
}

/// The moment that a restore goes back to. The last state of a backup is that of
/// the run, however long ago the actor wrote: a directory's last write is a split
/// or a merge itself, so its own time is always in one. A time after the run puts
/// the same state back, and is judged as it. `written`: of the last write that is
/// put back; `run`: of a backup, when it began, if that is known.
fn moment_of(point: Point, written: i64, run: Option<Option<i64>>) -> i64 {
    let last = run.flatten().map_or(written, |began| began.max(written));
    match point {
        Point::At(ms) if run.is_some() => ms.min(last),
        Point::At(ms) => ms,
        Point::Txid(_) => written,
        Point::Head => last,
    }
}

/// What the command says while a restore has not started.
const WAITING: &str = "Waiting for the actor's node. One that runs 0.19 begins only once every node \
     of the app has been up for 41 seconds.";

/// What the command says of a restore that was done some time before it asked.
fn answered_again() -> String {
    format!(
        "After a restore the actor does not run for about {} seconds, and may already do so again. \
         While it waits it answers 503, and Retry-After says for how long.",
        wasmkeep_server::restored_actor_waits().as_secs()
    )
}

/// What the command says once a restore is done.
fn answers_again() -> String {
    format!(
        "The actor answers again in about {} seconds: until then it answers 503 with Retry-After, \
         so that no call it sent before the restore is still on its way. Its alarms wait too.",
        wasmkeep_server::restored_actor_waits().as_secs()
    )
}

/// True if the request is still pending when the command returns.
async fn wait(
    args: &RestoreArgs,
    keys: &impl control::Keys,
    key: &str,
    id: &str,
    source: Option<wasmkeep_cluster::replication::SegmentId>,
) -> anyhow::Result<bool> {
    let until = std::time::Instant::now()
        + std::time::Duration::from_secs(if args.no_wait { 0 } else { args.wait });
    // Longer than a restore that starts at once takes to end, most often.
    let explain = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut explained = false;
    loop {
        // The request first, then its outcomes. A node publishes the outcome
        // before it deletes the request, so a request seen gone has its
        // outcome visible to the reads below. The other order reads a
        // restore that ended between the two as dropped.
        let pending = keys.get_body(key).await?.is_some();
        let state = match keys.get_body(&restore_state::key(key)).await? {
            None => None,
            Some(body) => Some(State::decode(&body).with_context(|| {
                format!("restore {id}: what became of it does not read; a newer command may know")
            })?),
        };
        if let Some(State::Ended { outcome, said }) = &state {
            if outcome != "done" {
                bail!("restore {outcome}: {said}");
            }
            let after = if let Some(source) = source {
                println!(
                    "Restored to txid {} of generation {}, now {said}",
                    source.txid, source.generation
                );
                answers_again()
            } else {
                println!("Restore {id} done: now {said}");
                answered_again()
            };
            println!("{after}");
            return Ok(false);
        }
        if !pending {
            let begun = match &state {
                Some(State::Claimed { node, .. }) => format!(
                    "Node {node} had begun to carry it out, so it may have been: look at the \
                     actor's data first."
                ),
                _ => "Check the actor's data.".to_owned(),
            };
            bail!(
                "restore {id}: the request is gone and left no outcome: it expired ({} minutes \
                 after its bucket timestamp) or was removed, so nothing says the actor was \
                 restored. {begun} If it still needs restoring, stage a new request (--resume \
                 cannot revive this one)",
                control::RESTORE_TTL_MS / 60_000
            );
        }
        if std::time::Instant::now() >= until {
            println!(
                "Restore requested ({id}); the cluster retries until {} minutes after the request's bucket timestamp.",
                control::RESTORE_TTL_MS / 60_000
            );
            return Ok(true);
        }
        if !explained && std::time::Instant::now() >= explain {
            explained = true;
            println!("{WAITING}");
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A backup is of the time of its run, or of a write after it began.
    #[test]
    fn the_last_state_of_a_backup_is_of_its_run() {
        let began = 1_797_735_600_000;
        let run = Some(Some(began));
        let earlier = began - 86_400_000;
        assert_eq!(moment_of(Point::Head, earlier, run), began);
        assert_eq!(moment_of(Point::Head, began + 5, run), began + 5);
        assert_eq!(moment_of(Point::Txid(4), earlier, run), earlier);
        assert_eq!(moment_of(Point::At(7), earlier, run), 7);
        // A time after the run is not in it.
        assert_eq!(moment_of(Point::At(began + 9), earlier, run), began);
        assert_eq!(moment_of(Point::At(began + 9), began + 5, run), began + 5);
        assert_eq!(
            moment_of(Point::At(began + 9), earlier, Some(None)),
            earlier
        );
        assert_eq!(moment_of(Point::At(began + 9), earlier, None), began + 9);
        assert_eq!(moment_of(Point::Head, earlier, None), earlier);
        assert_eq!(moment_of(Point::Head, earlier, Some(None)), earlier);
    }
    use crate::sealed_app;
    use clap::Parser;

    type Store = std::sync::Arc<dyn object_store::ObjectStore>;

    /// App `t/a` with an actor of one transaction, `c/n`, that holds 42.
    async fn small_app() -> Store {
        use object_store::{ObjectStoreExt as _, path::Path};
        let store: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let temp = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(temp.path());
        let storage = wasmkeep_storage::Storage::new(config, state);
        let mut db = storage.open("c", "n").unwrap();
        db.exec("CREATE TABLE data (n INTEGER)", &[]).unwrap();
        db.exec("INSERT INTO data VALUES (42)", &[]).unwrap();
        db.start_capture().unwrap();
        let ltx = db.snapshot().unwrap().to_ltx(1, 1, 1).unwrap();
        for (at, body) in [
            ("apps/t/a/current", b"v1 1 3\n".to_vec()),
            ("apps/t/a/v1/manifest", b"wasmkeep-manifest 1\n".to_vec()),
            (
                "state/t/a/actors/c/n/snapshot/0000000000000001-0000000000000001.ltx",
                ltx,
            ),
        ] {
            store.put(&Path::from(at), body.into()).await.unwrap();
        }
        with_floor(&store).await;
        store
    }

    /// Backs `t/a` up, as the command does.
    async fn back_up(source: &Store, archive: &Store, key: Option<&std::path::Path>) {
        #[derive(Parser)]
        struct Cli {
            #[command(subcommand)]
            command: wasmkeep_cli::backup::Command,
        }
        let mut args = vec![
            "b",
            "create",
            "--bucket",
            "s3://live",
            "--to",
            "s3://archive",
        ];
        args.extend(["--app", "t/a"]);
        if let Some(key) = key {
            args.extend(["--secrets-key", key.to_str().unwrap()]);
        }
        let cli = Cli::parse_from(args);
        let late = std::time::Duration::ZERO;
        wasmkeep_cli::backup::execute_with_stores(&cli.command, source, "", archive, "", late)
            .await
            .unwrap();
    }

    /// `actor restore c/n --from`, or of the live history.
    async fn restore_actor(
        live: &Store,
        archive: Option<&Store>,
        keys: &[&str],
    ) -> anyhow::Result<()> {
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            args: RestoreArgs,
        }
        let mut args = vec![
            "restore",
            "default/c/n",
            "--bucket",
            "s3://live",
            "--no-wait",
        ];
        args.extend(match archive {
            Some(_) => ["--from", "s3://archive"],
            None => ["--txid", "1"],
        });
        args.extend(keys);
        let cli = Cli::parse_from(args);
        let archive = archive.map(|store| wasmkeep_cli::backup::ActorArchive {
            store: store.clone(),
            prefix: String::new(),
            settle: wasmkeep_server::settle::Settle::new(),
        });
        let names = ["t", "a", "c", "n"].map(String::from);
        let [t, a, c, n] = names;
        let (live, none) = (live.clone(), String::new());
        execute(
            &cli.args,
            archive,
            live,
            none,
            t,
            a,
            c,
            n,
            Point::Head,
            None,
        )
        .await
    }

    /// The staged databases of `t/a`: each key, relative to the app's
    /// `restores/`, the object, and the size its request states.
    async fn staged(live: &Store) -> Vec<(String, Vec<u8>, u64)> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(live.clone(), "");
        let folder = "state/t/a/restores/";
        let mut found = Vec::new();
        for (key, _) in keys.list_keys(folder).await.unwrap() {
            let Some(request) = key.strip_suffix(".ltx") else {
                continue;
            };
            let body = keys.get_body(&key).await.unwrap().unwrap();
            let request = keys.get_body(request).await.unwrap().unwrap();
            let request = wasmkeep_cluster::actor_restore::Request::decode(&request).unwrap();
            let tail = key.strip_prefix(folder).unwrap().to_owned();
            found.push((tail, body, request.size));
        }
        found
    }

    /// The requests that are filed.
    async fn requests(live: &Store) -> Vec<Vec<u8>> {
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(live.clone(), "");
        let mut found = Vec::new();
        for (key, _) in keys.list_keys("state/t/a/restores/").await.unwrap() {
            if !key.ends_with(".ltx") {
                found.push(keys.get_body(&key).await.unwrap().unwrap());
            }
        }
        found
    }

    /// The request says which app its actor was read of. Beside a live node that would
    /// refuse such a one, it is of the form that the node carries out, and does not.
    #[tokio::test]
    async fn a_request_says_which_app_it_is_for() {
        use object_store::{ObjectStoreExt as _, path::Path};
        let this = wasmkeep_cluster::VERSION;
        let this_reads = wasmkeep_cluster::actor_restore::reads_app(this);
        let before = wasmkeep_cluster::upgrade::this_minor().unwrap().previous();
        let before = format!("{}.0", before.unwrap());
        let old_reads = wasmkeep_cluster::actor_restore::reads_app(&before);
        for (marker, node, says) in [
            (None, None, true),
            (Some("again"), Some(this), this_reads),
            (Some("again"), Some(&*before), old_reads),
        ] {
            let live = small_app().await;
            if let Some(body) = marker {
                let at = Path::from("apps/t/a/recreated");
                live.put(&at, body.into()).await.unwrap();
            }
            if let Some(version) = node {
                let body = old_node(version);
                live.put(&Path::from("nodes/n9"), body.into())
                    .await
                    .unwrap();
            }
            restore_actor(&live, None, &[]).await.unwrap();
            let filed = requests(&live).await;
            assert_eq!(filed.len(), 1, "{node:?}");
            let request = wasmkeep_cluster::actor_restore::Request::decode(&filed[0]).unwrap();
            let app = wasmkeep_server::blobs::epoch(marker.map(str::as_bytes), None);
            assert_eq!(request.app, says.then_some(app), "{node:?}");
            let form = if says { "restore 4\n" } else { "restore 3\n" };
            let head = format!("wasmkeep-{form}");
            assert!(filed[0].starts_with(head.as_bytes()), "{node:?}");
        }
    }

    /// A bucket in which the app becomes another once the staged database is written, and a
    /// node of 0.26.0 is there from then on.
    #[derive(Debug)]
    struct Becomes {
        inner: Store,
        marker: &'static str,
    }
    impl std::fmt::Display for Becomes {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Becomes")
        }
    }
    #[async_trait::async_trait]
    impl object_store::ObjectStore for Becomes {
        async fn put_opts(
            &self,
            at: &object_store::path::Path,
            body: object_store::PutPayload,
            options: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            use object_store::ObjectStoreExt as _;
            let put = self.inner.put_opts(at, body, options).await?;
            if at.as_ref().ends_with(".ltx") {
                self.inner.put(&self.marker.into(), "again".into()).await?;
                let node = old_node("0.26.0");
                self.inner.put(&"nodes/n9".into(), node.into()).await?;
            }
            Ok(put)
        }
        async fn put_multipart_opts(
            &self,
            at: &object_store::path::Path,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(at, options).await
        }
        async fn get_opts(
            &self,
            at: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(at, options).await
        }
        fn delete_stream(
            &self,
            at: futures_util::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(at)
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A live node of `t/a` that runs `version`.
    fn old_node(version: &str) -> String {
        let now = restore_guard::now_ms();
        format!(
            "wasmkeep-node 3\nlive beef\n{now}\nn9\nhttp://127.0.0.1:9\n{version}\nt/a\n\n\n\
             serving\n\ntake front\n"
        )
    }

    /// The app is restored as a whole, or created again, while the actor is read: no request is
    /// filed, whichever node would carry it out, and nothing staged is left.
    #[tokio::test]
    async fn nothing_is_asked_of_an_app_that_became_another_meanwhile() {
        for marker in ["apps/t/a/restored", "apps/t/a/recreated"] {
            let inner = small_app().await;
            let live: Store = std::sync::Arc::new(Becomes {
                inner: inner.clone(),
                marker,
            });
            let refused = restore_actor(&live, None, &[]).await.unwrap_err();
            let said = format!("{refused:#}");
            assert!(said.contains("Nothing was asked for"), "{marker}: {said}");
            let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(inner, "");
            let left = keys.list_keys("state/t/a/restores/").await.unwrap();
            assert_eq!(left, [], "{marker}");
        }
    }

    /// The upgrade floor of `t/a`, which was never encrypted.
    async fn with_floor(live: &Store) {
        use object_store::ObjectStoreExt as _;
        let at = object_store::path::Path::from("formats/t/a/floor");
        let floor = b"wasmkeep-floor 1\n0.19\n".to_vec();
        live.put(&at, floor.into()).await.unwrap();
    }

    /// Reads under `state-keys/` are denied.
    #[derive(Debug)]
    struct Denied(Store);

    impl std::fmt::Display for Denied {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Denied")
        }
    }

    fn denied() -> object_store::Error {
        object_store::Error::PermissionDenied {
            path: "state-keys".into(),
            source: "403".into(),
        }
    }

    type Stream<T> = futures_util::stream::BoxStream<'static, object_store::Result<T>>;

    #[async_trait::async_trait]
    impl object_store::ObjectStore for Denied {
        async fn put_opts(
            &self,
            at: &object_store::path::Path,
            payload: object_store::PutPayload,
            options: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.0.put_opts(at, payload, options).await
        }
        async fn put_multipart_opts(
            &self,
            at: &object_store::path::Path,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(at, options).await
        }
        async fn get_opts(
            &self,
            at: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if at.as_ref().contains("state-keys/") {
                return Err(denied());
            }
            self.0.get_opts(at, options).await
        }
        fn delete_stream(
            &self,
            all: Stream<object_store::path::Path>,
        ) -> Stream<object_store::path::Path> {
            self.0.delete_stream(all)
        }
        fn list(
            &self,
            under: Option<&object_store::path::Path>,
        ) -> Stream<object_store::ObjectMeta> {
            use futures_util::StreamExt as _;
            if under.is_some_and(|at| at.as_ref().contains("state-keys")) {
                return futures_util::stream::iter([Err(denied())]).boxed();
            }
            self.0.list(under)
        }
        async fn list_with_delimiter(
            &self,
            under: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.0.list_with_delimiter(under).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    /// Credentials that may not read whether the app is encrypted: nothing is
    /// staged for one that is, wherever the actor comes from; an app that never was
    /// goes on as before, with a secrets key given or not, but takes no actor of an
    /// encrypted run.
    #[tokio::test]
    async fn without_the_right_to_check_only_a_plain_app_is_restored_into() {
        use wasmkeep_server::state_keys::Use;
        let dir = tempfile::tempdir().unwrap();
        let (key, file) = sealed_app::secrets_key(dir.path(), "key");
        let given = ["--secrets-key", file.to_str().unwrap()];
        let root = StateRoot::new("", "t", "a");
        let [plain, sealed]: [Store; 2] =
            [(); 2].map(|()| std::sync::Arc::new(object_store::memory::InMemory::new()) as Store);
        let encrypted = small_app().await;
        back_up(&encrypted, &plain, None).await;
        sealed_app::seal_app(&encrypted, &root, &key, Use::SealedOnly).await;
        back_up(&encrypted, &sealed, Some(&file)).await;
        for secrets in [&[][..], &given] {
            let hidden: Store = std::sync::Arc::new(Denied(encrypted.clone()));
            for from in [Some(&plain), None] {
                let refused = restore_actor(&hidden, from, secrets).await.unwrap_err();
                let refused = format!("{refused:#}");
                assert!(refused.contains("is encrypted in the bucket"), "{refused}");
                assert!(refused.contains("s3:ListBucket"), "{refused}");
                assert!(staged(&encrypted).await.is_empty());
            }
            for from in [Some(&plain), None] {
                let live = small_app().await;
                let hidden: Store = std::sync::Arc::new(Denied(live.clone()));
                restore_actor(&hidden, from, secrets).await.unwrap();
                let filed = staged(&live).await;
                assert_eq!(filed.len(), 1);
                assert!(wasmkeep_storage::ltx::decode(&filed[0].1).is_ok());
            }
        }
        let live = small_app().await;
        let hidden: Store = std::sync::Arc::new(Denied(live.clone()));
        let refused = restore_actor(&hidden, Some(&sealed), &given).await;
        let refused = format!("{:#}", refused.unwrap_err());
        assert!(refused.contains("is encrypted in backup"), "{refused}");
        assert!(refused.contains("s3:ListBucket"), "{refused}");
        assert!(staged(&live).await.is_empty());
    }

    /// Finalized above this `wasmkeep`, as an app that a later release encrypted is,
    /// or an app too old to be taken over: nothing is staged.
    #[tokio::test]
    async fn nothing_is_staged_below_the_upgrade_floor() {
        use object_store::ObjectStoreExt as _;
        use wasmkeep_cluster::app_format::floor;
        let live = small_app().await;
        let next = wasmkeep_cluster::upgrade::this_minor().unwrap().next();
        let at = object_store::path::Path::from("formats/t/a/floor");
        live.put(&at, floor::encode(next).into()).await.unwrap();
        let refused = restore_actor(&live, None, &[]).await.unwrap_err();
        let refused = refused.to_string();
        assert!(refused.contains("older than the cluster"), "{refused}");
        assert!(staged(&live).await.is_empty());
        live.delete(&at).await.unwrap();
        let refused = restore_actor(&live, None, &[]).await.unwrap_err();
        let refused = refused.to_string();
        assert!(refused.contains("from 0.19 on"), "{refused}");
        assert!(staged(&live).await.is_empty());
    }

    /// Whatever nothing certifies is not written back (ADR 0068): of a run without the
    /// operator's word, of the live history not at all.
    #[tokio::test]
    async fn a_provisional_actor_is_not_restored_without_a_word() {
        use object_store::{ObjectStoreExt as _, path::Path};
        use wasmkeep_cluster::app_format::{ENABLED_BODY, floor};
        let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        // An app that goes by its records, with an actor that has none.
        let source = small_app().await;
        for (at, body) in [
            ("formats/t/a/floor", floor::encode(release)),
            ("formats/t/a/recorded-head", ENABLED_BODY.to_vec()),
        ] {
            source.put(&Path::from(at), body.into()).await.unwrap();
        }
        let archive: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
        back_up(&source, &archive, None).await;
        let live = small_app().await;
        let refused = restore_actor(&live, Some(&archive), &[]).await;
        let refused = refused.unwrap_err().to_string();
        for part in ["c/n is provisional in backup", "--accept-provisional"] {
            assert!(refused.contains(part), "{part}: {refused}");
        }
        assert!(staged(&live).await.is_empty());
        let accepted = restore_actor(&live, Some(&archive), &["--accept-provisional"]).await;
        accepted.unwrap();
        assert_eq!(staged(&live).await.len(), 1);
        // An older `wasmkeep` does nothing in an app that is finalized above it.
        if wasmkeep_cluster::upgrade::this_minor().unwrap() >= release {
            let refused = restore_actor(&source, None, &[]).await.unwrap_err();
            let refused = refused.to_string();
            let because = "is provisional: the actor has no ownership record";
            assert!(refused.contains(because), "{refused}");
            assert!(staged(&source).await.is_empty());

            // Its record says where its history ends: the request says what was read, for
            // the node to find in the history that it has.
            let x = wasmkeep_runtime::ActorAddress::new("t", "c", "n").unwrap();
            let (root, dir) = (StateRoot::new("", "t", "a"), tempfile::tempdir().unwrap());
            let out = dir.path().join("n.db");
            let read = history::export_raw(&source, &root, &x, Point::Head, &out, 1 << 30);
            let read = read.await.unwrap();
            let own = wasmkeep_cluster::node_lease::OwnerRecord {
                holder: None,
                generation: read.position.generation,
                recorded: Some(wasmkeep_cluster::recorded_head::RecordedHead::UNKNOWN),
            };
            let owner = Path::from("state/t/a/owners/c/n");
            source.put(&owner, own.encode().into()).await.unwrap();
            restore_actor(&source, None, &[]).await.unwrap();
            let origin = async |of: &Store| {
                let filed = requests(of).await.remove(0);
                wasmkeep_cluster::actor_restore::Request::decode(&filed)
                    .unwrap()
                    .origin
            };
            let from = origin(&source).await.unwrap();
            assert_eq!(from.end, read.position);
            assert_eq!(from.checksum, read.raw_checksum);
            // Of an archive it says none.
            assert_eq!(origin(&live).await, None);
        }
    }

    /// What is staged for an app that is encrypted is encrypted, under its
    /// current data key and as the object it is, from a run that is or from one
    /// that is not, and from its own history. Without the key nothing is
    /// staged; and nothing of an encrypted run goes, in the clear, into an app
    /// that is not encrypted.
    #[tokio::test]
    async fn an_actor_of_an_encrypted_app_is_staged_encrypted() {
        use wasmkeep_server::sealed::{Accept, ObjectName, Opened, open};
        use wasmkeep_server::state_keys::Use;
        let root = StateRoot::new("", "t", "a");
        let dir = tempfile::tempdir().unwrap();
        let (key, file) = sealed_app::secrets_key(dir.path(), "key");
        let (_, other) = sealed_app::secrets_key(dir.path(), "other");
        let [file, other] = [&file, &other].map(|file| file.to_str().unwrap());
        let live = small_app().await;
        let [plain, sealed]: [Store; 2] =
            [(); 2].map(|()| std::sync::Arc::new(object_store::memory::InMemory::new()) as Store);
        back_up(&live, &plain, None).await;
        let keys = sealed_app::seal_app(&live, &root, &key, Use::SealedOnly).await;
        back_up(&live, &sealed, Some(std::path::Path::new(file))).await;
        // Later than the run: what is staged is under the newer key.
        let own = std::slice::from_ref(&key);
        keys.rotate(own, 0).await.unwrap();

        for archive in [Some(&plain), Some(&sealed), None] {
            for (given, word) in [
                (&[][..], "none was given"),
                (&["--secrets-key", other], "not with"),
            ] {
                let refused = restore_actor(&live, archive, given).await.unwrap_err();
                let refused = format!("{refused:#}");
                assert!(
                    refused.contains(word) && refused.contains(key.id()),
                    "{refused}"
                );
                assert!(staged(&live).await.is_empty());
            }
            restore_actor(&live, archive, &["--secrets-key", file])
                .await
                .unwrap();
            let filed = staged(&live).await;
            let [(tail, object, size)] = filed.as_slice() else {
                panic!("{} staged", filed.len())
            };
            assert_eq!(object.len() as u64, *size);
            let current = keys.read(own, 1).await.unwrap();
            let name = ObjectName::staged(&root, tail);
            let only = Accept::SealedOnly;
            let opened = open([&current], &name, object.clone(), LARGEST, only);
            let Opened::Sealed { number: 1, ltx } = opened.unwrap() else {
                panic!("under another key")
            };
            assert!(wasmkeep_storage::ltx::decode(&ltx).is_ok());
            // As no other object.
            let name = ObjectName::staged(&root, &tail.replace("/6e/", "/6f/"));
            assert!(open([&current], &name, object.clone(), LARGEST, only).is_err());
            let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(live.clone(), "");
            let request = tail.strip_suffix(".ltx").unwrap();
            for tail in [request, tail] {
                bucket
                    .delete(&format!("state/t/a/restores/{tail}"))
                    .await
                    .unwrap();
            }
        }

        let clear = small_app().await;
        let refused = restore_actor(&clear, Some(&sealed), &["--secrets-key", file]).await;
        let refused = format!("{:#}", refused.unwrap_err());
        assert!(refused.contains("in the clear"), "{refused}");
        assert!(staged(&clear).await.is_empty());
        // From one that is not, as before.
        restore_actor(&clear, Some(&plain), &[]).await.unwrap();
        let filed = staged(&clear).await;
        assert!(wasmkeep_storage::ltx::decode(&filed[0].1).is_ok());
    }

    /// Writes an actor of one transaction, `class/name`, made by `sql`, into `t/a`.
    async fn put_actor(live: &Store, class: &str, name: &str, sql: &[&str], restored: bool) {
        use object_store::{ObjectStoreExt as _, path::Path};
        with_floor(live).await;
        let temp = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(temp.path());
        let storage = wasmkeep_storage::Storage::new(config, state);
        let mut db = storage.open(class, name).unwrap();
        for sql in sql {
            db.exec(sql, &[]).unwrap();
        }
        if restored {
            let mark = wasmkeep_cluster::incarnation::RESTORE_MARK;
            db.set_meta(mark, "5 an-old-restore").unwrap();
        }
        db.start_capture().unwrap();
        let ltx = db.snapshot().unwrap().to_ltx(1, 1, 1).unwrap();
        let file = "snapshot/0000000000000001-0000000000000001.ltx";
        let key = Path::from(format!("state/t/a/actors/{class}/{name}/{file}"));
        live.put(&key, ltx.into()).await.unwrap();
    }

    #[test]
    fn scheduler_history_can_be_listed_and_deleted_by_address() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let live = rt.block_on(small_app());
        rt.block_on(put_actor(
            &live,
            "_jobs",
            "digest",
            &["CREATE TABLE scheduler(id INTEGER)"],
            false,
        ));
        let folder = "state/t/a/actors/_jobs/";
        let listing = rt
            .block_on(history::list_with_delimiter(
                &live,
                &object_store::path::Path::from(folder),
            ))
            .unwrap();
        let prefixes = listing.common_prefixes.iter().map(|key| format!("{key}/"));
        assert_eq!(
            crate::actor_list::names_in(folder, prefixes).unwrap(),
            ["digest"]
        );

        let crate::Command::Actor(crate::ActorCommand::Delete(args)) = crate::Cli::parse_from([
            "wasmkeep",
            "actor",
            "delete",
            "_jobs/digest",
            "--app",
            "t/a",
            "--bucket",
            "s3://b",
            "--no-wait",
        ])
        .command
        else {
            unreachable!()
        };
        crate::actor_delete_on(
            &args,
            || Ok((live.clone(), String::new())),
            std::time::Duration::ZERO,
        )
        .unwrap();
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(live, "");
        assert!(
            !rt.block_on(keys.list_keys("state/t/a/deletes/_jobs/646967657374/"))
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn scheduler_history_cannot_run_ahead_of_the_deploy() {
        for seq in [1, 2] {
            let live = small_app().await;
            put_actor(&live, "_jobs", "digest", &[
                "CREATE TABLE scheduler(id INTEGER PRIMARY KEY, form INTEGER, app TEXT, seq TEXT, encoding INTEGER, digest BLOB)",
                &format!("INSERT INTO scheduler VALUES(1,1,'a','{seq}',2,X'')")
            ],false).await;
            let archive: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
            back_up(&live, &archive, None).await;
            let result = restore_part(
                &live,
                Some(&archive),
                ("_jobs", "digest"),
                (Point::Head, None),
                &[],
            )
            .await;
            if seq == 1 {
                result.unwrap();
                assert!(staged(&live).await[0].0.starts_with("_jobs/646967657374/"));
            } else {
                let err = result.unwrap_err();
                assert!(format!("{err:#}").contains("sequence 2"), "{err:#}");
                assert!(staged(&live).await.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn scheduler_same_sequence_identity_is_refused_before_staging() {
        let live = small_app().await;
        put_actor(&live, "_jobs", "digest", &[
            "CREATE TABLE scheduler(id INTEGER PRIMARY KEY, form INTEGER, app TEXT, seq TEXT, encoding INTEGER, digest BLOB)",
            "INSERT INTO scheduler VALUES(1,1,'a','1',2,zeroblob(32))"
        ], false).await;
        let archive: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
        back_up(&live, &archive, None).await;
        let error = restore_part(
            &live,
            Some(&archive),
            ("_jobs", "digest"),
            (Point::Head, None),
            &[],
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("same sequence"), "{error:#}");
        assert!(staged(&live).await.is_empty());
    }

    /// The rules for a restore are followed.
    const LIFE: [&str; 2] = [
        "CREATE TABLE wasmkeep_shard_life (id INTEGER PRIMARY KEY, own TEXT)",
        "INSERT INTO wasmkeep_shard_life VALUES (1, 'a.0')",
    ];
    const SHARD: [&str; 4] = [
        LIFE[0],
        LIFE[1],
        "CREATE TABLE wasmkeep_shard_meta (id INTEGER PRIMARY KEY, ended INTEGER)",
        "INSERT INTO wasmkeep_shard_meta VALUES (1, 0)",
    ];

    /// `actor restore kv/users.0`, with `more`.
    async fn restore_shard(
        live: &Store,
        archive: Option<&Store>,
        at: (Point, Option<SegmentId>),
        more: &[&str],
    ) -> anyhow::Result<()> {
        restore_part(live, archive, ("kv", "users.0"), at, more).await
    }
    /// `actor restore` of an actor of the map, with `more`.
    async fn restore_part(
        live: &Store,
        archive: Option<&Store>,
        (class, name): (&str, &str),
        (point, if_head): (Point, Option<SegmentId>),
        more: &[&str],
    ) -> anyhow::Result<()> {
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            args: RestoreArgs,
        }
        let actor = format!("{class}/{name}");
        let args = ["restore", &actor, "--bucket", "s3://live", "--no-wait"];
        let cli = Cli::parse_from([&args[..], more].concat());
        let archive = archive.map(|store| wasmkeep_cli::backup::ActorArchive {
            store: store.clone(),
            prefix: String::new(),
            settle: wasmkeep_server::settle::Settle::new(),
        });
        let [t, a, c, n] = ["t", "a", class, name].map(String::from);
        let (live, none) = (live.clone(), String::new());
        execute(&cli.args, archive, live, none, t, a, c, n, point, if_head).await
    }

    /// `--at` a time after the backup puts back what the backup has. A shard that
    /// was itself put back once has no number of its last change, so only the time
    /// tells that a merge has moved its rows since the backup.
    #[tokio::test]
    async fn a_time_after_the_backup_is_judged_as_the_backup() {
        for restored in [false, true] {
            let live = small_app().await;
            put_actor(&live, "kv", "users.0", &SHARD, restored).await;
            let archive: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
            back_up(&live, &archive, None).await;
            // A split and a merge that gives the rows back, both after the backup.
            let now = restore_guard::now_ms();
            let rows = [(1, 0, 1, 100_000), (2, 1, 0, 200_000)].map(|(op, from, to, at)| {
                let (begun, ended) = (now + at, now + at + 1_000);
                format!(
                    "INSERT INTO wasmkeep_shard_grants VALUES ({op}, {op}, {begun}, {ended}, \
                     'kv/users.{from}', 'kv/users.{to}', x'00', {op}, NULL)"
                )
            });
            let keeper = [
                LIFE[0],
                LIFE[1],
                "CREATE TABLE wasmkeep_shard_keeper (id INTEGER PRIMARY KEY, current INTEGER, \
                 next_op INTEGER, directory TEXT)",
                "INSERT INTO wasmkeep_shard_keeper VALUES (1, NULL, 3, 'directory/shard:users')",
                "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, \
                 begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, \
                 version INTEGER, answer BLOB)",
                &rows[0],
                &rows[1],
            ];
            put_actor(&live, "kv", "users", &keeper, false).await;
            let (from, lost) = (["--from", "s3://archive"], "--accept-lost-writes");
            // Quiet, and after the merge.
            let after = Point::At(now + 400_000);
            for point in [Point::Head, after] {
                let more = [from[0], from[1], lost];
                let refused = restore_shard(&live, Some(&archive), (point, None), &more).await;
                assert!(refused.is_err(), "restored before: {restored}, {point:?}");
                let refused = refused.unwrap_err().to_string();
                let says = "in which this shard took rows from kv/users.1";
                assert!(refused.contains(says), "{refused}");
                assert!(staged(&live).await.is_empty());
            }
            let more = [from[0], from[1], lost, "--accept-old-rows"];
            let accepted = restore_shard(&live, Some(&archive), (after, None), &more).await;
            accepted.unwrap();
            assert_eq!(staged(&live).await.len(), 1);
        }
    }

    /// Where nobody can say whether a shard's rows have moved, putting its last
    /// state back is let through, since that loses nothing. The request then says
    /// so: a node does not carry it out over what was written since.
    #[tokio::test]
    async fn the_last_state_is_put_back_only_while_it_is_the_last() {
        let live = small_app().await;
        // Of its keeper's list only a request that was refused is left.
        put_actor(&live, "kv", "users.0", &SHARD, false).await;
        let keeper = [
            LIFE[0],
            LIFE[1],
            "CREATE TABLE wasmkeep_shard_keeper (id INTEGER PRIMARY KEY, current INTEGER)",
            "INSERT INTO wasmkeep_shard_keeper VALUES (1, NULL)",
            "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, \
             begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, \
             version INTEGER, answer BLOB)",
            "INSERT INTO wasmkeep_shard_grants (seq, begun) VALUES (5, 1000000)",
        ];
        put_actor(&live, "kv", "users", &keeper, false).await;
        let head = |generation| SegmentId {
            generation,
            txid: 1,
        };
        let asked = async || {
            let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(live.clone(), "");
            let mut found = Vec::new();
            for (key, _) in keys.list_keys("state/t/a/restores/").await.unwrap() {
                let body = keys.get_body(&key).await.unwrap().unwrap();
                if !key.ends_with(".ltx") {
                    let request = wasmkeep_cluster::actor_restore::Request::decode(&body);
                    found.push(request.unwrap().if_head);
                }
                keys.delete(&key).await.unwrap();
            }
            found
        };
        let more = ["--txid", "1", "--accept-lost-writes"];
        for if_head in [None, Some(head(1))] {
            let at = (Point::Txid(1), if_head);
            restore_shard(&live, None, at, &more).await.unwrap();
            assert_eq!(asked().await, [Some(head(1))]);
        }
        // Another condition than the one it is let through on.
        let at = (Point::Txid(1), Some(head(2)));
        let refused = restore_shard(&live, None, at, &more).await;
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("--if-head"), "{refused}");
        assert_eq!(asked().await, []);
        // Accepted: what is there then is replaced, as without a map.
        let more = [&more[..], &["--accept-old-rows"]].concat();
        let at = (Point::Txid(1), None);
        restore_shard(&live, None, at, &more).await.unwrap();
        assert_eq!(asked().await, [None]);
    }

    /// A shard goes back alone only where the rules for that are followed, by it and by
    /// its keeper as they are now, or where the operator accepts what follows.
    #[tokio::test]
    async fn a_map_that_does_not_know_the_rules_is_asked_about() {
        let keeper = [
            "CREATE TABLE wasmkeep_shard_keeper (id INTEGER PRIMARY KEY, current INTEGER)",
            "INSERT INTO wasmkeep_shard_keeper VALUES (1, NULL)",
        ];
        for (of_shard, of_keeper, said) in [
            (true, true, None),
            (false, true, Some("kv/users.0 is not known to follow")),
            (true, false, Some("kv/users is not known to follow")),
            (
                false,
                false,
                Some("kv/users.0 and kv/users are not known to follow"),
            ),
        ] {
            let live = small_app().await;
            let with = |sql: &[&'static str], knows: bool| {
                let more = if knows { &LIFE[..] } else { &[] };
                [sql, more].concat()
            };
            put_actor(&live, "kv", "users.0", &with(&SHARD[2..], of_shard), false).await;
            put_actor(&live, "kv", "users", &with(&keeper, of_keeper), false).await;
            let at = (Point::Txid(1), None);
            let refused = restore_shard(&live, None, at, &["--txid", "1"]).await;
            // It is not held either.
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains("not known to be held"), "{refused}");
            match said {
                None => assert!(!refused.contains("the rules"), "{refused}"),
                Some(said) => {
                    for says in [said, "TypeScript", "Admin::check once"] {
                        assert!(refused.contains(says), "{refused}");
                    }
                }
            }
            assert!(staged(&live).await.is_empty());
            // What accepts that does not accept a hold that is missing.
            let (lost, old) = ("--accept-lost-writes", "--accept-old-rows");
            let refused = restore_shard(&live, None, at, &["--txid", "1", old]).await;
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains("not known to be held"), "{refused}");
            assert!(!refused.contains("TypeScript"), "{refused}");
            // Nor the other way round.
            if let Some(said) = said {
                let refused = restore_shard(&live, None, at, &["--txid", "1", lost]).await;
                let refused = refused.unwrap_err().to_string();
                assert!(refused.contains(said), "{refused}");
                assert!(!refused.contains("not known to be held"), "{refused}");
            }
            assert!(staged(&live).await.is_empty());
            let more = ["--txid", "1", lost, old];
            restore_shard(&live, None, at, &more).await.unwrap();
            assert_eq!(staged(&live).await.len(), 1);
        }
    }

    /// The directory put back to before a split is older than its shards: refused.
    /// Put back all the same, it goes forward to after the split with no acceptance,
    /// as `check` and `repair` say to do.
    #[tokio::test]
    async fn a_directory_goes_forward_and_not_back() {
        use object_store::{ObjectStoreExt as _, path::Path};
        let live = small_app().await;
        // A split from second 1000 to 1001.
        let keeper = [
            LIFE[0],
            LIFE[1],
            "CREATE TABLE wasmkeep_shard_keeper (id INTEGER PRIMARY KEY, current INTEGER, \
             next_op INTEGER, directory TEXT)",
            "INSERT INTO wasmkeep_shard_keeper VALUES (1, NULL, 2, 'directory/shard:users')",
            "CREATE TABLE wasmkeep_shard_grants (seq INTEGER PRIMARY KEY, op INTEGER, \
             begun INTEGER, ended INTEGER, caller TEXT, target TEXT, change BLOB, \
             version INTEGER, answer BLOB)",
            "INSERT INTO wasmkeep_shard_grants VALUES (1, 1, 1000000, 1001000, 'kv/users.0', \
             'kv/users.1', x'00', 2, NULL)",
        ];
        put_actor(&live, "kv", "users", &keeper, false).await;
        let temp = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(temp.path());
        let storage = wasmkeep_storage::Storage::new(config, state);
        let mut db = storage.open("directory", "shard:users").unwrap();
        for sql in [
            "CREATE TABLE wasmkeep_directory_map (id INTEGER PRIMARY KEY, owner TEXT, \
             version INTEGER)",
            "INSERT INTO wasmkeep_directory_map VALUES (1, 'kv/users', 1)",
            "CREATE TABLE wasmkeep_directory_note (id INTEGER PRIMARY KEY)",
            "CREATE TABLE wasmkeep_directory_entries (lo BLOB PRIMARY KEY, target TEXT)",
            "INSERT INTO wasmkeep_directory_entries VALUES (x'00', 'kv/users.0')",
        ] {
            db.exec(sql, &[]).unwrap();
        }
        db.start_capture().unwrap();
        let folder = wasmkeep_server::history_folder(
            &StateRoot::new("", "t", "a"),
            "directory",
            "shard:users",
        )
        .trim_end_matches('/')
        .to_owned();
        let put = async |file: &str, ltx: Vec<u8>| {
            let key = Path::from(format!("{folder}/{file}.ltx"));
            live.put(&key, ltx.into()).await.unwrap();
        };
        let first = db.snapshot().unwrap().to_ltx(1, 1, 500_000).unwrap();
        put("snapshot/0000000000000001-0000000000000001", first).await;
        // The split, then what a restore to before it leaves.
        for (txid, sql, at) in [
            (
                2,
                "UPDATE wasmkeep_directory_map SET version = 2",
                1_000_500,
            ),
            (
                3,
                "UPDATE wasmkeep_directory_map SET version = 1",
                5_000_000,
            ),
        ] {
            db.exec(sql, &[]).unwrap();
            let changes = db.take_changes().unwrap().unwrap();
            let file = format!("wal/{txid:016x}-0000000000000001-0000000000000001");
            put(&file, changes.to_ltx(txid, txid, at).unwrap()).await;
        }
        let lost = "--accept-lost-writes";
        let restore = async |seconds: i64, more: &[&str]| {
            let at = (Point::At(seconds * 1_000), None);
            let directory = ("directory", "shard:users");
            restore_part(&live, None, directory, at, more).await
        };
        let refused = restore(900, &[lost]).await.unwrap_err().to_string();
        for says in [
            "gave rows of kv/users.0 to kv/users.1",
            "healthy ranges out of service",
            "--at 1970-01-01T00:17:12Z is after it, and loses nothing",
        ] {
            assert!(refused.contains(says), "{refused}");
        }
        assert!(staged(&live).await.is_empty());
        restore(1_032, &[lost]).await.unwrap();
        assert_eq!(staged(&live).await.len(), 1);
        restore(900, &[lost, "--accept-old-rows"]).await.unwrap();
        assert_eq!(staged(&live).await.len(), 2);
        // The keeper may go back.
        let at = (Point::Txid(1), None);
        let keeper = restore_part(&live, None, ("kv", "users"), at, &[lost]).await;
        keeper.unwrap();
        assert_eq!(staged(&live).await.len(), 3);
    }

    /// A bucket in which no node can be told of a request.
    #[derive(Debug)]
    struct Untold(Store);
    impl std::fmt::Display for Untold {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bucket that takes no announcement")
        }
    }
    #[async_trait::async_trait]
    impl object_store::ObjectStore for Untold {
        async fn put_opts(
            &self,
            at: &object_store::path::Path,
            body: object_store::PutPayload,
            options: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if at.as_ref() == control::CHANGED {
                return Err(denied());
            }
            self.0.put_opts(at, body, options).await
        }
        async fn put_multipart_opts(
            &self,
            at: &object_store::path::Path,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(at, options).await
        }
        async fn get_opts(
            &self,
            at: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.0.get_opts(at, options).await
        }
        fn delete_stream(
            &self,
            all: Stream<object_store::path::Path>,
        ) -> Stream<object_store::path::Path> {
            self.0.delete_stream(all)
        }
        fn list(
            &self,
            under: Option<&object_store::path::Path>,
        ) -> Stream<object_store::ObjectMeta> {
            self.0.list(under)
        }
        async fn list_with_delimiter(
            &self,
            under: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.0.list_with_delimiter(under).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    /// A request that is in the bucket may be carried out, whatever fails after:
    /// it stays whole, and the operator gets its number, not a reason to ask again.
    #[tokio::test]
    async fn a_request_that_may_be_there_is_named_and_kept() {
        let live = small_app().await;
        let untold: Store = std::sync::Arc::new(Untold(live.clone()));
        let failed = restore_actor(&untold, None, &[]).await.unwrap_err();
        let failed = format!("{failed:#}");
        let kept = staged(&live).await;
        let [(tail, object, size)] = kept.as_slice() else {
            panic!("{} kept: {failed}", kept.len())
        };
        assert_eq!(object.len() as u64, *size);
        let id = tail.strip_suffix(".ltx").unwrap();
        let id = id.rsplit_once('/').unwrap().1;
        assert!(failed.contains(&format!("--resume {id}")), "{failed}");
        // Not as it was given: with --app that would be another actor.
        assert!(failed.contains("restore c/n --app t/a "), "{failed}");
        assert!(failed.contains("announcing restore failed"), "{failed}");
    }

    /// The time the command waits by default leaves room for the wait of an
    /// owner on 0.19 (41 s), for the listing that finds the last node (ten
    /// periods), and for the restore.
    #[test]
    fn the_default_wait_outlasts_the_owners_own() {
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            args: RestoreArgs,
        }
        let cli = Cli::parse_from(["restore", "c/n", "--bucket", "s3://b", "--txid", "1"]);
        let owner = std::time::Duration::from_secs(41);
        let listing = wasmkeep_server::DEFAULT_HEARTBEAT * 10;
        assert!(cli.args.wait >= (owner + listing).as_secs() + 30);
        assert!(super::WAITING.contains(&format!("{} seconds", owner.as_secs())));
        assert!(answers_again().contains("about 31 seconds"));
        assert!(answered_again().contains("may already do so again"));
    }

    #[tokio::test]
    async fn actor_restore_cli_stages_verified_wal_before_announcing() {
        use object_store::{ObjectStoreExt as _, path::Path};
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        with_floor(&store).await;
        let temp = tempfile::tempdir().unwrap();
        let storage = wasmkeep_storage::Storage::new(
            wasmkeep_storage::StorageConfig::new(temp.path()),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            },
        );
        let mut db = storage.open("c", "n").unwrap();
        db.exec("CREATE TABLE data (n INTEGER)", &[]).unwrap();
        db.exec("INSERT INTO data VALUES (42)", &[]).unwrap();
        db.start_capture().unwrap();
        let bytes = db.snapshot().unwrap().to_ltx(1, 1, 1).unwrap();
        store
            .put(
                &Path::from("state/t/a/actors/c/n/snapshot/0000000000000001-0000000000000001.ltx"),
                bytes.into(),
            )
            .await
            .unwrap();
        let args = RestoreArgs {
            accept_provisional: false,
            record: Default::default(),
            resume: None,
            actor: "c/n".into(),
            app: Some(("t".into(), "a".into())),
            bucket: "s3://test".into(),
            txid: Some(1),
            at: None,
            from: None,
            from_env: None,
            run: None,
            if_head: None,
            wait: 0,
            no_wait: true,
            accept_lost_writes: false,
            accept_old_rows: false,
            secrets: Default::default(),
            from_secrets: Vec::new(),
        };
        // What a node of before 0.18 left holds nothing up: it cannot start.
        let old = Path::from("nodes/old");
        store.put(&old, b"wasmkeep-node 3\nreleased test\n0\nold\nhttp://old\n0.17.6\nt/a\n\n\nserving\n\ntake ends restore\n".to_vec().into()).await.unwrap();
        execute(
            &args,
            None,
            store.clone(),
            String::new(),
            "t".into(),
            "a".into(),
            "c".into(),
            "n".into(),
            Point::Head,
            None,
        )
        .await
        .unwrap();
        let keys =
            wasmkeep_cluster::object_store::ObjectStoreBucket::new(store.clone(), String::new());
        let listed = keys.list_keys("state/t/a/restores/").await.unwrap();
        let (control, _) = control::parse(&listed, 0);
        assert_eq!(control.restores.len(), 1);
        let key = control.restores[0].key();
        let request = wasmkeep_cluster::actor_restore::Request::decode(
            &keys.get_body(&key).await.unwrap().unwrap(),
        )
        .unwrap();
        let bytes = keys.get_body(&format!("{key}.ltx")).await.unwrap().unwrap();
        assert_eq!(request.size, bytes.len() as u64);
        let file = wasmkeep_storage::ltx::decode(&bytes).unwrap();
        assert_eq!(file.trailer.post_apply_checksum, request.checksum);
        assert_eq!(&file.pages[0].1[18..20], &[2, 2]);
        assert!(keys.get_body(control::CHANGED).await.unwrap().is_some());
        assert!(request.source.starts_with("live "));
    }

    /// Put back to before the map knew it, a shard's staged database has
    /// none of the shard tables: its latest state says what it is. When that
    /// cannot be read, the restore, which may be the way to mend it, goes on only
    /// once the operator accepts both losses.
    #[tokio::test]
    async fn a_shard_put_back_to_before_its_map_is_known_by_its_latest_state() {
        // Its staged database holds none of the tables, or one of the app's
        // own that bears such a name.
        for own in ["data", "wasmkeep_shard_keeper"] {
            put_back_to_before_its_map(own).await;
        }
    }
    async fn put_back_to_before_its_map(own: &str) {
        use object_store::{ObjectStoreExt as _, path::Path};
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        with_floor(&store).await;
        let temp = tempfile::tempdir().unwrap();
        let state = wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        };
        let config = wasmkeep_storage::StorageConfig::new(temp.path());
        let mut db = wasmkeep_storage::Storage::new(config, state)
            .open("kv", "users.1")
            .unwrap();
        let put = async |file: &str, bytes: Vec<u8>| {
            let key = Path::from(format!("state/t/a/actors/kv/users.1/{file}.ltx"));
            store.put(&key, bytes.into()).await.unwrap();
        };
        db.exec(&format!("CREATE TABLE {own} (n INTEGER)"), &[])
            .unwrap();
        db.start_capture().unwrap();
        let first = db.snapshot().unwrap().to_ltx(1, 1, 1).unwrap();
        put("snapshot/0000000000000001-0000000000000001", first).await;
        let table = "CREATE TABLE wasmkeep_shard_meta (id INTEGER PRIMARY KEY)";
        let row = "INSERT INTO wasmkeep_shard_meta VALUES (1)";
        db.exec(table, &[]).unwrap();
        db.exec(row, &[]).unwrap();
        // A change runs now, not at the moment asked for.
        let change = "CREATE TABLE wasmkeep_shard_change (id INTEGER PRIMARY KEY)";
        db.exec(change, &[]).unwrap();
        db.exec("INSERT INTO wasmkeep_shard_change VALUES (1)", &[])
            .unwrap();
        let second = db.take_changes().unwrap().unwrap();
        let second_file = "wal/0000000000000002-0000000000000001-0000000000000001";
        put(second_file, second.to_ltx(2, 2, 2).unwrap()).await;
        let mut args = RestoreArgs {
            accept_provisional: false,
            record: Default::default(),
            resume: None,
            actor: "kv/users.1".into(),
            app: Some(("t".into(), "a".into())),
            bucket: "s3://test".into(),
            txid: Some(1),
            at: None,
            from: None,
            from_env: None,
            run: None,
            if_head: None,
            wait: 0,
            no_wait: true,
            accept_lost_writes: false,
            accept_old_rows: false,
            secrets: Default::default(),
            from_secrets: Vec::new(),
        };
        let restore = async |args: &RestoreArgs| {
            let (kv, name) = ("kv".into(), "users.1".into());
            let (t, a, none) = ("t".into(), "a".into(), String::new());
            let point = Point::Txid(1);
            execute(args, None, store.clone(), none, t, a, kv, name, point, None).await
        };
        let keys =
            wasmkeep_cluster::object_store::ObjectStoreBucket::new(store.clone(), String::new());
        let requests = async || keys.list_keys("state/t/a/restores/").await.unwrap().len();
        let refused = restore(&args).await.unwrap_err().to_string();
        assert!(
            refused.contains("kv/users.1 is a shard of the sharded map users"),
            "{refused}"
        );
        assert!(!refused.contains("At the moment you chose"), "{refused}");
        assert_eq!(requests().await, 0);
        put(second_file, b"not a database".to_vec()).await;
        for (lost, old) in [(false, false), (true, false), (false, true)] {
            (args.accept_lost_writes, args.accept_old_rows) = (lost, old);
            let refused = restore(&args).await.unwrap_err().to_string();
            assert!(refused.contains("could not be told"), "{refused}");
            assert!(refused.contains("--accept-old-rows"), "{refused}");
            assert_eq!(requests().await, 0);
        }
        (args.accept_lost_writes, args.accept_old_rows) = (true, true);
        restore(&args).await.unwrap();
        assert!(requests().await > 0);
    }

    /// An app's own table can bear a name of the shards': the restore says
    /// that it could not check, and goes on, with no flag.
    #[tokio::test]
    async fn a_table_of_the_apps_own_is_no_error_of_the_restore() {
        use object_store::{ObjectStoreExt as _, path::Path};
        for name in ["wasmkeep_shard_keeper", "wasmkeep_directory_map"] {
            let store: std::sync::Arc<dyn object_store::ObjectStore> =
                std::sync::Arc::new(object_store::memory::InMemory::new());
            with_floor(&store).await;
            let temp = tempfile::tempdir().unwrap();
            let state = wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            };
            let config = wasmkeep_storage::StorageConfig::new(temp.path());
            let mut db = wasmkeep_storage::Storage::new(config, state)
                .open("notes", "a")
                .unwrap();
            db.exec(&format!("CREATE TABLE {name} (note TEXT)"), &[])
                .unwrap();
            db.start_capture().unwrap();
            let bytes = db.snapshot().unwrap().to_ltx(1, 1, 1).unwrap();
            let file = "state/t/a/actors/notes/a/snapshot/0000000000000001-0000000000000001.ltx";
            store.put(&Path::from(file), bytes.into()).await.unwrap();
            let args = RestoreArgs {
                accept_provisional: false,
                record: Default::default(),
                resume: None,
                actor: "notes/a".into(),
                app: Some(("t".into(), "a".into())),
                bucket: "s3://test".into(),
                txid: Some(1),
                at: None,
                from: None,
                from_env: None,
                run: None,
                if_head: None,
                wait: 0,
                no_wait: true,
                accept_lost_writes: false,
                accept_old_rows: false,
                secrets: Default::default(),
                from_secrets: Vec::new(),
            };
            let (t, a, none) = ("t".into(), "a".into(), String::new());
            let (class, actor) = ("notes".into(), "a".into());
            let point = Point::Txid(1);
            execute(
                &args,
                None,
                store.clone(),
                none,
                t,
                a,
                class,
                actor,
                point,
                None,
            )
            .await
            .unwrap();
            let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, String::new());
            let filed = keys.list_keys("state/t/a/restores/").await.unwrap();
            assert!(!filed.is_empty(), "{name}");
        }
    }

    #[tokio::test]
    async fn stable_id_actor_restore_timeout_finish_recreate_resume() {
        use object_store::{ObjectStoreExt as _, path::Path};
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let id = "0123456789abcdef";
        let key = "state/t/a/restores/c/6e/0123456789abcdef";
        store
            .put(&Path::from(key), b"request".to_vec().into())
            .await
            .unwrap();
        let args = RestoreArgs {
            accept_provisional: false,
            record: Default::default(),
            resume: Some(id.into()),
            actor: "c/n".into(),
            app: Some(("t".into(), "a".into())),
            bucket: "s3://b".into(),
            txid: None,
            at: None,
            from: None,
            from_env: None,
            run: None,
            if_head: None,
            wait: 0,
            no_wait: false,
            accept_lost_writes: false,
            accept_old_rows: false,
            secrets: Default::default(),
            from_secrets: Vec::new(),
        };
        let run = || {
            execute(
                &args,
                None,
                store.clone(),
                String::new(),
                "t".into(),
                "a".into(),
                "c".into(),
                "n".into(),
                Point::Head,
                None,
            )
        };
        // A request whose wait ended before the node publishes its outcome.
        assert!(run().await.is_ok());
        store
            .put(&Path::from(restore_state::key(key)), done("2:7").into())
            .await
            .unwrap();
        store.delete(&Path::from(key)).await.unwrap();
        let current = Path::from("state/t/a/actors/c/n/new-incarnation");
        store.put(&current, b"keep".to_vec().into()).await.unwrap();
        for _ in 0..2 {
            run().await.unwrap();
            assert_eq!(
                store.get(&current).await.unwrap().bytes().await.unwrap(),
                "keep"
            );
            assert!(store.get(&Path::from(key)).await.is_err());
            assert!(
                store
                    .get(&Path::from(restore_state::key(key)))
                    .await
                    .is_ok()
            );
        }
    }

    /// The state of a request that is done.
    fn done(said: &str) -> Vec<u8> {
        let (outcome, said) = ("done".into(), said.into());
        State::Ended { outcome, said }.encode()
    }

    /// The node's ending (`end_restore_request`: the outcome, then the
    /// request's deletion) landing between the command's outcome reads and
    /// its read of the request, as on a real bucket where each read is a
    /// round trip: a restore that is done must not read as dropped.
    #[tokio::test]
    async fn actor_restore_wait_sees_an_outcome_written_while_it_polls() {
        use wasmkeep_cluster::lease::BucketError;
        struct EndsDuringPoll {
            inner: wasmkeep_cluster::object_store::ObjectStoreBucket,
            request: String,
            ended: std::sync::atomic::AtomicBool,
        }
        impl EndsDuringPoll {
            async fn node_ends(&self) {
                if !self.ended.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    let state = restore_state::key(&self.request);
                    self.inner.put_body(&state, done("2:8")).await.unwrap();
                    self.inner.delete(&self.request).await.unwrap();
                }
            }
        }
        impl control::Keys for EndsDuringPoll {
            async fn list_keys(&self, prefix: &str) -> Result<Vec<(String, u64)>, BucketError> {
                self.inner.list_keys(prefix).await
            }
            async fn put_empty(&self, key: &str) -> Result<(), BucketError> {
                self.inner.put_empty(key).await
            }
            async fn put_body(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
                self.inner.put_body(key, body).await
            }
            async fn get_body(&self, key: &str) -> Result<Option<Vec<u8>>, BucketError> {
                // The node ends the request right after the command's
                // read of its state.
                let got = self.inner.get_body(key).await;
                if key.ends_with(restore_state::SUFFIX) {
                    self.node_ends().await;
                }
                got
            }
            async fn delete(&self, key: &str) -> Result<(), BucketError> {
                self.inner.delete(key).await
            }
        }
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let request = "state/t/a/restores/c/6e/0123456789abcdef".to_owned();
        let keys = EndsDuringPoll {
            inner: wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, String::new()),
            request: request.clone(),
            ended: Default::default(),
        };
        keys.put_body(&request, b"request".to_vec()).await.unwrap();
        let args = RestoreArgs {
            accept_provisional: false,
            record: Default::default(),
            resume: Some("0123456789abcdef".into()),
            actor: "c/n".into(),
            app: Some(("t".into(), "a".into())),
            bucket: "s3://b".into(),
            txid: None,
            at: None,
            from: None,
            from_env: None,
            run: None,
            if_head: None,
            wait: 5,
            no_wait: false,
            accept_lost_writes: false,
            accept_old_rows: false,
            secrets: Default::default(),
            from_secrets: Vec::new(),
        };
        wait(&args, &keys, &request, "0123456789abcdef", None)
            .await
            .expect("a done restore read as dropped");
    }

    /// A request gone with no outcome says why and what to do.
    #[tokio::test]
    async fn actor_restore_wait_explains_a_request_gone_without_outcome() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, String::new());
        let args = RestoreArgs {
            accept_provisional: false,
            record: Default::default(),
            resume: Some("0123456789abcdef".into()),
            actor: "c/n".into(),
            app: Some(("t".into(), "a".into())),
            bucket: "s3://b".into(),
            txid: None,
            at: None,
            from: None,
            from_env: None,
            run: None,
            if_head: None,
            wait: 5,
            no_wait: false,
            accept_lost_writes: false,
            accept_old_rows: false,
            secrets: Default::default(),
            from_secrets: Vec::new(),
        };
        let error = wait(
            &args,
            &keys,
            "state/t/a/restores/c/6e/0123456789abcdef",
            "0123456789abcdef",
            None,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("no outcome"), "{error}");
        assert!(error.contains("50 minutes"), "{error}");
        assert!(error.contains("new request"), "{error}");
    }

    #[tokio::test]
    async fn expired_actor_restore_resume_files_nothing() {
        use object_store::{ObjectStoreExt as _, path::Path};
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let args = RestoreArgs {
            accept_provisional: false,
            record: Default::default(),
            resume: Some("0123456789abcdef".into()),
            actor: "c/n".into(),
            app: Some(("t".into(), "a".into())),
            bucket: "s3://b".into(),
            txid: None,
            at: None,
            from: None,
            from_env: None,
            run: None,
            if_head: None,
            wait: 0,
            no_wait: true,
            accept_lost_writes: false,
            accept_old_rows: false,
            secrets: Default::default(),
            from_secrets: Vec::new(),
        };
        assert!(
            execute(
                &args,
                None,
                store.clone(),
                String::new(),
                "t".into(),
                "a".into(),
                "c".into(),
                "n".into(),
                Point::Head,
                None
            )
            .await
            .is_err()
        );
        assert!(
            store
                .get(&Path::from("state/t/a/restores/c/6e/0123456789abcdef"))
                .await
                .is_err()
        );
    }

    #[test]
    fn actor_restore_cli_accepts_live_and_backup_requests() {
        for args in [
            vec![
                "wasmkeep",
                "actor",
                "restore",
                "--app",
                "acme/shop",
                "cart/a",
                "--bucket",
                "s3://b",
                "--at",
                "-15m",
                "--if-head",
                "3:4",
                "--no-wait",
            ],
            vec![
                "wasmkeep",
                "actor",
                "restore",
                "--app",
                "acme/shop",
                "cart/a",
                "--bucket",
                "s3://b",
                "--from",
                "s3://backup",
                "--run",
                "run-1",
            ],
        ] {
            assert!(crate::Cli::try_parse_from(args).is_ok());
        }
        assert!(
            crate::Cli::try_parse_from([
                "wasmkeep",
                "actor",
                "restore",
                "default/cart/a",
                "--bucket",
                "s3://b",
                "--txid",
                "1",
                "--at",
                "-15m"
            ])
            .is_err()
        );
    }
}

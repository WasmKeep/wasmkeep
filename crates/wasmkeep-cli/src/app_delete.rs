//! `wasmkeep app delete` ([ADR 0028](../../../docs/adr/0028-actors-that-end.md),
//! section 5): the tombstone first, then, once no live node of the app is
//! left, every key under its two prefixes but the tombstone.

use std::time::Duration;

use wasmkeep_server::apps;
use wasmkeep_server::state_keys::StateKeys;

use crate::AppDeleteArgs;

/// How often the command looks at the app's live nodes while it waits.
const POLL: Duration = Duration::from_secs(1);

/// After a removal round, how long the command waits before it lists
/// again: a write sent before a node stopped may still land.
const SETTLE: Duration = Duration::from_secs(3);

/// `wasmkeep app delete`.
pub(crate) fn run(args: &AppDeleteArgs) -> anyhow::Result<()> {
    let (store, prefix) = crate::open_bucket(&args.bucket)?;
    // The deletes of the app's keys: by a client that sends none twice.
    let once = wasmkeep_cli::open_bucket_once(&args.bucket)?;
    let keys = StateKeys::new(
        std::sync::Arc::clone(&store),
        &prefix,
        &args.app.0,
        &args.app.1,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (tenant, name) = &args.app;
    let ask = apps::DeleteApp {
        resume: args.resume.clone(),
        wait: Duration::from_secs(args.wait),
        force: args.force,
        who: std::env::var("USER").unwrap_or_else(|_| "-".into()),
        late: apps::LATE_WRITES,
    };
    let op = if args.resume.is_some() {
        crate::Operation::AppDeleteResume
    } else {
        crate::Operation::AppDelete
    };
    let change = args
        .record
        .recording()
        .change(&store, &prefix, Some((tenant, name)), op);
    let done = change.run_blocking(&rt, || {
        rt.block_on(apps::delete_app_through(
            store,
            once,
            &prefix,
            tenant,
            name,
            &ask,
            &mut |line| println!("{line}"),
            POLL,
            SETTLE,
        ))
        .map_err(|e| anyhow::anyhow!("{e}"))
    })?;
    println!("{done}");
    // Nothing deletes them: a command that did would make every backup of the app
    // unreadable. Best effort: whoever deletes an app may lack the right to list them.
    let folder = keys.folder();
    if rt.block_on(keys.any()).unwrap_or(false) {
        println!(
            "Its state was encrypted, and its data keys stay, in {folder}: they open its backups, \
             and an app deployed again under this name goes on with them."
        );
    }
    Ok(())
}

//! `wasmkeep app format`: an app's ownership-format setting ([ADR 0035],
//! section 5), as the nodes read it, and with `--enable` the one-way switch
//! to the recorded-head format. An app that runs is switched where it is, once its upgrade
//! floor lets it go by its ownership records ([ADR 0068], section 7): its nodes are told, and
//! each lets go of what it took before. Below that floor only while no node of the app is
//! live, and the last of them stopped longer ago than the late-write
//! window. `cluster diagnose` probes the bucket's semantics, not this
//! setting; its result says nothing about either.
//!
//! [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md
//! [ADR 0068]: ../../../docs/adr/0068-which-history-is-an-actors.md

use object_store::ObjectStoreExt as _;
use wasmkeep_cluster::app_format::{self, AppFormat, floor::Minor};
use wasmkeep_cluster::membership::{self, NodeInfo};
use wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;

use wasmkeep_server::apps::enable_recorded_head;

use crate::AppFormatArgs;

/// How long the command waits for the nodes to follow, and how often it looks.
const FOLLOWS: std::time::Duration = std::time::Duration::from_secs(180);
const LOOKS: std::time::Duration = std::time::Duration::from_secs(2);
/// How often it says whom it waits for, if they are the same.
const SAYS: std::time::Duration = std::time::Duration::from_secs(15);

/// `wasmkeep app format`.
pub(crate) fn run(args: &AppFormatArgs) -> anyhow::Result<i32> {
    let (store, prefix) = crate::open_bucket(&args.bucket)?;
    let (tenant, app) = &args.app;
    // The servers' own key: the prefix as their state root normalises it.
    let key = app_format::key_of(&wasmkeep_cluster::state_root::StateRoot::new(
        &prefix, tenant, app,
    ));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let body = rt.block_on(async {
        match store
            .get(&object_store::path::Path::from(key.as_str()))
            .await
        {
            Ok(got) => got.bytes().await.map(|b| Some(b.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    })?;
    if !args.enable {
        println!("{}", describe(tenant, app, &key, body.as_deref()));
        return Ok(0);
    }
    let enabled = match app_format::decode(body.as_deref()) {
        Ok(format) => format == AppFormat::RecordedHead,
        Err(e) => anyhow::bail!("{tenant}/{app}: {e}; nothing written"),
    };
    let served = format!("{tenant}/{app}");
    let prefixed = wasmkeep_cluster::state_root::StateRoot::new(&prefix, tenant, app)
        .prefix()
        .to_owned();
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        std::sync::Arc::clone(&store),
        prefixed,
    );
    let nodes = rt.block_on(membership::all_heartbeats(&keys))?;
    let horizon = wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_cluster::lease::LeaseConfig::default_safe(),
    );
    // After the listing, and by the bucket's clock: this machine's, if it is
    // ahead, would find no node live and the late writes over.
    let clock = rt
        .block_on(crate::status::BucketClock::read(&keys))
        .map_err(|why| anyhow::anyhow!("{served}: {why}; nothing written"))?;
    let now = clock.now_ms();
    let runs = !live(&nodes, &served, now, horizon).is_empty();
    if enabled {
        if behind(&nodes, &served, now, horizon).is_empty() {
            println!("{served}: the recorded-head format is already enabled");
            return Ok(0);
        }
        // A node may have missed the switch, or the command stopped while waiting.
        crate::announce_intent(&rt, &keys);
        return Ok(rt.block_on(followed(&keys, &served, &clock, horizon)));
    }
    // The writer itself (ADR 0043, sections 3 and 5): not a `wasmkeep`
    // older than the app's upgrade floor.
    let readers = rt.block_on(wasmkeep_server::apps::Readers::read(
        std::sync::Arc::clone(&store),
        &prefix,
        tenant,
        app,
    ))?;
    wasmkeep_cluster::upgrade::this_minor()
        .and_then(|this| readers.settings_writer(this))
        .map_err(|why| anyhow::anyhow!("{served}: {why}; nothing written"))?;
    let late = u64::try_from(wasmkeep_server::apps::LATE_WRITES.as_millis()).unwrap_or(u64::MAX);
    let floor = readers.floor().clone().ok().flatten();
    enable_check(&nodes, &served, now, horizon, late, floor)
        .map_err(|why| anyhow::anyhow!("{served}: {why}; nothing written"))?;
    let change = args.record.recording().change(
        &store,
        &prefix,
        Some((tenant, app)),
        crate::Operation::AppFormatEnable,
    );
    change.run_blocking(&rt, || {
        rt.block_on(enable_recorded_head(&store, &key))
            .map_err(|e| anyhow::anyhow!("{served}: {e}"))
    })?;
    println!(
        "{served}: the recorded-head format is enabled, for good. Start only nodes of \
         this version or later; a server outside the bucket's registrations must be upgraded \
         too before it starts."
    );
    if runs {
        crate::announce_intent(&rt, &keys);
        return Ok(rt.block_on(followed(&keys, &served, &clock, horizon)));
    }
    Ok(0)
}

/// The live nodes of the app.
fn live<'a>(
    nodes: &'a [NodeInfo],
    served: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Vec<&'a NodeInfo> {
    let mine = nodes.iter().filter(|n| membership::serves(n, served));
    mine.filter(|n| membership::is_live(n, now_ms, horizon_ms))
        .collect()
}

/// Those that do not say yet that they go by the ownership records: they have not read the
/// setting, or still hold what they took before.
fn behind<'a>(nodes: &'a [NodeInfo], served: &str, now_ms: u64, horizon_ms: u64) -> Vec<&'a str> {
    let live = live(nodes, served, now_ms, horizon_ms).into_iter();
    live.filter(|n| !n.can_history_by_record)
        .map(|n| n.id.as_str())
        .collect()
}

/// Waits until every live node of the app has followed the switch, and says so. They do it
/// by themselves, whether somebody waits or not.
async fn followed(
    keys: &wasmkeep_cluster::object_store::ObjectStoreBucket,
    served: &str,
    clock: &crate::status::BucketClock,
    horizon_ms: u64,
) -> i32 {
    println!(
        "{served}: its nodes let go of the actors that they took before, and close their open \
         sockets as for a move. Waiting for them."
    );
    let began = tokio::time::Instant::now();
    let mut waiting = Waiting::default();
    loop {
        tokio::time::sleep(LOOKS).await;
        let nodes = membership::all_heartbeats(keys).await;
        let left = match &nodes {
            Ok(nodes) => behind(nodes, served, clock.now_ms(), horizon_ms).join(", "),
            Err(e) => format!("not known, the bucket did not answer: {e}"),
        };
        if left.is_empty() {
            println!("{served}: every node goes by the ownership records from now on.");
            return 0;
        }
        if began.elapsed() >= FOLLOWS {
            println!(
                "{served}: the switch is made, but the wait timed out ({left}). The nodes go on \
                 by themselves. Run this command again to wait. {WHY}"
            );
            return 3;
        }
        if let Some(says) = waiting.says(&left, began.elapsed()) {
            println!("{served}: {says}");
        }
    }
}

/// What a node that takes long waits for: it knows, and says it.
const WHY: &str = "A node follows once each actor that it had taken before has ended the event \
                   that runs; its log names an actor that takes longer than 10 s.";

/// What was said last of the nodes that are waited for, and when.
#[derive(Default)]
struct Waiting(Option<(String, std::time::Duration)>);

impl Waiting {
    /// What to say now, `after` this long: at once when it is about other nodes than before,
    /// else every [`SAYS`].
    fn says(&mut self, left: &str, after: std::time::Duration) -> Option<String> {
        let same = |(said, at): &(String, std::time::Duration)| {
            said == left && after < at.saturating_add(SAYS)
        };
        if self.0.as_ref().is_some_and(same) {
            return None;
        }
        let first = self.0.replace((left.to_owned(), after)).is_none();
        let why = if first {
            String::new()
        } else {
            format!(" {WHY}")
        };
        Some(format!("waiting for {left} ({} s).{why}", after.as_secs()))
    }
}

/// Whether the app may switch to the recorded-head format now (ADR 0035,
/// section 5; ADR 0068, section 7), from its nodes' heartbeats and its upgrade floor.
pub(crate) fn enable_check(
    nodes: &[NodeInfo],
    served: &str,
    now_ms: u64,
    horizon_ms: u64,
    late_ms: u64,
    floor: Option<Minor>,
) -> Result<(), String> {
    let since = HISTORY_BY_RECORD_RELEASE;
    let live = live(nodes, served, now_ms, horizon_ms);
    if !live.is_empty() {
        let older = |n: &&&NodeInfo| Minor::of_node_version(&n.version).is_none_or(|v| v < since);
        let names = |nodes: Vec<&&NodeInfo>| {
            let names: Vec<&str> = nodes.iter().map(|n| n.id.as_str()).collect();
            names.join(", ")
        };
        let too_old: Vec<_> = live.iter().filter(older).collect();
        if floor.is_none_or(|floor| floor < since) {
            return Err(format!(
                "nodes still run the app ({}): finish its upgrade to {since} first (`wasmkeep \
                 cluster upgrade finalize`), and it is switched while it runs; or stop and drain \
                 it",
                names(live.iter().collect())
            ));
        }
        if !too_old.is_empty() {
            return Err(format!(
                "these nodes of the app are older than {since}: {}. Upgrade or stop them",
                names(too_old)
            ));
        }
        return Ok(());
    }
    let mine = nodes.iter().filter(|n| membership::serves(n, served));
    if let Some(last) = mine.map(|n| n.written_at_ms).max()
        && now_ms < last.saturating_add(late_ms)
    {
        return Err(format!(
            "its nodes stopped {} s ago: wait {} s more for late writes",
            now_ms.saturating_sub(last) / 1_000,
            (last.saturating_add(late_ms) - now_ms).div_ceil(1_000)
        ));
    }
    Ok(())
}

/// What the command prints for the setting at `key` (`None`: absent).
pub(crate) fn describe(tenant: &str, app: &str, key: &str, body: Option<&[u8]>) -> String {
    let setting = match app_format::decode(body) {
        Ok(AppFormat::Version1) => {
            format!("ownership records in version 1 (wasmkeep-owner 1): no setting at {key}")
        }
        Ok(AppFormat::RecordedHead) => {
            format!("the recorded-head format is enabled (wasmkeep-owner 2), at {key}")
        }
        Err(e) => format!("{e}: servers refuse to serve the app (at {key})"),
    };
    format!(
        "{tenant}/{app}: {setting}\n\
         This CLI and servers of this version read ownership records of both versions; \
         `app format --enable` switches an app, one way. \
         `cluster diagnose` does not check this setting."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, written_at_ms: u64, stopped: bool) -> wasmkeep_cluster::membership::NodeInfo {
        let mut n = wasmkeep_cluster::membership::NodeInfo::decode(
            format!(
                "wasmkeep-node 3\n{} i1\n{written_at_ms}\n{id}\nhttp://{id}\n0.5.0\nt/a\n\n\nserving\n\ntake\n",
                if stopped { "released" } else { "live" },
            )
            .as_bytes(),
        )
        .unwrap();
        n.written_at_ms = written_at_ms;
        n
    }

    /// ADR 0035, section 5: enabled only with no node live, and the late-write
    /// window passed.
    #[test]
    fn enabling_waits_for_stopped_nodes() {
        let (horizon, late) = (15_000, 40_000);
        let below = HISTORY_BY_RECORD_RELEASE.previous();
        let now = 1_000_000;
        let ok = [node("a", now - 60_000, true), node("b", now - 70_000, true)];
        assert_eq!(enable_check(&ok, "t/a", now, horizon, late, below), Ok(()));
        let live = [node("a", now - 1_000, false)];
        assert!(
            enable_check(&live, "t/a", now, horizon, late, below)
                .unwrap_err()
                .contains("stop")
        );
        let recent = [node("a", now - 20_000, true)];
        assert!(
            enable_check(&recent, "t/a", now, horizon, late, below)
                .unwrap_err()
                .contains("wait")
        );
        // Another app's nodes do not count.
        let mut other = node("x", now, false);
        other.app = "t/other".into();
        assert_eq!(
            enable_check(&[other], "t/a", now, horizon, late, below),
            Ok(())
        );
    }

    /// ADR 0068, section 7: an app that runs is switched where it is once its floor and its
    /// nodes let it; those that do not say yet that they follow are waited for.
    #[test]
    fn an_app_that_runs_is_switched_once_its_upgrade_is_finished() {
        let (horizon, late, now) = (15_000, 40_000, 1_000_000);
        let since = Some(HISTORY_BY_RECORD_RELEASE);
        let of = |id: &str, version: &str, says: bool| NodeInfo {
            version: version.to_owned(),
            can_history_by_record: says,
            ..node(id, now - 1_000, false)
        };
        let both = [of("a", "0.28.0", true), of("b", "0.28.1", false)];
        assert_eq!(
            enable_check(&both, "t/a", now, horizon, late, since),
            Ok(())
        );
        assert_eq!(behind(&both, "t/a", now, horizon), ["b"]);
        assert_eq!(behind(&both, "t/other", now, horizon), [""; 0]);
        let mixed = [of("a", "0.28.0", true), of("b", "0.27.3", false)];
        let why = enable_check(&mixed, "t/a", now, horizon, late, since).unwrap_err();
        assert!(why.contains(": b."), "{why}");
        let below = HISTORY_BY_RECORD_RELEASE.previous();
        let why = enable_check(&both, "t/a", now, horizon, late, below).unwrap_err();
        assert!(why.contains("finalize"), "{why}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_switch_waits_again_until_the_last_node_follows() {
        use wasmkeep_cluster::control::Keys as _;
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            "",
        );
        let clock = crate::status::BucketClock::read(&keys).await.unwrap();
        for (words, code) in [("", 3), ("", 3), ("history-by-record", 0)] {
            let now = clock.now_ms();
            let body = format!(
                "wasmkeep-node 3\nlive i\n{now}\na\nhttp://a\n0.28.0\nt/a\n\n\nserving\n\ntake {words}\n"
            );
            keys.put_body("nodes/a", body.into_bytes()).await.unwrap();
            let result = followed(&keys, "t/a", &clock, 10_000).await;
            assert_eq!(result, code);
        }
    }

    /// While it waits the command says for whom, again when that changes and now and then.
    #[test]
    fn the_command_says_which_nodes_it_waits_for() {
        let mut waiting = Waiting::default();
        let mut said = Vec::new();
        for second in (2..40).step_by(2) {
            let left = if second < 6 { "a, b" } else { "b" };
            let now = std::time::Duration::from_secs(second);
            said.extend(waiting.says(left, now));
        }
        let begins = [
            "waiting for a, b (2 s).",
            "waiting for b (6 s).",
            "waiting for b (22 s).",
        ];
        assert_eq!(said.len(), begins.len() + 1, "{said:?}");
        for (said, begins) in said.iter().zip(begins) {
            assert!(said.starts_with(begins), "{said}");
        }
        assert!(!said[0].contains("log") && said[2].contains("its log names"));
    }

    /// The write is create-only: enabled once, then already enabled; an
    /// unreadable setting is never overwritten.
    #[test]
    fn the_setting_is_written_once_and_never_over_something_else() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let key = "formats/t/a/recorded-head";
        assert!(rt.block_on(enable_recorded_head(&store, key)).unwrap());
        assert!(!rt.block_on(enable_recorded_head(&store, key)).unwrap());
        let other = "formats/t/b/recorded-head";
        rt.block_on(store.put(
            &object_store::path::Path::from(other),
            b"junk".to_vec().into(),
        ))
        .unwrap();
        assert!(rt.block_on(enable_recorded_head(&store, other)).is_err());
        let body = rt
            .block_on(async {
                store
                    .get(&object_store::path::Path::from(other))
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
        assert_eq!(&body[..], b"junk");
    }

    #[test]
    fn each_setting_is_named() {
        let key = "formats/t/a/recorded-head";
        assert!(describe("t", "a", key, None).contains("version 1"));
        assert!(describe("t", "a", key, Some(app_format::ENABLED_BODY)).contains("is enabled"));
        let unknown = describe("t", "a", key, Some(b"junk"));
        assert!(
            unknown.contains("unreadable") && unknown.contains("refuse"),
            "{unknown}"
        );
    }
}

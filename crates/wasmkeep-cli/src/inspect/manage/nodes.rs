use super::*;
use crate::{
    cluster_cmd,
    status::{self, BucketClock},
};
use wasmkeep_cluster::{
    control,
    membership::{self, DrainState, NodeInfo},
    object_store::ObjectStoreBucket,
};

pub(super) struct Plan {
    id: String,
    process: Option<String>,
    instance: String,
    app: String,
    peers: Vec<String>,
    requested: bool,
}

impl Plan {
    fn still_matches(&self, now: &Self, drain: bool) -> bool {
        self.id == now.id
            && self.instance == now.instance
            && self.process == now.process
            && self.app == now.app
            && self.requested == now.requested
            && (!drain || self.peers == now.peers)
    }

    pub(super) fn words(&self, drain: bool) -> String {
        let verb = if drain { "Drain" } else { "Undrain" };
        let process = self.process.as_deref().unwrap_or("unnamed");
        let asked = if self.requested {
            "A drain is requested already."
        } else {
            "No drain is requested so far."
        };
        let peers = if self.peers.is_empty() {
            "none".into()
        } else {
            self.peers.join(", ")
        };
        format!(
            "{verb} node {} (process {}). {asked}\nIt serves {}. Other live nodes taking actors: {}.",
            safe(&self.id),
            safe(process),
            safe(&self.app),
            safe(&peers)
        )
    }
}

async fn membership_snapshot(
    state: &State,
) -> anyhow::Result<(Vec<NodeInfo>, std::collections::BTreeSet<String>)> {
    use futures_util::{StreamExt, TryStreamExt};
    let nodes = Key::from(state.prefix.as_str()).join("nodes");
    let objects =
        history::list_objects_bounded(&state.store, nodes.as_ref(), MAX_LIST_OBJECTS).await?;
    let beats = futures_util::stream::iter(
        objects
            .into_keys()
            .filter(|id| membership::validate_node_id(id).is_ok())
            .map(|id| {
                let key = nodes.clone().join(id.as_str());
                async move {
                    let body = status::metadata(&state.store, &key).await?;
                    Ok::<_, anyhow::Error>(NodeInfo::decode(&body).filter(|n| n.id == id))
                }
            }),
    )
    .buffered(status::STATUS_READS_AT_ONCE)
    .try_collect::<Vec<_>>()
    .await?;
    let prefix = format!("{}/{}", state.prefix, control::DRAIN);
    let requests =
        history::list_objects_bounded(&state.store, prefix.trim_matches('/'), MAX_LIST_OBJECTS)
            .await?;
    Ok((
        beats.into_iter().flatten().collect(),
        requests.into_keys().collect(),
    ))
}

pub(super) async fn read(
    state: &State,
    id: &str,
    drain: bool,
    clock: Option<BucketClock>,
) -> anyhow::Result<Plan> {
    let (nodes, requests) = membership_snapshot(state)
        .await
        .map_err(|_| anyhow::anyhow!("Cannot read heartbeats or drain requests."))?;
    let now = clock.map_or_else(status::now_ms, |c| c.latest_ms());
    let horizon = wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_server::LeaseConfig::default_safe(),
    );
    let live = |n: &NodeInfo| membership::is_live(n, now, horizon);
    let op = if drain { "drain" } else { "undrain" };
    let target = nodes
        .iter()
        .find(|n| n.id == id && live(n))
        .with_context(|| {
            format!(
                "No such live node. Check wasmkeep cluster status. \
                 To override use wasmkeep cluster {op} NODE --bucket BUCKET --force."
            )
        })?;
    let instance = target
        .instance
        .as_ref()
        .filter(|instance| !instance.trim().is_empty())
        .context("Cannot identify the running node.")?
        .clone();
    ensure!(
        !drain || !target.app.is_empty(),
        "App unknown. Use wasmkeep cluster drain NODE --bucket BUCKET."
    );
    let peers: Vec<_> = nodes
        .iter()
        .filter(|n| {
            n.id != id
                && live(n)
                && n.app == target.app
                && n.drain == Some(DrainState::Serving)
                && !requests.contains(&n.id)
                && !n.sealed_state.as_ref().is_some_and(|s| s.refused.is_some())
        })
        .map(|n| n.id.clone())
        .collect();
    ensure!(
        !drain || peers.len() >= 2,
        "{} needs two other live nodes taking actors. Found {}. To proceed deliberately use wasmkeep cluster drain {} --bucket BUCKET.",
        safe(&target.app),
        peers.len(),
        safe(id)
    );
    Ok(Plan {
        id: target.id.clone(),
        process: target.process.clone(),
        instance,
        app: target.app.clone(),
        peers,
        requested: requests.contains(id),
    })
}

pub(super) async fn apply(
    state: &State,
    manager: &Manager,
    plan: Plan,
    drain: bool,
) -> anyhow::Result<Value> {
    let id = &plan.id;
    let keys = ObjectStoreBucket::new(manager.writer.clone(), state.prefix.clone());
    let change = cluster_cmd::drain_change(
        &manager.record,
        &manager.writer,
        &state.prefix,
        std::slice::from_ref(id),
        drain,
    );
    let op = if drain { "drain" } else { "undrain" };
    change.begin().await.map_err(|_| {
        anyhow::anyhow!(
            "Cannot record intent. Nothing changed. Only in an emergency use \
                         wasmkeep cluster {op} NODE --bucket BUCKET --allow-unrecorded."
        )
    })?;
    let result = async {
        let clock = BucketClock::read(&keys)
            .await
            .map_err(|_| anyhow::anyhow!("Cannot check the bucket clock. Nothing changed."))?;
        let now = read(state, id, drain, Some(clock)).await?;
        ensure!(
            plan.still_matches(&now, drain),
            "Node, process, app or peers changed. Preview again."
        );
        cluster_cmd::drain_node(&keys, id, drain, &change).await?;
        Ok(crate::announce_with_retry(&keys, crate::ANNOUNCE_RETRY)
            .await
            .is_ok())
    }
    .await;
    change.finish(&result).await;
    let announced = result?;
    let mut message = if drain {
        format!("Drain requested for {id}.")
    } else {
        format!("Drain withdrawn for {id}.")
    };
    if !announced {
        message.push_str(" Notification failed. Allow a minute for nodes to notice.");
    }
    if let Ok(mut watch) = manager.watch.lock() {
        if drain {
            *watch = Some(Watch {
                id: plan.id,
                instance: plan.instance,
                since: Instant::now(),
                last: None,
            });
        } else if watch.as_ref().is_some_and(|w| w.id == *id) {
            *watch = None;
        }
    }
    Ok(json!({"message":message}))
}

pub(super) struct Watch {
    id: String,
    instance: String,
    since: Instant,
    last: Option<(DrainState, Option<u64>, Option<u64>)>,
}

impl Manager {
    pub(in crate::inspect) fn progress(&self, nodes: &[status::Node]) -> Option<String> {
        let mut guard = self.watch.lock().ok()?;
        let watch = guard.as_mut()?;
        let id = &watch.id;
        let node = nodes.iter().find(|n| {
            n.live && n.info.id == *id && n.info.instance.as_ref() == Some(&watch.instance)
        });
        let Some((info, state)) = node.and_then(|n| Some((&n.info, n.info.drain?))) else {
            return Some(format!(
                "{id}: drain unknown. No live heartbeat from the same process."
            ));
        };
        let sample = (
            state,
            info.load.as_ref().map(|l| l.actors),
            info.load.as_ref().map(|l| l.sockets),
        );
        if watch.last.is_some_and(|last| last != sample) {
            watch.since = Instant::now();
        }
        watch.last = Some(sample);
        let word = if state == DrainState::Serving {
            "requested"
        } else {
            state.as_str()
        };
        let slow = state == DrainState::Stuck
            || (state != DrainState::Drained && watch.since.elapsed() >= MINUTE);
        let note = if slow {
            ". The heartbeat shows no progress. Check the node log."
        } else {
            ""
        };
        Some(format!("{id}: {word}{note}"))
    }
}

//! The nodes of an app, and what they are asked through the bucket
//! ([`wasmkeep_server::asks`]).
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use wasmkeep_cluster::control::{self, Keys as _};
use wasmkeep_cluster::membership::{self, NodeInfo};
use wasmkeep_cluster::node_lease::NodeState;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::asks::{self, Answer, Ask, Asker, Call, Called, Carried, JobCall, Terms};

/// How long a node may take to find a request, and to claim its call.
const CLAIM_WITHIN: Duration = Duration::from_secs(30);
/// How long the answers are waited for: the claim, then the call, which its node ends
/// after 30 s if nothing else is set.
pub(crate) const WAIT: Duration = Duration::from_secs(75);
/// How often the nodes are told of a request again: the word may have been lost.
const AGAIN: Duration = Duration::from_secs(10);

/// What each node answered.
pub(crate) type Answers = BTreeMap<String, Answer>;

/// A node of the app that may run: live by its heartbeat, or silent with no proof that
/// it has stopped.
#[derive(Debug, Clone)]
pub(crate) struct Node {
    pub(crate) info: NodeInfo,
    pub(crate) live: bool,
    /// Fenced a moment ago: its process may still run what it had begun.
    pub(crate) stops: bool,
    /// The bucket, as the command was given it.
    bucket: String,
}
impl Node {
    pub(crate) fn named(&self) -> String {
        format!("node {} ({})", self.info.id, self.info.version)
    }
    /// What to say of one that is silent. Its lease alone proves nothing: a process that
    /// stood still goes on with it, and with the deploy that it had.
    pub(crate) fn silent(&self) -> String {
        if self.stops {
            return format!(
                "{} was fenced, and may run for some seconds more",
                self.named()
            );
        }
        format!(
            "{} is silent, and nothing shows that it has stopped. If it has: {}",
            self.named(),
            self.fence()
        )
    }
    /// The command that fences it.
    pub(crate) fn fence(&self) -> String {
        format!(
            "wasmkeep cluster fence {} --bucket {}",
            self.info.id, self.bucket
        )
    }
}

/// The nodes of the app, but for those that have released their lease, or
/// were fenced and had the time to notice: they have stopped.
pub(crate) async fn of_app(app: &super::App) -> anyhow::Result<Vec<Node>> {
    let lease = wasmkeep_server::LeaseConfig::default_safe();
    let horizon = wasmkeep_server::heartbeat_horizon_ms(wasmkeep_server::DEFAULT_HEARTBEAT, &lease);
    let now = app.clock.now_ms();
    let all = membership::all_heartbeats(&app.keys).await;
    let all = all.map_err(|e| anyhow::anyhow!("listing the heartbeats: {e}"))?;
    // A fenced process stops at its next write, or once its lease has run out.
    let bound = lease.ttl_ms() + lease.grace_ms() + lease.max_skew_ms();
    let stops = |n: &NodeInfo| {
        n.lease == Some(NodeState::Fenced) && now < n.written_at_ms.saturating_add(bound)
    };
    let stopped = |n: &NodeInfo| match n.lease {
        Some(NodeState::Released) => true,
        Some(NodeState::Fenced) => !stops(n),
        _ => false,
    };
    let of_app = all
        .into_iter()
        .filter(|n| membership::serves(n, &app.named) && !stopped(n));
    Ok(of_app
        .map(|info| Node {
            bucket: app.url.clone(),
            stops: stops(&info),
            live: !stops(&info) && membership::is_live(&info, now, horizon),
            info,
        })
        .collect())
}

/// The keys of node objects that this version cannot read: of which app, nobody knows.
pub(crate) async fn unread(app: &super::App) -> anyhow::Result<Vec<String>> {
    let failed = |e| anyhow::anyhow!("listing the heartbeats: {e}");
    let known = membership::all_heartbeats(&app.keys)
        .await
        .map_err(failed)?;
    let known: std::collections::BTreeSet<String> = known
        .iter()
        .map(|n| format!("{}{}", membership::NODES_PREFIX, n.id))
        .collect();
    let there = app.keys.list_keys(membership::NODES_PREFIX).await;
    let there = there.map_err(failed)?.into_iter().map(|(key, _)| key);
    Ok(there.filter(|key| !known.contains(key)).collect())
}

/// What to say of nodes that did not answer, or that run another deploy.
pub(crate) fn say(nodes: &[Node], answered: &Answers, deploy: u64) -> Vec<String> {
    let mut says = Vec::new();
    for node in nodes {
        let named = node.named();
        match answered.get(&node.info.id) {
            Some(a) if a.deploy != deploy => says.push(format!(
                "{named} runs deploy {}, and the current one is {deploy}",
                a.deploy
            )),
            Some(_) => {}
            None if node.live => says.push(format!(
                "{named} did not answer: a node from before 0.21 does not, nor one that cannot \
                 reach the bucket"
            )),
            None => says.push(node.silent()),
        }
    }
    says
}

/// One run's requests to the nodes.
pub(crate) struct Asked<'a> {
    pub(crate) keys: &'a ObjectStoreBucket,
    pub(crate) root: &'a StateRoot,
    pub(crate) run: String,
    /// The app, and its bucket as the command was given it: an operator knows neither, and
    /// leaves their places in the commands that it advises.
    pub(crate) app: &'a str,
    pub(crate) bucket: &'a str,
    /// Encrypts what is asked, if the app is.
    pub(crate) asker: &'a Asker,
}

struct JobWait<'a> {
    name: &'a str,
    publishing: &'a dyn Fn(),
}

/// Older nodes could claim before checking for app deletion. This one
/// refusal precedes execution. Leave other failures (including an unknown
/// outcome) alone, especially for repair and manual job runs.
fn completed(called: Called) -> Option<Carried<Called>> {
    match &called {
        Called::Failed(why)
            if why == "this node has not yet checked whether its app was deleted" =>
        {
            None
        }
        _ => Some(Carried::Plain(called)),
    }
}

impl Asked<'_> {
    /// Asks every node, and gives what they answered: once each live one has, and the
    /// call's answer is there if a node took it, or at `until`. The request's objects are
    /// gone afterwards.
    pub(crate) async fn ask(
        &self,
        nodes: &[Node],
        deploy: u64,
        held: &[String],
        call: Option<Call>,
        until: Instant,
    ) -> anyhow::Result<Answers> {
        self.ask_inner(nodes, deploy, held, call, until, None).await
    }

    async fn ask_inner(
        &self,
        nodes: &[Node],
        deploy: u64,
        held: &[String],
        call: Option<Call>,
        until: Instant,
        job: Option<JobWait<'_>>,
    ) -> anyhow::Result<Answers> {
        let name = job.as_ref().map(|job| job.name);
        let publishing: &dyn Fn() = match &job {
            Some(job) => job.publishing,
            None => &|| {},
        };
        let key = asks::key(self.root, &control::new_ordered_request_id());
        let exchange = async {
            let terms = Terms {
                deploy,
                within_ms: u64::try_from(CLAIM_WITHIN.as_millis())?,
            };
            let call = match call {
                None => None,
                // Before anything is written.
                Some(call) => {
                    let carried = self.asker.carry(&key, call, terms).await;
                    Some(carried.map_err(anyhow::Error::msg)?)
                }
            };
            let ask = Ask {
                run: self.run.clone(),
                deploy,
                within_ms: terms.within_ms,
                held: held.to_vec(),
                call,
            };
            let answered = self
                .answers(nodes, &key, &ask, until, name, publishing)
                .await;
            Ok::<_, anyhow::Error>((ask, answered))
        };
        let (ask, answered) = if job.is_some() {
            // The job budget includes key reads, publication, notifications and
            // answer decryption. Reserve its last second for best-effort cleanup.
            let working_until = until - Duration::from_secs(1);
            let result = tokio::time::timeout_at(working_until.into(), exchange).await;
            let _ = tokio::time::timeout_at(until.into(), self.forget(&key)).await;
            result.context(
                "job request deadline elapsed; a submitted operation may still complete",
            )??
        } else {
            let result = exchange.await?;
            self.forget(&key).await;
            result
        };
        let mut answered = answered?;
        if job.is_none()
            && let Some(asked) = &ask.call
        {
            for (node, answer) in &mut answered {
                if let Some(called) = answer.called.take() {
                    let called = self.asker.read(&key, node, asked, called).await;
                    answer.called = completed(called);
                }
            }
        }
        Ok(answered)
    }

    async fn answers(
        &self,
        nodes: &[Node],
        key: &str,
        ask: &Ask,
        until: Instant,
        job: Option<&str>,
        publishing: &dyn Fn(),
    ) -> anyhow::Result<Answers> {
        // An error can hide an accepted PUT. Notify before the first attempt.
        publishing();
        crate::file_request(self.keys, key, &ask.encode())
            .await
            .context("writing the request to the nodes")?;
        let mut answered = Answers::new();
        let begun = Instant::now();
        let mut told = None;
        while Instant::now() < until {
            if told.is_none_or(|at: Instant| at.elapsed() >= AGAIN) {
                crate::announce_intent_async(self.keys).await;
                told = Some(Instant::now());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            // A read that fails is made again: the answers stay there.
            let Ok(listed) = self.keys.list_keys(&asks::folder(self.root)).await else {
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
                    && let Some(mut answer) = Answer::decode(&body)
                {
                    if job.is_some()
                        && let (Some(asked), Some(called)) = (&ask.call, answer.called.take())
                    {
                        answer.called = completed(self.asker.read(key, node, asked, called).await);
                    }
                    answered.insert(node.to_owned(), answer);
                }
            }
            if let Some(name) = job {
                // Unsupported nodes do not claim. Their early replies must never
                // outrun a capable node's matching successful response.
                if job_success(&answered, ask.deploy, name).is_some()
                    || nodes
                        .iter()
                        .filter(|n| n.live)
                        .all(|n| answered.contains_key(&n.info.id))
                {
                    break;
                }
                continue;
            }
            let called = answered.values().any(|a| a.called.is_some());
            let claim = asks::claim_key(key);
            let taken = listed.iter().any(|(listed, _)| *listed == claim);
            let mut live = nodes.iter().filter(|n| n.live);
            if (called || !taken) && live.all(|n| answered.contains_key(&n.info.id)) {
                break;
            }
            // Nobody else is waited for once the call is over, but for a moment.
            if called && begun.elapsed() > AGAIN {
                break;
            }
        }
        Ok(answered)
    }

    /// One fixed deploy/name, including across request retries. A manual id is
    /// part of `call`, so it is never replaced with the request object's id.
    pub(crate) async fn job(
        &self,
        nodes: &[Node],
        deploy: u64,
        call: JobCall,
        publishing: &dyn Fn(),
    ) -> anyhow::Result<serde_json::Value> {
        let name = match &call {
            JobCall::Show { name }
            | JobCall::Pause { name }
            | JobCall::Resume { name }
            | JobCall::Run { name, .. } => name,
        };
        let until = Instant::now() + WAIT;
        loop {
            let answered = self
                .ask_inner(
                    nodes,
                    deploy,
                    &[],
                    Some(Call::Job(call.clone())),
                    until,
                    Some(JobWait { name, publishing }),
                )
                .await?;
            if let Some(value) = job_success(&answered, deploy, name) {
                return Ok(value);
            }
            if answered.values().any(|a| a.deploy > deploy) {
                anyhow::bail!(
                    "another version was deployed meanwhile; this request was not retargeted"
                );
            }
            if answered.values().any(|a| a.called.is_some()) || Instant::now() >= until {
                let reason = answered
                    .values()
                    .filter(|a| a.deploy == deploy)
                    .find_map(|a| match &a.called {
                        Some(Carried::Plain(Called::Failed(why))) => Some(why.as_str()),
                        _ => None,
                    })
                    .unwrap_or("no matching job answer; the operation may still complete");
                anyhow::bail!("{reason}");
            }
        }
    }

    /// Takes what another run left in the bucket out of it.
    pub(crate) async fn forget_run(&self, run: &str) {
        let listed = self.keys.list_keys(&asks::folder(self.root)).await;
        for (key, _) in listed.unwrap_or_default() {
            if let Ok(Some(body)) = self.keys.get_body(&key).await
                && Ask::decode(&body).is_some_and(|ask| ask.run == run)
            {
                self.forget(&key).await;
            }
        }
    }

    /// Takes the request and all that came of it out of the bucket: best effort, the
    /// nodes delete what is left.
    async fn forget(&self, key: &str) {
        let _ = self.keys.delete(key).await;
        let listed = self.keys.list_keys(&asks::folder(self.root)).await;
        for (listed, _) in listed.unwrap_or_default() {
            if listed.starts_with(key) {
                let _ = self.keys.delete(&listed).await;
            }
        }
    }
}

/// Only an authenticated/decrypted response of both selected identities counts.
pub(crate) fn job_success(answers: &Answers, seq: u64, name: &str) -> Option<serde_json::Value> {
    answers
        .values()
        .filter(|a| a.deploy == seq)
        .find_map(|answer| {
            let Some(Carried::Plain(Called::Answered(200, body))) = &answer.called else {
                return None;
            };
            let value: serde_json::Value = serde_json::from_slice(body).ok()?;
            (value["sequence"] == seq && value["job"]["name"] == name).then_some(value)
        })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;
    use object_store::{ObjectStore, memory::InMemory};
    use serde_json::json;
    use std::sync::Arc;

    fn node(id: &str) -> Node {
        Node {
            info: NodeInfo {
                id: id.into(),
                address: "http://node:8080".into(),
                version: "0.0.0".into(),
                written_at_ms: 0,
                app: "acme/shop".into(),
                cluster_address: None,
                tls_pins: Vec::new(),
                drain: None,
                reads_secrets: true,
                instance: None,
                lease: None,
                load: None,
                can_place: false,
                can_witness: false,
                can_wasi3: false,
                can_run_jobs: false,
                can_gate: false,
                can_history_by_record: false,
                clock_ms: None,
                can_load_moves: false,
                can_sealed_state: false,
                sealed_state: None,
                pool_claims: Default::default(),
                witness_store: None,
                witness_says: Default::default(),
                can_trace: false,
                process: None,
                https_ends: None,
            },
            live: true,
            stops: false,
            bucket: "s3://test".into(),
        }
    }

    async fn request(keys: &ObjectStoreBucket, root: &StateRoot) -> (String, Ask) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                for (key, _) in keys.list_keys(&asks::folder(root)).await.unwrap() {
                    if let Some(body) = keys.get_body(&key).await.unwrap()
                        && let Some(ask) = Ask::decode(&body)
                    {
                        return (key, ask);
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }

    fn answer(deploy: u64, called: Option<Called>) -> Answer {
        Answer {
            deploy,
            version: "0.0.0".into(),
            settled: None,
            called: called.map(Carried::Plain),
        }
    }
    fn success(seq: u64, name: &str) -> Called {
        Called::Answered(
            200,
            json!({"sequence":seq,"job":{"name":name}})
                .to_string()
                .into_bytes(),
        )
    }

    #[tokio::test]
    async fn an_older_nodes_startup_refusal_leaves_the_call_for_retry() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = StateRoot::new("", "acme", "shop");
        let keys = ObjectStoreBucket::new(Arc::clone(&store), "");
        let asker = Asker::new(&store, &root, vec![]);
        let asked = Asked {
            keys: &keys,
            root: &root,
            run: "startup".into(),
            app: "acme/shop",
            bucket: "s3://test",
            asker: &asker,
        };
        let nodes = [node("worker")];
        let why = "this node has not yet checked whether its app was deleted";
        for call in [
            Call::Map {
                map: "counts".into(),
                op: "check".into(),
                body: vec![],
            },
            Call::Map {
                map: "counts".into(),
                op: "repair".into(),
                body: vec![],
            },
        ] {
            for reason in [why, "the app was deleted"] {
                let respond = async {
                    let (key, _) = request(&keys, &root).await;
                    keys.put_body(
                        &asks::answer_key(&key, "worker"),
                        answer(7, Some(Called::Failed(reason.into()))).encode(),
                    )
                    .await
                    .unwrap();
                };
                let command = asked.ask(&nodes, 7, &[], Some(call.clone()), Instant::now() + WAIT);
                let (result, ()) = tokio::join!(command, respond);
                let expected =
                    (reason != why).then(|| Carried::Plain(Called::Failed(reason.into())));
                assert_eq!(result.unwrap()["worker"].called, expected);
            }
        }

        let call = JobCall::Run {
            name: "nightly".into(),
            request_id: "same-id".into(),
        };
        let respond = async {
            let (first, ask) = request(&keys, &root).await;
            keys.put_body(
                &asks::answer_key(&first, "worker"),
                answer(7, Some(Called::Failed(why.into()))).encode(),
            )
            .await
            .unwrap();
            loop {
                let (key, retry) = request(&keys, &root).await;
                if key != first {
                    assert_eq!(retry.deploy, ask.deploy);
                    assert_eq!(retry.call, ask.call);
                    keys.put_body(
                        &asks::answer_key(&key, "worker"),
                        answer(7, Some(success(7, "nightly"))).encode(),
                    )
                    .await
                    .unwrap();
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let (result, ()) = tokio::join!(asked.job(&nodes, 7, call, &|| {}), respond);
        assert_eq!(result.unwrap()["job"]["name"], "nightly");
    }

    #[tokio::test]
    async fn sealed_job_poll_waits_past_unsupported_reply_and_cleans_up() {
        use wasmkeep_server::{
            sealed::{ObjectName, seal},
            secrets::SecretsKey,
            state_keys::{Current, StateKeys, Use},
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = StateRoot::new("", "acme", "shop");
        let keys = ObjectStoreBucket::new(Arc::clone(&store), "");
        keys.put_body(
            "formats/acme/shop/floor",
            wasmkeep_cluster::app_format::floor::encode(
                wasmkeep_cluster::app_format::floor::ABSENT,
            ),
        )
        .await
        .unwrap();
        let secret = SecretsKey::generate().unwrap();
        let state = StateKeys::new(Arc::clone(&store), "", "acme", "shop");
        let under = state.first(std::slice::from_ref(&secret)).await.unwrap();
        let from = Current {
            files: None,
            turn: wasmkeep_server::state_keys::Turn::default(),
            number: 0,
            oldest: 0,
            used: Use::Unused,
        };
        state
            .advance(
                std::slice::from_ref(&secret),
                from,
                Current {
                    used: Use::Sealed,
                    ..from
                },
            )
            .await
            .unwrap();
        let asker = Asker::new(&store, &root, vec![secret]);
        let asked = Asked {
            keys: &keys,
            root: &root,
            run: "test".into(),
            app: "acme/shop",
            bucket: "s3://test",
            asker: &asker,
        };
        let nodes = [node("front"), node("worker")];
        let respondent = async {
            let (key, ask) = request(&keys, &root).await;
            assert!(matches!(ask.call, Some(Carried::Sealed(_))));
            let sealed = |node, called| {
                let name = ObjectName::answered(&root, key.rsplit('/').next().unwrap(), node);
                let mut result = answer(7, Some(called));
                result.called = Some(Carried::Sealed(
                    seal(&under, &name, result.encode()).unwrap(),
                ));
                result.encode()
            };
            keys.put_body(
                &asks::answer_key(&key, "front"),
                sealed(
                    "front",
                    Called::Failed("this service does not run scheduled jobs".into()),
                ),
            )
            .await
            .unwrap();
            // The first poll sees only the unsupported node's sealed answer.
            tokio::time::sleep(Duration::from_millis(1100)).await;
            assert!(keys.get_body(&key).await.unwrap().is_some());
            keys.put_body(
                &asks::answer_key(&key, "worker"),
                sealed("worker", success(7, "nightly")),
            )
            .await
            .unwrap();
        };
        let command = asked.job(
            &nodes,
            7,
            JobCall::Show {
                name: "nightly".into(),
            },
            &|| {},
        );
        let (result, ()) = tokio::join!(command, respondent);
        assert_eq!(result.unwrap()["job"]["name"], "nightly");
        assert!(
            keys.list_keys(&asks::folder(&root))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn manual_job_retry_keeps_sequence_and_user_id_and_never_retargets() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = StateRoot::new("", "acme", "shop");
        let keys = ObjectStoreBucket::new(Arc::clone(&store), "");
        let asker = Asker::new(&store, &root, vec![]);
        let asked = Asked {
            keys: &keys,
            root: &root,
            run: "test".into(),
            app: "acme/shop",
            bucket: "s3://test",
            asker: &asker,
        };
        let nodes = [node("worker")];
        let call = JobCall::Run {
            name: "nightly".into(),
            request_id: "user-é-17".into(),
        };
        let change = wasmkeep_cli::changes::Change::new(
            &store,
            "",
            Some(("acme", "shop")),
            wasmkeep_cli::changes::Operation::JobRun("nightly".into(), 7),
            Some("test"),
        );
        change.begin().await.unwrap();
        let respondent = async {
            let mut previous = String::new();
            for reply_seq in [6, 8] {
                let (key, ask) = loop {
                    let candidate = request(&keys, &root).await;
                    if candidate.0 != previous {
                        break candidate;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                let intents = keys.list_keys("changes/").await.unwrap();
                assert_eq!(intents.len(), 1, "intent must precede publication");
                let intent =
                    String::from_utf8(keys.get_body(&intents[0].0).await.unwrap().unwrap())
                        .unwrap();
                assert!(intent.contains("operation job-run"));
                assert!(
                    !intent.contains("user-é-17"),
                    "opaque manual IDs stay out of history"
                );
                assert_eq!(ask.deploy, 7);
                assert_eq!(ask.call, Some(Carried::Plain(Call::Job(call.clone()))));
                keys.put_body(
                    &asks::answer_key(&key, "worker"),
                    answer(reply_seq, None).encode(),
                )
                .await
                .unwrap();
                previous = key;
            }
        };
        let publishing = || change.outcome_unknown();
        let command = asked.job(&nodes, 7, call.clone(), &publishing);
        let (result, ()) = tokio::join!(command, respondent);
        assert!(
            result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("not retargeted")
        );
        change.finish(&result).await;
        let ends = keys.list_keys("changes/").await.unwrap();
        let end = ends.iter().find(|(key, _)| key.ends_with(".end")).unwrap();
        let body = String::from_utf8(keys.get_body(&end.0).await.unwrap().unwrap()).unwrap();
        assert!(body.contains("outcome unknown"));
        assert!(
            keys.list_keys(&asks::folder(&root))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn job_deadline_bounds_publication_io_and_keeps_unknown_outcome() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use std::sync::atomic::{AtomicBool, Ordering};
        let delayed = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: Duration::from_secs(10),
                ..Default::default()
            },
        );
        let store: Arc<dyn ObjectStore> = Arc::new(delayed);
        let root = StateRoot::new("", "acme", "shop");
        let keys = ObjectStoreBucket::new(Arc::clone(&store), "");
        let asker = Asker::new(&store, &root, vec![]);
        let asked = Asked {
            keys: &keys,
            root: &root,
            run: "slow".into(),
            app: "acme/shop",
            bucket: "s3://test",
            asker: &asker,
        };
        let published = AtomicBool::new(false);
        let began = Instant::now();
        let result = asked
            .ask_inner(
                &[node("worker")],
                7,
                &[],
                Some(Call::Job(JobCall::Pause {
                    name: "nightly".into(),
                })),
                began + Duration::from_millis(1200),
                Some(JobWait {
                    name: "nightly",
                    publishing: &|| {
                        published.store(true, Ordering::SeqCst);
                    },
                }),
            )
            .await;
        assert!(result.unwrap_err().to_string().contains("deadline"));
        assert!(
            published.load(Ordering::SeqCst),
            "publication may have been accepted"
        );
        assert!(began.elapsed() < Duration::from_secs(2));
        assert!(
            keys.list_keys(&asks::folder(&root))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn job_success_requires_matching_envelope_sequence_and_name() {
        for (outer, inner, name) in [(8, 7, "nightly"), (7, 8, "nightly"), (7, 7, "other")] {
            let answers =
                Answers::from([("worker".into(), answer(outer, Some(success(inner, name))))]);
            assert!(job_success(&answers, 7, "nightly").is_none());
        }
        let answers = Answers::from([
            (
                "front".into(),
                answer(7, Some(Called::Failed("unsupported".into()))),
            ),
            ("worker".into(), answer(7, Some(success(7, "nightly")))),
        ]);
        assert!(job_success(&answers, 7, "nightly").is_some());
    }
}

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
use wasmkeep_server::asks::{self, Answer, Ask, Asker, Call, Called, Carried, Terms};

use super::wire;

/// How long a node may take to find a request, and to claim its call.
const CLAIM_WITHIN: Duration = Duration::from_secs(30);
/// How long the answers are waited for: the claim, then the call, which its node ends
/// after 30 s if nothing else is set.
pub(super) const WAIT: Duration = Duration::from_secs(75);
/// How often the nodes are told of a request again: the word may have been lost.
const AGAIN: Duration = Duration::from_secs(10);

/// What a map's operator said, or why it did not.
pub(super) type Said = Result<wire::Answer, String>;
/// What each node answered.
pub(super) type Answers = BTreeMap<String, Answer>;

/// A node of the app that may run: live by its heartbeat, or silent with no proof that
/// it has stopped.
#[derive(Debug, Clone)]
pub(super) struct Node {
    pub(super) info: NodeInfo,
    pub(super) live: bool,
    /// Fenced a moment ago: its process may still run what it had begun.
    pub(super) stops: bool,
    /// The bucket, as the command was given it.
    bucket: String,
}
impl Node {
    pub(super) fn named(&self) -> String {
        format!("node {} ({})", self.info.id, self.info.version)
    }
    /// What to say of one that is silent. Its lease alone proves nothing: a process that
    /// stood still goes on with it, and with the deploy that it had.
    pub(super) fn silent(&self) -> String {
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
    pub(super) fn fence(&self) -> String {
        format!(
            "wasmkeep cluster fence {} --bucket {}",
            self.info.id, self.bucket
        )
    }
}

/// The nodes of the app, but for those that have released their lease, or
/// were fenced and had the time to notice: they have stopped.
pub(super) async fn of_app(app: &super::App) -> anyhow::Result<Vec<Node>> {
    let lease = wasmkeep_server::LeaseConfig::default_safe();
    let horizon = wasmkeep_server::heartbeat_horizon_ms(wasmkeep_server::DEFAULT_HEARTBEAT, &lease);
    let now = crate::status::now_ms();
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
pub(super) async fn unread(app: &super::App) -> anyhow::Result<Vec<String>> {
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
pub(super) fn say(nodes: &[Node], answered: &Answers, deploy: u64) -> Vec<String> {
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
pub(super) struct Asked<'a> {
    pub(super) keys: &'a ObjectStoreBucket,
    pub(super) root: &'a StateRoot,
    pub(super) run: String,
    /// The app, and its bucket as the command was given it: an operator knows neither, and
    /// leaves their places in the commands that it advises.
    pub(super) app: &'a str,
    pub(super) bucket: &'a str,
    /// Encrypts what is asked, if the app is.
    pub(super) asker: &'a Asker,
}

impl Asked<'_> {
    /// A call to the operator of `map`, under `deploy`, and what each node answered: asked
    /// anew while the nodes have not taken that deploy over, for [`WAIT`] at most.
    pub(super) async fn call(
        &self,
        nodes: &[Node],
        deploy: u64,
        map: &str,
        op: &str,
        body: Vec<u8>,
    ) -> anyhow::Result<(Said, Answers)> {
        let call = Call {
            map: map.to_owned(),
            op: op.to_owned(),
            body,
        };
        let until = Instant::now() + WAIT;
        let answered = loop {
            let answered = self
                .ask(nodes, deploy, &[], Some(call.clone()), until)
                .await?;
            let called = answered.values().any(|a| a.called.is_some());
            let later = answered.values().any(|a| a.deploy > deploy);
            if called || later || Instant::now() >= until {
                break answered;
            }
        };
        let said = match answered.values().find_map(|a| a.called.as_ref()) {
            Some(Carried::Sealed(_)) => Err("its answer was left as it came".into()),
            Some(Carried::Plain(Called::Answered(200, body))) => wire::Answer::decode(body)
                .map(|answer| self.filled(answer))
                .ok_or_else(|| "the operator's answer is not one that this version reads".into()),
            Some(Carried::Plain(Called::Answered(status, body))) => {
                let why = String::from_utf8_lossy(body);
                Err(format!("the operator answered {status}: {}", why.trim()))
            }
            Some(Carried::Plain(Called::Failed(why))) => Err(why.clone()),
            None if answered.is_empty() => Err("no node answered".into()),
            None if answered.values().any(|a| a.deploy > deploy) => {
                Err("another version was deployed meanwhile: run this again".into())
            }
            None => Err(format!(
                "no node made the call: none runs deploy {deploy} yet, or the one that took it \
                 stopped"
            )),
        };
        Ok((said, answered))
    }

    fn filled(&self, mut answer: wire::Answer) -> wire::Answer {
        for text in &mut answer.advice {
            *text = text
                .replace("--app TENANT/APP", &format!("--app {}", self.app))
                .replace("--bucket BUCKET", &format!("--bucket {}", self.bucket));
        }
        answer
    }

    /// Asks every node, and gives what they answered: once each live one has, and the
    /// call's answer is there if a node took it, or at `until`. The request's objects are
    /// gone afterwards.
    pub(super) async fn ask(
        &self,
        nodes: &[Node],
        deploy: u64,
        held: &[String],
        call: Option<Call>,
        until: Instant,
    ) -> anyhow::Result<Answers> {
        let key = asks::key(self.root, &control::new_ordered_request_id());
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
        let answered = self.answers(nodes, &key, &ask, until).await;
        self.forget(&key).await;
        let mut answered = answered?;
        if let Some(asked) = &ask.call {
            for (node, answer) in &mut answered {
                if let Some(called) = answer.called.take() {
                    let called = self.asker.read(&key, node, asked, called).await;
                    answer.called = Some(Carried::Plain(called));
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
    ) -> anyhow::Result<Answers> {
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
                    && let Some(answer) = Answer::decode(&body)
                {
                    answered.insert(node.to_owned(), answer);
                }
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

    /// Takes what another run left in the bucket out of it.
    pub(super) async fn forget_run(&self, run: &str) {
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

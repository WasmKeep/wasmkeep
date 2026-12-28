//! A node answers what a command asks through the bucket ([`crate::asks`]).
use super::*;
use crate::asks::{Answer, Ask, Call, Called, Carried, JobCall, Terms};
use crate::cluster::sealing::NotOpened;
use crate::sealed::{DataKey, ObjectName};

/// The class of a map's operator, and the path of its calls.
const OPERATOR: &str = "operator";
const CALLS: &str = "/wasmkeep-map-operator/v1/";
/// The calls that a command may ask for.
const OPS: [&str; 2] = ["check", "repair"];

/// Requests being answered, by key.
pub(super) type Active = Arc<std::sync::Mutex<std::collections::HashSet<String>>>;

/// Answers the requests that came with the last listing, each in a task of its own. One
/// that is being answered is listed again while its call runs, and left alone; one whose
/// answer could not be written is listed again, and tried again.
pub(super) fn pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, active: &Active) {
    for key in cluster.take_asks() {
        let lock = || active.lock().unwrap_or_else(|p| p.into_inner());
        if !lock().insert(key.clone()) {
            continue;
        }
        let (inner, cluster, active) = (Arc::clone(inner), Arc::clone(cluster), Arc::clone(active));
        tokio::spawn(async move {
            if let Err(error) = answer(&inner, &cluster, &key).await {
                tracing::warn!(
                    key,
                    error,
                    "a command's request was not answered; tried again"
                );
                cluster.look_for_asks_again();
            }
            let mut active = active.lock().unwrap_or_else(|p| p.into_inner());
            active.remove(&key);
        });
    }
}

async fn answer(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    key: &str,
) -> Result<(), String> {
    // Gone: the command has what it wanted, or gave up.
    let Some(body) = cluster.restore_object(key, crate::asks::MAX_BODY).await? else {
        return Ok(());
    };
    // Of another version, whose nodes know it.
    let Some(ask) = Ask::decode(&body) else {
        return Ok(());
    };
    let deploy = || inner.deploy_seq.load(std::sync::atomic::Ordering::Acquire);
    // Only a node that runs what the command has looked at settles, or makes the call.
    let this = deploy() == ask.deploy;
    let settled = match ask.held.is_empty() {
        true => None,
        false if !this => Some(Err("it runs another deploy".into())),
        false => Some(settle(inner, &ask.held).await),
    };
    let call = match ask.call {
        Some(call) if this => {
            let terms = Terms {
                deploy: ask.deploy,
                within_ms: ask.within_ms,
            };
            Some(readable(cluster, key, call, terms).await?)
        }
        _ => None,
    };
    let called = match call {
        // Said by each node: whoever asks reads one.
        Some(Err(why)) => Some(Carried::Plain(Called::Failed(why))),
        // A frontend-only or older service must leave the shared job claim
        // available to a node that installed the scheduler for this app.
        Some(Ok((Call::Job(_), under))) if inner.scheduler.is_none() => {
            let called = Called::Failed("this service does not run scheduled jobs".into());
            Some(match under {
                Some(under) => sealed_answer(cluster, key, &called, &under),
                None => Carried::Plain(called),
            })
        }
        Some(Ok((call, under))) if cluster.claim_ask(key).await? => {
            let run = &ask.run;
            match &call {
                Call::Map { map, op, .. } => tracing::info!(
                    run,
                    map,
                    op,
                    "a command asks for a call to a map's operator"
                ),
                Call::Job(_) => tracing::info!(run, "a command asks for a scheduled job operation"),
            }
            let called = match cluster.claimed_in_time(key, ask.within_ms).await? {
                true => made(inner, ask.deploy, &call).await,
                false => Called::Failed("the request came too late to this node".into()),
            };
            Some(match under {
                Some(under) => sealed_answer(cluster, key, &called, &under),
                None => Carried::Plain(called),
            })
        }
        _ => None,
    };
    // Read last: what was said above is of this deploy, or the command sees that another
    // came.
    let answer = Answer {
        deploy: deploy(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        settled,
        called,
    };
    cluster.write_answer(key, answer.encode()).await
}

/// The call of the request at `key`, which was made on `terms`, and the data key that its
/// answer is sealed under, if it came sealed: at hand before the call is made. Or, in words
/// for whoever asked, why this node makes none. `Err`: it cannot tell yet, and the request is
/// looked at again.
async fn readable(
    cluster: &Arc<Cluster>,
    key: &str,
    call: Carried<Call>,
    terms: Terms,
) -> Result<Result<(Call, Option<Arc<DataKey>>), String>, String> {
    let sealing = cluster.sealing();
    let epoch = cluster.lease_epoch();
    if sealing.on() {
        // As before an actor is acquired: known in this epoch.
        sealing.gate(epoch).await.map_err(|e| said_of(&e))?;
    }
    let object = match (call, sealing.encrypts()) {
        (_, None) => return Err("how the app is encrypted is not known here yet".into()),
        (Carried::Plain(call), Some(false)) => return Ok(Ok((call, None))),
        (Carried::Plain(_), Some(true)) => {
            return Ok(Err(
                "the app is encrypted in the bucket, and the request was not: \
                               run the command again, with this version of wasmkeep"
                    .into(),
            ));
        }
        (Carried::Sealed(object), Some(_)) => object,
    };
    let name = ObjectName::asked(cluster.state_root(), crate::asks::id_of(key));
    let words = match sealing.open_words(epoch, name, key, object).await {
        Ok(words) => words,
        Err(NotOpened::TakenNoMore(_)) => {
            return Ok(Err("the app's data key was rotated since: run the \
                                       command again"
                .into()));
        }
        Err(NotOpened::Refused(why) | NotOpened::Bucket(why)) => return Err(why),
        Err(NotOpened::Corrupt(why) | NotOpened::NoKey(why)) => return Ok(Err(why)),
    };
    let Some((call, sealed_for)) = crate::asks::call_in(&words) else {
        return Ok(Err("this node does not know such a call".into()));
    };
    let of_its_time = cluster
        .asked_at(key)
        .await?
        .is_some_and(|at| crate::asks::is_of_its_time(key, at));
    if sealed_for != terms || !of_its_time {
        return Ok(Err(
            "the request is not as it was made, or was put back: run the command \
                       again. If this comes again, the clock of the machine that it runs on is \
                       wrong"
                .into(),
        ));
    }
    let under = sealing.words_key()?;
    Ok(Ok((call, Some(under))))
}

fn said_of(e: &OwnershipError) -> String {
    match e {
        OwnershipError::Unavailable(why)
        | OwnershipError::Refused(why)
        | OwnershipError::Broken(why) => why.clone(),
        OwnershipError::NotOwner { .. } | OwnershipError::Elsewhere { .. } => {
            "this node may not say now".into()
        }
    }
}

/// What came of a call that was asked for sealed: sealed, or not said at all.
fn sealed_answer(
    cluster: &Arc<Cluster>,
    key: &str,
    called: &Called,
    under: &DataKey,
) -> Carried<Called> {
    let name = cluster.answer_name(key);
    let words = crate::asks::words_of(called);
    match crate::sealed::seal(under, &name, words) {
        Ok(object) => Carried::Sealed(object),
        Err(failed) => Carried::Plain(Called::Failed(format!(
            "the call was made, and its answer could not be encrypted: {}",
            failed.error
        ))),
    }
}

/// How long the events that were running when the hold came may take to end: as long as
/// one may run, and something for those that wait behind it.
const SETTLE_MARGIN: Duration = Duration::from_secs(10);

/// Whether nothing of before the hold of these maps (`CLASS/MAP`) runs on this node.
///
/// Every event takes its class anew when it begins, so one that begins after the deploy
/// was taken over runs with its configuration. What may still run without the hold is an
/// event that began before: a job behind it in its actor's queue runs once it has ended.
async fn settle(inner: &Arc<ServiceInner>, maps: &[String]) -> Result<(), String> {
    let mut classes = std::collections::BTreeSet::new();
    for held in maps {
        let (class, map) = held.split_once('/').ok_or("not a map")?;
        // A node without the class (a front alone) runs none of its actors.
        let Some(served) = read(&inner.classes).get(class).cloned() else {
            continue;
        };

        let hold = served.env.get(crate::apps::hold::HOLD);
        if !hold.is_some_and(|v| crate::apps::hold::names(v, map)) {
            return Err(format!("it runs class {class} without the hold of {map}"));
        }
        classes.insert(class);
    }
    let until = tokio::time::Instant::now() + inner.wall + SETTLE_MARGIN;
    let mut ended = std::collections::HashSet::new();
    loop {
        let addresses = inner.mailboxes.addresses().into_iter();
        let left: Vec<_> = addresses
            .filter(|a| classes.contains(a.class()) && !ended.contains(a))
            .collect();
        if left.is_empty() {
            return Ok(());
        }
        let jobs = left.into_iter().map(|address| async move {
            let done = inner
                .mailboxes
                .submit_if_resident(&address, |state: &mut ActorState| {
                    Box::pin(async move {
                        // The instance of before goes, and what it had begun with it. A
                        // class that a later deploy removed is gone as well.
                        let _ = state.refresh_class().await;
                    })
                });
            let done = tokio::time::timeout_at(until, done).await;
            (address, done)
        });
        for (address, done) in futures_util::future::join_all(jobs).await {
            match done {
                Ok(Ok(())) => {
                    ended.insert(address);
                }
                Ok(Err(MailboxError::Closed(_))) => return Err("it is stopping".into()),
                // Its queue is full, or it left meanwhile: looked at again.
                Ok(Err(_)) => {}
                Err(_) => {
                    return Err(format!(
                        "an event of {}/{} from before the hold has not ended yet",
                        address.class(),
                        address.name()
                    ));
                }
            }
        }
        if tokio::time::Instant::now() >= until {
            return Err("its actors were too busy to be asked".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn made(inner: &Arc<ServiceInner>, deploy: u64, call: &Call) -> Called {
    let (map, op, body) = match call {
        Call::Map { map, op, body } => (map, op, body),
        Call::Job(job) => {
            use super::scheduler::Operation;
            let operation = match job {
                JobCall::Show { name } => Operation::Show(name),
                JobCall::Pause { name } => Operation::Pause(name),
                JobCall::Resume { name } => Operation::Resume(name),
                JobCall::Run { name, request_id } => Operation::Run { name, request_id },
            };
            let service = ActorService {
                inner: Arc::clone(inner),
            };
            return match service.operate_jobs(deploy, operation).await {
                Ok(answer) => Called::Answered(200, answer.to_string().into_bytes()),
                Err(why) => Called::Failed(why),
            };
        }
    };
    if !OPS.contains(&op.as_str()) {
        return Called::Failed(format!("this node knows no call {:?} of an operator", op));
    }
    let request = CallRequest {
        method: "POST".into(),
        path: format!("{CALLS}{op}"),
        headers: Vec::new(),
        body: body.clone(),
    };
    let target = match inner.call_target(&inner.tenant, &format!("{OPERATOR}/{map}")) {
        Ok(target) => target,
        Err(e) => return Called::Failed(said(e)),
    };
    let answered = Arc::clone(inner)
        .call(
            &Caller::Command,
            &Arc::from(Vec::new()),
            target,
            request,
            inner.wall,
            &BodyBudget::one(),
        )
        .await;
    match answered {
        Ok(r) => Called::Answered(r.status, r.body),
        Err(e) => Called::Failed(said(e)),
    }
}

/// Why a call failed, in words.
fn said(e: CallError) -> String {
    match e {
        CallError::InvalidAddress(why) | CallError::Failed(why) => why,
        CallError::Reentrant => "the operator is in this call already".into(),
        CallError::TooLarge => "the request or the answer is too large".into(),
        CallError::Timeout => "the operator did not answer in time".into(),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;
    use crate::guests;

    fn scheduled_service(dir: &std::path::Path) -> ActorService {
        let runtime = crate::test_runtime();
        let scheduler = guests::build_guest("components/scheduler", "wasmkeep_scheduler");
        let target = guests::build_guest("tests/guests/job-target", "job_target");
        let mut manifest = crate::apps::Manifest::parse(&format!(
            "wasmkeep-manifest 2\nclass worker {}\naccess worker internal\n",
            "a".repeat(64)
        ))
        .unwrap();
        manifest.jobs.insert(
            "nightly".into(),
            wasmkeep_sdk::jobs::Job {
                cron: "0 0 1 1 *".into(),
                timezone: "UTC".into(),
                class: "worker".into(),
                actor: "main".into(),
                path: "/ok".into(),
                attempts: 1,
                timeout_seconds: 1,
            },
        );
        manifest.job_continuity.insert("nightly".into(), 1);
        let mut config = ActorConfig::new(dir);
        config.no_alarms = true;
        config.access.set("worker", crate::Access::Internal);
        ActorService::with_scheduler(
            runtime.clone(),
            config,
            vec![("worker".into(), guests::compile(&runtime, &target), target)],
            Some((
                guests::compile(&runtime, &scheduler),
                scheduler,
                super::super::scheduler::Version { seq: 7, manifest },
            )),
            false,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_claimed_job_uses_the_requested_deploy_and_the_typed_operator() {
        let dir = tempfile::tempdir().unwrap();
        let service = scheduled_service(dir.path());
        let wire = br#"{"run":"r1","deploy":6,"within_ms":20000,"call":{"job":{"op":"show","name":"nightly"}}}"#;
        let ask = Ask::decode(wire).unwrap();
        let Some(Carried::Plain(call)) = ask.call else {
            panic!("plain job call");
        };
        // The node moved to 7 after this request was selected/claimed at 6.
        assert_eq!(
            made(&service.inner, ask.deploy, &call).await,
            Called::Failed("deploy changed".into())
        );
        assert!(service.inner.mailboxes.addresses().is_empty());
        let Called::Answered(200, body) = made(&service.inner, 7, &call).await else {
            panic!("the typed operator did not answer");
        };
        let shown: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(shown["sequence"], 7);
        assert_eq!(shown["job"]["name"], "nightly");
        assert!(
            service
                .inner
                .mailboxes
                .addresses()
                .iter()
                .all(|a| a.class() == wasmkeep_sdk::jobs::SCHEDULER_CLASS)
        );
        service.shutdown(Duration::from_secs(3)).await;
    }

    #[tokio::test]
    async fn an_unsupported_node_leaves_the_job_claim_for_a_capable_node() {
        use object_store::{ObjectStore, ObjectStoreExt as _};
        use wasmkeep_cluster::state_root::StateRoot;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = StateRoot::new("", "default", "default");
        let cluster = |id: &str| {
            let mut config =
                crate::ClusterConfig::over_one_client(id, "http://127.0.0.1:9", Arc::clone(&store));
            config.sealing.on = false;
            config.heartbeat = Duration::from_millis(100);
            config.lease = crate::LeaseConfig::new(4_000, 200, 200, 100).unwrap();
            Cluster::new(&config, &root).unwrap()
        };
        let (front, worker) = (cluster("front-only"), cluster("job-worker"));
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let mut config = ActorConfig::new(dirs[0].path());
        config.no_alarms = true;
        config.deploy_seq = 7;
        let unsupported = ActorService::new(crate::test_runtime(), config, Vec::new()).unwrap();
        let supported = scheduled_service(dirs[1].path());
        let key = crate::asks::key(&root, &wasmkeep_cluster::control::new_ordered_request_id());
        let ask = Ask {
            run: "mixed".into(),
            deploy: 7,
            within_ms: 60_000,
            held: Vec::new(),
            call: Some(Carried::Plain(Call::Job(JobCall::Show {
                name: "nightly".into(),
            }))),
        };
        store
            .put(&key.clone().into(), ask.encode().into())
            .await
            .unwrap();
        answer(&unsupported.inner, &front, &key).await.unwrap();
        let claim = crate::asks::claim_key(&key);
        assert!(
            matches!(
                store.head(&claim.clone().into()).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "a node without the scheduler must not claim the job"
        );
        let read = async |node: &str| {
            let at = crate::asks::answer_key(&key, node);
            let body = store.get(&at.into()).await.unwrap().bytes().await.unwrap();
            Answer::decode(&body).unwrap()
        };
        assert_eq!(
            read("front-only").await.called,
            Some(Carried::Plain(Called::Failed(
                "this service does not run scheduled jobs".into()
            )))
        );
        assert!(unsupported.inner.mailboxes.addresses().is_empty());
        tokio::time::timeout(Duration::from_secs(10), async {
            worker.identity().await.unwrap();
            while worker.not_ready().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the supported worker became ready");
        answer(&supported.inner, &worker, &key).await.unwrap();
        let claimed = store
            .get(&claim.into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&claimed[..], b"job-worker\n");
        let Some(Carried::Plain(Called::Answered(200, body))) = read("job-worker").await.called
        else {
            panic!("the capable node must answer the same request");
        };
        let shown: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(shown["sequence"], 7);
        assert_eq!(shown["job"]["name"], "nightly");
        drop((front, worker));
        unsupported.shutdown(Duration::from_secs(3)).await;
        supported.shutdown(Duration::from_secs(3)).await;
    }
}

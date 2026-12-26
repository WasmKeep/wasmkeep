//! A node answers what a command asks through the bucket ([`crate::asks`]).
use super::*;
use crate::asks::{Answer, Ask, Called};

/// The class of a map's operator, and the path of its calls.
const OPERATOR: &str = "operator";
const CALLS: &str = "/wasmkeep-map-operator/v1/";
/// The calls that a command may ask for.
const OPS: [&str; 1] = ["check"];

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
    // Only a node that runs what the command has looked at makes the call.
    let called = if deploy() == ask.deploy && cluster.claim_ask(key).await? {
        let (run, map, op) = (&ask.run, &ask.call.map, &ask.call.op);
        tracing::info!(
            run,
            map,
            op,
            "a command asks for a call to a map's operator"
        );
        Some(match cluster.claimed_in_time(key, ask.within_ms).await? {
            true => call(inner, &ask).await,
            false => Called::Failed("the request came too late to this node".into()),
        })
    } else {
        None
    };
    // After the call: the version that it was made with, or a later one.
    let answer = Answer {
        deploy: deploy(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        called,
    };
    cluster.write_answer(key, answer.encode()).await
}

async fn call(inner: &Arc<ServiceInner>, ask: &Ask) -> Called {
    let call = &ask.call;
    if !OPS.contains(&call.op.as_str()) {
        return Called::Failed(format!(
            "this node knows no call {:?} of an operator",
            call.op
        ));
    }
    let request = CallRequest {
        method: "POST".into(),
        path: format!("{CALLS}{}", call.op),
        headers: Vec::new(),
        body: call.body.clone(),
    };
    let target = match inner.call_target(&inner.tenant, &format!("{OPERATOR}/{}", call.map)) {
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

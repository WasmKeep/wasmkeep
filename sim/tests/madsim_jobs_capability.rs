//! Bounded interleavings of service preparation, lease payload capture and
//! delayed publication. Uses the real Membership payload/NodeInfo codec.
//! Already captured payloads may land after shutdown; new ones must withdraw.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use wasmkeep_cluster::lease::{BucketError, Clock};
use wasmkeep_cluster::membership::{Directory, Membership, NodeInfo};
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};

struct Empty;
impl Directory for Empty {
    async fn list(&self, _: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Ok(vec![])
    }
    async fn read(&self, _: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
        Ok(vec![])
    }
}
struct Time;
impl Clock for Time {
    fn now_ms(&self) -> u64 {
        1_000
    }
    fn steady_ms(&self) -> u64 {
        1_000
    }
}

// Preparation is ordered: link, selected snapshot, controller, publish source,
// then stop. The independent lease writer captures and publishes three times.
fn traces(prepare: usize, writer: usize, trace: &mut Vec<bool>, all: &mut Vec<Vec<bool>>) {
    if prepare == 5 && writer == 6 {
        all.push(trace.clone());
        return;
    }
    if prepare < 5 {
        trace.push(true);
        traces(prepare + 1, writer, trace, all);
        trace.pop();
    }
    if writer < 6 {
        trace.push(false);
        traces(prepare, writer + 1, trace, all);
        trace.pop();
    }
}

fn run(trace: &[bool], advertise_build_constant: bool) -> Result<bool, &'static str> {
    let member = Membership::new(Empty, Time, "node", "http://node:1", 3_000, 0).unwrap();
    if advertise_build_constant {
        member.set_jobs_source(Box::new(|| true));
    }
    let ready = Arc::new(AtomicBool::new(false));
    let mut phase = 0;
    let mut pending: Option<(Vec<u8>, usize)> = None;
    let mut delayed_after_stop = false;
    for prepare in trace {
        if *prepare {
            phase += 1;
            match phase {
                4 => {
                    ready.store(true, Ordering::Release);
                    let source = Arc::clone(&ready);
                    member.set_jobs_source(Box::new(move || source.load(Ordering::Acquire)));
                }
                5 => ready.store(false, Ordering::Release),
                _ => {}
            }
        } else if let Some((body, captured_at)) = pending.take() {
            let advertised = NodeInfo::decode(&body).unwrap().can_run_jobs;
            if advertised && captured_at != 4 {
                return Err("jobs captured before preparation or after stop");
            }
            delayed_after_stop |= advertised && phase == 5;
        } else {
            let mut body = NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("process".into()),
                written_at_ms: 1_000,
            }
            .encode();
            body.extend(member.lease_payload());
            pending = Some((body, phase));
        }
    }
    Ok(delayed_after_stop)
}

#[test]
fn jobs_advertisement_waits_for_service_preparation_and_withdraws_on_stop() {
    let mut all = vec![];
    traces(0, 0, &mut vec![], &mut all);
    assert_eq!(all.len(), 462);
    let mut delayed = false;
    let mut caught_early_build_advertisement = false;
    for trace in all {
        delayed |= run(&trace, false).expect("service readiness must guard every new payload");
        caught_early_build_advertisement |= run(&trace, true).is_err();
    }
    assert!(
        delayed,
        "model must include a prepared lease landing after stop"
    );
    assert!(
        caught_early_build_advertisement,
        "generic build-constant publication must be detected"
    );
}

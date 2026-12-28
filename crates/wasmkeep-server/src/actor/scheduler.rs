//! The deploy follower owns the snapshot. Production installation remains gated.
use super::*;
use wasmkeep_sdk::jobs::{self, SCHEDULER_CLASS};

mod admission;
mod artifact;
mod reconcile;
pub(super) use reconcile::Reconciler;
// The bucket adapter uses this entry point; production still installs no scheduler.
mod operator;
pub(in crate::actor) use operator::Operation;

pub(super) struct Version {
    pub seq: u64,
    pub manifest: crate::apps::Manifest,
}

pub(super) fn component_bytes() -> &'static [u8] {
    artifact::bytes()
}

pub(super) fn jobs_source(
    service: std::sync::Weak<ServiceInner>,
) -> wasmkeep_cluster::membership::JobsSource {
    Box::new(move || {
        service.upgrade().is_some_and(|inner| {
            inner.scheduler.is_some()
                && !inner
                    .shutting_down
                    .load(std::sync::atomic::Ordering::Acquire)
                && inner
                    .scheduler_reconcile
                    .as_ref()
                    .is_some_and(|r| r.running())
        })
    })
}

impl ServiceInner {
    pub(super) fn job_version(&self) -> Option<Arc<Version>> {
        let version = read_lock(self.scheduler.as_ref()?);
        if self
            .deploy_behind
            .load(std::sync::atomic::Ordering::Acquire)
            || version.seq != self.deploy_seq.load(std::sync::atomic::Ordering::SeqCst)
        {
            self.deploy_wakeup.notify_one();
            return None;
        }
        Some(Arc::clone(&version))
    }

    pub(super) fn current_job(&self, me: &ActorAddress) -> Option<String> {
        if me.class() != SCHEDULER_CLASS || me.tenant() != self.tenant {
            return None;
        }
        let version = self.job_version()?;
        let manifest = &version.manifest;
        let definition = match manifest.jobs.get(me.name()) {
            Some(job) => {
                let zone = if job.timezone == "UTC" {
                    &[][..]
                } else {
                    manifest.zones.get(&job.timezone)?.as_ref()
                };
                let continuity = *manifest.job_continuity.get(me.name())?;
                if continuity == 0 || continuity > version.seq {
                    return None;
                }
                Some((continuity, job, zone))
            }
            None => None,
        };
        Some(jobs::current_job(
            &self.metrics_identity.app,
            version.seq,
            definition,
        ))
    }
}

// Production services still install no scheduler. The isolated service
// can opt into reconciliation through the same bounded command pass.
mod commands {
    use super::*;
    use futures_util::{StreamExt, stream};
    use serde_json::Value as Json;
    use serde_json::json;
    use std::collections::BTreeMap;

    const PARALLEL: usize = 16;

    impl ActorService {
        pub(in crate::actor) async fn job_command(
            &self,
            seq: u64,
            name: &str,
            op: &str,
            body: &[u8],
        ) -> Result<Json, String> {
            let target = self
                .inner
                .call_target(&self.inner.tenant, &format!("{SCHEDULER_CLASS}/{name}"))
                .map_err(|e| e.to_string())?;
            let request = CallRequest {
                method: "POST".into(),
                path: format!("{}{seq}/{op}", jobs::CONTROL),
                headers: vec![],
                body: body.to_vec(),
            };
            let reply = Arc::clone(&self.inner)
                .call(
                    &Caller::Command,
                    &Arc::from([]),
                    target,
                    request,
                    Duration::from_secs(35),
                    &BodyBudget::one(),
                )
                .await
                .map_err(|e| e.to_string())?;
            if reply.status != 200 {
                return Err(String::from_utf8_lossy(&reply.body).into_owned());
            }
            serde_json::from_slice(&reply.body).map_err(|e| e.to_string())
        }

        async fn each_job(
            &self,
            version: &Version,
            op: &str,
        ) -> BTreeMap<String, Result<Json, String>> {
            let names: Vec<_> = version.manifest.jobs.keys().cloned().collect();
            let seq = version.seq;
            stream::iter(names)
                .map(|name: String| async move {
                    let answer = self.job_command(seq, &name, op, &[]).await;
                    (name, answer)
                })
                .buffer_unordered(PARALLEL)
                .collect()
                .await
        }

        /// A complete pass returns no failures. It is safe to repeat all of it.
        pub(in crate::actor) async fn apply_jobs(
            &self,
            version: &Version,
        ) -> BTreeMap<String, String> {
            self.each_job(version, "apply")
                .await
                .into_iter()
                .filter_map(|(name, result)| Some((name, result.err()?)))
                .collect()
        }

        pub(in crate::actor) async fn list_jobs(&self, version: &Version) -> Json {
            let rows: Vec<_> = self
                .each_job(version, "show")
                .await
                .into_iter()
                .map(|(name, result)| operator::list_row(version.seq, &name, result))
                .collect();
            json!({"sequence":version.seq, "jobs":rows})
        }
    }
}

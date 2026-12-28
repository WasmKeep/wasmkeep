//! Portable platform bytes, built explicitly by scripts/build-scheduler.py.
//! Production startup does not install this component yet.
#[allow(dead_code, reason = "production installation remains gated separately")]
pub(super) fn bytes() -> &'static [u8] {
    include_bytes!("../../../components/scheduler/wasmkeep_scheduler.wasm")
}

#[cfg(test)]
mod tests {
    use super::super::{Operation, Version};
    use crate::{ActorConfig, ActorService, apps::Manifest, guests};
    use std::{collections::BTreeMap, path::Path, time::Duration};
    use wasmkeep_sdk::jobs::Job;

    fn service(dir: &Path) -> ActorService {
        let runtime = crate::test_runtime();
        let mut config = ActorConfig::new(dir);
        config.no_alarms = true;
        let mut manifest = Manifest::parse(&format!(
            "wasmkeep-manifest 2\nclass worker {}\naccess worker internal\n",
            "a".repeat(64)
        ))
        .unwrap();
        manifest.jobs = BTreeMap::from([(
            "nightly".into(),
            Job {
                cron: "0 3 * * *".into(),
                timezone: "UTC".into(),
                class: "worker".into(),
                actor: "main".into(),
                path: "/ok".into(),
                attempts: 3,
                timeout_seconds: 10,
            },
        )]);
        manifest.assign_job_continuity(None, 1);
        let target = guests::build_guest("tests/guests/job-target", "job_target");
        let scheduler = super::bytes();
        ActorService::with_scheduler(
            runtime.clone(),
            config,
            vec![("worker".into(), guests::compile(&runtime, &target), target)],
            Some((
                guests::compile(&runtime, scheduler),
                scheduler.to_vec(),
                Version { seq: 7, manifest },
            )),
            false,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn embedded_scheduler_keeps_pause_and_repairs_alarm_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let first = service(dir.path());
        let paused = first
            .operate_jobs(7, Operation::Pause("nightly"))
            .await
            .unwrap();
        assert_eq!(paused["sequence"], 7);
        assert_eq!(paused["job"]["paused"], true);
        first.shutdown(Duration::from_secs(3)).await;
        drop(first);
        let restarted = service(dir.path());
        let shown = restarted
            .operate_jobs(7, Operation::Show("nightly"))
            .await
            .unwrap();
        assert_eq!(shown["sequence"], 7);
        assert_eq!(shown["job"]["paused"], true);
        assert!(shown["job"]["wake_ms"].is_null());
        let resumed = restarted
            .operate_jobs(7, Operation::Resume("nightly"))
            .await
            .unwrap();
        assert_eq!(resumed["job"]["paused"], false);
        assert!(resumed["job"]["wake_ms"].as_u64().is_some());
        restarted.shutdown(Duration::from_secs(3)).await;
    }
}

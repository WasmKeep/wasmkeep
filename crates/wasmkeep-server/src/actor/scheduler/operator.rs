//! Typed platform operations. The transport must authenticate the operator before
//! reaching this actor-internal API; it cannot supply an actor address or caller.
use super::*;
use serde_json::{Value as Json, json};

#[derive(Clone, Copy, Debug)]
pub(in crate::actor) enum Operation<'a> {
    #[cfg_attr(not(test), allow(dead_code))] // bucket requests carry one job each
    List,
    Show(&'a str),
    Pause(&'a str),
    Resume(&'a str),
    Run {
        name: &'a str,
        request_id: &'a str,
    },
}

impl ActorService {
    /// One snapshot binds the names and every call to the requested deploy.
    /// A timeout leaves the outcome unknown: a submitted mailbox event can
    /// still commit. The caller must check `show` before assuming failure.
    pub(in crate::actor) async fn operate_jobs(
        &self,
        expected_sequence: u64,
        operation: Operation<'_>,
    ) -> Result<Json, String> {
        if self.inner.scheduler.is_none() {
            return Err("this service does not run scheduled jobs".into());
        }
        let version = self
            .inner
            .job_version()
            .ok_or("job snapshot is unavailable")?;
        if version.seq != expected_sequence {
            return Err("deploy changed".into());
        }
        let (name, op, body) = match operation {
            Operation::List => return Ok(self.list_jobs(&version).await),
            Operation::Show(name) => (name, "show", &[][..]),
            Operation::Pause(name) => (name, "pause", &[][..]),
            Operation::Resume(name) => (name, "resume", &[][..]),
            Operation::Run { name, request_id } => (name, "run", request_id.as_bytes()),
        };
        if !wasmkeep_runtime::is_identifier(name) {
            return Err("invalid job name".into());
        }
        if !version.manifest.jobs.contains_key(name) {
            return Err("missing job".into());
        }
        // The typed request is already UTF-8. Bound its bytes, as the
        // scheduler does, before opening a mailbox or changing its row.
        if op == "run" && (body.is_empty() || body.len() > 128) {
            return Err("request id must contain 1 to 128 UTF-8 bytes".into());
        }
        if op == "run" && self.inner.trial {
            return Err("this app is a trial: its schedules are off, and a job is not run".into());
        }
        if op == "run" && self.inner.no_alarms {
            return Err("this node cannot run a job with --no-alarms".into());
        }
        let answer = self.job_command(version.seq, name, op, body).await?;
        checked_answer(version.seq, name, answer)
    }

    /// Tests: accepts a manual run on a node with `no_alarms`, which refuses it from an
    /// operator. No alarm fires there, so it stays accepted and not started.
    ///
    /// # Errors
    /// The scheduler's.
    #[doc(hidden)]
    pub async fn accept_job_run(&self, name: &str, request: &str) -> Result<Json, String> {
        let version = self.inner.job_version().ok_or("no job snapshot")?;
        let answer = self
            .job_command(version.seq, name, "run", request.as_bytes())
            .await?;
        checked_answer(version.seq, name, answer)
    }
}

fn checked_answer(sequence: u64, name: &str, answer: Json) -> Result<Json, String> {
    if answer["sequence"].as_u64() != Some(sequence) || answer["job"]["name"].as_str() != Some(name)
    {
        return Err("job answer does not match the requested sequence and name".into());
    }
    Ok(answer)
}

pub(super) fn list_row(sequence: u64, name: &str, answer: Result<Json, String>) -> Json {
    match answer.and_then(|answer| checked_answer(sequence, name, answer)) {
        Ok(mut answer) => answer["job"].take(),
        Err(reason) => json!({"name":name, "unavailable":true, "reason":reason}),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::guests;
    use futures_util::FutureExt as _;
    use std::collections::BTreeMap;

    fn service(dir: &std::path::Path) -> ActorService {
        let runtime = crate::test_runtime();
        let bytes = crate::actor::scheduler::component_bytes().to_vec();
        let target = guests::build_guest("tests/guests/job-target", "job_target");
        let mut manifest = crate::apps::Manifest::parse(&format!(
            "wasmkeep-manifest 2\nclass worker {}\naccess worker internal\n",
            "a".repeat(64)
        ))
        .unwrap();
        let job = jobs::Job {
            cron: "0 0 1 1 *".into(),
            timezone: "UTC".into(),
            class: "worker".into(),
            actor: "main".into(),
            path: "/ok".into(),
            attempts: 1,
            timeout_seconds: 1,
        };
        manifest.jobs = BTreeMap::from([("second".into(), job.clone()), ("first".into(), job)]);
        manifest.assign_job_continuity(None, 1);
        let version = Version { seq: 7, manifest };
        let mut config = ActorConfig::new(dir);
        config.access.set("worker", crate::Access::Internal);
        ActorService::with_scheduler(
            runtime.clone(),
            config,
            vec![("worker".into(), guests::compile(&runtime, &target), target)],
            Some((guests::compile(&runtime, &bytes), bytes, version)),
            false,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn an_absent_scheduler_is_unsupported_even_for_an_empty_list() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = ActorConfig::new(dir.path());
        config.no_alarms = true;
        let service = ActorService::new(crate::test_runtime(), config, Vec::new()).unwrap();
        let answer = service.operate_jobs(0, Operation::List).await;
        service.shutdown(Duration::from_secs(3)).await;
        assert_eq!(
            answer,
            Err("this service does not run scheduled jobs".into())
        );
    }

    #[test]
    fn mismatched_and_failed_answers_cannot_become_another_jobs_row() {
        let expected = json!({"sequence":7, "job":{"name":"first", "paused":true}});
        assert_eq!(
            checked_answer(7, "first", expected.clone()).unwrap(),
            expected
        );
        assert_eq!(list_row(7, "first", Ok(expected.clone())), expected["job"]);
        for answer in [
            json!({"sequence":8, "job":{"name":"first"}}),
            json!({"sequence":7, "job":{"name":"second"}}),
            json!({"sequence":"7", "job":{"name":"first"}}),
            json!({"sequence":7}),
            json!({"duplicate":true}),
            Json::Null,
        ] {
            assert!(checked_answer(7, "first", answer.clone()).is_err());
            let row = list_row(7, "first", Ok(answer));
            assert_eq!(row["name"], "first");
            assert_eq!(row["unavailable"], true);
            assert!(row["reason"].as_str().is_some());
        }
        assert_eq!(
            list_row(7, "first", Err("mailbox timed out".into())),
            json!({"name":"first", "unavailable":true, "reason":"mailbox timed out"})
        );
    }

    #[tokio::test]
    async fn operator_gates_reject_before_opening_a_job() {
        let dir = tempfile::tempdir().unwrap();
        let svc = service(dir.path());
        assert_eq!(
            svc.operate_jobs(6, Operation::Pause("first")).await,
            Err("deploy changed".into())
        );
        for name in ["", "../first", "First", "bad name", "_jobs"] {
            assert_eq!(
                svc.operate_jobs(7, Operation::Show(name)).await,
                Err("invalid job name".into())
            );
        }
        assert_eq!(
            svc.operate_jobs(7, Operation::Show("missing")).await,
            Err("missing job".into())
        );
        for request_id in ["".to_owned(), "é".repeat(65)] {
            assert_eq!(
                svc.operate_jobs(
                    7,
                    Operation::Run {
                        name: "first",
                        request_id: &request_id
                    }
                )
                .await,
                Err("request id must contain 1 to 128 UTF-8 bytes".into())
            );
        }
        svc.inner
            .deploy_behind
            .store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(
            svc.operate_jobs(7, Operation::List).await,
            Err("job snapshot is unavailable".into())
        );
        assert!(svc.inner.deploy_wakeup.notified().now_or_never().is_some());
        assert!(svc.inner.mailboxes.addresses().is_empty());
        svc.shutdown(Duration::from_secs(3)).await;
    }

    #[tokio::test]
    async fn typed_operations_keep_identity_pause_and_manual_deduplication() {
        let dir = tempfile::tempdir().unwrap();
        let svc = service(dir.path());
        let shown = svc.operate_jobs(7, Operation::Show("first")).await.unwrap();
        assert_eq!(shown["sequence"], 7);
        assert_eq!(shown["job"]["name"], "first");
        let paused = svc
            .operate_jobs(7, Operation::Pause("first"))
            .await
            .unwrap();
        assert_eq!(paused["job"]["paused"], true);
        let resumed = svc
            .operate_jobs(7, Operation::Resume("first"))
            .await
            .unwrap();
        assert_eq!(resumed["job"]["paused"], false);
        let request_id = "é".repeat(64);
        let op = Operation::Run {
            name: "first",
            request_id: &request_id,
        };
        let started = svc.operate_jobs(7, op).await.unwrap();
        assert!(started["job"]["active"].is_object());
        let duplicate = svc.operate_jobs(7, op).await.unwrap();
        assert_eq!(duplicate["duplicate"], true);
        // The alarm can finish before the next command.
        let same_run = |row: &Json| {
            assert!(
                row["active"] == started["job"]["active"]
                    || row["last"]["run"] == started["job"]["active"]
            );
        };
        same_run(&duplicate["job"]);
        let listed = svc.operate_jobs(7, Operation::List).await.unwrap();
        assert_eq!(listed["sequence"], 7);
        assert_eq!(listed["jobs"][0]["name"], "first");
        assert_eq!(listed["jobs"][1]["name"], "second");
        same_run(&listed["jobs"][0]);
        svc.shutdown(Duration::from_secs(3)).await;
    }
}

//! One reconciliation task per service. The desired sequence is not a
//! completion record: a newly started service always makes a complete pass.
use super::super::{ActorService, ServiceInner};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Mutex, Weak};
use std::time::Duration;
use tokio::sync::watch;

pub(in crate::actor) struct Reconciler {
    wanted: watch::Sender<Option<u64>>,
    reported: Mutex<BTreeMap<String, String>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Reconciler {
    pub(in crate::actor) fn new(seq: u64) -> Self {
        Self {
            wanted: watch::Sender::new(Some(seq)),
            task: Mutex::new(None),
            reported: Mutex::default(),
        }
    }

    pub(in crate::actor) fn start(&self, service: Weak<ServiceInner>) {
        let mut task = self.task.lock().unwrap_or_else(|p| p.into_inner());
        if task.is_some() || self.wanted.borrow().is_none() {
            return;
        }
        *task = Some(tokio::spawn(run(self.wanted.subscribe(), move |seq| {
            let inner = service.upgrade();
            async move {
                let Some(inner) = inner else { return true };
                let Some(version) = inner.job_version().filter(|version| version.seq == seq) else {
                    return false;
                };
                let service = ActorService { inner };
                let failed = service.apply_jobs(&version).await;
                let Some(worker) = &service.inner.scheduler_reconcile else {
                    return true;
                };
                worker
                    .reported
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .retain(|job, _| failed.contains_key(job));
                for (job, reason) in &failed {
                    if !worker.first_failure(job, reason) {
                        continue;
                    }
                    tracing::warn!(
                        seq,
                        job,
                        reason,
                        "applying scheduled job failed. Retrying the version"
                    );
                }
                failed.is_empty()
            }
        })));
    }

    pub(in crate::actor) fn report_alarm_error(
        service: Option<&Weak<ServiceInner>>,
        job: &str,
        reason: &str,
        failures: u32,
    ) -> bool {
        // Only current jobs participate in reconciliation. For a removed
        // job the durable alarm failure count already spans retries.
        if let Some(service) = service.and_then(Weak::upgrade)
            && let Some(worker) = &service.scheduler_reconcile
            && service
                .job_version()
                .is_some_and(|v| v.manifest.jobs.contains_key(job))
        {
            return worker.first_failure(job, reason);
        }
        failures == 0
    }

    // A startup pass and the timer can encounter the same unreadable
    // row in either order. Report it once until it changes or clears.
    fn first_failure(&self, job: &str, reason: &str) -> bool {
        let mut reported = self.reported.lock().unwrap_or_else(|p| p.into_inner());
        if reported.get(job).is_some_and(|last| last == reason) {
            return false;
        }
        reported.insert(job.to_owned(), reason.to_owned());
        true
    }

    pub(in crate::actor) fn running(&self) -> bool {
        let task = self.task.lock().unwrap_or_else(|p| p.into_inner());
        task.as_ref().is_some_and(|task| !task.is_finished()) && self.wanted.borrow().is_some()
    }

    pub(in crate::actor) fn request(&self, seq: u64) {
        self.wanted.send_if_modified(|wanted| {
            if wanted.is_some_and(|old| seq > old) {
                *wanted = Some(seq);
                true
            } else {
                false
            }
        });
    }

    pub(in crate::actor) fn stop(&self) {
        self.wanted.send_replace(None);
    }

    pub(in crate::actor) async fn stopped(&self) {
        self.stop();
        let task = self.task.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

async fn run<F, Fut>(mut wanted: watch::Receiver<Option<u64>>, mut apply: F)
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = bool>,
{
    let mut retry = Duration::from_secs(1);
    loop {
        let Some(seq) = *wanted.borrow_and_update() else {
            return;
        };
        // A newer deploy waits for this bounded pass, never starts a
        // second one beside it. Shutdown alone cancels in-flight calls.
        let succeeded = tokio::select! {
            biased;
            _ = wanted.wait_for(Option::is_none) => return,
            result = apply(seq) => result,
        };
        let latest = *wanted.borrow_and_update();
        if latest != Some(seq) {
            retry = Duration::from_secs(1);
            continue;
        }
        if succeeded {
            retry = Duration::from_secs(1);
            if wanted.changed().await.is_err() {
                return;
            }
        } else {
            tokio::select! {
                result = wanted.changed() => {
                    if result.is_err() { return; }
                    retry = Duration::from_secs(1);
                }
                () = tokio::time::sleep(retry) => {
                    retry = (retry * 2).min(Duration::from_secs(60));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::{Semaphore, mpsc};

    async fn received(rx: &mut mpsc::UnboundedReceiver<u64>) -> u64 {
        tokio::time::timeout(Duration::from_secs(65), rx.recv())
            .await
            .expect("reconciliation must make progress")
            .expect("worker still running")
    }

    #[tokio::test(start_paused = true)]
    async fn partial_pass_retries_with_bounded_backoff_and_restart_replays() {
        let (wanted, receiver) = watch::channel(Some(7));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let effects = Arc::new(Mutex::new(Vec::new()));
        let saved = effects.clone();
        let mut attempts = 0;
        let task = tokio::spawn(run(receiver, move |seq| {
            attempts += 1;
            // The first name landed, but the answer/pass was lost.
            saved.lock().unwrap().push((seq, "first"));
            let done = attempts == 9;
            if done {
                saved.lock().unwrap().push((seq, "last"));
            }
            tx.send(seq).unwrap();
            async move { done }
        }));
        assert_eq!(received(&mut rx).await, 7);
        for seconds in [1, 2, 4, 8, 16, 32, 60, 60] {
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_secs(seconds) - Duration::from_millis(1)).await;
            assert!(rx.try_recv().is_err(), "retried before its backoff elapsed");
            tokio::time::advance(Duration::from_millis(1)).await;
            assert_eq!(received(&mut rx).await, 7);
        }
        assert_eq!(effects.lock().unwrap().last(), Some(&(7, "last")));
        wanted.send_replace(None);
        task.await.unwrap();

        // There is no durable completion marker to suppress startup.
        let (wanted, receiver) = watch::channel(Some(7));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(receiver, move |seq| {
            tx.send(seq).unwrap();
            async { true }
        }));
        assert_eq!(received(&mut rx).await, 7);
        wanted.send_replace(None);
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn newer_sequence_supersedes_pending_work_without_overlapping_passes() {
        let (wanted, receiver) = watch::channel(Some(1));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let held = gate.clone();
        let task = tokio::spawn(run(receiver, move |seq| {
            let gate = held.clone();
            tx.send(seq).unwrap();
            async move {
                if seq == 1 {
                    gate.acquire().await.unwrap().forget();
                }
                false
            }
        }));
        assert_eq!(received(&mut rx).await, 1);
        wanted.send_replace(Some(2));
        wanted.send_replace(Some(3));
        tokio::task::yield_now().await;
        assert!(rx.try_recv().is_err(), "a second pass overlapped the first");
        gate.add_permits(1);
        assert_eq!(received(&mut rx).await, 3);
        // Supersede a pending retry immediately, without waiting its delay.
        wanted.send_replace(Some(4));
        assert_eq!(received(&mut rx).await, 4);
        wanted.send_replace(None);
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_an_active_pass_and_starts_no_more_work() {
        let (wanted, receiver) = watch::channel(Some(1));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(receiver, move |seq| {
            tx.send(seq).unwrap();
            std::future::pending::<bool>()
        }));
        assert_eq!(received(&mut rx).await, 1);
        wanted.send_replace(None);
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("shutdown must stop the worker before closing actors")
            .unwrap();
        assert!(rx.recv().await.is_none());
    }
}

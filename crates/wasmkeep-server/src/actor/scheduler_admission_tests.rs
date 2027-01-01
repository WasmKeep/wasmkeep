//! Scheduled calls retain their selected version across a real target mailbox wait.
use super::*;

async fn scheduled(svc: &ActorService, sequence: u64) -> Result<CallResponse, CallError> {
    Arc::clone(&svc.inner)
        .call(
            &Caller::Actor(
                ActorAddress::new("default", CLASS, "digest").unwrap(),
                None,
                None,
            ),
            &Arc::from([]),
            ActorAddress::new("default", "worker", "main").unwrap(),
            CallRequest {
                method: "POST".into(),
                path: "/ok".into(),
                headers: vec![(jobs::SEQUENCE_HEADER.into(), sequence.to_string())],
                body: br#"{"job":"digest","run":"manual:one"}"#.to_vec(),
            },
            Duration::from_secs(8),
            &BodyBudget::one(),
        )
        .await
}

#[tokio::test]
async fn a_job_waiting_in_the_target_mailbox_keeps_its_selected_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let mut first = digest("/ok");
    first
        .manifest
        .jobs
        .get_mut("digest")
        .unwrap()
        .timeout_seconds = u16::from(jobs::MAX_TIMEOUT_SECONDS);
    let next = version(2, first.manifest.jobs.clone());
    let svc = service(dir.path(), true, first);
    let target = ActorAddress::new("default", "worker", "main").unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let barrier = tokio::spawn(svc.inner.mailboxes.submit_wait(
        &target,
        Duration::from_secs(8),
        move |_| {
            Box::pin(async move {
                entered_tx.send(()).unwrap();
                release_rx.await.unwrap();
            })
        },
    ));
    entered_rx.await.unwrap();
    let mut waiting = Box::pin(scheduled(&svc, 1));
    // There is no cluster route wait: polling reaches the resident mailbox's
    // synchronous enqueue before waiting for its answer. The barrier owns it.
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    follow(&svc, next);
    release_tx.send(()).unwrap();
    barrier.await.unwrap().unwrap();
    let result = waiting.await;
    assert!(
        matches!(&result, Err(CallError::Failed(why)) if why == jobs::JOB_NOT_SENT),
        "{result:?}"
    );
    let calls = call(&svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&calls.body).unwrap(),
        serde_json::json!([])
    );
    // The same target and definition are admitted with the new sequence.
    assert_eq!(scheduled(&svc, 2).await.unwrap().status, 200);
    let calls = call(&svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&calls.body)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    svc.shutdown(Duration::from_secs(3)).await;
}

/// The event limiter itself waits for a batched replica lock before it
/// polls the guest future. Its admission context must read the version then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_rechecks_its_version_after_the_limiters_replica_lock() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let cluster = super::super::batched_state_tests::node(&store).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(dir.path());
    config.tenant = "t".into();
    config.no_alarms = true;
    config.batched.insert("worker".into());
    let svc = configured(config, digest("/ok"));
    let target = ActorAddress::new("t", "worker", "main").unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let event = tokio::spawn(svc.inner.mailboxes.submit_wait(
        &target,
        Duration::from_secs(8),
        move |state| {
            Box::pin(async move {
                state.cluster = Some(cluster);
                super::super::batched_state_tests::restored(state).await;
                let mut req = Request::post("/ok").body(()).unwrap();
                req.extensions_mut().insert(crate::cluster::JobDispatch {
                    sequence: 1,
                    name: "digest".into(),
                });
                let admission = state.job_guard(&req).unwrap();
                assert!(admission.refusal().is_none());
                let held = state.held.as_ref().unwrap();
                let replica = Arc::clone(held.replica().unwrap());
                let locked = replica.lock().await;
                let mut limited = Box::pin(super::super::host::limit(
                    super::super::host::Ends::after(Duration::from_secs(8)),
                    super::super::host::Waits::nothing(),
                    Some(held),
                    async { admission.refusal() },
                ));
                assert!(futures_util::poll!(limited.as_mut()).is_pending());
                entered_tx.send(()).unwrap();
                release_rx.await.unwrap();
                drop(locked);
                limited.await.unwrap()
            })
        },
    ));
    entered_rx.await.unwrap();
    follow(&svc, version(2, digest("/ok").manifest.jobs));
    release_tx.send(()).unwrap();
    let refusal = event
        .await
        .unwrap()
        .unwrap()
        .expect("the version changed during the lock wait");
    assert!(refusal.job_unsent);
    assert_eq!(refusal.why, jobs::JOB_NOT_SENT);
    svc.shutdown(Duration::from_secs(3)).await;
}

//! Database lifetime and admission after a guest future is cancelled.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::sync::{Arc, mpsc};
use std::time::Duration;

use tokio::sync::oneshot;
use wasmkeep_runtime::{ActorAddress, BoxError, MailboxConfig, MailboxError, Mailboxes};
use wasmkeep_storage::{Storage, StorageConfig};

use super::{ActorConfig, ActorHost, ActorService, Sockets};

struct Fixture {
    _directory: tempfile::TempDir,
    storage: Storage,
    mailboxes: Mailboxes<ActorHost>,
}

fn address(name: &str) -> ActorAddress {
    ActorAddress::new("tenant", "class", name).unwrap()
}

fn fixture(idle_timeout: Duration) -> Fixture {
    fixture_of(idle_timeout, 1)
}

fn fixture_of(idle_timeout: Duration, max_resident: usize) -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(directory.path()),
        crate::state_dir(&crate::StateRoot::new("", "tenant", "default")),
    );
    let factory_storage = storage.clone();
    let mailboxes = Mailboxes::new_with_residency(
        MailboxConfig {
            idle_timeout,
            max_resident,
            ..MailboxConfig::default()
        },
        move |address: ActorAddress, residency| {
            let storage = factory_storage.clone();
            async move {
                let db = storage.open(address.class(), address.name())?;
                Ok::<_, BoxError>(ActorHost::new(
                    residency.retain(db),
                    Arc::<Sockets>::default(),
                    crate::egress::EgressHooks::default(),
                ))
            }
        },
    );
    Fixture {
        _directory: directory,
        storage,
        mailboxes,
    }
}

async fn within<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("operation did not finish")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_db_work_and_cancelled_drain_preserve_the_connection() {
    let f = fixture(Duration::from_secs(60));
    let actor = address("recover");
    let (started, ready) = oneshot::channel();
    // A dropped sender also releases the worker if an assertion fails.
    let (release, held) = mpsc::channel();
    let interrupted = f.mailboxes.submit(&actor, move |host| {
        Box::pin(async move {
            tokio::time::timeout(
                Duration::from_millis(30),
                host.with_db(move |db| {
                    started.send(()).unwrap();
                    held.recv().unwrap();
                    db.set_meta("after-cancellation", "committed").unwrap();
                }),
            )
            .await
            .is_err()
        })
    });
    within(ready).await.unwrap();
    assert!(within(interrupted).await.unwrap());

    // A second cancellation must not take the saved JoinHandle out of the
    // host. Otherwise the worker's connection is lost again at this await.
    let interrupted_drain = f.mailboxes.submit(&actor, |host| {
        Box::pin(async move {
            tokio::time::timeout(Duration::from_millis(30), host.drain_db())
                .await
                .is_err()
        })
    });
    assert!(within(interrupted_drain).await.unwrap());
    release.send(()).unwrap();

    let recovered = f.mailboxes.submit(&actor, |host| {
        Box::pin(async move {
            host.drain_db().await.unwrap();
            host.with_db(|db| db.meta("after-cancellation"))
                .await
                .unwrap()
                .unwrap()
        })
    });
    assert_eq!(
        within(recovered).await.unwrap().as_deref(),
        Some("committed")
    );
    f.mailboxes.close();
    assert!(f.mailboxes.drained(Duration::from_secs(5)).await);
    assert!(!f.storage.is_open(&f.storage.db_path("class", "recover")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_db_worker_keeps_capacity_until_the_connection_closes() {
    let f = fixture(Duration::from_millis(10));
    let actor = address("retiring");
    let path = f.storage.db_path("class", "retiring");
    let (started, ready) = oneshot::channel();
    let (release, held) = mpsc::channel();
    let interrupted = f.mailboxes.submit(&actor, move |host| {
        Box::pin(async move {
            tokio::time::timeout(
                Duration::from_millis(30),
                host.with_db(move |db| {
                    started.send(()).unwrap();
                    held.recv().unwrap();
                    db.alarm().unwrap();
                }),
            )
            .await
            .is_err()
        })
    });
    within(ready).await.unwrap();
    assert!(within(interrupted).await.unwrap());
    within(async {
        while f.mailboxes.resident() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    // The mailbox and ActorHost are gone, but their detached worker still
    // owns a connection. A new actor must not consume that occupied slot.
    assert!(f.storage.is_open(&path));
    let refused = f
        .mailboxes
        .submit(&address("new"), |_host| Box::pin(async {}))
        .await;
    assert!(matches!(refused, Err(MailboxError::Capacity(_))));
    assert!(!f.storage.db_path("class", "new").exists());
    f.mailboxes.close();
    assert!(!f.mailboxes.drained(Duration::from_millis(30)).await);

    release.send(()).unwrap();
    assert!(f.mailboxes.drained(Duration::from_secs(5)).await);
    // This verifies the actual detached connection eventually closes.
    // Retained<T>'s runtime test separately observes the live reservation
    // count inside the resource destructor, proving the strict drop order.
    assert!(
        !f.storage.is_open(&path),
        "detached connection remained open"
    );
}

pub(super) use crate::guests;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_alarm_refused_for_capacity_retries_after_a_gated_blocker() {
    use std::net::SocketAddr;
    use std::sync::OnceLock;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn request(addr: SocketAddr, method: &str, actor_path: &str) -> (u16, String) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "{method} /actor/test/{actor_path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut response = String::new();
        within(stream.read_to_string(&mut response)).await.unwrap();
        let status = response.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, response)
    }

    fn stored_count(db: &mut wasmkeep_storage::ActorDb, table: &str) -> i64 {
        let rows = db
            .query(&format!("SELECT count(*) FROM {table}"), &[])
            .unwrap();
        match &rows.values[0][0] {
            wasmkeep_storage::SqlValue::Integer(value) => *value,
            _ => panic!("expected an integer count"),
        }
    }

    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    let wasm = WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"));
    let data = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let component = runtime.compile(wasm).unwrap();
    let mut config = ActorConfig::new(data.path());
    config.mailbox.max_resident = 1;
    config.mailbox.idle_timeout = Duration::from_secs(600);
    config.egress.allow.push("127.0.0.1/32".parse().unwrap());
    let service = ActorService::new(
        runtime,
        config,
        vec![("test".into(), component, wasm.clone())],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(crate::serve(listener, service.clone(), async {
        let _ = stopped.await;
    }));

    // Initialize the actor's real schema and persisted alarm, safely outside
    // the test deadline. Only after the blocker is admitted do we make it due.
    let (status, response) = request(addr, "POST", "alarm/alarm?in=86400000").await;
    assert_eq!(status, 200, "{response}");
    let alarm_address = ActorAddress::new("default", "test", "alarm").unwrap();
    let actor_storage = service
        .inner
        .mailboxes
        .submit(&alarm_address, |state| {
            Box::pin(async move { state.storage.clone() })
        })
        .await
        .unwrap();
    let outbound = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let outbound_port = outbound.local_addr().unwrap().port();
    let (entered, admitted) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let gate = tokio::spawn(async move {
        let (mut stream, _) = outbound.accept().await.unwrap();
        let mut headers = Vec::new();
        while !headers.windows(4).any(|part| part == b"\r\n\r\n") {
            let mut part = [0; 1024];
            let count = stream.read(&mut part).await.unwrap();
            assert_ne!(count, 0, "outbound request closed before its headers");
            headers.extend_from_slice(&part[..count]);
        }
        entered.send(()).unwrap();
        let _ = held.await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
    });
    let blocker = tokio::spawn(async move {
        let path = format!("blocker/fetch?url=http%3A%2F%2F127.0.0.1%3A{outbound_port}%2F");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (status, response) = request(addr, "GET", &path).await;
            if status == 200 {
                assert!(response.contains("200:ok"), "{response}");
                return;
            }
            assert_eq!(status, 503, "{response}");
            assert!(
                response
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("retry-after: 1")),
                "{response}"
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "blocker never admitted"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    within(admitted).await.unwrap();

    // Receiving the outbound request proves the blocker is running in the
    // sole slot. Keep it there with the channel, not a guessed sleep interval.
    let storage = Storage::new(
        StorageConfig::new(data.path()),
        crate::state_dir(&crate::StateRoot::new("", "default", "default")),
    );
    let path = actor_storage.db_path("test", "alarm");
    assert!(!actor_storage.is_open(&path));
    let mut observed = storage.open("test", "alarm").unwrap();
    assert_eq!(stored_count(&mut observed, "attempts"), 0);
    assert_eq!(stored_count(&mut observed, "fired"), 0);
    let due = crate::alarm::now_ms();
    observed.set_alarm(due).unwrap();
    let retries = service.inner.alarms.admission_retries();
    service.inner.alarms.set(alarm_address, due);
    tokio::time::timeout(Duration::from_secs(2), async {
        while service.inner.alarms.admission_retries() == retries {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timer did not reschedule the refused alarm");
    assert!(!blocker.is_finished());
    assert_eq!(stored_count(&mut observed, "attempts"), 0);
    assert_eq!(stored_count(&mut observed, "fired"), 0);

    release.send(()).unwrap();
    within(gate).await.unwrap();
    within(blocker).await.unwrap();
    // No subsequent HTTP request or mailbox submission wakes this actor.
    within(async {
        while stored_count(&mut observed, "fired") == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(stored_count(&mut observed, "fired"), 1);
    assert_eq!(stored_count(&mut observed, "attempts"), 1);
    let _ = stop.send(());
    within(server).await.unwrap().unwrap();
}

#[tokio::test]
async fn an_actor_of_another_tenant_never_starts() {
    let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
    let data = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let component = runtime.compile(&wasm).unwrap();
    let service = ActorService::new(
        runtime,
        ActorConfig::new(data.path()),
        vec![("test".into(), component, wasm)],
    )
    .unwrap();
    // Its database would be the root's tenant's (ADR 0022): refused,
    // though its class is served (the same name of this tenant starts
    // below).
    let other = ActorAddress::new("other", "test", "x").unwrap();
    let started = service
        .inner
        .mailboxes
        .submit(&other, |state| {
            Box::pin(async move { state.storage.clone() })
        })
        .await;
    match started {
        Err(MailboxError::Init { source, .. }) => {
            assert!(
                source.to_string().contains("not of this node's tenant"),
                "{source}"
            );
        }
        other => panic!("started: {other:?}"),
    }
    let mine = ActorAddress::new("default", "test", "x").unwrap();
    let storage = service
        .inner
        .mailboxes
        .submit(&mine, |state| {
            Box::pin(async move { state.storage.clone() })
        })
        .await
        .unwrap();
    assert_eq!(storage.state().tenant, "default");
}

/// A service running the test actor as class `test`, each actor's queue
/// holding `queue_capacity` events, the class requiring `requires`.
fn call_service(data: &std::path::Path, queue_capacity: usize, requires: &[&str]) -> ActorService {
    call_service_with(data, queue_capacity, requires, |_| {})
}

/// [`call_service`], its config changed by `change` first.
fn call_service_with(
    data: &std::path::Path,
    queue_capacity: usize,
    requires: &[&str],
    change: impl FnOnce(&mut ActorConfig),
) -> ActorService {
    use std::sync::OnceLock;
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    let wasm = WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"));
    let runtime = crate::test_runtime();
    let component = runtime.compile(wasm).unwrap();
    let mut config = ActorConfig::new(data);
    config.mailbox.queue_capacity = queue_capacity;
    if !requires.is_empty() {
        config.requires.insert(
            "test".into(),
            requires.iter().map(|r| (*r).to_owned()).collect(),
        );
    }
    change(&mut config);
    ActorService::new(
        runtime,
        config,
        vec![("test".into(), component, wasm.clone())],
    )
    .unwrap()
}

/// `actors.call` from `<tenant>/test/caller` to `test/<callee>`, `GET
/// /fired`.
async fn call_from(
    service: &ActorService,
    tenant: &str,
    callee: &str,
) -> Result<super::CallResponse, super::CallError> {
    call_path(service, tenant, callee, "GET", "/fired").await
}

/// [`call_from`], `method` `path`.
async fn call_path(
    service: &ActorService,
    tenant: &str,
    callee: &str,
    method: &str,
    path: &str,
) -> Result<super::CallResponse, super::CallError> {
    let ctx = super::CallContext {
        incarnation: None,
        hold: None,
        service: None,
        me: ActorAddress::new(tenant, "test", "caller").unwrap(),
        chain: Arc::from(Vec::new()),
        deadline: tokio::time::Instant::now() + Duration::from_secs(30),
    };
    let request = super::CallRequest {
        method: method.into(),
        path: path.into(),
        headers: Vec::new(),
        body: Vec::new(),
    };
    let target = service
        .inner
        .call_target(ctx.me.tenant(), &format!("test/{callee}"))?;
    // The caller's limit at least the callee's wall, so a callee cut by
    // its wall is answered before the call times out.
    let limit = service.inner.wall.max(Duration::from_secs(4));
    within(Arc::clone(&service.inner).call(
        &super::Caller::Actor(ctx.me.clone(), None, None),
        &ctx.chain,
        target,
        request,
        limit,
        &super::routing::BodyBudget::one(),
    ))
    .await
}

/// `wasmkeep_admission_refused_total{reason}` (this process's: nextest
/// runs each test alone).
fn refusals(reason: &str) -> u64 {
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    let series = format!("wasmkeep_admission_refused_total{{reason=\"{reason}\"}} ");
    page.lines()
        .find_map(|l| l.strip_prefix(&series))
        .unwrap_or_else(|| panic!("no {series}in:\n{page}"))
        .parse()
        .unwrap()
}

/// A call to an actor whose queue is full fails as `callee overloaded`,
/// counted as such, and the callee serves the next call once its queue
/// drains.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_to_a_full_queue_fails_as_overloaded() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 2, &[]);
    let callee = ActorAddress::new("default", "test", "callee").unwrap();
    // One event holds the callee; two more fill its queue.
    let (started, running) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let blocker = tokio::spawn(service.inner.mailboxes.submit(&callee, move |_state| {
        Box::pin(async move {
            let _ = started.send(());
            let _ = released.await;
        })
    }));
    within(running).await.unwrap();
    let queued: Vec<_> = (0..2)
        .map(|_| {
            tokio::spawn(
                service
                    .inner
                    .mailboxes
                    .submit(&callee, |_state| Box::pin(async {})),
            )
        })
        .collect();
    let before = refusals("overloaded");
    match call_from(&service, "default", "callee").await {
        Err(super::CallError::Failed(e)) => assert_eq!(e, "callee overloaded"),
        other => panic!("{:?}", other.map(|r| r.status)),
    }
    assert_eq!(refusals("overloaded") - before, 1);
    assert_eq!(refusals("unavailable"), 0);
    release.send(()).unwrap();
    within(blocker).await.unwrap().unwrap();
    for q in queued {
        within(q).await.unwrap().unwrap();
    }
    let served = call_from(&service, "default", "callee").await.unwrap();
    assert_eq!((served.status, served.body.as_slice()), (200, &b"0\n"[..]));
}

/// A call to an actor that cannot run now (here its class requires a
/// value not set, ADR 0016) fails with why, counted as unavailable; the
/// callee runs once the value is set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_to_an_actor_that_cannot_run_now_fails_as_unavailable() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &["TOKEN"]);
    let before = refusals("unavailable");
    match call_from(&service, "default", "callee").await {
        Err(super::CallError::Failed(e)) => assert_eq!(e, "TOKEN is not set"),
        other => panic!("{:?}", other.map(|r| r.status)),
    }
    assert_eq!(refusals("unavailable") - before, 1);
    assert_eq!(refusals("overloaded"), 0);
    let mut secrets = crate::secrets::SecretSet::default();
    secrets.set("test", "TOKEN", "set now").unwrap();
    service.apply_secrets(secrets);
    let served = call_from(&service, "default", "callee").await.unwrap();
    assert_eq!((served.status, served.body.as_slice()), (200, &b"0\n"[..]));
}

/// A call whose callee's mailbox cannot start it fails with why, counted
/// as unavailable. A factory refusal reaches that: here the callee would be
/// another tenant's (ADR 0022), as the caller is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_to_an_actor_whose_state_cannot_start_fails_as_unavailable() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let before = refusals("unavailable");
    match call_from(&service, "other", "callee").await {
        Err(super::CallError::Failed(e)) => {
            assert_eq!(e, "actor other/test/callee failed to start");
        }
        other => panic!("{:?}", other.map(|r| r.status)),
    }
    assert_eq!(refusals("unavailable") - before, 1);
    assert_eq!(refusals("overloaded"), 0);
}

/// The watch is checked at the host boundary, even before `limit` gets
/// another poll. No guest SQL or outward effect runs after a batched stop.
#[tokio::test]
async fn batched_failure_refuses_storage_and_outward_calls() {
    use crate::replica::{Stop, UploadFailure};
    use wasmkeep_wit::wasmkeep::actor::{actors, alarms, calls, storage, websockets};
    let f = fixture(Duration::from_secs(60));
    f.mailboxes
        .submit(&address("failed"), |host| {
            Box::pin(async move {
                let (sender, flag) = tokio::sync::watch::channel(Some(Stop {
                    reason: UploadFailure::Late,
                    batched: true,
                }));
                host.replica_stop = Some(flag);
                let sql = "CREATE TABLE forbidden(x)".to_owned();
                for error in [
                    storage::Host::exec(host, sql.clone(), vec![])
                        .await
                        .unwrap()
                        .unwrap_err(),
                    storage::Host::exec_durable(host, sql, vec![])
                        .await
                        .unwrap()
                        .unwrap_err(),
                    storage::Host::query(host, "SELECT 1".into(), vec![])
                        .await
                        .unwrap()
                        .unwrap_err(),
                    storage::Host::flush(host).await.unwrap().unwrap_err(),
                    storage::Host::delete_self_durable(host)
                        .await
                        .unwrap()
                        .unwrap_err(),
                ] {
                    assert!(matches!(
                        error.kind,
                        wasmkeep_wit::wasmkeep::actor::types::SqlErrorKind::Internal
                    ));
                    assert!(error.message.starts_with("replication stopped"));
                }
                assert!(storage::Host::delete_self(host).await.is_err());
                assert!(!host.delete_requested);
                assert!(alarms::Host::set_alarm(host, 10).await.is_err());
                assert!(alarms::Host::clear_alarm(host).await.is_err());
                assert!(alarms::Host::get_alarm(host).await.is_err());
                let request = actors::Request {
                    method: "GET".into(),
                    path: "/".into(),
                    headers: vec![],
                    body: vec![],
                };
                assert!(
                    actors::Host::call(host, "class/other".into(), request.clone())
                        .await
                        .is_err()
                );
                assert!(
                    calls::Host::call_many(host, vec![("class/other".into(), request)])
                        .await
                        .is_err()
                );
                assert!(
                    websockets::Host::send(host, 1, websockets::Message::Text("x".into()))
                        .await
                        .is_err()
                );
                assert!(
                    websockets::Host::close(host, 1, 1000, String::new())
                        .await
                        .is_err()
                );
                // An inline strict failure does not close any of these new gates.
                sender.send_replace(Some(Stop {
                    reason: UploadFailure::Late,
                    batched: false,
                }));
                assert!(
                    storage::Host::exec(host, "CREATE TABLE allowed(x)".into(), vec![])
                        .await
                        .unwrap()
                        .is_ok()
                );
                assert!(
                    storage::Host::query(host, "SELECT * FROM allowed".into(), vec![])
                        .await
                        .unwrap()
                        .is_ok()
                );
                assert!(alarms::Host::set_alarm(host, 10).await.is_ok());
                assert!(
                    websockets::Host::send(host, 1, websockets::Message::Text("x".into()))
                        .await
                        .is_ok()
                );
                assert!(
                    host.with_db(|db| db.query(
                        "SELECT name FROM sqlite_master WHERE name = 'forbidden'",
                        &[]
                    ))
                    .await
                    .unwrap()
                    .unwrap()
                    .values
                    .is_empty()
                );
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn response_outparam_checks_failure_when_set_and_does_not_recall_an_answer() {
    use crate::replica::{Stop, UploadFailure};
    use wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;
    let f = fixture(Duration::from_secs(60));
    f.mailboxes.submit(&address("response"), |host| Box::pin(async move {
        let (sender, flag) = tokio::sync::watch::channel(None);
        host.replica_stop = Some(flag);
        let (tx, rx) = oneshot::channel();
        let out = host.response_outparam(tx).unwrap();
        sender.send_replace(Some(Stop { reason: UploadFailure::Late, batched: true }));
        let callback = host.table.delete(out).unwrap();
        (callback.send)(Err(ErrorCode::HttpRequestDenied));
        assert!(matches!(rx.await.unwrap(), Err(ErrorCode::InternalError(Some(message))) if message == "replication stopped"));
        sender.send_replace(Some(Stop { reason: UploadFailure::Late, batched: false }));
        let (tx, rx) = oneshot::channel();
        let out = host.response_outparam(tx).unwrap();
        let callback = host.table.delete(out).unwrap();
        (callback.send)(Err(ErrorCode::HttpRequestDenied));
        sender.send_replace(Some(Stop { reason: UploadFailure::Late, batched: true }));
        assert!(matches!(rx.await.unwrap(), Err(ErrorCode::HttpRequestDenied)));
    })).await.unwrap();
}

/// A step before a drop cut while its database work runs leaves the
/// connection with that work (`pending_db`), not in the host: the next
/// event's capture check recovers it rather than finding the database
/// "unavailable" and giving a healthy hold up (ADR 0034, section 6).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batched_capture_is_enabled_after_a_cancelled_database_step() {
    let f = fixture(Duration::from_secs(60));
    let (release, held) = mpsc::channel::<()>();
    let enabled = f
        .mailboxes
        .submit(&address("step"), move |host| {
            Box::pin(async move {
                host.with_db(|db| {
                    db.exec("CREATE TABLE t(v)", &[]).unwrap();
                    db.start_capture().unwrap();
                })
                .await
                .unwrap();
                let cut = tokio::time::timeout(
                    Duration::from_millis(30),
                    host.with_db(move |_db| {
                        let _ = held.recv();
                    }),
                )
                .await;
                assert!(cut.is_err(), "the step was cut");
                assert!(host.db.is_none(), "the connection is with the cut work");
                release.send(()).unwrap();
                let token = wasmkeep_storage::CaptureHold::default();
                let enabled = host.ensure_batched_capture(&token).await.map(|_| ());
                let on = host
                    .with_db(|db| db.batched_capture_enabled())
                    .await
                    .unwrap();
                // The token goes before the database it guards.
                drop(token);
                (enabled, on)
            })
        })
        .await
        .unwrap();
    assert_eq!(enabled, (Ok(()), true));
}

/// A statement that ends only at its limits (2 s of CPU by default).
const ENDLESS: &str = "INSERT INTO t WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL \
                       SELECT x + 1 FROM c) SELECT x FROM c WHERE x < 0";

/// Creates `t`, commits a row into it, and is cut while [`ENDLESS`] runs.
async fn cut_in_a_statement(host: &mut ActorHost) {
    host.with_db(|db| {
        db.exec("CREATE TABLE t (x)", &[]).unwrap();
        db.start_capture().unwrap();
        db.exec("INSERT INTO t VALUES (7)", &[]).unwrap();
    })
    .await
    .unwrap();
    let cut = tokio::time::timeout(
        Duration::from_millis(100),
        host.with_guest_db(|db| db.exec(ENDLESS, &[])),
    )
    .await;
    assert!(cut.is_err(), "the statement ended by itself");
}

/// An event cut while its SQL runs stops the statement: the database is
/// back at once, the capture of what the event committed is whole, and the
/// next event's statements run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_event_stops_its_statement_and_nothing_after_it() {
    let f = fixture(Duration::from_secs(60));
    let job = f.mailboxes.submit(&address("cut"), |host| {
        Box::pin(async move {
            cut_in_a_statement(host).await;
            let started = std::time::Instant::now();
            host.drain_db().await.unwrap();
            let took = started.elapsed();
            assert!(took < Duration::from_secs(1), "stopped after {took:?}");
            let captured = host.with_db(|db| db.take_changes()).await.unwrap();
            assert!(captured.unwrap().is_some(), "the event's commit");
            host.with_db(|db| db.end_event()).await.unwrap().unwrap();
        })
    });
    within(job).await.unwrap();
    let next = f.mailboxes.submit(&address("cut"), |host| {
        Box::pin(async move {
            host.with_guest_db(|db| db.query("SELECT x FROM t", &[]))
                .await
                .unwrap()
        })
    });
    let rows = within(next).await.unwrap().unwrap();
    assert_eq!(
        rows.values,
        vec![vec![wasmkeep_storage::SqlValue::Integer(7)]]
    );
}

/// A service of the test actor, deployed as 7, whose start function runs `sql`
/// and whose events have 50 ms of SQL.
fn starts_with_sql(data: &std::path::Path, sql: &str) -> ActorService {
    call_service_with(data, 16, &[], |c| {
        let env = crate::env::parse(&format!("START_SQL={sql}"));
        c.env.extend("test", env.unwrap());
        c.storage.max_sql_cpu_per_event = Duration::from_millis(50);
        c.deploy_seq = 7;
    })
}

/// Far more SQL than an event of [`starts_with_sql`] may run.
const OVER_BUDGET: &str = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                           WHERE x < 100000000) SELECT count(*) FROM c";

/// A start that succeeds and leaves a transaction open loses that, as an event
/// does. The deploy that the actor runs is not recorded inside it, to be rolled
/// back with it while the instance counts it as recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_good_start_ends_its_transaction_before_the_deploy_is_recorded() {
    let data = tempfile::tempdir().unwrap();
    let sql = "CREATE TABLE IF NOT EXISTS started (x)|BEGIN|INSERT INTO started VALUES (1)";
    let service = starts_with_sql(data.path(), sql);
    call_path(&service, "default", "open", "GET", "/fired")
        .await
        .unwrap();
    let address = ActorAddress::new("default", "test", "open").unwrap();
    let ran = service.inner.mailboxes.submit(&address, |state| {
        Box::pin(async move {
            let key = super::DEPLOY_SEQ_KEY;
            let mut found = Vec::new();
            // The first instance, with `on-init`; then one without.
            for again in [false, true] {
                if again {
                    assert!(state.drop_instance().await);
                    let db = state.db.as_mut().unwrap();
                    db.set_meta(key, "6").unwrap();
                    state.ensure_ready().await.unwrap();
                    state.finish_event(false).await;
                }
                let host = state.live.as_mut().unwrap().store.data_mut();
                assert_eq!(host.checked_seq, Some(7));
                let db = host.db.as_mut().unwrap();
                let rows = db.query("SELECT x FROM started", &[]).unwrap();
                found.push((db.meta(key).unwrap(), rows.values.len()));
            }
            found
        })
    });
    let recorded = (Some("7".to_owned()), 0);
    assert_eq!(within(ran).await.unwrap(), [recorded.clone(), recorded]);
}

/// A start that succeeds and used up its SQL budget leaves the next event all of
/// its own: `on-init` here, and the request after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_good_start_leaves_the_event_its_sql_budget() {
    let data = tempfile::tempdir().unwrap();
    let service = starts_with_sql(data.path(), OVER_BUDGET);
    let first = call_path(&service, "default", "long", "GET", "/fired").await;
    assert_eq!(first.unwrap().status, 200);
    let address = ActorAddress::new("default", "test", "long").unwrap();
    let ran = service.inner.mailboxes.submit(&address, |state| {
        Box::pin(async move {
            // Without `on-init`, whose end would do it.
            assert!(state.drop_instance().await);
            state.ensure_ready().await.unwrap();
            let host = state.live.as_mut().unwrap().store.data_mut();
            let next = host.with_guest_db(|db| db.query("SELECT 1", &[]).map(drop));
            next.await.unwrap().map_err(|e| e.message)
        })
    });
    assert_eq!(within(ran).await.unwrap(), Ok(()));
}

/// A start that fails keeps the actor's database for the next one, without the
/// transaction that it left open and what it used of its budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_start_ends_its_sql() {
    let data = tempfile::tempdir().unwrap();
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS started (x)|BEGIN|INSERT INTO started VALUES (1)|\
         {OVER_BUDGET}|trap"
    );
    let service = starts_with_sql(data.path(), &sql);
    let address = ActorAddress::new("default", "test", "fails").unwrap();
    for _ in 0..2 {
        let ran = service.inner.mailboxes.submit(&address, |state| {
            Box::pin(async move {
                let error = state.ensure_ready().await.unwrap_err();
                assert!(error.contains("instantiate"), "{error}");
                let db = state.db.as_mut().expect("the database is kept");
                let rows = db.query("SELECT x FROM started", &[]);
                rows.map(|r| r.values.len()).map_err(|e| e.message)
            })
        });
        assert_eq!(within(ran).await.unwrap(), Ok(0));
    }
}

/// Has a guest's call hold its thread until `release` is dropped; the
/// receiver hears that it does.
fn holds() -> (
    impl FnOnce(&mut wasmkeep_storage::ActorDb) + Send,
    oneshot::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (entered, ready) = oneshot::channel();
    let (release, held) = mpsc::channel::<()>();
    let hold = move |_: &mut wasmkeep_storage::ActorDb| {
        entered.send(()).unwrap();
        let _ = held.recv();
    };
    (hold, ready, release)
}

/// A call whose event was cut counts for as long as it holds its thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_call_counts_until_its_thread_is_free() {
    let app = crate::sql_threads::SqlThreads::of(2);
    let _other = app.thread(false).await;
    let f = fixture(Duration::from_secs(60));
    let actor = address("held");
    let threads = app.clone();
    let (hold, ready, release) = holds();
    let job = f.mailboxes.submit(&actor, |host| {
        Box::pin(async move {
            host.sql_threads = threads;
            tokio::select! {
                _ = host.with_guest_db(hold) => panic!("not held"),
                entered = ready => entered.unwrap(),
            }
        })
    });
    within(job).await.unwrap();
    assert!(app.none_left(), "its thread was given to another call");
    drop(release);
    within(app.thread(false)).await;
}

/// While one app's calls hold all the threads that they may, and one more
/// waits, the host's work for that app's own actors and another app's SQL
/// find one at once.
#[test]
fn a_busy_apps_sql_leaves_threads_for_the_rest() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(3)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let app = crate::sql_threads::SqlThreads::of(2);
            let f = fixture_of(Duration::from_secs(60), 16);
            let addresses: Vec<_> = (0..3).map(|n| address(&format!("busy-{n}"))).collect();
            let (mut jobs, mut held) = (Vec::new(), Vec::new());
            let mut last = None;
            for (n, busy) in addresses.iter().enumerate() {
                let (hold, ready, release) = holds();
                let app = app.clone();
                jobs.push(f.mailboxes.submit(busy, |host| {
                    Box::pin(async move {
                        host.sql_threads = app;
                        host.with_guest_db(hold).await.unwrap();
                    })
                }));
                // The third only once the others have the two threads.
                if n < 2 {
                    within(ready).await.unwrap();
                    held.push(release);
                } else {
                    last = Some((ready, release));
                }
            }
            let (mut last, release) = last.unwrap();
            assert!(app.none_left());
            let mine = app.clone();
            let host_work = address("mine");
            let quiet = address("quiet");
            within(f.mailboxes.submit(&host_work, |host| {
                Box::pin(async move {
                    host.sql_threads = mine;
                    host.with_db(|db| {
                        db.start_capture().unwrap();
                        db.set_meta("k", "v").unwrap();
                        db.take_changes().unwrap();
                        db.end_event().unwrap();
                    })
                    .await
                    .unwrap();
                })
            }))
            .await
            .unwrap();
            within(f.mailboxes.submit(&quiet, |host| {
                Box::pin(async move {
                    host.sql_threads = crate::sql_threads::SqlThreads::of(2);
                    let one = host.with_guest_db(|db| db.query("SELECT 1", &[]));
                    one.await.unwrap().unwrap();
                })
            }))
            .await
            .unwrap();
            assert!(last.try_recv().is_err(), "the third had a thread");
            drop(held);
            within(last).await.unwrap();
            drop(release);
            for job in jobs {
                within(job).await.unwrap();
            }
        });
}

/// An actor whose last event had long SQL waits with the long ones, though
/// a thread is left for the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_likely_long_call_leaves_a_thread_to_a_short_one() {
    let app = crate::sql_threads::SqlThreads::of(2);
    let long = app.thread(true).await;
    let f = fixture_of(Duration::from_secs(60), 2);
    let (threads, short) = (app.clone(), app.clone());
    let actor = address("long");
    within(f.mailboxes.submit(&actor, |host| {
        Box::pin(async move {
            host.with_guest_db(|db| db.query(COUNT, &[]).unwrap())
                .await
                .unwrap();
            host.with_db(|db| db.end_event()).await.unwrap().unwrap();
            host.sql_threads = threads;
            let next = host.with_guest_db(|db| db.query("SELECT 1", &[]).unwrap());
            let limit = Duration::from_millis(100);
            assert!(tokio::time::timeout(limit, next).await.is_err());
            host.with_db(|db| db.end_event()).await.unwrap().unwrap();
        })
    }))
    .await
    .unwrap();
    within(f.mailboxes.submit(&address("short"), |host| {
        Box::pin(async move {
            host.sql_threads = short;
            let one = host.with_guest_db(|db| db.query("SELECT 1", &[]));
            one.await.unwrap().unwrap();
        })
    }))
    .await
    .unwrap();
    drop(long);
}

/// An alarm's SQL counts for its actor's next event, whether its handler
/// succeeds or fails: its delivery ends the event once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_with_long_alarms_is_likely_long() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let post = |path: &'static str| call_path(&service, "default", "alarmed", "POST", path);
    let get = |path: &'static str| call_path(&service, "default", "alarmed", "GET", path);
    post("/alarm-rows?n=300000").await.unwrap();
    for (n, fails) in [(1, 0), (2, 1)] {
        let fail = if fails == 1 {
            "/fail-next?n=1"
        } else {
            "/fail-next?n=0"
        };
        post(fail).await.unwrap();
        // A short event, before the alarm.
        post("/alarm?in=50").await.unwrap();
        within(async {
            loop {
                // Not by a call: that would be the actor's last event.
                let likely = service.inner.mailboxes.submit(
                    &ActorAddress::new("default", "test", "alarmed").unwrap(),
                    |state| {
                        Box::pin(async move {
                            let live = state.live.as_mut().unwrap();
                            let db = live.store.data_mut().db.as_ref().unwrap();
                            db.likely_long()
                        })
                    },
                );
                if likely.await.unwrap() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        let attempts = get("/attempts").await.unwrap();
        let attempts = String::from_utf8(attempts.body).unwrap();
        assert_eq!(attempts.trim(), n.to_string(), "fails: {fails}");
    }
}

/// Whether a start's time was over before its SQL, what that came to, and that
/// the guest went on after it.
type Started = std::sync::mpsc::Receiver<Result<&'static str, String>>;

/// A service whose only class runs long SQL in its start function, 20 ms
/// after it began, then traps.
fn fails_to_start(
    data: &std::path::Path,
    turns: &wasmkeep_storage::LongTurns,
    wall: Duration,
) -> (ActorService, Started) {
    use super::*;
    let (says, started) = std::sync::mpsc::channel();
    let runtime = crate::test_runtime();
    let component = r#"
        (component
          (import "sql" (func $sql))
          (core func $sql (canon lower (func $sql)))
          (core module $m
            (import "" "sql" (func $sql))
            (func $start call $sql unreachable)
            (start $start))
          (core instance (instantiate $m
            (with "" (instance (export "sql" (func $sql)))))))
    "#;
    let component = runtime
        .compile(&wat::parse_str(component).unwrap())
        .unwrap();
    let mut linker = actor_linker(&runtime).unwrap();
    linker
        .root()
        .func_wrap_async("sql", move |mut store, (): ()| {
            let says = says.clone();
            Box::new(async move {
                let host = store.data_mut();
                std::thread::sleep(Duration::from_millis(20));
                let over = host.db.as_ref().is_some_and(|db| db.event_is_over());
                let _ = says.send(Ok(if over { "over" } else { "in time" }));
                let worker = says.clone();
                host.with_guest_db(move |db| {
                    let ran = db.query(COUNT, &[]);
                    let _ = worker.send(ran.map(|_| "ran").map_err(|e| e.message));
                })
                .await?;
                let _ = says.send(Ok("went on"));
                Ok(())
            })
        })
        .unwrap();
    let pre = linker.instantiate_pre(&component).unwrap();
    let mut config = ActorConfig::new(data);
    config.wall_per_event = wall;
    config.storage.long_turns = turns.clone();
    let service = ActorService::new(runtime, config, vec![]).unwrap();
    service.inner.classes.write().unwrap().insert(
        "test".into(),
        Arc::new(ActorClass {
            pre,
            version: "sql".into(),
            seq: 0,
            rules: Arc::default(),
            env: Arc::default(),
            requires: Arc::default(),
            warned: Arc::default(),
            metrics: Some(Default::default()),
            writes: crate::apps::Writes::Strict,
            apart: None,
            spread: false,
        }),
    );
    (service, started)
}

/// A start that fails after long SQL leaves neither its turn nor its budget
/// to the next one.
#[tokio::test]
async fn a_failed_start_gives_its_turn_back() {
    let data = tempfile::tempdir().unwrap();
    let turns = wasmkeep_storage::LongTurns::new(1);
    let (service, started) = fails_to_start(data.path(), &turns, Duration::from_secs(30));
    let address = ActorAddress::new("default", "test", "sql").unwrap();
    for _ in 0..2 {
        let kept = service.inner.mailboxes.submit(&address, |state| {
            Box::pin(async move {
                let error = state.ensure_ready().await.unwrap_err();
                assert!(error.contains("instantiate"), "{error}");
                state.db.is_some()
            })
        });
        assert!(within(kept).await.unwrap(), "the database is kept");
        assert_eq!(started.try_recv(), Ok(Ok("in time")));
        assert_eq!(started.try_recv(), Ok(Ok("ran")));
        assert_eq!(started.try_recv(), Ok(Ok("went on")));
        assert_eq!(turns.held(), 0);
    }
}

/// The SQL of a start, and of an event, stops at the end of its time by
/// itself, and the guest does not go on to answer: its cut is due.
#[tokio::test]
async fn sql_past_the_events_time_waits_for_its_cut() {
    // On a busy machine the cut can come before the SQL is with its worker: then
    // there is nothing to stop, and another start is looked at.
    let mut stopped = None;
    for _ in 0..20 {
        let data = tempfile::tempdir().unwrap();
        let turns = wasmkeep_storage::LongTurns::new(1);
        let (service, started) = fails_to_start(data.path(), &turns, Duration::from_millis(5));
        let address = ActorAddress::new("default", "test", "sql").unwrap();
        let error = service.inner.mailboxes.submit(&address, |state| {
            Box::pin(async move { state.ensure_ready().await.unwrap_err() })
        });
        let error = within(error).await.unwrap();
        assert!(error.contains("retry"), "{error}");
        assert_eq!(started.try_recv(), Ok(Ok("over")));
        // Its worker came to its end, and the guest did not go on.
        if let Ok(ran) = started.try_recv() {
            started.try_recv().unwrap_err();
            stopped = Some(ran.unwrap_err());
            break;
        }
    }
    let stopped = stopped.expect("the SQL of no start was with its worker");
    assert!(stopped.contains("event was ended"), "{stopped}");

    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    call_path(&service, "default", "late", "GET", "/fired")
        .await
        .unwrap();
    let address = ActorAddress::new("default", "test", "late").unwrap();
    let ended = service.inner.mailboxes.submit(&address, |state| {
        Box::pin(async move {
            let live = state.live.as_mut().unwrap();
            live.start_event("request", Duration::ZERO);
            let host = live.store.data_mut();
            // Longer than a timer that would let the guest go on.
            let late = Duration::from_millis(1500);
            let stopped = host.with_guest_db(|db| db.query(COUNT, &[]).is_err());
            let early = tokio::time::timeout(late, stopped).await;
            host.drain_db().await.unwrap();
            host.db.as_mut().unwrap().end_event().unwrap();
            let next = host.with_guest_db(|db| db.query(COUNT, &[]).is_ok());
            (early.is_err(), next.await.unwrap())
        })
    });
    assert_eq!(within(ended).await.unwrap(), (true, true));
}

/// An event that runs SQL and waits for a timer at once keeps its turn while
/// its SQL runs. Once that is done and the timer is not, its turn is for
/// another; the timer first, it keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_that_waits_for_sql_and_a_timer_keeps_its_turn_for_the_sql() {
    use super::host::{Ends, limit};
    let data = tempfile::tempdir().unwrap();
    let turns = wasmkeep_storage::LongTurns::new(1);
    turns.slices_of(Duration::from_secs(3600));
    let of_app = turns.clone();
    let service = call_service_with(data.path(), 16, &[], |c| c.storage.long_turns = of_app);
    call_path(&service, "default", "both", "GET", "/fired")
        .await
        .unwrap();
    let address = ActorAddress::new("default", "test", "both").unwrap();
    let ran = service.inner.mailboxes.submit(&address, move |state| {
        Box::pin(async move {
            let live = state.live.as_mut().unwrap();
            live.start_event("request", Duration::from_secs(30));
            let waits = live.waits();
            let host = live.store.data_mut();
            // It is long from here on.
            host.with_guest_db(|db| db.query(COUNT, &[]).unwrap())
                .await
                .unwrap();
            let in_line = turns.clone();
            let other = tokio::task::spawn_blocking(move || {
                let _held = in_line.hold();
                std::time::Instant::now()
            });
            while turns.waiting() == 0 && !other.is_finished() {
                tokio::task::yield_now().await;
            }
            let (says, sql_done) = std::sync::mpsc::channel();
            let event = async {
                let sql = host.with_guest_db(move |db| {
                    db.query(COUNT, &[]).unwrap();
                    says.send(std::time::Instant::now()).unwrap();
                });
                let timer = tokio::time::sleep(Duration::from_millis(500));
                let _ = tokio::join!(sql, timer);
            };
            let ends = Ends::after(Duration::from_secs(30));
            limit(ends, waits, None, event).await.unwrap();
            let given = within(other).await.unwrap();
            let done = sql_done.recv().unwrap();
            (given > done, given - done < Duration::from_millis(400))
        })
    });
    let (after_the_sql, before_the_timer) = within(ran).await.unwrap();
    assert!(after_the_sql, "its turn went as its SQL ran");
    assert!(before_the_timer, "its turn went only with the timer");
}

/// With a cap on the app's SQL calls (`max-sql-in-flight`) too: an event that
/// has the turn, and waits for the slot of one that waits for the turn, leaves
/// it to that one. Neither waits for the other for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_that_waits_for_a_slot_leaves_its_turn() {
    use super::host::{Ends, limit};
    let data = tempfile::tempdir().unwrap();
    let turns = wasmkeep_storage::LongTurns::new(1);
    // Time ends no turn here.
    turns.slices_of(Duration::from_secs(3600));
    let of_app = turns.clone();
    let service = call_service_with(data.path(), 16, &[], |c| {
        c.storage.long_turns = of_app;
        c.app_limits.set_max_sql_in_flight(1).unwrap();
    });
    let wall = Duration::from_secs(30);
    let (has_turn, first_has_turn) = oneshot::channel();
    let (go_on, may_go_on) = oneshot::channel();
    for name in ["first", "second"] {
        call_path(&service, "default", name, "GET", "/fired")
            .await
            .unwrap();
    }
    let actor = |name| ActorAddress::new("default", "test", name).unwrap();
    let (first, second) = (actor("first"), actor("second"));
    let run = |actor, signals: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>| {
        service.inner.mailboxes.submit(actor, move |state| {
            Box::pin(async move {
                let live = state.live.as_mut().unwrap();
                live.start_event("request", wall);
                let waits = live.waits();
                let host = live.store.data_mut();
                if let Some((has_turn, may_go_on)) = signals {
                    host.with_guest_db(|db| db.query(COUNT, &[]).unwrap())
                        .await
                        .unwrap();
                    has_turn.send(()).unwrap();
                    may_go_on.await.unwrap();
                }
                let sql = host.with_guest_db(|db| db.query(COUNT, &[]).unwrap());
                let ran = limit(Ends::after(wall), waits, None, sql).await;
                ran.unwrap().unwrap();
                host.with_db(|db| db.end_event()).await.unwrap().unwrap();
            })
        })
    };
    let first = run(&first, Some((has_turn, may_go_on)));
    within(first_has_turn).await.unwrap();
    assert_eq!(turns.held(), 1);
    let second = run(&second, None);
    // It has the slot then, for it waits for the turn in its statement.
    within(async {
        while turns.waiting() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    go_on.send(()).unwrap();
    within(first).await.unwrap();
    within(second).await.unwrap();
    assert_eq!((turns.held(), turns.waiting()), (0, 0));
}

/// More than 5 ms of SQL.
const COUNT: &str = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
                     WHERE x < 300000) SELECT count(*) FROM c";

/// The app's share is the one that its actors' SQL waits for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actors_have_their_apps_share_of_threads() {
    let data = tempfile::tempdir().unwrap();
    let app = crate::sql_threads::SqlThreads::of(2);
    let config = app.clone();
    let service = call_service_with(data.path(), 16, &[], |c| c.sql_threads = config);
    let held = [app.thread(false).await, app.thread(false).await];
    let call = call_path(&service, "default", "callee", "GET", "/fired");
    tokio::pin!(call);
    let early = tokio::time::timeout(Duration::from_millis(300), &mut call).await;
    assert!(early.is_err(), "it had a thread");
    drop(held);
    call.await.unwrap();
}

/// One of several apps has its part of the threads.
#[test]
fn one_of_several_apps_has_a_part_of_the_threads() {
    let whole = format!("{:?}", ActorConfig::new("unused").sql_threads);
    let config = ActorConfig::one_of(4, wasmkeep_runtime::ResidentPool::new(8), "unused");
    assert!(config.resident_pool.is_some());
    let part = format!("{:?}", config.sql_threads);
    assert!(
        whole.contains("384") && part.contains("96"),
        "{whole}, {part}"
    );
}

/// The actor of such an event hibernates without waiting for the
/// statement's own limits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_cut_in_a_statement_hibernates_at_once() {
    let f = fixture(Duration::from_millis(10));
    let actor = address("sleeps");
    let path = f.storage.db_path("class", "sleeps");
    let job = f
        .mailboxes
        .submit(&actor, |host| Box::pin(cut_in_a_statement(host)));
    within(job).await.unwrap();
    let started = std::time::Instant::now();
    within(async {
        while f.mailboxes.contains(&actor) || f.storage.is_open(&path) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "closed after {took:?}");
}

async fn activation_deadline(lease_lapse: bool) {
    use super::*;
    let data = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let wasm = wat::parse_str(include_str!("../../tests/support/activation.wat")).unwrap();
    let component = runtime.compile(&wasm).unwrap();
    let pre = actor_linker(&runtime)
        .unwrap()
        .instantiate_pre(&component)
        .unwrap();
    let mut config = ActorConfig::new(data.path());
    config.mailbox.max_resident = 1;
    config.mailbox.idle_timeout = Duration::from_secs(600);
    config.wall_per_event = if lease_lapse {
        Duration::from_secs(30)
    } else {
        Duration::from_millis(50)
    };
    let service = ActorService::new(runtime, config, vec![]).unwrap();
    // The start runs before export lookup; no lifecycle exports are needed.
    service.inner.classes.write().unwrap().insert(
        "test".into(),
        Arc::new(ActorClass {
            pre,
            version: "timer".into(),
            seq: 0,
            rules: Arc::default(),
            env: Arc::default(),
            requires: Arc::default(),
            warned: Arc::default(),
            metrics: Some(Default::default()),
            writes: crate::apps::Writes::Strict,
            apart: None,
            spread: false,
        }),
    );
    let address = ActorAddress::new("default", "test", "timer").unwrap();
    let cluster = if lease_lapse {
        let store = Arc::new(object_store::memory::InMemory::new());
        let mut config = crate::cluster::ClusterConfig::over_one_client(
            "activation",
            "http://activation",
            store,
        );
        config.heartbeat = Duration::from_millis(20);
        config.lease = wasmkeep_cluster::lease::LeaseConfig::new(1_000, 200, 200, 100).unwrap();
        let cluster =
            Cluster::new(&config, &crate::StateRoot::new("", "default", "default")).unwrap();
        cluster.identity().await.unwrap();
        Some(cluster)
    } else {
        None
    };
    let hold = match &cluster {
        Some(cluster) => Some(Held::new(
            LeaseHold::acquire(cluster, &address).await.unwrap(),
            crate::apps::Writes::Strict,
        )),
        None => None,
    };
    let (tx, rx) = oneshot::channel();
    let (entered, ready) = oneshot::channel();
    let job = service.inner.mailboxes.submit(&address, move |state| {
        Box::pin(async move {
            state.held = hold;
            // With the database already open, activation first yields inside
            // the guest's timer, so the lease ends during instantiation.
            state.db = Some(
                state.residency.retain(
                    state
                        .storage
                        .open(state.address.class(), state.address.name())
                        .unwrap(),
                ),
            );
            entered.send(()).unwrap();
            Box::pin(state.request(
                hyper::Request::new(http_body_util::Empty::<bytes::Bytes>::new()),
                tx,
                Arc::from(Vec::new()),
            ))
            .await;
            assert!(state.live.is_none());
            assert!(state.db.is_none());
            assert!(state.held.is_none());
        })
    });
    within(ready).await.unwrap();
    if let Some(cluster) = &cluster {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(cluster.stop_node_lease(Duration::from_secs(1)).await);
    }
    let outcome = within(rx).await.unwrap();
    match outcome {
        Outcome::Refused(refused) => {
            assert_eq!(refused.cause, crate::metrics::Unavailable::Activation);
            let why = refused.why;
            assert!(why.contains("activation"), "{why}");
            assert!(
                why.contains(if lease_lapse { "lease" } else { "wall-clock" }),
                "{why}"
            );
        }
        _ => panic!("activation must return a retryable refusal"),
    }
    within(job).await.unwrap();
    within(async {
        while service.inner.mailboxes.contains(&address) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(service.inner.mailboxes.resident(), 0);
    let next = ActorAddress::new("default", "test", "next").unwrap();
    within(
        service
            .inner
            .mailboxes
            .submit(&next, |_| Box::pin(async {})),
    )
    .await
    .unwrap();
    if let Some(cluster) = cluster {
        assert!(cluster.releases_done(Duration::from_secs(2)).await);
        assert!(!cluster.holds_here(&address));
    }
}

#[tokio::test]
async fn activation_deadline_frees_mailbox_and_slot() {
    activation_deadline(false).await;
}

#[tokio::test]
async fn activation_deadline_lease_lapse_frees_mailbox_and_slot() {
    activation_deadline(true).await;
}

/// A start function's blocking SQL worker can outlive its wall deadline.
/// Keep ownership until that worker can no longer commit on the old node.
#[tokio::test]
async fn activation_deadline_drains_write_before_releasing_hold() {
    use super::*;
    let data = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let component = runtime
        .compile(
            &wat::parse_str(
                r#"
        (component
          (import "write" (func $write))
          (core func $write (canon lower (func $write)))
          (core module $m
            (import "" "write" (func $write))
            (func $start call $write)
            (start $start))
          (core instance (instantiate $m
            (with "" (instance (export "write" (func $write)))))))
    "#,
            )
            .unwrap(),
        )
        .unwrap();
    let (entered, ready) = oneshot::channel();
    let (release, released) = mpsc::channel();
    let gate = std::sync::Mutex::new(Some((entered, released)));
    let mut linker = actor_linker(&runtime).unwrap();
    linker
        .root()
        .func_wrap_async("write", move |mut store, (): ()| {
            let (entered, released) = gate.lock().unwrap().take().unwrap();
            Box::new(async move {
                // Reach the database near the wall, then hold an INSERT's
                // transaction open without burning CPU or depending on SQL speed.
                tokio::time::sleep(Duration::from_millis(150)).await;
                store
                    .data_mut()
                    .with_db(move |db| {
                        db.exec("CREATE TABLE writes(v)", &[]).unwrap();
                        db.exec("BEGIN IMMEDIATE", &[]).unwrap();
                        db.exec("INSERT INTO writes VALUES (1)", &[]).unwrap();
                        entered.send(()).unwrap();
                        let _ = released.recv();
                        db.exec("COMMIT", &[]).unwrap();
                    })
                    .await?;
                Ok(())
            })
        })
        .unwrap();
    let pre = linker.instantiate_pre(&component).unwrap();
    let mut config = ActorConfig::new(data.path());
    config.mailbox.max_resident = 1;
    config.wall_per_event = Duration::from_millis(200);
    let service = ActorService::new(runtime, config, vec![]).unwrap();
    service.inner.classes.write().unwrap().insert(
        "test".into(),
        Arc::new(ActorClass {
            pre,
            version: "write".into(),
            seq: 0,
            rules: Arc::default(),
            env: Arc::default(),
            requires: Arc::default(),
            warned: Arc::default(),
            metrics: Some(Default::default()),
            writes: crate::apps::Writes::Strict,
            apart: None,
            spread: false,
        }),
    );
    let address = ActorAddress::new("default", "test", "write").unwrap();
    let config = crate::cluster::ClusterConfig::over_one_client(
        "activation-write",
        "http://activation-write",
        Arc::new(object_store::memory::InMemory::new()),
    );
    let cluster = Cluster::new(&config, &crate::StateRoot::new("", "default", "default")).unwrap();
    cluster.identity().await.unwrap();
    let hold = Held::new(
        LeaseHold::acquire(&cluster, &address).await.unwrap(),
        crate::apps::Writes::Strict,
    );
    let job = service.inner.mailboxes.submit(&address, move |state| {
        Box::pin(async move {
            state.held = Some(hold);
            let error = state.ensure_ready().await.unwrap_err();
            assert!(
                error.contains("activation") && error.contains("wall-clock"),
                "{error}"
            );
            assert!(state.held.is_none());
            state.storage.clone()
        })
    });
    within(ready).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        cluster.holds_here(&address),
        "ownership released while the INSERT worker can still commit"
    );
    release.send(()).unwrap();
    let storage = within(job).await.unwrap();
    assert!(cluster.releases_done(Duration::from_secs(2)).await);
    assert!(!cluster.holds_here(&address));
    within(async {
        while service.inner.mailboxes.contains(&address) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(service.inner.mailboxes.resident(), 0);
    assert!(!storage.is_open(&storage.db_path("test", "write")));
    within(service.inner.mailboxes.submit(&address, |state| {
        Box::pin(async move {
            let mut db = state.storage.open("test", "write").unwrap();
            assert_eq!(
                db.query("SELECT v FROM writes", &[]).unwrap().values.len(),
                1
            );
        })
    }))
    .await
    .unwrap();
}

/// A call queued behind a held job exposes its queue delay, without actor names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timing_mailbox_wait_behind_slow_event() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let callee = ActorAddress::new("default", "test", "callee").unwrap();
    let (started, running) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let blocker = service.inner.mailboxes.submit(&callee, move |_| {
        Box::pin(async move {
            started.send(()).unwrap();
            released.await.unwrap();
        })
    });
    within(running).await.unwrap();
    let tries = service.inner.mailboxes.tries();
    let call = call_from(&service, "default", "callee");
    tokio::pin!(call);
    // The queue delay counts from the call's enqueue, so the hold is timed
    // from there: timed from the call's first poll instead, a runner that
    // stalls the call before its enqueue measured 0.02 s (#554).
    within(async {
        while service.inner.mailboxes.tries() == tries {
            assert!(
                tokio::time::timeout(Duration::from_millis(5), &mut call)
                    .await
                    .is_err(),
                "answered while its actor was held"
            );
        }
    })
    .await;
    let queued = std::time::Instant::now();
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut call)
            .await
            .is_err()
    );
    let held = queued.elapsed();
    release.send(()).unwrap();
    assert_eq!(within(call).await.unwrap().status, 200);
    within(blocker).await.unwrap();
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    let series =
        "wasmkeep_mailbox_wait_seconds_sum{tenant=\"default\",app=\"default\",class=\"test\"} ";
    let sum: f64 = page
        .lines()
        .find_map(|line| line.strip_prefix(series))
        .unwrap_or_else(|| panic!("missing mailbox timing: {page}"))
        .parse()
        .unwrap();
    // At least the hold, which began after the enqueue (150 ms or more).
    assert!(
        sum >= held.as_secs_f64(),
        "queue delay: {sum}, held {held:?} after the enqueue"
    );
    assert!(!page.contains("callee"), "actor names must not be labels");
    assert!(
        !page.contains("wasmkeep_event_start_rule_wait_seconds_count{"),
        "strict actors must not record start-rule waits"
    );
}

/// The clock starts again on the accepted attempt, not at capacity admission.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timing_mailbox_wait_excludes_capacity_admission() {
    let mailboxes = Mailboxes::new(
        MailboxConfig {
            max_resident: 1,
            ..MailboxConfig::default()
        },
        |_| async { Ok::<_, BoxError>(()) },
    );
    let (release, released) = oneshot::channel::<()>();
    let (entered, running) = oneshot::channel();
    let blocker = mailboxes.submit(&address("busy"), move |_| {
        Box::pin(async move {
            entered.send(()).unwrap();
            released.await.unwrap();
        })
    });
    within(running).await.unwrap();
    let started = std::time::Instant::now();
    let next =
        mailboxes.submit_wait_timed(&address("next"), Duration::from_secs(5), |_, waited| {
            Box::pin(async move { waited })
        });
    tokio::pin!(next);
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut next)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    let waited = within(next).await.unwrap();
    assert!(
        started.elapsed().saturating_sub(waited) >= Duration::from_millis(100),
        "capacity wait leaked into mailbox time: {waited:?}"
    );
    within(blocker).await.unwrap();
    mailboxes.close();
    assert!(mailboxes.drained(Duration::from_secs(5)).await);
}

fn host_work_sum(work: &str) -> f64 {
    let page = crate::metrics::render(Default::default());
    let prefix = format!(
        "wasmkeep_mailbox_host_work_seconds_sum{{tenant=\"default\",app=\"default\",class=\"test\",work=\"{work}\"}} "
    );
    page.lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .unwrap_or("0")
        .parse()
        .unwrap()
}

#[tokio::test]
async fn timing_host_work_without_guest() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let a = ActorAddress::new("default", "test", "host-only").unwrap();
    service
        .inner
        .mailboxes
        .submit(&a, |_| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(30)).await;
            })
        })
        .await
        .unwrap();
    // A following job starts only after the observer finished the previous one.
    service
        .inner
        .mailboxes
        .submit(&a, |_| Box::pin(async {}))
        .await
        .unwrap();
    assert!(host_work_sum("other") >= 0.025);
}

#[tokio::test]
async fn timing_host_work_fetch_sums_to_job() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let a = ActorAddress::new("default", "test", "fetch-timing").unwrap();
    let (tx, rx) = oneshot::channel();
    let measured = service.inner.mailboxes.submit(&a, |state| {
        Box::pin(async move {
            let started = std::time::Instant::now();
            let req = hyper::Request::builder()
                .uri("/fired")
                .header(hyper::header::HOST, "actor.wasmkeep.internal")
                .body(http_body_util::Full::new(bytes::Bytes::new()))
                .unwrap();
            state
                .owned_request(req, tx, Arc::from(Vec::new()), false, false)
                .await;
            started.elapsed().as_secs_f64()
        })
    });
    let super::Outcome::Served(response) = rx.await.unwrap() else {
        panic!("fetch was not served");
    };
    let response =
        super::routing::collect_response(response, &super::routing::BodyBudget::one(), false)
            .await
            .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(response.body, b"0\n");
    let elapsed = measured.await.unwrap();
    service
        .inner
        .mailboxes
        .submit(&a, |_| Box::pin(async {}))
        .await
        .unwrap();
    let host: f64 = [
        "stale_alarm_hint",
        "complete_uploads",
        "snapshot_copy",
        "flush_to_barrier",
        "hibernate",
        "restore",
        "other",
    ]
    .iter()
    .map(|w| host_work_sum(w))
    .sum();
    assert!(host > 0.0, "host time must not disappear");
    let page = crate::metrics::render(Default::default());
    let guest: f64 = page
        .lines()
        .filter(|l| l.starts_with("wasmkeep_event_duration_seconds_sum{"))
        .map(|l| l.rsplit_once(' ').unwrap().1.parse::<f64>().unwrap())
        .sum();
    assert!(
        (guest + host - elapsed).abs() < 0.005,
        "guest={guest} host={host} job={elapsed}"
    );
}

/// A host-call limit that would trap calls the host takes is refused at
/// start (#474): under the storage or connector call bound plus 4 MiB, or
/// under an `actors.call` body and head.
#[tokio::test]
async fn a_host_call_limit_under_the_hosts_own_limits_is_refused() {
    let data = tempfile::tempdir().unwrap();
    let runtime = |bytes: usize| {
        wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig {
            max_instances: 2,
            max_hostcall_bytes: bytes,
            ..wasmkeep_runtime::RuntimeConfig::default()
        })
        .unwrap()
    };
    let config = || ActorConfig::new(data.path());
    assert!(ActorService::new(runtime(36 << 20), config(), vec![]).is_ok());
    assert!(ActorService::new(runtime((36 << 20) - 1), config(), vec![]).is_err());
    // A smaller storage bound does not lower it: the connector's bound
    // (32 MiB) still needs its margin. A larger one raises it.
    let mut small = config();
    small.storage.max_call_bytes = 8 << 20;
    assert!(ActorService::new(runtime(20 << 20), small, vec![]).is_err());
    let mut large = config();
    large.storage.max_call_bytes = 40 << 20;
    assert!(ActorService::new(runtime(44 << 20), large, vec![]).is_ok());
    let mut large = config();
    large.storage.max_call_bytes = 40 << 20;
    assert!(ActorService::new(runtime(40 << 20), large, vec![]).is_err());
}

/// Log lines written while a [`capture_logs`] guard lives.
#[derive(Clone, Default)]
pub(super) struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    /// The lines that contain `message`.
    pub(super) fn lines(&self, message: &str) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|l| l.contains(message))
            .map(str::to_owned)
            .collect()
    }
}

/// Captures this thread's lines at INFO and above (a current-thread
/// runtime's tasks included) until the guard drops.
pub(super) fn capture_logs() -> (Logs, tracing::subscriber::DefaultGuard) {
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || writer.clone())
        .finish();
    (logs, tracing::subscriber::set_default(subscriber))
}

/// `wasmkeep_admission_unavailable_total{cause}` (this process's: nextest
/// runs each test alone).
fn unavailable(cause: &str) -> u64 {
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    let series = format!("wasmkeep_admission_unavailable_total{{cause=\"{cause}\"}} ");
    page.lines()
        .find_map(|l| l.strip_prefix(&series))
        .unwrap_or_else(|| panic!("no {series}in:\n{page}"))
        .parse()
        .unwrap()
}

/// Issue #663: "this node cannot run the actor now" (503) is logged at
/// WARN with the actor, the cause and why, once per cause in an interval
/// (the rest are counted, by cause), never silently.
#[tokio::test]
async fn a_request_the_node_cannot_run_now_is_logged_with_why() {
    use http_body_util::BodyExt as _;
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &["TOKEN"]);
    let (logs, _guard) = capture_logs();
    let before = unavailable("unconfigured");
    for _ in 0..3 {
        let address = ActorAddress::new("default", "test", "callee").unwrap();
        let req = hyper::Request::get("/fired").body(http_body_util::BodyExt::map_err(
            http_body_util::Empty::<bytes::Bytes>::new(),
            |never: std::convert::Infallible| -> wasmtime_wasi_http::Error { match never {} },
        ));
        let Ok(response) = service
            .dispatch(address, req.unwrap(), Arc::from(Vec::new()), true)
            .await
        else {
            panic!("handed back");
        };
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            "this node cannot run the actor now; retry\n"
        );
    }
    assert_eq!(unavailable("unconfigured") - before, 3);
    let lines = logs.lines("cannot run the actor now");
    assert_eq!(lines.len(), 1, "{lines:?}");
    let line = &lines[0];
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("actor=test/callee"), "{line}");
    assert!(line.contains("cause=unconfigured"), "{line}");
    assert!(line.contains("TOKEN is not set"), "{line}");
}

/// Issue #663, for `actors.call`: the same refusal is logged and counted
/// by cause, and the caller still gets why.
#[tokio::test]
async fn a_call_the_node_cannot_run_now_is_logged_with_why() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &["TOKEN"]);
    let (logs, _guard) = capture_logs();
    let before = unavailable("unconfigured");
    match call_from(&service, "default", "callee").await {
        Err(super::CallError::Failed(e)) => assert_eq!(e, "TOKEN is not set"),
        other => panic!("{:?}", other.map(|r| r.status)),
    }
    assert_eq!(unavailable("unconfigured") - before, 1);
    let lines = logs.lines("cannot run the actor now");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("actor=test/callee"), "{}", lines[0]);
    assert!(lines[0].contains("cause=unconfigured"), "{}", lines[0]);
    assert!(lines[0].contains("TOKEN is not set"), "{}", lines[0]);
}

/// Counts the debug assertion "ActorDb dropped with uncaptured commits
/// while its hold lives" in this test process (nextest runs each test in
/// its own), wherever it fires: a panic on a blocking thread is caught by
/// the pool and never reaches the test.
pub(super) fn count_live_hold_trips() -> &'static std::sync::atomic::AtomicUsize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static TRIPPED: AtomicUsize = AtomicUsize::new(0);
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let message = info
                .payload()
                .downcast_ref::<&str>()
                .map(|s| (*s).to_owned())
                .or_else(|| info.payload().downcast_ref::<String>().cloned())
                .unwrap_or_default();
            if message.contains("uncaptured commits while its hold lives") {
                TRIPPED.fetch_add(1, Ordering::SeqCst);
            }
            previous(info);
        }));
    });
    &TRIPPED
}

/// #757, as it fired in the cluster suites: a runtime shutting down drops
/// database work without running it (its blocking pool cancels the work
/// still queued, and refuses work spawned once it shut down), while the
/// batched hold of the state that asked for it may still live (the
/// states are dropped on the runtime's other threads meanwhile). That is
/// teardown, not a live loss: the connection closes without a checkpoint,
/// the uncaptured commit still in its WAL. Such a drop must not trip the
/// debug assertion that guards every other close of a database under a
/// live hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn database_work_a_shut_down_runtime_drops_unrun_closes_without_the_live_hold_check() {
    use futures_util::FutureExt as _;
    use std::sync::atomic::Ordering;
    let tripped = count_live_hold_trips();
    let f = fixture(Duration::from_secs(60));
    // A runtime already shut down: its pool refuses, and drops unrun, any
    // work spawned on it.
    let shut = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let handle = shut.handle().clone();
    shut.shutdown_background();
    let token = Arc::new(wasmkeep_storage::CaptureHold::default());
    let job_token = Arc::clone(&token);
    let refused = f
        .mailboxes
        .submit(&address("teardown"), move |host| {
            Box::pin(async move {
                host.with_db(|db| {
                    db.exec("CREATE TABLE t(v)", &[]).unwrap();
                    db.start_capture().unwrap();
                })
                .await
                .unwrap();
                host.ensure_batched_capture(&job_token).await.unwrap();
                host.with_db(|db| db.exec("INSERT INTO t VALUES ('uncaptured')", &[]))
                    .await
                    .unwrap()
                    .unwrap();
                let refused = {
                    let _shut = handle.enter();
                    host.with_db(|_db| ())
                        .now_or_never()
                        .expect("a refused spawn ends at once")
                };
                assert!(host.db.is_none(), "the connection went with the work");
                refused.map_err(|e| format!("{e:#}"))
            })
        })
        .await
        .unwrap();
    let refused = refused.unwrap_err();
    assert!(!refused.contains("panic"), "{refused}");
    assert_eq!(
        tripped.load(Ordering::SeqCst),
        0,
        "the live-hold check tripped"
    );
    drop(token);
    // Closed without a checkpoint: the commit is still in the local files.
    let mut db = f.storage.open("class", "teardown").unwrap();
    let rows = db.query("SELECT v FROM t", &[]).unwrap();
    assert_eq!(rows.values.len(), 1, "{rows:?}");
}

/// Issue #814: a call whose callee ended without an answer names why, is
/// counted by that cause and logged at WARN once per cause in an
/// interval, as the refusals of #663 are. `got`: what the caller got.
fn assert_unanswered(
    logs: &Logs,
    got: Result<super::CallResponse, super::CallError>,
    cause: &str,
    starts: &str,
    why: &str,
) {
    match got {
        Err(super::CallError::Failed(e)) => {
            assert!(e.starts_with(starts), "{e}");
            assert!(e.contains(why), "{e}");
        }
        other => panic!("{:?}", other.map(|r| r.status)),
    }
    let lines = logs.lines(&format!("cause={cause}"));
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("WARN"), "{}", lines[0]);
    assert!(lines[0].contains("actor=test/callee"), "{}", lines[0]);
    assert!(lines[0].contains(why), "{}", lines[0]);
}

/// Issue #814: a callee cut by its wall clock (its instance dropped mid
/// call): `callee unavailable` with the cut, cause `cut`. The limit holds
/// for the callee's `on-init` too: well above what a busy runner takes for it.
#[tokio::test]
async fn a_call_whose_callee_is_cut_names_the_cause() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service_with(data.path(), 16, &[], |c| {
        c.wall_per_event = Duration::from_secs(3);
    });
    let (logs, _guard) = capture_logs();
    let before = (unavailable("cut"), refusals("unavailable"));
    let got = call_path(&service, "default", "callee", "POST", "/sleep?ms=30000").await;
    assert_unanswered(&logs, got, "cut", "callee unavailable", "wall-clock");
    assert_eq!(
        (unavailable("cut"), refusals("unavailable")),
        (before.0 + 1, before.1 + 1)
    );
}

/// Issue #814: a callee whose guest traps before it answers: `callee
/// unavailable` with why, cause `trapped`.
#[tokio::test]
async fn a_call_whose_callee_traps_names_the_cause() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let (logs, _guard) = capture_logs();
    let before = unavailable("trapped");
    let got = call_path(&service, "default", "callee", "POST", "/trap").await;
    assert_unanswered(&logs, got, "trapped", "callee unavailable", "trapped");
    assert_eq!(unavailable("trapped") - before, 1);
}

/// Issue #814: a callee's event that panics (a host bug; the mailbox
/// contains it): the caller's error as before, cause `panicked`.
#[tokio::test]
async fn a_call_whose_callee_panics_names_the_cause() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let (logs, _guard) = capture_logs();
    let before = unavailable("panicked");
    service.panic_next_request_for_tests();
    let got = call_path(&service, "default", "callee", "GET", "/fired").await;
    assert_unanswered(
        &logs,
        got,
        "panicked",
        "actor default/test/callee stopped before answering",
        "stopped before answering",
    );
    assert_eq!(unavailable("panicked") - before, 1);
}

/// Issue #814: a call while the node stops (its mailboxes closed): the
/// caller's error as before, cause `stopping`.
#[tokio::test]
async fn a_call_while_the_node_stops_names_the_cause() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let (logs, _guard) = capture_logs();
    let before = unavailable("stopping");
    service.inner.mailboxes.close();
    let got = call_path(&service, "default", "callee", "GET", "/fired").await;
    assert_unanswered(
        &logs,
        got,
        "stopping",
        "not accepting events for default/test/callee: shutting down",
        "shutting down",
    );
    assert_eq!(unavailable("stopping") - before, 1);
}

/// Issue #814: a callee whose state cannot start: the caller's error as
/// before, cause `init`.
#[tokio::test]
async fn a_call_whose_callee_cannot_start_names_the_cause() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let before = unavailable("init");
    match call_from(&service, "other", "callee").await {
        Err(super::CallError::Failed(e)) => {
            assert_eq!(e, "actor other/test/callee failed to start");
        }
        other => panic!("{:?}", other.map(|r| r.status)),
    }
    assert_eq!(unavailable("init") - before, 1);
}

/// Issue #814: every way a call's event ends without an answer has its
/// cause, the ones a guest cannot reach in a test included: a guest that
/// returns without setting a response, and the event's task panicking or
/// cancelled (a runtime shutting down).
#[tokio::test]
async fn every_unanswered_call_has_a_cause() {
    use super::routing::{Ended, unanswered};
    use crate::metrics::Unavailable;
    let address = ActorAddress::new("default", "test", "callee").unwrap();
    let panicked = tokio::spawn(async { panic!("event task") })
        .await
        .unwrap_err();
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let cancelled = task.await.unwrap_err();
    let cut = Ended::Cut(super::host::Cut::Wall(Duration::from_secs(1)));
    for (event, closed, cause, why) in [
        (Ok(Ok(Some(cut))), false, Unavailable::Cut, "wall-clock"),
        (
            Ok(Ok(Some(Ended::Trapped("boom".into())))),
            false,
            Unavailable::Trapped,
            "boom",
        ),
        (
            Ok(Ok(Some(Ended::NoResponse))),
            false,
            Unavailable::NoResponse,
            "set no response",
        ),
        (Ok(Ok(None)), false, Unavailable::NoResponse, "no answer"),
        (
            Ok(Err(MailboxError::Gone(address.clone()))),
            false,
            Unavailable::Panicked,
            "stopped before answering",
        ),
        // Dropped with its actor at a stop: it may have partly run.
        (
            Ok(Err(MailboxError::Gone(address.clone()))),
            true,
            Unavailable::Interrupted,
            "stopped before answering",
        ),
        (
            Ok(Err(MailboxError::Closed(address.clone()))),
            true,
            Unavailable::Stopping,
            "shutting down",
        ),
        (Err(panicked), false, Unavailable::Panicked, "panicked"),
        (Err(cancelled), true, Unavailable::Interrupted, "cancelled"),
    ] {
        let refused = unanswered(event, closed);
        assert_eq!(refused.cause, cause, "{}", refused.why);
        assert!(refused.why.contains(why), "{}", refused.why);
    }
    // Only a call refused before it ran reads as a refusal.
    for cause in Unavailable::ALL {
        let refusal = matches!(
            cause,
            Unavailable::Unconfigured
                | Unavailable::Existence
                | Unavailable::Ownership
                | Unavailable::Refused
                | Unavailable::Deploy
                | Unavailable::Activation
                | Unavailable::Restored
                | Unavailable::Late
                | Unavailable::Stopping
                | Unavailable::Init
        );
        assert_eq!(cause.unanswered(), !refusal, "{}", cause.label());
    }
}

/// Issue #814: a call whose callee (a strict class) is running when the
/// node's stop begins, even one whose limit passes meanwhile: the stop
/// lets the event finish, and the caller gets its answer. Nothing is
/// counted as unavailable. (A batched hold's event is cut at the stop's
/// deadline instead: `cut`, as [`every_unanswered_call_has_a_cause`]
/// shows for a cut.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_running_when_the_node_stops_is_answered() {
    use crate::metrics::Unavailable;
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let (logs, _guard) = capture_logs();
    let calling = {
        let service = service.clone();
        tokio::spawn(async move {
            call_path(&service, "default", "callee", "POST", "/sleep?ms=1500").await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before: Vec<u64> = Unavailable::ALL
        .iter()
        .map(|c| unavailable(c.label()))
        .collect();
    service.begin_shutdown();
    service.shutdown(Duration::from_millis(100)).await;
    let got = within(calling).await.unwrap().unwrap();
    assert_eq!((got.status, got.body.as_slice()), (200, &b"slept\n"[..]));
    let after: Vec<u64> = Unavailable::ALL
        .iter()
        .map(|c| unavailable(c.label()))
        .collect();
    assert_eq!(before, after);
    assert!(
        logs.lines("cause=").is_empty(),
        "{:?}",
        logs.lines("cause=")
    );
}

/// Issue #814: the caller of a callee that trapped gets why in one line
/// (the trap, not the guest's backtrace); the log has it whole.
#[tokio::test]
async fn a_trapped_callees_caller_gets_one_line() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    match call_path(&service, "default", "callee", "POST", "/trap").await {
        Err(super::CallError::Failed(e)) => {
            assert!(!e.contains('\n'), "{e:?}");
            assert!(e.contains("wasm trap"), "{e:?}");
        }
        other => panic!("{:?}", other.map(|r| r.status)),
    }
}

/// Issue #814: an event that ran and ended with no answer (here dropped
/// with its actor at a stop) is never logged as a retryable refusal, as
/// one refused before it ran is.
#[tokio::test]
async fn an_interrupted_call_is_not_logged_as_retryable() {
    use crate::metrics::Unavailable;
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let (logs, _guard) = capture_logs();
    let address = ActorAddress::new("default", "test", "callee").unwrap();
    let interrupted =
        super::routing::unanswered(Ok(Err(MailboxError::Gone(address.clone()))), true);
    assert_eq!(interrupted.cause, Unavailable::Interrupted);
    service.inner.not_now(&address, &interrupted, "call");
    let lines = logs.lines("cause=interrupted");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("ended without an answer"), "{}", lines[0]);
    assert!(lines[0].contains("may have partly run"), "{}", lines[0]);
    assert!(!lines[0].contains("retryable"), "{}", lines[0]);
    let stopping = super::routing::unanswered(Ok(Err(MailboxError::Closed(address.clone()))), true);
    service.inner.not_now(&address, &stopping, "call");
    let lines = logs.lines("cause=stopping");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("refused, retryable"), "{}", lines[0]);
}

fn one_slot(host: &mut ActorHost) -> Arc<tokio::sync::Semaphore> {
    let queue = Arc::new(crate::sql_queue::SqlQueue::new(1));
    let slots = Arc::clone(&queue.slots);
    host.sql_queue = Some(queue);
    slots
}

#[tokio::test]
async fn sql_queue_cut_before_dispatch_keeps_the_database_in_the_host() {
    let f = fixture(Duration::from_secs(60));
    f.mailboxes
        .submit(&address("queued"), |host| {
            Box::pin(async move {
                let slots = one_slot(host);
                let occupied = slots.acquire().await.unwrap();
                let (started, mut seen) = oneshot::channel();
                let mut call = host.with_guest_db(move |_| {
                    let _ = started.send(());
                });
                assert!(futures_util::poll!(&mut call).is_pending());
                drop(call);
                assert!(host.pending_db.is_none(), "dispatched without a slot");
                // Host cleanup needs no slot, even when this app has none left.
                within(host.with_db(|db| db.end_event()))
                    .await
                    .unwrap()
                    .unwrap();
                drop(occupied);
                assert!(seen.try_recv().is_err());
                assert_eq!(slots.available_permits(), 1);
            })
        })
        .await
        .unwrap();
}

#[test]
fn sql_queue_cut_in_the_blocking_pool_skips_the_job() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        let f = fixture(Duration::from_secs(60));
        f.mailboxes
            .submit(&address("pool"), |host| {
                Box::pin(async move {
                    let slots = one_slot(host);
                    let (release, wait) = mpsc::channel::<()>();
                    let blocker = tokio::task::spawn_blocking(move || wait.recv());
                    let (started, seen) = oneshot::channel();
                    let mut call = host.with_guest_db(move |_| {
                        let _ = started.send(());
                    });
                    assert!(futures_util::poll!(&mut call).is_pending());
                    drop(call);
                    assert!(host.pending_db.is_some());
                    release.send(()).unwrap();
                    blocker.await.unwrap().unwrap();
                    within(host.drain_db()).await.unwrap();
                    assert!(seen.await.is_err(), "a cancelled worker began the call");
                    assert_eq!(slots.available_permits(), 1);
                })
            })
            .await
            .unwrap();
    });
}

async fn cut_sql_at(point: &'static str) {
    let f = fixture(Duration::from_secs(60));
    f.mailboxes
        .submit(&address("writer"), move |host| {
            Box::pin(cut_sql_worker(host, point))
        })
        .await
        .unwrap();
}

async fn cut_sql_worker(host: &mut ActorHost, point: &'static str) {
    use wasmkeep_storage::SqlValue::Integer;
    use wasmkeep_storage::faults::{held, hold_next, release};
    let slots = one_slot(host);
    host.with_db(|db| {
        db.exec("CREATE TABLE t(x)", &[]).unwrap();
        db.start_capture().unwrap();
        db.exec("INSERT INTO t VALUES(1)", &[]).unwrap();
        db.exec("BEGIN", &[]).unwrap();
        db.exec("INSERT INTO t VALUES(2)", &[]).unwrap();
    })
    .await
    .unwrap();
    hold_next(point);
    let mut call = Box::pin(async {
        if point == "commit" {
            let _ = host
                .exec_durable_untimed("COMMIT".into(), vec![])
                .await
                .unwrap();
        } else {
            let _ = host
                .with_guest_db(|db| db.query("INSERT INTO t VALUES(3) RETURNING x", &[]))
                .await
                .unwrap();
        }
    });
    tokio::select! {
        () = &mut call => panic!("missed {point}"),
        () = within(async { while !held(point) { tokio::task::yield_now().await; } }) => {}
    }
    drop(call);
    let reused = slots.try_acquire().is_ok();
    release(point);
    within(host.drain_db()).await.unwrap();
    assert_eq!(slots.available_permits(), 1);
    host.with_db(|db| {
        db.end_event().unwrap();
        assert!(!db.in_transaction());
        assert!(db.take_changes().unwrap().is_some());
    })
    .await
    .unwrap();
    let rows = host
        .with_guest_db(|db| db.query("SELECT x FROM t ORDER BY x", &[]))
        .await
        .unwrap()
        .unwrap();
    let mut expected = vec![vec![Integer(1)]];
    if point == "commit" {
        expected.push(vec![Integer(2)]);
    }
    assert_eq!(rows.values, expected);
    assert!(!reused, "slot reused before the worker left {point}");
}

#[tokio::test]
async fn sql_queue_cut_during_a_write_rolls_back_the_open_transaction() {
    cut_sql_at("returning:release").await;
}

#[tokio::test]
async fn sql_queue_cut_at_commit_keeps_exactly_one_commit() {
    cut_sql_at("commit").await;
}

#[tokio::test]
async fn sql_queue_detached_worker_keeps_its_slot_after_sql_returns() {
    let f = fixture(Duration::from_secs(60));
    f.mailboxes
        .submit(&address("held"), |host| {
            Box::pin(async move {
                let slots = one_slot(host);
                let (done, ready) = oneshot::channel();
                let (release, wait) = mpsc::channel();
                let mut call = host.with_guest_db(move |db| {
                    db.query("SELECT 1", &[]).unwrap();
                    done.send(()).unwrap();
                    let _ = wait.recv();
                });
                tokio::select! {
                    _ = &mut call => panic!("worker left early"),
                    r = within(ready) => r.unwrap()
                }
                drop(call);
                let reused = slots.try_acquire().is_ok();
                release.send(()).unwrap();
                within(host.drain_db()).await.unwrap();
                assert!(!reused, "the cut returned the worker's slot");
                assert_eq!(slots.available_permits(), 1);
            })
        })
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn sql_queue_wait_ends_with_the_event_and_counts_only_wall_timeouts() {
    use super::host::{Cut, Ends, Waits};
    let mut limits = crate::AppLimits::default();
    limits.set_max_sql_in_flight(1).unwrap();
    let queue = limits.sql_queue.as_ref().unwrap();
    let slot = queue.acquire().await.unwrap();
    let usage = crate::metrics::usage::usage("default", "default");
    usage.set_limits(
        &limits,
        Duration::from_millis(50),
        Duration::from_millis(40),
    );
    let page = || crate::metrics::render_for(Default::default(), &Default::default());
    let sample = |key: &str, value: &str| {
        assert!(
            page().contains(&format!(
                "wasmkeep_app_sql_{key}{{tenant=\"default\",app=\"default\"}} {value}\n"
            )),
            "{key}"
        );
    };
    sample("cpu_budget_seconds", "0.04");
    sample("slots", "1");
    sample("slots_in_use", "1");
    let restarted = limits.clone();
    let same = restarted.sql_queue.unwrap();
    let wall = Duration::from_millis(100);
    let limit = |f| super::host::limit(Ends::after(wall), Waits::nothing(), None, f);
    let mut cancelled = Box::pin(limit(same.acquire()));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    let cut = limit(same.acquire()).await;
    assert!(matches!(cut, Err(Cut::Wall(_))));
    sample("waits_total", "2");
    sample("wait_seconds_total", "0.1");
    sample("wait_timeouts_total", "1");
    drop(slot);
    sample("slots_in_use", "0");
    assert_eq!(usage.sql_ns.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn sql_queue_grant_at_the_deadline_starts_nothing() {
    let queue = crate::sql_queue::SqlQueue::new(1);
    let slot = queue.acquire().await.unwrap();
    let wall = Duration::from_millis(10);
    let mut event = Box::pin(super::host::limit(
        super::host::Ends::after(wall),
        super::host::Waits::nothing(),
        None,
        queue.acquire(),
    ));
    assert!(futures_util::poll!(&mut event).is_pending());
    tokio::time::advance(wall).await;
    drop(slot);
    assert!(matches!(event.await, Err(super::host::Cut::Wall(_))));
    assert_eq!(queue.slots.available_permits(), 1);
}

#[tokio::test]
async fn sql_queue_skips_cancelled_waiters_in_order() {
    let queue = crate::sql_queue::SqlQueue::new(1);
    let slot = queue.acquire().await.unwrap();
    let mut first = Box::pin(queue.acquire());
    let mut middle = Box::pin(queue.acquire());
    let mut last = Box::pin(queue.acquire());
    for wait in [&mut first, &mut middle, &mut last] {
        assert!(futures_util::poll!(wait).is_pending());
    }
    drop(middle);
    drop(slot);
    assert!(futures_util::poll!(&mut last).is_pending());
    drop(within(first).await.unwrap());
    drop(within(last).await.unwrap());
    assert_eq!(queue.slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn without_a_cluster_a_forward_header_cannot_skip_the_request_rate() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service_with(data.path(), 8, &[], |config| {
        config.app_limits.set_request_rate(1, 1).unwrap();
    });
    let mut request = hyper::Request::builder()
        .uri("/actor/test/a")
        .header(crate::cluster::FORWARDED, "1")
        .header(crate::cluster::APP, "default/default")
        .body(())
        .unwrap();
    assert!(service.prepare_ingress(&mut request).is_none());
    assert!(!request.headers().contains_key(crate::cluster::FORWARDED));
    assert_eq!(service.prepare_ingress(&mut request).unwrap().status(), 429);
}

/// A guest that wrote and then returned without an answer may have saved the write, as one
/// that trapped may: the host's `500` says that the outcome is unknown (ADR 0067, G7).
#[tokio::test]
async fn a_request_that_wrote_and_got_no_answer_is_told_unknown() {
    let data = tempfile::tempdir().unwrap();
    let service = call_service(data.path(), 16, &[]);
    let mut told = Vec::new();
    for path in ["/durable?then=trap", "/durable-unanswered"] {
        let address = ActorAddress::new("default", "test", "silent").unwrap();
        let req = hyper::Request::post(path)
            .header(hyper::header::HOST, "t")
            .body(http_body_util::Empty::<bytes::Bytes>::new())
            .unwrap();
        let Ok(response) = service
            .dispatch(address, req, Arc::from(Vec::new()), false)
            .await
        else {
            panic!("handed back");
        };
        let outcome = response.headers().get(crate::cluster::OUTCOME);
        told.push((
            path,
            response.status().as_u16(),
            outcome.map(|v| v.to_str().unwrap().to_owned()),
        ));
    }
    let kept = call_path(&service, "default", "silent", "GET", "/durable").await;
    assert_eq!(kept.unwrap().body, b"2\n", "both writes were kept");
    let unknown = Some("unknown".to_owned());
    assert_eq!(
        told,
        [
            ("/durable?then=trap", 500, unknown.clone()),
            ("/durable-unanswered", 500, unknown),
        ]
    );
}

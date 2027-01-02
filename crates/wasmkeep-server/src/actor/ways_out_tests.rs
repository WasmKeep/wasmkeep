//! The ways out of a gated actor (ADR 0067, section 2): each host function
//! on the waiting side of `wasmkeep_wit::ways_out::TABLE` asks before it
//! does anything, by its own name, and what it asks for is that the bucket
//! has every commit.

#![allow(clippy::unwrap_used)] // test code

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use wasmkeep_wit::wasmkeep::actor::{blobs, http_stream};
use wasmkeep_wit::wasmkeep::connect::{mysql, nats, postgres, postgres_transactions, redis, s3};
use wasmkeep_wit::ways_out::{self, TABLE};
use wasmtime::component::Resource;

use super::gate_tests::{on_gated, waits};
use super::upload_task_tests::fixture;
use super::*;
use crate::replica::Gate;

/// A host of `s`'s database under its hold, as an event has it.
pub(super) fn host_of(s: &mut ActorState, gate: Option<Gate>) -> ActorHost {
    let mut host = ActorHost::new(
        s.db.take().unwrap(),
        Arc::clone(&s.sockets),
        crate::egress::EgressHooks::new(Arc::clone(&s.egress)),
    );
    host.replica = Some(s.batched_replica().unwrap());
    host.batched = Some(BatchedEvent {
        flush_until: tokio::time::Instant::now() + Duration::from_secs(20),
        completion: s.completion(),
        gate,
        answer_set: false,
        room: None,
    });
    host
}

pub(super) async fn sql(host: &mut ActorHost, sql: &str) {
    storage::Host::exec(host, sql.into(), vec![])
        .await
        .unwrap()
        .unwrap();
}

fn request() -> CallRequest {
    CallRequest {
        method: "GET".into(),
        path: "/".into(),
        headers: vec![],
        body: vec![],
    }
}

/// Each of them, called inside an open transaction: refused by its name
/// before anything else happens, so with arguments that mean nothing. A
/// row of the table that no call here stands for fails the test, and so
/// does a call that goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn every_call_on_the_waiting_side_asks_by_its_name_before_anything_leaves() {
    let f = fixture().await;
    on_gated(&f, "asks", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate));
            sql(&mut host, "BEGIN").await;
            let mut asked = BTreeSet::new();
            macro_rules! refused {
                ($interface:expr, $function:expr, $call:expr) => {{
                    let said = match $call.await {
                        Ok(_) => panic!("{} {} went on", $interface, $function),
                        Err(e) => format!("{e:#}"),
                    };
                    let call = ways_out::spoken($interface, $function);
                    assert!(
                        said.contains(&format!("`{call}` inside an open transaction"))
                            && said.contains("Commit or roll back before you call out."),
                        "{call}: {said}"
                    );
                    asked.insert(($interface, $function));
                }};
            }
            let h = &mut host;
            let b = || "binding".to_owned();
            let k = || "key".to_owned();

            refused!(
                ways_out::ACTORS,
                "call",
                actors::Host::call(h, "c/x".into(), request())
            );
            refused!(
                ways_out::CALLS,
                "call-many",
                calls::Host::call_many(h, vec![("c/x".into(), request())])
            );
            refused!(
                ways_out::WEBSOCKETS,
                "send",
                websockets::Host::send(h, 1, WsMessageWit::Text("m".into()))
            );
            refused!(
                ways_out::WEBSOCKETS,
                "close",
                websockets::Host::close(h, 1, 1000, String::new())
            );

            use ways_out::HTTP_STREAM;
            refused!(
                HTTP_STREAM,
                "open",
                http_stream::Host::open(h, "GET".into(), "http://x/".into(), vec![], vec![], 1, 1)
            );
            refused!(HTTP_STREAM, "read", http_stream::Host::read(h, 1));
            refused!(HTTP_STREAM, "events", http_stream::Host::events(h, 1));
            refused!(HTTP_STREAM, "close", http_stream::Host::close(h, 1));

            use ways_out::BLOBS;
            let write = || blobs::WriteOptions {
                content_type: None,
                condition: blobs::Condition::Any,
            };
            refused!(BLOBS, "head", blobs::Host::head(h, k()));
            refused!(BLOBS, "get", blobs::Host::get(h, k()));
            refused!(BLOBS, "put", blobs::Host::put(h, k(), vec![], write()));
            refused!(BLOBS, "open-read", blobs::Host::open_read(h, k(), None));
            refused!(
                BLOBS,
                "open-write",
                blobs::Host::open_write(h, k(), write())
            );
            refused!(
                BLOBS,
                "[method]upload.body",
                blobs::HostUpload::body(h, Resource::new_borrow(1))
            );
            refused!(
                BLOBS,
                "[static]upload.finish",
                blobs::HostUpload::finish(h, Resource::new_own(1))
            );
            refused!(BLOBS, "delete", blobs::Host::delete(h, k()));
            refused!(BLOBS, "list", blobs::Host::list(h, k(), None, 1));
            refused!(
                BLOBS,
                "link-download",
                blobs::Host::link_download(
                    h,
                    k(),
                    blobs::DownloadOptions {
                        expires_in_secs: None,
                        disposition: blobs::Disposition::Inline,
                    }
                )
            );
            refused!(
                BLOBS,
                "link-upload",
                blobs::Host::link_upload(
                    h,
                    k(),
                    blobs::UploadOptions {
                        size: 1,
                        content_type: "text/plain".into(),
                        expires_in_secs: None,
                    }
                )
            );

            use ways_out::POSTGRES;
            let pg = || postgres::Options { timeout_ms: None };
            refused!(
                POSTGRES,
                "query",
                postgres::Host::query(h, b(), "select 1".into(), vec![], pg())
            );
            refused!(
                POSTGRES,
                "exec",
                postgres::Host::exec(h, b(), "select 1".into(), vec![], pg())
            );
            refused!(
                POSTGRES,
                "batch",
                postgres::Host::batch(h, b(), vec![], pg())
            );
            use ways_out::POSTGRES_TRANSACTIONS as TX;
            refused!(
                TX,
                "begin",
                postgres_transactions::Host::begin(h, b(), pg())
            );
            refused!(
                TX,
                "[method]transaction.query",
                postgres_transactions::HostTransaction::query(
                    h,
                    Resource::new_borrow(1),
                    "select 1".into(),
                    vec![],
                    pg()
                )
            );
            refused!(
                TX,
                "[method]transaction.exec",
                postgres_transactions::HostTransaction::exec(
                    h,
                    Resource::new_borrow(1),
                    "select 1".into(),
                    vec![],
                    pg()
                )
            );
            refused!(
                TX,
                "[method]transaction.commit",
                postgres_transactions::HostTransaction::commit(h, Resource::new_borrow(1))
            );
            refused!(
                TX,
                "[method]transaction.rollback",
                postgres_transactions::HostTransaction::rollback(h, Resource::new_borrow(1))
            );

            use ways_out::REDIS;
            let r = || redis::Options { timeout_ms: None };
            refused!(REDIS, "command", redis::Host::command(h, b(), vec![], r()));
            refused!(
                REDIS,
                "pipeline",
                redis::Host::pipeline(h, b(), vec![], r())
            );
            refused!(REDIS, "atomic", redis::Host::atomic(h, b(), vec![], r()));

            use ways_out::MYSQL;
            let my = || mysql::Options { timeout_ms: None };
            refused!(
                MYSQL,
                "query",
                mysql::Host::query(h, b(), "select 1".into(), vec![], my())
            );
            refused!(
                MYSQL,
                "exec",
                mysql::Host::exec(h, b(), "select 1".into(), vec![], my())
            );
            refused!(MYSQL, "batch", mysql::Host::batch(h, b(), vec![], my()));

            use ways_out::NATS;
            refused!(
                NATS,
                "publish",
                nats::Host::publish(
                    h,
                    b(),
                    "s".into(),
                    vec![],
                    vec![],
                    nats::PublishOptions {
                        timeout_ms: None,
                        jetstream: false,
                    }
                )
            );
            refused!(
                NATS,
                "request",
                nats::Host::request(
                    h,
                    b(),
                    "s".into(),
                    vec![],
                    vec![],
                    nats::RequestOptions { timeout_ms: None }
                )
            );

            use ways_out::S3;
            let o = || s3::Options { timeout_ms: None };
            refused!(S3, "head", s3::Host::head(h, b(), k(), o()));
            refused!(
                S3,
                "get",
                s3::Host::get(
                    h,
                    b(),
                    k(),
                    s3::GetOptions {
                        range: None,
                        timeout_ms: None,
                    }
                )
            );
            refused!(
                S3,
                "put",
                s3::Host::put(
                    h,
                    b(),
                    k(),
                    vec![],
                    s3::PutOptions {
                        content_type: None,
                        if_absent: false,
                        if_match: None,
                        timeout_ms: None,
                    }
                )
            );
            refused!(S3, "delete", s3::Host::delete(h, b(), k(), o()));
            refused!(
                S3,
                "list",
                s3::Host::list(
                    h,
                    b(),
                    k(),
                    s3::ListOptions {
                        after: None,
                        limit: None,
                        timeout_ms: None,
                    }
                )
            );
            refused!(
                S3,
                "link-download",
                s3::Host::link_download(
                    h,
                    b(),
                    k(),
                    s3::DownloadOptions {
                        content_type: None,
                        content_disposition: None,
                        seconds: None,
                        timeout_ms: None,
                    }
                )
            );
            refused!(
                S3,
                "link-upload",
                s3::Host::link_upload(
                    h,
                    b(),
                    k(),
                    s3::UploadOptions {
                        size: 1,
                        content_type: "text/plain".into(),
                        seconds: None,
                        timeout_ms: None,
                    }
                )
            );

            // The two of WASI HTTP are the host's own functions over the
            // library's (`classes::own_http`), which ask the same way; a
            // guest shows that they are linked (the cluster tests).
            for (interface, function) in [
                (ways_out::WASI_HTTP_OUTGOING, ways_out::HANDLE),
                (ways_out::WASI_HTTP_TYPES, ways_out::REQUEST_BODY),
            ] {
                refused!(interface, function, h.leaving(interface, function));
            }
            for (interface, function, way) in TABLE {
                assert!(
                    !way.waits() || asked.contains(&(*interface, *function)),
                    "{interface} {function} waits by the table, and no call here asks for it"
                );
            }
            // What is inside goes on, in a transaction too.
            assert_eq!(
                actors::Host::self_address(h).await.is_err(),
                h.call.is_none()
            );
            assert!(websockets::Host::connections(h).await.is_ok());
            sql(&mut host, "ROLLBACK").await;
            s.db = host.db.take();
        })
    })
    .await;
}

/// A way out waits until the bucket has every commit of the actor, and no
/// longer; a commit after one that is complete waits for nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_way_out_waits_for_the_bucket_and_a_commit_after_it_does_not() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "waits", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate));
            gated.open.send_replace(false);
            sql(&mut host, "INSERT INTO t VALUES (1)").await;
            {
                let mut out = Box::pin(host.leaving(ways_out::ACTORS, "call"));
                assert!(
                    waits(&mut out).await,
                    "it left before the bucket had the row"
                );
                assert!(gated.segments("waits").await.is_empty());
                gated.open.send_replace(true);
                out.await.unwrap();
            }
            assert_eq!(gated.segments("waits").await.len(), 1);
            // Complete when it returned: the next commit is the event's
            // own business again.
            gated.open.send_replace(false);
            tokio::time::timeout(
                Duration::from_secs(5),
                sql(&mut host, "INSERT INTO t VALUES (2)"),
            )
            .await
            .expect("a commit after a call that is complete waited for the bucket");
            assert_eq!(gated.segments("waits").await.len(), 1);
            gated.open.send_replace(true);
            host.leaving(ways_out::ACTORS, "call").await.unwrap();
            s.db = host.db.take();
        })
    })
    .await;
}

/// While the body of a request of the guest's own is open, each commit is
/// in the bucket before the guest runs on, which could write into the
/// body; once the body is finished, no more. A transaction cannot be made
/// durable, so one that is opened meanwhile ends the event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_while_a_body_is_open_is_in_the_bucket_before_the_guest_runs_on() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "open", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate));
            host.body_opened(7);
            gated.open.send_replace(false);
            {
                let mut wrote = Box::pin(sql(&mut host, "INSERT INTO t VALUES (1)"));
                assert!(
                    waits(&mut wrote).await,
                    "the guest ran on with a body open and its row not in the bucket"
                );
                gated.open.send_replace(true);
                wrote.await;
            }
            assert_eq!(gated.segments("open").await.len(), 1);
            let refused = storage::Host::exec(&mut host, "BEGIN".into(), vec![])
                .await
                .map(|_| ())
                .unwrap_err();
            let said = format!("{refused:#}");
            assert!(
                said.contains("while the body of a request is still open")
                    && said.contains("inside an open transaction"),
                "{said}"
            );
            host.with_db(|db| db.exec("ROLLBACK", &[]))
                .await
                .unwrap()
                .unwrap();
            // Another body's end changes nothing; its own does.
            host.body_finished(8);
            host.body_finished(7);
            gated.open.send_replace(false);
            tokio::time::timeout(
                Duration::from_secs(5),
                sql(&mut host, "INSERT INTO t VALUES (2)"),
            )
            .await
            .expect("a commit waited with no body open");
            sql(&mut host, "BEGIN").await;
            sql(&mut host, "COMMIT").await;
            gated.open.send_replace(true);
            host.leaving(ways_out::ACTORS, "call").await.unwrap();
            s.db = host.db.take();
        })
    })
    .await;
}

/// Under a hold that is not gated nothing waits and nothing is refused: a
/// batched class calls out inside a transaction as it always did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_that_is_not_gated_is_asked_nothing() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "plain", move |s, _| {
        Box::pin(async move {
            let mut host = host_of(s, None);
            gated.open.send_replace(false);
            sql(&mut host, "INSERT INTO t VALUES (1)").await;
            sql(&mut host, "BEGIN").await;
            host.body_opened(7);
            sql(&mut host, "INSERT INTO t VALUES (2)").await;
            host.leaving(ways_out::ACTORS, "call").await.unwrap();
            sql(&mut host, "COMMIT").await;
            gated.open.send_replace(true);
            s.db = host.db.take();
        })
    })
    .await;
}

/// The start functions of an instance are guest code under the hold: an
/// earlier event committed and its upload is held, the instance after it
/// went (as after a trap), and the next one's start function reads and
/// calls out. It waits for the bucket as an event's call does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_function_that_calls_out_waits_for_what_the_hold_committed() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "start", move |s, _| {
        Box::pin(async move {
            // A component whose start function calls the host's `out`.
            let component = s
                .runtime
                .compile(
                    &wat::parse_str(
                        r#"
        (component
          (import "out" (func $out))
          (core func $out (canon lower (func $out)))
          (core module $m
            (import "" "out" (func $out))
            (func $start call $out)
            (start $start))
          (core instance (instantiate $m
            (with "" (instance (export "out" (func $out)))))))
    "#,
                    )
                    .unwrap(),
                )
                .unwrap();
            let (asked, left) = (
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
            );
            let mut linker = super::classes::actor_linker(&s.runtime).unwrap();
            let (asked_in, left_in) = (Arc::clone(&asked), Arc::clone(&left));
            linker
                .root()
                .func_wrap_async("out", move |mut store, (): ()| {
                    let (asked, left) = (Arc::clone(&asked_in), Arc::clone(&left_in));
                    Box::new(async move {
                        let host: &mut ActorHost = store.data_mut();
                        // It reads what the earlier event wrote.
                        let rows = host
                            .with_db(|db| db.query("SELECT v FROM t", &[]).map(|r| r.values.len()))
                            .await??;
                        assert_eq!(rows, 1);
                        asked.store(true, Ordering::SeqCst);
                        host.leaving(ways_out::ACTORS, "call").await?;
                        left.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                })
                .unwrap();
            let mut class = (*s.class).clone();
            class.pre = linker.instantiate_pre(&component).unwrap();
            class.writes = crate::apps::Writes::Gated;
            s.class = Arc::new(class);

            // The earlier event: a commit, marked, its upload held.
            gated.open.send_replace(false);
            let db = s.db.as_mut().unwrap();
            db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
            {
                let mut ready = Box::pin(s.ensure_ready());
                assert!(
                    waits(&mut ready).await,
                    "the start function ran on with the row not in the bucket"
                );
                assert!(
                    asked.load(Ordering::SeqCst),
                    "the start function did not run"
                );
                assert!(
                    !left.load(Ordering::SeqCst),
                    "a start function's call left before the bucket had the row"
                );
                gated.open.send_replace(true);
                // The component is no actor: it has no events. Its start
                // function ran to its end all the same.
                let _ = ready.await;
            }
            assert!(left.load(Ordering::SeqCst));
            assert_eq!(gated.segments("start").await.len(), 1);
        })
    })
    .await;
}

/// Gives `s` a gated class whose component is one start function, which does
/// what `out` does.
pub(super) fn starts_with(
    s: &mut ActorState,
    out: impl for<'a> Fn(&'a mut ActorHost) -> futures_util::future::BoxFuture<'a, wasmtime::Result<()>>
    + Clone
    + Send
    + Sync
    + 'static,
) {
    let component = r#"
        (component
          (import "out" (func $out))
          (core func $out (canon lower (func $out)))
          (core module $m
            (import "" "out" (func $out))
            (func $start call $out)
            (start $start))
          (core instance (instantiate $m
            (with "" (instance (export "out" (func $out)))))))
    "#;
    let component = s
        .runtime
        .compile(&wat::parse_str(component).unwrap())
        .unwrap();
    let mut linker = super::classes::actor_linker(&s.runtime).unwrap();
    linker
        .root()
        .func_wrap_async("out", move |mut store, (): ()| {
            let out = out.clone();
            Box::new(async move { out(store.data_mut()).await })
        })
        .unwrap();
    let mut class = (*s.class).clone();
    class.pre = linker.instantiate_pre(&component).unwrap();
    class.writes = crate::apps::Writes::Gated;
    s.class = Arc::new(class);
}

/// A request whose instance does not start: a start function read a row, and
/// trapped with it in its text. What the caller gets waits until the bucket
/// has the row, which an earlier event committed or the start function
/// itself, with no event after it. It is the answer of an event that ran,
/// and "unknown" if the upload failed: never "not run" (G7).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_trap_in_a_start_function_says_waits_for_what_it_read() {
    use super::gate_tests::write_settled;
    use super::routing::Ended;
    use super::state::Outcome;
    use super::upload_task_tests::capture;
    type NoBody = http_body_util::Empty<bytes::Bytes>;
    let f = fixture().await;
    for (name, writes, fails) in [
        ("reads", false, false),
        ("writes", true, false),
        ("deletes", true, false),
        ("alarm", true, false),
        ("fails", false, true),
    ] {
        let gated = Arc::clone(&f.gated);
        on_gated(&f, name, move |s, _| {
            Box::pin(async move {
                starts_with(s, move |host| {
                    Box::pin(async move {
                        if writes {
                            sql(host, "INSERT INTO t VALUES (1)").await;
                        }
                        let rows = storage::Host::query(host, "SELECT v FROM t".into(), vec![])
                            .await?
                            .unwrap();
                        // Goes with the instance: no reset comes to wait for.
                        if name == "deletes" {
                            storage::Host::delete_self(host).await?;
                        }
                        if name == "alarm" {
                            alarms::Host::set_alarm(host, 4_000_000_000_000).await?;
                        }
                        Err(wasmtime::format_err!("it read {} row", rows.values.len()))
                    })
                });
                gated.open.send_replace(false);
                if !writes {
                    write_settled(s).await;
                    capture(s).await;
                    gated.upload_at_the_gate().await;
                }
                let (to, mut answer) = tokio::sync::oneshot::channel::<Outcome<NoBody>>();
                let request = hyper::Request::new(NoBody::new());
                let ended = Box::pin(s.request(request, to, Arc::from(Vec::new()))).await;
                assert!(ended.is_none(), "{name}");
                assert!(
                    waits(&mut answer).await,
                    "{name}: the trap was told before the bucket had the row it speaks of"
                );
                gated
                    .fails
                    .store(fails, std::sync::atomic::Ordering::SeqCst);
                gated.open.send_replace(true);
                let told = tokio::time::timeout(Duration::from_secs(10), answer)
                    .await
                    .unwrap_or_else(|_| panic!("{name}: the answer was never told"))
                    .unwrap();
                match told {
                    Outcome::Ended(Ended::Trapped(why)) if !fails => {
                        assert_eq!(why, "it read 1 row", "{name}");
                        assert_eq!(gated.segments(name).await.len(), 1, "{name}");
                        // In the bucket with what else was committed, so
                        // listed there too: another node may have to fire it.
                        use futures_util::StreamExt as _;
                        let keys = object_store::ObjectStore::list(&*gated, None);
                        let keys: Vec<_> = keys
                            .map(|k| k.unwrap().location.to_string())
                            .collect()
                            .await;
                        let listed = keys.iter().filter(|k| k.contains("/alarms/")).count();
                        assert_eq!(listed, usize::from(name == "alarm"), "{name}: {keys:?}");
                    }
                    Outcome::Unknown if fails => {}
                    _ => panic!("{name}: another answer"),
                }
                gated
                    .fails
                    .store(false, std::sync::atomic::Ordering::SeqCst);
            })
        })
        .await;
    }
}

/// A start function cut at the event's time limit ran too, and may have
/// written: the hold is given up, and the caller is told "unknown", not that
/// nothing ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_function_cut_short_is_not_told_as_not_run() {
    use super::state::Outcome;
    type NoBody = http_body_util::Empty<bytes::Bytes>;
    let f = fixture().await;
    on_gated(&f, "cut", |s, _| {
        Box::pin(async move {
            starts_with(s, |host| {
                Box::pin(async move {
                    sql(host, "INSERT INTO t VALUES (1)").await;
                    std::future::pending().await
                })
            });
            s.limits.wall = Duration::from_millis(300);
            let (to, answer) = tokio::sync::oneshot::channel::<Outcome<NoBody>>();
            let request = hyper::Request::new(NoBody::new());
            Box::pin(s.request(request, to, Arc::from(Vec::new()))).await;
            let told = tokio::time::timeout(Duration::from_secs(10), answer)
                .await
                .expect("never told")
                .unwrap();
            let told = match told {
                Outcome::Unknown => "unknown",
                Outcome::Refused(_) => "refused, as not run",
                _ => "another answer",
            };
            assert_eq!(told, "unknown");
        })
    })
    .await;
}

/// What the host takes from the guest after any statement has the next
/// boundary as its position: after `exec`, after a `query` (a statement
/// given to it may write), after `set-alarm` and after `clear-alarm`. So
/// an answer taken then waits for the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_taken_after_any_statement_waits_for_what_it_wrote() {
    use wasmkeep_wit::wasmkeep::actor::alarms;
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "after", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate.clone()));
            for call in ["exec", "query", "set-alarm", "clear-alarm"] {
                // Open to all that is there, before the call.
                gate.wait(gate.position()).await.unwrap();
                gated.open.send_replace(false);
                match call {
                    "exec" => sql(&mut host, "INSERT INTO t VALUES (1)").await,
                    "query" => {
                        storage::Host::query(
                            &mut host,
                            "INSERT INTO t VALUES (2) RETURNING v".into(),
                            vec![],
                        )
                        .await
                        .unwrap()
                        .unwrap();
                    }
                    "set-alarm" => alarms::Host::set_alarm(&mut host, 1).await.unwrap(),
                    _ => alarms::Host::clear_alarm(&mut host).await.unwrap(),
                }
                {
                    let mut told = Box::pin(gate.wait(gate.position()));
                    assert!(
                        waits(&mut told).await,
                        "what was taken after `{call}` was told before the bucket had its write"
                    );
                    gated.open.send_replace(true);
                    host.leaving(ways_out::ACTORS, "call").await.unwrap();
                    told.await.unwrap();
                }
            }
            s.db = host.db.take();
        })
    })
    .await;
}

/// An answer set inside an open transaction waits for the commit, and for
/// the bucket to have it: no boundary can be marked where it was set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_set_inside_an_open_transaction_waits_for_its_commit() {
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    on_gated(&f, "in-tx", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let mut host = host_of(s, Some(gate.clone()));
            sql(&mut host, "BEGIN").await;
            sql(&mut host, "INSERT INTO t VALUES (1)").await;
            host.answer_set().await;
            let mut told = Box::pin(gate.wait(gate.position()));
            assert!(
                waits(&mut told).await,
                "an answer set inside a transaction was told before the commit"
            );
            gated.open.send_replace(false);
            sql(&mut host, "COMMIT").await;
            assert!(
                waits(&mut told).await,
                "an answer set inside a transaction was told before the bucket had the commit"
            );
            assert!(gated.segments("in-tx").await.is_empty());
            gated.open.send_replace(true);
            told.await.unwrap();
            assert_eq!(gated.segments("in-tx").await.len(), 1);
            s.db = host.db.take();
        })
    })
    .await;
}

/// An answer set inside an open transaction, whose body then fills its
/// room at the gate: nothing of it can leave before the commit, and the
/// guest, which waits in its write, cannot commit. Refused at once: the
/// guest's write fails, and the caller gets the host's error, which says
/// why and what to do, once the event's writes are in the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_fills_its_room_inside_a_transaction_is_refused() {
    use super::gate_tests::{answer_of_frames, carry};
    use super::state::Outcome;
    use bytes::Bytes;
    type NoBody = http_body_util::Empty<Bytes>;
    let f = fixture().await;
    on_gated(&f, "tx-body", move |s, gate| {
        Box::pin(async move {
            gate.base_settled();
            let left = s.left();
            let mut host = host_of(s, Some(gate.clone()));
            sql(&mut host, "BEGIN").await;
            sql(&mut host, "INSERT INTO t VALUES (1)").await;
            host.answer_set().await;
            let (to, mut answer) = tokio::sync::oneshot::channel::<Outcome<NoBody>>();
            let carried = carry(&gate, left, to);
            let (frames, response) = answer_of_frames();
            let carried = carried.serves(response).await;
            let piece = || Ok(http_body::Frame::data(Bytes::from(vec![b'a'; 32 << 10])));
            // The guest writes on until its write fails: the body is gone.
            let writes = async { while frames.send(piece()).await.is_ok() {} };
            tokio::time::timeout(Duration::from_secs(5), writes)
                .await
                .expect("the body stood full behind the open transaction");
            assert!(
                waits(&mut answer).await,
                "the error left before the event's writes"
            );
            sql(&mut host, "COMMIT").await;
            let told = tokio::time::timeout(Duration::from_secs(10), answer)
                .await
                .expect("the error was never told");
            let Ok(Outcome::Failed(said)) = told else {
                panic!("not the host's error")
            };
            assert!(
                said.contains("inside an open transaction")
                    && said.contains("Commit before you stream."),
                "{said}"
            );
            drop(carried);
            s.db = host.db.take();
        })
    })
    .await;
}

/// A batched hold's start functions run as its events do: the hold's
/// database captures in batches already (an earlier event committed, and
/// the instance after it went, as after a trap), and the next instance's
/// start function calls `exec-durable`. It is a flush of the hold, as in an
/// event: it succeeds once the bucket has the commits, and replication
/// goes on. Taken for a strict hold's, it could not capture, failed, and
/// stopped the hold's replication.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_function_of_a_batched_hold_writes_durably_as_an_event_does() {
    use std::sync::Mutex;
    let f = fixture().await;
    let gated = Arc::clone(&f.gated);
    let address = ActorAddress::new("t", "c", "batched-start").unwrap();
    f.mailboxes
        .submit(&address, move |s: &mut ActorState| {
            Box::pin(async move {
                super::batched_state_tests::restored_as(s, crate::apps::Writes::Batched).await;
                let component = s
                    .runtime
                    .compile(
                        &wat::parse_str(
                            r#"
        (component
          (import "out" (func $out))
          (core func $out (canon lower (func $out)))
          (core module $m
            (import "" "out" (func $out))
            (func $start call $out)
            (start $start))
          (core instance (instantiate $m
            (with "" (instance (export "out" (func $out)))))))
    "#,
                        )
                        .unwrap(),
                    )
                    .unwrap();
                let said = Arc::new(Mutex::new(None));
                let mut linker = super::classes::actor_linker(&s.runtime).unwrap();
                let said_in = Arc::clone(&said);
                linker
                    .root()
                    .func_wrap_async("out", move |mut store, (): ()| {
                        let said = Arc::clone(&said_in);
                        Box::new(async move {
                            let host: &mut ActorHost = store.data_mut();
                            let wrote = storage::Host::exec_durable(
                                host,
                                "INSERT INTO t VALUES (2)".into(),
                                vec![],
                            )
                            .await?;
                            *said.lock().unwrap() = Some(wrote.map_err(|e| e.message));
                            Ok(())
                        })
                    })
                    .unwrap();
                let mut class = (*s.class).clone();
                class.pre = linker.instantiate_pre(&component).unwrap();
                class.writes = crate::apps::Writes::Batched;
                s.class = Arc::new(class);

                // The earlier event: a plain commit, not uploaded.
                s.db.as_mut()
                    .unwrap()
                    .exec("INSERT INTO t VALUES (1)", &[])
                    .unwrap();
                // The component is no actor: it has no events. Its start
                // function ran to its end all the same.
                let _ = s.ensure_ready().await;
                assert_eq!(
                    said.lock().unwrap().take(),
                    Some(Ok(1)),
                    "`exec-durable` in a start function of a batched hold"
                );
                assert!(
                    s.batched_replica().unwrap().lock().await.failed().is_none(),
                    "the hold's replication stopped"
                );
                // Both rows are in the bucket when it returned.
                assert!(!gated.segments("batched-start").await.is_empty());
            })
        })
        .await
        .unwrap();
    f.mailboxes.hibernate(&address);
}

/// An actor that a newer deploy ran on already: no code of an older one runs on its
/// database, its start functions neither. They could write with an old schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_start_function_of_an_older_deploy_runs_on_newer_data() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let f = fixture().await;
    on_gated(&f, "older", |s, _| {
        Box::pin(async move {
            let ran = Arc::new(AtomicBool::new(false));
            let seen = Arc::clone(&ran);
            starts_with(s, move |_| {
                seen.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            });
            let mut class = (*s.class).clone();
            class.seq = 3;
            s.class = Arc::new(class);
            let db = s.db.as_mut().unwrap();
            db.set_meta(super::DEPLOY_SEQ_KEY, "5").unwrap();
            let refused = s.ensure_ready().await.unwrap_err();
            assert!(!ran.load(Ordering::SeqCst), "the older code ran: {refused}");
            assert!(refused.contains("already ran deploy 5"), "{refused}");
            assert!(s.behind_deploy && s.db.is_some());
        })
    })
    .await;
}

/// A start function that deleted its actor durably, and then trapped: the bucket has the
/// empty database, so the next event must not find the old one that is still open here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trap_after_a_durable_delete_in_a_start_function_leaves_no_old_database() {
    let f = fixture().await;
    on_gated(&f, "start-deletes", |s, _| {
        Box::pin(async move {
            starts_with(s, |host| {
                Box::pin(async move {
                    // As `delete-self-durable` leaves it once the bucket has the reset.
                    let empty = host.with_db(|db| db.snapshot()).await??;
                    host.deleted = Some(Some(empty));
                    Err(wasmtime::format_err!("after the delete"))
                })
            });
            let failed = s.ensure_ready().await.unwrap_err();
            assert!(failed.contains("after the delete"), "{failed}");
            assert!(s.db.is_none(), "the next event opens what was deleted");
            assert!(s.held.is_none());
        })
    })
    .await;
}

#![allow(clippy::unwrap_used)]

use super::*;
use crate::app_usage::report;
use clap::Parser;
use serde_json::Value;

fn args(flags: &[&str]) -> report::Args {
    let parsed = crate::Cli::try_parse_from(
        ["wasmkeep", "app", "usage"]
            .into_iter()
            .chain(flags.iter().copied()),
    )
    .unwrap();
    let crate::Command::App(crate::AppCommand::Usage(a)) = parsed.command else {
        unreachable!()
    };
    a
}

fn bucket() -> Store {
    Arc::new(object_store::memory::InMemory::new())
}

fn at(time: &str) -> DateTime<Utc> {
    time.parse().unwrap()
}

fn app(id: u128, start: &str) -> App {
    App::new("acme".into(), "shop".into(), "east-1".into(), id, at(start))
}

fn totals(n: u64) -> Totals {
    std::array::from_fn(|i| (i as u64 + 1) * n)
}

#[test]
fn usage_reads_later_lines_and_versions() {
    let day = parse_day("2026-12-27").unwrap();
    let start = at("2026-12-27T01:00:00Z").timestamp();
    let record = Record {
        start,
        closed: true,
        samples: vec![start + 300, start + 600],
        totals: totals(13),
    };
    let text = record.encode();
    assert_eq!(Record::decode(text.as_bytes(), day).unwrap(), record);
    let later = text.replace(
        HEADER,
        "wasmkeep-usage 2\nextra 55\nfuture line with spaces",
    );
    assert_eq!(Record::decode(later.as_bytes(), day).unwrap(), record);
    for bad in [
        text.replace("requests 13", ""),
        format!("{text}requests 1\n"),
        text.replace("closed 1", "closed 2"),
    ] {
        assert!(Record::decode(bad.as_bytes(), day).is_err());
    }
}

#[tokio::test]
async fn kill_loses_only_unsaved_work_and_restart_does_not_double_count() {
    let store = bucket();
    let base = root("prod/x");
    let mut first = app(1, "2026-12-27T04:00:00Z");
    for n in 1..=2 {
        first.sample(
            at("2026-12-27T04:00:00Z") + chrono::Duration::minutes(5 * n),
            totals(n as u64 * 5),
            false,
        );
        first.flush(&store, &base).await.unwrap();
    }
    first.sample(at("2026-12-27T04:14:59Z"), totals(14), false);
    drop(first);
    let mut second = app(2, "2026-12-27T04:15:00Z");
    let end = at("2026-12-27T04:16:00Z");
    second.sample(end, totals(1), true);
    second.flush(&store, &base).await.unwrap();
    assert_eq!(store.list(Some(&base)).count().await, 2);
    let read = async |flags: &[&str]| {
        report::read(&args(flags), &store, "prod/x", end)
            .await
            .unwrap()
    };
    let table = read(&["--all", "--data-dir", "d"]).await;
    assert!(
        table.contains("acme/shop") && table.contains("04:10:00Z to 2026-12-27T04:15:00Z"),
        "{table}"
    );
    let json = read(&[
        "--app",
        "acme/shop",
        "--data-dir",
        "d",
        "--day",
        "2026-12-27",
        "--json",
    ])
    .await;
    let result: Value = serde_json::from_str(&json).unwrap();
    for (field, n) in FIELDS.iter().zip(totals(11)) {
        assert_eq!(result["apps"][0][field], n);
    }
    let csv = read(&["--all", "--data-dir", "d", "--month", "2026-12", "--csv"]).await;
    assert!(
        csv.contains("2026-12,acme/shop,11,22,33,44,") && csv.contains("has no end"),
        "{csv}"
    );
    assert!(
        csv.lines()
            .all(|l| l.split(',').count() == FIELDS.len() + 3)
    );
    let other = read(&[
        "--app",
        "acme/shop",
        "--data-dir",
        "d",
        "--month",
        "2027-01",
    ])
    .await;
    assert!(other.contains("No saved usage"));
}

#[tokio::test]
async fn midnight_seals_the_old_total_and_an_idle_day_writes_nothing() {
    let store = bucket();
    let base = root("");
    let mut a = app(1, "2026-12-31T23:54:01Z");
    for (time, n) in [
        ("2026-12-31T23:55:00Z", 1),
        ("2027-01-01T00:00:00Z", 3),
        ("2027-01-01T00:05:00Z", 10),
        ("2027-01-02T00:00:00Z", 10),
        ("2027-01-03T00:00:00Z", 10),
    ] {
        a.sample(at(time), totals(n), false);
        a.flush(&store, &base).await.unwrap();
    }
    assert_eq!(store.list(None).count().await, 2);
    for (day, n) in [("2026-12-31", 3), ("2027-01-01", 7)] {
        let s = report::read(
            &args(&["--day", day, "--all", "--data-dir", "d", "--json"]),
            &store,
            "",
            now(),
        )
        .await
        .unwrap();
        let result: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(result["apps"][0]["requests"], n);
        assert_eq!(result["warnings"], serde_json::json!([]));
    }
}

#[tokio::test]
async fn refused_bucket_retries_a_frozen_day_and_keeps_counting() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let denied: Store = Arc::new(
        object_store::aws::AmazonS3Builder::new()
            .with_endpoint(format!("http://{}", listener.local_addr().unwrap()))
            .with_allow_http(true)
            .with_bucket_name("test")
            .with_region("test")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .build()
            .unwrap(),
    );
    let server = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 8192];
        let n = s.read(&mut buffer).await.unwrap();
        assert!(buffer[..n].starts_with(b"PUT /test/usage/"));
        s.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    });
    let base = root("");
    let mut a = app(1, "2026-12-27T23:58:01Z");
    a.sample(at("2026-12-28T00:00:00Z"), totals(5), false);
    assert!(a.flush(&denied, &base).await.is_err());
    server.await.unwrap();
    let store = bucket();
    a.sample(at("2026-12-28T00:05:00Z"), totals(12), true);
    a.flush(&store, &base).await.unwrap();
    assert!(a.pending.is_empty());
    let text = report::read(
        &args(&["--all", "--data-dir", "d", "--json", "--month", "2026-12"]),
        &store,
        "",
        now(),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap()["apps"][0]["requests"],
        12
    );
}

#[tokio::test]
async fn local_clean_stop_writes_the_live_counters() {
    let dir = tempfile::tempdir().unwrap();
    let service = wasmkeep_server::apps::AppRef::new(bucket(), "", "test", "writer");
    let writer = Writer::start(
        vec![("test".into(), "writer".into(), "standalone".into())],
        None,
        dir.path().into(),
        None,
    );
    service.app_keys().await.unwrap();
    writer.finish().await;
    let store = local(dir.path()).unwrap();
    let text = report::read(
        &args(&["--app", "test/writer", "--data-dir", "d", "--json"]),
        &store,
        "",
        now(),
    )
    .await
    .unwrap();
    let result: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(result["apps"][0]["bucket_list"], 2, "{text}");
    assert_eq!(result["warnings"], serde_json::json!([]));
}

#[tokio::test(start_paused = true)]
async fn stop_waits_at_most_two_seconds() {
    let (stop, _rx) = oneshot::channel();
    let (_tx, done) = oneshot::channel();
    let start = tokio::time::Instant::now();
    Writer { stop, done }.finish().await;
    assert_eq!(start.elapsed(), Duration::from_secs(2));
}

#[tokio::test]
async fn retention_is_bounded_and_only_removes_our_old_keys() {
    let store = bucket();
    let day = parse_day("2026-03-31").unwrap();
    for i in 0..=DELETE_LIMIT {
        let path = Key::from(format!("p/usage/acme/shop/2025-02-27/n-{i:032x}"));
        store.put(&path, "old".into()).await.unwrap();
    }
    for k in [
        "p/usage/acme/shop/2025-02-28/n-00000000000000000000000000000001",
        "p/usage/acme/shop/2025-02-27/foreign",
        "p/apps/acme/shop/current",
        "usage/acme/shop/2025-02-27/n-00000000000000000000000000000001",
    ] {
        store.put(&Key::from(k), "keep".into()).await.unwrap();
    }
    for left in [5, 4, 4] {
        sweep(&store, "p", false, vec![], day).await.unwrap();
        assert_eq!(store.list(None).count().await, left);
    }
}

#[tokio::test]
async fn a_later_put_does_not_hide_a_gap_or_an_older_peer() {
    let store = bucket();
    let base = root("");
    for (node, minutes) in [("a", vec![5, 20]), ("b", vec![5, 10, 15, 20])] {
        let mut a = app(1, "2026-12-27T10:00:00Z");
        a.node = node.into();
        for m in minutes {
            a.sample(
                at("2026-12-27T10:00:00Z") + chrono::Duration::minutes(m),
                totals(1),
                m == 20,
            );
            a.flush(&store, &base).await.unwrap();
        }
    }
    let beat = format!(
        "wasmkeep-node 3\nlive beef\n{}\nc\nhttp://c\n0.24.0\nacme/shop\n\n\nserving\n\ntake\n",
        crate::status::now_ms()
    );
    store.put(&Key::from("nodes/c"), beat.into()).await.unwrap();
    let text = report::read(
        &args(&["--all", "--bucket", "s3://test", "--day", "2026-12-27"]),
        &store,
        "",
        at("2026-12-27T10:20:00Z"),
    )
    .await
    .unwrap();
    assert!(
        text.contains("a silent")
            && text.contains("10:05:00Z to 2026-12-27T10:20:00Z")
            && text.contains("Live node c reports 0.24.0"),
        "{text}"
    );
}

#[tokio::test]
async fn only_the_first_live_writer_sweeps_and_two_sweeps_are_safe() {
    let store = bucket();
    let key = Key::from("p/usage/acme/shop/2024-01-01/n-00000000000000000000000000000001");
    store.put(&key, "old".into()).await.unwrap();
    let day = parse_day("2026-12-27").unwrap();
    for (id, version) in [("a", "0.24.0"), ("b", "0.25.0"), ("c", "0.25.0")] {
        let body = format!(
            "wasmkeep-node 3\nlive beef\n{}\n{id}\nhttp://{id}\n{version}\nacme/shop\n\n\nserving\n\ntake\n",
            crate::status::now_ms()
        );
        store
            .put(&Key::from(format!("p/nodes/{id}")), body.into())
            .await
            .unwrap();
    }
    sweep(&store, "p", true, vec!["c".into()], day)
        .await
        .unwrap();
    assert!(store.head(&key).await.is_ok());
    let pass = || sweep(&store, "p", true, vec!["b".into()], day);
    tokio::try_join!(pass(), pass()).unwrap();
    assert!(store.head(&key).await.is_err());
}

#[test]
fn requires_one_source_one_scope_and_at_most_one_period_and_format() {
    for flags in [
        vec!["--all"],
        vec!["--data-dir", "d"],
        vec!["--all", "--app", "a/b", "--data-dir", "d"],
        vec!["--all", "--bucket", "s3://b", "--data-dir", "d"],
        vec![
            "--all",
            "--data-dir",
            "d",
            "--day",
            "2026-12-27",
            "--month",
            "2026-12",
        ],
        vec!["--all", "--data-dir", "d", "--csv", "--json"],
    ] {
        assert!(
            crate::Cli::try_parse_from(["wasmkeep", "app", "usage"].into_iter().chain(flags))
                .is_err()
        );
    }
    assert!(parse_day("2026-02-29").is_none());
    assert!(parse_day("2026-1-01").is_none());
}

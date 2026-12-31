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

fn daily(n: u64) -> Daily {
    std::array::from_fn(|i| (i as u64 + 1) * n)
}

fn totals(n: u64) -> Totals {
    daily(n).map(u128::from)
}

#[test]
fn later_versions_keep_form_one_meanings_and_zero_retired_counts_breaks_need_a_new_word() {
    let day = parse_day("2026-12-27").unwrap();
    let start = at("2026-12-27T01:00:00Z").timestamp();
    let record = Record {
        start,
        interval: INTERVAL,
        closed: true,
        samples: vec![start + 300, start + 600],
        totals: daily(13),
    };
    let text = record.encode();
    assert_eq!(Record::decode(text.as_bytes(), day).unwrap(), record);
    let later = text.replace(
        HEADER,
        "wasmkeep-usage 2\nextra 55\nfuture line with spaces",
    );
    assert_eq!(Record::decode(later.as_bytes(), day).unwrap(), record);
    let retired = later.replace("requests 13", "requests 0");
    let decoded = Record::decode(retired.as_bytes(), day).unwrap();
    assert_eq!(decoded.totals[0], 0);
    assert_eq!(decoded.totals[1..], record.totals[1..]);
    assert!(text.contains("\ninterval 300\n"));
    for bad in [
        retired.replace("requests 0\n", ""),
        later.replace("wasmkeep-usage", "other-usage"),
        text.replace(HEADER, "wasmkeep-usage 0"),
        text.replace("interval 300\n", ""),
        text.replace("interval 300", "interval 0"),
        format!("{text}interval 300\n"),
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
    for (field, n) in FIELDS.iter().zip(daily(11)) {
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
async fn a_recent_open_record_warns_only_after_two_sample_intervals() {
    let store = bucket();
    let last = at("2026-12-27T04:05:00Z");
    let mut a = app(1, "2026-12-27T04:00:00Z");
    a.sample(last, totals(7), false);
    a.flush(&store, &root("")).await.unwrap();
    for (seconds, warn) in [(0, false), (360, false), (600, false), (601, true)] {
        let text = report::read(
            &args(&["--all", "--data-dir", "d", "--json"]),
            &store,
            "",
            last + chrono::Duration::seconds(seconds),
        )
        .await
        .unwrap();
        let result: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(result["apps"][0]["requests"], 7);
        assert_eq!(
            !result["warnings"].as_array().unwrap().is_empty(),
            warn,
            "{text}"
        );
    }
}

#[tokio::test]
async fn a_past_period_still_warns_about_a_recent_unfinished_record() {
    let store = bucket();
    let mut a = app(1, "2026-12-27T23:50:00Z");
    a.sample(at("2026-12-27T23:55:00Z"), totals(7), false);
    a.flush(&store, &root("")).await.unwrap();
    let text = report::read(
        &args(&["--all", "--data-dir", "d", "--day", "2026-12-27"]),
        &store,
        "",
        at("2026-12-28T00:01:00Z"),
    )
    .await
    .unwrap();
    assert!(text.contains("has no end"), "{text}");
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
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut left = vec![(dir.path().join("usage"), 0o700)];
        let mut files = 0;
        while let Some((path, rights)) = left.pop() {
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, rights, "{}", path.display());
            if path.is_file() {
                files += 1;
                continue;
            }
            for entry in std::fs::read_dir(path).unwrap() {
                let path = entry.unwrap().path();
                let rights = if path.is_dir() { 0o700 } else { 0o600 };
                left.push((path, rights));
            }
        }
        assert_eq!(files, 1);
    }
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
async fn a_full_batch_resumes_next_turn_and_only_removes_our_old_keys() {
    let store = bucket();
    let day = at("2026-03-31T12:00:00Z");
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
    let mut collector = Collector::default();
    for (minute, left) in [(0, 5), (5, 4)] {
        collector
            .turn(
                &store,
                "p",
                false,
                &[],
                day + chrono::Duration::minutes(minute),
            )
            .await;
        while !collector.pass.as_ref().unwrap().is_finished() {
            tokio::task::yield_now().await;
        }
        assert_eq!(store.list(None).count().await, left);
    }
    collector
        .turn(&store, "p", false, &[], day + chrono::Duration::minutes(10))
        .await;
    assert!(collector.pass.is_none());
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
    let day = now();
    sweep(&store, "p", true, vec!["b".into()], day)
        .await
        .unwrap();
    assert!(store.head(&key).await.is_ok());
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

#[tokio::test]
async fn legacy_names_round_trip_and_only_canonical_keys_are_collected() {
    let store = bucket();
    let base = root("p#1");
    let end = at("2026-12-27T01:00:00Z");
    let mut a = app(1, "2026-12-27T00:00:00Z");
    a.tenant = "-AC_ME#".into();
    a.app = "Shop_%23,West".into();
    a.sample(end, totals(7), true);
    a.flush(&store, &base).await.unwrap();
    let key = store.list(None).try_next().await.unwrap().unwrap().location;
    assert!(key.as_ref().contains("/-AC_ME%23/Shop_%2523,West/"));
    for scope in [&["--all"][..], &["--app", "-AC_ME#/Shop_%23,West"]] {
        let flags = [scope, &["--data-dir", "d", "--json"]].concat();
        let text = report::read(&args(&flags), &store, "p#1", end)
            .await
            .unwrap();
        let json: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(json["apps"][0]["app"], "-AC_ME#/Shop_%23,West");
        assert_eq!(json["apps"][0]["requests"], 7);
        assert_eq!(json["warnings"], serde_json::json!([]));
    }
    let csv = report::read(
        &args(&["--all", "--data-dir", "d", "--csv"]),
        &store,
        "p#1",
        end,
    )
    .await
    .unwrap();
    assert!(csv.contains(",\"-AC_ME#/Shop_%23,West\",7,"));
    for other in ["%41", "%2F", "%FF"] {
        let alias = Key::parse(key.as_ref().replace("-AC_ME", other)).unwrap();
        store.put(&alias, "foreign".into()).await.unwrap();
    }
    sweep(&store, "p#1", false, vec![], at("2028-02-01T00:00:00Z"))
        .await
        .unwrap();
    assert!(store.head(&key).await.is_err());
    assert_eq!(store.list(None).count().await, 3);
}

#[tokio::test]
async fn bad_objects_are_named_and_not_counted_in_every_format() {
    let store = bucket();
    let mut a = app(1, "2026-12-27T00:00:00Z");
    let end = at("2026-12-27T01:00:00Z");
    a.sample(end, totals(7), true);
    a.flush(&store, &root("")).await.unwrap();
    let bad = "usage/acme/shop/2026-12-27/b-00000000000000000000000000000001";
    let large = bad.replace("/b-", "/c-");
    store.put(&Key::from(bad), "invalid".into()).await.unwrap();
    store
        .put(&Key::from(large.as_str()), vec![0; (4 << 20) + 1].into())
        .await
        .unwrap();
    for format in [None, Some("--json"), Some("--csv")] {
        let mut flags = vec!["--all", "--data-dir", "d"];
        flags.extend(format);
        let text = report::read(&args(&flags), &store, "", end).await.unwrap();
        assert!(text.contains(bad) && text.contains(&large) && text.contains("acme/shop"));
        assert_eq!(text.matches("not counted").count(), 2);
        if format == Some("--json") {
            let json: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(json["apps"][0]["requests"], 7);
            assert_eq!(json["warnings"].as_array().unwrap().len(), 2);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn sixteen_reads_at_a_time_keep_warnings_in_key_order() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let store: Store = Arc::new(ThrottledStore::new(
        bucket(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(1),
            ..Default::default()
        },
    ));
    // 272 reads need 17 rounds at 16 per round, 16 at 17, and 19 at 15.
    for i in (0..272).rev() {
        let key = Key::from(format!("usage/acme/shop/2026-12-27/n-{i:032x}"));
        store.put(&key, "bad".into()).await.unwrap();
    }
    let start = tokio::time::Instant::now();
    let text = report::read(
        &args(&["--all", "--data-dir", "d"]),
        &store,
        "",
        at("2026-12-27T12:00:00Z"),
    )
    .await
    .unwrap();
    assert!((Duration::from_secs(17)..Duration::from_secs(18)).contains(&start.elapsed()));
    let mut rest = text.as_str();
    for i in 0..272 {
        rest = rest.split_once(&format!("n-{i:032x}")).unwrap().1;
    }
}

#[tokio::test]
async fn silence_must_exceed_twice_the_larger_interval_at_either_end() {
    let start = at("2026-12-27T00:00:00Z");
    for (left, right, gap, warn) in [
        (300, 450, 900, false),
        (450, 300, 901, true),
        (60, 90, 181, true),
    ] {
        let store = bucket();
        for (node, offset, interval) in [("a", 0, left), ("b", 60, 60), ("a", gap, right)] {
            let time = start.timestamp() + offset;
            let record = Record {
                start: time,
                interval,
                closed: true,
                samples: vec![time],
                totals: daily(1),
            };
            let body = record.encode();
            let key = Key::from(format!("usage/acme/shop/2026-12-27/{node}-{time:032x}"));
            store.put(&key, body.into()).await.unwrap();
        }
        let text = report::read(&args(&["--all", "--data-dir", "d"]), &store, "", start)
            .await
            .unwrap();
        assert_eq!(text.contains("a silent"), warn, "{text}");
    }
}

#[tokio::test]
async fn a_clock_fourteen_months_ahead_cannot_collect_history() {
    let store = bucket();
    let key = Key::from(format!(
        "usage/acme/shop/{}/b-{:032x}",
        now().date_naive(),
        1
    ));
    store.put(&key, "keep".into()).await.unwrap();
    let fast = now() + Months::new(14);
    for written in [now(), fast] {
        let body = format!(
            "wasmkeep-node 3\nlive beef\n{}\nb\nhttp://b\n0.25.0\nacme/shop\n\n\nserving\n\ntake\n",
            written.timestamp_millis()
        );
        store.put(&Key::from("nodes/b"), body.into()).await.unwrap();
        sweep(&store, "", true, vec!["b".into()], fast)
            .await
            .unwrap();
        assert!(store.head(&key).await.is_ok());
    }
}

fn timed_writer(store: Store, token: u128) -> (Writer, impl Future<Output = ()>) {
    let (stop, stopped) = oneshot::channel();
    let (finished, done) = oneshot::channel();
    let a = app(token, "2026-12-27T00:04:59Z");
    let start = tokio::time::Instant::now();
    let epoch = at("2026-12-27T00:04:59Z");
    let clock = move || epoch + chrono::Duration::from_std(start.elapsed()).unwrap();
    let worker = work(
        vec![a],
        Some((store, String::new())),
        PathBuf::new(),
        stopped,
        finished,
        clock,
    );
    (Writer { stop, done }, worker)
}

async fn saved(store: &Store) -> Record {
    let key = store.list(None).try_next().await.unwrap().unwrap().location;
    let body = crate::status::metadata(store, &key).await.unwrap();
    Record::decode(&body, parse_day("2026-12-27").unwrap()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn sample_on_the_boundary_delay_only_the_put_and_skip_the_delay_on_stop() {
    let store = bucket();
    let service = wasmkeep_server::apps::AppRef::new(bucket(), "", "acme", "shop");
    service.app_keys().await.unwrap();
    let before = usage_snapshot("acme", "shop");
    let (writer, worker) = timed_writer(store.clone(), 60_000);
    tokio::join!(worker, async {
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(store.list(None).count().await, 0);
        service.app_keys().await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let first = saved(&store).await;
        assert_eq!(first.samples, [at("2026-12-27T00:05:00Z").timestamp()]);
        assert_eq!(first.totals.map(u128::from), before);

        // The second sample has been taken but its offset has not passed.
        tokio::time::sleep(Duration::from_secs(245)).await;
        service.app_keys().await.unwrap();
        let stop = tokio::time::Instant::now();
        writer.finish().await;
        assert!(stop.elapsed() < Duration::from_secs(1));
        let last = saved(&store).await;
        assert!(last.closed);
        assert_eq!(last.totals.map(u128::from), usage_snapshot("acme", "shop"));
        assert_ne!(last.totals, first.totals);
        assert_eq!(last.samples.len(), 2);
        assert_eq!(last.samples[0], first.samples[0]);
    });
}

#[tokio::test(start_paused = true)]
async fn stop_during_a_slow_put_loses_at_most_the_last_sample() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let store: Store = Arc::new(ThrottledStore::new(
        bucket(),
        ThrottleConfig {
            wait_put_per_call: Duration::from_secs(10),
            ..Default::default()
        },
    ));
    let service = wasmkeep_server::apps::AppRef::new(bucket(), "", "acme", "shop");
    service.app_keys().await.unwrap();
    let (writer, worker) = timed_writer(store.clone(), 1_000);
    tokio::join!(worker, async {
        tokio::time::sleep(Duration::from_secs(20)).await;
        let first = saved(&store).await;
        assert_eq!(first.totals.map(u128::from), usage_snapshot("acme", "shop"));
        service.app_keys().await.unwrap();
        // The next PUT runs from second 302 to 312.
        tokio::time::sleep(Duration::from_secs(285)).await;
        let stop = tokio::time::Instant::now();
        writer.finish().await;
        assert_eq!(stop.elapsed(), Duration::from_secs(2));
        assert_eq!(saved(&store).await, first);
        assert_ne!(first.totals.map(u128::from), usage_snapshot("acme", "shop"));
    });
}

#[tokio::test]
async fn monthly_usage_exceeds_u64_without_changing_day_records() {
    let store = bucket();
    let end = at("2026-12-27T05:00:00Z");
    for id in 0..2 {
        let mut a = app(id, "2026-12-27T04:00:00Z");
        let mut counts = Totals::default();
        counts[4] = u128::from(u64::MAX);
        a.sample(end, counts, true);
        a.flush(&store, &root("")).await.unwrap();
    }
    for (format, expected) in [
        ("--json", "\"resident_ns\":36893488147419103230"),
        ("--csv", ",36893488147419103230,"),
        ("", "10248191.1521"),
    ] {
        let mut flags = vec!["--all", "--data-dir", "d", "--month", "2026-12"];
        if !format.is_empty() {
            flags.push(format);
        }
        let text = report::read(&args(&flags), &store, "", end).await.unwrap();
        assert!(text.contains(expected), "{text}");
    }
}

#[test]
fn midnight_subtracts_wide_counters_before_narrowing_the_day() {
    let mut a = app(1, "2026-12-27T23:55:00Z");
    let mut counts = Totals::default();
    counts[4] = u128::from(u64::MAX);
    a.sample(at("2026-12-28T00:00:00Z"), counts, false);
    counts[4] += 123;
    a.sample(at("2026-12-29T00:00:00Z"), counts, false);
    assert_eq!(a.pending[1].1.totals[4], 123);
    assert!(a.pending[1].1.encode().contains("\nresident_ns 123\n"));
    counts[4] += u128::from(u64::MAX) + 1;
    a.sample(at("2026-12-30T00:00:00Z"), counts, false);
    assert_eq!(a.pending.len(), 2);
    counts[4] += 456;
    a.sample(at("2026-12-30T00:05:00Z"), counts, false);
    assert_eq!(a.current.totals[4], 456);
}

//! Run one local pair through the same supervisor as the two-app tests.
use super::*;
use object_store::ObjectStoreExt as _;
use tokio::time::{Instant, sleep_until};
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};

const SORT: &str = "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM c WHERE n<220000)
    SELECT sum(n) FROM (SELECT n FROM c ORDER BY (n*7919)%220000)";
const WIDE: &str = "WITH RECURSIVE c(n,b) AS (SELECT 1, zeroblob(16000000)
    UNION ALL SELECT n+1, zeroblob(16000000) FROM c WHERE n<30)
    SELECT sum(length(b)) FROM (SELECT b || x'' AS b FROM c ORDER BY n DESC)";
const QUOTA: &str = "err:SqlErrorKind::QuotaExceeded";
const SMALL: &str = "/actor/t/book/durable";
const RATE: u32 = 80;

async fn sql(addr: SocketAddr, i: usize, statement: &str) -> Result<String, String> {
    let req = format!(
        "POST /actor/t/s{i}/sql HTTP/1.1\r\nHost: sort.test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{statement}",
        statement.len()
    );
    let r = try_exchange(addr, &req).await?;
    if r.status != 200 {
        return Err(format!("{} {}", r.status, r.body));
    }
    Ok(r.body.trim().to_owned())
}

async fn lease(store: &Arc<dyn ObjectStore>, node: &str) -> NodeLeaseObject {
    let key = object_store::path::Path::from(format!("nodes/{node}"));
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    NodeLeaseObject::decode(&body).unwrap()
}

// Read the dates on the actual leases. A delayed sampler can overstate a gap.
async fn delay(store: Arc<dyn ObjectStore>, until: Instant) -> u64 {
    let mut last = [0; 2];
    let mut worst = 0;
    let mut beats = [0; 2];
    while Instant::now() < until {
        for (i, node) in ["sort", "book"].into_iter().enumerate() {
            let now = lease(&store, node).await.written_at_ms;
            if last[i] != 0 && now > last[i] {
                worst = worst.max(now - last[i]);
                beats[i] += 1;
            }
            last[i] = now;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(beats.into_iter().all(|n| n > 0), "lease stalled");
    worst.saturating_sub(100)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local SQL workload, see bench/sql-pair"]
async fn paired_sql_workload() {
    assert!(over_tls());
    let mode = std::env::var("WK_PAIR").unwrap();
    let seconds: u32 = std::env::var("WK_PAIR_SECONDS")
        .unwrap_or_else(|_| "5".into())
        .parse()
        .unwrap();
    assert!((1..=60).contains(&seconds));
    let (workers, budget, slots, wide) = match mode.as_str() {
        "solo" => (0, false, false, false),
        "solo_capped" => (0, true, true, false),
        "one" => (1, false, false, false),
        "default" => (8, false, false, false),
        "slots" => (8, false, true, false),
        "budget" => (8, true, false, false),
        "both" => (8, true, true, false),
        "wide" => (1, false, false, true),
        _ => panic!("unknown mode"),
    };
    let mut limits = wasmkeep_server::AppLimits::default();
    if budget {
        limits.sql_cpu = Some(Duration::from_millis(40));
    }
    if slots {
        limits.set_max_sql_in_flight(2).unwrap();
    }
    let mut sort = def("sort", "a", "shop", &["sort.test"]);
    sort.sql_guest = true;
    sort.limits = Some(limits);
    let mut book = def("book", "b", "shop", &["book.test"]);
    book.sql_guest = true;
    if mode == "solo_capped" {
        book.limits = sort.limits.take();
    }
    if wide {
        sort.small_heap = true;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let p = process(&store, dir.path(), &[sort, book.clone()]).await;
    let addr = p.public;
    let warm = to(addr, "book.test", "GET", SMALL, "").await;
    assert_eq!((warm.status, warm.body.trim()), (200, "0"));
    for i in 0..workers {
        assert_eq!(sql(addr, i, "SELECT 1").await.unwrap(), "ok:1");
    }
    let sql_ns = || wasmkeep_server::metrics::usage_snapshot("a", "shop")[3];
    let before = sql_ns();
    let start = Instant::now() + Duration::from_millis(100);
    let until = start + Duration::from_secs(seconds.into());
    let lag = tokio::spawn(delay(Arc::clone(&store), until));
    let mut busy = tokio::task::JoinSet::new();
    for i in 0..workers {
        busy.spawn(async move {
            let (mut done, mut refused, mut errors) = (0, 0, 0);
            while Instant::now() < until {
                match sql(addr, i, if wide { WIDE } else { SORT })
                    .await
                    .as_deref()
                {
                    Ok("ok:1") => done += 1,
                    Ok(QUOTA) => refused += 1,
                    _ => errors += 1,
                }
            }
            (done, refused, errors)
        });
    }

    // Schedule independently of completions. Count lateness from the due time.
    let mut small = tokio::task::JoinSet::new();
    for i in 0..RATE * seconds {
        let due = start + Duration::from_secs(1) * i / RATE;
        sleep_until(due).await;
        small.spawn(async move {
            let write = i % 4 == 0;
            let (path, body) = if write {
                (SMALL, "")
            } else {
                ("/actor/t/book/sql", "SELECT 1")
            };
            let req = format!("POST {path} HTTP/1.1\r\nHost: book.test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            let reply = try_exchange(addr, &req).await;
            (due.elapsed().as_micros(), write, reply)
        });
    }
    let mut times = Vec::new();
    let mut ack = Vec::new();
    let mut errors = 0;
    let mut quotas = 0;
    while let Some(r) = small.join_next().await {
        let (us, write, reply) = r.unwrap();
        times.push(us);
        if let Ok(r) = reply {
            let body = r.body.trim();
            if r.status == 200 {
                if !write && body == "ok:1" {
                    continue;
                }
                if write && let Ok(n) = body.parse::<usize>() {
                    ack.push(n);
                    continue;
                }
            }
            quotas += usize::from(body.contains("QuotaExceeded"));
        }
        errors += 1;
    }
    let (mut done, mut refused, mut failed) = (0, 0, 0);
    while let Some(r) = busy.join_next().await {
        let (d, r, e) = r.unwrap();
        done += d;
        refused += r;
        failed += e;
    }
    let delay = lag.await.unwrap();
    let cpu_ms = (sql_ns() - before) / 1_000_000;
    if workers > 0 {
        assert_eq!(sql(addr, 0, "SELECT 1").await.unwrap(), "ok:1");
    }
    // Rebuild B from its bucket in an empty directory.
    drop(p);
    eventually("book released", async || {
        lease(&store, "book").await.state == NodeState::Released
    })
    .await;
    let fresh = tempfile::tempdir().unwrap();
    let p = process(&store, fresh.path(), &[book]).await;
    let recovered = to(p.public, "book.test", "GET", SMALL, "").await;
    assert_eq!(recovered.status, 200);
    let count: usize = recovered.body.trim().parse().unwrap();
    ack.sort_unstable();
    let lost = ack.iter().filter(|n| **n > count).count();
    times.sort_unstable();
    let percentile = |p: usize| times[(p * times.len()).div_ceil(100) - 1];
    println!(
        "PAIR {mode},{workers},{done},{refused},{failed},{cpu_ms},{},{},{},{},{count},{lost},{errors},{quotas},{delay}",
        times.len(),
        percentile(50),
        percentile(99),
        ack.len()
    );
    assert_eq!((failed, errors, lost), (0, 0, 0));
    assert_eq!(ack, (1..=count).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_queue_and_event_budget_are_local_to_one_tenant() {
    use wasmkeep_storage::faults::{held, hold_next, release};
    if !over_tls() {
        return;
    }
    let mut a = def("sort", "a", "shop", &["sort.test"]);
    let mut b = def("book", "b", "shop", &["book.test"]);
    a.sql_guest = true;
    b.sql_guest = true;
    let mut limits = wasmkeep_server::AppLimits::default();
    limits.sql_cpu = Some(Duration::from_millis(10));
    limits.set_max_sql_in_flight(1).unwrap();
    a.limits = Some(limits);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let p = process(&store, dir.path(), &[a, b]).await;
    let addr = p.public;
    let a = p.service("sort").unwrap();
    let page = || wasmkeep_server::metrics::render_for(a.gauges(), a.metrics_identity());
    let sql = |host, name, body: &'static str| {
        let req = format!(
            "POST /actor/t/{name}/sql HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        async move { exchange(addr, &req).await.body.trim().to_owned() }
    };
    let long = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<400000) SELECT sum(x) FROM c";
    assert_eq!(
        sql("sort.test", "x", long).await,
        "err:SqlErrorKind::QuotaExceeded"
    );
    assert_eq!(sql("sort.test", "y", "SELECT 1").await, "ok:1");
    hold_next("statement");
    let one = tokio::spawn(sql("sort.test", "x", "SELECT 1"));
    eventually("first worker held", async || held("statement")).await;
    let two = tokio::spawn(sql("sort.test", "y", "SELECT 1"));
    eventually("second worker queued", async || {
        page().contains("wasmkeep_app_sql_waits_total{tenant=\"a\",app=\"shop\"} 1\n")
    })
    .await;
    assert!(page().contains("wasmkeep_app_sql_slots_in_use{tenant=\"a\",app=\"shop\"} 1\n"));
    let sibling = sql("book.test", "x", long).await;
    release("statement");
    assert_eq!(sibling, "ok:1");
    assert_eq!(one.await.unwrap(), "ok:1");
    assert_eq!(two.await.unwrap(), "ok:1");
    assert!(page().contains("wasmkeep_app_sql_slots_in_use{tenant=\"a\",app=\"shop\"} 0\n"));
}

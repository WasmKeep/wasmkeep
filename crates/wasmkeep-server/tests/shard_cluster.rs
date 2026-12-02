//! ADR 0049: a split on three nodes sharing a bucket, its source's node
//! killed (no release) inside the change; another node takes the actors over
//! from the bucket and the change resumes from the source's recorded step.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use object_store::{ObjectStore, memory::InMemory};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, App, ClusterConfig, LeaseConfig};
#[path = "support/guests.rs"]
mod guests;

struct Node {
    addr: SocketAddr,
    service: ActorService,
    kill: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _data: tempfile::TempDir,
}
impl Node {
    fn kill(&mut self) {
        let _ = self.kill.take().unwrap().send(());
        self.thread.take().unwrap().join().unwrap();
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        if self.kill.is_some() {
            self.kill();
        }
    }
}
async fn node(id: &'static str, store: Arc<dyn ObjectStore>, wasm: Vec<u8>) -> Node {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().to_owned();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (kill, killed) = tokio::sync::oneshot::channel();
    let thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let runtime = Runtime::new(&RuntimeConfig {
                max_instances: 32,
                ..RuntimeConfig::default()
            })
            .unwrap();
            let component = guests::compile(&runtime, &wasm);
            let mut config = ActorConfig::new(path);
            for class in ["kv", "directory"] {
                config.access.set(class, wasmkeep_server::Access::Internal);
            }
            let mut cluster = ClusterConfig::new(id, format!("http://{addr}"), store);
            cluster.lease = LeaseConfig::new(2000, 400, 200, 100).unwrap();
            cluster.heartbeat = Duration::from_millis(200);
            cluster.alarm_sweep = Duration::from_millis(200);
            cluster.failover_wait = Some(Duration::ZERO);
            cluster.placement = false;
            config.cluster = Some(cluster);
            let service = ActorService::new(
                runtime,
                config,
                ["kv", "directory", "driver"]
                    .into_iter()
                    .map(|c| (c.into(), component.clone(), wasm.clone()))
                    .collect(),
            )
            .unwrap();
            service.node_id_checked().await.unwrap();
            tokio::spawn(wasmkeep_server::serve(
                listener,
                App {
                    front: None,
                    actors: Some(service.clone()),
                },
                std::future::pending(),
            ));
            started.send((addr, service)).ok().unwrap();
            let _ = killed.await;
        });
        // No drain and no lease release: as on process death.
        rt.shutdown_timeout(Duration::from_secs(2));
    });
    let (addr, service) = ready.await.unwrap();
    Node {
        addr,
        service,
        kill: Some(kill),
        thread: Some(thread),
        _data: data,
    }
}
async fn command(addr: SocketAddr, cmd: &str) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!(
                "GET /actor/driver/main/test/{cmd} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).await.unwrap();
        let (h, b) = raw.split_once("\r\n\r\n").unwrap();
        let mut body = b.to_owned();
        if h.to_ascii_lowercase()
            .contains("transfer-encoding: chunked")
        {
            let (mut rest, mut out) = (b, String::new());
            while let Some((n, tail)) = rest.split_once("\r\n") {
                let n = usize::from_str_radix(n, 16).unwrap();
                if n == 0 {
                    break;
                }
                out.push_str(&tail[..n]);
                rest = &tail[n + 2..];
            }
            body = out;
        }
        (h.split_whitespace().nth(1).unwrap().parse().unwrap(), body)
    })
    .await
    .expect("the command timed out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_resumes_on_another_node_after_its_node_dies() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut a = node("a", store.clone(), guest.clone()).await;
    let b = node("b", store.clone(), guest.clone()).await;
    let c = node("c", store.clone(), guest.clone()).await;
    let (status, body) = command(a.addr, "start-split").await;
    assert_eq!((status, body.as_str()), (200, "ok"));
    // The driver, the keeper, the directory and both shards woke on a.
    assert!(a.service.resident() >= 5, "{} on a", a.service.resident());
    assert_eq!((b.service.resident(), c.service.resident()), (0, 0));
    a.kill();
    // Node b takes the actors over once a's leases run out; until then the
    // command fails and is sent again.
    let mut last = (0, String::new());
    for _ in 0..30 {
        last = command(b.addr, "await-split").await;
        if last == (200, "ok".into()) {
            // The change ended on b, from what a left in the bucket.
            assert!(b.service.resident() >= 5, "{} on b", b.service.resident());
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the split did not resume: {last:?}");
}

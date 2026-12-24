//! ADR 0058, section 3, on real nodes: a member of a sharded map that was put
//! back finds that out in its first event, whatever that event is.
use super::restore::{
    actor_restore_outcome, actor_restore_stage_at, actor_restore_stage_of, actor_restore_submit_of,
};
use super::shard_target::{ShardNode, get, http, operator, shard_node_held};
use super::*;
use object_store::ObjectStoreExt as _;

const KEYS: u32 = 24;
const HALF: u64 = 1 << 63;

type Stage = (Vec<u8>, wasmkeep_cluster::actor_restore::Request);

struct Map {
    node: ShardNode,
    store: Arc<dyn ObjectStore>,
    client: reqwest::Client,
    restores: std::cell::Cell<u64>,
}
impl Map {
    /// A map of one shard with rows; then every member as it is now; then a
    /// split that ends.
    async fn split_since() -> (Self, Vec<(&'static str, Stage)>) {
        let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(35))
            .build()
            .unwrap();
        let node = shard_node_held("a", store.clone(), guest, None).await;
        let map = Self {
            node,
            store,
            client,
            restores: std::cell::Cell::new(0),
        };
        assert_eq!(map.operator("/admin/setup").await.0, 200);
        for i in 0..KEYS {
            let put = reqwest::Method::PUT;
            let path = format!("/kv/r{i}");
            let addr = map.node.addr;
            let r = http(&map.client, addr, "app/writer", put, &path, "v").await;
            assert_eq!(r.0, 200, "{r:?}");
        }
        let mut before = Vec::new();
        for (class, name) in [
            ("kv", "users.0"),
            ("kv", "users"),
            ("directory", "shard:users"),
        ] {
            before.push((name, actor_restore_stage_of(&map.store, class, name).await));
        }
        let split = format!("/admin/split?lo=0&at={HALF}");
        assert_eq!(map.operator(&split).await.0, 200);
        eventually("the split ended", async || {
            map.operator("/admin/check?highest=1")
                .await
                .1
                .contains("clean")
                && !map
                    .has("users.0", "SELECT 1 FROM wasmkeep_shard_change")
                    .await
        })
        .await;
        (map, before)
    }
    async fn operator(&self, call: &str) -> (u16, String) {
        operator(&self.client, self.node.addr, call).await
    }
    /// Puts a member back, and says when it is done: it then waits a second.
    async fn put_back(&self, name: &str, stage: &Stage) {
        self.restores.set(self.restores.get() + 1);
        let id = format!("{:016x}", self.restores.get());
        let key = actor_restore_submit_of(&self.store, "kv", name, &id, stage).await;
        actor_restore_outcome(&self.store, &key, "done").await;
    }
    /// The first answer to `op` of a member that is not `503`: the call is sent
    /// all through its wait, so that it is among the first events after it.
    async fn first(&self, name: &str, method: &str, op: &str) -> (u16, Vec<u8>) {
        let path = format!("/test/to/{name}/{method}/{op}");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let r = get(&self.client, self.node.addr, "driver/asks", &path).await;
            if r.0 == 200 {
                let (status, hex) = r.1.trim_end().split_once(' ').unwrap_or((r.1.trim(), ""));
                if status != "503" {
                    let byte = |i: usize| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap();
                    return (
                        status.parse().unwrap(),
                        (0..hex.len() / 2).map(byte).collect(),
                    );
                }
            }
            assert!(tokio::time::Instant::now() < deadline, "{path}: {r:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    /// Whether the member's database in the bucket has a row for `sql`.
    async fn has(&self, name: &str, sql: &str) -> bool {
        let head = wasmkeep_server::history::Point::Head;
        let (.., mut db) = actor_restore_stage_at(&self.store, "kv", name, head).await;
        db.query(sql, &[]).is_ok_and(|r| !r.values.is_empty())
    }
}
/// The keys of the range that the split gave away, as the calls name them.
fn given_away() -> Vec<String> {
    (0..KEYS)
        .map(|i| format!("r{i}"))
        .filter(|k| wasmkeep_sdk_point(k.as_bytes()) >= HALF)
        .collect()
}
/// `wasmkeep_sdk::directory::point`: which half of the space a key is in.
fn wasmkeep_sdk_point(key: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in key {
        h = (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

/// A shard put back to before the split that gave half of it away, whose first
/// event is a key's request, a listing, a question of an operator, a call of
/// another shard, or nothing but its own alarm: it never answers for a row of
/// that half.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_shard_answers_nothing_of_what_it_gave_away_in_its_first_event() {
    let (map, before) = Map::split_since().await;
    let keys = given_away();
    assert!(keys.len() > 4, "{keys:?}");
    let hex = |k: &str| k.bytes().map(|b| format!("{b:02x}")).collect::<String>();
    let one = format!("kv/k/{}", hex(&keys[0]));
    let aside = format!(
        "SELECT 1 FROM wasmkeep_shard_ranges WHERE state = 'aside' AND hex(lo) = '{HALF:016X}'"
    );
    for (method, op) in [
        ("GET", one.as_str()),
        ("GET", "kv/list?limit=1000"),
        ("POST", "status"),
        ("POST", "inspect"),
        ("POST", "progress"),
        ("", "its own alarm"),
    ] {
        // Its own alarm would run first: then it does nothing.
        let silent = super::incarnations::edited("kv/users.0", &before[0].1, |db| {
            let sql = "CREATE TABLE test_no_alarm (id INTEGER)";
            db.exec(sql, &[]).unwrap();
        });
        let by_alarm = method.is_empty();
        let stage = if by_alarm { &before[0].1 } else { &silent };
        map.put_back("users.0", stage).await;
        assert!(!map.has("users.0", &aside).await, "{op}: too early");
        if !by_alarm {
            let (status, body) = map.first("users.0", method, op).await;
            match op {
                "status" | "inspect" => assert_eq!(status, 200, "{op}"),
                // Nothing in the body: not a question that it can answer.
                "progress" => assert!(status >= 400, "{op}: {status}"),
                op if op.starts_with("kv/list") => {
                    assert_eq!(status, 200, "{op}");
                    for k in &keys {
                        let framed: Vec<u8> = (k.len() as u32)
                            .to_be_bytes()
                            .into_iter()
                            .chain(k.bytes())
                            .collect();
                        let shown = body.windows(framed.len()).any(|w| w == framed);
                        assert!(!shown, "{k} is listed");
                    }
                }
                _ => assert_ne!(status, 200, "{op}: {body:?}"),
            }
            let (status, _) = map.first("users.0", "GET", &one).await;
            assert_ne!(status, 200, "after {op}");
        }
        eventually("its half is aside", async || {
            map.has("users.0", &aside).await
        })
        .await;
    }
    let check = map.operator("/admin/check?highest=1").await;
    assert_eq!(check.0, 200, "{check:?}");
}

/// The keeper put back, whose first event is its own alarm, `setup` again, a
/// question of an operator, or a split asked for: it knows that it was, is not
/// confirmed, and lets no change begin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_keeper_is_not_confirmed_whatever_its_first_event_is() {
    let (map, before) = Map::split_since().await;
    let doubted = |n: u64| {
        format!("SELECT 1 FROM wasmkeep_shard_life WHERE confirmed = 0 AND own LIKE '%.{n}'")
    };
    let split = format!("/admin/split?lo=0&at={}", HALF / 2);
    for (n, first) in ["", "/admin/setup", "/admin/check?highest=1", &split]
        .into_iter()
        .enumerate()
    {
        let sure = doubted(n as u64 + 1);
        map.put_back("users", &before[1].1).await;
        if !first.is_empty() {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while tokio::time::Instant::now() < deadline {
                let r = map.operator(first).await;
                let begun = first == split && r.0 == 200;
                assert!(!begun, "{first}: {r:?}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        eventually("it knows", async || map.has("users", &sure).await).await;
        let check = map.operator("/admin/check?highest=1").await;
        assert!(check.1.contains("unconfirmed"), "{first}: {check:?}");
        let grants = "SELECT 1 FROM wasmkeep_shard_grants WHERE state = 'granted'";
        assert!(!map.has("users", grants).await, "{first}: a change began");
    }
}

/// A restore of a shard waits, asked for under a hold, and a repair moves a range to
/// that shard meanwhile, under the same hold and the same deploy. The range is on no
/// other shard then: the restore is refused, and its rows stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_that_a_repair_overtook_is_refused() {
    let (mut map, before) = Map::split_since().await;
    let quiet = actor_restore_stage_of(&map.store, "kv", "users.0").await;
    let keys = given_away();
    for key in &keys {
        let (put, path) = (reqwest::Method::PUT, format!("/kv/{key}"));
        let r = http(&map.client, map.node.addr, "app/writer", put, &path, "new").await;
        assert_eq!(r.0, 200, "{r:?}");
    }
    let current = object_store::path::Path::from("apps/default/default/current");
    map.store.put(&current, "v1 4 3\n".into()).await.unwrap();
    // The same map, held.
    map.node.kill();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    map.node = shard_node_held("b", map.store.clone(), guest, Some("users")).await;
    let id = "00000000000000d1";
    let key = actor_restore_submit_of(&map.store, "directory", "shard:users", id, &before[2].1);
    actor_restore_outcome(&map.store, &key.await, "done").await;
    // What the command would file now; no node is told of it yet.
    let mut waits = quiet;
    let head = wasmkeep_server::history::Point::Head;
    let (.., mut now) = actor_restore_stage_at(&map.store, "kv", "users.0", head).await;
    waits.1.hold = Some(wasmkeep_cluster::actor_restore::Hold {
        seq: 4,
        part: Some(wasmkeep_server::map_state::of(&mut now).unwrap()),
    });

    let new = "SELECT 1 FROM wasmkeep_shard_kv WHERE value = CAST('new' AS BLOB)";
    let last = std::cell::RefCell::new(String::new());
    let moved = within_a_minute(async || {
        let r = get(
            &map.client,
            map.node.addr,
            "driver/moves",
            "/test/move-back",
        )
        .await;
        *last.borrow_mut() = format!("{r:?}");
        map.has("users.0", new).await && !map.has("users.1", new).await
    });
    assert!(moved.await, "{}", last.borrow());
    let key = actor_restore_submit_of(&map.store, "kv", "users.0", "00000000000000d2", &waits);
    let key = key.await;
    let ended = async |how: &str| {
        let outcome = object_store::path::Path::from(format!("{key}.{how}"));
        map.store.head(&outcome).await.is_ok()
    };
    assert!(within_a_minute(async || ended("done").await || ended("refused").await).await);
    let left = map.has("users.0", new).await;
    assert!(
        left,
        "carried out: the only copy of acknowledged rows is gone"
    );
    let why = actor_restore_outcome(&map.store, &key, "refused").await;
    assert!(why.contains("repair"), "{why}");
}
/// Two restores of one shard wait, both asked for as it was: the one that is carried
/// out makes it another, though it has the same counters again, and the second is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_restores_of_a_held_shard_one_is_carried_out() {
    let (map, _) = Map::split_since().await;
    let current = object_store::path::Path::from("apps/default/default/current");
    map.store.put(&current, "v1 4 3\n".into()).await.unwrap();
    let mut stage = actor_restore_stage_of(&map.store, "kv", "users.0").await;
    let counters = async || {
        let head = wasmkeep_server::history::Point::Head;
        let (.., mut now) = actor_restore_stage_at(&map.store, "kv", "users.0", head).await;
        wasmkeep_server::map_state::of(&mut now).unwrap()
    };
    let part = counters().await;
    stage.1.hold = Some(wasmkeep_cluster::actor_restore::Hold {
        seq: 4,
        part: Some(part.clone()),
    });
    let id = "00000000000000e1";
    let first = actor_restore_submit_of(&map.store, "kv", "users.0", id, &stage).await;
    actor_restore_outcome(&map.store, &first, "done").await;
    let bare = |word: &str| word.split(":life=").next().unwrap().to_owned();
    assert_eq!(bare(&counters().await), bare(&part), "other counters");
    let id = "00000000000000e2";
    let second = actor_restore_submit_of(&map.store, "kv", "users.0", id, &stage).await;
    let why = actor_restore_outcome(&map.store, &second, "refused").await;
    assert!(why.contains("was put back"), "{why}");
}
/// Whether `true_now` holds within a minute.
async fn within_a_minute(true_now: impl AsyncFn() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        if true_now().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    false
}

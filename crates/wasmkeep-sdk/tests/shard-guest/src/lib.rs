//! Test app for ADR 0049: the key-value store on a map, its shards' check,
//! the routed client, and changes (a split under writes, a merge interrupted
//! by a restart, `setup` through splits) on a real node. The `/test/ranges`
//! control sets a shard's rows directly, for the refusal checks only. The
//! `fixed` class serves the fixed-count shard, for the TTL checks of both
//! shard handlers.
use wasmkeep_sdk::directory::{self, Entry, Map};
use wasmkeep_sdk::kv::{self, Answered, Client, Error, PutOptions, Route};
use wasmkeep_sdk::shard::{self, Admin};
use wasmkeep_sdk::{Actor, actors, http, params, storage};

#[path = "../../../../../examples/sharded-kv/app/src/api.rs"]
mod api;
mod matrix;

struct Guest;

fn err(e: impl std::fmt::Debug) -> String {
    format!("{e:?}")
}

impl Actor for Guest {
    fn on_init() -> Result<(), String> {
        match actors::self_address().class.as_str() {
            "directory" => directory::handler::init().map_err(err),
            "kv" => kv::mapped::init().map_err(err),
            "fixed" => kv::shard::init().map_err(err),
            _ => Ok(()),
        }
    }
    fn on_alarm() -> Result<(), String> {
        // An event of another kind is then the first after a restore.
        let there = storage::query(
            "SELECT 1 FROM sqlite_schema WHERE name = 'test_no_alarm'",
            &[],
        );
        if there.is_ok_and(|r| !r.values.is_empty()) {
            return Ok(());
        }
        if actors::self_address().class == "kv" {
            kv::mapped::on_alarm_with(&mut matrix::Hook::new(), &matrix::config()).map_err(err)?;
        }
        if actors::self_address().class == "fixed" {
            kv::shard::on_alarm().map_err(err)?;
        }
        Ok(())
    }
}

const HALF: u64 = 1 << 63;

fn map_client(route: Route) -> kv::MapClient {
    Client::on_map("kv", "users").route(route)
}
/// A key whose point is in the upper half (`upper`) or the lower one.
fn key(upper: bool, from: u32) -> String {
    (from..)
        .map(|i| format!("k{i}"))
        .find(|k| (directory::point(k.as_bytes()) >= HALF) == upper)
        .unwrap_or_default()
}
fn call(address: &str, method: &str, path: &str) -> Result<actors::Response, String> {
    actors::call(
        address,
        &actors::Request {
            method: method.into(),
            path: path.into(),
            headers: vec![],
            body: vec![],
        },
    )
    .map_err(err)
}
/// What a shard answers for `key`, asked directly: `moved N`, `closed N`,
/// `404` or `200`.
fn ask(shard: u64, key: &str) -> Result<String, String> {
    let hex: String = key.bytes().map(|b| format!("{b:02x}")).collect();
    let r = call(
        &format!("kv/users.{shard}"),
        "GET",
        &format!("/wasmkeep-shard/v1/kv/k/{hex}"),
    )?;
    let tagged = |tag: &[u8]| -> Option<u64> {
        let b = &r.body;
        let len = u32::from_be_bytes(b.get(..4)?.try_into().ok()?) as usize;
        (b.get(4..4 + len)? == tag && b.len() == 12 + len)
            .then(|| u64::from_be_bytes(b[4 + len..].try_into().unwrap_or_default()))
    };
    Ok(match (r.status, tagged(b"moved"), tagged(b"closed")) {
        (409, Some(v), _) => format!("moved {v}"),
        (503, _, Some(ms)) => format!("closed {ms}"),
        (s, _, _) => s.to_string(),
    })
}
fn expect(got: impl std::fmt::Debug, want: impl std::fmt::Debug) -> Result<(), String> {
    let (g, w) = (format!("{got:?}"), format!("{want:?}"));
    if g == w {
        Ok(())
    } else {
        Err(format!("got {g}, want {w}"))
    }
}
fn one_entry_map() -> Map {
    Map {
        version: 1,
        entries: vec![Entry {
            lo: 0,
            hi: None,
            target: "kv/users.0".into(),
            version: 1,
            meta: vec![],
        }],
    }
}

fn born() -> Result<(), String> {
    let admin = Admin::new("kv", "users");
    expect(admin.setup(1), Ok::<u64, shard::Error>(1))?;
    expect(admin.entries().map_err(err)?, one_entry_map())?;
    // Shard 0 owns everything; any other shard owns nothing.
    let (lo, hi) = (key(false, 0), key(true, 0));
    expect(ask(0, &lo)?, "404")?;
    expect(ask(0, &hi)?, "404")?;
    expect(ask(3, &lo)?, "moved 0")?;
    expect(ask(1, &hi)?, "moved 0")?;
    // Shape(8) guesses shard 1 to 7 for most keys: refused, then the
    // directory sends it to shard 0.
    let shape = map_client(Route::Shape(8));
    let v = shape.put("user:42", b"Ada").map_err(err)?;
    expect(
        shape.get("user:42").map_err(err)?.map(|e| e.value),
        Some(b"Ada"),
    )?;
    for route in [
        Route::Directory,
        Route::Snapshot(one_entry_map()),
        Route::Shape(1),
    ] {
        let c = map_client(route);
        expect(c.get("user:42").map_err(err)?.map(|e| e.version), Some(v))?;
    }
    // A compare-and-set conflict is a conflict, not a refusal to retry.
    expect(
        shape.compare_and_set("user:42", Some(v + 100), b"x"),
        Err::<u64, Error>(Error::Conflict),
    )?;
    let v2 = shape
        .compare_and_set("user:42", Some(v), b"Ada L.")
        .map_err(err)?;
    expect(
        shape.delete_if("user:42", v),
        Err::<bool, Error>(Error::Conflict),
    )?;
    expect(
        shape.list("user:", None, 10).map_err(err)?,
        vec![b"user:42".to_vec()],
    )?;
    expect(shape.delete_if("user:42", v2), Ok::<bool, Error>(true))?;
    expect(shape.get("user:42"), Ok::<Option<kv::Entry>, Error>(None))?;
    Ok(())
}

/// A split of `[2^63, 2^64)` from shard 0 to shard 1, under writes through
/// a stale map and a shape: every acknowledged write is read back through
/// every route once the change has ended.
fn split_under_writes() -> Result<(), String> {
    let admin = Admin::new("kv", "users");
    let stale = map_client(Route::Snapshot(one_entry_map()));
    let shape = map_client(Route::Shape(2));
    let mut acked = std::collections::BTreeMap::new();
    for i in 0..60 {
        stale.put(format!("w{i}"), b"0").map_err(err)?;
        acked.insert(i, "0".to_owned());
    }
    let op = admin.split(0, HALF).map_err(err)?;
    let mut rounds = 0;
    loop {
        rounds += 1;
        for i in 0..60 {
            let value = format!("{rounds}");
            let client = if i % 2 == 0 { &stale } else { &shape };
            client.put(format!("w{i}"), &value).map_err(err)?;
            acked.insert(i, value);
        }
        let status = admin.status().map_err(err)?;
        if status.keeper.current.is_none() {
            break;
        }
        if rounds > 500 {
            return Err(format!("the split did not end: {status:?}"));
        }
    }
    let k = admin.status().map_err(err)?.keeper;
    expect(k.last_ended, op)?;
    expect(
        k.changes.first().map(|g| g.state.clone()),
        Some("ended".to_owned()),
    )?;
    let map = admin.entries().map_err(err)?;
    expect(map.version, 2)?;
    expect(map.entries.len(), 2)?;
    for route in [
        Route::Shape(2),
        Route::Directory,
        Route::Snapshot(one_entry_map()),
    ] {
        let c = map_client(route);
        for (i, v) in &acked {
            expect(
                c.get(format!("w{i}")).map_err(err)?.map(|e| e.value),
                Some(v.clone().into_bytes()),
            )?;
        }
    }
    // Each key is held by the shard the map names, refused by the other.
    for i in 0..60 {
        let k = format!("w{i}");
        let upper = directory::point(k.as_bytes()) >= HALF;
        expect(ask(u64::from(upper), &k)?, "200")?;
        expect(ask(u64::from(!upper), &k)?, "moved 2")?;
    }
    Ok(())
}

/// Starts a merge of shard 1's range back into shard 0 while shard 0 answers
/// no call of the change, and returns once the source is copying: the test
/// stops the node right after, inside the change.
fn start_merge() -> Result<(), String> {
    expect(call("kv/users.0", "POST", "/test/block")?.status, 200)?;
    let admin = Admin::new("kv", "users");
    let op = admin.merge(HALF, directory::Keep::Left).map_err(err)?;
    let status = admin.status().map_err(err)?;
    expect(status.keeper.current.map(|g| g.op), Some(op))?;
    let step = status.source.and_then(|s| s.change).map(|c| c.step);
    if !matches!(step.as_deref(), Some("copying" | "closed")) {
        return Err(format!("the merge is at {step:?}"));
    }
    Ok(())
}

/// After the restart, the merge resumes from the source's recorded step.
fn await_merged() -> Result<(), String> {
    let admin = Admin::new("kv", "users");
    let step = admin
        .status()
        .map_err(err)?
        .source
        .and_then(|s| s.change)
        .map(|c| c.step);
    if !matches!(step.as_deref(), Some("copying" | "closed")) {
        return Err(format!("the merge is at {step:?} after the restart"));
    }
    expect(call("kv/users.0", "POST", "/test/unblock")?.status, 200)?;
    let c = map_client(Route::Shape(2));
    for _ in 0..1500 {
        // Requests also wake a change whose alarm was lost.
        let _ = c.get("w1");
        if admin.status().map_err(err)?.keeper.current.is_none() {
            let map = admin.entries().map_err(err)?;
            expect(map.entries.len(), 1)?;
            expect(map.entries[0].target.as_str(), "kv/users.0")?;
            for i in 0..60 {
                expect(c.get(format!("w{i}")).map_err(err)?.is_some(), true)?;
                expect(c.get(format!("k{i}")).map_err(err)?.is_some(), true)?;
            }
            let (lo, hi) = (key(false, 0), key(true, 0));
            expect(ask(1, &hi)?, "moved 3")?;
            expect(ask(1, &lo)?, "moved 3")?;
            expect(c.list("w", None, 1000).map_err(err)?.len(), 60)?;
            return Ok(());
        }
        wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(20_000_000).block();
    }
    Err("the merge did not end".into())
}

/// A split of a new map's upper half started while its target answers no
/// call of the change: the cluster test kills the node right after.
fn start_split() -> Result<(), String> {
    let admin = Admin::new("kv", "nodes");
    expect(admin.setup(1), Ok::<u64, shard::Error>(1))?;
    let c = Client::on_map("kv", "nodes");
    for i in 0..60 {
        c.put(format!("c{i}"), format!("c{i}")).map_err(err)?;
    }
    expect(call("kv/nodes.1", "POST", "/test/block")?.status, 200)?;
    admin.split(0, HALF).map_err(err)?;
    let step = admin
        .status()
        .map_err(err)?
        .source
        .and_then(|s| s.change)
        .map(|c| c.step);
    if !matches!(step.as_deref(), Some("copying" | "closed")) {
        return Err(format!("the split is at {step:?}"));
    }
    Ok(())
}

/// On another node, after the takeover: the split resumes and ends under
/// writes, and every acknowledged write is where the map says.
fn await_split() -> Result<(), String> {
    let admin = Admin::new("kv", "nodes");
    expect(call("kv/nodes.1", "POST", "/test/unblock")?.status, 200)?;
    let stale = Client::on_map("kv", "nodes").route(Route::Snapshot(Map {
        version: 1,
        entries: vec![Entry {
            lo: 0,
            hi: None,
            target: "kv/nodes.0".into(),
            version: 1,
            meta: vec![],
        }],
    }));
    let c = Client::on_map("kv", "nodes").route(Route::Shape(2));
    let mut acked: Vec<String> = (0..60).map(|i| format!("c{i}")).collect();
    for round in 0..1500 {
        for (i, v) in acked.iter_mut().enumerate() {
            let value = format!("r{round}");
            let client = if i % 2 == 0 { &stale } else { &c };
            client.put(format!("c{i}"), &value).map_err(err)?;
            *v = value;
        }
        if admin.status().map_err(err)?.keeper.current.is_none() {
            expect(admin.entries().map_err(err)?.entries.len(), 2)?;
            for (i, v) in acked.iter().enumerate() {
                expect(
                    c.get(format!("c{i}")).map_err(err)?.map(|e| e.value),
                    Some(v.clone().into_bytes()),
                )?;
            }
            expect(c.list("c", None, 1000).map_err(err)?.len(), 60)?;
            return Ok(());
        }
        wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(20_000_000).block();
    }
    Err("the split did not end".into())
}

/// `setup(4)` on a new map splits until the map is `Shape(4)`'s.
fn setup_shape() -> Result<(), String> {
    let admin = Admin::new("kv", "fresh");
    expect(admin.setup(4), Ok::<u64, shard::Error>(4))?;
    let map = admin.entries().map_err(err)?;
    let names: Vec<(u64, String)> = map
        .entries
        .iter()
        .map(|e| (e.lo, e.target.clone()))
        .collect();
    let mut want = vec![(0, "kv/fresh.0".to_owned())];
    for cut in shard::shape_cuts(4).map_err(err)? {
        want.push((cut.at, format!("kv/fresh.{}", cut.shard)));
    }
    want.sort();
    expect(names, want)?;
    let c = Client::on_map("kv", "fresh").route(Route::Shape(4));
    for i in 0..40 {
        c.put(format!("s{i}"), b"x").map_err(err)?;
    }
    expect(c.list("s", None, 100).map_err(err)?.len(), 40)?;
    expect(admin.setup(4), Ok::<u64, shard::Error>(4))?;
    Ok(())
}

fn two() -> Result<(), String> {
    let (lo, hi) = (key(false, 0), key(true, 0));
    expect(ask(0, &hi)?, "moved 2")?;
    expect(ask(1, &lo)?, "moved 2")?;
    expect(ask(0, &lo)?, "404")?;
    expect(ask(1, &hi)?, "404")?;
    // Writes through a stale shape (one shard), read through every route.
    let stale = map_client(Route::Shape(1));
    for i in 0..60 {
        stale.put(format!("k{i}"), i.to_string()).map_err(err)?;
    }
    let map = Admin::new("kv", "users").entries().map_err(err)?;
    expect(map.version, 2)?;
    for route in [
        Route::Shape(2),
        Route::Shape(8),
        Route::Snapshot(one_entry_map()),
        Route::Snapshot(map),
        Route::Directory,
    ] {
        let c = map_client(route);
        for i in 0..60 {
            expect(
                c.get(format!("k{i}")).map_err(err)?.map(|e| e.value),
                Some(i.to_string().into_bytes()),
            )?;
        }
        expect(c.list("k", None, 1000).map_err(err)?.len(), 60)?;
    }
    // Each shard holds only its half.
    for i in 0..60 {
        let k = format!("k{i}");
        let upper = directory::point(k.as_bytes()) >= HALF;
        expect(ask(u64::from(upper), &k)?, "200")?;
        expect(ask(u64::from(!upper), &k)?, "moved 2")?;
    }
    Ok(())
}

fn closed() -> Result<(), String> {
    let r = call(
        "kv/users.1",
        "POST",
        "/test/ranges/2/8000000000000000,max,closed",
    )?;
    expect(r.status, 200)?;
    let (lo, hi) = (key(false, 0), key(true, 0));
    // No change holds it and the map names this shard for it: it asks, and serves
    // again (ADR 0058, section 2). An operator stops a shard by the hold.
    expect(ask(1, &hi)?, "200")?;
    // Its own change holds it: closed, until that change says otherwise.
    let r = call("kv/users.1", "POST", "/test/fenced")?;
    expect(r.status, 200)?;
    expect(ask(1, &hi)?, "closed 50")?;
    let c = map_client(Route::Shape(2)).retry_for(300);
    expect(c.get(&hi), Err::<Option<kv::Entry>, Error>(Error::Closed))?;
    expect(c.put(&hi, b"x"), Err::<u64, Error>(Error::Closed))?;
    expect(
        c.list("k", None, 10),
        Err::<Vec<Vec<u8>>, Error>(Error::Closed),
    )?;
    // A key of the other range is not refused.
    c.put(&lo, b"y").map_err(err)?;
    let r = call(
        "kv/users.1",
        "POST",
        "/test/ranges/2/8000000000000000,max,serving",
    )?;
    expect(r.status, 200)?;
    expect(c.get(&hi).map_err(err)?.is_some(), true)?;
    Ok(())
}

fn after_restart() -> Result<(), String> {
    // Read from the database at the wake, not decided again: shard 0 was
    // not born a second time with the whole space.
    let (lo, hi) = (key(false, 0), key(true, 0));
    expect(ask(0, &hi)?, "moved 2")?;
    expect(ask(3, &lo)?, "moved 0")?;
    let c = map_client(Route::Shape(2));
    for i in 0..60 {
        expect(c.get(format!("k{i}")).map_err(err)?.is_some(), true)?;
    }
    Ok(())
}

/// One shard handler's TTL header, by request: a malformed one is answered
/// `400` and leaves the row as it was; the largest one is stored as the
/// largest SQLite integer, still an expiry. `shard` and `path` reach the
/// shard that holds the keys directly.
fn ttl_on(
    shard: &str,
    path: &str,
    get: impl Fn(&str) -> Result<Option<kv::Entry>, Error>,
    put: impl Fn(&str, &[u8], PutOptions) -> Result<u64, Error>,
) -> Result<(), String> {
    let ttl = |ms| PutOptions {
        ttl_ms: Some(ms),
        ..PutOptions::default()
    };
    put("ttl:a", b"old", ttl(60_000)).map_err(err)?;
    let before = get("ttl:a").map_err(err)?;
    expect(before.as_ref().map(|e| e.expires_at.is_some()), Some(true))?;
    let hex: String = "ttl:a".bytes().map(|b| format!("{b:02x}")).collect();
    for bad in ["abc", "-1", "1.5", "18446744073709551616"] {
        let r = actors::call(
            shard,
            &actors::Request {
                method: "PUT".into(),
                path: format!("{path}{hex}"),
                headers: vec![("x-wasmkeep-kv-ttl-ms".into(), bad.into())],
                body: b"new".to_vec(),
            },
        )
        .map_err(err)?;
        expect(
            (bad, r.status, r.body),
            (bad, 400, b"bad ttl header\n".to_vec()),
        )?;
        expect(get("ttl:a").map_err(err)?, before.clone())?;
    }
    put("ttl:max", b"far", ttl(u64::MAX)).map_err(err)?;
    expect(
        get("ttl:max").map_err(err)?.map(|e| e.expires_at),
        Some(Some(i64::MAX as u64)),
    )?;
    Ok(())
}

fn ttl() -> Result<(), String> {
    let fixed = Client::new("fixed", 1);
    ttl_on(
        "fixed/shard-0",
        "/wasmkeep-kv/v1/k/",
        |k| fixed.get(k),
        |k, v, o| fixed.put_with(k, v, o),
    )?;
    expect(Admin::new("kv", "ttl").setup(1), Ok::<u64, shard::Error>(1))?;
    let mapped = Client::on_map("kv", "ttl");
    ttl_on(
        "kv/ttl.0",
        "/wasmkeep-shard/v1/kv/k/",
        |k| mapped.get(k),
        |k, v, o| mapped.put_with(k, v, o),
    )
}

/// A fixture on a shard: replaces its ranges and its map version.
/// This shard as a source that has closed `[2^63, 2^64)` and asks its keeper next in
/// an hour.
fn fenced() -> Result<(), String> {
    let half = (1u64 << 63).to_be_bytes().to_vec();
    storage::exec(
        "UPDATE wasmkeep_shard_ranges SET state = 'closed' WHERE lo = ?1",
        &params![half.clone()],
    )
    .map_err(err)?;
    let later = i64::try_from(wasmkeep_sdk::now_ms() + 3_600_000).map_err(err)?;
    storage::exec_durable(
        "INSERT INTO wasmkeep_shard_change (id, role, request, lo, hi, step, round, cursor, last_id, sealed, fence_after, fence_wait, retry_at, backoff, cancel, reopenings, pages, started, closed_ms) VALUES (1, 'source', x'00', ?1, NULL, 'closed', 1, x'', x'', 0, 0, 0, ?2, 0, 0, 0, 0, 0, 0)",
        &params![half, later],
    )
    .map(drop)
    .map_err(err)
}
fn set_ranges(spec: &str) -> Result<(), String> {
    let (version, ranges) = spec.split_once('/').ok_or("bad spec")?;
    let version: i64 = version.parse().map_err(err)?;
    let point = |s: &str| -> Result<Option<Vec<u8>>, String> {
        if s == "max" {
            return Ok(None);
        }
        Ok(Some(
            u64::from_str_radix(s, 16)
                .map_err(err)?
                .to_be_bytes()
                .to_vec(),
        ))
    };
    storage::exec("BEGIN", &[]).map_err(err)?;
    storage::exec("DELETE FROM wasmkeep_shard_ranges", &[]).map_err(err)?;
    storage::exec("DELETE FROM wasmkeep_shard_change", &[]).map_err(err)?;
    for r in ranges.split(';') {
        let p: Vec<_> = r.split(',').collect();
        storage::exec(
            "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, ?2, ?3, ?4)",
            &params![point(p[0])?, point(p[1])?, p[2], version],
        )
        .map_err(err)?;
    }
    storage::exec(
        "UPDATE wasmkeep_shard_meta SET version = ?1 WHERE id = 1",
        &params![version],
    )
    .map_err(err)?;
    storage::exec_durable("COMMIT", &[]).map_err(err)?;
    Ok(())
}

/// A fixture on a shard: writes a row directly, as a restored copy holds
/// it, whatever the shard's ranges say. `spec` is the key in hex, `/`,
/// the value.
fn put_raw(spec: &str) -> Result<(), String> {
    let (hex, value) = spec.split_once('/').ok_or("bad spec")?;
    let key: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(err))
        .collect::<Result<_, _>>()?;
    let point = directory::point(&key).to_be_bytes().to_vec();
    storage::exec_durable(
        "INSERT OR REPLACE INTO wasmkeep_shard_kv (key, point, value, version, expires_at) VALUES (?1, ?2, ?3, 1, NULL)",
        &params![key, point, value.as_bytes().to_vec()],
    )
    .map_err(err)?;
    Ok(())
}
fn hex_of(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}
fn wait_idle(admin: &Admin) -> Result<(), String> {
    for _ in 0..1500 {
        if admin.status().map_err(err)?.keeper.current.is_none() {
            return Ok(());
        }
        wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(20_000_000).block();
    }
    Err("the change did not end".into())
}

/// Section 9: a map `back` split in two, then a restore simulated on shard
/// 0: its rows put back from before its fence (the whole space serving, the
/// upper keys at their old values) while shard 1 serves the upper half with
/// the current ones. The test restarts the node with the map held.
fn restore_both() -> Result<(), String> {
    let admin = Admin::new("kv", "back");
    expect(admin.setup(1), Ok::<u64, shard::Error>(1))?;
    let c = Client::on_map("kv", "back");
    for i in 0..40 {
        c.put(format!("b{i}"), b"old").map_err(err)?;
    }
    admin.split(0, HALF).map_err(err)?;
    wait_idle(&admin)?;
    for i in 0..40 {
        c.put(format!("b{i}"), b"new").map_err(err)?;
    }
    let r = call(
        "kv/back.0",
        "POST",
        "/test/ranges/2/0000000000000000,max,serving",
    )?;
    expect(r.status, 200)?;
    for i in 0..40 {
        let k = format!("b{i}");
        if directory::point(k.as_bytes()) >= HALF {
            let r = call(
                "kv/back.0",
                "POST",
                &format!("/test/raw/{}/old", hex_of(&k)),
            )?;
            expect(r.status, 200)?;
        }
    }
    Ok(())
}

/// With the map held: keys are refused `503 held`, a change is refused,
/// `check` names the range both shards serve and is never clean without
/// its number; `status` counts each shard's rows.
fn held_check() -> Result<(), String> {
    let admin = Admin::new("kv", "back");
    let upper = (0..)
        .map(|i| format!("b{i}"))
        .find(|k| directory::point(k.as_bytes()) >= HALF)
        .unwrap_or_default();
    for n in [0, 1] {
        let r = call(
            &format!("kv/back.{n}"),
            "GET",
            &format!("/wasmkeep-shard/v1/kv/k/{}", hex_of(&upper)),
        )?;
        expect((r.status, r.body.starts_with(b"held")), (503, true))?;
    }
    let c = Client::on_map("kv", "back");
    if !matches!(c.get(&upper), Err(Error::Refused(..))) {
        return Err(format!("a held key was not refused: {:?}", c.get(&upper)));
    }
    if !matches!(admin.split(0, 1 << 62), Err(shard::Error::Call(_))) {
        return Err("a held shard took a change".into());
    }
    let report = admin.check(Some(1)).map_err(err)?;
    let two = shard::Line::Two {
        lo: HALF,
        hi: None,
        shards: vec![0, 1],
    };
    if report.clean() || !report.lines.contains(&two) {
        return Err(format!("check did not name the range: {:?}", report.lines));
    }
    expect(admin.check(None).map_err(err)?.clean(), false)?;
    let status = admin.status().map_err(err)?;
    let rows: Vec<Option<u64>> = status.shards.iter().map(|s| s.rows).collect();
    if rows.len() != 2 || rows.iter().any(|r| r.is_none_or(|r| r == 0)) {
        return Err(format!("sizes: {:?}", status.shards));
    }
    Ok(())
}

/// Still held: `repair` leaves shard 1 (the shard the map names) serving
/// the upper half and sets shard 0's copy aside, deleting no row; `check`
/// is then clean and lists the aside range.
fn held_repair() -> Result<(), String> {
    let admin = Admin::new("kv", "back");
    let rows = |r: &shard::Report, n: usize| {
        r.shards[n]
            .as_ref()
            .and_then(|v| v.size())
            .map(|s| s.0)
            .unwrap_or_default()
    };
    let before = admin.check(Some(1)).map_err(err)?;
    let report = admin.repair(1).map_err(err)?;
    if !report.clean() {
        return Err(format!("not clean after repair: {:?}", report.lines));
    }
    let aside = report
        .lines
        .iter()
        .any(|l| matches!(l, shard::Line::Aside { shard: 0, lo, hi: None, .. } if *lo == HALF));
    if !aside {
        return Err(format!("no aside range: {:?}", report.lines));
    }
    expect(
        (rows(&report, 0), rows(&report, 1)),
        (rows(&before, 0), rows(&before, 1)),
    )?;
    Ok(())
}
/// The directory of `users` was put back to before its split: what an operator does to
/// keep the older map, held. The range that shard 1 serves beside it is set aside,
/// opened again there, and moved to shard 0. A step or two for each call.
fn move_back() -> Result<(), String> {
    let admin = Admin::new("kv", "users");
    match admin.repair(1) {
        Err(shard::Error::Newer(list, _)) => {
            admin.repair_accepting(1, &list).map_err(err)?;
        }
        r => drop(r.map_err(err)?),
    }
    let report = admin.check(Some(1)).map_err(err)?;
    let aside =
        |l: &shard::Line| matches!(l, shard::Line::Aside { shard: 1, lo, .. } if *lo == HALF);
    if report.lines.iter().any(aside) {
        let how = shard::AsideHow::Reopen;
        admin.clear_aside(1, 1, HALF, how).map_err(err)?;
    }
    Ok(())
}
/// What an operator does who has exported the shards: the repair of `users`, held, with
/// the list that it stops with.
fn accept(highest: &str) -> Result<(), String> {
    let highest = highest.parse().map_err(err)?;
    let admin = Admin::new("kv", "users");
    match admin.repair(highest) {
        Err(shard::Error::Newer(list, _)) => {
            let report = admin.repair_accepting(highest, &list).map_err(err)?;
            expect(report.clean(), true)
        }
        r => Err(format!("no list: {r:?}")),
    }
}
/// `HIGHEST/SHARD/LO/ROWS/OF`: that range's rows aside are deleted, as advised.
fn drop_aside(of: &str) -> Result<(), String> {
    let f: Vec<&str> = of.split('/').collect();
    let n = |i: usize| f[i].parse::<u64>().map_err(err);
    let how = shard::AsideHow::Drop {
        rows: n(3)?,
        of: f[4].to_owned(),
    };
    let admin = Admin::new("kv", "users");
    admin.clear_aside(n(0)?, n(1)?, n(2)?, how).map_err(err)?;
    Ok(())
}
/// `KEY/VALUE[/VERSION]`: a write to the store of one actor, `fixed/shard-0`, or a
/// compare-and-set. Its version, or `conflict`.
fn store_put(of: &str) -> Result<String, String> {
    let f: Vec<&str> = of.split('/').collect();
    let store = Client::new("fixed", 1);
    if f.get(2) == Some(&"rolled-back") {
        let path = format!("/test/undone/{}/{}", f[0], f[1]);
        let r = call("fixed/shard-0", "POST", &path)?;
        let said = String::from_utf8_lossy(&r.body).into_owned();
        // It waits, just restored.
        return if r.status == 200 { Ok(said) } else { Err(said) };
    }
    let r = match f.get(2) {
        None => store.put(f[0], f[1]),
        Some(v) => store.compare_and_set(f[0], Some(v.parse().map_err(err)?), f[1]),
    };
    match r {
        Ok(version) => Ok(version.to_string()),
        Err(kv::Error::Conflict) => Ok("conflict".into()),
        Err(e) => Err(err(e)),
    }
}
/// The hold lifted: every key reads its current value, from shard 1.
fn after_repair() -> Result<(), String> {
    let c = Client::on_map("kv", "back");
    for i in 0..40 {
        expect(
            c.get(format!("b{i}")).map_err(err)?.map(|e| e.value),
            Some(b"new".to_vec()),
        )?;
    }
    expect(c.list("b", None, 100).map_err(err)?.len(), 40)?;
    Ok(())
}

/// What one page takes at the target in [`kept_during_copy`]: a slow peer
/// or bucket, so that each page holds the source's event that long.
const SLOW_PAGE_MS: u64 = 200;
fn mono_ms() -> u64 {
    wasmkeep_sdk::wasi::clocks::monotonic_clock::now() / 1_000_000
}
/// The same deterministic 64 moving and ten kept keys for each driver event.
fn kept_keys() -> Vec<String> {
    let (mut moving, mut kept) = (Vec::new(), Vec::new());
    for i in 0.. {
        let k = format!("m{i}");
        if directory::point(k.as_bytes()) >= HALF {
            if moving.len() < 64 {
                moving.push(k);
            }
        } else if kept.len() < 10 {
            kept.push(k);
        }
        if moving.len() == 64 && kept.len() == 10 {
            break;
        }
    }
    moving.extend(kept);
    moving
}

/// The host drives this workload in bounded events. Seeding, each live
/// request and each final read get their own 50 ms CPU budget, as a real
/// client would; the test's aggregate loop must not share one event budget.
fn kept_during_copy(command: &str) -> Result<String, String> {
    let admin = Admin::new("kv", "kept");
    let mut args = command.split('/');
    let step = args.next().unwrap_or_default();
    let mut number =
        || -> Result<u64, String> { args.next().ok_or("missing argument")?.parse().map_err(err) };
    match step {
        "setup" => expect(admin.setup(1), Ok::<u64, shard::Error>(1))?,
        "seed" => {
            let keys = kept_keys();
            let key = keys.get(number()? as usize).ok_or("bad key index")?;
            Client::on_map("kv", "kept")
                .route(Route::Shape(1))
                .put(key, b"0")
                .map_err(err)?;
        }
        "slow" => {
            expect(
                call("kv/kept.1", "POST", &format!("/test/slow/{SLOW_PAGE_MS}"))?.status,
                200,
            )?;
            return Ok(SLOW_PAGE_MS.to_string());
        }
        "split" => return admin.split(0, HALF).map(|op| op.to_string()).map_err(err),
        "request" => {
            let index = number()? as usize;
            let round = number()?;
            let value = number()?.to_string();
            let keys = kept_keys();
            let key = keys.get(64 + index).ok_or("bad kept index")?;
            let c = Client::on_map("kv", "kept").route(Route::Shape(1));
            let t = mono_ms();
            if index % 2 == 0 {
                c.put(key, round.to_string()).map_err(err)?;
            } else {
                expect(
                    c.get(key).map_err(err)?.map(|e| e.value),
                    Some(value.into_bytes()),
                )?;
            }
            // Measure only the same SDK call as before, excluding the host's
            // HTTP round trip and preparation of this driver event.
            return Ok(mono_ms().saturating_sub(t).to_string());
        }
        "source" => {
            let s = admin.source().map_err(err)?;
            return Ok(if s.keeper.current.is_none() {
                "done".into()
            } else {
                s.source
                    .and_then(|s| s.change)
                    .map_or(0, |c| c.pages)
                    .to_string()
            });
        }
        "verify" => {
            let route = if number()? == 0 {
                Route::Shape(2)
            } else {
                Route::Directory
            };
            let keys = kept_keys();
            let key = keys.get(number()? as usize).ok_or("bad key index")?;
            let value = number()?.to_string();
            expect(
                Client::on_map("kv", "kept")
                    .route(route)
                    .get(key)
                    .map_err(err)?
                    .map(|e| e.value),
                Some(value.into_bytes()),
            )?;
        }
        "ended" => {
            let op = number()?;
            expect(call("kv/kept.1", "POST", "/test/slow/0")?.status, 200)?;
            let summary = admin.summary().map_err(err)?;
            expect(summary.keeper.last_ended, op)?;
            expect(summary.map.entries.len(), 2)?;
            return Ok(format!("{:?}", summary.keeper));
        }
        "finish" => {
            for route in [Route::Shape(2), Route::Directory] {
                expect(
                    Client::on_map("kv", "kept")
                        .route(route)
                        .list("m", None, 1000)
                        .map_err(err)?
                        .len(),
                    74,
                )?;
            }
            let sizes = admin.sizes().map_err(err)?;
            expect(
                sizes.iter().map(|s| s.rows).collect::<Vec<_>>(),
                vec![Some(10), Some(64)],
            )?;
            let status = admin.status().map_err(err)?;
            expect(status.shards, sizes)?;
            // The host compares this complete keeper snapshot with `ended`,
            // taken before the final reads, just as the single-event test did.
            return Ok(format!("{:?}", status.keeper));
        }
        _ => return Err("unknown kept command".into()),
    }
    Ok("ok".into())
}
/// The map client names the shard that answered and the map version that
/// shard served the key under (`MapClient::last_answered`, the shard's
/// `wasmkeep-shard-version`). During a split under writes and reads every
/// answer names a shard and a version; a key is never answered under a
/// lower version after a higher one, nor by two shards under one version.
/// After the change, the moving key is answered by the new shard under the
/// new map version, the kept key by the old shard under it too.
fn answered_during_split() -> Result<(), String> {
    let admin = Admin::new("kv", "named");
    expect(admin.setup(1), Ok::<u64, shard::Error>(1))?;
    let c = Client::on_map("kv", "named").route(Route::Shape(1));
    for i in 0..48 {
        c.put(format!("n{i}"), b"0").map_err(err)?;
    }
    let (lo, hi) = (key(false, 0), key(true, 0));
    let mut last: std::collections::BTreeMap<String, u64> = Default::default();
    let mut by: std::collections::BTreeMap<(String, u64), String> = Default::default();
    let mut record = |k: &str, c: &kv::MapClient| -> Result<Answered, String> {
        let a = c
            .last_answered()
            .ok_or_else(|| format!("{k}: no shard named"))?;
        let v = a
            .version
            .ok_or_else(|| format!("{k}: {} named no version", a.shard))?;
        if last.get(k).is_some_and(|prev| v < *prev) {
            return Err(format!("{k}: answered under {v} after {:?}", last.get(k)));
        }
        last.insert(k.to_owned(), v);
        match by.get(&(k.to_owned(), v)) {
            Some(other) if *other != a.shard => {
                return Err(format!(
                    "{k}: {other} and {} both answered under {v}",
                    a.shard
                ));
            }
            _ => {
                by.insert((k.to_owned(), v), a.shard.clone());
            }
        }
        Ok(a)
    };
    for k in [&lo, &hi] {
        c.put(k, b"0").map_err(err)?;
        let a = record(k, &c)?;
        expect(a.shard.as_str(), "kv/named.0")?;
    }
    let op = admin.split(0, HALF).map_err(err)?;
    let mut answers = 0;
    for round in 1.. {
        for k in [&lo, &hi] {
            c.put(k, format!("{round}")).map_err(err)?;
            record(k, &c)?;
            expect(
                c.get(k).map_err(err)?.map(|e| e.value),
                Some(format!("{round}").into_bytes()),
            )?;
            record(k, &c)?;
            answers += 2;
        }
        if admin.summary().map_err(err)?.keeper.current.is_none() {
            break;
        }
        if round > 3000 {
            return Err("the split did not end".into());
        }
    }
    let map = admin.entries().map_err(err)?;
    expect(admin.summary().map_err(err)?.keeper.last_ended, op)?;
    // After the fence and the commit: the moving key on the new shard, the
    // kept one on the old, both under the new map version.
    for (k, shard) in [(&hi, "kv/named.1"), (&lo, "kv/named.0")] {
        expect(c.get(k).map_err(err)?.is_some(), true)?;
        let a = record(k, &c)?;
        expect((a.shard.as_str(), a.version), (shard, Some(map.version)))?;
    }
    if answers < 4 {
        return Err(format!("only {answers} answers during the split"));
    }
    Ok(())
}
/// The test's page delay, on the target: `test_slow`'s value, if set.
fn slow_down(path: &str) {
    if path != "/wasmkeep-shard/v1/page" {
        return;
    }
    let ms = storage::query("SELECT ms FROM test_slow", &[])
        .ok()
        .and_then(|r| r.values.first()?.first()?.as_i64())
        .unwrap_or(0);
    if ms > 0 {
        wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(ms as u64 * 1_000_000)
            .block();
    }
}
fn set_slow(ms: &str) -> Result<(), String> {
    let ms: i64 = ms.parse().map_err(err)?;
    storage::exec_durable(
        "CREATE TABLE IF NOT EXISTS test_slow (ms INTEGER NOT NULL)",
        &[],
    )
    .map_err(err)?;
    storage::exec_durable("DELETE FROM test_slow", &[]).map_err(err)?;
    storage::exec_durable("INSERT INTO test_slow (ms) VALUES (?1)", &params![ms])
        .map(drop)
        .map_err(err)
}

/// A change's calls to a blocked shard: answered `503`, as a node that does
/// not answer.
fn blocked(path: &str) -> bool {
    let protocol = ["page", "progress", "open", "drop", "done"]
        .iter()
        .any(|op| path == format!("/wasmkeep-shard/v1/{op}"));
    let table = |name: &str| {
        storage::query(
            "SELECT 1 FROM sqlite_master WHERE name = ?1",
            &params![name],
        )
        .is_ok_and(|r| !r.values.is_empty())
    };
    (protocol && table("test_block"))
        || (path == "/wasmkeep-shard/v1/done" && table("test_block_done"))
}

/// ADR 0049, the hint in `409 moved`, through a node: a source whose
/// change is at its last step (`finishing`, held there by a target that
/// does not answer `done`) answers a request that carries
/// `x-wasmkeep-shard-hint` for the range it gave away with `409 moved`
/// naming the target, and a client holding the old map goes there once
/// and is served, without reading the map. Without the header the shard
/// names no target.
fn hint_through_node() -> Result<(), String> {
    let admin = Admin::new("kv", "hinted");
    expect(admin.setup(1), Ok::<u64, shard::Error>(1))?;
    let old = Map {
        version: 1,
        entries: vec![Entry {
            lo: 0,
            hi: None,
            target: "kv/hinted.0".into(),
            version: 1,
            meta: vec![],
        }],
    };
    let hi = key(true, 0);
    Client::on_map("kv", "hinted").put(&hi, b"v").map_err(err)?;
    expect(call("kv/hinted.1", "POST", "/test/block-done")?.status, 200)?;
    admin.split(0, HALF).map_err(err)?;
    let mut step = None;
    for _ in 0..500 {
        step = admin
            .source()
            .map_err(err)?
            .source
            .and_then(|s| s.change)
            .map(|c| c.step);
        if step.as_deref() == Some("finishing") {
            break;
        }
        wasmkeep_sdk::wasi::clocks::monotonic_clock::subscribe_duration(20_000_000).block();
    }
    expect(step.as_deref(), Some("finishing"))?;
    let hex: String = hi.bytes().map(|b| format!("{b:02x}")).collect();
    let ask = |hint: bool| -> Result<(u16, Vec<u8>), String> {
        let r = actors::call(
            "kv/hinted.0",
            &actors::Request {
                method: "GET".into(),
                path: format!("/wasmkeep-shard/v1/kv/k/{hex}"),
                headers: if hint {
                    vec![(shard::HINT_HEADER.into(), "1".into())]
                } else {
                    vec![]
                },
                body: vec![],
            },
        )
        .map_err(err)?;
        Ok((r.status, r.body))
    };
    // `moved` with the version, then the hint only when asked for.
    let moved = |b: &[u8]| -> Option<Option<String>> {
        let len = u32::from_be_bytes(b.get(..4)?.try_into().ok()?) as usize;
        if b.get(4..4 + len)? != b"moved" {
            return None;
        }
        let rest = b.get(12 + len..)?;
        if rest.is_empty() {
            return Some(None);
        }
        let n = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        Some(String::from_utf8(rest.get(4..4 + n)?.to_vec()).ok())
    };
    let (status, body) = ask(false)?;
    expect((status, moved(&body)), (409, Some(None::<String>)))?;
    let (status, body) = ask(true)?;
    expect(
        (status, moved(&body)),
        (409, Some(Some("kv/hinted.1".to_owned()))),
    )?;
    // A client holding the old map follows the hint once.
    let stale = Client::on_map("kv", "hinted").route(Route::Snapshot(old));
    expect(
        stale.get(&hi).map_err(err)?.map(|e| e.value),
        Some(b"v".to_vec()),
    )?;
    expect(
        stale.last_answered().map(|a| a.shard),
        Some("kv/hinted.1".to_owned()),
    )?;
    // The source's next retry of `done` ends the change (after this event:
    // its retries back off for seconds).
    expect(
        call("kv/hinted.1", "POST", "/test/unblock-done")?.status,
        200,
    )?;
    Ok(())
}

impl http::Guest for Guest {
    fn handle(r: http::IncomingRequest, o: http::ResponseOutparam) {
        let path = r.path_with_query().unwrap_or_default();
        let a = actors::self_address();
        if path.starts_with("/matrix/") {
            return matrix::handle(r, o);
        }
        if a.class == "app" {
            return api::handle(r, o);
        }
        if a.class == "operator" {
            return shard::operator::MapOperator::handle(r, o);
        }
        let result = match (a.class.as_str(), path.strip_prefix("/test/")) {
            // An app's code around the store: two writes in its own transaction, undone.
            ("fixed", Some(rest)) if rest.starts_with("undone/") => {
                let mut f = rest.split('/').skip(1).map(str::to_owned);
                let (key, value) = (f.next().unwrap_or_default(), f.next().unwrap_or_default());
                let options = kv::PutOptions {
                    durable: false,
                    ..Default::default()
                };
                let put = || kv::shard::put(key.as_bytes(), value.as_bytes(), options);
                let done = storage::exec("BEGIN", &[])
                    .map_err(err)
                    .and_then(|_| put().and_then(|_| put()).map_err(err))
                    .and_then(|_| storage::exec("ROLLBACK", &[]).map_err(err));
                let said = done.map_or_else(|e| e, |_| "rolled back".to_owned());
                return http::respond(o, 200, "text/plain", said.as_bytes());
            }
            ("fixed", _) => return kv::shard::handle(r, o),
            ("kv", Some(rest)) => match rest.strip_prefix("ranges/") {
                Some(spec) => set_ranges(spec),
                None if rest.starts_with("raw/") => put_raw(&rest[4..]),
                None if rest == "fenced" => fenced(),
                None if rest == "block" => storage::exec_durable(
                    "CREATE TABLE IF NOT EXISTS test_block (id INTEGER PRIMARY KEY)",
                    &[],
                )
                .map(drop)
                .map_err(err),
                None if rest.starts_with("slow/") => set_slow(&rest[5..]),
                None if rest == "block-done" => storage::exec_durable(
                    "CREATE TABLE IF NOT EXISTS test_block_done (id INTEGER PRIMARY KEY)",
                    &[],
                )
                .map(drop)
                .map_err(err),
                None if rest == "unblock-done" => {
                    storage::exec_durable("DROP TABLE IF EXISTS test_block_done", &[])
                        .map(drop)
                        .map_err(err)
                }
                None if rest == "unblock" => {
                    storage::exec_durable("DROP TABLE IF EXISTS test_block", &[])
                        .map(drop)
                        .map_err(err)
                }
                None => Err("unknown control".into()),
            },
            ("kv", None) if blocked(&path) => {
                return http::respond(o, 503, "text/plain", b"blocked by the test");
            }
            ("kv", None) => {
                slow_down(&path);
                return kv::mapped::handle(r, o);
            }
            ("directory", _) => return directory::handler::handle(r, o),
            ("driver", Some(cmd)) => match cmd {
                "born" => born(),
                "set-up" => Admin::new("kv", "users").setup(1).map(drop).map_err(err),
                "split" => split_under_writes(),
                "start-merge" => start_merge(),
                "await-merged" => await_merged(),
                "setup-shape" => setup_shape(),
                "start-split" => start_split(),
                "await-split" => await_split(),
                "two" => two(),
                "closed" => closed(),
                "after-restart" => after_restart(),
                "ttl" => ttl(),
                "restore-both" => restore_both(),
                "held-check" => held_check(),
                "held-repair" => held_repair(),
                "after-repair" => after_repair(),
                "move-back" => move_back(),
                cmd if cmd.starts_with("accept/") => accept(&cmd[7..]),
                cmd if cmd.starts_with("store/") => {
                    let (status, body) = match store_put(&cmd[6..]) {
                        Ok(body) => (200, body),
                        Err(e) => (500, format!("error: {e}")),
                    };
                    return http::respond(o, status, "text/plain", body.as_bytes());
                }
                cmd if cmd.starts_with("drop/") => drop_aside(&cmd[5..]),
                cmd if cmd.starts_with("delete/") => Client::on_map("kv", "users")
                    .delete(&cmd[7..])
                    .map_err(err)
                    .and_then(|was| expect(was, true)),
                cmd if cmd.starts_with("kept/") => {
                    let (status, body) = match kept_during_copy(&cmd[5..]) {
                        Ok(body) => (200, body),
                        Err(e) => (500, format!("error: {e}")),
                    };
                    return http::respond(o, status, "text/plain", body.as_bytes());
                }
                // `to/<actor of kv>/<METHOD>/<op>`: a call of the map's protocol
                // to that very actor, its status and its body in hex.
                cmd if cmd.starts_with("to/") => {
                    let mut parts = cmd[3..].splitn(3, '/');
                    let mut part = || parts.next().unwrap_or_default().to_owned();
                    let (actor, method, op) = (part(), part(), part());
                    let path = format!("/wasmkeep-shard/v1/{op}");
                    let (status, body): (u16, String) =
                        match call(&format!("kv/{actor}"), &method, &path) {
                            Ok(r) => (
                                r.status,
                                r.body.iter().map(|b| format!("{b:02x}")).collect(),
                            ),
                            Err(e) => (503, hex_of(&e)),
                        };
                    let said = format!("{status} {body}");
                    return http::respond(o, 200, "text/plain", said.as_bytes());
                }
                "answered-during-split" => answered_during_split(),
                "hint-through-node" => hint_through_node(),
                _ => Err("unknown command".into()),
            },
            _ => Err("not found".into()),
        };
        match result {
            Ok(()) => http::respond(o, 200, "text/plain", b"ok"),
            Err(e) => http::respond(o, 500, "text/plain", format!("error: {e}").as_bytes()),
        }
    }
}

wasmkeep_sdk::export!(Guest);

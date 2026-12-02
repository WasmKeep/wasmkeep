//! Test app for ADR 0049, K1: the key-value store on a map, its shards'
//! check and the routed client, on a real node. Splits are not built yet:
//! the `/test/` controls stand in for a finished one (they write the rows
//! the protocol would, in the protocol's order), and are only in this guest.
use wasmkeep_sdk::directory::{self, Change, Entry, Map};
use wasmkeep_sdk::kv::{self, Client, Error, Route};
use wasmkeep_sdk::shard::{self, Admin};
use wasmkeep_sdk::{Actor, actors, http, params, storage};

struct Guest;

fn err(e: impl std::fmt::Debug) -> String {
    format!("{e:?}")
}

impl Actor for Guest {
    fn on_init() -> Result<(), String> {
        match actors::self_address().class.as_str() {
            "directory" => directory::handler::init().map_err(err),
            "kv" => kv::mapped::init().map_err(err),
            _ => Ok(()),
        }
    }
    fn on_alarm() -> Result<(), String> {
        if actors::self_address().class == "kv" {
            kv::mapped::on_alarm().map_err(err)?;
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
    expect(admin.setup(1), Ok::<u64, shard::Error>(1))?;
    if !matches!(admin.setup(4), Err(shard::Error::NotBuilt(_))) {
        return Err("setup(4) must say a split is needed".into());
    }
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
    expect(shape.get("user:42").map_err(err)?.map(|e| e.value), Some(b"Ada"))?;
    for route in [
        Route::Directory,
        Route::Snapshot(one_entry_map()),
        Route::Shape(1),
    ] {
        let c = map_client(route);
        expect(
            c.get("user:42").map_err(err)?.map(|e| e.version),
            Some(v),
        )?;
    }
    // A compare-and-set conflict is a conflict, not a refusal to retry.
    expect(
        shape.compare_and_set("user:42", Some(v + 100), b"x"),
        Err::<u64, Error>(Error::Conflict),
    )?;
    let v2 = shape
        .compare_and_set("user:42", Some(v), b"Ada L.")
        .map_err(err)?;
    expect(shape.delete_if("user:42", v), Err::<bool, Error>(Error::Conflict))?;
    expect(shape.list("user:", None, 10).map_err(err)?, vec![b"user:42".to_vec()])?;
    expect(shape.delete_if("user:42", v2), Ok::<bool, Error>(true))?;
    expect(shape.get("user:42"), Ok::<Option<kv::Entry>, Error>(None))?;
    Ok(())
}

/// What a finished split of `[2^63, 2^64)` from shard 0 to shard 1 leaves,
/// written in the protocol's order: the source's fence, the directory, the
/// target's activation.
fn fixture_split() -> Result<(), String> {
    for (address, path) in [
        ("kv/users.0", "/test/ranges/2/0,8000000000000000,serving"),
        ("kv/users", "/test/split"),
        ("kv/users.1", "/test/ranges/2/8000000000000000,max,serving"),
    ] {
        let r = call(address, "POST", path)?;
        expect(r.status, 200)?;
    }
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
    expect(ask(1, &hi)?, "closed 50")?;
    let c = map_client(Route::Shape(2)).retry_for(300);
    expect(c.get(&hi), Err::<Option<kv::Entry>, Error>(Error::Closed))?;
    expect(c.put(&hi, b"x"), Err::<u64, Error>(Error::Closed))?;
    expect(c.list("k", None, 10), Err::<Vec<Vec<u8>>, Error>(Error::Closed))?;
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

/// A fixture on a shard: replaces its ranges and its map version.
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

impl http::Guest for Guest {
    fn handle(r: http::IncomingRequest, o: http::ResponseOutparam) {
        let path = r.path_with_query().unwrap_or_default();
        let a = actors::self_address();
        let result = match (a.class.as_str(), path.strip_prefix("/test/")) {
            ("kv", Some(rest)) => match rest.strip_prefix("ranges/") {
                Some(spec) => set_ranges(spec),
                None if rest == "split" => directory::Client::new("directory/shard:users")
                    .change(&Change::Split {
                        lo: 0,
                        at: HALF,
                        target: "kv/users.1".into(),
                        meta: vec![],
                        expect: 1,
                        op: "fixture-split".into(),
                    })
                    .map(drop)
                    .map_err(err),
                None => Err("unknown control".into()),
            },
            ("kv", None) => return kv::mapped::handle(r, o),
            ("directory", _) => return directory::handler::handle(r, o),
            ("driver", Some(cmd)) => match cmd {
                "born" => born(),
                "fixture-split" => fixture_split(),
                "two" => two(),
                "closed" => closed(),
                "after-restart" => after_restart(),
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

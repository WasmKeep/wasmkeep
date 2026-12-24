//! Every answer of a map of two shards that a caller reads and that changes nothing,
//! read by the decoders of the SDK that this guest is built with.
use wasmkeep_sdk::kv::Client;
use wasmkeep_sdk::shard::Admin;
use wasmkeep_sdk::{Actor, http};

struct Caller;
impl Actor for Caller {}

fn reads() -> Result<(), String> {
    fn err(what: &str) -> impl Fn(wasmkeep_sdk::shard::Error) -> String {
        move |e| format!("{what}: {e:?}")
    }
    let admin = Admin::new("kv", "users");
    let same = |what: &str, got: usize, want: usize| {
        if got == want {
            Ok(())
        } else {
            Err(format!("{what}: {got}, not {want}"))
        }
    };
    // Set up already: it asks for nothing more.
    same("setup", admin.setup(1).map_err(err("setup"))? as usize, 2)?;
    same(
        "entries",
        admin.entries().map_err(err("entries"))?.entries.len(),
        2,
    )?;
    let source = admin.source().map_err(err("source"))?;
    same("last ended", source.keeper.last_ended as usize, 1)?;
    same(
        "summary",
        admin.summary().map_err(err("summary"))?.map.entries.len(),
        2,
    )?;
    same("sizes", admin.sizes().map_err(err("sizes"))?.len(), 2)?;
    admin.policy().map_err(err("policy"))?;
    admin.status().map_err(err("status"))?;
    let report = admin.check(Some(1)).map_err(err("check"))?;
    if !report.clean() {
        let lines: Vec<_> = report.lines.iter().map(ToString::to_string).collect();
        return Err(format!("check: {}", lines.join("; ")));
    }
    let kv = Client::on_map("kv", "users");
    kv.put("from the caller", b"v")
        .map_err(|e| format!("put: {e:?}"))?;
    let got = kv
        .get("from the caller")
        .map_err(|e| format!("get: {e:?}"))?;
    same("get", got.map_or(0, |e| e.value.len()), 1)?;
    kv.list("", None, 1_000)
        .map_err(|e| format!("list: {e:?}"))?;
    Ok(())
}

impl http::Guest for Caller {
    fn handle(_: http::IncomingRequest, out: http::ResponseOutparam) {
        match reads() {
            Ok(()) => http::respond(out, 200, "text/plain", b"ok"),
            Err(e) => http::respond(out, 500, "text/plain", e.as_bytes()),
        }
    }
}
wasmkeep_sdk::export!(Caller);

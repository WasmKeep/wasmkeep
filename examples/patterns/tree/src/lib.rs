//! The node of an aggregation tree, as each release has it (`tree.wasm`): deploy it
//! as the class of the leaves and again as the class of the sums. It runs no code of
//! an app. Its settings are configuration (`config` in `wasmkeep.toml`):
//!
//! - `FLUSH_EVERY_MS`: how long a node gathers before it sends up, 200 to 60000
//!   (default 2000);
//! - `LEAF_CLASS`, `SUM_CLASS`, `DIRECTORY_CLASS`: the names of the three classes, if
//!   they are not `leaf`, `sum` and `directory`. The same for both classes, and in the
//!   app's client.
use wasmkeep_sdk::aggregate::{Config, node};
use wasmkeep_sdk::http::{Guest, IncomingRequest, ResponseOutparam, respond};
use wasmkeep_sdk::{Actor, actors, env, export};

struct Tree;

/// The settings, or which one is wrong. Read at each event: a deploy that changes
/// only configuration does not run `on_init` again.
fn config() -> Result<Config, String> {
    let mut config = Config::new();
    for (name, class) in [
        ("LEAF_CLASS", &mut config.leaf_class),
        ("SUM_CLASS", &mut config.sum_class),
        ("DIRECTORY_CLASS", &mut config.directory_class),
    ] {
        if let Some(set) = env::get(name) {
            *class = set;
        }
    }
    if let Some(ms) = env::get("FLUSH_EVERY_MS") {
        config.flush_every_ms = ms
            .parse()
            .ok()
            .filter(|ms| (200..=60_000).contains(ms))
            .ok_or("FLUSH_EVERY_MS must be a number from 200 to 60000")?;
    }
    let (leaf, sum) = (&config.leaf_class, &config.sum_class);
    if leaf == sum || [leaf, sum].contains(&&config.directory_class) {
        return Err("LEAF_CLASS, SUM_CLASS and DIRECTORY_CLASS must be three classes".into());
    }
    let own = actors::self_address().class;
    if ![leaf, sum].contains(&&own) {
        return Err(format!(
            "this class is {own}, and the tree's are {leaf} and {sum}: set LEAF_CLASS and SUM_CLASS"
        ));
    }
    Ok(config)
}

impl Actor for Tree {
    fn on_init() -> Result<(), String> {
        node::init().map_err(|e| e.to_string())
    }
    fn on_alarm() -> Result<(), String> {
        node::on_alarm(&config()?).map_err(|e| e.to_string())
    }
}

impl Guest for Tree {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        match config() {
            Ok(config) => node::handle(&config, request, out),
            Err(why) => {
                eprintln!("aggregate: {why}");
                respond(out, 500, "text/plain; charset=utf-8", why.as_bytes());
            }
        }
    }
}

export!(Tree);

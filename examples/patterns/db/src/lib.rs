//! A database kept by one actor, as each release has it (`db.wasm`): deploy it as the class
//! `db`, or under any other name. It runs no code of an app: the schema comes from the app's
//! client (`migrations`). Its settings are configuration (`config` in `wasmkeep.toml`):
//!
//! - `CALLERS`: who may use it, with commas: `front` (the app's front, not a class of that
//!   name), a class of the app (`worker`), or one actor (`worker/main`; `{name}` stands for the database's own name). Everybody in the
//!   app, if it is not set;
//! - `MIGRATORS`: who of them may bring migrations (default: all of them);
//! - `MAX_REQUEST_BYTES`, `MAX_STATEMENTS`, `MAX_SQL_BYTES`, `MAX_PARAMS`,
//!   `MAX_RESPONSE_BYTES`: the limits of one request.
use wasmkeep_sdk::db::{self, Limits};
use wasmkeep_sdk::http::{Guest, IncomingRequest, ResponseOutparam, respond};
use wasmkeep_sdk::{Actor, Caller, actors, caller, env, export};

struct Database;

fn limits() -> Result<Limits, String> {
    let mut limits = Limits::default();
    for (name, limit) in [
        ("MAX_REQUEST_BYTES", &mut limits.max_request_bytes),
        ("MAX_STATEMENTS", &mut limits.max_statements),
        ("MAX_SQL_BYTES", &mut limits.max_sql_bytes),
        ("MAX_PARAMS", &mut limits.max_params),
        ("MAX_RESPONSE_BYTES", &mut limits.max_response_bytes),
    ] {
        if let Some(set) = env::get(name) {
            let n = set.parse().ok().filter(|n| *n > 0);
            *limit = n.ok_or_else(|| format!("{name} must be a number above 0"))?;
        }
    }
    Ok(limits)
}

/// Whether the setting `name` lists `who`.
fn listed(name: &str, who: &Caller) -> Result<bool, String> {
    let Some(list) = env::get(name) else {
        return Ok(true);
    };
    let own = actors::self_address();
    let mut found = false;
    for entry in list.split(',').map(str::trim) {
        let (class, actor) = match entry.split_once('/') {
            Some((class, actor)) => (class, Some(actor.replace("{name}", &own.name))),
            None => (entry, None),
        };
        if class.is_empty() || actor.as_deref() == Some("") {
            return Err(format!(
                "{name} lists `front`, classes and actors (`class/name`), with commas"
            ));
        }
        found |= match who {
            Caller::Front => entry == "front",
            Caller::Actor(who) => {
                // `front` is the app's front, never a class of that name.
                entry != "front"
                    && who.class == class
                    && actor.is_none_or(|actor| actor == who.name)
            }
            _ => false,
        };
    }
    Ok(found)
}

impl Actor for Database {}

impl Guest for Database {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let who = caller(&request);
        let told = limits()
            .and_then(|limits| Ok((limits, listed("CALLERS", &who)?, listed("MIGRATORS", &who)?)));
        match told {
            Ok((limits, may, may_migrate)) => {
                // Of this app, whatever `CALLERS` says or does not.
                let own = format!("{}/", actors::self_address().tenant);
                let allow = |caller: &str| may && caller.starts_with(&own);
                db::handle_migrating(&limits, request, out, allow, |_| may_migrate);
            }
            Err(why) => {
                eprintln!("database: {why}");
                respond(out, 500, "text/plain; charset=utf-8", why.as_bytes());
            }
        }
    }
}

export!(Database);

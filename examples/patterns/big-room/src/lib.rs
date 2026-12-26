//! The classes of a big room, as each release has them (`big-room.wasm`): deploy it as
//! `room`, `pusher`, `edge` and `relay`, beside `directory.wasm`. It runs no code of an
//! app: who may join or publish is decided in the app's front. Its settings are
//! configuration (`config` in `wasmkeep.toml`), the same file for all four:
//!
//! - `CONFIRM`: `true` to broadcast a message only once it is durable (default `false`);
//! - `CAPACITY`: sockets an edge, 1 to 500 (default 500);
//! - `HYSTERESIS_MS`: how long an edge stays empty before the room does without it, and
//!   the least time between two changes (default 60000);
//! - `DIRECTORY`: the room's map, with `{name}` for the room's name (default
//!   `directory/bg:{name}`), as the front gives it to `join`;
//! - `EDGES`: a fixed list, `edge/a,edge/b` (`{name}` as above), instead of a room that
//!   grows;
//! - `ROOM_CLASS`, `PUSHER_CLASS`, `EDGE_CLASS`, `RELAY_CLASS`: the classes' names, if they
//!   are not those above.
//!
//! `GET /stats` of the pusher, for the app's front and actors: how many edges and relays
//! there are, which change is under way, and the settings in force: a name that nobody
//! knows (`CAPACTIY`) changes nothing there.
use std::cell::{Cell, RefCell};

use wasmkeep_sdk::broadcast::{
    EdgeActor, Position, RelayActor, Round, ScaleHost, ScaleKind, Scaling, handler, pusher,
};
use wasmkeep_sdk::http::{Guest, IncomingRequest, Method, ResponseOutparam, respond};
use wasmkeep_sdk::{Actor, Caller, Message, actors, caller, env, export};

struct BigRoom;

thread_local! {
    static ROUND: RefCell<Option<Round>> = const { RefCell::new(None) };
    /// Whether this instance has seen that its tables are there.
    static READY: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone, Copy)]
enum Role {
    Room,
    Pusher,
    Edge,
    Relay,
}

struct Config {
    role: Role,
    confirm: bool,
    capacity: u64,
    hysteresis_ms: u64,
    directory: String,
    edges: Vec<String>,
    room: String,
    pusher: String,
    edge: String,
    relay: String,
}

/// The settings, or which one is wrong. Read at each event: a deploy that changes only
/// configuration does not run `on_init` again.
fn config() -> Result<Config, String> {
    let or = |name: &str, default: &str| env::get(name).unwrap_or_else(|| default.into());
    let number = |name: &str, default: u64, least: u64, most: u64| {
        let Some(set) = env::get(name) else {
            return Ok(default);
        };
        let n = set.parse().ok().filter(|n| (least..=most).contains(n));
        n.ok_or_else(|| format!("{name} must be a number from {least} to {most}"))
    };
    let own = actors::self_address();
    let [room, pusher, edge, relay] = [
        or("ROOM_CLASS", "room"),
        or("PUSHER_CLASS", "pusher"),
        or("EDGE_CLASS", "edge"),
        or("RELAY_CLASS", "relay"),
    ];
    let roles = [Role::Room, Role::Pusher, Role::Edge, Role::Relay];
    let classes = [&room, &pusher, &edge, &relay];
    if (1..4).any(|i| classes[..i].contains(&classes[i])) {
        return Err(
            "ROOM_CLASS, PUSHER_CLASS, EDGE_CLASS and RELAY_CLASS must be four classes".into(),
        );
    }
    let Some(role) = classes.iter().position(|class| **class == own.class) else {
        return Err(format!(
            "this class is {}, and the room's are {room}, {pusher}, {edge} and {relay}: \
             set ROOM_CLASS, PUSHER_CLASS, EDGE_CLASS or RELAY_CLASS",
            own.class
        ));
    };
    Ok(Config {
        role: roles[role],
        confirm: match or("CONFIRM", "false").as_str() {
            "true" => true,
            "false" => false,
            _ => return Err("CONFIRM must be true or false".into()),
        },
        capacity: number("CAPACITY", 500, 1, 500)?,
        hysteresis_ms: number("HYSTERESIS_MS", 60_000, 0, 86_400_000)?,
        directory: {
            let pattern = or("DIRECTORY", "directory/bg:{name}");
            if !pattern.contains("{name}") {
                // Every room would go by the one map, and end the others' edges.
                return Err("DIRECTORY must have {name} in it: each room has its own map".into());
            }
            pattern.replace("{name}", &own.name)
        },
        edges: match env::get("EDGES") {
            None => Vec::new(),
            Some(list) => {
                let names = list.split(',').map(str::trim);
                let edges: Vec<String> = names.map(|e| e.replace("{name}", &own.name)).collect();
                let whole = |e: &String| {
                    let parts = e.split_once('/');
                    parts.is_some_and(|(class, name)| class == edge && !name.is_empty())
                };
                if !edges.iter().all(whole) {
                    return Err(format!(
                        "EDGES must be a list like `{edge}/a,{edge}/b`; leave it out for a room that grows"
                    ));
                }
                edges
            }
        },
        room,
        pusher,
        edge,
        relay,
    })
}

/// [`config`], and the tables of its role. Not in `on_init`: with a wrong setting it could
/// only fail there, without a word to who asks, or leave them out for good.
fn ready() -> Result<Config, String> {
    let config = config()?;
    if !READY.get() {
        match config.role {
            Role::Room => {
                let kept = handler::kept_confirm()?;
                handler::init(config.confirm)?;
                if kept && !config.confirm {
                    eprintln!(
                        "big room: until now this room broadcast a message only once it was durable; \
                         CONFIRM is not `true` in its configuration, so it no longer does"
                    );
                }
            }
            Role::Edge => EdgeActor::on_init()?,
            Role::Pusher | Role::Relay => {}
        }
        READY.set(true);
    }
    Ok(config)
}

impl Config {
    fn host(&self) -> ScaleHost {
        let own = actors::self_address();
        ScaleHost {
            directory: self.directory.clone(),
            room: format!("{}/{}/{}", own.tenant, own.class, own.name),
            capacity: self.capacity,
            head: Position { e: 0, n: 0 },
        }
    }

    /// The pusher's round.
    fn push(&self) -> Result<(), String> {
        pusher::handler::room_class(&self.room);
        ROUND.with_borrow_mut(|round| {
            if round.is_none() {
                let edges: Vec<_> = self.edges.iter().map(String::as_str).collect();
                *round = Some(Round::new(&edges)?);
            }
            let Some(round) = round else { return Ok(()) };
            if !self.edges.is_empty() {
                return pusher::handler::round(round);
            }
            let prefix = format!("{}/{}", self.edge, actors::self_address().name);
            let mut scale = Scaling::new(self.host(), prefix, self.capacity)?
                .with_hysteresis(self.hysteresis_ms)
                .with_relay_class(&self.relay);
            pusher::handler::scaling(&mut scale, round)
        })
    }

    fn stats(&self) -> Result<String, String> {
        let state = if self.edges.is_empty() {
            self.host().peek()?
        } else {
            Default::default()
        };
        let edges = state.children.len().max(self.edges.len());
        let changes = match state.op.map(|op| op.kind) {
            None => "null",
            Some(ScaleKind::Boot) => r#""boot""#,
            Some(ScaleKind::Split) => r#""split""#,
            Some(ScaleKind::Merge) => r#""merge""#,
        };
        let relays = state.relays.len();
        let settings = format!(
            r#"{{"capacity":{},"hysteresisMs":{},"confirm":{},"directory":{},"fixedEdges":{}}}"#,
            self.capacity,
            self.hysteresis_ms,
            self.confirm,
            quoted(&self.directory),
            self.edges.len()
        );
        Ok(format!(
            r#"{{"edges":{edges},"relays":{relays},"changing":{changes},"settings":{settings}}}"#
        ))
    }
}

/// A JSON text.
fn quoted(s: &str) -> String {
    let mut out = String::from('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            c if c < ' ' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

impl Actor for BigRoom {
    fn on_alarm() -> Result<(), String> {
        let config = ready()?;
        match config.role {
            Role::Pusher => config.push(),
            _ => Ok(()),
        }
    }
    fn on_websocket_open(id: u64, path: String) -> Result<(), String> {
        match ready()?.role {
            Role::Edge => EdgeActor::on_websocket_open(id, path),
            _ => Err("this actor takes no WebSockets".into()),
        }
    }
    fn on_websocket_message(id: u64, message: Message) {
        EdgeActor::on_websocket_message(id, message);
    }
    fn on_websocket_close(id: u64, code: u16, reason: String) {
        EdgeActor::on_websocket_close(id, code, reason);
    }
}

impl Guest for BigRoom {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let config = match ready() {
            Ok(config) => config,
            Err(why) => {
                eprintln!("big room: {why}");
                return respond(out, 500, "text/plain; charset=utf-8", why.as_bytes());
            }
        };
        match config.role {
            Role::Room => {
                handler::confirm(config.confirm);
                handler::pusher_class(&config.pusher);
                handler::handle(request, out);
            }
            Role::Edge => EdgeActor::handle(request, out),
            Role::Relay => RelayActor::handle(request, out),
            Role::Pusher => {
                let stats = matches!(request.method(), Method::Get)
                    && request.path_with_query().as_deref() == Some("/stats")
                    && !matches!(caller(&request), Caller::Outside);
                if !stats {
                    return pusher::handler::handle_at(request, out, |point| {
                        if config.edges.is_empty() {
                            config.host().edges_at(point)
                        } else {
                            Ok(config.edges.clone())
                        }
                    });
                }
                match config.stats() {
                    Ok(stats) => respond(out, 200, "application/json", stats.as_bytes()),
                    Err(why) => respond(out, 500, "text/plain", why.as_bytes()),
                }
            }
        }
    }
}

export!(BigRoom);

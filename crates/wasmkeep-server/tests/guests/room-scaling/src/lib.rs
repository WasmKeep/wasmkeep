use wasmkeep_sdk::{
    Actor, actors,
    broadcast::{
        EdgeActor, Position, RelayActor, Round, ScaleHost, ScaleIo, Scaling, handler, pusher,
    },
    directory::Directory,
    http,
};
thread_local! {static ROUND:std::cell::RefCell<Round>=std::cell::RefCell::new(Round::default());}
/// The quiet room's idle alarm (room_cluster).
const QUIET_IDLE_MS: u64 = 3000;
/// room_scaling: the pusher's hysteresis as the test set it (`/test-hysteresis`), so a
/// test holds a merge for as long as it needs and then releases it, rather than
/// racing a timer.
fn hysteresis_override() -> Option<u64> {
    let rows =
        wasmkeep_sdk::storage::query("SELECT CAST(ms AS TEXT) FROM test_hysteresis", &[]).ok()?;
    rows.values.first()?[0].as_str()?.parse().ok()
}
struct Guest;
impl Actor for Guest {
    fn on_init() -> Result<(), String> {
        match actors::self_address().class.as_str() {
            "directory" => Directory::on_init(),
            "edge" => EdgeActor::on_init(),
            "relay" => RelayActor::on_init(),
            "pusher" => Ok(()),
            _ => handler::init(actors::self_address().name == "confirmed"),
        }
    }
    /// The pusher runs the rounds and scaling (ADR 0040, section 13); the
    /// room's alarm, if a 0.6.0 one is left, does nothing.
    fn on_alarm() -> Result<(), String> {
        let a = actors::self_address();
        if a.class != "pusher" {
            return Ok(());
        }
        if BORN.get() == 0 {
            BORN.set(wasmkeep_sdk::now_ms());
        }
        ALARMS.set(ALARMS.get() + 1);
        let mut scale = Scaling::new(
            ScaleHost {
                directory: format!("directory/bg:{}", a.name),
                room: format!("{}/{}/{}", a.tenant, a.class, a.name),
                capacity: match a.name.as_str() {
                    "relays" => 2,
                    "big" => 150,
                    "small" => 15,
                    _ => 5,
                },
                head: Position { e: 0, n: 0 },
            },
            format!("edge/{}", a.name),
            match a.name.as_str() {
                "relays" => 2,
                "big" => 150,
                "small" => 15,
                _ => 5,
            },
        )?
        // R6 (room_cluster) prewarms its edges by name on the nodes it
        // names: e1, e3, e5, e7, the names four boots and splits get from
        // the room's counter. A merge also takes a number, so every later
        // edge gets a name nobody prewarmed and wakes on the room's node.
        // With 1 s, a slow runner merges a fresh split back while its
        // clients are still reconnecting (the new edge under 30 % of its
        // capacity a second later), and the sockets miss a node. R6 is about
        // spreading and failover, not merging: the default minute. R4/R5
        // (room_scaling) prove merges with 1 s.
        .with_hysteresis(hysteresis_override().unwrap_or(
            if matches!(a.name.as_str(), "big" | "small") {
                60_000
            } else {
                1000
            },
        ));
        // room_cluster: a quiet room whose idle alarm is short enough to test.
        if a.name == "quiet" {
            pusher::handler::idle_period(QUIET_IDLE_MS);
        }
        ROUND.with_borrow_mut(|r| pusher::handler::scaling(&mut scale, r))
    }
    fn on_websocket_open(id: u64, path: String) -> Result<(), String> {
        EdgeActor::on_websocket_open(id, path)
    }
    fn on_websocket_message(id: u64, m: wasmkeep_sdk::Message) {
        EdgeActor::on_websocket_message(id, m);
    }
    fn on_websocket_close(id: u64, c: u16, r: String) {
        EdgeActor::on_websocket_close(id, c, r);
    }
}
thread_local! {
    /// The pusher tests' slow edge: how long each push waits before it is applied.
    static SLOW: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The alarms this instance ran (a pusher).
    static ALARMS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// When this instance first ran an alarm or was looked at: its name.
    static BORN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The batched pusher test's stuck operation: this edge refuses `range`.
    static REFUSE_RANGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// What this edge answers to `disconnect`, instead of doing it; 0: it does it.
    static REFUSE_DISCONNECT: std::cell::Cell<u16> = const { std::cell::Cell::new(0) };
}
impl http::Guest for Guest {
    fn handle(req: http::IncomingRequest, out: http::ResponseOutparam) {
        let path = req.path_with_query().unwrap_or_default();
        // The pusher tests (room_cluster): a room event that traps, a slow
        // edge, and the pusher's children by name.
        if let Some(ms) = path.strip_prefix("/test-hysteresis?ms=") {
            let ms: u64 = ms.parse().unwrap_or(1000);
            for sql in [
                "CREATE TABLE IF NOT EXISTS test_hysteresis (ms INTEGER NOT NULL)".to_owned(),
                "DELETE FROM test_hysteresis".to_owned(),
                format!("INSERT INTO test_hysteresis VALUES ({ms})"),
            ] {
                wasmkeep_sdk::storage::query(&sql, &[]).unwrap();
            }
            http::respond(out, 200, "text/plain", b"ok");
            return;
        }
        // `alarms@instance`: the alarms this pusher instance ran, and its
        // name, the time of its first alarm or look (room_scaling: it
        // hibernates between idle rounds, so each wake is a new instance).
        if path == "/test-alarms" {
            if BORN.get() == 0 {
                BORN.set(wasmkeep_sdk::now_ms());
            }
            http::respond(
                out,
                200,
                "text/plain",
                format!("{}@{}", ALARMS.get(), BORN.get()).as_bytes(),
            );
            return;
        }
        // As the pusher: a message published, then the room asked for it.
        if path == "/test-publish-and-pull" {
            use wasmkeep_sdk::broadcast::{Client, Publish, Pulled, Source};
            let room = format!("room/{}", actors::self_address().name);
            let message = Publish {
                id: None,
                body: "m".into(),
            };
            let result = Client::new(&room)
                .publish(&[message])
                .map_err(|e| e.to_string())
                .and_then(|at| {
                    let after = Position {
                        e: at[0].e,
                        n: at[0].n - 1,
                    };
                    Pulled::new(room).pull(Some(after), 65536, false, wasmkeep_sdk::now_ms())
                });
            match result {
                Ok(p) => http::respond(
                    out,
                    200,
                    "text/plain",
                    p.messages.len().to_string().as_bytes(),
                ),
                Err(e) => http::respond(out, 500, "text/plain", e.as_bytes()),
            }
            return;
        }
        if path == "/test-trap" {
            panic!("a room event that traps");
        }
        if let Some(ms) = path.strip_prefix("/test-slow?ms=") {
            SLOW.set(ms.parse().unwrap_or(0));
            http::respond(out, 200, "text/plain", b"ok");
            return;
        }
        if let Some(on) = path.strip_prefix("/test-refuse-range?on=") {
            REFUSE_RANGE.set(on == "1");
            http::respond(out, 200, "text/plain", b"ok");
            return;
        }
        // A pusher that was put back to before its group.
        if path == "/test-forget-edges" {
            wasmkeep_sdk::storage::exec("DELETE FROM wasmkeep_room_scale", &[]).unwrap();
            http::respond(out, 200, "text/plain", b"ok");
            return;
        }
        if let Some(status) = path.strip_prefix("/test-refuse-disconnect?status=") {
            REFUSE_DISCONNECT.set(status.parse().unwrap());
            http::respond(out, 200, "text/plain", b"ok");
            return;
        }
        if path == "/wasmkeep-edge/v1/disconnect" && REFUSE_DISCONNECT.get() > 0 {
            http::respond(out, REFUSE_DISCONNECT.get(), "text/plain", b"invalid path");
            return;
        }
        if path == "/wasmkeep-edge/v1/range" && REFUSE_RANGE.get() {
            http::respond(out, 503, "text/plain", b"range refused by the test");
            return;
        }
        // The pusher's pending operation, by id ("" for none).
        if path == "/test-op" {
            let host = ScaleHost {
                directory: String::new(),
                room: String::new(),
                capacity: 5,
                head: Position { e: 0, n: 0 },
            };
            let op = host
                .load()
                .ok()
                .and_then(|s| s.op)
                .map(|o| o.id)
                .unwrap_or_default();
            http::respond(out, 200, "text/plain", op.as_bytes());
            return;
        }
        if path == "/wasmkeep-edge/v1/push" && SLOW.get() > 0 {
            std::thread::sleep(std::time::Duration::from_millis(SLOW.get()));
        }
        // A group as a 0.6.0 room left it (room_scaling): the room is the
        // controller, its own scale rows, the map's owner and the edges' room.
        if path == "/test-legacy-boot" {
            let a = actors::self_address();
            let result = (|| -> Result<(), String> {
                let mut core =
                    wasmkeep_sdk::broadcast::Core::new(wasmkeep_sdk::broadcast::Host, false);
                core.init()?;
                let mut scale = Scaling::new(
                    ScaleHost {
                        directory: format!("directory/bg:{}", a.name),
                        room: format!("{}/{}/{}", a.tenant, a.class, a.name),
                        capacity: 5,
                        head: Position { e: 0, n: 0 },
                    },
                    format!("edge/{}", a.name),
                    5,
                )?;
                let mut round = Round::default();
                for _ in 0..3 {
                    scale.run(&mut round, &mut core, wasmkeep_sdk::now_ms())?;
                }
                Ok(())
            })();
            match result {
                Ok(()) => http::respond(out, 200, "text/plain", b"ok"),
                Err(e) => http::respond(out, 500, "text/plain", e.as_bytes()),
            }
            return;
        }
        if path == "/test-owner" || path == "/test-legacy-rows" {
            let sql = if path == "/test-owner" {
                "SELECT owner FROM wasmkeep_directory_map"
            } else {
                "SELECT group_concat(name) FROM sqlite_master WHERE name IN ('wasmkeep_room_scale','wasmkeep_room_ops')"
            };
            let rows = wasmkeep_sdk::storage::query(sql, &[]).unwrap();
            let v = rows
                .values
                .first()
                .and_then(|r| r[0].as_str().map(str::to_owned))
                .unwrap_or_default();
            http::respond(out, 200, "text/plain", v.as_bytes());
            return;
        }
        if path == "/test-children" {
            let host = ScaleHost {
                directory: String::new(),
                room: String::new(),
                capacity: 5,
                head: Position { e: 0, n: 0 },
            };
            let mut names: Vec<_> = host
                .load()
                .unwrap()
                .children
                .into_iter()
                .map(|c| c.name)
                .collect();
            names.sort();
            http::respond(out, 200, "text/plain", names.join(",").as_bytes());
            return;
        }
        if matches!(
            req.path_with_query().as_deref(),
            Some("/test-scale-state" | "/test-relay-state")
        ) {
            let host = ScaleHost {
                directory: String::new(),
                room: String::new(),
                capacity: 5,
                head: Position { e: 0, n: 0 },
            };
            let state = host.load().unwrap();
            http::respond(
                out,
                200,
                "text/plain",
                if req.path_with_query().as_deref() == Some("/test-relay-state") {
                    format!(
                        "{},{},{}",
                        state.children.len(),
                        state.relays.len(),
                        u8::from(state.op.is_some())
                    )
                } else {
                    format!("{},{}", state.children.len(), u8::from(state.op.is_some()))
                }
                .as_bytes(),
            );
            return;
        }
        match actors::self_address().class.as_str() {
            "directory" => Directory::handle(req, out),
            "edge" => EdgeActor::handle(req, out),
            "relay" => RelayActor::handle(req, out),
            "pusher" => pusher::handler::handle_at(req, out, |point| {
                let a = actors::self_address();
                let host = ScaleHost {
                    directory: format!("directory/bg:{}", a.name),
                    room: String::new(),
                    capacity: 5,
                    head: Position { e: 0, n: 0 },
                };
                host.edges_at(point)
            }),
            _ => handler::handle(req, out),
        }
    }
}
wasmkeep_sdk::export!(Guest);

use wasmkeep_sdk::{
    broadcast::{Client, Position, Publish},
    directory, http, room,
};
fn query<'a>(path: &'a str, key: &str) -> Option<&'a str> {
    path.split_once('?')?
        .1
        .split('&')
        .filter_map(|p| p.split_once('='))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v)
}
struct Front;
impl http::Guest for Front {
    fn handle(req: http::IncomingRequest, out: http::ResponseOutparam) {
        // A page's routes, by the ready handler: `?name=` is who asks.
        let rooms = room::Rooms::at("/rooms/")
            .origin("https://app.example")
            .message(|text, name, room| (text != "no").then(|| format!("{name}@{room}: {text}")));
        let who = |room: &str, req: &http::IncomingRequest| {
            let path = req.path_with_query().unwrap_or_default();
            match query(&path, "name") {
                None => room::Access::SignIn,
                Some("reader") if room == "quiet" => room::Access::Read("reader".into()),
                Some("ann") if room == "quiet" => room::Access::Write("ann".into()),
                Some(_) => room::Access::Refuse,
            }
        };
        let Some((req, out)) = rooms.serve(req, out, who) else {
            return;
        };
        let path = req.path_with_query().unwrap_or_default();
        if path.starts_with("/r6/") {
            r6(&path, out);
            return;
        }
        let relays = path.starts_with("/r5/");
        let path = path.strip_prefix("/r5").unwrap_or(&path).to_owned();
        let room = Client::new(if relays { "room/relays" } else { "room/r" });
        let directory = if relays {
            "directory/bg:relays"
        } else {
            "directory/bg:r"
        };
        if path.starts_with("/join?") {
            let c = query(&path, "c").unwrap_or("client");
            let p = Position {
                e: query(&path, "e").unwrap_or("1").parse().unwrap(),
                n: query(&path, "n").unwrap_or("0").parse().unwrap(),
            };
            match room.join(directory, c, Some(p)) {
                Ok(r) => http::respond_with(out, &r),
                Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
            }
            return;
        }
        if path == "/state" {
            let r = wasmkeep_sdk::actors::call(
                if relays { "pusher/relays" } else { "pusher/r" },
                &wasmkeep_sdk::actors::Request {
                    method: "POST".into(),
                    path: if relays {
                        "/test-relay-state"
                    } else {
                        "/test-scale-state"
                    }
                    .into(),
                    headers: vec![],
                    body: vec![],
                },
            );
            // A call that fails is answered 503 with its error, not a trap.
            match r {
                Ok(r) => http::respond_with(out, &r),
                Err(e) => http::respond(out, 503, "text/plain", format!("{e:?}").as_bytes()),
            }
            return;
        }
        // room_scaling: how long a split holds off a merge (the pusher's hysteresis).
        if path.starts_with("/hysteresis?") {
            let r = wasmkeep_sdk::actors::call(
                "pusher/r",
                &wasmkeep_sdk::actors::Request {
                    method: "POST".into(),
                    path: format!(
                        "/test-hysteresis?ms={}",
                        query(&path, "ms").unwrap_or("1000")
                    ),
                    headers: vec![],
                    body: vec![],
                },
            )
            .unwrap();
            http::respond_with(out, &r);
            return;
        }
        if let Some(client) = path.strip_prefix("/disconnect?c=") {
            let done = room.disconnect(client);
            return match done.map(|d| format!("{},{}", d.closed, d.moved)) {
                Ok(s) => http::respond(out, 200, "text/plain", s.as_bytes()),
                Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
            };
        }
        let result: Result<String, String> = match path.as_str() {
            "/publish" => room
                .publish(&[Publish {
                    body: "message".into(),
                    id: None,
                }])
                .map(|p| p[0].n.to_string()),
            "/map" => directory::Client::new(directory)
                .entries()
                .map(|m| m.entries.len().to_string())
                .map_err(|e| e.to_string()),
            _ => room
                .history(
                    Some(Position {
                        e: 1,
                        n: query(&path, "n").unwrap_or("0").parse().unwrap(),
                    }),
                    2000,
                    None,
                )
                .map(|h| {
                    h.messages
                        .iter()
                        .map(|m| m.position.n.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                }),
        };
        match result {
            Ok(s) => http::respond(out, 200, "text/plain", s.as_bytes()),
            Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
        }
    }
}
wasmkeep_sdk::export_front!(Front);

// R6-only test routes: production clients use the TypeScript example's front.
fn r6(path: &str, out: http::ResponseOutparam) {
    let name = query(path, "room").unwrap_or("big");
    assert!(matches!(name, "big" | "small" | "legacy" | "quiet"));
    let room = Client::new(format!("room/{name}"));
    let directory = format!("directory/bg:{name}");
    let endpoint = path.split('?').next().unwrap();
    if endpoint == "/r6/join" {
        let p = Position {
            e: 1,
            n: query(path, "n").unwrap_or("0").parse().unwrap(),
        };
        match room.join(&directory, query(path, "c").unwrap(), Some(p)) {
            Ok(r) => http::respond_with(out, &r),
            Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
        }
        return;
    }
    // The pusher tests: wake the pusher where this front runs, trap the
    // room, slow an edge down, list the pusher's children.
    let call = |to: String, path: String| {
        wasmkeep_sdk::actors::call(
            &to,
            &wasmkeep_sdk::actors::Request {
                method: "POST".into(),
                path,
                headers: vec![],
                body: vec![],
            },
        )
        .map_err(|e| format!("{e:?}"))
        .and_then(|r| {
            let body = String::from_utf8_lossy(&r.body).into_owned();
            if r.status == 200 {
                Ok(body)
            } else {
                Err(format!("{}: {body}", r.status))
            }
        })
    };
    // A page that says the cursor is of another epoch, or that numbers
    // were lost: refused as a conflict, for the client to read from the
    // start (503 would be retried).
    if endpoint == "/r6/history" {
        let from = Position {
            e: 1,
            n: query(path, "n").unwrap().parse().unwrap(),
        };
        return match room.history(Some(from), 2000, None) {
            Ok(h) if h.reset.is_some() => http::respond(
                out,
                409,
                "text/plain",
                b"reset: the cursor is of another epoch",
            ),
            Ok(h) if h.lost.is_some() => http::respond(
                out,
                409,
                "text/plain",
                b"lost: numbers after the cursor are gone",
            ),
            Ok(h) => {
                let ns = h
                    .messages
                    .iter()
                    .map(|m| m.position.n.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                http::respond(out, 200, "text/plain", ns.as_bytes())
            }
            Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
        };
    }
    let result: Result<String, String> = match endpoint {
        "/r6/warm-pusher" => call(format!("pusher/{name}"), "/wasmkeep-pusher/v1/poke".into()),
        "/r6/trap" => call(format!("room/{name}"), "/test-trap".into()),
        "/r6/slow" => call(
            format!("edge/{name}.e{}", query(path, "edge").unwrap()),
            format!("/test-slow?ms={}", query(path, "ms").unwrap()),
        ),
        "/r6/children" => call(format!("pusher/{name}"), "/test-children".into()),
        "/r6/op" => call(format!("pusher/{name}"), "/test-op".into()),
        "/r6/alarms" => call(format!("pusher/{name}"), "/test-alarms".into()),
        // How long the scale pass waits (its hysteresis), kept by the pusher.
        "/r6/hysteresis" => call(
            format!("pusher/{name}"),
            format!("/test-hysteresis?ms={}", query(path, "ms").unwrap()),
        ),
        "/r6/refuse-range" => call(
            format!("edge/{name}.e{}", query(path, "edge").unwrap()),
            format!("/test-refuse-range?on={}", query(path, "on").unwrap()),
        ),
        "/r6/refuse-disconnect" => call(
            format!("edge/{name}.e{}", query(path, "edge").unwrap()),
            format!(
                "/test-refuse-disconnect?status={}",
                query(path, "status").unwrap()
            ),
        ),
        "/r6/forget-edges" => call(format!("pusher/{name}"), "/test-forget-edges".into()),
        // Past the pusher.
        "/r6/disconnect-at-edge" => call(
            query(path, "edge").unwrap().into(),
            "/wasmkeep-edge/v1/disconnect".into(),
        ),
        "/r6/disconnect" => room
            .disconnect(query(path, "c").unwrap())
            .map(|d| format!("{},{}", d.closed, d.moved)),
        // A publish whose poke is lost: the room numbers it, nobody pokes.
        "/r6/publish-unpoked" => {
            let body = b"unpoked";
            let mut wire = vec![];
            wire.extend_from_slice(&1u64.to_be_bytes());
            wire.extend_from_slice(&0u64.to_be_bytes());
            wire.extend_from_slice(&(body.len() as u32).to_be_bytes());
            wire.extend_from_slice(body);
            wasmkeep_sdk::actors::call(
                &format!("room/{name}"),
                &wasmkeep_sdk::actors::Request {
                    method: "POST".into(),
                    path: "/wasmkeep-room/v1/publish".into(),
                    headers: vec![],
                    body: wire,
                },
            )
            .map_err(|e| format!("{e:?}"))
            .and_then(|r| {
                // count (1), then the position: e, n.
                if r.status == 200 && r.body.len() >= 24 {
                    Ok(u64::from_be_bytes(r.body[16..24].try_into().unwrap()).to_string())
                } else {
                    Err(format!("publish answered {}", r.status))
                }
            })
        }
        "/r6/legacy-boot" => call(format!("room/{name}"), "/test-legacy-boot".into()),
        "/r6/legacy-rows" => call(format!("room/{name}"), "/test-legacy-rows".into()),
        "/r6/owner" => call(format!("directory/bg:{name}"), "/test-owner".into()),
        "/r6/warm" => wasmkeep_sdk::actors::call(
            &format!("edge/{name}.e{}", query(path, "edge").unwrap()),
            &wasmkeep_sdk::actors::Request {
                method: "GET".into(),
                path: "/warm".into(),
                headers: vec![],
                body: vec![],
            },
        )
        .map(|_| "ok".into())
        .map_err(|e| format!("{e:?}")),
        "/r6/publish" => room
            .publish(&[Publish {
                body: if query(path, "large").is_some() {
                    "x".repeat(16000)
                } else {
                    "message".into()
                },
                id: query(path, "id").map(str::to_owned),
            }])
            .map(|p| p[0].n.to_string()),
        "/r6/map" => directory::Client::new(&directory)
            .entries()
            .map(|m| {
                m.entries
                    .iter()
                    .map(|e| e.target.clone())
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .map_err(|e| e.to_string()),
        _ => Err("unknown R6 route".into()),
    };
    match result {
        Ok(s) => http::respond(out, 200, "text/plain", s.as_bytes()),
        Err(e) => http::respond(out, 503, "text/plain", e.as_bytes()),
    }
}

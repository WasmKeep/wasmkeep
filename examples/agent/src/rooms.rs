//! Read-only rooms for the local demo. Check a session before sharing it.
#![cfg(target_arch = "wasm32")] // Its exports are names that no native linker takes.

use wasmkeep_sdk::{http, room};

struct Front;

impl http::Guest for Front {
    fn handle(req: http::IncomingRequest, out: http::ResponseOutparam) {
        let rooms = room::Rooms::at("/rooms/");
        if let Some((_, out)) = rooms.serve(req, out, |_, _| room::Access::Read("reader".into())) {
            http::respond(out, 404, "text/plain", b"join /rooms/<answer>/join");
        }
    }
}

wasmkeep_sdk::export_front!(Front);

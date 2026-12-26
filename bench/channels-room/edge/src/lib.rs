//! The SDK's edge of a big room, and one route of the bench's own: `POST /bench/revoke`
//! from the front closes every connection of one user (the `c` of the join's path) with
//! 4403, as an app revokes a grant (ADR 0050, section 3). Who is on which connection is
//! kept in a table, so an edge that woke still knows.
use wasmkeep_sdk::broadcast::EdgeActor;
use wasmkeep_sdk::http::{Guest, IncomingRequest, Method, ResponseOutparam, read_body, respond};
use wasmkeep_sdk::{Actor, Caller, Message, caller, export, params, storage, websockets};

const REVOKED: u16 = 4403;

struct Edge;

/// Closes the connections of `user` that are open: how many.
fn revoke(user: &str) -> Result<usize, String> {
    let open = websockets::connections();
    let rows = storage::query("SELECT conn FROM bench_users WHERE user=?1", &params![user]);
    let mut closed = 0;
    for row in rows.map_err(|e| e.to_string())?.values {
        let id = row[0].as_str().and_then(|id| id.parse().ok());
        if let Some(id) = id.filter(|id| open.contains(id)) {
            websockets::close(id, REVOKED, "revoked");
            closed += 1;
        }
    }
    storage::exec("DELETE FROM bench_users WHERE user=?1", &params![user])
        .map_err(|e| e.to_string())?;
    Ok(closed)
}

impl Actor for Edge {
    fn on_init() -> Result<(), String> {
        EdgeActor::on_init()?;
        let table =
            "CREATE TABLE IF NOT EXISTS bench_users(conn TEXT PRIMARY KEY, user TEXT NOT NULL)";
        storage::exec(table, &[]).map_err(|e| e.to_string())?;
        Ok(())
    }
    fn on_websocket_open(id: u64, path: String) -> Result<(), String> {
        // A user's name is letters, digits, `_` and `-`: nothing to decode.
        let (_, query) = path.split_once('?').unwrap_or_default();
        let user = query.split('&').find_map(|pair| pair.strip_prefix("c="));
        let user = user.map(str::to_owned);
        EdgeActor::on_websocket_open(id, path)?;
        if let Some(user) = user {
            // An id is not given twice while the edge lives. A row that is left (an edge
            // that moved) is passed over: its connection is not open.
            let sql = "INSERT OR REPLACE INTO bench_users(conn, user) VALUES(?1, ?2)";
            storage::exec(sql, &params![id.to_string(), user]).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    fn on_websocket_message(id: u64, message: Message) {
        EdgeActor::on_websocket_message(id, message);
    }
    fn on_websocket_close(id: u64, code: u16, reason: String) {
        let sql = "DELETE FROM bench_users WHERE conn=?1";
        if let Err(e) = storage::exec(sql, &params![id.to_string()]) {
            eprintln!("channels-room edge: {e}");
        }
        EdgeActor::on_websocket_close(id, code, reason);
    }
}

impl Guest for Edge {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        if request.path_with_query().as_deref() != Some("/bench/revoke") {
            return EdgeActor::handle(request, out);
        }
        let text = |out, status, text: &str| respond(out, status, "text/plain", text.as_bytes());
        if !matches!(caller(&request), Caller::Front) {
            return text(out, 403, "the front only\n");
        }
        if !matches!(request.method(), Method::Post) {
            return text(out, 405, "POST\n");
        }
        let user = read_body(&request, 64).and_then(|b| String::from_utf8(b).ok());
        let Some(user) = user.filter(|user| !user.is_empty()) else {
            return text(out, 400, "a user's name\n");
        };
        match revoke(&user) {
            Ok(closed) => {
                let body = format!(r#"{{"closed":{closed}}}"#);
                respond(out, 200, "application/json", body.as_bytes());
            }
            Err(why) => text(out, 500, &why),
        }
    }
}

export!(Edge);

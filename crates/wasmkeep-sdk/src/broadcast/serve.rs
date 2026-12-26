//! The front's half of a room in the browser: [`Rooms`]. What it decides is pure and shared
//! with TypeScript (serve-vectors.txt).
use super::{Client, Position, Publish};
use crate::front;
use crate::http::{IncomingRequest, ResponseOutparam};

/// What the app says of a request to a room.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Access {
    /// Nobody is signed in (401). The page's client then stops.
    SignIn,
    /// Not in this room (403), as for a room that the app does not have.
    Refuse,
    /// This client reads: the user's name, as [`Client::disconnect`] takes it.
    Read(String),
    /// It reads and publishes.
    Write(String),
}
/// What [`Rooms::message`] was given: the text, the client's name and the room.
type Message = Box<dyn Fn(&str, &str, &str) -> Option<String>>;
/// Answers a page's requests to the app's rooms: the join, the history and the publish of
/// `@wasmkeep/sdk/browser`.
///
/// ```ignore
/// let rooms = room::Rooms::at("/rooms/");
/// let Some((request, out)) = rooms.serve(request, out, |room, request| {
///     match session(request) {                          // yours
///         Some(user) => room::Access::Write(user.id),
///         None => room::Access::SignIn,
///     }
/// }) else {
///     return;
/// };
/// // Not for a room: go on with yours.
/// ```
///
/// The room `lobby` is `room/lobby`, with its map at `directory/bg:lobby`, as a release's
/// `big-room.wasm` has them by default.
pub struct Rooms {
    path: String,
    origins: Vec<String>,
    message: Option<Message>,
}
impl std::fmt::Debug for Rooms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rooms")
            .field("path", &self.path)
            .field("origins", &self.origins)
            .finish_non_exhaustive()
    }
}
impl Rooms {
    /// The rooms are at `path`: `/rooms/` for `/rooms/<room>/join`, `history` and `publish`.
    pub fn at(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            origins: vec![],
            message: None,
        }
    }
    /// Another site whose pages may use the rooms (`https://app.example`). The front's own may
    /// always; without `Host` from your proxy, name it here.
    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.origins.push(origin.into());
        self
    }
    /// What is published for a text that the page sent, given with the client's name and the
    /// room: put the author in here, never trust one that the page writes. `None` refuses it
    /// (422). As it came, without this.
    pub fn message(
        mut self,
        message: impl Fn(&str, &str, &str) -> Option<String> + 'static,
    ) -> Self {
        self.message = Some(Box::new(message));
        self
    }
    /// Answers `request` if it is for a room, or gives it back. `who` says who asks and what
    /// they may do in the room: **[`Access::Refuse`] for a room that your app does not have,**
    /// as a room is made by the first who gets in. Read the session there; the page's cookies
    /// come with every one of the three.
    pub fn serve(
        &self,
        request: IncomingRequest,
        out: ResponseOutparam,
        who: impl FnOnce(&str, &IncomingRequest) -> Access,
    ) -> Option<(IncomingRequest, ResponseOutparam)> {
        let method = method(&request.method());
        let target = request.path_with_query().unwrap_or_default();
        let opens = front::is_websocket(&request) || front::is_channel(&request);
        let ask = match ask(&self.path, method, &target, opens) {
            Asked::Else => return Some((request, out)),
            Asked::Status(status) => {
                say(out, status, "");
                return None;
            }
            Asked::Room(ask) => ask,
        };
        let origin = request.headers().get("origin").into_iter().next();
        let origin = origin.map(|o| String::from_utf8_lossy(&o).into_owned());
        let host = front::host(&request);
        if !same(origin.as_deref(), host.as_deref(), &self.origins) {
            say(out, 403, "another site\n");
            return None;
        }
        let (name, write) = match who(&ask.room, &request) {
            Access::SignIn => {
                say(out, 401, "");
                return None;
            }
            Access::Refuse => {
                say(out, 403, "");
                return None;
            }
            Access::Read(name) => (name, false),
            Access::Write(name) => (name, true),
        };
        match self.run(&ask, &name, write, &request) {
            Ok(response) => crate::http::respond_with(out, &response),
            Err(why) => {
                eprintln!("room {}: {why}", ask.room);
                say(out, 503, "room unavailable, retry\n");
            }
        }
        None
    }
    fn run(
        &self,
        ask: &Ask,
        name: &str,
        write: bool,
        request: &IncomingRequest,
    ) -> Result<crate::actors::Response, String> {
        let client = Client::new(format!("room/{}", ask.room));
        Ok(match ask.op {
            Op::Join if !ask.opens => told(426, "a WebSocket\n"),
            Op::Join => client.join(&format!("directory/bg:{}", ask.room), name, ask.after)?,
            Op::History => json(client.history_json(ask.after, ask.limit)?),
            Op::Publish if !write => told(403, ""),
            Op::Publish => {
                // Every byte of a text can be six in JSON.
                let Some(text) = crate::http::read_body(request, 6 * TEXT + 1024) else {
                    return Ok(told(413, ""));
                };
                let Some((id, text)) = std::str::from_utf8(&text).ok().and_then(message) else {
                    return Ok(told(
                        400,
                        "an id of 1 to 64 bytes and a body of 1 to 65536\n",
                    ));
                };
                let body = match &self.message {
                    Some(message) => message(&text, name, &ask.room),
                    None => Some(text),
                };
                let Some(body) = body else {
                    return Ok(told(422, ""));
                };
                let at = client.publish(&[Publish { body, id: Some(id) }])?;
                let at = at.first().ok_or("the room gave no position")?;
                json(format!("{{\"e\":{},\"n\":{}}}", at.e, at.n).into_bytes())
            }
        })
    }
}
fn told(status: u16, body: &str) -> crate::actors::Response {
    let header = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    let mut headers = vec![
        header("content-type", "text/plain; charset=utf-8"),
        header("cache-control", "no-store"),
    ];
    if status == 503 {
        headers.push(header("retry-after", "1"));
    }
    crate::actors::Response {
        status,
        headers,
        body: body.into(),
    }
}
fn json(body: Vec<u8>) -> crate::actors::Response {
    let mut response = told(200, "");
    response.headers[0].1 = "application/json".into();
    response.body = body;
    response
}
fn say(out: ResponseOutparam, status: u16, body: &str) {
    crate::http::respond_with(out, &told(status, body));
}
fn method(method: &crate::http::Method) -> &'static str {
    match method {
        crate::http::Method::Get => "GET",
        crate::http::Method::Post => "POST",
        _ => "",
    }
}
/// The rows of a page at most, and the bytes of a text.
const PAGE: u64 = 256;
const TEXT: usize = 65_536;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Join,
    History,
    Publish,
}
/// A request that is for a room.
#[derive(Debug)]
struct Ask {
    room: String,
    op: Op,
    after: Option<Position>,
    limit: usize,
    /// It opens a WebSocket or a channel.
    opens: bool,
}
#[derive(Debug)]
enum Asked {
    /// Not for a room.
    Else,
    Status(u16),
    Room(Ask),
}
fn whole(s: &str) -> Option<u64> {
    let digits = (1..=16).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    let n = digits.then(|| s.parse::<u64>().ok()).flatten()?;
    (n <= 9_007_199_254_740_991).then_some(n)
}
fn ask(at: &str, method: &str, target: &str, opens: bool) -> Asked {
    let path = target.split_once('?').map_or(target, |(path, _)| path);
    let Some((room, op)) = path.strip_prefix(at).and_then(|rest| rest.split_once('/')) else {
        return Asked::Else;
    };
    let op = match op {
        "join" => Op::Join,
        "history" => Op::History,
        "publish" => Op::Publish,
        _ => return Asked::Else,
    };
    let named = |b: u8| b.is_ascii_alphanumeric() || b"_.-".contains(&b);
    let room = front::percent_decode(room).filter(|room| {
        (1..=64).contains(&room.len()) && room.bytes().all(named) && !room.starts_with(['.', '-'])
    });
    let Some(room) = room else {
        return Asked::Status(404);
    };
    if method != if op == Op::Publish { "POST" } else { "GET" } {
        return Asked::Status(405);
    }
    let arg = |name: &str| crate::wire::query_param(target, name);
    let (e, n) = match (op, arg("after").map(|after| after.split_once('.'))) {
        (Op::Join, _) => (arg("e"), arg("n")),
        (_, None) => (None, None),
        (_, Some(Some((e, n)))) => (Some(e), Some(n)),
        (_, Some(None)) => (arg("after"), None),
    };
    let after = match (e, n) {
        (None, None) => None,
        (e, n) => match (e.and_then(whole), n.and_then(whole)) {
            (Some(e), Some(n)) => Some(Position { e, n }),
            _ => return Asked::Status(400),
        },
    };
    let Some(limit) = arg("limit").map_or(Some(PAGE), whole) else {
        return Asked::Status(400);
    };
    Asked::Room(Ask {
        room,
        op,
        after,
        limit: usize::try_from(limit.clamp(1, PAGE)).unwrap_or(1),
        opens,
    })
}
/// Whether a page of `origin` may ask: the front's own, or one that is allowed. No `Origin`
/// is no page of another site.
fn same(origin: Option<&str>, authority: Option<&str>, allowed: &[String]) -> bool {
    let Some(origin) = origin.filter(|o| !allowed.iter().any(|a| a == o)) else {
        return true;
    };
    let lower = origin.to_ascii_lowercase();
    let at = lower
        .strip_prefix("https://")
        .or_else(|| lower.strip_prefix("http://"));
    at.is_some_and(|at| authority.is_some_and(|authority| at.eq_ignore_ascii_case(authority)))
}
/// The id and the text of a publish.
fn message(text: &str) -> Option<(String, String)> {
    let m = crate::json::parse(text)?;
    let fits = |key: &str, most: usize| {
        let s = m.get(key)?.as_str()?;
        (!s.is_empty() && s.len() <= most).then(|| s.to_owned())
    };
    Some((fits("id", 64)?, fits("body", TEXT)?))
}
#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;

    /// What `answer` does, but for the calls to the room.
    fn answered(request: &str, who: &str) -> String {
        let [method, target, upgrade, origin, host] = request.split(' ').collect::<Vec<_>>()[..]
        else {
            panic!("{request}")
        };
        let given = |s: &'static str| (s != "-").then_some(s);
        let leaked = |s: &str| given(Box::leak(s.to_owned().into_boxed_str()));
        let ask = match ask("/rooms/", method, target, leaked(upgrade).is_some()) {
            Asked::Else => return "none".into(),
            Asked::Status(status) => return status.to_string(),
            Asked::Room(ask) => ask,
        };
        let allowed = ["https://app.example".to_owned()];
        if !same(leaked(origin), leaked(host), &allowed) {
            return "403".into();
        }
        assert_ne!(who, "-", "the app is asked: {request}");
        let Some((may, name)) = who.split_once(':') else {
            return who.into();
        };
        let after = ask
            .after
            .map_or(String::new(), |p| format!(" {}.{}", p.e, p.n));
        match ask.op {
            Op::Join if !ask.opens => "426".into(),
            Op::Join => format!("join {} {name}{after}", ask.room),
            Op::History => format!("history {} {}{after}", ask.room, ask.limit),
            Op::Publish if may == "read" => "403".into(),
            Op::Publish => format!("publish {} {name}", ask.room),
        }
    }
    #[test]
    fn shared_serve_vectors() {
        let mut read = 0;
        for line in include_str!("serve-vectors.txt").lines() {
            if line.starts_with('#') {
                continue;
            }
            let got = if let Some(rest) = line.strip_prefix("ask|") {
                let [request, who, want] = rest.split('|').collect::<Vec<_>>()[..] else {
                    panic!("{line}")
                };
                (answered(request, who), want)
            } else {
                let (json, want) = line
                    .strip_prefix("body|")
                    .unwrap()
                    .rsplit_once('|')
                    .unwrap();
                let sent = message(json).map(|(id, body)| format!("{id} {body}"));
                (sent.unwrap_or_else(|| "400".into()), want)
            };
            assert_eq!(got.0, got.1, "{line}");
            read += 1;
        }
        assert_eq!(read, 59);
    }
    #[test]
    fn a_text_has_its_bound_in_bytes() {
        let of = |body: &str| message(&format!(r#"{{"id":"k","body":"{body}"}}"#));
        assert!(of(&"é".repeat(TEXT / 2)).is_some());
        assert!(of(&"é".repeat(TEXT / 2 + 1)).is_none());
    }
}

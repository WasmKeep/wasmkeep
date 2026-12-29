//! The front's half of a room in the browser: [`Rooms`]. What it decides is pure and shared
//! with TypeScript (serve-vectors.txt).
use super::{Client, Position, Publish};
use crate::front;
use crate::http::{IncomingRequest, ResponseOutparam};

/// What the app says of a request to a room. A name that is empty is a fault of the app: the
/// request is answered 500 and the room is not asked.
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
/// // The author is who you say, not who the page says.
/// let rooms = room::Rooms::at("/rooms/").message(|text, name, _| Some(line(name, text)));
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
    /// Another site whose pages may use the rooms (`https://app.example`), with its user's
    /// cookies: its browser is told so (CORS). **It then acts as that user in every room that
    /// `who` allows.** Never `null`, which any page can be. The front's own may always; without `Host` from
    /// your proxy, name it here.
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
        let first = |name: &str| {
            let value = request.headers().get(name).into_iter().next();
            value.map(|v| String::from_utf8_lossy(&v).into_owned())
        };
        let method = method(&request.method());
        let target = request.path_with_query().unwrap_or_default();
        let (upgrade, origin) = (first(front::UPGRADE_HEADER), first("origin"));
        let (host, content) = (front::host(&request), first("content-type"));
        let facts = Facts {
            method,
            target: &target,
            upgrade: upgrade.as_deref(),
            origin: origin.as_deref(),
            host: host.as_deref(),
            https: front::scheme(&request) == "https",
            content: content.as_deref(),
        };
        let decided = decide(&self.path, &self.origins, &facts, |room| {
            who(room, &request)
        });
        let mut response = match decided.answer {
            Answer::Else => return Some((request, out)),
            Answer::Status(status, why) => {
                if status == 500 {
                    eprintln!("room {target}: `who` gave an empty name");
                }
                told(status, why)
            }
            Answer::Preflight(method) => preflight(method),
            Answer::Ask(ask, name) => match self.run(&ask, &name, &request) {
                Ok(response) => response,
                Err(why) => {
                    eprintln!("room {}: {why}", ask.room);
                    refused(&why)
                }
            },
        };
        if !self.origins.is_empty() {
            response.headers.push(("vary".into(), "origin".into()));
        }
        if decided.shared {
            share(&mut response, &origin.unwrap_or_default());
        }
        crate::http::respond_with(out, &response);
        None
    }
    /// Closes every connection that `name` has to the room `room` of [`Rooms::serve`]: see
    /// [`Client::disconnect`], and let `who` refuse them first.
    ///
    /// # Errors
    /// An edge of the room was not reached: ask again.
    pub fn disconnect(room: &str, name: &str) -> Result<super::Disconnected, String> {
        Client::new(format!("room/{room}")).disconnect(name)
    }
    fn run(
        &self,
        ask: &Ask,
        name: &str,
        request: &IncomingRequest,
    ) -> Result<crate::actors::Response, String> {
        let client = Client::new(format!("room/{}", ask.room));
        Ok(match ask.op {
            Op::Join => client.join(&format!("directory/bg:{}", ask.room), name, ask.after)?,
            Op::History => json(client.history_json(ask.after, ask.limit)?),
            Op::Publish => {
                // Every byte of a text can be six in JSON.
                let text = match crate::http::read_body_or_why(request, 6 * TEXT + 1024) {
                    Ok(text) => text,
                    Err(crate::http::NoBody::TooLarge) => return Ok(told(413, "")),
                    Err(crate::http::NoBody::Broken) => {
                        return Ok(told(400, "the body broke off\n"));
                    }
                };
                let Some((id, text)) = message(&text) else {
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
                if body.len() > TEXT {
                    return Ok(told(413, ""));
                }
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
        header("x-content-type-options", "nosniff"),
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
/// A room that was not reached is asked again; one that refuses says the same each time.
fn refused(why: &str) -> crate::actors::Response {
    if why == "room answered 400" {
        told(400, "the room refuses this\n")
    } else {
        told(503, "room unavailable, retry\n")
    }
}
/// What a browser is told of a page of another site, before it sends that page's request.
fn preflight(method: &str) -> crate::actors::Response {
    let mut response = told(204, "");
    for (name, value) in [
        ("access-control-allow-methods", method),
        ("access-control-allow-headers", "content-type"),
        ("access-control-max-age", "600"),
    ] {
        response.headers.push((name.into(), value.into()));
    }
    response
}
/// Lets a page of `origin`, which is one of the allowed, read the answer. Never `*`: the
/// request came with the user's cookies.
fn share(response: &mut crate::actors::Response, origin: &str) {
    for (name, value) in [
        ("access-control-allow-origin", origin),
        ("access-control-allow-credentials", "true"),
        ("access-control-expose-headers", "retry-after"),
    ] {
        response.headers.push((name.into(), value.into()));
    }
}
fn method(method: &crate::http::Method) -> &'static str {
    match method {
        crate::http::Method::Get => "GET",
        crate::http::Method::Post => "POST",
        crate::http::Method::Options => "OPTIONS",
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
/// What the handler looks at in a request.
#[derive(Debug)]
struct Facts<'a> {
    method: &'a str,
    /// Path and query.
    target: &'a str,
    /// What the host says that it opens ([`front::UPGRADE_HEADER`]).
    upgrade: Option<&'a str>,
    origin: Option<&'a str>,
    host: Option<&'a str>,
    /// The front's own scheme, as the proxy says.
    https: bool,
    /// The `Content-Type`.
    content: Option<&'a str>,
}
/// What a room is asked.
#[derive(Debug)]
struct Ask {
    room: String,
    op: Op,
    after: Option<Position>,
    limit: usize,
}
#[derive(Debug)]
enum Answer {
    /// Not for a room.
    Else,
    Status(u16, &'static str),
    /// The browser's question before the page's request, which has this method.
    Preflight(&'static str),
    /// The room is asked, for this client.
    Ask(Ask, String),
}
#[derive(Debug)]
struct Decision {
    answer: Answer,
    /// A page of another, allowed site reads the answer.
    shared: bool,
}
fn whole(s: &str) -> Option<u64> {
    let digits = (1..=16).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    let n = digits.then(|| s.parse::<u64>().ok()).flatten()?;
    (n <= 9_007_199_254_740_991).then_some(n)
}
/// The first `name` in the query, as it stands: nothing in it is decoded. Without a `=` it is
/// there, and empty.
fn arg<'a>(target: &'a str, name: &str) -> Option<&'a str> {
    let (_, query) = target.split_once('?')?;
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (key == name).then_some(value)
    })
}
/// All that the handler decides, and in this order: whose request it is, the room's name (404),
/// the method (405, or the answer to a preflight), the query (400), the page's site (403), who
/// asks (401, 403, or 500 where the app says nothing usable), and what they may do (426, 403,
/// 415). `who` is asked once at most, and never for a page of a site that is not allowed.
fn decide(
    at: &str,
    allowed: &[String],
    facts: &Facts,
    who: impl FnOnce(&str) -> Access,
) -> Decision {
    let only = |answer| Decision {
        answer,
        shared: false,
    };
    let path = facts.target.split('?').next().unwrap_or_default();
    let Some((room, op)) = path.strip_prefix(at).and_then(|rest| rest.split_once('/')) else {
        return only(Answer::Else);
    };
    let (op, method) = match op {
        "join" => (Op::Join, "GET"),
        "history" => (Op::History, "GET"),
        "publish" => (Op::Publish, "POST"),
        _ => return only(Answer::Else),
    };
    let listed = facts.origin.is_some_and(|o| allowed.iter().any(|a| a == o));
    // A WebSocket is not subject to CORS.
    let shared = listed && op != Op::Join;
    let status = |status, why| Decision {
        answer: Answer::Status(status, why),
        shared,
    };
    let Some(room) = named(room) else {
        return status(404, "");
    };
    if facts.method != method {
        return if facts.method == "OPTIONS" && shared {
            Decision {
                answer: Answer::Preflight(method),
                shared,
            }
        } else {
            status(405, "")
        };
    }
    let Some((after, limit)) = page(op, facts.target) else {
        return status(400, "");
    };
    if !listed && facts.origin.is_some_and(|origin| !own(origin, facts)) {
        return status(403, "another site\n");
    }
    let (name, write) = match who(&room) {
        Access::SignIn => return status(401, ""),
        Access::Refuse => return status(403, ""),
        Access::Read(name) => (name, false),
        Access::Write(name) => (name, true),
    };
    if name.is_empty() {
        return status(500, "");
    }
    match op {
        Op::Join if !matches!(facts.upgrade, Some("websocket" | "channel")) => {
            return status(426, "a WebSocket\n");
        }
        Op::Publish if !write => return status(403, ""),
        // A form of another site cannot send this without the browser's question.
        Op::Publish if !is_json(facts.content) => {
            return status(415, "content-type: application/json\n");
        }
        _ => {}
    }
    let ask = Ask {
        room,
        op,
        after,
        limit,
    };
    Decision {
        answer: Answer::Ask(ask, name),
        shared,
    }
}
/// The room's name in a path: 1 to 64 of these, and it begins with none of `.` and `-`.
fn named(room: &str) -> Option<String> {
    let fits = |b: u8| b.is_ascii_alphanumeric() || b"_.-".contains(&b);
    front::percent_decode(room).filter(|room| {
        (1..=64).contains(&room.len()) && room.bytes().all(fits) && !room.starts_with(['.', '-'])
    })
}
/// The position and the rows that the query asks for.
fn page(op: Op, target: &str) -> Option<(Option<Position>, usize)> {
    let (e, n) = match (op, arg(target, "after")) {
        (Op::Join, _) => (arg(target, "e"), arg(target, "n")),
        (_, None) => (None, None),
        (_, Some(after)) => match after.split_once('.') {
            Some((e, n)) => (Some(e), Some(n)),
            None => (Some(after), None),
        },
    };
    let after = match (e, n) {
        (None, None) => None,
        // A browser client before 0.26 could come to hold `n = -1`, after a reset in a room
        // with no message. It is before every position: the join has none, and the history is
        // asked from 0.0, which the room answers with a reset that puts the page right.
        (Some(e), Some("-1")) => {
            whole(e)?;
            (op != Op::Join).then_some(Position { e: 0, n: 0 })
        }
        (e, n) => Some(Position {
            e: whole(e?)?,
            n: whole(n?)?,
        }),
    };
    let limit = arg(target, "limit").map_or(Some(PAGE), whole)?;
    Some((after, usize::try_from(limit.clamp(1, PAGE)).unwrap_or(1)))
}
/// Whether `origin` is the front's own site. A page that came over http is not, where the front
/// is behind https: anybody on the way can write it.
fn own(origin: &str, facts: &Facts) -> bool {
    let lower = origin.to_ascii_lowercase();
    let at = match lower.strip_prefix("https://") {
        None if !facts.https => lower.strip_prefix("http://"),
        at => at,
    };
    let at = at.filter(|at| !at.is_empty());
    at.is_some_and(|at| facts.host.is_some_and(|host| at.eq_ignore_ascii_case(host)))
}
fn is_json(content: Option<&str>) -> bool {
    let kind = content.and_then(|c| c.split(';').next());
    kind.is_some_and(|kind| {
        kind.trim_matches([' ', '\t'])
            .eq_ignore_ascii_case("application/json")
    })
}
/// The id and the text of a publish.
fn message(sent: &[u8]) -> Option<(String, String)> {
    let m = crate::json::parse_unique(std::str::from_utf8(sent).ok()?)?;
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

    /// A line of the vectors, in their words.
    fn answered(request: &str, who: &str) -> String {
        let words: Vec<_> = request.split(' ').collect();
        let [method, target, upgrade, origin, host] = words[..5] else {
            panic!("{request}")
        };
        let given = |s| match s {
            "-" => None,
            "(empty)" => Some(""),
            s => Some(s),
        };
        let more = |key: &str| words[5..].iter().find_map(|w| w.strip_prefix(key));
        let facts = Facts {
            method,
            target,
            upgrade: given(upgrade),
            origin: given(origin),
            host: given(host),
            https: more("proto=") == Some("https"),
            content: given(more("type=").unwrap_or("application/json")),
        };
        let allowed = ["https://app.example".to_owned()];
        let decided = decide("/rooms/", &allowed, &facts, |_| {
            assert_ne!(who, "-", "the app is asked: {request}");
            match who.split_once(':') {
                Some(("read", name)) => Access::Read(name.into()),
                Some(("write", name)) => Access::Write(name.into()),
                _ if who == "401" => Access::SignIn,
                _ => Access::Refuse,
            }
        });
        let said = match decided.answer {
            Answer::Else => "none".into(),
            Answer::Status(status, _) => status.to_string(),
            Answer::Preflight(method) => format!("preflight {method}"),
            Answer::Ask(ask, name) => {
                let after = ask
                    .after
                    .map_or(String::new(), |p| format!(" {}.{}", p.e, p.n));
                match ask.op {
                    Op::Join => format!("join {} {name}{after}", ask.room),
                    Op::History => format!("history {} {}{after}", ask.room, ask.limit),
                    Op::Publish => format!("publish {} {name}", ask.room),
                }
            }
        };
        said + if decided.shared { " shared" } else { "" }
    }
    /// What no [`Access`] can say: these lines are for the languages that can.
    const NO_ACCESS: [&str; 5] = ["nothing", "pending", "other:200", "name:7", "write:ann:yes"];

    #[test]
    fn shared_serve_vectors() {
        let (mut asks, mut bodies, mut skipped) = (0, 0, 0);
        for line in include_str!("serve-vectors.txt").lines() {
            if line.starts_with('#') {
                continue;
            }
            let (got, want) = if let Some(rest) = line.strip_prefix("ask|") {
                let [request, who, want] = rest.split('|').collect::<Vec<_>>()[..] else {
                    panic!("{line}")
                };
                if NO_ACCESS.contains(&who) {
                    skipped += 1;
                    continue;
                }
                asks += 1;
                (answered(request, who), want)
            } else {
                bodies += 1;
                let sent = line.strip_prefix("body|").unwrap();
                let (json, want) = sent.rsplit_once('|').unwrap();
                let read = message(json.as_bytes()).map(|(id, body)| format!("{id} {body}"));
                (read.unwrap_or_else(|| "400".into()), want)
            };
            assert_eq!(got, want, "{line}");
        }
        assert_eq!((asks, bodies, skipped), (158, 39, 12));
    }
    #[test]
    fn only_a_room_that_was_not_reached_is_asked_again() {
        let retry = |why| {
            let answer = refused(why);
            let named = |name: &str| answer.headers.iter().any(|(k, _)| k == name);
            (answer.status, named("retry-after"))
        };
        assert_eq!(retry("room answered 400"), (400, false));
        assert_eq!(retry("room answered 503"), (503, true));
        assert_eq!(retry("no owner"), (503, true));
    }
    #[test]
    fn a_text_has_its_bound_in_bytes() {
        let of = |body: &str| message(format!(r#"{{"id":"k","body":"{body}"}}"#).as_bytes());
        assert!(of(&"é".repeat(TEXT / 2)).is_some());
        assert!(of(&"é".repeat(TEXT / 2 + 1)).is_none());
        assert!(
            message(b"{\"id\":\"k\",\"body\":\"\xff\"}").is_none(),
            "no UTF-8"
        );
    }
}

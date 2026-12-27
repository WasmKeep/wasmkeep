//! Writing a front (ADR 0023), and the helpers fronts and actors share.
//!
//! A front is an app's stateless `wasi:http` component: it receives every
//! request outside `/actor/` and `/_wasmkeep/`, holds no state, and calls
//! the app's actors with [`actors::call`] as an inside caller, so it
//! reaches `internal` classes. A front crate depends on the SDK without its
//! default `actor` feature, so that the component targets the
//! `wasmkeep:actor/front` world only:
//!
//! ```toml
//! wasmkeep-sdk = { version = "0.3", default-features = false }
//! ```
//!
//! ```ignore
//! use wasmkeep_sdk::front::{self, actors};
//! use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
//!
//! struct Front;
//!
//! impl http::Guest for Front {
//!     fn handle(request: IncomingRequest, out: ResponseOutparam) {
//!         let call = actors::Request {
//!             method: "GET".into(),
//!             path: "/".into(),
//!             headers: vec![],
//!             body: vec![],
//!         };
//!         match actors::call("todos/alice", &call) {
//!             Ok(response) => http::respond_with(out, &response),
//!             Err(e) => http::respond_with(out, &front::unavailable(&e)),
//!         }
//!     }
//! }
//!
//! wasmkeep_sdk::export_front!(Front);
//! ```
//!
//! [`caller`], [`host`] and [`scheme`] read the request; [`caller`] is what
//! an actor uses to accept requests from its app's front only.
//!
//! A front hands a client's WebSocket to an actor (ADR 0027) by answering
//! [`hand_off`] to a request [`is_websocket`] says is an upgrade; the class
//! can be `internal`:
//!
//! ```ignore
//! if path.starts_with("/rooms/") && front::is_websocket(&request) {
//!     // Check the client's token first: the room trusts the path.
//!     return http::respond_with(out, &front::hand_off("room", name, "/ws?user=alice"));
//! }
//! ```

#[doc(hidden)]
#[allow(
    unsafe_code,
    missing_docs,
    missing_debug_implementations,
    unreachable_pub,
    clippy::all
)]
pub mod bindings {
    wit_bindgen::generate!({
        path: "wit",
        // `types` holds the values of SQL and nothing to call: the clients of a
        // database speak them, and nothing of it is in the component.
        inline: "
            package wasmkeep:sdk-front;
            world front {
                include wasmkeep:actor/front-core@0.2.0;
                import wasmkeep:actor/types@0.2.0;
            }
        ",
        world: "wasmkeep:sdk-front/front",
        generate_all,
        additional_derives: [PartialEq, Clone],
        // `blobs` streams are the standard library's WASI ones.
        with: {
            "wasi:io/error@0.2.12": wasip2::io::error,
            "wasi:io/poll@0.2.12": wasip2::io::poll,
            "wasi:io/streams@0.2.12": wasip2::io::streams,
            // Connectors (ADR 0032): generated here, shared with the actor
            // bindings.
            "wasmkeep:connect/types@0.1.0": generate,
            "wasmkeep:connect/postgres@0.1.0": generate,
            "wasmkeep:connect/redis@0.1.0": generate,
            "wasmkeep:connect/mysql@0.1.0": generate,
            "wasmkeep:connect/nats@0.1.0": generate,
            "wasmkeep:connect/s3@0.1.0": generate,
            "wasmkeep:connect/postgres-transactions@0.1.0": generate,
        },
    });
}

/// Calls to the app's actors (`actors::call("class/name", &request)`).
/// From a front, the call is inside: it reaches `internal` classes, and
/// the callee reads `<tenant>/_front/main` as its caller.
pub use bindings::wasmkeep::actor::actors;
/// Several calls at once (ADR 0025): `calls::call_many(&[(address,
/// request), ...])` starts every call together and returns one
/// `Result<Response, CallError>` per entry, in input order, once all have
/// answered or the batch's deadline passed. At most 16 entries; each is an
/// [`actors::call`] in every other respect (caller value, chain, errors).
/// A front gathering several actors pays about one round trip, not one
/// per actor.
///
/// ```ignore
/// use wasmkeep_sdk::{actors, calls};
///
/// let get = |path: &str| actors::Request {
///     method: "GET".into(),
///     path: path.into(),
///     headers: vec![],
///     body: vec![],
/// };
/// let [cart, profile] = calls::call_many(&[
///     ("cart/alice".into(), get("/")),
///     ("profile/alice".into(), get("/")),
/// ])
/// .try_into()
/// .expect("one result per entry");
/// ```
pub use bindings::wasmkeep::actor::calls;
/// Configuration and secrets the operator gives the front (`--front-config`
/// and `secrets set --front` in a deploy, `--front-env` on `serve`), or the
/// class in an actor.
pub use bindings::wasmkeep::actor::env;

use crate::http::IncomingRequest;
use actors::{ActorAddress, CallError, Response};

/// The header in which the host tells an actor who called it.
pub const CALLER_HEADER: &str = "x-wasmkeep-caller";

/// The header the host sets on a request to the front that is a WebSocket
/// upgrade (`websocket`), a channel socket's handshake (`channels`) or a
/// channel's `sub` (`channel`); a client cannot send it (ADR 0027, ADR
/// 0050).
pub const UPGRADE_HEADER: &str = "x-wasmkeep-upgrade";
/// The front's answer naming the class a WebSocket goes to.
pub const HANDOFF_CLASS_HEADER: &str = "x-wasmkeep-handoff-class";
/// The name, percent-encoded.
pub const HANDOFF_NAME_HEADER: &str = "x-wasmkeep-handoff-name";
/// The path and query the actor's `on-websocket-open` sees.
pub const HANDOFF_PATH_HEADER: &str = "x-wasmkeep-handoff-path";
/// The front's answer accepting a channel socket: `v1` (ADR 0050).
pub const CHANNELS_HEADER: &str = "x-wasmkeep-channels";
/// A path a channel socket's `sub` may name; one to eight times.
pub const CHANNELS_PATH_HEADER: &str = "x-wasmkeep-channels-path";
/// The handshake headers each `sub` shows the front again.
pub const CHANNELS_KEEP_HEADER: &str = "x-wasmkeep-channels-keep";

/// Whether `request`, received by the front, is a client's WebSocket
/// upgrade, which the front may [`hand_off`] to an actor. The host says so;
/// the client's own `Upgrade` header does not reach the front.
pub fn is_websocket(request: &IncomingRequest) -> bool {
    mark(request).as_deref() == Some("websocket")
}

/// The front's answer that hands the client's WebSocket to actor
/// `class/name` (ADR 0027): the host opens the socket on that actor of the
/// app as an inside caller, so the class can be `internal`, and its
/// `on-websocket-open` receives `path` (starting with `/`, query included).
/// Answer it only when [`is_websocket`] is true; to any other request the
/// host passes it on as a plain `426`. Check what you must (a token, the
/// name) before: the actor trusts the path when its class is `internal`.
/// If the actor refuses, the client gets `403` with the actor's error.
///
/// The host strips the `x-wasmkeep-` range from every outbound HTTP answer
/// a guest receives, so an upstream's answer passed on to an upgrade
/// cannot hand the socket off: only this answer can.
pub fn hand_off(class: &str, name: &str, path: &str) -> Response {
    Response {
        status: 426,
        headers: vec![
            ("content-type".into(), "text/plain; charset=utf-8".into()),
            (HANDOFF_CLASS_HEADER.into(), class.into()),
            (HANDOFF_NAME_HEADER.into(), percent_encode(name)),
            (HANDOFF_PATH_HEADER.into(), path.into()),
        ],
        body: b"websocket upgrade required\n".to_vec(),
    }
}

/// Whether `request`, received by the front, is a channel's `sub` (ADR
/// 0050): a request the host built for one channel of a channel socket,
/// which the front decides on its own and may [`hand_off`] to an actor.
/// [`is_websocket`] is false for it: hand a `sub` off only where you mean
/// to.
pub fn is_channel(request: &IncomingRequest) -> bool {
    mark(request).as_deref() == Some("channel")
}

/// Whether `request` is a client's handshake for a channel socket (ADR
/// 0050), which the front may accept with [`accept_channels`].
pub fn is_channel_handshake(request: &IncomingRequest) -> bool {
    mark(request).as_deref() == Some("channels")
}

/// What the host says that the request opens.
fn mark(request: &IncomingRequest) -> Option<String> {
    first_value(request, UPGRADE_HEADER)
}

/// The front's answer accepting a channel socket (ADR 0050): its `sub`s
/// may name `paths` (one to eight: exact, or a prefix ending in `/*`, as
/// rate-limit rules match), and each `sub` shows the front again the
/// handshake headers named in `keep` (at most eight). Accepting authorises
/// no actor: each `sub` comes back to the front, which decides it. Check
/// the session and the `Origin` here, as for any socket a browser opens
/// with cookies; a kept cookie must be checked again at each `sub`.
/// Refuses (`400`) a request that is not a channel handshake.
///
/// # Panics
///
/// With no path, or more than eight paths or kept names.
pub fn accept_channels(request: &IncomingRequest, paths: &[&str], keep: &[&str]) -> Response {
    accept(mark(request).as_deref(), paths, keep)
}

fn accept(mark: Option<&str>, paths: &[&str], keep: &[&str]) -> Response {
    if mark != Some("channels") {
        return Response {
            status: 400,
            headers: vec![("content-type".into(), "text/plain; charset=utf-8".into())],
            body: b"not a channel handshake\n".to_vec(),
        };
    }
    assert!(
        (1..=8).contains(&paths.len()) && keep.len() <= 8,
        "one to eight paths and at most eight kept headers"
    );
    let mut headers = vec![(CHANNELS_HEADER.to_owned(), "v1".to_owned())];
    for p in paths {
        headers.push((CHANNELS_PATH_HEADER.to_owned(), (*p).to_owned()));
    }
    if !keep.is_empty() {
        headers.push((CHANNELS_KEEP_HEADER.to_owned(), keep.join(", ")));
    }
    Response {
        status: 200,
        headers,
        body: Vec::new(),
    }
}

/// Percent-encodes every byte but ASCII letters, digits and `-._~`, as the
/// host encodes names in `x-wasmkeep-caller`.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Who sent a request, as the host says in `x-wasmkeep-caller`.
#[derive(Debug, Clone, PartialEq)]
pub enum Caller {
    /// The app's front (`<tenant>/_front/main`).
    Front,
    /// Another actor of the app, by its address (the name decoded).
    Actor(ActorAddress),
    /// A client, through the port: no caller header. Also any value the
    /// host never sends, so that nothing unexpected passes for the front
    /// or an actor.
    Outside,
}

impl Caller {
    /// Reads an `x-wasmkeep-caller` value (`None`: the header is absent).
    ///
    /// Only the host sets the header: it removes any a client sends, to
    /// actors and to the front, and any a guest sets on `actors.call`. A
    /// value is the front only as exactly `<tenant>/_front/main`.
    pub fn parse(value: Option<&str>) -> Self {
        let Some(value) = value else {
            return Self::Outside;
        };
        let mut parts = value.splitn(3, '/');
        let (Some(tenant), Some(class), Some(name)) = (parts.next(), parts.next(), parts.next())
        else {
            return Self::Outside;
        };
        if tenant.is_empty() || class.is_empty() || name.is_empty() {
            return Self::Outside;
        }
        if class == "_front" {
            return if name == "main" {
                Self::Front
            } else {
                Self::Outside
            };
        }
        // A class starts with a lowercase letter; anything else is not an
        // actor the host would name.
        if !class.starts_with(|c: char| c.is_ascii_lowercase()) {
            return Self::Outside;
        }
        // The host names no actor with a NUL, at which a C string would end.
        match percent_decode(name).filter(|name| !name.contains('\0')) {
            Some(name) => Self::Actor(ActorAddress {
                tenant: tenant.to_owned(),
                class: class.to_owned(),
                name,
            }),
            None => Self::Outside,
        }
    }
}

/// Who sent `request`: the app's front, another actor, or a client. In an
/// actor: `if caller(&request) != Caller::Front { /* answer 403 */ }`.
pub fn caller(request: &IncomingRequest) -> Caller {
    let value = first_value(request, CALLER_HEADER);
    Caller::parse(value.as_deref())
}

/// The request's authority: the client's `Host`, or the authority of an
/// absolute URI. Behind a proxy, the client's only if the proxy passes it
/// (nginx: `proxy_set_header Host $host`). The client chooses it and the
/// host does not validate it: escape it where it goes (HTML, JSON), and
/// check it against the names you serve before trusting it.
pub fn host(request: &IncomingRequest) -> Option<String> {
    request.authority()
}

/// `"https"` when the first `X-Forwarded-Proto` value is `https`, else
/// `"http"`. A client can send that header too: the answer is only as good
/// as the proxy in front of the node, which must replace it (nginx:
/// `proxy_set_header X-Forwarded-Proto $scheme`). Use it to build links and
/// redirects, never to decide what a request may do.
pub fn scheme(request: &IncomingRequest) -> &'static str {
    scheme_of(first_value(request, "x-forwarded-proto").as_deref())
}

/// The scheme for a first `X-Forwarded-Proto` header value (see [`scheme`]).
pub fn scheme_of(forwarded_proto: Option<&str>) -> &'static str {
    let first = forwarded_proto
        .and_then(|v| v.split(',').next())
        .map(|v| v.trim_matches([' ', '\t']));
    match first {
        Some(proto) if proto.eq_ignore_ascii_case("https") => "https",
        _ => "http",
    }
}

/// The answer for a call that failed: `503` with `Retry-After: 1` for
/// `failed` and `timeout` (the callee or its node is busy, overloaded or
/// unreachable, or the call ran out of time: retrying may work), `500` for
/// the others (`invalid-address`, `reentrant`, `too-large`: the front's own
/// mistake). The body is generic: the error's detail is for the log, not
/// the client.
pub fn unavailable(err: &CallError) -> Response {
    match err {
        CallError::Failed(_) | CallError::Timeout => Response {
            status: 503,
            headers: vec![
                ("content-type".into(), "text/plain; charset=utf-8".into()),
                ("retry-after".into(), "1".into()),
            ],
            body: b"unavailable, retry\n".to_vec(),
        },
        CallError::InvalidAddress(_) | CallError::Reentrant | CallError::TooLarge => Response {
            status: 500,
            headers: vec![("content-type".into(), "text/plain; charset=utf-8".into())],
            body: b"internal error\n".to_vec(),
        },
    }
}

/// The first value of header `name`, if it is text.
fn first_value(request: &IncomingRequest, name: &str) -> Option<String> {
    let values = request.headers().get(name);
    let first = values.into_iter().next()?;
    String::from_utf8(first).ok()
}

/// Decodes `%XX` escapes; `None` for a broken escape or bytes that are not
/// UTF-8.
pub(crate) fn percent_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            // Two hex digits, never a sign (`from_str_radix` takes `+`).
            let hex = s.get(i + 1..i + 3)?;
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Exports `$ty`, an [`http::Guest`](crate::http::Guest), as a front: the
/// `wasi:http` request handler, and nothing else.
#[macro_export]
macro_rules! export_front {
    ($ty:ident) => {
        $crate::wasi::http::proxy::export! { $ty with_types_in $crate::wasi }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn actor(tenant: &str, class: &str, name: &str) -> Caller {
        Caller::Actor(ActorAddress {
            tenant: tenant.into(),
            class: class.into(),
            name: name.into(),
        })
    }

    /// What every SDK reads of a request, and answers for a failed call.
    #[test]
    fn a_request_reads_as_in_every_sdk() {
        let headers = |list: &str| -> crate::headers::Headers {
            list.split(" ;; ")
                .filter_map(|h| h.split_once(": "))
                .collect()
        };
        let mut read = 0;
        for line in include_str!("request-vectors.txt").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let [what, given, want] = line.split('|').collect::<Vec<_>>()[..] else {
                panic!("{line}")
            };
            let got = match what {
                "caller" => match Caller::parse(headers(given).get(CALLER_HEADER)) {
                    Caller::Front => "front".to_owned(),
                    Caller::Outside => "outside".to_owned(),
                    Caller::Actor(a) => {
                        let name: String = a.name.bytes().map(|b| format!("{b:02x}")).collect();
                        format!("actor {} {} {name}", a.tenant, a.class)
                    }
                },
                "scheme" => scheme_of(headers(given).get("x-forwarded-proto")).to_owned(),
                "unavailable" => {
                    let r = unavailable(&match given {
                        "failed" => CallError::Failed("why".into()),
                        "timeout" => CallError::Timeout,
                        "invalid-address" => CallError::InvalidAddress("why".into()),
                        "reentrant" => CallError::Reentrant,
                        "too-large" => CallError::TooLarge,
                        _ => panic!("{line}"),
                    });
                    let retry = r.headers.iter().find(|(n, _)| n == "retry-after");
                    let body = String::from_utf8(r.body).unwrap();
                    let retry = retry.map_or("-", |(_, v)| v);
                    format!("{} {retry} {}", r.status, body.trim_end_matches('\n'))
                }
                _ => panic!("{line}"),
            };
            assert_eq!(got, want, "{line}");
            read += 1;
        }
        assert!(read > 50, "{read}");
    }

    /// What every SDK that writes fronts asks of an upgrade, and answers.
    #[test]
    fn an_upgrade_is_answered_as_in_every_sdk() {
        let words = |list: &'static str| list.split(' ').filter(|w| !w.is_empty());
        let mut faults = Vec::new();
        let mut read = 0;
        for line in include_str!("front-vectors.txt").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<_> = line.split('|').collect();
            let headers = |list: &str| -> crate::headers::Headers {
                list.split(" ;; ")
                    .filter_map(|h| h.split_once(": "))
                    .collect()
            };
            let said = |r: &Response| {
                let ours = r
                    .headers
                    .iter()
                    .filter(|(n, _)| n.starts_with("x-wasmkeep-"));
                let ours: Vec<_> = ours.map(|(n, v)| format!("{n}: {v}")).collect();
                let body = String::from_utf8_lossy(&r.body);
                format!(
                    "{}|{}|{}",
                    r.status,
                    ours.join(" ;; "),
                    body.trim_end_matches('\n')
                )
            };
            let (got, want) = match fields[..] {
                ["upgrade", given, want] => {
                    let given = headers(given);
                    let mark = given.get(UPGRADE_HEADER);
                    let known = ["websocket", "channels", "channel"];
                    let got = known.into_iter().find(|k| mark == Some(k));
                    (got.unwrap_or("-").to_owned(), want.to_owned())
                }
                ["hand-off", class, name, path, ref want @ ..] => {
                    (said(&hand_off(class, name, path)), want.join("|"))
                }
                ["accept", given, paths, keep, ref want @ ..] => {
                    let given = headers(given);
                    let (paths, keep): (Vec<_>, Vec<_>) =
                        (words(paths).collect(), words(keep).collect());
                    let got = std::panic::catch_unwind(|| {
                        accept(given.get(UPGRADE_HEADER), &paths, &keep)
                    });
                    (got.map_or("an error".into(), |r| said(&r)), want.join("|"))
                }
                ["join", client, target, at, want] => {
                    let at = at.split_once(' ').map(|(e, n)| crate::broadcast::Position {
                        e: e.parse().unwrap(),
                        n: n.parse().unwrap(),
                    });
                    let got = crate::broadcast::joined(client, target, at);
                    let got = got.map(|r| {
                        let of = |n| r.headers.iter().find(|(k, _)| k == n).unwrap().1.clone();
                        let all = [
                            HANDOFF_CLASS_HEADER,
                            HANDOFF_NAME_HEADER,
                            HANDOFF_PATH_HEADER,
                        ];
                        all.map(of).join(" ")
                    });
                    (got.unwrap_or_else(|_| "an error".into()), want.to_owned())
                }
                _ => panic!("{line}"),
            };
            if got != want {
                faults.push(format!("{line}\n  got {got}"));
            }
            read += 1;
        }
        assert!(faults.is_empty(), "{}", faults.join("\n"));
        assert!(read > 30, "{read}");
    }

    #[test]
    fn the_front_is_exactly_tenant_front_main() {
        assert_eq!(Caller::parse(Some("default/_front/main")), Caller::Front);
        assert_eq!(Caller::parse(Some("acme/_front/main")), Caller::Front);
        for odd in [
            "default/_front/main/x",
            "default/_front/other",
            "default/_front/",
            "default/_front",
            "/_front/main",
            "default/_Front/main",
            "default/_front/main%20",
            "_front/main",
        ] {
            assert_ne!(Caller::parse(Some(odd)), Caller::Front, "{odd}");
        }
    }

    #[test]
    fn an_actor_is_its_address_with_the_name_decoded() {
        assert_eq!(
            Caller::parse(Some("default/room/lobby")),
            actor("default", "room", "lobby")
        );
        assert_eq!(
            Caller::parse(Some("acme/kv/a%2Fb%20c")),
            actor("acme", "kv", "a/b c")
        );
        // The name keeps its own slashes, encoded or not.
        assert_eq!(
            Caller::parse(Some("acme/kv/a/b")),
            actor("acme", "kv", "a/b")
        );
    }

    #[test]
    fn absent_or_malformed_is_outside() {
        assert_eq!(Caller::parse(None), Caller::Outside);
        for odd in [
            "",
            "default",
            "default/room",
            "default/room/",
            "/room/lobby",
            "default//lobby",
            "default/Room/lobby",
            "default/9room/lobby",
            "default/room/bad%zz",
            "default/room/bad%2",
            "default/room/%ff",
        ] {
            assert_eq!(Caller::parse(Some(odd)), Caller::Outside, "{odd}");
        }
    }

    #[test]
    fn a_hand_off_names_the_actor_in_three_headers() {
        let r = hand_off("room", "lobby 1/a%\u{e9}", "/ws?user=alice");
        assert_eq!(r.status, 426);
        let header = |n: &str| {
            r.headers
                .iter()
                .find(|(k, _)| k == n)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(header(HANDOFF_CLASS_HEADER), Some("room"));
        // The vector the host's decoder reads back (ADR 0027).
        assert_eq!(header(HANDOFF_NAME_HEADER), Some("lobby%201%2Fa%25%C3%A9"));
        assert_eq!(header(HANDOFF_PATH_HEADER), Some("/ws?user=alice"));
        assert_eq!(
            percent_decode(&percent_encode("lobby 1/a%\u{e9}")).as_deref(),
            Some("lobby 1/a%\u{e9}")
        );
        assert_eq!(percent_encode("Az09-._~"), "Az09-._~");
        // A sign is not a digit.
        assert_eq!(percent_decode("a%+4"), None);
    }

    #[test]
    fn scheme_reads_the_first_forwarded_proto_value() {
        assert_eq!(scheme_of(None), "http");
        assert_eq!(scheme_of(Some("https")), "https");
        assert_eq!(scheme_of(Some("HTTPS")), "https");
        assert_eq!(scheme_of(Some(" https , http")), "https");
        assert_eq!(scheme_of(Some("http, https")), "http");
        assert_eq!(scheme_of(Some("")), "http");
        assert_eq!(scheme_of(Some("httpsx")), "http");
        assert_eq!(scheme_of(Some("wss")), "http");
    }

    #[test]
    fn unavailable_is_503_for_failed_and_timeout_without_the_detail() {
        for err in [
            CallError::Failed("front busy: too many front requests waiting on this actor".into()),
            CallError::Timeout,
        ] {
            let r = unavailable(&err);
            assert_eq!(r.status, 503);
            assert!(r.headers.contains(&("retry-after".into(), "1".into())));
            assert!(!String::from_utf8_lossy(&r.body).contains("busy"));
        }
        for err in [
            CallError::InvalidAddress("secret detail".into()),
            CallError::Reentrant,
            CallError::TooLarge,
        ] {
            let r = unavailable(&err);
            assert_eq!(r.status, 500);
            assert!(!r.headers.iter().any(|(n, _)| n == "retry-after"));
            assert!(!String::from_utf8_lossy(&r.body).contains("secret"));
        }
    }
}

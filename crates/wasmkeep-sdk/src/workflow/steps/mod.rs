//! Workflows that continue at a named step. The client is [`super::Client`].
//!
//! A handler can run twice. Both calls have the same [`Step::key`] and the
//! same work. Give that key to every outside service that acts on the call.
//! It must remember the answer and return it again for that key.

mod protocol;
mod run;
mod store;
pub(crate) use store::{ENGINE, HANDLER};

use self::run::Run;
use self::store::{Answer, Durable};
use super::{PREFIX, encode_status};
use crate::http::{self, Guest, IncomingRequest, Method, ResponseOutparam};
use crate::schema::Host;
use crate::{Actor, Caller, actors, alarms, caller, env, now_ms, storage, wire};

const MAX_BYTES: usize = 65_536;
const MAX_EVENTS: usize = 32;
const MAX_EVENT: usize = 4096;
const MAX_STEPS: u64 = 1024;
const MAX_DELAY: u64 = 365 * 86_400_000;

/// Work for one position. The same name can occur at several positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    /// The definition chosen when this run started.
    pub definition: String,
    /// Zero based.
    pub position: u64,
    pub name: String,
    /// A handler may run more than once. This key stays the same across attempts.
    pub key: String,
    pub input: Vec<u8>,
    pub signal: Signal,
}

/// What woke this step. An empty event is distinct from a timeout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Signal {
    None,
    Event(Vec<u8>),
    Timeout,
}

/// Where to continue. The input may differ from the saved result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Next {
    pub name: String,
    pub input: Vec<u8>,
}

/// When to continue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum After {
    Now,
    Sleep(u64),
    Wait { event: String, timeout_ms: u64 },
}

/// One answer to the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Move {
    Next {
        result: Vec<u8>,
        next: Next,
        after: After,
    },
    Done(Vec<u8>),
    /// Try the same position again. On the last failure, continue at
    /// `exhausted` if given, otherwise fail with `error`.
    Retry {
        error: String,
        exhausted: Option<Next>,
    },
    Fail(String),
}

impl Next {
    pub fn new(name: impl Into<String>, input: impl Into<Vec<u8>>) -> Self {
        Self {
            name: name.into(),
            input: input.into(),
        }
    }
}

impl Move {
    pub fn next(result: impl Into<Vec<u8>>, next: Next) -> Self {
        Self::Next {
            result: result.into(),
            next,
            after: After::Now,
        }
    }

    pub fn sleep(result: impl Into<Vec<u8>>, next: Next, delay_ms: u64) -> Self {
        Self::Next {
            result: result.into(),
            next,
            after: After::Sleep(delay_ms),
        }
    }

    pub fn wait(
        result: impl Into<Vec<u8>>,
        next: Next,
        event: impl Into<String>,
        timeout_ms: u64,
    ) -> Self {
        Self::Next {
            result: result.into(),
            next,
            after: After::Wait {
                event: event.into(),
                timeout_ms,
            },
        }
    }

    pub fn retry(error: impl Into<String>, exhausted: Option<Next>) -> Self {
        Self::Retry {
            error: error.into(),
            exhausted,
        }
    }

    fn exception(message: &str) -> Self {
        let message = if message.is_empty() {
            "handler failed"
        } else {
            message
        };
        Self::retry(&message[..message.floor_char_boundary(1024)], None)
    }
}

fn in_time(received: u64, deadline: u64) -> bool {
    received < deadline
}

/// A component that runs one named step per alarm.
#[derive(Debug)]
pub struct Engine;

fn required(key: &str) -> Result<String, String> {
    env::get(key).ok_or_else(|| format!("set {key} for this workflow class"))
}

fn start(input: Vec<u8>, now: u64) -> Result<Run, String> {
    let retention = env::get("RETENTION_MS").map_or(Ok(7 * 86_400_000), |s| {
        s.parse().map_err(|_| "invalid RETENTION_MS")
    })?;
    let id = wire::hex(&crate::wasi::random::random::get_random_bytes(16));
    let handler = required("HANDLER")?;
    if handler == actors::self_address().class {
        return Err("HANDLER must name another class".into());
    }
    Run::start(
        id,
        handler,
        required("DEFINITION")?,
        Next {
            name: required("FIRST")?,
            input,
        },
        retention,
        now,
    )
}

fn read(req: &IncomingRequest, limit: usize) -> Result<Vec<u8>, (u16, Vec<u8>)> {
    http::read_body_or_why(req, limit).map_err(|why| match why {
        http::NoBody::TooLarge => (413, format!("body exceeds {limit} bytes").into_bytes()),
        http::NoBody::Broken => (400, b"incomplete body".to_vec()),
    })
}

enum Command {
    Start(Vec<u8>),
    Status,
    Event(String, Vec<u8>),
    Cancel,
}

fn command(req: &IncomingRequest) -> Result<Command, (u16, Vec<u8>)> {
    let path = req.path_with_query().unwrap_or_default();
    let route = path.split('?').next().and_then(|p| p.strip_prefix(PREFIX));
    match (req.method(), route) {
        (Method::Post, Some("/start")) => Ok(Command::Start(read(req, MAX_BYTES)?)),
        (Method::Get, Some("/status")) => Ok(Command::Status),
        (Method::Post, Some("/cancel")) => Ok(Command::Cancel),
        (Method::Post, Some("/event")) => {
            let name = wire::query_param(&path, "name")
                .and_then(wire::unhex)
                .and_then(|b| String::from_utf8(b).ok())
                .filter(|s| protocol::name(s))
                .ok_or_else(|| (400, b"invalid event name".to_vec()))?;
            Ok(Command::Event(name, read(req, MAX_EVENT)?))
        }
        _ => Err((404, b"unknown workflow route".to_vec())),
    }
}

fn apply(
    db: &mut impl Durable,
    command: Command,
    now: u64,
    create: impl FnOnce(Vec<u8>, u64) -> Result<Run, String>,
) -> Answer {
    let mut run = match store::load(db)? {
        None => {
            let Command::Start(input) = command else {
                return Ok((404, b"no such workflow".to_vec()));
            };
            let new = create(input, now)?;
            store::save(db, &new, None)?;
            return Ok((200, encode_status(&new.status(now))));
        }
        Some(run) => run,
    };
    match command {
        Command::Start(_) | Command::Status => {}
        Command::Cancel if !run.finished() => {
            run.cancel(now);
            store::save(db, &run, None)?;
        }
        Command::Cancel => {}
        Command::Event(name, payload) => {
            if let Err(status) = run.event(name, payload, now) {
                let why = match status {
                    409 => "workflow finished",
                    429 => "workflow event queue full",
                    _ => "invalid workflow event",
                };
                return Ok((status, why.as_bytes().to_vec()));
            }
            store::save(db, &run, None)?;
            return Ok((200, vec![]));
        }
    }
    Ok((200, encode_status(&run.status(now))))
}

fn outcome(answer: Result<actors::Response, String>) -> Move {
    let error = match answer {
        Ok(actors::Response {
            status: 200,
            headers,
            body,
        }) if protocol::marked(&headers) => {
            return Move::decode(&body)
                .unwrap_or_else(|| Move::Fail("invalid or oversized step reply".into()));
        }
        Ok(actors::Response {
            status: 400 | 409 | 413 | 422,
            headers,
            ..
        }) if protocol::marked(&headers) => {
            return Move::Fail(
                "handler rejected work or returned an invalid or oversized reply".into(),
            );
        }
        Ok(actors::Response { status: 404, .. }) => {
            "handler missing for the pinned definition or step".into()
        }
        // A later handler did the work and stored a reply that this engine cannot read.
        Ok(actors::Response { status: 200, .. }) => {
            "handler answered without the version 1 header".into()
        }
        Ok(actors::Response { status, .. }) => format!("handler answered {status}"),
        Err(_) => "handler call failed".into(),
    };
    Move::Retry {
        error,
        exhausted: None,
    }
}

// The mailbox stays occupied until the answer is saved. A cancel queues
// behind this attempt. The next position always needs another alarm.
fn wake(
    db: &mut impl Durable,
    clock: impl Fn() -> u64,
    post: impl FnOnce(&str, &str, Vec<u8>) -> Result<actors::Response, String>,
) -> Result<(), String> {
    let Some(mut run) = store::load(db)? else {
        return Ok(());
    };
    let now = clock();
    if now < run.at {
        return store::save(db, &run, None);
    }
    if run.finished() {
        let status = post(&run.class, protocol::DELETE, run.id.into_bytes())?.status;
        if status != 200 {
            return Err(format!("handler cleanup answered {status}"));
        }
        return db.delete();
    }
    let step = run.begin(now).ok_or("workflow has no next step")?;
    store::save(db, &run, None)?;
    let answer = outcome(post(&run.class, protocol::RUN, step.encode()));
    let reply = answer.encode();
    let settled = run.answer(answer, clock());
    store::save(db, &run, settled.then_some((&step, reply)))
}

impl Actor for Engine {
    fn on_init() -> Result<(), String> {
        store::init(&mut Host, &ENGINE)
    }

    fn on_alarm() -> Result<(), String> {
        wake(&mut Host, now_ms, |class, path, body| {
            let address = format!("{class}/{}", actors::self_address().name);
            wire::call_known(&address, "POST", path.into(), vec![], body)
        })
    }
}

fn respond(out: ResponseOutparam, answer: Answer, handler: bool) {
    let (status, body) = answer.unwrap_or_else(|why| (500, why.into_bytes()));
    let mime = if status == 200 {
        "application/octet-stream"
    } else {
        "text/plain"
    };
    let mut headers = crate::headers::Headers::new();
    headers.set("content-type", mime);
    if handler {
        headers.set(protocol::HEADER, protocol::limits());
    }
    http::respond_headers(out, status, &headers, &body);
}

// A refused first request still ran on_init. Leave no empty database.
// A failed read or any saved row keeps the actor. Later forms must keep
// their replies in wasmkeep_step_reply, or this build deletes them.
fn discard_if_empty(sql: &str) {
    if storage::query(sql, &[]).is_ok_and(|rows| rows.values.is_empty()) {
        storage::delete_self();
    }
}

impl Guest for Engine {
    fn handle(req: IncomingRequest, out: ResponseOutparam) {
        let answer = || {
            let allowed = required("CALLER")?;
            let permit = match caller(&req) {
                Caller::Front => allowed == "front",
                Caller::Actor(a) => allowed != "front" && a.class == allowed,
                _ => false,
            };
            const ANY_RUN: &str = "SELECT 1 FROM wasmkeep_steps LIMIT 1";
            if !permit {
                discard_if_empty(ANY_RUN);
                return Ok((403, b"workflow caller refused".to_vec()));
            }
            let cmd = match command(&req) {
                Ok(cmd) => cmd,
                Err(reply) => {
                    discard_if_empty(ANY_RUN);
                    return Ok(reply);
                }
            };
            let reply = apply(&mut Host, cmd, now_ms(), start)?;
            if reply.0 == 404 {
                storage::delete_self();
            } else if reply.0 == 200 && alarms::get_alarm().is_none() {
                if let Some(run) = store::load(&mut Host)? {
                    alarms::set_alarm(run.at);
                }
                return Err("workflow lost its alarm".into());
            }
            Ok(reply)
        };
        respond(out, answer(), false);
    }
}

/// Initialize a handler actor's reply log in its `on_init`.
pub fn init_handler() -> Result<(), String> {
    store::init(&mut Host, &HANDLER)
}

/// Accept calls from the matching instance of `engine` only. Return `Ok(None)`
/// for a missing definition or name. The engine will try again.
///
/// **The handler can run twice.** Forward the same [`Step::key`] on every
/// attempt. An outside provider must apply the effect once per key.
/// Use plain SQL for local writes. This helper commits them with the full
/// answer, including a [`Move::Fail`]. It rolls them back on retry or error.
/// Leave transaction control and the actor's lifetime to this helper.
/// Use a dedicated actor. Cleanup deletes its database after retention.
pub fn handle(
    engine: &str,
    req: IncomingRequest,
    out: ResponseOutparam,
    work: impl FnOnce(&Step) -> Result<Option<Move>, String>,
) {
    // Wasm aborts on panic. Send the retry before the trap discards this
    // instance. The host delivers a completed response even on a trap.
    #[cfg(all(target_arch = "wasm32", panic = "abort"))]
    let out = std::cell::Cell::new(Some(out));
    let answer = || {
        const ANY_REPLY: &str = "SELECT 1 FROM wasmkeep_step_reply LIMIT 1";
        let own = actors::self_address();
        if !matches!(caller(&req), Caller::Actor(a) if a.class == engine && a.name == own.name) {
            discard_if_empty(ANY_REPLY);
            return Ok((403, b"step caller refused".to_vec()));
        }
        let path = req.path_with_query().unwrap_or_default();
        if !matches!(req.method(), Method::Post)
            || !matches!(path.as_str(), protocol::RUN | protocol::DELETE)
        {
            discard_if_empty(ANY_REPLY);
            return Ok((404, b"unknown step route".to_vec()));
        }
        let body = match read(&req, protocol::MAX_FRAME) {
            Ok(b) => b,
            Err(reply) => return Ok(reply),
        };
        if path == protocol::DELETE {
            return store::forget(&mut Host, &body);
        }
        store::handle(&mut Host, &body, |_, step| {
            #[cfg(all(target_arch = "wasm32", panic = "abort"))]
            {
                thread_local! {
                    static OUTPUT: std::cell::Cell<Option<ResponseOutparam>> = const { std::cell::Cell::new(None) };
                }
                OUTPUT.set(out.take());
                let previous = std::panic::take_hook();
                std::panic::set_hook(Box::new(|info| {
                    if let Some(out) = OUTPUT.take() {
                        let _ = storage::exec("ROLLBACK", &[]);
                        let reply = Move::exception(info.payload_as_str().unwrap_or_default());
                        respond(out, Ok((200, reply.encode())), true);
                    }
                }));
                let result = work(step);
                std::panic::set_hook(previous);
                out.set(OUTPUT.take());
                result
            }
            #[cfg(not(all(target_arch = "wasm32", panic = "abort")))]
            work(step)
        })
    };
    let result = answer();
    #[cfg(all(target_arch = "wasm32", panic = "abort"))]
    let Some(out) = out.take() else { return };
    respond(out, result, true);
}

#[cfg(test)]
mod tests;

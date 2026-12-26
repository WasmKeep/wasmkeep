//! The pusher (ADR 0040, section 13): the room's rounds, children, relays
//! and scaling, in a class of their own. It pulls from the room and pushes
//! to relays and edges; the room never calls it.
use super::*;
use crate::wire::{self, Reader, Writer};
const PREFIX: &str = "/wasmkeep-room/v1/";
/// The pusher's only path: a join's poke (empty body) or a publish's (`u64` 1).
pub(super) const POKE: &str = "/wasmkeep-pusher/v1/poke";
/// The longest name of a client that it takes.
const NAME: usize = 2048;
/// An edge's status and body, or why there is none.
type Answer = Result<(u16, Vec<u8>), String>;
/// What the edges answered to [`DISCONNECT`], each with its address: the sum, or the status
/// and the text of what went wrong. An edge that did not do it is an error, never a zero.
pub(super) fn disconnected(answers: Vec<(String, Answer)>) -> Result<(u64, u64), (u16, String)> {
    let (mut closed, mut moved, mut wrong) = (0u64, 0u64, None);
    for (edge, answer) in answers {
        let said = match answer {
            Ok((200, body)) => {
                let body = std::str::from_utf8(&body).ok();
                let body = body.and_then(crate::json::parse_unique);
                let counted = body.and_then(|j| {
                    let n = |key: &str| super::edge::number(&j, key).ok();
                    n("closed").zip(n("moved"))
                });
                match counted {
                    Some((c, m)) => {
                        closed = closed.saturating_add(c);
                        moved = moved.saturating_add(m);
                        continue;
                    }
                    None => (503, format!("{edge} answered what nobody can read")),
                }
            }
            Ok((400 | 404, _)) => (
                501,
                format!(
                    "{edge} is from an SDK before 0.22 and disconnects nobody: deploy its class again"
                ),
            ),
            Ok((status, _)) => (503, format!("{edge} answered {status}")),
            Err(why) => (503, format!("{edge} was not reached: {why}")),
        };
        // What asking again does not mend is told first.
        if wrong.as_ref().is_none_or(|(status, _)| *status > said.0) {
            wrong = Some(said);
        }
    }
    match wrong {
        Some((status, why)) => Err((status, format!("{why}. Others may be done: ask again"))),
        None => Ok((closed, moved)),
    }
}
fn bad() -> String {
    "invalid pull answer".into()
}
fn number(r: &mut Reader<'_>) -> Result<u64, String> {
    r.u64().ok_or_else(bad)
}
fn flag(r: &mut Reader<'_>) -> Result<bool, String> {
    match number(r)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(bad()),
    }
}
fn text(r: &mut Reader<'_>) -> Result<String, String> {
    String::from_utf8(r.bytes().ok_or_else(bad)?.to_vec()).map_err(|_| bad())
}
/// The room's `pull` and `adopt`, over calls: the pusher's [`Source`].
#[derive(Debug, Clone)]
pub struct Pulled {
    room: String,
}
impl Pulled {
    pub fn new(room: impl Into<String>) -> Self {
        Self { room: room.into() }
    }
    fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, String> {
        let r = wire::call(&self.room, "POST", format!("{PREFIX}{op}"), vec![], body)?;
        if r.status != 200 {
            let detail = String::from_utf8_lossy(&r.body[..r.body.len().min(200)]).into_owned();
            return Err(format!("room answered {}: {detail}", r.status));
        }
        Ok(r.body)
    }
    /// Section 13's migration steps: 0 reads, 1 hands over, 2 retires.
    pub fn adopt(&self, kind: u64, directory: &str, edges: &[String]) -> Result<Vec<u8>, String> {
        let mut w = Writer::default();
        w.u64(kind);
        if kind == 1 {
            w.bytes(directory.as_bytes()).u64(edges.len() as u64);
            for e in edges {
                w.bytes(e.as_bytes());
            }
        }
        self.call("adopt", w.finish())
    }
}
impl Source for Pulled {
    fn pull(
        &mut self,
        after: Option<Position>,
        budget: usize,
        idle: bool,
        _now: u64,
    ) -> Result<Pull, String> {
        let mut w = Writer::default();
        w.u64(u64::from(after.is_some()));
        if let Some(p) = after {
            w.u64(p.e).u64(p.n);
        }
        w.u64(budget as u64).u64(u64::from(idle));
        let body = self.call("pull", w.finish())?;
        let mut r = Reader::new(&body);
        let mut pull = Pull {
            e: number(&mut r)?,
            base: number(&mut r)?,
            first: number(&mut r)?,
            head: number(&mut r)?,
            recover: flag(&mut r)?,
            messages: vec![],
        };
        let n = number(&mut r)?;
        if n > 513 {
            return Err(bad());
        }
        for i in 0..n {
            let position = Position {
                e: number(&mut r)?,
                n: number(&mut r)?,
            };
            let base = number(&mut r)?;
            let at = number(&mut r)?;
            let id = if flag(&mut r)? {
                Some(text(&mut r)?)
            } else {
                None
            };
            let body = text(&mut r)?;
            if Some(position.n) != pull.first.checked_add(i) {
                return Err(bad());
            }
            pull.messages.push((
                Message {
                    position,
                    at,
                    id,
                    body,
                },
                base,
            ));
        }
        if !r.is_empty() {
            return Err(bad());
        }
        Ok(pull)
    }
}
/// After a round whose next alarm is not 20 ms away, the pusher tells the
/// room it stops clocking itself: the room then asks publishers' fronts to
/// poke it. A head that moved meanwhile keeps the 20 ms clock instead.
/// A pusher that went idle after delivering something new keeps one alarm
/// this much later: a poke lost while it could not be reached (its node
/// died between a publish and its round) is caught up then.
pub const SAFETY_ROUND: u64 = 5000;
/// While its group holds sockets, an idle pusher always keeps one durable
/// alarm at most this far out: an acknowledged publish whose poke was lost
/// (a node death, a failed call) is delivered by then even if nothing
/// else ever comes. An empty group keeps none (ADR 0040, section 13).
pub const IDLE_ROUND: u64 = 60_000;
thread_local! {
    static SAFE: std::cell::Cell<Option<Position>> = const { std::cell::Cell::new(None) };
    static IDLE_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(IDLE_ROUND) };
    /// The idle position as stored; `None` until this instance read it.
    static KEPT: std::cell::Cell<Option<Option<Position>>> = const { std::cell::Cell::new(None) };
}
/// Where every child stood when this pusher last went idle: kept in its
/// own SQLite (a plain write, at most one per burst), so a cold start can
/// give it to its children (ADR 0040, section 13). The first call of an
/// instance reads it; later calls answer `None`. Best effort: a missing
/// table or a failed read is no position, a header-only first push.
pub fn wake_position() -> Option<Position> {
    if KEPT.get().is_some() {
        return None;
    }
    let p = crate::storage::query("SELECT e,n FROM wasmkeep_pusher_idle WHERE id=1", &[])
        .ok()
        .and_then(|r| {
            let row = r.values.first()?;
            Some(Position {
                e: u64::try_from(row.first()?.as_i64()?).ok()?,
                n: u64::try_from(row.get(1)?.as_i64()?).ok()?,
            })
        });
    KEPT.set(Some(p));
    // It is stored as the pusher goes idle, with an alarm at most `SAFETY_ROUND`
    // later. If that alarm woke this instance, its round is the safety round: not
    // to be asked for again, by each instance after the last, while the group is
    // empty.
    if p.is_some() {
        SAFE.set(p);
    }
    p
}
/// Stores or clears the idle position when it changes. A failed write is
/// ignored: it only leaves the next cold start without a position.
fn keep_idle(p: Option<Position>) {
    if KEPT.get() == Some(p) {
        return;
    }
    let sql = |s: &str, v: &[crate::Value]| crate::storage::exec(s, v).map(|_| ());
    let written = match p {
        Some(p) => sql(
            "CREATE TABLE IF NOT EXISTS wasmkeep_pusher_idle(id INTEGER PRIMARY KEY CHECK(id=1),e INTEGER NOT NULL,n INTEGER NOT NULL)",
            &[],
        )
        .and_then(|()| {
            sql(
                "INSERT INTO wasmkeep_pusher_idle(id,e,n) VALUES(1,?1,?2) ON CONFLICT(id) DO UPDATE SET e=excluded.e,n=excluded.n",
                &[
                    i64::try_from(p.e).unwrap_or(i64::MAX).into(),
                    i64::try_from(p.n).unwrap_or(i64::MAX).into(),
                ],
            )
        }),
        // No table yet: nothing to clear.
        None => sql("DELETE FROM wasmkeep_pusher_idle", &[]).or(Ok(())),
    };
    if written.is_ok() {
        KEPT.set(Some(p));
    }
}
pub(super) fn idle(source: &mut impl Source, result: RoundResult, now: u64) {
    if result.next.is_some_and(|at| at <= now.saturating_add(20)) {
        // Busy: a cold start must not believe the children still there.
        keep_idle(None);
        return;
    }
    let keep = |delay: u64| {
        let at = now.saturating_add(delay);
        if result.next.is_none_or(|n| n > at) {
            crate::alarms::set_alarm(at);
        }
    };
    let idle_ms = IDLE_MS.get();
    let pulled = source.pull(result.delivered, 0, true, now);
    // Idle with every child acknowledged at the head: where a cold start
    // puts them. Anything else clears it.
    keep_idle(pulled.as_ref().ok().and_then(|h| {
        result
            .settled
            .filter(|p| p.e == h.e && p.n == h.head && result.delivered == Some(*p))
    }));
    match pulled {
        Ok(h) => {
            if result
                .delivered
                .is_some_and(|d| d.e != h.e || d.n != h.head)
            {
                keep(20);
            } else if result
                .delivered
                .is_some_and(|d| SAFE.get().is_none_or(|s| s.n != d.n))
            {
                // By the number alone: a room that wakes opens an epoch, and that
                // is no message whose poke could be lost.
                SAFE.set(result.delivered);
                keep(SAFETY_ROUND.min(idle_ms));
            } else if result.occupied {
                keep(idle_ms);
            }
        }
        // The room is unreachable: it cannot ask for a poke, so keep a clock.
        Err(_) => keep(1000),
    }
}
#[cfg(feature = "actor")]
pub mod handler {
    //! Delegate a pusher class's `on_alarm` to [`round`] (fixed edges) or
    //! [`scaling`], and its `handle` to [`handle`] (the poke).
    use super::*;
    thread_local! {
        static LAST_ROUND: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
        static ROOM_CLASS: std::cell::RefCell<String> = std::cell::RefCell::new("room".into());
    }
    /// The longest an idle pusher with sockets waits for its next round
    /// ([`IDLE_ROUND`], 60 s); tests shorten it. For this instance:
    /// call it in each event, not in `on-init`, which runs once for a component.
    pub fn idle_period(ms: u64) {
        IDLE_MS.set(ms);
    }
    /// The room's class, `room` by default: the pusher `pusher/lobby` pulls
    /// from `<class>/lobby`. Nodes keep the classes `room` and `pusher`
    /// apart at wake-up (ADR 0041); classes named otherwise are not kept
    /// apart. For this instance:
    /// call it in each event, not in `on-init`, which runs once for a component.
    pub fn room_class(class: &str) {
        ROOM_CLASS.set(class.into());
    }
    /// The room this pusher pulls from.
    pub fn room() -> Pulled {
        Pulled::new(format!(
            "{}/{}",
            ROOM_CLASS.with_borrow(Clone::clone),
            crate::actors::self_address().name
        ))
    }
    /// A fixed-edge round (R3) from the pusher's alarm.
    pub fn round(round: &mut Round) -> Result<(), String> {
        let now = crate::now_ms();
        LAST_ROUND.set(Some(now));
        let mut source = room();
        if let Some(p) = wake_position() {
            round.wake_at(p);
        }
        let result = round.run(&mut source, now)?;
        idle(&mut source, result, now);
        Ok(())
    }
    /// The scaled group (R4/R5) from the pusher's alarm: a 0.6.0 room's
    /// state moves over first (section 13), then a round and a scale step.
    pub fn scaling(scale: &mut Scaling, round: &mut Round) -> Result<(), String> {
        let now = crate::now_ms();
        LAST_ROUND.set(Some(now));
        let mut source = room();
        if !scale.migrate(&source, now)? {
            return Ok(());
        }
        if let Some(p) = wake_position() {
            round.wake_at(p);
        }
        let result = scale.run(round, &mut source, now)?;
        idle(&mut source, result, now);
        Ok(())
    }
    /// A join's poke: a round now, at most one a second. A publish's poke:
    /// the round 20 ms from now, bringing a later alarm in.
    pub fn poke(publish: bool) {
        let now = crate::now_ms();
        let at = crate::alarms::get_alarm();
        if publish {
            if at.is_none_or(|at| at > now.saturating_add(20)) {
                crate::alarms::set_alarm(now.saturating_add(20));
            }
        } else if LAST_ROUND
            .get()
            .is_none_or(|last| now.saturating_sub(last) > 1000)
            && at.is_none()
        {
            crate::alarms::set_alarm(now);
        }
    }
    /// Closes every connection of the client named in the request, at `edges`: those that
    /// may have it, by the point of its name ([`ScaleHost::edges_at`]).
    fn disconnect(
        body: Option<Vec<u8>>,
        out: crate::http::ResponseOutparam,
        edges: impl FnOnce(u64) -> Result<Vec<String>, String>,
    ) {
        let name = body.and_then(|b| {
            let mut r = Reader::new(&b);
            let name = String::from_utf8(r.bytes()?.to_vec()).ok()?;
            (r.is_empty() && !name.is_empty() && name.len() <= NAME).then_some(name)
        });
        let Some(name) = name else {
            return crate::http::respond(
                out,
                400,
                "text/plain",
                b"a client's name, at most 2048 bytes",
            );
        };
        let edges = match edges(crate::directory::point(name.as_bytes())) {
            Ok(edges) => edges,
            Err(why) => return crate::http::respond(out, 503, "text/plain", why.as_bytes()),
        };
        let request = crate::actors::Request {
            method: "POST".into(),
            path: "/wasmkeep-edge/v1/disconnect".into(),
            headers: vec![],
            body: name.into_bytes(),
        };
        let mut answers = vec![];
        // As many as one batch of calls takes.
        for some in edges.chunks(16) {
            let calls: Vec<_> = some.iter().map(|e| (e.clone(), request.clone())).collect();
            let answered = crate::calls::call_many(&calls);
            answers.extend(some.iter().zip(answered).map(|(edge, answer)| {
                let answer = answer
                    .map_err(|e| wire::call_failed(edge, e))
                    .and_then(|r| wire::known(edge, r))
                    .map(|r| (r.status, r.body));
                (edge.clone(), answer)
            }));
        }
        match disconnected(answers) {
            Ok((closed, moved)) => {
                let mut w = Writer::default();
                w.u64(closed).u64(moved);
                crate::http::respond(out, 200, "application/octet-stream", &w.finish());
            }
            Err((status, why)) => {
                crate::http::respond(out, status, "text/plain", why.as_bytes());
            }
        }
    }
    /// [`handle`], and the room client's `disconnect`: `edges` are those that may have a
    /// client, given its name's point ([`ScaleHost::edges_at`], or all of a fixed list).
    pub fn handle_at(
        req: crate::http::IncomingRequest,
        out: crate::http::ResponseOutparam,
        edges: impl FnOnce(u64) -> Result<Vec<String>, String>,
    ) {
        if wire::caller(&req).is_some()
            && matches!(req.method(), crate::http::Method::Post)
            && req.path_with_query().as_deref() == Some(DISCONNECT)
        {
            return disconnect(crate::http::read_body(&req, NAME + 4), out, edges);
        }
        handle(req, out);
    }
    pub fn handle(req: crate::http::IncomingRequest, out: crate::http::ResponseOutparam) {
        if wire::caller(&req).is_none() {
            crate::http::respond(out, 403, "text/plain", b"inside callers only");
            return;
        }
        if !matches!(req.method(), crate::http::Method::Post) {
            crate::http::respond(out, 405, "text/plain", b"POST required");
            return;
        }
        if req.path_with_query().as_deref() != Some(POKE) {
            crate::http::respond(out, 404, "text/plain", b"unknown pusher path");
            return;
        }
        let body = crate::http::read_body(&req, 64);
        let publish = match body.as_deref() {
            Some([]) => Some(false),
            Some(b) => {
                let mut r = Reader::new(b);
                (r.u64() == Some(1) && r.is_empty()).then_some(true)
            }
            None => None,
        };
        match publish {
            Some(publish) => {
                poke(publish);
                crate::http::respond(out, 200, "text/plain", b"");
            }
            None => crate::http::respond(out, 400, "text/plain", b"invalid poke"),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::disconnected;

    /// What the edges said, in the pusher's words: a sum only if each of them did it.
    #[test]
    fn an_edge_that_was_not_reached_is_never_a_zero() {
        let ok =
            |c: u64, m: u64| Ok((200, format!(r#"{{"closed":{c},"moved":{m}}}"#).into_bytes()));
        let at = |name: &str, answer| (format!("edge/{name}"), answer);
        let status = |s: u16| Ok((s, vec![]));
        assert_eq!(disconnected(vec![]), Ok((0, 0)));
        assert_eq!(
            disconnected(vec![at("a", ok(1, 0)), at("b", ok(2, 7))]),
            Ok((3, 7))
        );
        let wrong = |answers| {
            disconnected(answers).map_err(|(status, why)| {
                assert!(why.ends_with(". Others may be done: ask again"), "{why}");
                (status, why.split(". ").next().map(str::to_owned))
            })
        };
        let says = |status, why: &str| Err((status, Some(why.to_owned())));
        let lost = || Err("call to edge/b timed out".to_owned());
        assert_eq!(
            wrong(vec![at("a", ok(1, 0)), at("b", lost())]),
            says(503, "edge/b was not reached: call to edge/b timed out")
        );
        assert_eq!(
            wrong(vec![at("a", status(409))]),
            says(503, "edge/a answered 409")
        );
        assert_eq!(
            wrong(vec![at("a", status(403)), at("b", ok(1, 0))]),
            says(503, "edge/a answered 403")
        );
        assert_eq!(
            wrong(vec![at("a", Ok((200, b"{}".to_vec())))]),
            says(503, "edge/a answered what nobody can read")
        );
        // Asking again does not mend an old edge: that is told, whatever else went wrong.
        let old =
            "edge/c is from an SDK before 0.22 and disconnects nobody: deploy its class again";
        for s in [400, 404] {
            assert_eq!(
                wrong(vec![at("b", lost()), at("c", status(s))]),
                says(501, old)
            );
            assert_eq!(
                wrong(vec![at("c", status(s)), at("b", lost())]),
                says(501, old)
            );
        }
    }
}

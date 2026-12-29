//! Bounded memory delivery; never calls another actor or writes stream state.
use super::Position;
use crate::json::{self, Json};
use std::collections::{BTreeMap, VecDeque};
#[derive(Debug, Clone)]
pub struct Item {
    /// Original R2 identity for retained messages in a newer round.
    pub epoch: Option<super::Epoch>,
    pub at: u64,
    pub id: Option<String>,
    pub body: String,
}
impl Item {
    pub(super) fn json(&self) -> String {
        let mut s = format!("{{\"a\":{},\"d\":", self.at);
        json::write_str(&mut s, &self.body);
        if let Some(id) = &self.id {
            s.push_str(",\"i\":");
            json::write_str(&mut s, id);
        }
        if let Some(e) = self.epoch {
            s.push_str(&format!(",\"e\":{},\"b\":{}", e.e, e.base));
        }
        s.push('}');
        s
    }
}
#[derive(Debug, Clone)]
pub struct Push {
    /// The history still has rows whose epoch boundaries have expired.
    pub recover: bool,
    pub e: u64,
    pub base: u64,
    pub first: u64,
    pub head: u64,
    pub messages: Vec<Item>,
}
impl Push {
    pub fn encode(&self) -> String {
        format!(
            "{{\"e\":{},\"b\":{},\"first\":{},\"head\":{},\"messages\":[{}],\"recover\":{}}}",
            self.e,
            self.base,
            self.first,
            self.head,
            self.messages
                .iter()
                .map(Item::json)
                .collect::<Vec<_>>()
                .join(","),
            self.recover
        )
    }
    pub fn decode(s: &str) -> Result<Self, String> {
        let j = json::parse_unique(s).ok_or("invalid push")?;
        let Some(Json::Array(items)) = j.get("messages") else {
            return Err("invalid push messages".into());
        };
        if items.len() > 512 || s.len() > 1024 * 1024 {
            return Err("invalid push size".into());
        }
        let p = Self {
            recover: match j.get("recover") {
                None => false,
                Some(Json::Bool(b)) => *b,
                _ => return Err("invalid recovery flag".into()),
            },
            e: number(&j, "e")?,
            base: number(&j, "b")?,
            first: number(&j, "first")?,
            head: number(&j, "head")?,
            messages: items
                .iter()
                .map(|m| {
                    Ok(Item {
                        epoch: match (m.get("e"), m.get("b")) {
                            (None, None) => None,
                            (Some(_), Some(_)) => Some(super::Epoch {
                                e: number(m, "e")?,
                                base: number(m, "b")?,
                            }),
                            _ => return Err("invalid item epoch".into()),
                        },
                        at: number(m, "a")?,
                        body: string(m, "d")?.into(),
                        id: match m.get("i") {
                            Some(Json::String(s)) => Some(s.clone()),
                            None => None,
                            _ => return Err("invalid id".into()),
                        },
                    })
                })
                .collect::<Result<_, String>>()?,
        };
        if p.first == 0
            || p.base > p.head
            || (!p.messages.is_empty()
                && p.first.saturating_add(p.messages.len() as u64 - 1) > p.head)
        {
            return Err("invalid push position".into());
        }
        for (i, m) in p.messages.iter().enumerate() {
            if m.body.len() > 65536
                || m.id.as_ref().is_some_and(|s| s.len() > 64)
                || m.epoch
                    .is_some_and(|e| e.e > p.e || e.base >= p.first + i as u64)
            {
                return Err("invalid push item".into());
            }
        }
        Ok(p)
    }
}
pub(super) fn number(j: &Json, key: &str) -> Result<u64, String> {
    match j.get(key) {
        Some(Json::Number(n))
            if n.is_finite() && *n >= 0.0 && *n <= 9007199254740991.0 && n.fract() == 0.0 =>
        {
            Ok(*n as u64)
        }
        _ => Err(format!("invalid {key}")),
    }
}
pub(super) fn string<'a>(j: &'a Json, key: &str) -> Result<&'a str, String> {
    match j.get(key) {
        Some(Json::String(s)) => Ok(s),
        _ => Err(format!("invalid {key}")),
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum SendResult {
    Ok,
    Gone,
    Backpressure,
}
pub trait SocketIo {
    fn send(&mut self, id: u64, text: &str) -> SendResult;
    fn close(&mut self, id: u64, code: u16);
}
#[derive(Debug, Default)]
pub struct HostSockets;
impl SocketIo for HostSockets {
    fn send(&mut self, id: u64, text: &str) -> SendResult {
        match crate::websockets::send(id, &crate::Message::Text(text.into())) {
            Ok(()) => SendResult::Ok,
            Err(crate::websockets::SendError::Backpressure) => SendResult::Backpressure,
            Err(_) => SendResult::Gone,
        }
    }
    fn close(&mut self, id: u64, code: u16) {
        let why = match code {
            4802 => "slow",
            ENDED => "access ended",
            _ => "moved",
        };
        crate::websockets::close(id, code, why);
    }
}
#[derive(Debug)]
pub(super) struct Buffered {
    n: u64,
    e: u64,
    base: u64,
    json: String,
}
#[derive(Debug)]
struct Cursor {
    n: u64,
    lagging: bool,
    stalled: bool,
    /// Opened before the edge knew a head: told `n: null`, the client
    /// checks its position over HTTP. A head, stored or pushed, places it.
    unplaced: bool,
}
impl Cursor {
    fn at(n: u64) -> Self {
        Self {
            n,
            lagging: false,
            stalled: false,
            unplaced: false,
        }
    }
}
/// The close code for a client whose access the app took away (ADR 0050, section 3).
pub(super) const ENDED: u16 = 4403;
/// How long an edge refuses a client after [`Edge::disconnect`]: a join that the front
/// allowed a moment before may still come.
pub(super) const REFUSED_MS: u64 = 30_000;
#[derive(Debug, Default)]
pub struct Edge {
    pub head: Option<Position>,
    pub floor: u64,
    /// A push came since this instance started. A head before it is a
    /// stored one (`init`, `range`, `drain`), with nothing buffered.
    pushed: bool,
    pub(super) buffer: VecDeque<Buffered>,
    size: usize,
    cursors: BTreeMap<u64, Cursor>,
    points: BTreeMap<u64, u64>,
    /// Whose connection it is. In memory: after a hibernation nobody knows.
    pub(super) names: BTreeMap<u64, String>,
    /// Who was disconnected, and until when they are refused.
    pub(super) ended: Vec<(String, u64)>,
    slow: u64,
    opens: u64,
    refusals: [u64; 3],
}
#[derive(Debug)]
pub struct Ack {
    pub position: Position,
    pub sockets: usize,
    pub lagging: usize,
    pub stalled: usize,
    pub slow: u64,
    pub opens: u64,
    pub refusals: [u64; 3],
}
impl Ack {
    pub fn encode(&self) -> String {
        format!(
            "{{\"e\":{},\"n\":{},\"sockets\":{},\"lagging\":{},\"stalled\":{},\"slow\":{},\"opens\":{},\"refusals\":{{\"unknown\":{},\"moved\":{},\"full\":{}}}}}",
            self.position.e,
            self.position.n,
            self.sockets,
            self.lagging,
            self.stalled,
            self.slow,
            self.opens,
            self.refusals[0],
            self.refusals[1],
            self.refusals[2]
        )
    }
}
impl Edge {
    pub fn set_point(&mut self, id: u64, point: u64) {
        self.points.insert(id, point);
    }
    pub fn set_name(&mut self, id: u64, name: String) {
        self.names.insert(id, name);
    }
    /// Closes every connection of `name` with [`ENDED`], and those that nobody knows any
    /// more with 4801: they join again through the front, which refuses `name` by now, and
    /// miss nothing. How many of each. The range does it so too ([`Edge::range`]).
    pub fn disconnect(
        &mut self,
        name: &str,
        now: u64,
        ids: &[u64],
        io: &mut impl SocketIo,
    ) -> (u64, u64) {
        self.ended
            .retain(|(who, until)| who != name && *until > now);
        self.ended
            .push((name.into(), now.saturating_add(REFUSED_MS)));
        let (mut closed, mut moved) = (0, 0);
        for id in ids {
            match self.names.get(id) {
                Some(who) if who == name => {
                    io.close(*id, ENDED);
                    closed += 1;
                }
                Some(_) => continue,
                None => {
                    io.close(*id, 4801);
                    moved += 1;
                }
            }
            self.forget(*id);
        }
        (closed, moved)
    }
    /// Whether `name` was disconnected a moment ago.
    pub fn refuses(&self, name: &str, now: u64) -> bool {
        self.ended
            .iter()
            .any(|(who, until)| who == name && now < *until)
    }
    /// A range that contains the one the edge held (a merge's neighbour,
    /// or a call replayed): every socket it holds was admitted under the
    /// old range, so one whose point this instance does not know (it woke
    /// after the socket opened, and points are memory only) stays. One
    /// whose known point falls outside is closed as by [`Edge::range`].
    pub fn widen(&mut self, lo: u64, hi: Option<u64>, ids: &[u64], io: &mut impl SocketIo) {
        for id in ids {
            if self
                .points
                .get(id)
                .is_some_and(|p| *p < lo || hi.is_some_and(|hi| *p >= hi))
            {
                io.close(*id, 4801);
                self.forget(*id);
            }
        }
    }
    pub fn range(
        &mut self,
        lo: u64,
        hi: Option<u64>,
        drain: bool,
        ids: &[u64],
        io: &mut impl SocketIo,
    ) {
        for id in ids {
            if drain
                || self
                    .points
                    .get(id)
                    .is_none_or(|p| *p < lo || hi.is_some_and(|hi| *p >= hi))
            {
                io.close(*id, 4801);
                self.forget(*id);
            }
        }
    }
    pub fn open(&mut self, id: u64, position: Option<Position>, io: &mut impl SocketIo) -> bool {
        if self.cursors.len() >= 500 {
            self.refuse(2);
            return false;
        }
        let resume = self
            .head
            .zip(position)
            .is_some_and(|(h, p)| p.e == h.e && p.n >= self.floor && p.n <= h.n);
        let n = if resume {
            position.map_or(0, |p| p.n)
        } else {
            self.head.map_or(0, |p| p.n)
        };
        self.opens += 1;
        self.cursors.insert(
            id,
            Cursor {
                unplaced: self.head.is_none(),
                ..Cursor::at(n)
            },
        );
        let ready = if self.head.is_none() || (position.is_some() && !resume) {
            "null".into()
        } else {
            n.to_string()
        };
        let _ = io.send(
            id,
            &format!(
                "{{\"t\":\"ready\",\"e\":{},\"n\":{ready}}}",
                self.head.map_or(0, |p| p.e)
            ),
        );
        self.deliver(id, io);
        true
    }
    pub(super) fn refuse(&mut self, reason: usize) {
        self.refusals[reason] += 1;
    }
    pub fn forget(&mut self, id: u64) {
        self.cursors.remove(&id);
        self.points.remove(&id);
        self.names.remove(&id);
    }
    /// The head of a stored configuration (`init`, `range`, `drain`), on an
    /// edge that knows none: clients that open now resume from it. Sockets
    /// kept through a hibernation, and those that opened before it (told
    /// `n: null`), are left to the first push, which places them where the
    /// stream it carries starts.
    pub fn stored(&mut self, h: Position) {
        if self.head.is_none() {
            self.head = Some(h);
            self.floor = h.n;
        }
    }
    /// Sockets with no cursor start at the head once a push has come;
    /// before it, the first push places them ([`Edge::receive`]).
    pub fn adopt(&mut self, ids: &[u64]) {
        if let Some(h) = self.head.filter(|_| self.pushed) {
            for id in ids {
                self.cursors.entry(*id).or_insert(Cursor::at(h.n));
            }
        }
    }
    /// The first push's placement, at `h` (the head it starts from: before
    /// its messages, or the head of a header-only one). Sockets opened before
    /// any head are fetching their position over HTTP: live frames follow
    /// from there. Sockets kept through a hibernation start there too. With
    /// no messages to show it, each of both is told with one `ready` carrying
    /// `b`: a socket that opened before read the head over HTTP, and what was
    /// published between that and this push is in neither.
    fn place(&mut self, p: &Push, h: Position, kept: &[u64], io: &mut impl SocketIo) {
        let mut told = kept.to_vec();
        for (id, c) in self.cursors.iter_mut().filter(|(_, c)| c.unplaced) {
            *c = Cursor::at(h.n);
            told.push(*id);
        }
        if !p.messages.is_empty() {
            // Its frames carry each message's own position (and epoch):
            // rules 2 and 3 apply, one frame per socket.
            for id in kept {
                self.cursors.insert(*id, Cursor::at(h.n));
            }
            return;
        }
        told.sort_unstable();
        told.dedup();
        let ready = format!(
            "{{\"t\":\"ready\",\"e\":{},\"b\":{},\"n\":{}}}",
            h.e, p.base, h.n
        );
        for id in told {
            match io.send(id, &ready) {
                SendResult::Ok => {
                    self.cursors.insert(id, Cursor::at(h.n));
                }
                // Like a `behind` that cannot be queued: the client would
                // never learn where it stands.
                SendResult::Backpressure => {
                    io.close(id, 4802);
                    self.slow += 1;
                }
                SendResult::Gone => {}
            }
        }
    }
    /// Always answered: a pong needs no head (`n: null` before the first push).
    pub fn ping(&mut self, id: u64, io: &mut impl SocketIo) {
        let _ = io.send(
            id,
            &match self.head {
                Some(h) => format!("{{\"t\":\"pong\",\"e\":{},\"n\":{}}}", h.e, h.n),
                None => "{\"t\":\"pong\",\"e\":0,\"n\":null}".into(),
            },
        );
        self.deliver(id, io);
    }
    /// A push from the room or a relay, `ids` the host's sockets.
    ///
    /// The first push since this instance started (after a wake from
    /// hibernation, sockets with no cursor) places those sockets at
    /// `first - 1`, so the messages it carries go out, their frames saying
    /// where they stand. A header-only one has nothing to send, so it tells
    /// each of them the edge's head with a `ready` carrying `b`: a client
    /// whose own position is lower fetches the rest over HTTP, one that
    /// missed nothing makes no request (ADR 0040, section 5). A head stored
    /// by `init`, `range` or `drain` before it does not change this.
    pub fn receive(&mut self, p: &Push, ids: &[u64], io: &mut impl SocketIo) -> Ack {
        let mut ack = if self.pushed {
            self.adopt(ids);
            self.push(p, io)
        } else {
            let kept: Vec<u64> = ids
                .iter()
                .copied()
                .filter(|id| !self.cursors.contains_key(id))
                .collect();
            self.take(p, &kept, io)
        };
        // A push from an older epoch is answered before the sockets kept
        // through a wake are placed (none is closed then): the host's
        // count is the floor, so an edge holding sockets never answers 0
        // (the scale pass merges only an edge that answered 0 for its
        // whole window).
        if !self.pushed {
            ack.sockets = ack.sockets.max(ids.len());
        }
        ack
    }
    pub fn push(&mut self, p: &Push, io: &mut impl SocketIo) -> Ack {
        self.take(p, &[], io)
    }
    /// A push; on the first one, `kept` are the sockets to place.
    fn take(&mut self, p: &Push, kept: &[u64], io: &mut impl SocketIo) -> Ack {
        if self.head.is_some_and(|h| p.e < h.e) {
            return self.answer();
        }
        let first_push = !std::mem::replace(&mut self.pushed, true);
        let mut h = self.head.unwrap_or(Position {
            e: p.e,
            n: if p.messages.is_empty() {
                p.head
            } else {
                p.first.saturating_sub(1)
            },
        });
        if self.head.is_none() {
            self.floor = h.n;
        }
        if p.e > h.e {
            self.buffer.retain(|m| m.n <= p.base);
            self.size = self.buffer.iter().map(|m| m.json.len()).sum();
            h = Position {
                e: p.e,
                n: h.n.min(p.base),
            };
            self.floor = self.floor.min(p.base);
            for c in self.cursors.values_mut() {
                c.n = c.n.min(p.base);
            }
        }
        if p.recover {
            self.buffer.clear();
            self.size = 0;
            self.floor = p.head;
            h.n = p.head;
        }
        // A stored head has nothing buffered: the first push may start
        // below it, so its messages reach the sockets it places.
        if first_push && self.buffer.is_empty() && !p.messages.is_empty() && p.first <= h.n {
            h.n = p.first - 1;
            self.floor = h.n;
        }
        if !p.messages.is_empty() && p.first > h.n.saturating_add(1) {
            self.buffer.clear();
            self.size = 0;
            self.floor = p.first - 1;
            h.n = self.floor;
        }
        if first_push {
            self.place(p, h, kept, io);
        }
        for (i, item) in p.messages.iter().enumerate() {
            let n = p.first + i as u64;
            if n <= h.n {
                continue;
            }
            let epoch = item.epoch.unwrap_or(super::Epoch {
                e: p.e,
                base: p.base,
            });
            let json = Item {
                epoch: None,
                ..item.clone()
            }
            .json();
            self.size += json.len();
            self.buffer.push_back(Buffered {
                n,
                e: epoch.e,
                base: epoch.base,
                json,
            });
            h.n = n;
            while self.buffer.len() > 512 || self.size > 1024 * 1024 {
                if let Some(old) = self.buffer.pop_front() {
                    self.floor = old.n;
                    self.size -= old.json.len();
                }
            }
        }
        self.head = Some(h);
        self.deliver_many(self.cursors.keys().copied().collect(), io);
        self.answer()
    }
    fn deliver(&mut self, id: u64, io: &mut impl SocketIo) {
        self.deliver_many(vec![id], io);
    }
    fn deliver_many(&mut self, ids: Vec<u64>, io: &mut impl SocketIo) {
        let Some(head) = self.head else { return };
        let mut groups: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for id in ids {
            if let Some(c) = self
                .cursors
                .get(&id)
                .filter(|c| c.n < head.n && !c.unplaced)
            {
                groups.entry(c.n).or_default().push(id);
            }
        }
        let mut frame_bytes = 0;
        // Descending cursors put the previously caught-up group first.
        for (frames, (n, ids)) in groups.into_iter().rev().enumerate() {
            if frames >= 16 || frame_bytes >= 1024 * 1024 {
                for id in ids {
                    if let Some(c) = self.cursors.get_mut(&id) {
                        c.lagging = true;
                        c.stalled = false;
                    }
                }
                continue;
            }
            // Retained numbers are contiguous, including across epoch rollback.
            let offset = self
                .buffer
                .front()
                .and_then(|first| (n + 1).checked_sub(first.n))
                .and_then(|offset| usize::try_from(offset).ok());
            let mut frame = String::new();
            let mut last = n;
            if n >= self.floor
                && let Some(offset) = offset
                && let Some(first) = self.buffer.get(offset)
            {
                frame = format!(
                    "{{\"t\":\"m\",\"e\":{},\"b\":{},\"n\":{},\"m\":[",
                    first.e, first.base, first.n
                );
                for m in self.buffer.range(offset..) {
                    if m.e != first.e
                        || frame.len() + m.json.len() + usize::from(last != n) + 2 > 65536
                    {
                        break;
                    }
                    if last != n {
                        frame.push(',');
                    }
                    frame.push_str(&m.json);
                    last = m.n;
                }
                frame.push_str("]}");
            }
            let behind = last == n;
            if behind {
                frame = format!("{{\"t\":\"behind\",\"e\":{},\"n\":{}}}", head.e, head.n);
                last = head.n;
            }
            frame_bytes += frame.len();
            for id in ids {
                match io.send(id, &frame) {
                    SendResult::Gone => self.forget(id),
                    SendResult::Backpressure if behind => {
                        io.close(id, 4802);
                        self.slow += 1;
                        self.forget(id);
                    }
                    result => {
                        if let Some(c) = self.cursors.get_mut(&id) {
                            if result == SendResult::Ok {
                                c.n = last;
                            }
                            c.lagging = c.n < head.n;
                            c.stalled = result == SendResult::Backpressure;
                        }
                    }
                }
            }
        }
    }
    fn answer(&mut self) -> Ack {
        Ack {
            position: self.head.unwrap_or(Position { e: 0, n: 0 }),
            sockets: self.cursors.len(),
            lagging: self.cursors.values().filter(|c| c.lagging).count(),
            stalled: self
                .cursors
                .values()
                .filter(|c| c.lagging && c.stalled)
                .count(),
            slow: std::mem::take(&mut self.slow),
            opens: std::mem::take(&mut self.opens),
            refusals: std::mem::take(&mut self.refusals),
        }
    }
}

//! Rounds over a room's core and edges in memory: what they carry under lost calls, and
//! what one of them does at most (ADR 0040, section 13).
#![allow(clippy::unwrap_used, clippy::panic)]
use super::core::tests::Db;
use super::*;
use crate::Value;
use crate::actors::{Request, Response};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// The same storage in several cores, one after the other: a room that starts again.
impl Store for &RefCell<Db> {
    fn exec(&mut self, sql: &str, p: &[Value], durable: bool) -> Result<(), String> {
        self.borrow_mut().exec(sql, p, durable)
    }
    fn query(&self, sql: &str, p: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        self.borrow().query(sql, p)
    }
    fn flush(&mut self) -> Result<(), String> {
        self.borrow_mut().flush()
    }
}
type Room<'a> = Core<&'a RefCell<Db>>;
fn room(db: &RefCell<Db>) -> Room<'_> {
    let mut core = Core::new(db, false);
    core.init().unwrap();
    core.wake().unwrap();
    core
}
fn fill(db: &RefCell<Db>, numbers: std::ops::RangeInclusive<u64>, id: usize, size: usize) {
    let mut db = db;
    db.exec("BEGIN", &[], false).unwrap();
    for n in numbers {
        db.exec(
            "INSERT INTO wasmkeep_room_history(n,e,at,id,body) VALUES(?1,1,0,?2,?3)",
            &[
                Value::Integer(n as i64),
                format!("{n:0id$}").into(),
                "x".repeat(size).into(),
            ],
            false,
        )
        .unwrap();
    }
    db.exec("COMMIT", &[], false).unwrap();
}
fn messages(count: usize, body: &str) -> Vec<Publish> {
    let one = |_| Publish {
        body: body.into(),
        id: None,
    };
    (0..count).map(one).collect()
}
fn child(name: &str) -> ScaleChild {
    ScaleChild {
        name: name.into(),
        lo: 0,
        hi: None,
        sockets: None,
    }
}
fn relay(name: &str, edges: &[String]) -> Relay {
    Relay {
        name: name.into(),
        edges: edges.to_vec(),
    }
}
fn round(edges: &[String], relays: &[Relay]) -> Round {
    let mut round = Round::default();
    let children: Vec<_> = edges.iter().map(|e| child(e)).collect();
    round.sync_relays(&children, relays);
    round
}
fn ok(body: String) -> Option<Response> {
    Some(Response {
        status: 200,
        headers: vec![],
        body: body.into_bytes(),
    })
}
fn acknowledged(e: u64, n: u64, sockets: u64, lagging: u64) -> String {
    format!(r#"{{"e":{e},"n":{n},"sockets":{sockets},"lagging":{lagging}}}"#)
}
fn pushed(request: &Request) -> Push {
    Push::decode(std::str::from_utf8(&request.body).unwrap()).unwrap()
}
/// A relay's answer: each push through `edge`, in order, `null` for a failed one.
fn relayed(request: &Request, mut edge: impl FnMut(&str, &Push) -> Option<String>) -> String {
    let pushes = relay::unpack(std::str::from_utf8(&request.body).unwrap()).unwrap();
    let answers: Vec<_> = pushes
        .iter()
        .map(|(name, r)| edge(name, &pushed(r)).unwrap_or("null".into()))
        .collect();
    format!("[{}]", answers.join(","))
}

struct Random(u32);
impl Random {
    fn next(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x6d2b_79f5);
        let mut t = (self.0 ^ (self.0 >> 15)).wrapping_mul(1 | self.0);
        t = t.wrapping_add((t ^ (t >> 7)).wrapping_mul(61 | t)) ^ t;
        f64::from(t ^ (t >> 14)) / 4_294_967_296.0
    }
    fn below(&mut self, n: u64) -> u64 {
        (self.next() * n as f64) as u64
    }
}
/// What a client makes of its frames (section 6): a repeat, in its epoch or an earlier
/// one, is dropped, and every other number is the one after the last.
#[derive(Default)]
struct Client {
    last: Option<Position>,
    seen: u64,
    repeats: u64,
    errors: Vec<String>,
}
#[derive(Default)]
struct Clients(BTreeMap<u64, Client>);
impl SocketIo for Clients {
    fn send(&mut self, id: u64, frame: &str) -> SendResult {
        let client = self.0.entry(id).or_default();
        let f = crate::json::parse_unique(frame).unwrap();
        let number = |key| super::edge::number(&f, key);
        let e = number("e").unwrap();
        match super::edge::string(&f, "t").unwrap() {
            "ready" => {
                if number("n").is_ok_and(|n| n != 0) {
                    client.errors.push(frame.into());
                }
                client.last = Some(Position { e, n: 0 });
            }
            "m" => {
                let Some(crate::json::Json::Array(items)) = f.get("m") else {
                    panic!("{frame}");
                };
                for i in 0..items.len() as u64 {
                    let n = number("n").unwrap() + i;
                    let last = client.last.unwrap_or(Position { e: 0, n: u64::MAX });
                    if e < last.e || (e == last.e && n <= last.n) {
                        client.repeats += 1;
                        continue;
                    }
                    if n != last.n.wrapping_add(1) {
                        client.errors.push(format!("{e}.{n} after {last:?}"));
                    }
                    client.last = Some(Position { e, n });
                    client.seen += 1;
                }
            }
            _ => client.errors.push(frame.into()),
        }
        SendResult::Ok
    }
    fn close(&mut self, id: u64, code: u16) {
        let client = self.0.entry(id).or_default();
        client.errors.push(format!("closed {code}"));
    }
}
/// A room whose pull is lost now and then, as a call to it.
struct Lossy<'a, 'b> {
    core: &'a mut Room<'b>,
    random: &'a RefCell<Random>,
    lost: f64,
    /// How many were asked for.
    pulls: usize,
}
impl Source for Lossy<'_, '_> {
    fn pull(
        &mut self,
        at: Option<Position>,
        b: usize,
        idle: bool,
        now: u64,
    ) -> Result<Pull, String> {
        self.pulls += 1;
        if self.random.borrow_mut().next() < self.lost {
            return Err("timeout".into());
        }
        self.core.pull(at, b, idle, now)
    }
}
#[derive(Default, Debug)]
struct Counts {
    published: u64,
    repeats: u64,
    wakes: u64,
}
fn model(seed: u32, relays: bool) -> Counts {
    let what = format!("seed {seed}, relays {relays}");
    let random = RefCell::new(Random(seed));
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    let names: Vec<String> = ["edge/a", "edge/b", "edge/c"].map(String::from).to_vec();
    let relays: Vec<Relay> = if relays {
        vec![relay("relay/1", &names[..2]), relay("relay/2", &names[2..])]
    } else {
        vec![]
    };
    let state = RefCell::new((BTreeMap::<String, Edge>::new(), Clients::default()));
    let run = |round: &mut Round, core: &mut Room<'_>, now: u64, faults: bool| {
        let chance = |p: f64| faults && random.borrow_mut().next() < p;
        let edge = |name: &str, p: &Push| {
            // Lost before the edge; twice at the edge; its answer lost.
            if chance(0.1) {
                return None;
            }
            let (edges, clients) = &mut *state.borrow_mut();
            let edge = edges.entry(name.to_owned()).or_default();
            let mut ack = edge.push(p, clients);
            if chance(0.2) {
                ack = edge.push(p, clients);
            }
            (!chance(0.1)).then(|| ack.encode())
        };
        let mut source = Lossy {
            core,
            random: &random,
            lost: if faults { 0.15 } else { 0.0 },
            pulls: 0,
        };
        round
            .run_over(&mut source, now, &mut |requests| {
                let answer = |(name, r): &(String, Request)| {
                    if !name.starts_with("relay/") {
                        return edge(name, &pushed(r)).and_then(ok);
                    }
                    if chance(0.05) {
                        return None;
                    }
                    let answers = relayed(r, edge);
                    if chance(0.05) { None } else { ok(answers) }
                };
                requests.iter().map(answer).collect()
            })
            .unwrap()
    };
    let mut now = 20;
    let mut pusher = round(&names, &relays);
    // The edges learn a head, then the sockets open at it.
    run(&mut pusher, &mut core, now, false);
    for (id, name) in (1..).zip(names.iter().flat_map(|n| [n, n])) {
        let (edges, clients) = &mut *state.borrow_mut();
        edges.get_mut(name).unwrap().open(id, None, clients);
    }
    let mut counts = Counts::default();
    let mut kept: Option<Position> = None;
    for _ in 0..150 {
        let x = random.borrow_mut().next();
        if x < 0.4 {
            let k = 1 + random.borrow_mut().below(3);
            core.publish(&messages(k as usize, "m"), now).unwrap();
            counts.published += k;
        } else if x < 0.45 {
            // A room that starts again: its next operation opens an epoch.
            core = Core::new(&db, false);
        } else if x < 0.5 {
            // A pusher that starts again, from the position it kept when it went idle.
            pusher = round(&names, &relays);
            if let Some(p) = kept {
                pusher.wake_at(p);
                counts.wakes += 1;
            }
        } else {
            let r = run(&mut pusher, &mut core, now, true);
            let busy = r.next.is_some_and(|at| at <= now + 20);
            let head = (!busy).then(|| core.pull(r.delivered, 0, true, now).ok());
            let head = head.flatten().map(|h| Position { e: h.e, n: h.head });
            kept = r
                .settled
                .filter(|s| r.delivered == Some(*s) && head == Some(*s));
        }
        now += 20 + random.borrow_mut().below(600);
    }
    let head = core.pull(None, 0, false, now).unwrap().head;
    assert_eq!(head, counts.published, "{what}");
    for _ in 0..40 {
        run(&mut pusher, &mut core, now, false);
        now += 17000; // Past any suspect's backoff.
    }
    let (_, clients) = state.into_inner();
    assert_eq!(clients.0.len(), 6, "{what}");
    for (id, c) in clients.0 {
        assert!(c.errors.is_empty(), "{what}, socket {id}: {:?}", c.errors);
        assert_eq!(c.last.unwrap().n, head, "{what}, socket {id}: its end");
        assert_eq!(c.seen, head, "{what}, socket {id}: each number once");
        counts.repeats += c.repeats;
    }
    counts
}
/// Lost pulls, pushes and answers, pushes that come twice, rooms and pushers that start
/// again: every socket gets each number once, in order, up to the head.
#[test]
fn every_socket_gets_every_number_once_in_order_whatever_is_lost() {
    for relays in [false, true] {
        let mut sum = Counts::default();
        for seed in 1..=60 {
            let c = model(seed, relays);
            sum.published += c.published;
            sum.repeats += c.repeats;
            sum.wakes += c.wakes;
        }
        // Not empty: messages, repeats to drop, pushers that wake at a kept position.
        assert!(
            sum.published > 1500 && sum.repeats > 0 && sum.wakes > 0,
            "{sum:?}"
        );
    }
}

/// Edges that take what they are pushed, and what a round asked of them.
struct Edges {
    at: BTreeMap<String, u64>,
    pushes: BTreeMap<String, usize>,
    /// Pushes that began past the position plus one.
    holes: BTreeSet<String>,
    bytes: usize,
    rows: usize,
}
impl Edges {
    fn new(at: impl IntoIterator<Item = (String, u64)>) -> Self {
        Self {
            at: at.into_iter().collect(),
            pushes: BTreeMap::new(),
            holes: BTreeSet::new(),
            bytes: 0,
            rows: 0,
        }
    }
    fn names(&self) -> Vec<String> {
        self.at.keys().cloned().collect()
    }
    fn take(&mut self, name: &str, p: &Push) -> Option<String> {
        let at = self.at.get_mut(name)?;
        self.rows += p.messages.len();
        if !p.messages.is_empty() {
            *self.pushes.entry(name.into()).or_default() += 1;
            if p.first > *at + 1 {
                self.holes.insert(name.into());
            }
            *at = p.first + p.messages.len() as u64 - 1;
        }
        Some(acknowledged(p.e, *at, 0, 0))
    }
    fn run(&mut self, round: &mut Round, core: &mut Room<'_>, now: u64) -> RoundResult {
        round
            .run_over(core, now, &mut |requests| {
                let answer = |(name, r): &(String, Request)| {
                    self.bytes += r.body.len();
                    self.take(name, &pushed(r)).and_then(ok)
                };
                requests.iter().map(answer).collect()
            })
            .unwrap()
    }
}
#[test]
fn a_round_with_many_lagging_edges_builds_one_mib_and_goes_on_20_ms_later() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1..=2000, 1, 2048);
    let mut edges = Edges::new((0..16).map(|i| (format!("edge/e{i:02}"), i * 100)));
    let mut round = round(&edges.names(), &[]);
    edges.run(&mut round, &mut core, 20); // The positions.
    let (mut now, mut rounds) = (40, 0);
    while edges.at.values().any(|n| *n < 2000) {
        edges.bytes = 0;
        db.borrow().rows.set(0);
        let result = edges.run(&mut round, &mut core, now);
        let (bytes, rows) = (edges.bytes, db.borrow().rows.get());
        assert!(
            bytes <= 1024 * 1024 + 16 * 128,
            "round {rounds}: {bytes} bytes"
        );
        assert!(rows <= ROUND_WORK, "round {rounds}: {rows} rows read");
        if edges.at.values().any(|n| *n < 2000) {
            assert_eq!(result.next, Some(now + 20));
        }
        now += 20;
        rounds += 1;
        assert!(rounds < 96, "the lagging edges catch up: {:?}", edges.at);
    }
    assert!(edges.holes.is_empty());
}
/// More than a round carries is published before each one: every edge has its turn.
#[test]
fn sustained_large_batches_starve_no_edge() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    let mut edges = Edges::new(["a", "b", "c", "d"].map(|n| (format!("edge/{n}"), 0)));
    let mut round = round(&edges.names(), &[]);
    edges.run(&mut round, &mut core, 20);
    for i in 0..60 {
        let now = 40 + i * 20;
        core.publish(&messages(4, &"z".repeat(65536)), now).unwrap();
        edges.run(&mut round, &mut core, now);
    }
    for (name, at) in &edges.at {
        // About four slices of 256 KiB a round: one for each edge every fourth round.
        assert!(edges.pushes[name] >= 15, "{:?}", edges.pushes);
        assert!(240 - at <= 128, "{name} at {at} of 240");
    }
}
/// The edges at one position share what is read, and each push of it counts.
#[test]
fn a_round_pushes_one_mib_to_edges_at_one_position() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1..=8, 1, 60 * 1024);
    let mut edges = Edges::new((0..16).map(|i| (format!("edge/e{i:02}"), 0)));
    let mut round = round(&edges.names(), &[]);
    edges.run(&mut round, &mut core, 20);
    let mut now = 40;
    while edges.at.values().any(|n| *n < 8) {
        edges.bytes = 0;
        edges.run(&mut round, &mut core, now);
        assert!(
            edges.bytes <= 1024 * 1024 + 16 * 128,
            "{} bytes",
            edges.bytes
        );
        now += 20;
        assert!(now < 600, "{:?}", edges.at);
    }
}
#[test]
fn an_edge_behind_the_window_gets_the_window_at_once() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1000..=1099, 1, 10);
    let mut edges = Edges::new([("edge/old".to_owned(), 5)]);
    let mut round = round(&edges.names(), &[]);
    edges.run(&mut round, &mut core, 20);
    edges.run(&mut round, &mut core, 40);
    assert_eq!(edges.holes.len(), 1);
    assert_eq!(edges.at["edge/old"], 1099);
}

/// `count` edges behind relays of 16, each answering what `answer` says to a push.
struct Behind {
    round: Round,
    /// The rows each edge got since this was cleared.
    got: BTreeMap<String, usize>,
}
impl Behind {
    fn new(count: usize) -> Self {
        let edges: Vec<_> = (0..count).map(|i| format!("edge/e{i:03}")).collect();
        let relays: Vec<_> = edges
            .chunks(16)
            .enumerate()
            .map(|(i, edges)| relay(&format!("relay/{i}"), edges))
            .collect();
        Self {
            round: round(&edges, &relays),
            got: BTreeMap::new(),
        }
    }
    fn run(
        &mut self,
        core: &mut Room<'_>,
        now: u64,
        answer: impl Fn(&str, &Push) -> String,
    ) -> RoundResult {
        let got = &mut self.got;
        self.round
            .run_over(core, now, &mut |requests| {
                let one = |(_, r): &(String, Request)| {
                    ok(relayed(r, |name, p| {
                        got.insert(name.into(), p.messages.len());
                        Some(answer(name, p))
                    }))
                };
                requests.iter().map(one).collect()
            })
            .unwrap()
    }
}
fn number(name: &str) -> u64 {
    name.trim_start_matches("edge/e").parse().unwrap()
}
fn at_the_head(_: &str, p: &Push) -> String {
    acknowledged(p.e, p.head, 0, 0)
}
/// 256 edges at 256 positions, which they keep: messages without a body too.
#[test]
fn a_rounds_work_is_bounded_whatever_the_edges_lag() {
    for body in [0, 1] {
        let db = RefCell::new(Db::new());
        let mut core = room(&db);
        fill(&db, 1..=2000, 64, body);
        let mut edges = Behind::new(256);
        let stays = |name: &str, _: &Push| acknowledged(1, number(name) * 7, 0, 0);
        edges.run(&mut core, 0, stays);
        for i in 1..=4 {
            edges.got.clear();
            db.borrow().rows.set(0);
            let result = edges.run(&mut core, i * 20, stays);
            let rows: usize = edges.got.values().sum();
            assert!(rows > 0, "round {i} carried nothing");
            // A push costs 3, a pull 8 (one at least), a row read or pushed 1; a pull
            // looks up a few rows more.
            let read = db.borrow().rows.get();
            let work = 3 * edges.got.len() + rows + read.saturating_sub(16) + 8;
            assert!(work <= ROUND_WORK, "round {i}: {work}, {read} rows read");
            assert_eq!(result.next, Some(i * 20 + 20));
        }
    }
}
/// Each pull is a call to the room, and they are made one after the other.
#[test]
fn a_round_pulls_for_16_positions_at_most() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1..=40, 1, 1);
    let edges: Vec<_> = (0..40).map(|i| format!("edge/e{i:03}")).collect();
    let mut round = round(&edges, &[]);
    let random = RefCell::new(Random(1));
    for now in [0, 20, 40, 60] {
        let mut source = Lossy {
            core: &mut core,
            random: &random,
            lost: 0.0,
            pulls: 0,
        };
        let result = round
            .run_over(&mut source, now, &mut |requests| {
                let stays = |(name, _): &(String, Request)| ok(acknowledged(1, number(name), 1, 0));
                requests.iter().map(stays).collect()
            })
            .unwrap();
        assert!((1..=MAX_PULLS).contains(&source.pulls), "{}", source.pulls);
        assert_eq!(result.next, Some(now + 20));
    }
}
#[test]
fn edges_at_the_head_go_idle_and_all_get_the_next_message() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1..=10, 1, 1);
    let mut edges = Behind::new(256);
    let mut now = 0;
    let mut next = edges.run(&mut core, now, at_the_head).next;
    for _ in 0..4 {
        if next.is_some() {
            now += 20;
            next = edges.run(&mut core, now, at_the_head).next;
        }
    }
    assert_eq!(next, None, "still due with every edge at the head");
    core.publish(&messages(1, "new"), now).unwrap();
    let mut reached = BTreeSet::new();
    for _ in 0..4 {
        edges.got.clear();
        now += 20;
        edges.run(&mut core, now, at_the_head);
        for (name, rows) in &edges.got {
            assert!(*rows == 0 || reached.insert(name.clone()), "{name} twice");
        }
    }
    assert_eq!(reached.len(), 256);
}
/// What an edge said last stands in the rounds that leave it out: a retry for its slow
/// sockets, and its count.
#[test]
fn an_edge_left_out_keeps_its_retry_and_its_count() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1..=10, 1, 1);
    let mut edges = Behind::new(256);
    let last = "edge/e255";
    let answer = |name: &str, p: &Push| {
        let is_last = u64::from(name == last);
        acknowledged(p.e, p.head, 3 * is_last, is_last)
    };
    for i in 0..3 {
        edges.run(&mut core, i * 20, answer);
    }
    let mut left_out = 0;
    for i in 3..12 {
        edges.got.clear();
        let result = edges.run(&mut core, i * 20, answer);
        left_out += usize::from(!edges.got.contains_key(last));
        assert!(result.next.is_some() && result.occupied, "round {i}");
        assert_eq!(edges.round.count(last), Some(3), "round {i}");
    }
    assert!(left_out > 0, "it was never left out");
}
#[test]
fn one_slice_goes_to_every_relayed_edge_at_its_position() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    fill(&db, 1..=400, 1, 1);
    let mut edges = Behind::new(127);
    let behind = |_: &str, p: &Push| acknowledged(p.e, 100, 0, 0);
    edges.run(&mut core, 0, behind);
    edges.got.clear();
    edges.run(&mut core, 20, behind);
    assert_eq!(edges.got.len(), 127);
    assert!(
        edges.got.values().all(|rows| *rows >= 100),
        "{:?}",
        edges.got
    );
}

/// A relay that fails is left alone for 2 s, and its edges are not held for failed.
#[test]
fn a_failed_relay_is_tried_again_2_s_later() {
    let db = RefCell::new(Db::new());
    let mut core = room(&db);
    let edges = ["edge/a".to_owned()];
    let mut round = round(&edges, &[relay("relay/1", &edges)]);
    let mut calls = 0;
    for (now, count) in [(0, 1), (1999, 1), (2000, 2), (2001, 3)] {
        let result = round
            .run_over(&mut core, now, &mut |requests| {
                assert_eq!(requests.len(), usize::from(!requests.is_empty()));
                calls += requests.len();
                let answer = |(name, _): &(String, Request)| {
                    assert_eq!(name, "relay/1");
                    let answer = format!("[{}]", acknowledged(1, 0, 2, 0));
                    if calls == 1 { None } else { ok(answer) }
                };
                requests.iter().map(answer).collect()
            })
            .unwrap();
        assert_eq!(calls, count, "at {now}");
        let up = now >= 2000;
        assert_eq!(round.count("edge/a"), up.then_some(2), "at {now}");
        assert_eq!(result.next, (!up).then_some(2000), "at {now}");
    }
}
/// The same for an edge, alone and inside a relay that works: the others get their push.
#[test]
fn a_failed_edge_alone_is_left_out_for_2_s() {
    let edges = ["edge/a", "edge/b"].map(String::from);
    for relays in [vec![], vec![relay("relay/1", &edges)]] {
        let db = RefCell::new(Db::new());
        let mut core = room(&db);
        let mut round = round(&edges, &relays);
        let mut sent: Vec<Vec<String>> = vec![];
        for now in [0, 20, 1999, 2000] {
            let first = now == 0;
            let mut names = vec![];
            let mut edge = |name: &str| {
                names.push(name.to_owned());
                (!first || name != "edge/a").then(|| acknowledged(1, 0, 1, 0))
            };
            round
                .run_over(&mut core, now, &mut |requests| {
                    let mut answers = vec![];
                    for (name, r) in requests {
                        answers.push(if name.starts_with("relay/") {
                            ok(relayed(r, |name, _| edge(name)))
                        } else {
                            edge(name).and_then(ok)
                        });
                    }
                    answers
                })
                .unwrap();
            sent.push(names);
        }
        let (both, b) = (&edges[..], &edges[1..]);
        assert_eq!(sent, [both, b, b, both], "{} relays", relays.len());
    }
}

use super::core::*;
use super::*;
use std::collections::BTreeMap;

fn lines(s: &str) -> impl Iterator<Item = &str> {
    s.lines().filter(|s| !s.is_empty() && !s.starts_with('#'))
}
fn nums(s: &str) -> Vec<u64> {
    if s == "-" {
        vec![]
    } else {
        s.split(',').map(|n| n.parse().unwrap()).collect()
    }
}
fn batch(count: u64) -> Vec<u8> {
    encode_batch(&BTreeMap::from([(
        "total".into(),
        Total {
            count,
            sum: count as i64,
        },
    )]))
}

#[test]
fn batch_vectors() {
    for line in lines(include_str!("batch-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let mut s = State::default();
        if let Some(n) = p[0].strip_prefix("cut:") {
            for i in 0..n.parse::<usize>().unwrap() {
                s.add(&[(format!("s{i:04}"), 1)]).unwrap();
            }
        } else {
            for entry in p[0].split(';') {
                let a: Vec<_> = entry.split(',').collect();
                merge(
                    s.pending.entry(a[0].into()).or_default(),
                    Total {
                        count: a[1].parse().unwrap(),
                        sum: a[2].parse().unwrap(),
                    },
                    &mut s.stats.saturations,
                );
            }
        }
        s.seal().unwrap();
        let body = &s.outbox[&1];
        assert_eq!(wire::hex(body), p[1]);
        assert_eq!(s.pending.len(), p[2].parse::<usize>().unwrap());
        assert_eq!(s.stats.saturations, p[3].parse::<u64>().unwrap());
        assert_eq!(encode_batch(&decode_batch(body).unwrap()), *body);
    }
}
#[test]
fn apply_vectors() {
    for line in lines(include_str!("apply-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let initial = nums(p[0]);
        let seqs = nums(p[1]);
        let expected = nums(p[2]);
        let mut s = State::default();
        s.children.insert(
            "child".into(),
            Ack {
                have: initial[0],
                durable: initial[1],
            },
        );
        let batches = seqs.into_iter().map(|n| (n, batch(1))).collect();
        let ack = s.apply("child", &batches, true).unwrap();
        assert_eq!(
            vec![
                ack.have,
                ack.durable,
                s.stats.batches_applied,
                s.stats.repeats_skipped,
                s.stats.gaps,
                s.stats.batches_missed
            ],
            expected,
            "{line}"
        );
        assert_eq!(
            s.totals.get("total").map_or(0, |t| t.count),
            s.stats.batches_applied
        );
    }
}
#[test]
fn flush_vectors() {
    for line in lines(include_str!("flush-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let a = nums(p[0]);
        let mut s = State::default();
        for i in 0..a[0] {
            s.pending
                .insert(format!("s{i:04}"), Total { count: 1, sum: 1 });
        }
        for i in 1..=a[1] {
            s.outbox.insert(i, batch(1));
        }
        s.next_seq = a[1] + 1;
        s.confirm_wait = a[2];
        s.stats.wanted = a[3];
        s.stats.reached = a[4];
        s.children.insert(
            "child".into(),
            Ack {
                have: 2,
                durable: 1,
            },
        );
        let parent = a[5] != 0;
        let outcome = match p[1] {
            "ready" => Durable::Ready,
            "uploading" => Durable::Uploading,
            "stopped" => Durable::Stopped,
            _ => panic!("bad vector"),
        };
        let plan = flush_plan(&s, parent, outcome, 1000);
        let expected = nums(p[3]);
        assert_eq!(u64::from(plan.seal), expected[0]);
        assert_eq!(u64::from(plan.send), expected[1]);
        // COMMIT and replication are independent: exec-durable may commit
        // locally and then report uploading (or lose the durability response).
        let durable_snapshot = s.clone();
        if plan.seal && p[4] == "1" {
            s.seal().unwrap();
        }
        let committed = s.clone();
        let mut deleted = 0;
        let next = if outcome == Durable::Ready {
            s.confirm_children();
            if plan.send && p[2] != "failed" {
                let old = s.outbox.len();
                s.acknowledge(Ack {
                    have: a[1] + 1,
                    durable: p[2].parse().unwrap(),
                });
                deleted = (old - s.outbox.len()) as u64;
            }
            next_alarm(&mut s, &Config::new(), 1000, p[2] == "failed", plan.seal)
        } else {
            plan.retry
        };
        if outcome != Durable::Ready && p[4] == "1" && plan.seal {
            assert_eq!(s.next_seq, a[1] + 2, "committed seal: {line}");
            assert!(
                s.outbox.contains_key(&(a[1] + 1)),
                "committed bytes: {line}"
            );
            assert!(!plan.send);
            // A retry can seal another batch, but cannot rewrite an existing
            // batch or reuse its sequence. No child confirmation before ready.
            let retry = flush_plan(&s, parent, Durable::Uploading, 1050);
            assert!(!retry.send);
            if retry.seal {
                s.seal().unwrap();
            }
            for (seq, body) in &committed.outbox {
                assert_eq!(s.outbox.get(seq), Some(body));
            }
            if committed.pending.is_empty() {
                assert_eq!(s.next_seq, committed.next_seq);
            }
            // Losing the locally committed seal is safe: nothing was sent.
            let mut restored = durable_snapshot.clone();
            restored.seal().unwrap();
            assert_eq!(restored.outbox, committed.outbox);
            assert_eq!(restored.next_seq, committed.next_seq);
            let ready = flush_plan(&restored, parent, Durable::Ready, 1100);
            assert!(ready.send);
        }
        assert_eq!(deleted, expected[2], "{line}");
        assert_eq!(next.unwrap_or(u64::MAX), expected[3], "{line}");
        assert_eq!(u64::from(plan.stopped), expected[4]);
        assert_eq!(
            s.children["child"].durable,
            if outcome == Durable::Ready { 2 } else { 1 }
        );
    }
}
fn initial_map(c: &Config) -> Map {
    Map {
        version: 1,
        entries: vec![directory::Entry {
            lo: 0,
            hi: None,
            target: c.leaf("tree", 0),
            version: 1,
            meta: vec![],
        }],
    }
}
fn grow(map: &mut Map, change: directory::Change) -> (u64, u64, String) {
    let directory::Change::Split { lo, at, target, .. } = change else {
        panic!("split")
    };
    let i = map.entries.iter().position(|e| e.lo == lo).unwrap();
    let hi = map.entries[i].hi;
    map.version += 1;
    map.entries[i].hi = Some(at);
    map.entries[i].version = map.version;
    map.entries.insert(
        i + 1,
        directory::Entry {
            lo: at,
            hi,
            target: target.clone(),
            version: map.version,
            meta: vec![],
        },
    );
    (lo, at, target)
}
#[test]
fn shape_vectors() {
    let c = Config::new();
    for line in lines(include_str!("shape-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        match p[0] {
            "shape" => {
                let n = p[1].parse::<usize>().unwrap();
                let mut m = initial_map(&c);
                let mut cuts = Vec::new();
                while m.entries.len() < n {
                    let ch = split(&c, "tree", &m).unwrap();
                    let (lo, at, t) = grow(&mut m, ch);
                    cuts.push(format!("{lo:016x},{at:016x},{t}"));
                }
                assert_eq!(cuts.join(";"), p[2]);
                let parents = (0..n)
                    .map(|n| {
                        format!(
                            "{}>{}",
                            c.leaf("tree", n),
                            Role::Leaf(n).parent(&c, "tree").unwrap()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(";");
                assert_eq!(parents, p[3]);
            }
            "route" => assert_eq!(
                leaf_for(
                    directory::point(&wire::unhex(p[1]).unwrap()),
                    p[2].parse().unwrap()
                )
                .unwrap(),
                p[3].parse::<usize>().unwrap()
            ),
            _ => panic!("bad vector"),
        }
    }
}
#[test]
fn bounds_and_atomic_refusals() {
    let mut s = State::default();
    for i in 0..MAX_SERIES {
        s.pending
            .insert(format!("s{i}"), Total { count: 1, sum: 1 });
    }
    let before = s.clone();
    assert_eq!(s.add(&[("new".into(), 1)]), Err(Error::Full));
    assert_eq!(s, before);
    let batches = BTreeMap::from([(1, batch(1))]);
    assert_eq!(s.apply("child", &batches, false), Err(Error::Full));
    assert_eq!(s, before);
    for _ in 0..4 {
        assert!(s.seal().unwrap());
    }
    let before = s.clone();
    assert!(!s.seal().unwrap());
    assert_eq!(s, before);
    for name in ["", "a\n", &"a".repeat(129)] {
        assert!(State::default().add(&[(name.into(), 1)]).is_err());
    }
    let mut root = State::default();
    root.apply("child", &batches, true).unwrap();
    assert_eq!(root.children["child"].durable, 0);
    root.confirm_children();
    assert_eq!(root.children["child"].durable, 1);
}
#[test]
fn roles_reject_strangers_and_noncanonical_names() {
    let c = Config::new();
    for caller in [
        "t/stranger/tree.0",
        "x/leaf/tree.0",
        "t/leaf/other.0",
        "t/leaf/tree.00",
        "t/leaf/tree.64",
        "t/sum/tree",
        "t/sum/tree.m0",
        "t/leaf/tree.4096",
        "t/leaf/tree.0/extra",
    ] {
        assert!(!Role::Root.accepts(&c, "tree", "t", caller), "{caller}");
    }
    assert!(Role::Root.accepts(&c, "tree", "t", "t/leaf/tree.63"));
    assert!(Role::Root.accepts(&c, "tree", "t", "t/sum/tree.m63"));
    assert!(Role::Middle(1).accepts(&c, "tree", "t", "t/leaf/tree.64"));
    assert!(!Role::Middle(1).accepts(&c, "tree", "t", "t/leaf/tree.128"));
    assert_eq!(
        Role::Leaf(4095).parent(&c, "tree"),
        Some("sum/tree.m63".into())
    );
    assert!(leaf_for(0, 0).is_err());
    assert!(leaf_for(0, 4097).is_err());
    assert_eq!(leaf_for(u64::MAX, 4096).unwrap(), 4095);
}
#[test]
fn wire_rejects_malformed_batches_and_replies() {
    let b = batch(1);
    for n in 0..b.len() {
        assert!(decode_batch(&b[..n]).is_err());
    }
    // A later version's field after the batch is ignored (wire-vectors.txt,
    // rule 1); the batch is the same.
    let mut longer = b.clone();
    longer.push(0);
    assert_eq!(decode_batch(&longer).unwrap(), decode_batch(&b).unwrap());
    let mut w = Writer::default();
    w.u64(2).bytes(b"z").u64(1).u64(1).bytes(b"a").u64(1).u64(1);
    assert!(decode_batch(&w.finish()).is_err());
    let mut w = Writer::default();
    w.u64(1).u64(2);
    assert!(decode_ack(&w.finish()).is_err());
    let mut w = Writer::default();
    w.u64(2).u64(1).bytes(&b).u64(1).bytes(&b);
    assert!(decode_apply(&w.finish()).is_err());
    assert!(decode_apply(&encode_apply(&BTreeMap::from([(0, b)]))).is_err());
}
#[test]
fn confirm_backoff_and_failed_send() {
    let c = Config::new();
    let mut s = State::default();
    s.outbox.insert(1, batch(1));
    for wait in [4000, 8000, 16000, 32000, 60000, 60000] {
        assert_eq!(next_alarm(&mut s, &c, 10, false, false), Some(10 + wait));
    }
    assert_eq!(next_alarm(&mut s, &c, 10, true, false), Some(2010));
    assert_eq!(s.confirm_wait, 0);
    s.acknowledge(Ack {
        have: 1,
        durable: 0,
    });
    assert_eq!(s.outbox.len(), 1);
    s.acknowledge(Ack {
        have: 1,
        durable: 1,
    });
    assert_eq!(next_alarm(&mut s, &c, 10, false, false), None);
}
#[test]
fn an_add_pulls_a_later_alarm_in() {
    let c = Config::new();
    assert_eq!(arm_at(None, 10, &c), Some(2010));
    assert_eq!(arm_at(Some(60_000), 10, &c), Some(2010));
    assert_eq!(arm_at(Some(2010), 10, &c), None);
    assert_eq!(arm_at(Some(500), 10, &c), None);
}
/// The node's events and alarm steps (`node::alarm`) over a leaf and its
/// root, on a fake clock; an alarm is cleared before it fires.
struct Tree {
    c: Config,
    leaf: State,
    root: State,
    leaf_alarm: Option<u64>,
    root_alarm: Option<u64>,
}
impl Tree {
    fn arm(alarm: &mut Option<u64>, now: u64, c: &Config) {
        if let Some(at) = arm_at(*alarm, now, c) {
            *alarm = Some(at);
        }
    }
    fn add(&mut self, now: u64) {
        self.leaf.add(&[("total".into(), 1)]).unwrap();
        Self::arm(&mut self.leaf_alarm, now, &self.c);
    }
    fn fire_leaf(&mut self, now: u64) {
        self.leaf_alarm = None;
        let plan = flush_plan(&self.leaf, true, Durable::Ready, now);
        let sealed = plan.seal && self.leaf.seal().unwrap();
        self.leaf.confirm_children();
        if plan.send {
            let ack = self
                .root
                .apply("leaf", &self.leaf.outbox.clone(), true)
                .unwrap();
            Self::arm(&mut self.root_alarm, now, &self.c);
            self.leaf.acknowledge(ack);
        }
        self.leaf_alarm = next_alarm(&mut self.leaf, &self.c, now, false, sealed);
    }
    fn fire_root(&mut self, now: u64) {
        self.root_alarm = None;
        self.root.confirm_children();
        self.root_alarm = next_alarm(&mut self.root, &self.c, now, false, false);
    }
    fn due(&mut self, now: u64) {
        let due = |a: Option<u64>| a.is_some_and(|at| at <= now);
        while due(self.leaf_alarm) || due(self.root_alarm) {
            if due(self.leaf_alarm) {
                self.fire_leaf(now);
            }
            if due(self.root_alarm) {
                self.fire_root(now);
            }
        }
    }
}
#[test]
fn steady_adds_flush_every_flush_interval() {
    // #728: after a seal and send, the confirm wait (4 s doubling to 60 s)
    // must not hold back a leaf that keeps taking adds.
    let mut t = Tree {
        c: Config::new(),
        leaf: State::default(),
        root: State::default(),
        leaf_alarm: None,
        root_alarm: None,
    };
    let start = 1_000_000;
    let (mut now, mut adds) = (start, 0);
    // An alarm due at T runs before an add arriving at T.
    while now < start + 60_000 {
        t.due(now);
        if (now - start) % 500 == 0 {
            t.add(now);
            adds += 1;
        }
        now += 100;
    }
    let applied = t.root.stats.batches_applied;
    assert!(
        applied >= 25,
        "{applied} batches applied at the root in 60 s"
    );
    // Adds stop: the rest arrives, and the confirm wait still backs off.
    for _ in 0..400 {
        let Some(next) = t.leaf_alarm.into_iter().chain(t.root_alarm).min() else {
            break;
        };
        now = now.max(next);
        t.due(now);
    }
    assert_eq!((t.leaf_alarm, t.root_alarm), (None, None));
    assert_eq!(
        t.root.totals["total"],
        Total {
            count: adds,
            sum: adds as i64
        }
    );
    assert_eq!(t.root.stats.gaps, 0);
    assert!(t.leaf.pending.is_empty() && t.leaf.outbox.is_empty());
}

// A durable snapshot includes ALL writes up to the durable point, including
// applies which a middle just sealed. Rollbacks discard only later writes.
#[derive(Clone, Default)]
struct ModelNode {
    live: State,
    durable: State,
    kept: [u64; 2],
    durable_kept: [u64; 2],
}
fn durable(n: &mut ModelNode) {
    n.durable = n.live.clone();
    n.durable_kept = n.kept;
}
fn alarm(nodes: &mut [ModelNode], i: usize, deliver: bool, answer: bool) {
    let parent = match i {
        0 => Some(4),
        1 | 2 => Some(3),
        3 => Some(4),
        _ => None,
    };
    if parent.is_some() {
        nodes[i].live.seal().unwrap();
    }
    durable(&mut nodes[i]);
    nodes[i].live.confirm_children();
    if let Some(p) = parent
        && deliver
        && !nodes[i].live.outbox.is_empty()
    {
        let batches = nodes[i].live.outbox.clone();
        let ack = nodes[p]
            .live
            .apply(&format!("child{i}"), &batches, p == 4)
            .unwrap();
        if answer {
            nodes[i].live.acknowledge(ack);
        }
    }
}
#[test]
fn rollback_and_repeated_request_model() {
    for rollback in [false, true] {
        for seed in 1u64..=24 {
            let mut rng = seed;
            let mut nodes = vec![ModelNode::default(); 5];
            let mut made = [0; 2];
            let mut saved: Vec<(usize, usize, BTreeMap<u64, Vec<u8>>)> = Vec::new();
            for step in 0..2000 {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let i = (rng as usize >> 8) % 5;
                match rng % 9 {
                    0..=2 => {
                        let leaf = i % 3;
                        let series = step % 2;
                        nodes[leaf].live.add(&[(format!("s{series}"), 1)]).unwrap();
                        nodes[leaf].kept[series] += 1;
                        made[series] += 1;
                        if rng % 11 == 0 {
                            durable(&mut nodes[leaf]);
                        }
                    }
                    3 | 4 => alarm(&mut nodes, i, true, rng % 3 == 0),
                    5 => {
                        alarm(&mut nodes, i, false, false);
                        if i < 4 && !nodes[i].live.outbox.is_empty() {
                            saved.push((
                                i,
                                if i == 0 || i == 3 { 4 } else { 3 },
                                nodes[i].live.outbox.clone(),
                            ));
                        }
                    }
                    6 if rollback => {
                        nodes[i].live = nodes[i].durable.clone();
                        nodes[i].kept = nodes[i].durable_kept;
                    }
                    7 if !saved.is_empty() => {
                        let (child, parent, b) = &saved[(rng as usize >> 16) % saved.len()];
                        nodes[*parent]
                            .live
                            .apply(&format!("child{child}"), b, *parent == 4)
                            .unwrap();
                    }
                    _ => {}
                }
                for (j, made) in made.iter().enumerate() {
                    let t = nodes[4]
                        .live
                        .totals
                        .get(&format!("s{j}"))
                        .copied()
                        .unwrap_or_default();
                    assert!(t.count <= *made, "seed={seed} step={step}");
                    assert_eq!(t.sum, t.count as i64);
                }
            }
            for _ in 0..12 {
                for i in 0..5 {
                    alarm(&mut nodes, i, true, true);
                }
            }
            for j in 0..2 {
                let kept: u64 = nodes[..3].iter().map(|n| n.kept[j]).sum();
                assert_eq!(
                    nodes[4].live.totals[&format!("s{j}")].count,
                    kept,
                    "seed={seed} rollback={rollback}"
                );
            }
            assert!(
                nodes[..4]
                    .iter()
                    .all(|n| n.live.pending.is_empty() && n.live.outbox.is_empty())
            );
            assert!(nodes.iter().all(|n| n.live.stats.gaps == 0));
        }
    }
}

fn render_total(t: &Total) -> String {
    format!("{},{}", t.count, t.sum)
}
fn render_rows(rows: &BTreeMap<String, Total>) -> String {
    rows.iter()
        .map(|(s, t)| format!("{s},{}", render_total(t)))
        .collect::<Vec<_>>()
        .join(";")
}
/// What this SDK's decoder of `message` reads from `body`, as
/// wire-vectors.txt writes it.
fn decoded(message: &str, body: &[u8]) -> Result<String, Error> {
    let (name, arg) = message.split_once(':').unwrap_or((message, ""));
    Ok(match name {
        "add" => decode_add(body)?
            .iter()
            .map(|(s, v)| format!("{s}={v}"))
            .collect::<Vec<_>>()
            .join(";"),
        "setup" => decode_setup(body)?.to_string(),
        "read" => decode_read(body)?.join(";"),
        "list" => {
            let (prefix, after, n) = decode_list(body)?;
            format!("{prefix},{after},{n}")
        }
        // A stats request has no fields: any body is a later version's.
        "stats" => "ok".into(),
        "batch" => render_rows(&decode_batch(body)?),
        "apply" => decode_apply(body)?
            .iter()
            .map(|(seq, b)| Ok(format!("{seq}:{}", render_rows(&decode_batch(b)?))))
            .collect::<Result<Vec<_>, Error>>()?
            .join(";"),
        "ack" => {
            let a = decode_ack(body)?;
            format!("{},{}", a.have, a.durable)
        }
        "read-reply" => decode_read_reply(body, arg.parse().unwrap())?
            .iter()
            .map(|t| t.as_ref().map_or("-".into(), render_total))
            .collect::<Vec<_>>()
            .join(";"),
        "list-reply" => {
            let (rows, more) = decode_list_reply(body, arg.parse().unwrap())?;
            std::iter::once(u8::from(more).to_string())
                .chain(rows.iter().map(|(s, t)| format!("{s},{}", render_total(t))))
                .collect::<Vec<_>>()
                .join(";")
        }
        "stats-reply" => {
            let s = Stats::decode(body)?;
            [
                s.children,
                s.batches_applied,
                s.repeats_skipped,
                s.gaps,
                s.batches_missed,
                s.saturations,
                s.unconfirmed,
                s.series,
                s.wanted,
                s.reached,
            ]
            .map(|v| v.to_string())
            .join(",")
        }
        _ => panic!("unknown message {message}"),
    })
}
/// The bytes this SDK writes for what `decoded` describes: each message's
/// first line in wire-vectors.txt, which every v1 SDK writes (the 0.15 SDKs
/// included).
fn encoded(message: &str, decoded: &str) -> Vec<u8> {
    let mut w = Writer::default();
    let total = |s: &str| {
        let (c, v) = s.split_once(',').unwrap();
        Total {
            count: c.parse().unwrap(),
            sum: v.parse().unwrap(),
        }
    };
    let rows = |s: &str| -> BTreeMap<String, Total> {
        s.split(';')
            .map(|r| {
                let (name, t) = r.split_once(',').unwrap();
                (name.to_owned(), total(t))
            })
            .collect()
    };
    match message.split(':').next().unwrap() {
        // The client's encoders, as `add_inner`, `setup`, `read` and `list`
        // write them.
        "add" => {
            let amounts: Vec<_> = decoded
                .split(';')
                .map(|a| a.split_once('=').unwrap())
                .collect();
            w.u64(amounts.len() as u64);
            for (s, v) in amounts {
                w.bytes(s.as_bytes()).u64(v.parse::<i64>().unwrap() as u64);
            }
        }
        "setup" => {
            w.u64(decoded.parse().unwrap());
        }
        "read" => {
            let names: Vec<_> = decoded.split(';').collect();
            w.u64(names.len() as u64);
            for s in names {
                w.bytes(s.as_bytes());
            }
        }
        "list" => {
            let p: Vec<_> = decoded.split(',').collect();
            w.bytes(p[0].as_bytes())
                .bytes(p[1].as_bytes())
                .u64(p[2].parse().unwrap());
        }
        "stats" => {}
        "batch" => return encode_batch(&rows(decoded)),
        "apply" => {
            return encode_apply(
                &decoded
                    .split(';')
                    .map(|b| {
                        let (seq, b) = b.split_once(':').unwrap();
                        (seq.parse().unwrap(), encode_batch(&rows(b)))
                    })
                    .collect(),
            );
        }
        "ack" => {
            let (h, d) = decoded.split_once(',').unwrap();
            w.u64(h.parse().unwrap()).u64(d.parse().unwrap());
        }
        "read-reply" => {
            for t in decoded.split(';') {
                if t == "-" {
                    w.u64(0);
                } else {
                    w.u64(1);
                    put_total(&mut w, total(t));
                }
            }
        }
        "list-reply" => {
            let mut parts = decoded.split(';');
            w.u64(parts.next().unwrap().parse().unwrap());
            let rows: Vec<_> = parts.collect();
            w.u64(rows.len() as u64);
            for r in rows {
                let (name, t) = r.split_once(',').unwrap();
                w.bytes(name.as_bytes());
                put_total(&mut w, total(t));
            }
        }
        "stats-reply" => {
            let v: Vec<u64> = decoded.split(',').map(|n| n.parse().unwrap()).collect();
            return Stats {
                children: v[0],
                batches_applied: v[1],
                repeats_skipped: v[2],
                gaps: v[3],
                batches_missed: v[4],
                saturations: v[5],
                unconfirmed: v[6],
                series: v[7],
                wanted: v[8],
                reached: v[9],
            }
            .encode();
        }
        m => panic!("unknown message {m}"),
    }
    w.finish()
}
#[test]
fn wire_vectors() {
    let mut first = std::collections::BTreeSet::new();
    for line in lines(include_str!("wire-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        let body = wire::unhex(p[1]).unwrap();
        match decoded(p[0], &body) {
            Ok(d) => assert_eq!(d, p[2], "{line}"),
            Err(e) => assert_eq!("invalid", p[2], "{line}: {e}"),
        }
        // Rule 3: the first line of a message is the bytes this SDK writes.
        if first.insert(p[0].split(':').next().unwrap()) {
            assert_eq!(wire::hex(&encoded(p[0], p[2])), p[1], "{line}");
        }
    }
}
#[test]
fn client_vectors() {
    let c = Config::new();
    let address = c.leaf("tree", 0);
    let mut nexts = 0;
    for line in lines(include_str!("client-vectors.txt")) {
        let p: Vec<_> = line.split('|').collect();
        match p[0] {
            "error" => {
                let r = if let Some(status) = p[1].strip_prefix("status:") {
                    // `+<value>`: an `x-wasmkeep-outcome` header, its name
                    // in lower then mixed case, alternately.
                    let mut values = status.split('+');
                    let status = values.next().unwrap();
                    let headers: Vec<_> = values
                        .enumerate()
                        .map(|(i, v)| {
                            let name = if i % 2 == 0 {
                                "x-wasmkeep-outcome"
                            } else {
                                "X-WasmKeep-Outcome"
                            };
                            (name.to_owned(), v.to_owned())
                        })
                        .collect();
                    Ok((
                        status.parse().unwrap(),
                        outcome_unknown(&headers),
                        b"text".to_vec(),
                    ))
                } else {
                    // The text `wire::call` gives for each `actors.call` error.
                    Err(match p[1].strip_prefix("call:").unwrap() {
                        "timeout" => format!("call to {address} timed out"),
                        "invalid-address" => format!("invalid address {address}: bad"),
                        "reentrant" => format!(
                            "call to {address} would re-enter an actor already in this call chain"
                        ),
                        "too-large" => format!("call to {address}: body too large"),
                        f => format!(
                            "call to {address} failed: {}",
                            f.strip_prefix("failed:").unwrap()
                        ),
                    })
                };
                let (result, retry) = outcome(&address, r);
                let kind = match result {
                    Ok(_) => "ok",
                    Err(Error::Invalid(_)) => "invalid",
                    Err(Error::Forbidden) => "forbidden",
                    Err(Error::Conflict) => "conflict",
                    Err(Error::Full) => "full",
                    Err(Error::Call(_)) => "call",
                    Err(e) => panic!("{e}"),
                };
                assert_eq!(kind, p[2], "{line}");
                assert_eq!(if retry { "next" } else { "-" }, p[3], "{line}");
            }
            "next" => {
                let route = if let Some(n) = p[1].strip_prefix("leaves:") {
                    Route::Leaves(n.parse().unwrap())
                } else {
                    let los: Vec<(u64, usize)> = p[1]
                        .strip_prefix("map:")
                        .unwrap()
                        .split(';')
                        .map(|e| {
                            let (lo, leaf) = e.split_once(':').unwrap();
                            (u64::from_str_radix(lo, 16).unwrap(), leaf.parse().unwrap())
                        })
                        .collect();
                    Route::Snapshot(Map {
                        version: 1,
                        entries: los
                            .iter()
                            .enumerate()
                            .map(|(i, (lo, leaf))| directory::Entry {
                                lo: *lo,
                                hi: los.get(i + 1).map(|e| e.0),
                                target: c.leaf("tree", *leaf),
                                version: 1,
                                meta: vec![],
                            })
                            .collect(),
                    })
                };
                let client = Client::new("tree").route(route);
                let point = u64::from_str_radix(p[2], 16).unwrap();
                let (first, next_point) = client.leaf_at(point).unwrap();
                assert_eq!(first, c.leaf("tree", p[3].parse().unwrap()), "{line}");
                let next = client.next_leaf(point, &first, next_point).unwrap();
                let want = (p[4] != "-").then(|| c.leaf("tree", p[4].parse().unwrap()));
                assert_eq!(next, want, "{line}");
                nexts += 1;
            }
            _ => panic!("bad vector {line}"),
        }
    }
    assert!(nexts > 0);
}

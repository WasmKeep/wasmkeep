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
    let mut bad = b.clone();
    bad.push(0);
    assert!(decode_batch(&bad).is_err());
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

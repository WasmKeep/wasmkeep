use super::*;
use crate::recorded_head::Position as Head;

fn tail(generation: u64) -> Tail {
    Tail {
        node: NodeName::new("w").unwrap(),
        store: RecordStore([7; 16]),
        generation,
    }
}

fn p(generation: u64, txid: u64) -> Position {
    Position { generation, txid }
}

fn append(txid: u64, parent: Position) -> Append {
    Append {
        actor: "counter/a".into(),
        generation: 4,
        segment: p(4, txid),
        parent,
        bytes: vec![txid as u8],
    }
}

/// A node is counted for every record that names it as its witness or
/// carries it as a tail, held or released, and for nothing else: not
/// for a record it holds, nor one that names another node.
#[tokio::test]
async fn records_naming_a_node_as_witness_are_counted() {
    use crate::control::Keys as _;
    use crate::object_store::ObjectStoreBucket;
    let bucket = ObjectStoreBucket::new(
        std::sync::Arc::new(object_store::memory::InMemory::new()),
        "wk",
    );
    let owners = "state/acme/shop/owners/";
    let witness = |node: &str| Witness {
        node: NodeName::new(node).unwrap(),
        store: RecordStore([7; 16]),
    };
    let record = |holder: Option<&str>, witness: Option<Witness>, tail: Option<Tail>| {
        OwnerRecord {
            holder: holder.map(|n| (n.to_owned(), "i".to_owned())),
            generation: 3,
            recorded: Some(RecordedHead {
                witness,
                tail,
                ..RecordedHead::UNKNOWN
            }),
        }
        .encode()
    };
    let put = async |name: &str, body: Vec<u8>| {
        bucket
            .put_body(&format!("{owners}{name}"), body)
            .await
            .unwrap();
    };
    assert_eq!(
        records_naming(&bucket, owners, "w").await.unwrap(),
        Naming::default()
    );
    // Held elsewhere, naming it: the case a drain used to miss.
    put("c/held", record(Some("a"), Some(witness("w")), None)).await;
    // A tail carried by a released record.
    put("c/tail", record(None, None, Some(tail(2)))).await;
    // Held by it, naming another; naming nobody; another app's.
    put("c/own", record(Some("w"), Some(witness("b")), None)).await;
    put("c/plain", record(Some("a"), None, None)).await;
    bucket
        .put_body(
            "state/acme/blog/owners/c/x",
            record(Some("a"), Some(witness("w")), None),
        )
        .await
        .unwrap();
    let naming = records_naming(&bucket, owners, "w").await.unwrap();
    assert_eq!((naming.records, naming.unreadable), (2, 0));
    assert_eq!(naming.first, ["c/held", "c/tail"]);
    assert!(!naming.none());
    assert!(records_naming(&bucket, owners, "z").await.unwrap().none());
    // What cannot be read may name any node.
    put("c/junk", b"junk".to_vec()).await;
    let naming = records_naming(&bucket, owners, "z").await.unwrap();
    assert_eq!((naming.records, naming.unreadable), (0, 1));
    assert!(!naming.none());
    // A migration tombstone (0.8.x) no longer decodes since 0.15: it is
    // counted unreadable, never as naming nobody (#641).
    put(
        "c/moved",
        b"wasmkeep-owner moved\nstate/acme/shop/\n".to_vec(),
    )
    .await;
    let naming = records_naming(&bucket, owners, "z").await.unwrap();
    assert_eq!((naming.records, naming.unreadable), (0, 2));
    assert!(!naming.none());
}

#[test]
fn the_witness_is_the_best_weight_with_the_owner_left_out() {
    let nodes = [
        ("a", StoreId([1; 16])),
        ("b", StoreId([2; 16])),
        ("c", StoreId([3; 16])),
    ];
    for key in ["c/x", "c/y", "c/z", "room/1"] {
        let all = crate::placement::best(key, nodes.iter().map(|(n, _)| *n)).unwrap();
        // The owner is the first weight: the witness is the second.
        let w = choose_witness(key, all, nodes.iter().copied()).unwrap();
        assert_ne!(w.node.as_str(), all);
        let second =
            crate::placement::best(key, nodes.iter().map(|(n, _)| *n).filter(|n| *n != all))
                .unwrap();
        assert_eq!(w.node.as_str(), second);
        let (_, store) = nodes.iter().find(|(n, _)| *n == second).unwrap();
        assert_eq!(w.store.0, store.0);
        // Another owner: the first weight is the witness.
        let other = nodes.iter().map(|(n, _)| *n).find(|n| *n != all).unwrap();
        assert_eq!(
            choose_witness(key, other, nodes.iter().copied())
                .unwrap()
                .node
                .as_str(),
            all
        );
    }
    // Only the owner, or nobody: a strict tenure.
    assert_eq!(choose_witness("c/x", "a", [("a", StoreId([1; 16]))]), None);
    assert_eq!(choose_witness("c/x", "a", []), None);
}

#[test]
fn rule_6_and_reaching_the_top() {
    assert!(covered(&tail(4), p(5, 1)));
    assert!(!covered(&tail(4), p(4, 9)));
    assert!(!covered(&tail(4), p(3, 9)));
    assert!(reaches(p(4, 3), p(4, 3)));
    assert!(reaches(p(5, 1), p(4, 3)));
    assert!(!reaches(p(4, 2), p(4, 3)));
    assert!(!reaches(p(3, 9), p(4, 3)));
}

#[test]
fn a_tail_is_one_chain_on_the_head() {
    let head = p(3, 7);
    let ok = [append(1, head), append(2, p(4, 1))];
    let l = l(head);
    assert_eq!(chain(&tail(4), "counter/a", &l, head, &ok), Ok(()));
    assert!(chain(&tail(4), "counter/a", &l, p(4, 6), &ok).is_err());
    let gap = [append(1, head), append(3, p(4, 2))];
    assert!(chain(&tail(4), "counter/a", &l, head, &gap).is_err());
    assert!(chain(&tail(5), "counter/a", &l, head, &ok).is_err());
    assert!(chain(&tail(4), "counter/b", &l, head, &ok).is_err());
    assert_eq!(chain(&tail(4), "counter/a", &l, head, &[]), Ok(()));
}

/// A listing whose restore ends at `at`: one snapshot there.
fn l(at: Position) -> Listing {
    Listing {
        segments: vec![],
        snapshots: (at != Position::default())
            .then_some(SegmentId {
                generation: at.generation,
                txid: at.txid,
            })
            .into_iter()
            .collect(),
    }
}

/// A listing of one chain of segments, `(generation, txid)` each the
/// child of the one before, from the empty database.
fn segments(chain: &[(u64, u64)]) -> Listing {
    let mut parent = 0;
    Listing {
        segments: chain
            .iter()
            .map(|&(generation, txid)| {
                let s = Segment {
                    id: SegmentId { generation, txid },
                    parent_generation: parent,
                };
                parent = generation;
                s
            })
            .collect(),
        snapshots: vec![],
    }
}

/// Calls answered from fixed values, recording their order.
struct Script {
    head: Vec<Listing>,
    seal: Vec<Result<Sealed, Silence>>,
    fail_upload: Option<usize>,
    log: Vec<String>,
}
impl TailCalls for Script {
    async fn listing(&mut self) -> Result<Listing, String> {
        self.log.push("head".into());
        Ok(self.head.remove(0))
    }
    async fn seal(&mut self, _: &Tail, head: Position) -> Result<Sealed, Silence> {
        self.log
            .push(format!("seal {}:{}", head.generation, head.txid));
        self.seal.remove(0)
    }
    async fn upload(&mut self, a: &Append) -> Result<(), String> {
        self.log.push(format!("upload {}", a.segment.txid));
        if self.fail_upload == Some(a.segment.txid as usize) {
            return Err("stopped".into());
        }
        Ok(())
    }
    async fn landed(&mut self, _: &Tail, at: Position) -> Result<(), Silence> {
        self.log.push(format!("landed {}", at.txid));
        Ok(())
    }
    fn started(&mut self, _: &Tail, head: Position, entries: usize) {
        self.log.push(format!(
            "started {}:{} {entries}",
            head.generation, head.txid
        ));
    }
}

fn block<F: Future>(f: F) -> F::Output {
    futures_util::FutureExt::now_or_never(f).expect("no real waits")
}

#[test]
fn a_resolution_seals_uploads_in_order_tells_and_marks_last() {
    let head = p(3, 7);
    let mut s = Script {
        head: vec![l(p(3, 6)), l(head)],
        seal: vec![
            Ok(Sealed::Behind),
            Ok(Sealed::Tail(vec![append(1, head), append(2, p(4, 1))])),
        ],
        fail_upload: None,
        log: vec![],
    };
    let mut marked = false;
    let out = block(resolve(&tail(4), "counter/a", &mut s, || {
        marked = true;
        Ok(())
    }));
    assert_eq!(
        out,
        Ok(Resolved::Uploaded {
            count: 2,
            top: p(4, 2),
            landed: true,
            kept: false,
            more: false
        })
    );
    assert!(marked);
    assert_eq!(
        s.log,
        [
            "head",
            "seal 3:6",
            "head",
            "seal 3:7",
            "started 3:7 2",
            "upload 1",
            "upload 2",
            "landed 2"
        ]
    );
}

#[test]
fn a_covered_tail_asks_nobody_and_failures_keep_it() {
    let mut s = Script {
        head: vec![l(p(5, 1))],
        seal: vec![],
        fail_upload: None,
        log: vec![],
    };
    assert_eq!(
        block(resolve(&tail(4), "counter/a", &mut s, || Ok(()))),
        Ok(Resolved::Covered { head: p(5, 1) })
    );
    assert_eq!(s.log, ["head"]);
    // Silent, behind three times, a failed upload, a lapse: unresolved,
    // and the hold never marked.
    let head = p(3, 7);
    let cases: Vec<(Script, Unresolved)> = vec![
        (
            Script {
                head: vec![l(head)],
                seal: vec![Err(Silence::OtherStore)],
                fail_upload: None,
                log: vec![],
            },
            Unresolved::Silent(Silence::OtherStore),
        ),
        (
            Script {
                head: vec![l(head), l(head), l(head)],
                seal: vec![Ok(Sealed::Behind), Ok(Sealed::Behind), Ok(Sealed::Behind)],
                fail_upload: None,
                log: vec![],
            },
            Unresolved::Behind,
        ),
        (
            Script {
                head: vec![l(head)],
                seal: vec![Ok(Sealed::Tail(vec![append(1, head), append(2, p(4, 1))]))],
                fail_upload: Some(2),
                log: vec![],
            },
            Unresolved::Bucket("stopped".into()),
        ),
    ];
    for (mut s, expected) in cases {
        let out = block(resolve(&tail(4), "counter/a", &mut s, || {
            panic!("marked unresolved")
        }));
        assert_eq!(out, Err(expected));
        assert!(
            !s.log.iter().any(|l| l.starts_with("landed")),
            "{:?}",
            s.log
        );
    }
    let mut s = Script {
        head: vec![l(head)],
        seal: vec![Ok(Sealed::Tail(vec![]))],
        fail_upload: None,
        log: vec![],
    };
    assert_eq!(
        block(resolve(&tail(4), "counter/a", &mut s, || Err(Late))),
        Err(Unresolved::Late)
    );
}

/// An earlier owner's late segment landed on the position the tenure was
/// restored from: the head is of an earlier generation, and what the
/// store returns builds on the base below it. Uploaded once the base is
/// on a listed chain; a listing without the base is listed again.
#[test]
fn a_tail_on_a_base_below_a_late_segment_of_an_earlier_generation() {
    let tail = tail(2);
    let entries = |actor: &str| {
        vec![
            Append {
                actor: actor.into(),
                generation: 2,
                segment: p(2, 9),
                parent: p(1, 8),
                bytes: vec![9],
            },
            Append {
                actor: actor.into(),
                generation: 2,
                segment: p(2, 10),
                parent: p(2, 9),
                bytes: vec![10],
            },
        ]
    };
    let full: Vec<(u64, u64)> = (1..=9).map(|t| (1, t)).collect();
    let mut s = Script {
        // First a listing that holds only a snapshot at the late
        // segment: the base is not on it.
        head: vec![l(p(1, 9)), segments(&full)],
        seal: vec![
            Ok(Sealed::Tail(entries("counter/a"))),
            Ok(Sealed::Tail(entries("counter/a"))),
        ],
        fail_upload: None,
        log: vec![],
    };
    let out = block(resolve(&tail, "counter/a", &mut s, || Ok(())));
    assert_eq!(
        out,
        Ok(Resolved::Uploaded {
            count: 2,
            top: p(2, 10),
            landed: true,
            kept: false,
            more: false
        })
    );
    assert_eq!(
        s.log,
        [
            "head",
            "seal 1:9",
            "head",
            "seal 1:9",
            "started 1:9 2",
            "upload 9",
            "upload 10",
            "landed 10"
        ]
    );
    // A base the listed chain does not hold below a head of the tail's
    // own generation is no chain.
    let own = segments(&[(1, 1), (2, 2)]);
    assert!(matches!(
        chain(&tail, "counter/a", &own, p(2, 2), &entries("counter/a")),
        Err(Chain::Broken(_))
    ));
    // Another actor's segments are no chain either.
    let full = segments(&full);
    assert!(matches!(
        chain(&tail, "counter/a", &full, p(1, 9), &entries("counter/b")),
        Err(Chain::Broken(_))
    ));
    assert_eq!(
        chain(&tail, "counter/a", &full, p(1, 9), &entries("counter/a")),
        Ok(())
    );
}

#[test]
fn a_seal_answer_from_the_named_store_only() {
    let store = StoreId([7; 16]);
    let other = StoreId([8; 16]);
    assert_eq!(
        sealed(
            Message::Tail {
                store,
                entries: vec![]
            },
            store
        ),
        Ok(Sealed::Tail(vec![]))
    );
    assert_eq!(sealed(Message::Failed { store }, store), Ok(Sealed::Behind));
    assert_eq!(
        sealed(Message::Failed { store: other }, store),
        Err(Silence::OtherStore)
    );
    assert_eq!(
        sealed(
            Message::Tail {
                store: other,
                entries: vec![]
            },
            store
        ),
        Err(Silence::OtherStore)
    );
    assert!(matches!(
        sealed(Message::Held { store }, store),
        Err(Silence::Failed(_))
    ));
}

/// A bucket of one record, for [`accept_loss`].
#[derive(Default)]
struct One(std::sync::Mutex<Option<(Vec<u8>, u64)>>);
impl Bucket for One {
    async fn get(&self, _: &str) -> Result<Option<(Vec<u8>, crate::lease::Version)>, BucketError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .clone()
            .map(|(b, v)| (b, crate::lease::Version(v.to_string()))))
    }
    async fn create(&self, _: &str, _: Vec<u8>) -> Result<crate::lease::Version, BucketError> {
        unreachable!()
    }
    async fn replace(
        &self,
        _: &str,
        body: Vec<u8>,
        expected: &crate::lease::Version,
    ) -> Result<crate::lease::Version, BucketError> {
        let mut o = self.0.lock().unwrap();
        let v = o.as_ref().map_or(0, |(_, v)| *v);
        if v.to_string() != expected.0 {
            return Err(BucketError::Conflict);
        }
        *o = Some((body, v + 1));
        Ok(crate::lease::Version((v + 1).to_string()))
    }
}

fn record(holder: Option<(&str, &str)>, witness: bool, tail_gen: Option<u64>) -> OwnerRecord {
    OwnerRecord {
        holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
        generation: 6,
        recorded: Some(RecordedHead {
            in_bucket: None,
            loss_accepted: None,
            head: Head::Known {
                generation: 5,
                txid: 3,
                checksum: 9,
            },
            set_at: 6,
            completeness: crate::recorded_head::Completeness::LowerBound,
            idle_since_ms: None,
            witness: witness.then(|| Witness {
                node: NodeName::new("w").unwrap(),
                store: RecordStore([7; 16]),
            }),
            tail: tail_gen.map(tail),
        }),
    }
}

#[test]
fn accepting_a_loss_clears_both_fields_and_the_head_one_generation_up() {
    for (r, generation) in [
        (record(Some(("a", "i")), true, None), 6),
        (record(None, false, Some(4)), 4),
    ] {
        let bucket = One(std::sync::Mutex::new(Some((r.encode(), 1))));
        let out = block(accept_loss(&bucket, "k", |_| true, async |_, _| Ok(true))).unwrap();
        assert_eq!(
            out,
            Loss::Accepted(GivenUp {
                node: NodeName::new("w").unwrap(),
                store: RecordStore([7; 16]),
                generation,
                written_at: 7,
                head: Kept::Unknown,
            })
        );
        let after = OwnerRecord::decode(&bucket.0.lock().unwrap().clone().unwrap().0).unwrap();
        assert_eq!(after.holder, None);
        assert_eq!(after.generation, 7);
        assert_eq!(after.recorded, Some(RecordedHead::UNKNOWN));
        assert!(!after.carries());
        // Again: nothing left to give up.
        assert_eq!(
            block(accept_loss(&bucket, "k", |_| true, async |_, _| Ok(true))).unwrap(),
            Loss::NoPointer
        );
    }
    // A live holder is left alone; another node's pointer too.
    let held = record(Some(("a", "i")), true, None);
    let bucket = One(std::sync::Mutex::new(Some((held.encode(), 1))));
    assert_eq!(
        block(accept_loss(&bucket, "k", |_| true, async |_, _| Ok(false))).unwrap(),
        Loss::Held { node: "a".into() }
    );
    assert_eq!(
        block(accept_loss(&bucket, "k", |_| false, async |_, _| Ok(true))).unwrap(),
        Loss::NotNamed
    );
    assert_eq!(
        OwnerRecord::decode(&bucket.0.lock().unwrap().clone().unwrap().0),
        Some(held)
    );
    assert_eq!(
        block(accept_loss(
            &One::default(),
            "k",
            |_| true,
            async |_, _| Ok(true)
        ))
        .unwrap(),
        Loss::Absent
    );
}

/// #622: when a record shows that no takeover will ask a store for a
/// tenure (here the tenure of generation 6, the records' own) again.
#[test]
fn a_tenure_is_over_once_the_record_moved_on_and_points_at_none_of_it() {
    let held = Some(("a", "i"));
    // The tenure's own record: held, it may still acknowledge, whether it
    // names a witness or not. Released with its tail, its bytes are owed.
    assert!(!tenure_over(&record(held, true, None), 6));
    assert!(!tenure_over(&record(held, false, None), 6));
    assert!(!tenure_over(&record(None, false, Some(6)), 6));
    // Released with no pointer: its backlog had landed.
    assert!(tenure_over(&record(None, false, None), 6));
    // A later tenure (6) over an earlier one (5): over unless the record
    // still carries a tail of it, or of one before it.
    assert!(tenure_over(&record(held, true, None), 5));
    assert!(tenure_over(&record(held, false, None), 5));
    assert!(tenure_over(&record(None, false, None), 5));
    assert!(!tenure_over(&record(held, false, Some(5)), 5));
    assert!(!tenure_over(&record(None, false, Some(5)), 5));
    assert!(!tenure_over(&record(None, false, Some(4)), 5));
    // A tail of a tenure after it is not its.
    assert!(tenure_over(&record(None, false, Some(5)), 4));
    // A record below the tenure is of another incarnation: nothing shown.
    assert!(!tenure_over(&record(None, false, None), 7));
    assert!(!tenure_over(&record(held, true, None), 7));
    // An accepted loss: over from the operator's write on, and told apart
    // while the record has no head of a later hold.
    let owed = record(None, false, Some(6));
    let mut lost = loss_accepted(&owed).unwrap();
    assert_eq!(over(&lost, 6), Some(Over::LossAccepted));
    lost.holder = Some(("b".into(), "j".into()));
    lost.generation += 1;
    assert_eq!(over(&lost, 6), Some(Over::LossAccepted));
    assert_eq!(over(&record(None, false, None), 5), Some(Over::Record));
    assert_eq!(over(&owed, 6), None);
    // A hold that never verified anything releases an unknown head at its
    // own generation: no loss.
    let mut own = record(None, false, None);
    own.recorded = Some(RecordedHead::UNKNOWN);
    assert_eq!(over(&own, 6), Some(Over::Record));
}

/// What a store looks for to bring writes home: the record points at it for that
/// tenure. Never for one that is over, nor after an accepted loss.
#[test]
fn a_store_is_owed_a_takeover_only_while_the_record_points_at_it() {
    let store = StoreId([7; 16]);
    let owed = |r: &OwnerRecord, generation| owed_to(r, "w", store, generation);
    for holder in [None, Some(("a", "i"))] {
        for witness in [false, true] {
            for tail in [None, Some(4), Some(5)] {
                let r = record(holder, witness, tail);
                for generation in 3..=7 {
                    let over = tenure_over(&r, generation);
                    assert!(!(over && owed(&r, generation)), "{r:?} {generation}");
                }
                if let Some((_, _, of)) = pointer(&r) {
                    assert!(owed(&r, of), "{r:?}");
                    assert!(!owed_to(&r, "v", store, of));
                    assert!(!owed_to(&r, "w", StoreId([8; 16]), of));
                    let lost = loss_accepted(&r).unwrap();
                    assert!((3..=8).all(|generation| !owed(&lost, generation)));
                }
            }
        }
    }
}

/// #622: an actor whose record is gone: over once the app's floor is at
/// the tenure's generation or above.
#[test]
fn a_removed_actors_tenure_is_over_under_the_floor() {
    assert!(removed_over(6, 6));
    assert!(removed_over(7, 6));
    assert!(!removed_over(5, 6));
    assert!(!removed_over(0, 1), "no floor");
}

/// [`Script`], in the process that owned the tenure and kept its writes.
struct Owner {
    script: Script,
    kept: Vec<Sealed>,
    carried: Result<bool, String>,
}
impl TailCalls for Owner {
    async fn listing(&mut self) -> Result<Listing, String> {
        self.script.listing().await
    }
    async fn seal(&mut self, tail: &Tail, head: Position) -> Result<Sealed, Silence> {
        self.script.seal(tail, head).await
    }
    async fn upload(&mut self, a: &Append) -> Result<(), String> {
        self.script.upload(a).await
    }
    async fn landed(&mut self, tail: &Tail, at: Position) -> Result<(), Silence> {
        self.script.landed(tail, at).await
    }
    fn kept(&mut self, _: &Tail, head: Position) -> Option<(Sealed, bool)> {
        self.script.log.push(format!("kept {}", head.txid));
        // The witness was asked for more than was kept.
        (!self.kept.is_empty()).then(|| (self.kept.remove(0), true))
    }
    async fn carried(&mut self, _: &Tail) -> Result<bool, String> {
        self.script.log.push("record".into());
        self.carried.clone()
    }
    fn started(&mut self, tail: &Tail, head: Position, entries: usize) {
        self.script.started(tail, head, entries);
    }
}

/// What the owner kept stands in for a silent witness only: never for one
/// that says the head is behind, never where a later generation covers the
/// tail, and not once the record carries the tail no more.
#[test]
fn what_the_owner_kept_stands_in_for_a_silent_witness_only() {
    let head = p(3, 7);
    let silent = || Err(Silence::NoAnswer("dead".into()));
    let owner = |heads: Vec<Position>, seal, kept, carried| Owner {
        script: Script {
            head: heads.into_iter().map(l).collect(),
            seal,
            fail_upload: None,
            log: vec![],
        },
        kept,
        carried,
    };
    let entries = || Sealed::Tail(vec![append(1, head), append(2, p(4, 1))]);
    let run = |o: &mut Owner| block(resolve(&tail(4), "counter/a", o, || Ok(())));

    let kept = vec![Sealed::Behind, entries()];
    let mut o = owner(vec![head, head], vec![silent(), silent()], kept, Ok(true));
    assert_eq!(
        run(&mut o),
        Ok(Resolved::Uploaded {
            count: 2,
            top: p(4, 2),
            landed: false,
            kept: true,
            more: true
        })
    );
    assert_eq!(
        o.script.log,
        [
            "head",
            "seal 3:7",
            "kept 7",
            "head",
            "seal 3:7",
            "kept 7",
            "record",
            "started 3:7 2",
            "upload 1",
            "upload 2"
        ]
    );

    // Nothing kept: as before.
    let mut o = owner(vec![head], vec![silent()], vec![], Ok(true));
    assert!(matches!(run(&mut o), Err(Unresolved::Silent(_))));
    // The witness answers.
    let behind = || Ok(Sealed::Behind);
    let mut o = owner(
        vec![head; 3],
        vec![behind(), behind(), behind()],
        vec![entries()],
        Ok(true),
    );
    assert_eq!(run(&mut o), Err(Unresolved::Behind));
    assert!(!o.script.log.iter().any(|l| l.starts_with("kept")));
    // Covered.
    let mut o = owner(vec![p(5, 1)], vec![], vec![entries()], Ok(true));
    assert_eq!(run(&mut o), Ok(Resolved::Covered { head: p(5, 1) }));
    // The loss was accepted since, or nobody knows: nothing is sent.
    for (carried, expected) in [
        (Ok(false), Unresolved::Moved),
        (
            Err("no answer".to_owned()),
            Unresolved::Bucket("no answer".into()),
        ),
    ] {
        let mut o = owner(vec![head], vec![silent()], vec![entries()], carried);
        assert_eq!(run(&mut o), Err(expected));
        assert!(!o.script.log.iter().any(|l| l.starts_with("upload")));
    }
    // Not one chain on the bucket's head.
    let gap = Sealed::Tail(vec![append(1, head), append(3, p(4, 2))]);
    let mut o = owner(vec![head], vec![silent()], vec![gap], Ok(true));
    assert!(matches!(run(&mut o), Err(Unresolved::NotAChain(_))));
}

/// ADR 0068, section 4: in an app that goes by its records an accepted loss keeps the head
/// and stamp that the bucket has, and says whose writes were given up. Of a head that is only
/// on the store given up, the same stamp stays on the last one that the bucket confirmed to
/// that hold, if the record names it and it is there. Otherwise none is kept: no hold would
/// ever reach it.
#[test]
fn an_accepted_loss_by_record_keeps_only_a_head_that_the_bucket_has() {
    let id = |generation, txid| SegmentId { generation, txid };
    let up_to = |last: u64, without: u64| {
        let mut listing = Listing::default();
        listing.snapshots.push(id(5, 1));
        let txids = (2..=last).filter(|txid| *txid != without);
        listing.segments.extend(txids.map(|txid| Segment {
            id: id(5, txid),
            parent_generation: 5,
        }));
        listing
    };
    let accept = |r: &OwnerRecord, listing: Option<Result<Listing, BucketError>>| {
        let bucket = One(std::sync::Mutex::new(Some((r.encode(), 1))));
        let loss = block(accept_loss_by_record(
            &bucket,
            "k",
            |_| true,
            async |_, _| Ok(true),
            async || listing.expect("it always lists"),
        ));
        let after = bucket.0.lock().unwrap().clone().unwrap().0;
        (loss, OwnerRecord::decode(&after).unwrap())
    };
    let at_2 = Head::Known {
        generation: 5,
        txid: 2,
        checksum: 8,
    };
    let held = record(Some(("a", "i")), true, None);
    let own_tail = record(None, false, Some(6));
    let earlier_tail = record(None, false, Some(4));
    let mut unknown = record(None, false, Some(4));
    unknown.recorded.as_mut().unwrap().head = Head::Unknown;
    unknown.recorded.as_mut().unwrap().set_at = 0;
    let there = || Some(Ok(up_to(3, 0)));
    let up_to_2 = || Some(Ok(up_to(2, 0)));
    // The hold had that much from the bucket's own answers.
    let mut behind = own_tail.clone();
    behind.recorded.as_mut().unwrap().in_bucket = Some(at_2);
    let mut from_nothing = own_tail.clone();
    from_nothing.recorded.as_mut().unwrap().in_bucket = Some(Head::Empty);
    // Beside it, one of a hold of before that was left out, on a base that is gone.
    let left_out = |last| {
        let mut listing = up_to(last, 0);
        listing.segments.push(Segment {
            id: id(5, 9),
            parent_generation: 4,
        });
        Some(Ok(listing))
    };
    for (r, listing, of, kept) in [
        (&held, there(), 6, Kept::Recorded),
        (&held, up_to_2(), 6, Kept::Unknown),
        (&own_tail, there(), 6, Kept::Recorded),
        // More than the head: it is on the way to the end.
        (&own_tail, Some(Ok(up_to(4, 0))), 6, Kept::Recorded),
        (&own_tail, up_to_2(), 6, Kept::Unknown),
        (&own_tail, Some(Ok(Listing::default())), 6, Kept::Unknown),
        (&behind, there(), 6, Kept::Recorded),
        (&behind, up_to_2(), 6, Kept::InBucket),
        (&behind, left_out(3), 6, Kept::Recorded),
        (&behind, left_out(2), 6, Kept::InBucket),
        (&behind, Some(Ok(up_to(1, 0))), 6, Kept::Unknown),
        (&from_nothing, up_to_2(), 6, Kept::InBucket),
        // Whoever stamped it: it is asked of the bucket.
        (&earlier_tail, there(), 4, Kept::Recorded),
        (&earlier_tail, up_to_2(), 4, Kept::Unknown),
        (&unknown, there(), 4, Kept::Unknown),
    ] {
        let (loss, after) = accept(r, listing);
        let Loss::Accepted(given) = loss.unwrap() else {
            panic!("{r:?}");
        };
        assert_eq!((given.generation, given.head), (of, kept), "{r:?}");
        let mut expected = RecordedHead {
            loss_accepted: Some(of),
            ..RecordedHead::UNKNOWN
        };
        let was = r.recorded.unwrap();
        match kept {
            Kept::Recorded => (expected.head, expected.set_at) = (was.head, was.set_at),
            Kept::InBucket => {
                (expected.head, expected.set_at) = (was.in_bucket.unwrap(), was.set_at);
            }
            Kept::Unknown => {}
        }
        assert_eq!((&after.holder, after.generation), (&None, 7));
        assert_eq!(after.recorded, Some(expected));
        // It is told apart for good, and from the tenure before it.
        let mut later = after.clone();
        later.generation = 9;
        later.recorded.as_mut().unwrap().head = Head::Empty;
        later.recorded.as_mut().unwrap().set_at = 7;
        for r in [&after, &later] {
            assert_eq!(over(r, of), Some(Over::LossAccepted), "{r:?}");
        }
        assert_eq!(over(&later, of - 1), Some(Over::Record));
        // Until the next one.
        later.recorded.as_mut().unwrap().tail = Some(tail(8));
        let (_, again) = accept(&later, there());
        assert_eq!(again.recorded.unwrap().loss_accepted, Some(8));
    }
    // A listing that fails, or whose history is not whole, says nothing of the head.
    let failed = Some(Err(BucketError::Unavailable("no answer".into())));
    let (loss, after) = accept(&own_tail, failed);
    assert!(matches!(loss, Err(BucketError::Unavailable(_))), "{loss:?}");
    assert_eq!(after, own_tail);
    // Neither of two heads can leave out what breaks off: what the first said stands.
    for (r, listing) in [
        (&own_tail, Some(Ok(up_to(4, 3)))),
        (&own_tail, left_out(2)),
        (&behind, left_out(1)),
        (&behind, Some(Ok(up_to(4, 2)))),
    ] {
        let (loss, after) = accept(r, listing);
        assert!(matches!(loss, Ok(Loss::NotWhole(_))), "{r:?}: {loss:?}");
        assert_eq!(&after, r);
    }
}

/// A hold that begins while the history is listed: nothing is given up of what it carries.
#[test]
fn an_accepted_loss_by_record_is_written_only_over_the_record_it_was_judged_by() {
    let r = record(None, false, Some(6));
    let bucket = One(std::sync::Mutex::new(Some((r.encode(), 1))));
    let mut taken = record(Some(("b", "j")), false, Some(6));
    taken.generation = 7;
    let loss = block(accept_loss_by_record(
        &bucket,
        "k",
        |_| true,
        async |_, _| Ok(true),
        async || {
            *bucket.0.lock().unwrap() = Some((taken.encode(), 2));
            Ok(Listing::default())
        },
    ));
    assert_eq!(loss.unwrap(), Loss::Changed);
    let after = bucket.0.lock().unwrap().clone().unwrap().0;
    assert_eq!(OwnerRecord::decode(&after), Some(taken));
}

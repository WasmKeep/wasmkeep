use super::*;
use crate::node_lease::{OwnerObject, OwnerRecord};

/// The ADR's example, byte for byte.
const EXAMPLE: &[u8] =
    b"wasmkeep-owner 2\n- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n";

fn known(generation: u64, txid: u64, checksum: u64) -> Position {
    Position::Known {
        generation,
        txid,
        checksum,
    }
}

#[test]
fn the_adr_example_decodes_and_encodes_byte_for_byte() {
    let r = OwnerRecord::decode(EXAMPLE).unwrap();
    assert_eq!(r.holder, None);
    assert_eq!(r.generation, 42);
    assert_eq!(
        r.recorded,
        Some(RecordedHead {
            in_bucket: None,
            loss_accepted: None,
            head: known(41, 187, 0x09ab_cdef_0123_4567),
            set_at: 42,
            completeness: Completeness::Complete,
            idle_since_ms: None,
            witness: None,
            tail: None,
        })
    );
    assert_eq!(r.encode(), EXAMPLE);
}

#[test]
fn every_valid_form_round_trips() {
    let held = Some(("n1".to_owned(), "i1".to_owned()));
    let cases = [
        (None, 3, RecordedHead::UNKNOWN),
        (held.clone(), 3, RecordedHead::UNKNOWN),
        (
            None,
            5,
            RecordedHead {
                in_bucket: None,
                loss_accepted: None,
                head: Position::Empty,
                set_at: 5,
                completeness: Completeness::Complete,
                idle_since_ms: Some(1_700_000_000_000),
                witness: None,
                tail: None,
            },
        ),
        (
            held.clone(),
            6,
            RecordedHead {
                in_bucket: None,
                loss_accepted: None,
                head: Position::Empty,
                set_at: 5,
                completeness: Completeness::CompleteInherited,
                idle_since_ms: Some(0),
                witness: None,
                tail: None,
            },
        ),
        (
            held.clone(),
            9,
            RecordedHead {
                in_bucket: None,
                loss_accepted: None,
                head: known(4, 1, 0),
                set_at: 7,
                completeness: Completeness::LowerBound,
                idle_since_ms: None,
                witness: None,
                tail: None,
            },
        ),
        (
            None,
            u64::MAX,
            RecordedHead {
                in_bucket: None,
                loss_accepted: None,
                head: known(u64::MAX, u64::MAX, u64::MAX),
                set_at: u64::MAX,
                completeness: Completeness::LowerBound,
                idle_since_ms: Some(u64::MAX),
                witness: None,
                tail: None,
            },
        ),
    ];
    for (holder, generation, recorded) in cases {
        let r = OwnerRecord {
            holder,
            generation,
            recorded: Some(recorded),
        };
        let body = r.encode();
        assert!(body.starts_with(b"wasmkeep-owner 2\n"));
        assert_eq!(OwnerRecord::decode(&body), Some(r), "{body:?}");
    }
}

/// A record without version 2 fields encodes exactly as today's
/// version 1 (the golden trace depends on it).
#[test]
fn a_version_1_record_is_unchanged() {
    let r = OwnerRecord {
        holder: Some(("a".into(), "i1".into())),
        generation: 3,
        recorded: None,
    };
    assert_eq!(r.encode(), b"wasmkeep-owner 1\na i1\n3\n");
    let free = OwnerRecord {
        holder: None,
        generation: 9,
        recorded: None,
    };
    assert_eq!(free.encode(), b"wasmkeep-owner 1\n- -\n9\n");
    assert_eq!(OwnerRecord::decode(&free.encode()), Some(free));
    // Version 1 keeps its historical, lenient parsing.
    assert_eq!(
        OwnerRecord::decode(b"wasmkeep-owner 1\n \n4\n").map(|r| r.holder),
        Some(Some((String::new(), String::new())))
    );
}

#[test]
fn malformed_or_invalid_version_2_records_are_rejected() {
    let h = "wasmkeep-owner 2\n";
    let bad: &[&str] = &[
        // Missing lines, extra lines, no final newline.
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\nx\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\nset-at 42\ncomplete\nidle-since -\n",
        // Checksum: uppercase, short, long, not hex.
        "- -\n42\nhead 41 187 09ABCDEF01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 9abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 009abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 g9abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        // Extra field, non-canonical numbers, overflow, signs.
        "- -\n42\nhead 41 187 09abcdef01234567 1\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 041 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at +42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since 18446744073709551616\n",
        "- -\n042\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -1\n",
        "- -\n42\nhead  41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete \nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\r\nset-at 42\ncomplete\nidle-since -\n",
        // Ordering: head generation above set-at, set-at above the
        // ownership generation, zero head generation, zero txid.
        "- -\n42\nhead 43 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 43\ncomplete\nidle-since -\n",
        "- -\n42\nhead 0 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 0 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        // Empty: zero stamp, or above the generation.
        "- -\n42\nempty\nset-at 0\ncomplete\nidle-since -\n",
        "- -\n42\nempty\nset-at 43\ncomplete\nidle-since -\n",
        // Unknown: a stamp, or anything but a lower bound.
        "- -\n42\nunknown\nset-at 1\nlower-bound\nidle-since -\n",
        "- -\n42\nunknown\nset-at 0\ncomplete\nidle-since -\n",
        // Phases: complete only released, complete-inherited only held.
        "n i\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete-inherited\nidle-since -\n",
        // Unknown words, missing idle line label, a bad holder line.
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\nfinished\nidle-since -\n",
        "- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\n-\n",
        "-\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "n i x\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since -\n",
        "n -\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "- i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        // Holder tokens: empty, whitespace or control characters
        // (review of slice 1).
        " \n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "n \n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        " i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "n\ti i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "n i\t\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "n i\u{7}\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "n\u{a0}x i\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "n i\u{85}\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\n",
        "",
    ];
    for tail in bad {
        let body = format!("{h}{tail}");
        assert_eq!(OwnerRecord::decode(body.as_bytes()), None, "{body:?}");
    }
    // Unknown numeric versions fail closed.
    for header in ["wasmkeep-owner 4", "wasmkeep-owner 0", "wasmkeep-owner 02"] {
        let body = format!("{header}\n- -\n4\n");
        assert_eq!(OwnerRecord::decode(body.as_bytes()), None);
        assert_eq!(OwnerObject::decode(body.as_bytes()), None);
    }
}

const STORE: &str = "0123456789abcdef0123456789abcdef";

fn store() -> StoreId {
    StoreId([
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd,
        0xef,
    ])
}

/// Version 3, byte for byte: a held record naming its witness, a held
/// record carrying a tail of an earlier generation, and a released
/// record keeping a tail of its own generation (ADR 0046, rules 1, 4
/// and 5).
#[test]
fn version_3_records_decode_and_encode_byte_for_byte() {
    let witness = format!(
        "wasmkeep-owner 3\na i1\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\nwitness w {STORE}\ntail -\n"
    );
    let held_tail = format!(
        "wasmkeep-owner 3\nb i2\n43\nhead 41 187 09abcdef01234567\nset-at 42\nlower-bound\nidle-since -\nwitness -\ntail w {STORE} 42\n"
    );
    let released_tail = format!(
        "wasmkeep-owner 3\n- -\n42\nhead 41 187 09abcdef01234567\nset-at 42\ncomplete\nidle-since 17\nwitness -\ntail w {STORE} 42\n"
    );
    let r = OwnerRecord::decode(witness.as_bytes()).unwrap();
    assert_eq!(r.holder, Some(("a".into(), "i1".into())));
    assert_eq!(
        r.witness(),
        Some(&Witness {
            node: NodeName::new("w").unwrap(),
            store: store()
        })
    );
    assert_eq!(r.tail(), None);
    assert_eq!(r.encode(), witness.as_bytes());
    let r = OwnerRecord::decode(held_tail.as_bytes()).unwrap();
    assert_eq!(r.witness(), None);
    assert_eq!(
        r.tail(),
        Some(&Tail {
            node: NodeName::new("w").unwrap(),
            store: store(),
            generation: 42
        })
    );
    assert_eq!(r.encode(), held_tail.as_bytes());
    let r = OwnerRecord::decode(released_tail.as_bytes()).unwrap();
    assert_eq!(r.holder, None);
    assert_eq!(r.tail().map(|t| t.generation), Some(42));
    assert_eq!(r.encode(), released_tail.as_bytes());
}

/// A record without a witness or a tail is written as before, byte
/// for byte: version 1 without a recorded head, version 2 with one.
#[test]
fn only_a_witness_or_a_tail_writes_version_3() {
    let v2 = OwnerRecord::decode(EXAMPLE).unwrap();
    assert!(!v2.carries());
    assert_eq!(v2.encode(), EXAMPLE);
    let held_v2 = OwnerRecord {
        holder: Some(("a".into(), "i1".into())),
        generation: 3,
        recorded: Some(RecordedHead::UNKNOWN),
    };
    assert_eq!(
        held_v2.encode(),
        b"wasmkeep-owner 2\na i1\n3\nunknown\nset-at 0\nlower-bound\nidle-since -\n"
    );
    let v1 = OwnerRecord {
        holder: None,
        generation: 9,
        recorded: None,
    };
    assert_eq!(v1.encode(), b"wasmkeep-owner 1\n- -\n9\n");
    let with_tail = OwnerRecord {
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("w").unwrap(),
                store: store(),
                generation: 2,
            }),
            ..RecordedHead::UNKNOWN
        }),
        ..held_v2
    };
    assert!(with_tail.encode().starts_with(b"wasmkeep-owner 3\n"));
    assert_eq!(OwnerRecord::decode(&with_tail.encode()), Some(with_tail));
}

#[test]
fn malformed_or_invalid_version_3_records_are_rejected() {
    let h = "wasmkeep-owner 3\n";
    let v2 = "unknown\nset-at 0\nlower-bound\nidle-since -\n";
    let bad: Vec<String> = vec![
        // Neither field: that record is version 2.
        format!("a i\n4\n{v2}witness -\ntail -\n"),
        // Both fields (rule 4).
        format!("a i\n4\n{v2}witness w {STORE}\ntail w {STORE} 3\n"),
        // A witness on a released record, or on its holder's node.
        format!("- -\n4\n{v2}witness w {STORE}\ntail -\n"),
        format!("w i\n4\n{v2}witness w {STORE}\ntail -\n"),
        // A tail at generation 0, at or above a held record's
        // generation, above a released one's.
        format!("a i\n4\n{v2}witness -\ntail w {STORE} 0\n"),
        format!("a i\n4\n{v2}witness -\ntail w {STORE} 4\n"),
        format!("- -\n4\n{v2}witness -\ntail w {STORE} 5\n"),
        // Store ids: uppercase, short, long, not hex.
        format!("a i\n4\n{v2}witness w 0123456789ABCDEF0123456789abcdef\ntail -\n"),
        format!("a i\n4\n{v2}witness w 0123456789abcdef0123456789abcde\ntail -\n"),
        format!("a i\n4\n{v2}witness w 0123456789abcdef0123456789abcdef0\ntail -\n"),
        format!("a i\n4\n{v2}witness w 0123456789abcdef0123456789abcdeg\ntail -\n"),
        // Node tokens: not a node id (uppercase, a dot, 65 bytes).
        format!("a i\n4\n{v2}witness W {STORE}\ntail -\n"),
        format!("a i\n4\n{v2}witness w.x {STORE}\ntail -\n"),
        format!("a i\n4\n{v2}witness {} {STORE}\ntail -\n", "w".repeat(65)),
        // Node tokens: `-`, empty, missing store, extra fields.
        format!("a i\n4\n{v2}witness - {STORE}\ntail -\n"),
        format!("a i\n4\n{v2}witness  {STORE}\ntail -\n"),
        format!("a i\n4\n{v2}witness w\ntail -\n"),
        format!("a i\n4\n{v2}witness w {STORE} 1\ntail -\n"),
        format!("a i\n4\n{v2}witness -\ntail w {STORE} 3 1\n"),
        format!("a i\n4\n{v2}witness -\ntail w {STORE}\n"),
        format!("a i\n4\n{v2}witness -\ntail w {STORE} 03\n"),
        // Missing, reordered or extra lines; no final newline.
        format!("a i\n4\n{v2}tail w {STORE} 3\n"),
        format!("a i\n4\n{v2}tail w {STORE} 3\nwitness -\n"),
        format!("a i\n4\n{v2}witness -\ntail w {STORE} 3\nx\n"),
        format!("a i\n4\n{v2}witness -\ntail w {STORE} 3"),
        format!("a i\n4\n{v2}"),
    ];
    for tail in &bad {
        let body = format!("{h}{tail}");
        assert_eq!(OwnerRecord::decode(body.as_bytes()), None, "{body:?}");
    }
    // Version 3's lines under a version 2 header are not version 2.
    let body = format!("wasmkeep-owner 2\na i\n4\n{v2}witness -\ntail w {STORE} 3\n");
    assert_eq!(OwnerRecord::decode(body.as_bytes()), None);
    // A node id of 64 bytes is one.
    let body = format!(
        "{h}a i\n4\n{v2}witness {} {STORE}\ntail -\n",
        "w".repeat(64)
    );
    assert!(OwnerRecord::decode(body.as_bytes()).is_some());
    // The tail may name the holder's own node: the witness took over.
    let body = format!("{h}w i\n4\n{v2}witness -\ntail w {STORE} 3\n");
    assert!(OwnerRecord::decode(body.as_bytes()).is_some());
}

/// The version 2 decoder of 0.11, frozen as shipped (the header test
/// only: what follows it is never reached): it reads nothing of a
/// version 3 record, so a 0.11 node treats one as corrupt rather than
/// as free or as a record without its witness.
#[test]
fn the_0_11_decoder_rejects_version_3() {
    fn decoder_of_0_11(body: &[u8]) -> bool {
        let Some(header) = std::str::from_utf8(body)
            .ok()
            .and_then(|t| t.lines().next())
        else {
            return false;
        };
        matches!(header, "wasmkeep-owner 1" | "wasmkeep-owner 2")
    }
    let body = format!(
        "wasmkeep-owner 3\na i1\n42\nunknown\nset-at 0\nlower-bound\nidle-since -\nwitness w {STORE}\ntail -\n"
    );
    assert!(OwnerRecord::decode(body.as_bytes()).is_some());
    assert!(!decoder_of_0_11(body.as_bytes()));
    assert_eq!(old_decode(body.as_bytes()), None);
}

/// Today's version 1 decoder, frozen as shipped: it reads nothing of a
/// version 2 record, so an old server treats one as corrupt
/// (acquisition, routing and expiry alike) rather than as free.
fn old_decode(body: &[u8]) -> Option<(Option<(String, String)>, u64)> {
    let text = std::str::from_utf8(body).ok()?;
    let mut lines = text.lines();
    if lines.next()? != "wasmkeep-owner 1" {
        return None;
    }
    let (id, instance) = lines.next()?.split_once(' ')?;
    let generation = lines.next()?.parse().ok()?;
    Some((
        (id != "-").then(|| (id.to_owned(), instance.to_owned())),
        generation,
    ))
}

#[test]
fn the_old_decoder_rejects_version_2() {
    assert_eq!(old_decode(EXAMPLE), None);
    let held = OwnerRecord {
        holder: Some(("n".into(), "i".into())),
        generation: 3,
        recorded: Some(RecordedHead::UNKNOWN),
    };
    assert_eq!(old_decode(&held.encode()), None);
    // And reads version 1 as the new decoder does.
    let v1 = OwnerRecord {
        holder: Some(("n".into(), "i".into())),
        generation: 3,
        recorded: None,
    };
    assert_eq!(
        old_decode(&v1.encode()),
        Some((v1.holder.clone(), v1.generation))
    );
}

/// A migration tombstone (0.8.x, at bare keys no reader lists) is no
/// longer decoded (0.15): neither a record nor anything else, so a
/// reader that met one would fail closed. Records still decode.
#[test]
fn a_migration_tombstone_is_never_a_record() {
    for body in [
        &b"wasmkeep-owner moved\np2/\n"[..],
        b"wasmkeep-owner moved\np2/\nnone\n",
        b"wasmkeep-owner moved\n\n",
    ] {
        assert_eq!(OwnerObject::decode(body), None);
        assert_eq!(OwnerRecord::decode(body), None);
    }
    for body in [EXAMPLE.to_vec(), b"wasmkeep-owner 1\n- -\n4\n".to_vec()] {
        assert_eq!(
            OwnerObject::decode(&body),
            Some(OwnerObject::Record(OwnerRecord::decode(&body).unwrap()))
        );
    }
}

/// ADR 0068: what the bucket has of a head that a witness may have alone is one line more,
/// after the tail and before an accepted loss, and only beside a tail. It is another head of
/// the same stamp.
#[test]
fn what_the_bucket_has_is_one_line_more_beside_a_tail() {
    let tail = Tail {
        node: NodeName::new("w").unwrap(),
        store: StoreId([1; 16]),
        generation: 41,
    };
    let mut r = OwnerRecord::decode(EXAMPLE).unwrap();
    let alone = r.encode();
    r.recorded.as_mut().unwrap().tail = Some(tail);
    let recorded = r.recorded.unwrap();
    let Position::Known {
        generation, txid, ..
    } = recorded.head
    else {
        unreachable!("{recorded:?}")
    };
    let before = r.encode();
    let line = |said: &str| format!("in-bucket {said}\n").into_bytes();
    let there = Position::Known {
        generation,
        txid: txid - 1,
        checksum: 0xab,
    };
    let known = format!("{generation} {} 00000000000000ab", txid - 1);
    for (at, said) in [(there, known.as_str()), (Position::Empty, "empty")] {
        let said = line(said);
        for (loss, last) in [(None, &b""[..]), (Some(40), b"loss-accepted 40\n")] {
            let recorded = r.recorded.as_mut().unwrap();
            (recorded.in_bucket, recorded.loss_accepted) = (Some(at), loss);
            let body = r.encode();
            assert_eq!(body, [before.as_slice(), &said, last].concat());
            assert_eq!(OwnerRecord::decode(&body), Some(r.clone()));
        }
        assert_eq!(
            OwnerRecord::decode(&[alone.as_slice(), &said].concat()),
            None
        );
        let turned = [before.as_slice(), b"loss-accepted 40\n", &said].concat();
        assert_eq!(OwnerRecord::decode(&turned), None);
        let twice = [before.as_slice(), &said, &said].concat();
        assert_eq!(OwnerRecord::decode(&twice), None);
    }
    let above = format!("{} 3 00000000000000ab", recorded.set_at + 1);
    let head = String::from_utf8(before.clone()).unwrap();
    let head = head.lines().find_map(|l| l.strip_prefix("head ")).unwrap();
    for wrong in [
        "unknown",
        "",
        "-",
        "4 3",
        "0 3 00000000000000ab",
        &above,
        head,
    ] {
        let body = [before.as_slice(), &line(wrong)].concat();
        assert_eq!(OwnerRecord::decode(&body), None, "{wrong:?}");
    }
    r = OwnerRecord::decode(&before).unwrap();
    assert_eq!(r.recorded.unwrap().in_bucket, None);
}

/// ADR 0068: an accepted loss is one line more, the last one, in version 2 and in version 3.
/// A record without one is byte for byte what it was. It is of an earlier generation than
/// the record.
#[test]
fn an_accepted_loss_is_one_line_more() {
    let tail = Tail {
        node: NodeName::new("w").unwrap(),
        store: StoreId([1; 16]),
        generation: 41,
    };
    for tail in [None, Some(tail)] {
        let mut r = OwnerRecord::decode(EXAMPLE).unwrap();
        r.recorded.as_mut().unwrap().tail = tail;
        let before = r.encode();
        r.recorded.as_mut().unwrap().loss_accepted = Some(40);
        let body = r.encode();
        assert_eq!(body, [before.as_slice(), b"loss-accepted 40\n"].concat());
        assert_eq!(OwnerRecord::decode(&body), Some(r.clone()));
        for wrong in [
            "0",
            "42",
            "43",
            "-",
            "040",
            "",
            "40 1",
            "40\nloss-accepted 40",
        ] {
            let body = [
                before.as_slice(),
                format!("loss-accepted {wrong}\n").as_bytes(),
            ]
            .concat();
            assert_eq!(OwnerRecord::decode(&body), None, "{wrong:?}");
        }
    }
    let r = OwnerRecord::decode(EXAMPLE).unwrap();
    assert_eq!(r.recorded.unwrap().loss_accepted, None);
}

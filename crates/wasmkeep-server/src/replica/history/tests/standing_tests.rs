//! What a reader that holds nothing may say (ADR 0068, section 5), for each thing it can find.

use super::*;
use standing::{Gate, Looked, Standing, Why};
use wasmkeep_cluster::app_format::{self, floor};
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::{Completeness, Position, RecordedHead};
use wasmkeep_cluster::restored_to::{self, RestoredTo};
use wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;

const TAIL: &str = "c/a%25%20b";

async fn put(f: &Fixture, key: &str, body: Vec<u8>) {
    f.store
        .put(&StorePath::from(key), PutPayload::from(body))
        .await
        .unwrap();
}

/// The fixture's app, which goes by its records, with one actor of generation 1.
async fn gated() -> Fixture {
    let f = Fixture::new().await;
    let release = floor::encode(HISTORY_BY_RECORD_RELEASE);
    put(&f, &floor::key_of(&f.root), release).await;
    let enabled = app_format::ENABLED_BODY.to_vec();
    put(&f, &app_format::key_of(&f.root), enabled).await;
    f
}

/// The record of hold `generation`: hold `set_at` took `end`.
async fn own(f: &Fixture, generation: u64, end: SegmentId, set_at: u64) {
    let record = OwnerRecord {
        holder: None,
        generation,
        recorded: Some(RecordedHead {
            head: Position::Known {
                generation: end.generation,
                txid: end.txid,
                checksum: 1 << 63,
            },
            set_at,
            completeness: Completeness::LowerBound,
            ..RecordedHead::UNKNOWN
        }),
    };
    let key = f.root.bucket_key(Family::Owners, TAIL);
    put(f, &key, record.encode()).await;
}

async fn restored(f: &Fixture, generation: u64) {
    let to = RestoredTo {
        generation,
        at_ms: 5,
        id: "r1".into(),
    };
    let key = f.root.whole(&restored_to::key(&f.root));
    put(f, &key, to.encode()).await;
}

/// A look, in which `between` runs after each listing, given how many there were.
async fn look(f: &Fixture, between: impl AsyncFn(usize)) -> (Looked, usize) {
    let gate = Gate::of(&f.store, &f.root).await;
    let folder = format!("{}/", f.root.bucket_key(Family::History, TAIL));
    let looks = std::cell::Cell::new(0);
    let owner = standing::owner_of(&f.root, TAIL);
    let list = async || {
        let listed = list_objects(&f.store, &folder).await;
        looks.set(looks.get() + 1);
        between(looks.get()).await;
        listed
    };
    let looked = standing::look(&f.store, &owner, &gate, list).await;
    (looked.unwrap(), looks.get())
}

fn why(looked: &Looked, end: SegmentId) -> Option<Why> {
    looked.standing(end).why().cloned()
}

#[tokio::test]
async fn the_gate_is_shut_without_a_floor_a_format_or_beside_an_older_node() {
    let f = Fixture::new().await;
    assert_eq!(Gate::of(&f.store, &f.root).await, Gate::Shut);
    let f = gated().await;
    assert!(matches!(
        Gate::of(&f.store, &f.root).await,
        Gate::Open { .. }
    ));
    let node = |state: &str, words: &str| {
        let at = crate::alarm::now_ms_i64() + 60_000;
        format!(
            "wasmkeep-node 3\n{state} beef\n{at}\nn\nhttp://127.0.0.1:9\n0.28.0\nacme/shop\n\n\n\
             serving\n\n{words}\n"
        )
    };
    let word = wasmkeep_cluster::ancestry::WORD;
    for (state, words, shut) in [
        ("live", "take front", true),
        ("released", "take front", false),
        ("live", word, false),
    ] {
        put(&f, "prefix/nodes/n", node(state, words).into_bytes()).await;
        let gate = Gate::of(&f.store, &f.root).await;
        assert_eq!(gate.is_shut(), shut, "{state} {words}: {gate:?}");
        // Whoever knows that no node is live asks for no more than the settings.
        let will = standing::will_go_by_records(&f.store, &f.root).await;
        assert_eq!(will, Ok(true));
    }
    put(&f, &floor::key_of(&f.root), b"no floor".to_vec()).await;
    let gate = Gate::of(&f.store, &f.root).await;
    assert!(matches!(gate, Gate::Unknown(_)), "{gate:?}");
    let (looked, _) = look(&f, async |_| ()).await;
    assert!(matches!(why(&looked, id(1, 1)), Some(Why::Gate(_))));
}

#[tokio::test]
async fn a_history_is_certified_by_its_record_alone() {
    let mut f = gated().await;
    f.increment(1, 2, 1, 200).await;
    let end = id(1, 2);
    for (generation, stamp, certified) in [
        // Written by the record's own hold.
        (1, (id(1, 1), 1), true),
        // Taken by the hold that says so, whoever had it since.
        (3, (end, 2), true),
        // Not told yet by hold 3.
        (3, (id(1, 1), 1), false),
    ] {
        own(&f, generation, stamp.0, stamp.1).await;
        let (looked, looks) = look(&f, async |_| ()).await;
        assert_eq!(looks, 1);
        let expected = if certified { None } else { Some(Why::NotSaid) };
        assert_eq!(why(&looked, end), expected, "{generation} {stamp:?}");
        assert_eq!(looked.left_out.len(), 0);
    }
    // An upload of hold 2, which nobody built on, once hold 3 has told where it began.
    own(&f, 3, end, 3).await;
    f.increment(2, 3, 1, 300).await;
    let (looked, _) = look(&f, async |_| ()).await;
    assert_eq!((looked.objects.len(), looked.left_out.len()), (2, 1));
    assert_eq!(looked.standing(end), Standing::Certified);
    let (read, n) = f.read(Point::Head).await;
    assert_eq!((read.position, n, read.left_out), (end, 2, 1));
    assert_eq!(read.standing, Standing::Certified);
}

/// The record is read before the listing and after it.
#[tokio::test]
async fn a_record_that_changes_meanwhile_is_read_again() {
    let f = gated().await;
    let end = id(1, 1);
    own(&f, 2, end, 2).await;
    let (looked, looks) = look(&f, async |n| {
        if n == 1 {
            own(&f, 3, end, 3).await;
        }
    })
    .await;
    assert_eq!((looks, looked.standing(end)), (2, Standing::Certified));
    assert_eq!(looked.stamp().unwrap().hold, 3);
    let (looked, looks) = look(&f, async |n| {
        let generation = 10 + u64::try_from(n).unwrap();
        own(&f, generation, end, generation).await;
    })
    .await;
    assert_eq!((looks, why(&looked, end)), (4, Some(Why::Changed)));
}

/// A restore of the whole app by an older version wrote no record: what it brought back is
/// certified for as long as no hold touched it, and no other restore came.
#[tokio::test]
async fn an_actor_as_a_restore_left_it_is_certified_without_a_record() {
    let mut f = gated().await;
    let end = id(1, 1);
    let (looked, _) = look(&f, async |_| ()).await;
    assert_eq!(why(&looked, end), Some(Why::NoRecord));
    restored(&f, 4).await;
    let (looked, _) = look(&f, async |_| ()).await;
    assert_eq!(looked.standing(end), Standing::Certified);
    // Another restore, between the listing and the second read.
    let (looked, _) = look(&f, async |_| restored(&f, 9).await).await;
    assert_eq!(why(&looked, end), Some(Why::NoRecord));
    // A later hold than those that it brought back.
    restored(&f, 4).await;
    f.increment(5, 2, 1, 200).await;
    let (looked, _) = look(&f, async |_| ()).await;
    assert_eq!(why(&looked, id(5, 2)), Some(Why::NoRecord));
    // One that cannot be read says nothing.
    let key = f.root.whole(&restored_to::key(&f.root));
    put(&f, &key, b"what".to_vec()).await;
    let (looked, _) = look(&f, async |_| ()).await;
    assert_eq!(why(&looked, id(5, 2)), Some(Why::NoRecord));
    // Nor does a record that is none.
    let owner = f.root.bucket_key(Family::Owners, TAIL);
    put(&f, &owner, b"what".to_vec()).await;
    let (looked, _) = look(&f, async |_| ()).await;
    assert!(matches!(why(&looked, id(5, 2)), Some(Why::Unread(_))));
}

/// `--require-owner-match` in such an app refuses what is provisional, and nothing else.
#[tokio::test]
async fn an_owner_match_is_a_certified_history() {
    let f = gated().await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    for (generation, set_at, certified) in [(7, 1, false), (7, 7, true)] {
        own(&f, generation, id(1, 1), set_at).await;
        if !certified {
            own(&f, generation, id(1, 9), set_at).await;
        }
        let options = Options {
            max_bytes: 1 << 20,
            tmpdir: Some(dir.path()),
            require_owner_match: true,
            opener: None,
        };
        let read = export_with_options(&f.store, &f.root, &f.actor, Point::Head, &out, options);
        let read = read.await;
        assert_eq!(read.is_ok(), certified, "{read:?}");
        assert_eq!(out.exists(), certified);
        if !certified {
            assert!(matches!(read, Err(Error::OwnerMismatch { .. })), "{read:?}");
        }
    }
}

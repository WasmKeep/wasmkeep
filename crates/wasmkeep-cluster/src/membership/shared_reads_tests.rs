use super::*;

fn ids(n: &Next<&'static str>) -> Vec<String> {
    match n {
        Next::Read(r) => r.ids.clone(),
        other => panic!("{other:?}"),
    }
}

/// Each node once a round for every runtime of the process: the nodes
/// that may still write and each runtime's own id, at the shortest
/// period; nothing while no runtime is joined.
#[test]
fn one_round_reads_each_node_once_for_every_runtime() {
    let s: SharedReads<&'static str> = SharedReads::new();
    assert_eq!(s.round(["c".to_owned()], |_| true), Next::Idle);
    let shop = s.join("shop-1", 3_000, "shop");
    s.join("blog-1", 1_000, "blog");
    let writers = || ["blog-1", "c", "shop-1", "d"].map(str::to_owned);
    let Next::Read(r) = s.round(writers(), |_| true) else {
        panic!()
    };
    assert_eq!(r.ids, ["blog-1", "c", "d", "shop-1"]);
    assert_eq!(r.period_ms, 1_000);
    assert_eq!(s.period_ms(), Some(1_000));
    assert_eq!(r.runtimes, ["shop", "blog"]);
    // The first runtime leaves: the reads go on for the other.
    s.leave(shop);
    assert_eq!(
        ids(&s.round(writers(), |_| true)),
        ["blog-1", "c", "d", "shop-1"]
    );
    // A runtime `alive` refuses is dropped as if it had left.
    assert_eq!(s.round(writers(), |h| *h != "blog"), Next::Idle);
    assert!(s.runtimes(|_| true).is_empty());
    // One joins again: the reads resume.
    s.join("shop-1", 3_000, "shop");
    assert_eq!(ids(&s.round(["c".to_owned()], |_| true)), ["c", "shop-1"]);
}

/// The broken variant the simulations check: the reads end with the
/// first runtime that joined, whoever else is joined.
#[test]
fn the_broken_reader_ends_with_its_first_runtime() {
    let s: SharedReads<&'static str> = SharedReads::with_fault(ReaderFault::EndsWithFirst);
    let shop = s.join("shop-1", 1_000, "shop");
    s.join("blog-1", 1_000, "blog");
    assert!(matches!(s.round(Vec::new(), |_| true), Next::Read(_)));
    s.leave(shop);
    assert_eq!(s.round(Vec::new(), |_| true), Next::Ended);
}

/// One early read per heartbeat for the process: a second runtime due
/// to read the same node early for the same heartbeat waits for the
/// first one's read while it is under way, and does not read once it
/// landed; a newer heartbeat may be read early again.
#[test]
fn a_node_is_read_early_once_a_heartbeat_for_the_process() {
    let s: SharedReads<&'static str> = SharedReads::new();
    s.join("shop-1", 1_000, "shop");
    let due = |w: u64| [("c".to_owned(), w), ("d".to_owned(), 7)];
    let reads = |read: &[&str], pending: &[&str]| EarlyReads {
        read: read.iter().map(|id| (*id).to_owned()).collect(),
        pending: pending.iter().map(|id| (*id).to_owned()).collect(),
    };
    assert_eq!(s.read_early(due(5)), reads(&["c", "d"], &[]));
    assert_eq!(s.read_early(due(5)), reads(&[], &["c", "d"]));
    s.early_reads_ended(&["c".to_owned(), "d".to_owned()], &[]);
    assert_eq!(s.read_early(due(5)), reads(&[], &[]));
    assert_eq!(s.read_early(due(6)), reads(&["c"], &[]));
    // A node no longer read by the rounds is forgotten.
    let _ = s.round(["c".to_owned()], |_| true);
    assert_eq!(s.read_early(due(6)), reads(&["d"], &["c"]));
}

/// An early read that failed or timed out was no read: another
/// runtime due to read that node early for the same heartbeat reads it
/// (the trust in a live peer must not lapse until the next round).
#[test]
fn an_early_read_that_failed_is_read_by_another_runtime() {
    let s: SharedReads<&'static str> = SharedReads::new();
    s.join("shop-1", 1_000, "shop");
    let due = || [("c".to_owned(), 5)];
    assert_eq!(s.read_early(due()).read, ["c"]);
    assert_eq!(s.read_early(due()).pending, ["c"]);
    s.early_reads_ended(&["c".to_owned()], &["c".to_owned()]);
    assert_eq!(s.read_early(due()).read, ["c"]);
}

/// A runtime reads the nodes itself when the process's rounds have
/// been quiet (no round issued or landed) for more than its period and
/// a quarter, as when the task of the rounds ended; the broken variant
/// never does.
#[test]
fn a_runtime_reads_itself_once_the_rounds_are_quiet_past_its_period() {
    let s: SharedReads<&'static str> = SharedReads::new();
    assert!(!s.rounds_stalled(Some(1_000), 1_000));
    assert!(!s.rounds_stalled(Some(1_250), 1_000));
    assert!(s.rounds_stalled(Some(1_251), 1_000));
    assert!(s.rounds_stalled(None, 1_000));
    let broken: SharedReads<&'static str> = SharedReads::with_fault(ReaderFault::NoFallback);
    assert!(!broken.rounds_stalled(Some(60_000), 1_000));
}

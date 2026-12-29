//! A queue between SDK releases: one class opened by 0.25.0, by this SDK and
//! by 0.25.0 again. What 0.25.0 does is in
//! `conformance/schema/queue-0.25.0.json`, statement by statement.
use super::store::{self, PATTERN};
use super::*;
use crate::json::{self, Json};

/// The two SDKs a queue class is built with, in turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sdk {
    Old,
    New,
}
use Sdk::{New, Old};

/// 0.25.0, by its statements.
struct Frozen(Json);

impl Frozen {
    fn read() -> Self {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/schema/queue-0.25.0.json"
        );
        Self(json::parse(&std::fs::read_to_string(path).unwrap()).unwrap())
    }
    fn sql(&self, name: &str) -> &str {
        self.0.get(name).and_then(Json::as_str).unwrap()
    }
    fn list(&self, name: &str) -> Vec<&str> {
        let all = self.0.get(name).and_then(Json::as_array).unwrap();
        all.iter().map(|s| s.as_str().unwrap()).collect()
    }
    fn lease(&self, c: &Config, max: u32, visibility_ms: u64) -> Result<Vec<(u64, u32)>, String> {
        let now = now_ms() as i64;
        let run = |sql: &str, args: &[Value]| storage::exec(sql, args).map_err(|e| e.message);
        run("BEGIN", &[])?;
        let leased = (|| {
            for sql in self.list("bury") {
                run(sql, &params![now, i64::from(c.max_attempts)])?;
            }
            let rows = storage::query(self.sql("visible"), &params![now, i64::from(max)])
                .map_err(|e| e.message)?;
            let mut out = vec![];
            for i in 0..rows.len() {
                let n = |c| rows.get(i, c).and_then(Value::as_i64).unwrap();
                let until = now + visibility_ms as i64;
                run(
                    self.sql("lease"),
                    &params![n("id"), n("attempts") + 1, until],
                )?;
                out.push((n("id") as u64, n("attempts") as u32 + 1));
            }
            Ok(out)
        })();
        run(if leased.is_ok() { "COMMIT" } else { "ROLLBACK" }, &[])?;
        leased
    }
}

/// The database under test, as `schema::ensure` reaches it.
struct Db;
impl crate::schema::Sql for Db {
    fn exec(&mut self, sql: &str, params: &[Value]) -> Result<(), String> {
        storage::exec(sql, params).map(drop).map_err(|e| e.message)
    }
    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        storage::query(sql, params)
            .map(|r| r.values)
            .map_err(|e| e.message)
    }
}

/// `init` as each SDK runs it: its check of the form, then its tables.
fn open(sdk: Sdk, old: &Frozen) -> Result<(), String> {
    // 0.25.0 has the same form and the same check: more columns pass.
    crate::schema::ensure(&mut Db, &PATTERN)?;
    match sdk {
        Old => {
            for ddl in old.list("tables") {
                storage::exec(ddl, &[]).map_err(|e| e.message)?;
            }
            Ok(())
        }
        New => store::init_tables().map_err(|e| e.message),
    }
}

fn send(sdk: Sdk, old: &Frozen, c: &Config, body: &[u8]) {
    let now = now_ms() as i64;
    match sdk {
        Old => drop(storage::exec(old.sql("send"), &params![body, now, now]).unwrap()),
        New => drop(store::send(c, &[body.to_vec()], 0).unwrap()),
    }
}
fn lease(sdk: Sdk, old: &Frozen, c: &Config, max: u32, visibility_ms: u64) -> Vec<(u64, u32)> {
    match sdk {
        Old => old.lease(c, max, visibility_ms).unwrap(),
        New => {
            let leased = store::lease(c, max, visibility_ms).unwrap();
            leased.iter().map(|m| (m.id, m.attempt)).collect()
        }
    }
}
fn settle(sdk: Sdk, old: &Frozen, c: &Config, (id, attempt): (u64, u32), o: Outcome) -> bool {
    let (id_, attempt_) = (id as i64, i64::from(attempt));
    match (sdk, o) {
        (Old, Outcome::Ack) => storage::exec(old.sql("ack"), &params![id_, attempt_]).unwrap() == 1,
        (Old, Outcome::Retry(delay)) => {
            let at = (now_ms() + delay.unwrap()) as i64;
            storage::exec(old.sql("retry"), &params![id_, attempt_, at]).unwrap() == 1
        }
        (New, o) => store::settle(c, &[(id, attempt, o)]).unwrap()[0],
    }
}
fn columns() -> Vec<String> {
    let rows = storage::query("SELECT name FROM pragma_table_info('wasmkeep_queue')", &[]).unwrap();
    let name = |i| rows.get(i, "name").and_then(Value::as_str).unwrap();
    (0..rows.len()).map(|i| name(i).to_owned()).collect()
}
fn bodies() -> Vec<Vec<u8>> {
    let rows = storage::query("SELECT body FROM wasmkeep_queue ORDER BY id", &[]).unwrap();
    let body = |i| rows.get(i, "body").and_then(Value::as_bytes).unwrap();
    (0..rows.len()).map(|i| body(i).to_vec()).collect()
}
fn clear() {
    for t in ["wasmkeep_queue", "wasmkeep_queue_dead", "wasmkeep_schema"] {
        storage::exec(&format!("DROP TABLE IF EXISTS {t}"), &[]).unwrap();
    }
    storage::NOW.set(1000);
}

#[test]
fn a_queue_of_0_25_0_keeps_its_messages_and_its_leases() {
    let old = Frozen::read();
    let c = Config::new().max_attempts(3);
    open(Old, &old).unwrap();
    assert!(!columns().iter().any(|c| c == "settled_attempt"));
    for body in [b"done", b"held", b"wait"] {
        send(Old, &old, &c, body);
    }
    assert_eq!(lease(Old, &old, &c, 2, 100), [(1, 1), (2, 1)]);
    open(New, &old).unwrap();
    // The record is as it was, and so is every row.
    let form = storage::query("SELECT pattern, version FROM wasmkeep_schema", &[]).unwrap();
    assert_eq!(form.values, [[Value::from("queue"), Value::Integer(1)]]);
    assert_eq!(bodies(), [b"done", b"held", b"wait"]);
    // Both leases that were out: one is settled by its worker, the other
    // runs out at the moment it was given for.
    assert!(settle(New, &old, &c, (1, 1), Outcome::Ack));
    assert!(!settle(New, &old, &c, (1, 1), Outcome::Ack));
    assert_eq!(lease(New, &old, &c, 9, 100), [(3, 1)]);
    storage::NOW.set(1100);
    assert_eq!(lease(New, &old, &c, 1, 100), [(2, 2)]);
    assert!(!settle(New, &old, &c, (2, 1), Outcome::Ack));
    assert!(settle(New, &old, &c, (2, 2), Outcome::Ack));
}

/// What this SDK's tables are, new or from 0.25.0: the listed columns, and
/// then the added ones.
#[test]
fn a_new_table_and_an_old_one_end_with_the_listed_columns() {
    let old = Frozen::read();
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/schema/patterns.json"
    );
    let f = json::parse(&std::fs::read_to_string(path).unwrap()).unwrap();
    let list = |j: Option<&Json>| j.and_then(Json::as_array).unwrap().to_vec();
    let tables = list(f.get("patterns"))
        .iter()
        .flat_map(|p| list(p.get("tables")))
        .find(|t| t.get("table").and_then(Json::as_str) == Some("wasmkeep_queue"))
        .unwrap();
    let want: Vec<String> = [list(tables.get("columns")), list(tables.get("added"))]
        .concat()
        .iter()
        .map(|c| c.as_array().unwrap()[0].as_str().unwrap().to_owned())
        .collect();
    for before in [None, Some(Old), Some(New)] {
        clear();
        if let Some(sdk) = before {
            open(sdk, &old).unwrap();
        }
        open(New, &old).unwrap();
        assert_eq!(columns(), want);
    }
}

/// The first start of the new SDK, cut at each of its writes, on a queue of
/// 0.25.0 and on none. The next start completes it, by either SDK.
#[test]
fn an_interrupted_first_start_is_completed_by_the_next() {
    let old = Frozen::read();
    let c = Config::new();
    for had in [false, true] {
        for next in [New, Old] {
            for cut in 0.. {
                clear();
                if had {
                    open(Old, &old).unwrap();
                    send(Old, &old, &c, b"kept");
                    assert_eq!(lease(Old, &old, &c, 1, 100), [(1, 1)]);
                }
                storage::FAIL_EXEC.set(Some(cut));
                let done = open(New, &old).is_ok();
                storage::FAIL_EXEC.set(None);
                open(next, &old).unwrap();
                if had {
                    assert!(settle(next, &old, &c, (1, 1), Outcome::Ack), "{cut}");
                }
                send(next, &old, &c, b"new");
                assert_eq!(lease(next, &old, &c, 1, 100).len(), 1, "{cut}");
                if done {
                    assert!(cut >= 3, "every write was cut once");
                    break;
                }
            }
        }
    }
}

/// Every short history of one message, with the SDK changing at any step.
#[test]
fn a_mix_of_both_loses_no_message_and_settles_no_lease_twice() {
    use Outcome::{Ack, Retry};
    #[derive(Debug, Clone, Copy)]
    enum Op {
        Lease,
        /// Of the last lease, or of the one before.
        Settle(usize, Outcome),
        Wait,
    }
    const OPS: [Op; 5] = [
        Op::Lease,
        Op::Settle(1, Ack),
        Op::Settle(1, Retry(Some(50))),
        Op::Settle(2, Ack),
        Op::Wait,
    ];
    const STEPS: u32 = 5;
    let old = Frozen::read();
    let c = Config::new().max_attempts(2);
    clear();
    open(Old, &old).unwrap();
    open(New, &old).unwrap();
    let kinds = OPS.len() * 2;
    for history in 0..kinds.pow(STEPS) {
        for t in ["wasmkeep_queue", "wasmkeep_queue_dead", "sqlite_sequence"] {
            storage::exec(&format!("DELETE FROM {t}"), &[]).unwrap();
        }
        storage::NOW.set(1000);
        send(Old, &old, &c, b"m");
        let mut leases: Vec<(u64, u32)> = vec![];
        let mut acked = 0;
        let mut said = vec![];
        for step in 0..STEPS {
            let pick = history / kinds.pow(step) % kinds;
            let sdk = if pick < OPS.len() { Old } else { New };
            let op = OPS[pick % OPS.len()];
            said.push((sdk, op));
            match op {
                Op::Lease => leases.extend(lease(sdk, &old, &c, 1, 100)),
                Op::Settle(back, o) => {
                    let Some(&l) = leases.len().checked_sub(back).and_then(|i| leases.get(i))
                    else {
                        continue;
                    };
                    let took = settle(sdk, &old, &c, l, o);
                    // Only the last lease settles, whoever gave it.
                    assert!(back == 1 || !took, "{said:?}");
                    acked += u32::from(took && o == Ack);
                }
                Op::Wait => storage::NOW.set(now_ms() + 60),
            }
            let live = bodies().len() as u64 + store::stats().unwrap().dead;
            assert_eq!(live, u64::from(acked == 0), "{said:?}");
            assert!(acked <= 1, "{said:?}");
        }
        let numbers: Vec<u32> = leases.iter().map(|l| l.1).collect();
        let want: Vec<u32> = (1..=numbers.len() as u32).collect();
        assert_eq!(numbers, want, "each attempt was given once: {said:?}");
    }
}

/// A row of 0.25.0 does not say whether its lease is out or was put back
/// with a delay. Until that moment it is held for a lease that is out: the
/// worker that has it says that the message is done, and it is not made
/// again. Then it is over, as for every row.
#[test]
fn a_retry_of_0_25_0_can_still_be_acknowledged_until_its_moment() {
    use Outcome::{Ack, Retry};
    let old = Frozen::read();
    let c = Config::new();
    for by in [Old, New] {
        clear();
        open(Old, &old).unwrap();
        for body in [b"a", b"b", b"c"] {
            send(Old, &old, &c, body);
        }
        assert_eq!(lease(Old, &old, &c, 3, 100).len(), 3);
        for id in 1..=3 {
            assert!(settle(Old, &old, &c, (id, 1), Retry(Some(50))));
        }
        open(by, &old).unwrap();
        // As 0.25.0 did itself.
        assert!(settle(by, &old, &c, (1, 1), Ack));
        storage::NOW.set(1050);
        // Past it 0.25.0 still took the acknowledgement, and this SDK does not.
        assert_eq!(settle(by, &old, &c, (2, 1), Ack), by == Old);
        assert_eq!(lease(by, &old, &c, 1, 100).len(), 1);
    }
    // One that this SDK put back is not acknowledged at all.
    assert!(settle(New, &old, &c, (2, 2), Retry(Some(50))));
    assert!(!settle(New, &old, &c, (2, 2), Ack));
}

/// 0.25.0 stored messages that no call can carry, and then could lease
/// nothing at all: the first message in order failed each time.
#[test]
fn a_message_too_large_for_a_call_is_set_aside_and_costs_no_attempt() {
    let old = Frozen::read();
    let c = Config::new().consumer("worker/main").max_attempts(1);
    // The largest row that SQLite takes on a node, down to the largest
    // message that a call and the listing of dead ones can carry.
    for size in [MAX_BODY - 22, MAX_BODY - 36, MAX_BODY - 41, MAX_BODY - 127] {
        clear();
        open(Old, &old).unwrap();
        send(Old, &old, &c, &vec![7; size]);
        send(Old, &old, &c, b"next");
        assert!(old.lease(&c, 1, 100).is_err(), "stuck before");
        open(New, &old).unwrap();
        let ms = store::lease(&c, 1, 100).unwrap();
        assert_eq!((ms.len(), ms[0].id, ms[0].attempt), (1, 2, 1), "{size}");
        assert_eq!(store::stats().unwrap().dead, 1);
        // Nothing of it is lost: the class itself reads it whole.
        let dead = store::dead_letters(1).unwrap();
        assert_eq!((dead[0].message.id, dead[0].message.attempt), (1, 0));
        assert!(dead[0].message.body == vec![7; size]);
        assert!(dead[0].reason.contains(&format!("{size} bytes")));
        drop(dead);
        // A caller is told, and gets the others in the same answer.
        storage::NOW.set(1100);
        assert!(store::lease(&c, 1, 100).unwrap().is_empty());
        let said = store::dead_letters_for_a_call((0, 0), 9).unwrap();
        assert!(encode_dead(&said, true).len() < 1024);
        assert_eq!(
            said.iter().map(|d| d.message.id).collect::<Vec<_>>(),
            [1, 2]
        );
        assert!(said[0].message.body.is_empty());
        assert!(said[0].reason.contains(&format!("{size} bytes")));
        assert_eq!(said[1].message.body, b"next");
        assert_eq!(said[1].reason, "attempts exhausted");
    }
    // One byte less goes out.
    clear();
    open(Old, &old).unwrap();
    send(Old, &old, &c, &vec![7; MAX_BODY - 128]);
    open(New, &old).unwrap();
    let ms = store::lease(&c, 1, 100).unwrap();
    assert_eq!(ms[0].body.len(), MAX_BODY - 128);
    assert!(encode_messages(&ms).len() <= MAX_BODY);
}

// A test guest for tests/fetch_langs.rs and tests/languages.rs: the Goose
// SDK's calls behind the routes those tests ask for, and the ways to outgrow
// a data stack (built with GOOSE_STACK=1M).
import std;
import wasmkeep;

var starts: i64 = 0;

fn main() { starts += 1; }

export fn actor_init() {
    wasmkeep::exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)");
}

export fn actor_alarm() {
    wasmkeep::exec("INSERT OR REPLACE INTO t VALUES ('fired', ?)", wasmkeep::now_ms());
}

fn hex(c: u8) -> i64 {
    return if c >= 'a' { c as i64 - 87 } else if c >= 'A' { c as i64 - 55 } else { c as i64 - 48 };
}

// The value of `key` in the query, percent-decoded; "" without one.
fn param(path: const u8[:], key: const u8[:]) -> u8[>..] {
    var out: u8[>..] = [];
    let _, query, _ = split_once(path, '?');
    for pair in split(query, '&') {
        let name, raw, _ = split_once(pair, '=');
        if name == key {
            var i = 0;
            while i < raw.len {
                if raw[i] == '%' && i + 2 < raw.len {
                    out.push((hex(raw[i + 1]) * 16 + hex(raw[i + 2])) as! u8);
                    i += 3;
                } else {
                    out.push(raw[i]);
                    i += 1;
                }
            }
        }
    }
    return out;
}

fn fetched(path: const u8[:]) {
    let url = param(path, "url");
    let send, _ = parse_int(param(path, "send"));
    var body: u8[>..] = [];
    for i in send { body.push('x'); }
    let r = wasmkeep::try_fetch(url, if send > 0 { "POST" } else { "GET" }, body, 5000, 4096);
    if r.ok() { wasmkeep::reply(200, str(r.status(), ":", r.bytes())); }
    else { wasmkeep::reply(200, str("error: ", wasmkeep::error())); }
}

fn values() {
    let text = "d\xc3\xa9j\xc3\xa0 vu, plus long que vingt-trois octets";
    let raw: u8[3] = [0, 255, 7];
    wasmkeep::bind(wasmkeep::null_value());
    let r = wasmkeep::query("SELECT ?, ?, ?, ?, ?", -9007199254740993, 1.5, text, wasmkeep::blob(raw));
    let blob = r.bytes(0, 4);
    wasmkeep::reply(200, str(r.rows(), " ", r.columns(), " ", r.is_null(0, 0), " ", r.int(0, 1), " ", r.real(0, 2), " ",
        r.bytes(0, 3), " ", blob.len, ":", blob[1] as i64));
}

// More data than a stack holds, one element at a time.
fn grow(n: i64) {
    var s: u8[>..] = [];
    for i in n { s.push(65); }
    wasmkeep::reply(200, str(s.len));
}

// Capacity that is reserved and never written, then a value behind it.
struct Reserved { a: u8[..], b: u8[>..] }
fn reserve(n: i64) {
    var r = Reserved { a: [..n], b: [] };
    r.b.push(9);
    wasmkeep::reply(200, str(r.b.len));
}
struct Wide { a: i64[..], b: u8[>..] }
fn reserve_wide(n: i64) {
    var r = Wide { a: [..n], b: [] };
    r.b.push(9);
    wasmkeep::reply(200, str(r.b.len));
}
// The same, many times over, each step smaller than the gap.
struct Step { a: u8[..] }
fn steps(n: i64) {
    var all: Step[>..] = [];
    for i in n { all.push(Step { a: [..60000] }); }
    wasmkeep::reply(200, str(all.len));
}
// The capacity in the type.
struct Fixed { a: u8[..3000000], b: u8[>..] }
fn fixed() {
    var r = Fixed { a: [], b: [] };
    r.b.push(9);
    wasmkeep::reply(200, str(r.b.len));
}
// One copy, larger than what is left.
fn copies(n: i64) {
    var s: u8[>..] = [];
    for i in 700000 { s.push(65); }
    var t: u8[>..] = [];
    for i in n { t.append(s); }
    wasmkeep::reply(200, str(t.len));
}
// The host's bytes, larger than a stack.
fn given(n: i64) {
    let r = wasmkeep::query("SELECT zeroblob(?)", n);
    let b = r.bytes(0, 0);
    wasmkeep::reply(200, str(b.len));
}

fn outgrow(path: const u8[:]) {
    let n, _ = parse_int(param(path, "n"));
    let how = param(path, "how");
    wasmkeep::exec("INSERT INTO t VALUES (?, 1)", str("outgrow-", how, "-", n));
    if how == "grow" { grow(n); }
    else if how == "reserve" { reserve(n); }
    else if how == "wide" { reserve_wide(n); }
    else if how == "steps" { steps(n); }
    else if how == "fixed" { fixed(); }
    else if how == "copies" { copies(n); }
    else if how == "given" { given(n); }
}

fn keep() { wasmkeep::exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')"); }

// `ran`, or the last error as `kind: message`.
fn said(ran: bool) -> u8[>..] {
    var s: u8[>..] = [];
    if ran { s.append("ran"); }
    else { s.append(wasmkeep::error_kind()); s.append(": "); s.append(wasmkeep::error()); }
    return s;
}

export fn actor_fetch() {
    let path = wasmkeep::path();
    if starts_with(path, "/fetch?") { fetched(path); }
    else if starts_with(path, "/outgrow?") { outgrow(path); }
    else if path == "/outgrown" {
        wasmkeep::reply(200, str(wasmkeep::query_int("SELECT count(*) FROM t WHERE k LIKE 'outgrow-%'")));
    }
    else if path == "/values" { values(); }
    else if path == "/syntax" {
        if wasmkeep::try_exec("NOT SQL") < 0 { wasmkeep::reply(200, wasmkeep::error_kind()); }
    }
    // exec accepts BEGIN, exec_durable refuses it: which of them ran shows.
    else if path == "/durable" {
        let n = wasmkeep::exec_durable("INSERT INTO t VALUES ('durable', ?)", 1);
        let began = wasmkeep::try_exec_durable("BEGIN") >= 0;
        wasmkeep::reply(200, str(n, if began { " began" } else { " refused" }));
    }
    else if path == "/keep" {
        keep();
        wasmkeep::reply(200, str(wasmkeep::query_int("SELECT count(*) FROM t WHERE v = 'kept'")));
    }
    // After a write, inside a transaction, then a write that no flush covers.
    else if path == "/flush" {
        keep();
        let flushed = said(wasmkeep::try_flush() >= 0);
        wasmkeep::exec("BEGIN");
        let inside = said(wasmkeep::try_flush() >= 0);
        wasmkeep::exec("ROLLBACK");
        keep();
        wasmkeep::reply(200, str(flushed, " | ", inside));
    }
    // Inside a transaction, outside, then a statement.
    else if path == "/delete-durable" {
        wasmkeep::exec("BEGIN");
        let inside = said(wasmkeep::try_delete_self_durable() >= 0);
        wasmkeep::exec("ROLLBACK");
        let deleted = said(wasmkeep::try_delete_self_durable() >= 0);
        let after = said(wasmkeep::try_exec("SELECT 1") >= 0);
        wasmkeep::reply(200, str(inside, " | ", deleted, " | ", after));
    }
    // Two rows with one key: exec ends the event.
    else if path == "/fails" {
        wasmkeep::exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)");
    }
    else if path == "/who" {
        wasmkeep::reply(200, str(wasmkeep::self_tenant(), "/", wasmkeep::self_class(), "/", wasmkeep::self_name()));
    }
    else if path == "/env" {
        var value: u8[>..] = [];
        wasmkeep::reply(200, if wasmkeep::env("NOT_SET", value) { value[..] } else { "none" });
    }
    else if path == "/echo" {
        var kind: u8[>..] = [];
        if !wasmkeep::header("content-type", kind) { kind.append("none"); }
        wasmkeep::reply(201, kind, wasmkeep::body());
        wasmkeep::reply_header("x-method", wasmkeep::method());
    }
    else if path == "/alarm" {
        wasmkeep::set_alarm(wasmkeep::now_ms() + 50);
        wasmkeep::reply(200, str(wasmkeep::alarm() >= 0));
    }
    else if path == "/fired" {
        wasmkeep::reply(200, str(wasmkeep::query_int("SELECT count(*) FROM t WHERE k = 'fired'")));
    }
    // Many results in one event: the SDK frees them when it ends.
    else if path == "/many" {
        var kilobyte: u8[>..] = [];
        for i in 1000 { kilobyte.push(1); }
        var sum = 0;
        for i in 2000 { sum += wasmkeep::query_int("SELECT length(?)", wasmkeep::blob(kilobyte)); }
        wasmkeep::reply(200, str(sum));
    }
    // main runs once per instance, before the first hook, at every wake.
    else if path == "/starts" { wasmkeep::reply(200, str(starts)); }
    else { wasmkeep::reply(404, "no such route\n"); }
}

// The WasmKeep SDK for Goose: actors as a few exported functions, over the
// C SDK (sdks/c) through adapter.h. README.md has the API and the limits.
//
// A call that fails ends the event with its reason in the node's log, unless
// its name starts with `try_`: a failure cannot go unseen.
namespace wasmkeep;

// ------------------------------------------------------------- failures

extern fn error_kind_into(out: u8[>..]&) = "gwk_error_kind";
extern fn error_into(out: u8[>..]&) = "gwk_error";

// Why the last try_ call failed: a statement's kind (syntax, constraint,
// ...), `body` or `fetch`; and in words.
fn error_kind() -> u8[>..] { var s: u8[>..] = []; error_kind_into(s); return s; }
fn error() -> u8[>..] { var s: u8[>..] = []; error_into(s); return s; }

fn must(ok: bool, what: const u8[:]) {
    if !ok { abort(str(what, " failed: ", error_kind(), ": ", error())); }
}

// Fails an actor_init or actor_alarm that ends normally: it is tried again.
extern fn fail(message: const u8[:]) = "gwk_fail";

// -------------------------------------------------------------- storage

struct Null { unused: u8 }
struct Blob { bytes: const u8[:] }
fn null_value() -> Null { return Null { 0 }; }
fn blob(bytes: const u8[:]) -> Blob { return Blob { bytes }; }

extern fn bind_null() = "wk_flat_param_null";
extern fn bind_text(v: const u8[:]) = "gwk_param_text";
extern fn bind_blob(v: const u8[:]) = "gwk_param_blob";
extern fn bind_int(v: i64) = "wk_flat_param_int";
extern fn bind_real(v: f64) = "wk_flat_param_real";

// The next `?` of the next statement.
fn bind(v: i64) { bind_int(v); }
fn bind(v: f64) { bind_real(v); }
fn bind(v: const u8[:]) { bind_text(v); }
fn bind(v: Blob) { bind_blob(v.bytes); }
fn bind(v: Null) { bind_null(); }

extern fn exec_raw(sql: const u8[:]) -> i64 = "gwk_exec";
extern fn exec_durable_raw(sql: const u8[:]) -> i64 = "gwk_exec_durable";
extern fn query_raw(sql: const u8[:]) -> i32 = "gwk_query";

// The rows changed, or -1.
fn try_exec(sql: const u8[:]) -> i64 { return exec_raw(sql); }

fn exec(sql: const u8[:]) -> i64 {
    let changed = exec_raw(sql);
    must(changed >= 0, "exec");
    return changed;
}
fn exec(sql: const u8[:], a) -> i64 { bind(a); return exec(sql); }
fn exec(sql: const u8[:], a, b) -> i64 { bind(a); bind(b); return exec(sql); }
fn exec(sql: const u8[:], a, b, c) -> i64 { bind(a); bind(b); bind(c); return exec(sql); }
fn exec(sql: const u8[:], a, b, c, d) -> i64 { bind(a); bind(b); bind(c); bind(d); return exec(sql); }

// exec, returning only once the write is durable: replicated to the cluster's
// bucket, or fsynced on a single node. For what an answer promises. Inside a
// transaction it takes only COMMIT (or END), which makes all of it durable.
// After try_exec_durable gave -1, answer a failure: the write
// may not be safe.
// In a class with gated writes it returns once the write is committed on this
// node: the host holds back what leaves the actor until the bucket has the
// write, and flush is the call that waits for the bucket.
fn try_exec_durable(sql: const u8[:]) -> i64 { return exec_durable_raw(sql); }
fn exec_durable(sql: const u8[:]) -> i64 {
    let changed = exec_durable_raw(sql);
    must(changed >= 0, "exec_durable");
    return changed;
}
fn exec_durable(sql: const u8[:], a) -> i64 { bind(a); return exec_durable(sql); }
fn exec_durable(sql: const u8[:], a, b) -> i64 { bind(a); bind(b); return exec_durable(sql); }
fn exec_durable(sql: const u8[:], a, b, c) -> i64 { bind(a); bind(b); bind(c); return exec_durable(sql); }
fn exec_durable(sql: const u8[:], a, b, c, d) -> i64 { bind(a); bind(b); bind(c); bind(d); return exec_durable(sql); }

extern fn flush_raw() -> i64 = "wk_flat_flush";
extern fn delete_self_durable_raw() -> i64 = "wk_flat_delete_self_durable";

// Returns once every write this actor committed before the call is durable
// (in the cluster's bucket, or fsynced on a single node), without running a
// statement. try_flush gives 0, or -1: error_kind() is then `not-allowed`
// inside a transaction (use exec_durable("COMMIT")), or `internal` when those
// writes are not known to be durable: answer a failure. An error() that starts
// `not durable: still uploading` means that they stay committed here and
// usually become durable soon after.
fn try_flush() -> i64 { return flush_raw(); }
fn flush() { must(flush_raw() >= 0, "flush"); }

// Deletes this actor now, and returns only once the delete is durable
// (recorded in the cluster's bucket, or the files removed and fsynced on a
// single node). Later storage calls in the same event fail with `not-allowed`.
// try_delete_self_durable gives 0, or -1: error_kind() is then `not-allowed`
// inside a transaction (nothing changed), or `internal` when the delete is not
// known to be durable (it may still land; calling it again is safe).
fn try_delete_self_durable() -> i64 { return delete_self_durable_raw(); }
fn delete_self_durable() { must(delete_self_durable_raw() >= 0, "delete_self_durable"); }

// A query's rows, held until the event ends.
struct Rows { set: i32 }

// ok(rows) says whether it worked.
fn try_query(sql: const u8[:]) -> Rows { return Rows { query_raw(sql) }; }
fn ok(r: Rows) -> bool { return r.set >= 0; }

fn query(sql: const u8[:]) -> Rows {
    let r = try_query(sql);
    must(r.ok(), "query");
    return r;
}
fn query(sql: const u8[:], a) -> Rows { bind(a); return query(sql); }
fn query(sql: const u8[:], a, b) -> Rows { bind(a); bind(b); return query(sql); }
fn query(sql: const u8[:], a, b, c) -> Rows { bind(a); bind(b); bind(c); return query(sql); }
fn query(sql: const u8[:], a, b, c, d) -> Rows { bind(a); bind(b); bind(c); bind(d); return query(sql); }

// The first column of the first row. A query that failed or gave no row ends
// the event: use try_query where a row can be missing.
fn query_int(sql: const u8[:]) -> i64 { return query(sql).first_int(); }
fn query_int(sql: const u8[:], a) -> i64 { return query(sql, a).first_int(); }
fn query_int(sql: const u8[:], a, b) -> i64 { return query(sql, a, b).first_int(); }
fn first_int(r: Rows) -> i64 {
    if r.rows() == 0 { abort("query_int failed: internal: query returned no rows"); }
    return r.int(0, 0);
}

extern fn row_count(set: u32) -> u32 = "wk_flat_row_count";
extern fn column_count(set: u32) -> u32 = "wk_flat_column_count";
extern fn cell_type(set: u32, row: u32, column: u32) -> u32 = "wk_flat_cell_type";
extern fn cell_int(set: u32, row: u32, column: u32) -> i64 = "wk_flat_cell_int";
extern fn cell_real(set: u32, row: u32, column: u32) -> f64 = "wk_flat_cell_real";
extern fn cell_bytes(set: u32, row: u32, column: u32, out: u8[>..]&) = "gwk_cell";

fn rows(r: Rows) -> i64 { return row_count(r.set as! u32); }
fn columns(r: Rows) -> i64 { return column_count(r.set as! u32); }
fn is_null(r: Rows, row: i64, column: i64) -> bool {
    return cell_type(r.set as! u32, row as! u32, column as! u32) == 0;
}
fn int(r: Rows, row: i64, column: i64) -> i64 { return cell_int(r.set as! u32, row as! u32, column as! u32); }
fn real(r: Rows, row: i64, column: i64) -> f64 { return cell_real(r.set as! u32, row as! u32, column as! u32); }
// Text or a blob.
fn bytes(r: Rows, row: i64, column: i64) -> u8[>..] {
    var s: u8[>..] = [];
    cell_bytes(r.set as! u32, row as! u32, column as! u32, s);
    return s;
}

// ------------------------------------------- alarm, clock, who and env

// The actor's single alarm, in ms since the Unix epoch; -1 without one.
extern fn set_alarm(at_ms: i64) = "wk_flat_alarm_set";
extern fn alarm() -> i64 = "wk_flat_alarm_get";
extern fn clear_alarm() = "wk_flat_alarm_clear";
extern fn now_ms() -> i64 = "wk_flat_now_ms";

extern fn self_part(part: u32, out: u8[>..]&) = "gwk_self";
fn self_tenant() -> u8[>..] { var s: u8[>..] = []; self_part(0, s); return s; }
fn self_class() -> u8[>..] { var s: u8[>..] = []; self_part(1, s); return s; }
fn self_name() -> u8[>..] { var s: u8[>..] = []; self_part(2, s); return s; }

// A configuration value or secret of the class, appended to `out`; false if
// it is not set.
extern fn env(name: const u8[:], out: u8[>..]&) -> bool = "gwk_env";

// ----------------------------------------------------- request, response

// Of the request that actor_fetch answers.
extern fn method_into(out: u8[>..]&) = "gwk_method";
extern fn path_into(out: u8[>..]&) = "gwk_path";
fn method() -> u8[>..] { var s: u8[>..] = []; method_into(s); return s; }
// With the query, relative to the actor.
fn path() -> u8[>..] { var s: u8[>..] = []; path_into(s); return s; }
// Appended to `out`; false without that header. Names are in lower case.
extern fn header(name: const u8[:], out: u8[>..]&) -> bool = "gwk_header";

extern fn try_body(out: u8[>..]&) -> bool = "gwk_body";
fn body() -> u8[>..] {
    var s: u8[>..] = [];
    must(try_body(s), "reading the body");
    return s;
}

extern fn reply_raw(status: u32, content_type: const u8[:], body: const u8[:]) = "gwk_reply";
// The answer; the last one counts, and none is a 500.
fn reply(status: u32, body: const u8[:]) { reply_raw(status, "text/plain; charset=utf-8", body); }
fn reply(status: u32, content_type: const u8[:], body: const u8[:]) { reply_raw(status, content_type, body); }
// After reply.
extern fn reply_header(name: const u8[:], value: const u8[:]) = "gwk_reply_header";

// -------------------------------------------------------- outbound HTTP

extern fn fetch_raw(method: const u8[:], url: const u8[:], body: const u8[:], timeout_ms: u32, limit: u32) -> i32 = "gwk_fetch";
extern fn fetched_status(i: u32) -> u32 = "wk_flat_fetched_status";
extern fn fetched_body(i: u32, out: u8[>..]&) = "gwk_fetched_body";
extern fn fetched_header(i: u32, name: const u8[:], out: u8[>..]&) -> bool = "gwk_fetched_header";

// A response, held until the event ends.
struct Fetched { i: i32 }

// A header of the next request.
extern fn fetch_header(name: const u8[:], value: const u8[:]) = "gwk_fetch_header";

// Sends one request and waits. `ok` says whether a whole response came (any
// status is one, 500 included); if not, error() says why. timeout_ms is for
// connecting, the first byte and each gap between bytes (0: 10 s); limit is
// the bytes of the body kept, the rest dropped unread (0: 16 MiB).
fn try_fetch(url: const u8[:], method: const u8[:] = "GET", body: const u8[:] = "", timeout_ms: u32 = 0, limit: u32 = 0) -> Fetched {
    return Fetched { fetch_raw(method, url, body, timeout_ms, limit) };
}
fn ok(f: Fetched) -> bool { return f.i >= 0; }
fn status(f: Fetched) -> i64 { return fetched_status(f.i as! u32); }
fn bytes(f: Fetched) -> u8[>..] { var s: u8[>..] = []; fetched_body(f.i as! u32, s); return s; }
fn header(f: Fetched, name: const u8[:], out: u8[>..]&) -> bool { return fetched_header(f.i as! u32, name, out); }

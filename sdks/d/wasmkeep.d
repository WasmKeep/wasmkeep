/++
WasmKeep actors in D, with LDC and `-betterC`: no garbage collector, no
D runtime, no exceptions.

An actor is a struct of static hooks, each optional, handed to the
`Actor` mixin once:

---
import wasmkeep;

struct Counter {
    static void init() {
        exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)");
    }
    static Response fetch(ref Request req) {
        exec("INSERT INTO hits (at) VALUES (?)", nowMs());
        return reply(200, "%lld hits\n", queryInt("SELECT count(*) FROM hits"));
    }
}

mixin Actor!Counter;
---

Hooks: `init()`, `fetch(ref Request) -> Response`, `alarm()`,
`open(ulong conn, const(char)[] path) -> bool` (false refuses),
`message(ulong conn, const(ubyte)[] data, bool binary)` and
`close(ulong conn, ushort code, const(char)[] reason)`. `fail(msg)` fails
the current `init` or `alarm` event (an alarm is retried).

Memory: everything the SDK returns (rows, text, bodies, replies) lives
until the current event ends, when the SDK frees it, and so do the
arguments hooks receive (a WebSocket path, message or close reason). Copy
what must outlive the event (with `malloc`).

The host delivers one event at a time to an actor, in arrival order, so
nothing here needs locks. The module wraps the bindings `wit-bindgen d`
generates from the actor world (`gen/wit`, `-Igen`).
+/
module wasmkeep;

import core.stdc.stdarg : va_list, va_start, va_end;
import core.stdc.stdio : snprintf, vsnprintf;
import core.stdc.stdlib : malloc, realloc, free;
import core.stdc.string : memcpy, strlen;

import wit.common;
import types = wit.wasmkeep.actor.types.imports;
import storage = wit.wasmkeep.actor.storage.imports;
import alarms = wit.wasmkeep.actor.alarms.imports;
import actors = wit.wasmkeep.actor.actors.imports;
import websockets = wit.wasmkeep.actor.websockets.imports;
import envi = wit.wasmkeep.actor.env.imports;
import http = wit.wasi.http.types.imports;
import streams = wit.wasi.io.streams.imports;
import wallclock = wit.wasi.clocks.wall_clock.imports;
import outgoing = wit.wasi.http.outgoing_handler.imports;


// The bindings take mutable lists; the host only reads them.
private WitString ws(const(char)[] s) @trusted => WitString(cast(char[]) s);
private WitList!ubyte wb(const(ubyte)[] b) @trusted => WitList!ubyte(cast(ubyte[]) b);

// ------------------------------------------------------------ the event arena

private __gshared void** owned;
private __gshared size_t ownedLen, ownedCap;

/// Allocates n bytes that live until the current event ends.
void* eventAlloc(size_t n) @trusted {
    void* p = malloc(n ? n : 1);
    if (!p) assert(0, "out of memory");
    keep(p);
    return p;
}

private void keep(void* p) @trusted {
    if (ownedLen == ownedCap) {
        ownedCap = ownedCap ? ownedCap * 2 : 64;
        owned = cast(void**) realloc(owned, ownedCap * (void*).sizeof);
        if (!owned) assert(0, "out of memory");
    }
    owned[ownedLen++] = p;
}

/// Copies s into the event arena.
const(char)[] eventCopy(const(char)[] s) @trusted {
    auto p = cast(char*) eventAlloc(s.length);
    if (s.length) memcpy(p, s.ptr, s.length);
    return p[0 .. s.length];
}

private void endEvent() @trusted {
    foreach (i; 0 .. ownedLen) free(owned[i]);
    ownedLen = 0;
}

// ------------------------------------------------------------------ errors

private __gshared char[512] errorBuf;
private __gshared size_t errorLen;
private __gshared const(char)[] errorKindName = "";

private void setError(const(char)[] kind, const(char)[] message) @trusted {
    errorKindName = kind;
    errorLen = message.length < errorBuf.length ? message.length : errorBuf.length;
    if (errorLen) memcpy(errorBuf.ptr, message.ptr, errorLen);
}

/// (For the client modules.) Sets lastError and lastErrorKind; kind must
/// outlive the event (a literal).
void __setError(const(char)[] kind, const(char)[] message) @trusted { setError(kind, message); }

/// The message of the last failed statement, call, body read or fetch.
const(char)[] lastError() @trusted => errorBuf[0 .. errorLen];

/// Its kind: an sql-error-kind ("syntax", "constraint", "bind",
/// "multiple-statements", "quota-exceeded", "not-allowed", "internal") or
/// a call-error case ("invalid-address", "reentrant", "too-large",
/// "timeout", "failed"), "body" for request body reads, "fetch" for
/// outbound requests, "unknown-connection" or "backpressure" for WebSocket
/// messages, or a client's kind (see wasmkeep_clients).
const(char)[] lastErrorKind() @trusted => errorKindName;

private __gshared const(char)[] failure;
private __gshared bool failed;

/// Fails the current `init` or `alarm` event with msg (an alarm is
/// retried). msg must outlive the hook: a literal, or `eventCopy`.
void fail(const(char)[] msg) @trusted {
    failure = msg.length ? msg : "failed";
    failed = true;
}

// ----------------------------------------------------------------- storage

/// A statement parameter: `null`, integers, `bool`, floats, `const(char)[]`
/// (text) or `const(ubyte)[]` (blob). An unsigned integer above `long.max`
/// is refused before the statement runs (`outOfRange`), never wrapped.
private types.Value toValue(T)(T v) @trusted {
    static if (is(T == typeof(null)))
        return types.Value.null_();
    else static if (is(T == bool))
        return types.Value.integer(v ? 1 : 0);
    else static if (__traits(isIntegral, T))
        return types.Value.integer(cast(long) v);
    else static if (__traits(isFloating, T))
        return types.Value.real_(cast(double) v);
    else static if (is(T : const(char)[]))
        return types.Value.text(ws(v));
    else static if (is(T : const(ubyte)[]))
        return types.Value.blob(wb(cast(const(ubyte)[]) v));
    else
        static assert(0, "unsupported parameter type " ~ T.stringof);
}

/// `n` in decimal, at compile time.
private template decimal(size_t n) {
    static if (n < 10) enum decimal = "0123456789"[n .. n + 1];
    else enum decimal = decimal!(n / 10) ~ "0123456789"[n % 10 .. n % 10 + 1];
}

/// Whether `v` is an unsigned integer an SQLite INTEGER (signed 64-bit)
/// cannot hold.
private bool tooLarge(T)(T v) {
    static if (__traits(isIntegral, T) && __traits(isUnsigned, T) && T.sizeof >= long.sizeof)
        return v > cast(T) long.max;
    else
        return false;
}

/// When a parameter is out of range: sets a "bind" error and returns true,
/// so the statement is not run (as the Go SDK's checked conversion).
private bool outOfRange(Args...)(Args args) @trusted {
    static foreach (i, A; Args) {
        if (tooLarge(args[i])) {
            setError("bind", "parameter " ~ decimal!(i + 1) ~ ": out of range for an SQLite integer");
            return true;
        }
    }
    return false;
}

private auto withParams(alias F, Args...)(const(char)[] sql, Args args) @trusted {
    types.Value[Args.length ? Args.length : 1] values = void;
    static foreach (i, A; Args) values[i] = toValue(args[i]);
    return F(ws(sql), WitList!(types.Value)(values[0 .. Args.length]));
}

private const(char)[] kindName(types.SqlErrorKind k) {
    final switch (k) {
        case types.SqlErrorKind.syntax: return "syntax";
        case types.SqlErrorKind.constraint: return "constraint";
        case types.SqlErrorKind.bind: return "bind";
        case types.SqlErrorKind.multipleStatements: return "multiple-statements";
        case types.SqlErrorKind.quotaExceeded: return "quota-exceeded";
        case types.SqlErrorKind.notAllowed: return "not-allowed";
        case types.SqlErrorKind.internal: return "internal";
    }
}

private long changed(R)(ref R r) @trusted {
    if (r.isErr) {
        auto e = r.unwrapErr;
        setError(kindName(e.kind), e.message[]);
        e.witFree;
        return -1;
    }
    return cast(long) r.unwrap;
}

/// Runs one statement that returns no rows: the rows changed, or -1 (then
/// `lastError`, `lastErrorKind`). Committed to the local database.
long exec(Args...)(const(char)[] sql, Args args) @trusted {
    if (outOfRange(args)) return -1;
    auto r = withParams!(storage.exec)(sql, args);
    return changed(r);
}

/// `exec`, returning only once the write is durable: replicated to the
/// bucket when the node has one, fsynced locally when it does not. Inside
/// a transaction it takes only COMMIT (or END).
/// In a class with gated writes it returns once the write is committed on this
/// node: the host holds back what leaves the actor until the bucket has the
/// write, and flush is the call that waits for the bucket.
long execDurable(Args...)(const(char)[] sql, Args args) @trusted {
    if (outOfRange(args)) return -1;
    auto r = withParams!(storage.execDurable)(sql, args);
    return changed(r);
}

/// A query's result, valid until the event ends. `ok` is false when the
/// statement failed (then `lastError`).
struct Rows {
    bool ok;
    private types.Rows raw;

    /// The number of rows.
    size_t count() const => raw.values.length;
    /// The number of columns.
    size_t width() const => raw.columns.length;
    /// The name of column col.
    const(char)[] columnName(size_t col) const @trusted =>
        col < raw.columns.length ? raw.columns[col][] : null;
    /// The index of the column name, or -1.
    ptrdiff_t column(const(char)[] name) const @trusted {
        foreach (i, c; raw.columns[]) if (c[] == name) return i;
        return -1;
    }
    /// Whether the value at row, col is NULL (or past the end).
    bool isNull(size_t row, size_t col) const @trusted {
        auto v = at(row, col);
        return v is null || v.tag == types.Value.Tag.null_;
    }
    /// The value at row, col as an integer: a REAL is truncated, anything
    /// else 0.
    long getInt(size_t row, size_t col) const @trusted {
        auto v = at(row, col);
        if (v is null) return 0;
        if (v.tag == types.Value.Tag.integer) return v.getInteger;
        if (v.tag == types.Value.Tag.real_) return cast(long) v.getReal;
        return 0;
    }
    /// The value at row, col as a double: an INTEGER converted, anything
    /// else 0.
    double getReal(size_t row, size_t col) const @trusted {
        auto v = at(row, col);
        if (v is null) return 0;
        if (v.tag == types.Value.Tag.real_) return v.getReal;
        if (v.tag == types.Value.Tag.integer) return cast(double) v.getInteger;
        return 0;
    }
    /// The value at row, col as text (a BLOB's bytes too); null otherwise.
    const(char)[] getText(size_t row, size_t col) const @trusted {
        auto v = at(row, col);
        if (v is null) return null;
        if (v.tag == types.Value.Tag.text) return v.getText[];
        if (v.tag == types.Value.Tag.blob) return cast(const(char)[]) v.getBlob[];
        return null;
    }
    /// The value at row, col as bytes (TEXT's too); null otherwise.
    const(ubyte)[] getBlob(size_t row, size_t col) const @trusted =>
        cast(const(ubyte)[]) getText(row, col);

    private const(types.Value)* at(size_t row, size_t col) const @trusted {
        if (row >= raw.values.length) return null;
        auto r = raw.values[row][];
        return col < r.length ? &r[col] : null;
    }
}

private __gshared types.Rows[] rowsToFree;

/// Runs one statement and returns its rows.
Rows query(Args...)(const(char)[] sql, Args args) @trusted {
    Rows rows;
    if (outOfRange(args)) return rows;
    auto r = withParams!(storage.query)(sql, args);
    if (r.isErr) {
        auto e = r.unwrapErr;
        setError(kindName(e.kind), e.message[]);
        e.witFree;
        return rows;
    }
    rows.ok = true;
    rows.raw = r.unwrap;
    // Freed with the event: keep the lists' storage, then the rows.
    auto keepRows = cast(types.Rows*) malloc(types.Rows.sizeof);
    if (!keepRows) assert(0, "out of memory");
    *keepRows = rows.raw;
    pendingRows(keepRows);
    return rows;
}

private __gshared types.Rows** rowsList;
private __gshared size_t rowsLen, rowsCap;

private void pendingRows(types.Rows* r) @trusted {
    if (rowsLen == rowsCap) {
        rowsCap = rowsCap ? rowsCap * 2 : 16;
        rowsList = cast(types.Rows**) realloc(rowsList, rowsCap * (types.Rows*).sizeof);
        if (!rowsList) assert(0, "out of memory");
    }
    rowsList[rowsLen++] = r;
}

private void freeRows() @trusted {
    foreach (i; 0 .. rowsLen) {
        rowsList[i].witFree;
        free(rowsList[i]);
    }
    rowsLen = 0;
}

/// The first column of the first row as an integer, into value. False
/// (then `lastError`) if the query failed, and if it gave no row (kind
/// "internal").
bool tryQueryInt(Args...)(out long value, const(char)[] sql, Args args) @trusted {
    auto rows = query(sql, args);
    if (!rows.ok) return false;
    if (!rows.count) {
        setError("internal", "query returned no rows");
        return false;
    }
    value = rows.getInt(0, 0);
    return true;
}

/// The same, for a query that cannot fail or be without a row (a count):
/// either traps, which ends the event.
long queryInt(Args...)(const(char)[] sql, Args args) @trusted {
    long value;
    if (!tryQueryInt(value, sql, args)) assert(0, "queryInt: the query failed or gave no row");
    return value;
}

/// Deletes this actor once the current event ends: its database is
/// removed and its alarm cleared.
void deleteSelf() @trusted { storage.deleteSelf(); }

/// Deletes this actor now, and returns only once the delete is durable:
/// recorded in the bucket when the node has one, the files removed and
/// fsynced when it does not. Later storage calls in the same event fail with
/// "not-allowed". False (then `lastErrorKind`): "not-allowed" inside a
/// transaction (nothing changed), "internal" when the delete is not known to
/// be durable (it may still land; calling it again is safe).
bool deleteSelfDurable() @trusted => done(storage.deleteSelfDurable());

/// Returns once every write this actor committed before the call is durable
/// (in the bucket when the node has one, else fsynced locally), without
/// running a statement. False (then `lastErrorKind`): "not-allowed" inside a
/// transaction (use `execDurable("COMMIT")`), "internal" when those writes
/// are not known to be durable: fail the request. A `lastError` that starts
/// `not durable: still uploading` means that they stay committed here and
/// usually become durable soon after.
bool flush() @trusted => done(storage.flush());

private bool done(R)(R r) @trusted {
    if (!r.isErr) return true;
    auto e = r.unwrapErr;
    setError(kindName(e.kind), e.message[]);
    e.witFree;
    return false;
}

// ------------------------------------------------------------------ alarms

/// Schedules `alarm` at ms (milliseconds since the Unix epoch), replacing
/// any pending alarm. Alarms fire at least once.
void setAlarm(long ms) @trusted { alarms.setAlarm(ms < 0 ? 0 : cast(ulong) ms); }

/// Whether an alarm is pending, and when (into ms).
bool getAlarm(out long ms) @trusted {
    auto at = alarms.getAlarm();
    if (at.isNone) return false;
    ms = cast(long) at.unwrap;
    return true;
}

/// Cancels the pending alarm, if any.
void clearAlarm() @trusted { alarms.clearAlarm(); }

/// Milliseconds since the Unix epoch, from the host's wall clock.
long nowMs() @trusted {
    auto t = wallclock.now();
    return cast(long) t.seconds * 1000 + t.nanoseconds / 1_000_000;
}

// --------------------------------------------------------------------- env

/// The class's configuration value or secret name, or null when it is
/// not set (valid until the event ends).
const(char)[] env(const(char)[] name) @trusted {
    auto v = envi.get(ws(name));
    if (v.isNone) return null;
    auto s = v.unwrap;
    auto copy = eventCopy(s[]);
    s.witFree;
    return copy.ptr ? copy : "";
}

// ------------------------------------------------------------------ actors

/// An actor's address; Class ~ "/" ~ name is what `call` takes.
struct Address {
    const(char)[] tenant, class_, name;
}

/// This actor's own address (valid until the event ends).
Address self() @trusted {
    auto a = actors.selfAddress();
    Address out_ = Address(eventCopy(a.tenant[]), eventCopy(a.class_[]), eventCopy(a.name[]));
    a.witFree;
    return out_;
}

/// A header, name and value.
struct Header {
    const(char)[] name, value;
}

/// Another actor's answer. `ok` is false when the call failed (then
/// `lastError`, `lastErrorKind`).
struct CallResponse {
    bool ok;
    ushort status;
    const(ubyte)[] body;
    const(Header)[] headers;
}

/// Calls the actor at address (`class/name`, same tenant) and waits for
/// its answer; other events to this actor wait meanwhile.
CallResponse call(const(char)[] address, const(char)[] method, const(char)[] path,
        const(ubyte)[] body = null, const(Header)[] headers = null) @trusted {
    auto hs = cast(Tuple!(WitString, WitString)*) eventAlloc(headers.length * Tuple!(WitString, WitString).sizeof);
    foreach (i, h; headers) hs[i] = tuple(ws(h.name), ws(h.value));
    auto req = actors.Request(ws(method), ws(path),
        WitList!(Tuple!(WitString, WitString))(hs[0 .. headers.length]), wb(cast(const(ubyte)[]) body));
    auto r = actors.call(ws(address), req);
    CallResponse out_;
    if (r.isErr) {
        auto e = r.unwrapErr;
        final switch (e.tag) {
            case actors.CallError.Tag.invalidAddress: setError("invalid-address", e.getInvalidAddress[]); break;
            case actors.CallError.Tag.reentrant: setError("reentrant", "the call would re-enter an actor in this chain"); break;
            case actors.CallError.Tag.tooLarge: setError("too-large", "body too large"); break;
            case actors.CallError.Tag.timeout: setError("timeout", "the callee did not answer in time"); break;
            case actors.CallError.Tag.failed: setError("failed", e.getFailed[]); break;
        }
        e.witFree;
        return out_;
    }
    auto resp = r.unwrap;
    out_.ok = true;
    out_.status = resp.status;
    out_.body = cast(const(ubyte)[]) eventCopy(cast(const(char)[]) resp.body_[]);
    auto outHeaders = cast(Header*) eventAlloc(resp.headers.length * Header.sizeof);
    foreach (i, h; resp.headers[]) outHeaders[i] = Header(eventCopy(h[0][]), eventCopy(h[1][]));
    out_.headers = outHeaders[0 .. resp.headers.length];
    resp.witFree;
    return out_;
}

// -------------------------------------------------------------- websockets

/// Queues a text message on conn. False if it was not; `lastErrorKind` says
/// why: "unknown-connection" (gone) or "backpressure" (the client is not
/// reading fast enough, and this message was dropped).
bool send(ulong conn, const(char)[] text) @trusted =>
    sent(websockets.send(conn, websockets.Message.text(ws(text))));

/// Queues a binary message on conn; as `send`.
bool sendBinary(ulong conn, const(ubyte)[] data) @trusted =>
    sent(websockets.send(conn, websockets.Message.binary(wb(cast(const(ubyte)[]) data))));

private bool sent(R)(R r) @trusted {
    if (r.isOk) return true;
    if (r.unwrapErr == websockets.SendError.backpressure)
        setError("backpressure", "websocket send: backpressure");
    else
        setError("unknown-connection", "websocket send: unknown-connection");
    return false;
}

/// Sends text to every open connection of this actor except `except` (0:
/// none).
void broadcast(const(char)[] text, ulong except = 0) @trusted {
    foreach (conn; connections()) if (conn != except) send(conn, text);
}

/// Closes conn with a close code (1000 is normal) and a reason.
void close(ulong conn, ushort code = 1000, const(char)[] reason = "") @trusted {
    websockets.close(conn, code, ws(reason));
}

/// This actor's open connections, oldest first (valid until the event
/// ends).
const(ulong)[] connections() @trusted {
    auto list = websockets.connections();
    auto copy = cast(ulong*) eventAlloc(list.length * ulong.sizeof);
    if (list.length) memcpy(copy, list.ptr, list.length * ulong.sizeof);
    auto n = list.length;
    list.witFree;
    return copy[0 .. n];
}

// -------------------------------------------------------------------- HTTP

/// An incoming request (or a call from another actor). The path is
/// relative to the actor and includes the query.
struct Request {
    const(char)[] method;
    const(char)[] path;
    const(Header)[] headers;
    private http.IncomingRequest handle;
    private bool bodyRead;
    private bool bodyFailed;
    private const(ubyte)[] bodyBytes;

    /// The first value of header name (any case), or null.
    const(char)[] header(const(char)[] name) const @trusted {
        foreach (h; headers) if (equalFold(h.name, name)) return h.value;
        return null;
    }

    /// The whole body, read on first use. False clears bytes and sets
    /// lastError() (kind "body"); a failed read stays failed.
    bool readBody(out const(ubyte)[] bytes) @trusted {
        if (!bodyRead) {
            bodyRead = true;
            bodyFailed = !wasmkeep.readBody(handle, bodyBytes);
        }
        if (bodyFailed) {
            setError("body", "request body read failed");
            return false;
        }
        bytes = bodyBytes;
        return true;
    }

    /// Compatibility helper: traps on failure. Use readBody to handle it.
    const(ubyte)[] body() @trusted {
        const(ubyte)[] bytes;
        if (!readBody(bytes)) assert(0, "request body read failed");
        return bytes;
    }

    /// The body as text.
    const(char)[] text() @trusted => cast(const(char)[]) body();
}

/// What `fetch` answers. Without a content type it is
/// `text/plain; charset=utf-8`; a `content-type` among the headers takes its
/// place. A header the host refuses (its name or its value is not a
/// header's) is left out, and logged.
struct Response {
    ushort status = 200;
    const(char)[] contentType;
    const(ubyte)[] body;
    const(Header)[] headers;
}

/// A response whose body is printf-formatted (`%lld` for a long, `%.*s`
/// with `cast(int) s.length, s.ptr` for a slice).
pragma(printf)
extern (C) Response reply(ushort status, const(char)* fmt, ...) @trusted {
    va_list args;
    va_start(args, fmt);
    va_list copy;
    import core.stdc.stdarg : va_copy;
    va_copy(copy, args);
    int n = vsnprintf(null, 0, fmt, copy);
    va_end(copy);
    Response r;
    r.status = status;
    if (n > 0) {
        auto buf = cast(char*) eventAlloc(n + 1);
        vsnprintf(buf, n + 1, fmt, args);
        r.body = cast(const(ubyte)[]) buf[0 .. n];
    }
    va_end(args);
    return r;
}

/// A response with body as it is (not copied: it must outlive the event's
/// hook, as a literal or arena memory does).
Response replyText(ushort status, const(char)[] body, const(char)[] contentType = null) {
    return Response(status, contentType, cast(const(ubyte)[]) body);
}

/// The response with one more header (the list is copied to the arena).
Response withHeader(Response r, const(char)[] name, const(char)[] value) @trusted {
    auto hs = cast(Header*) eventAlloc((r.headers.length + 1) * Header.sizeof);
    if (r.headers.length) memcpy(hs, r.headers.ptr, r.headers.length * Header.sizeof);
    hs[r.headers.length] = Header(name, value);
    r.headers = hs[0 .. r.headers.length + 1];
    return r;
}

// ----------------------------------------------------------- outbound HTTP

/// What `fetchUrl` sends. Every field is optional.
struct FetchOptions {
    /// GET unless given.
    const(char)[] method;
    const(Header)[] headers;
    const(ubyte)[] body;
    /// Bounds connecting, the first byte of the response and each gap
    /// between bytes (ms); 10 s unless given.
    ulong timeoutMs;
    /// How many bytes of the response body are kept (the rest is dropped
    /// unread, and the response still succeeds); 16 MiB unless given.
    size_t limit;
}

/// A response to `fetchUrl`. `ok` is false when the request failed (then
/// `lastError()`, kind "fetch").
struct Fetched {
    bool ok;
    ushort status;
    /// In the order they arrived, names in lower case.
    const(Header)[] headers;
    /// The whole body, or its first `limit` bytes.
    const(ubyte)[] body;

    /// The first value of header name (any case), or null.
    const(char)[] header(const(char)[] name) const {
        foreach (h; headers) if (equalFold(h.name, name)) return h.value;
        return null;
    }
}

/// Sends an outbound HTTP request to url (`http://` or `https://`) and
/// waits for the response, as the Rust SDK's `http::fetch` does. A failure
/// is described in `lastError()` (refused, timeout, ...), ready to log. A
/// body that breaks before its end and before the limit (the connection
/// closes short of its Content-Length or inside a chunk, a reset, a timeout
/// between bytes) is a failure starting `<url>: incomplete body:`, not the
/// status with the bytes that came.
///
/// The actor's event waits meanwhile (other events to it queue); waiting
/// does not count against its CPU budget, but does against the event's
/// wall-clock limit (30 s by default). The host's egress rules apply. The
/// response lives until the event ends.
Fetched fetchUrl(const(char)[] url, FetchOptions options = FetchOptions.init) @trusted {
    Fetched out_;
    const(char)[] authority, path;
    bool https;
    if (!splitUrl(url, https, authority, path)) return out_;
    const ulong timeout = (options.timeoutMs ? options.timeoutMs : 10_000) * 1_000_000;
    const size_t limit = options.limit ? options.limit : 16 << 20;

    auto fields = http.Fields.makeNew();
    bool sized = false;
    foreach (h; options.headers) {
        auto added = fields.borrow.append(ws(h.name), wb(cast(const(ubyte)[]) h.value));
        if (added.isErr) {
            auto e = added.unwrapErr;
            e.witFree;
            fields.witDrop;
            return fetchFailed("header ", h.name, ": not allowed or invalid");
        }
        sized = sized || equalFold(h.name, "content-length");
    }
    // A known length rather than a chunked body: some servers refuse
    // requests without one.
    if (options.body.length && !sized) {
        char[20] digits;
        size_t at = digits.length;
        size_t n = options.body.length;
        do {
            digits[--at] = cast(char)('0' + n % 10);
            n /= 10;
        } while (n);
        appendField(fields, "content-length", digits[at .. $]);
    }
    auto request = http.OutgoingRequest.makeNew(fields);
    const set = request.borrow.setMethod(outgoingMethod(options.method)).isOk
        && request.borrow.setScheme(Option!(http.Scheme).makeSome(https ? http.Scheme.https() : http.Scheme.http())).isOk
        && request.borrow.setAuthority(Option!WitString.makeSome(ws(authority))).isOk
        && request.borrow.setPathWithQuery(Option!WitString.makeSome(ws(path))).isOk;
    if (!set) {
        request.witDrop;
        return fetchFailed(url, ": invalid request");
    }
    auto bodyResult = request.borrow.body_();
    if (bodyResult.isErr) {
        request.witDrop;
        return fetchFailed("request body unavailable");
    }
    auto outBody = bodyResult.unwrap;
    auto opts = http.RequestOptions.makeNew();
    cast(void) opts.borrow.setConnectTimeout(Option!(http.Duration).makeSome(timeout));
    cast(void) opts.borrow.setFirstByteTimeout(Option!(http.Duration).makeSome(timeout));
    cast(void) opts.borrow.setBetweenBytesTimeout(Option!(http.Duration).makeSome(timeout));
    auto handled = outgoing.handle(request, Option!(http.RequestOptions).makeSome(opts));
    if (handled.isErr) {
        auto e = handled.unwrapErr;
        outBody.witDrop;
        auto r = fetchFailed(errorCodeName(e));
        e.witFree;
        return r;
    }
    auto future = handled.unwrap;

    // The body, then its end. A body whose stream breaks means the request
    // ended first: either it failed, and the response says why, or the
    // server already answered, and that answer is the result.
    bool written = true;
    if (options.body.length) {
        auto opened = outBody.borrow.write();
        if (opened.isOk) {
            auto s = opened.unwrap;
            for (size_t at = 0; at < options.body.length; at += 4096) {
                auto end = at + 4096 < options.body.length ? at + 4096 : options.body.length;
                auto w = s.borrow.blockingWriteAndFlush(wb(options.body[at .. end]));
                if (w.isErr) {
                    auto e = w.unwrapErr;
                    e.witDrop;
                    written = false;
                    break;
                }
            }
            s.witDrop;
        } else {
            written = false;
        }
    }
    if (written) {
        auto finished = http.OutgoingBody.finish(outBody, Option!(http.Trailers).makeNone());
        if (finished.isErr) {
            auto e = finished.unwrapErr;
            auto r = fetchFailed(errorCodeName(e));
            e.witFree;
            future.witDrop;
            return r;
        }
    } else {
        outBody.witDrop;
    }
    const(char)[] sending = written ? "" : "sending the body: ";

    // The response head.
    auto got = future.borrow.get();
    if (got.isNone) {
        auto ready = future.borrow.subscribe();
        ready.borrow.block();
        ready.witDrop;
        got = future.borrow.get();
    }
    if (got.isNone || got.unwrap.isErr) {
        future.witDrop;
        return fetchFailed(sending, "response already taken");
    }
    auto inner = got.unwrap.unwrap;
    if (inner.isErr) {
        auto e = inner.unwrapErr;
        auto r = fetchFailed(sending, errorCodeName(e));
        e.witFree;
        future.witDrop;
        return r;
    }
    auto response = inner.unwrap;
    out_.status = response.borrow.status();
    auto headers = response.borrow.headers();
    auto entries = headers.borrow.entries();
    auto hs = cast(Header*) eventAlloc(entries.length * Header.sizeof);
    foreach (i, ref e; entries[]) hs[i] = Header(eventCopy(e[0][]), eventCopy(cast(const(char)[]) e[1][]));
    out_.headers = hs[0 .. entries.length];
    entries.witFree;
    headers.witDrop;

    // The body, up to the limit.
    auto consumed = response.borrow.consume();
    if (consumed.isErr) {
        response.witDrop;
        future.witDrop;
        return fetchFailed(url, ": response body already taken");
    }
    auto incomingBody = consumed.unwrap;
    auto opened = incomingBody.borrow.stream();
    if (opened.isErr) {
        incomingBody.witDrop;
        response.witDrop;
        future.witDrop;
        return fetchFailed(url, ": incomplete body: its stream was already taken");
    }
    auto stream = opened.unwrap;
    ubyte* buf = null;
    size_t len = 0;
    bool ended = false;
    char[160] why;
    const(char)[] broken = null;
    while (len < limit) {
        const want = limit - len < 65536 ? limit - len : 65536;
        auto chunk = stream.borrow.blockingRead(want);
        if (chunk.isErr) {
            auto e = chunk.unwrapErr;
            if (e.tag == streams.StreamError.Tag.closed) {
                ended = true;
            } else {
                broken = "stream error";
                auto f = e.getLastOperationFailed;
                auto code = http.httpErrorCode(f.borrow);
                if (code.isSome) {
                    broken = copyInto(why, errorCodeName(code.unwrap));
                    code.unwrap.witFree;
                } else {
                    auto text = f.borrow.toDebugString();
                    broken = copyInto(why, text[]);
                    text.witFree;
                }
            }
            e.witDrop;
            break;
        }
        auto bytes = chunk.unwrap;
        if (bytes.length) {
            auto grown = cast(ubyte*) realloc(buf, len + bytes.length);
            if (!grown) assert(0, "out of memory");
            buf = grown;
            memcpy(buf + len, bytes.ptr, bytes.length);
            len += bytes.length;
        }
        bytes.witFree;
    }
    if (buf) keep(buf);
    out_.body = buf ? buf[0 .. len] : null;
    stream.witDrop;
    if (broken !is null || !ended) {
        // Broken, or at the limit (the rest is dropped unread).
        incomingBody.witDrop;
        response.witDrop;
        future.witDrop;
        if (broken !is null) return fetchFailed(url, ": incomplete body: ", broken);
        out_.ok = true;
        return out_;
    }
    // Closed: the body's own end, unless the trailers say otherwise.
    auto trailers = http.IncomingBody.finish(incomingBody);
    auto t = trailers.borrow.get();
    if (t.isNone) {
        auto ready = trailers.borrow.subscribe();
        ready.borrow.block();
        ready.witDrop;
        t = trailers.borrow.get();
    }
    const(char)[] failure = null;
    if (t.isNone || t.unwrap.isErr) {
        failure = "its trailers were already taken";
    } else if (t.unwrap.unwrap.isErr) {
        failure = copyInto(why, errorCodeName(t.unwrap.unwrap.unwrapErr));
    }
    t.witDrop; // the trailers received: the future's child, dropped first
    t.witFree;
    trailers.witDrop;
    response.witDrop;
    future.witDrop;
    if (failure !is null) return fetchFailed(url, ": incomplete body: ", failure);
    out_.ok = true;
    return out_;
}

/// A failed fetch: lastError is the parts joined (cut to its buffer).
private Fetched fetchFailed(Parts...)(Parts parts) @trusted {
    char[512] buf;
    size_t n = 0;
    foreach (p; parts) {
        const(char)[] s = p;
        const take = s.length < buf.length - n ? s.length : buf.length - n;
        if (take) memcpy(buf.ptr + n, s.ptr, take);
        n += take;
    }
    setError("fetch", buf[0 .. n]);
    return Fetched.init;
}

private const(char)[] copyInto(return ref char[160] buf, const(char)[] s) @trusted {
    const n = s.length < buf.length ? s.length : buf.length;
    if (n) memcpy(buf.ptr, s.ptr, n);
    return buf[0 .. n];
}

/// The error-code case's name in WIT's kebab case (connection-refused),
/// with its text for an internal error.
private const(char)[] errorCodeName(ref const http.ErrorCode e) @trusted {
    __gshared char[160] buf;
    size_t n = 0;
    void put(char c) {
        if (n < buf.length) buf[n++] = c;
    }
    sw: switch (e.tag) {
        static foreach (name; __traits(allMembers, http.ErrorCode.Tag)) {
            case __traits(getMember, http.ErrorCode.Tag, name):
                foreach (c; name) {
                    if (c >= 'A' && c <= 'Z') {
                        put('-');
                        put(cast(char)(c + 32));
                    } else {
                        put(c);
                    }
                }
                break sw;
        }
        default:
            put('?');
    }
    if (e.tag == http.ErrorCode.Tag.internalError && e.getInternalError.isSome) {
        put(':');
        put(' ');
        foreach (c; e.getInternalError.unwrap[]) put(c);
    }
    return buf[0 .. n];
}

private http.Method outgoingMethod(const(char)[] m) @trusted {
    if (!m.length || equalFold(m, "GET")) return http.Method.get();
    if (equalFold(m, "HEAD")) return http.Method.head();
    if (equalFold(m, "POST")) return http.Method.post();
    if (equalFold(m, "PUT")) return http.Method.put();
    if (equalFold(m, "DELETE")) return http.Method.delete_();
    if (equalFold(m, "PATCH")) return http.Method.patch();
    if (equalFold(m, "OPTIONS")) return http.Method.options();
    auto upper = cast(char*) eventAlloc(m.length);
    foreach (i, c; m) upper[i] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
    return http.Method.other(WitString(upper[0 .. m.length]));
}

/// Splits url into its scheme, authority and path with query, as the Rust
/// SDK does; on failure sets lastError and returns false.
private bool splitUrl(const(char)[] url, out bool https, out const(char)[] authority,
        out const(char)[] path) @trusted {
    size_t sep = 0;
    while (sep + 3 <= url.length && url[sep .. sep + 3] != "://") sep++;
    if (sep + 3 > url.length) {
        fetchFailed(url, ": no scheme");
        return false;
    }
    auto scheme = url[0 .. sep], rest = url[sep + 3 .. $];
    if (scheme == "https") {
        https = true;
    } else if (scheme != "http") {
        fetchFailed(url, ": unsupported scheme ", scheme);
        return false;
    }
    size_t cut = 0;
    while (cut < rest.length && rest[cut] != '/' && rest[cut] != '?') cut++;
    authority = rest[0 .. cut];
    path = cut < rest.length ? rest[cut .. $] : "/";
    if (path[0] != '/') {
        auto p = cast(char*) eventAlloc(path.length + 1);
        p[0] = '/';
        memcpy(p + 1, path.ptr, path.length);
        path = p[0 .. path.length + 1];
    }
    if (!authority.length) {
        fetchFailed(url, ": no host");
        return false;
    }
    return true;
}

private bool equalFold(const(char)[] a, const(char)[] b) {
    if (a.length != b.length) return false;
    foreach (i; 0 .. a.length) {
        char x = a[i], y = b[i];
        if (x >= 'A' && x <= 'Z') x += 32;
        if (y >= 'A' && y <= 'Z') y += 32;
        if (x != y) return false;
    }
    return true;
}

private immutable string[9] methodNames = ["GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH"];

/// Whether a request body whose stream ended is complete: its trailers came
/// with no error. The trailers received, then the future, are released.
private bool bodyCompleted(http.FutureTrailers trailers) @trusted {
    auto got = trailers.borrow.get();
    if (got.isNone) {
        auto ready = trailers.borrow.subscribe();
        ready.borrow.block();
        ready.witDrop;
        got = trailers.borrow.get();
    }
    const ok = got.isSome && !got.unwrap.isErr && !got.unwrap.unwrap.isErr;
    got.witDrop; // the trailers received: the future's child, dropped first
    got.witFree;
    trailers.witDrop;
    return ok;
}

private bool readBody(http.IncomingRequest req, out const(ubyte)[] result) @trusted {
    auto consumed = req.borrow.consume();
    if (consumed.isErr) return false;
    auto incoming = consumed.unwrap;
    auto opened = incoming.borrow.stream();
    if (opened.isErr) {
        incoming.witDrop;
        return false;
    }
    auto stream = opened.unwrap;
    ubyte* buf = null;
    size_t len = 0;
    bool ok = true;
    for (;;) {
        auto chunk = stream.borrow.blockingRead(65536);
        if (chunk.isErr) {
            auto e = chunk.unwrapErr;
            ok = e.tag == streams.StreamError.Tag.closed;
            e.witDrop;
            break;
        }
        auto bytes = chunk.unwrap;
        if (bytes.length) {
            if (bytes.length > size_t.max - len) {
                bytes.witFree;
                ok = false;
                break;
            }
            auto grown = cast(ubyte*) realloc(buf, len + bytes.length);
            if (!grown) {
                bytes.witFree;
                ok = false;
                break;
            }
            buf = grown;
            memcpy(buf + len, bytes.ptr, bytes.length);
            len += bytes.length;
        }
        bytes.witFree;
    }
    stream.witDrop;
    if (!ok) {
        incoming.witDrop;
        free(buf);
        return false;
    }
    // The stream ended: the body is complete only if its trailers say so.
    if (!bodyCompleted(http.IncomingBody.finish(incoming))) {
        free(buf);
        return false;
    }
    if (buf) keep(buf);
    result = buf ? buf[0 .. len] : null;
    return true;
}

private Request incoming(http.IncomingRequest handle) @trusted {
    Request r;
    r.handle = handle;
    auto m = handle.borrow.method();
    if (m.tag == http.Method.Tag.other) {
        r.method = eventCopy(m.getOther[]);
    } else {
        r.method = methodNames[m.tag];
    }
    m.witFree;
    auto p = handle.borrow.pathWithQuery();
    if (p.isSome) {
        auto s = p.unwrap;
        r.path = eventCopy(s[]);
        s.witFree;
    } else {
        r.path = "/";
    }
    auto fields = handle.borrow.headers();
    auto entries = fields.borrow.entries();
    auto hs = cast(Header*) eventAlloc(entries.length * Header.sizeof);
    foreach (i, ref e; entries[]) {
        hs[i] = Header(eventCopy(e[0][]), eventCopy(cast(const(char)[]) e[1][]));
    }
    r.headers = hs[0 .. entries.length];
    entries.witFree;
    fields.witDrop;
    return r;
}

private void respond(http.ResponseOutparam out_, ref Response r) @trusted {
    auto fields = http.Fields.makeNew();
    auto type = r.contentType.length ? r.contentType : "text/plain; charset=utf-8";
    bool typed = false;
    foreach (h; r.headers) typed = typed || equalFold(h.name, "content-type");
    if (!typed && !appendField(fields, "content-type", type)) logLeftOut("content-type");
    foreach (h; r.headers) if (!appendField(fields, h.name, h.value)) logLeftOut(h.name);
    auto resp = http.OutgoingResponse.makeNew(fields);
    cast(void) resp.borrow.setStatusCode(r.status);
    auto bodyResult = resp.borrow.body_();
    http.ResponseOutparam.set(out_, Result!(http.OutgoingResponse, http.ErrorCode).makeOk(resp));
    if (bodyResult.isErr) return;
    auto outBody = bodyResult.unwrap;
    auto written = outBody.borrow.write();
    if (written.isOk) {
        auto stream = written.unwrap;
        // blocking-write-and-flush takes at most 4096 bytes at a time.
        for (size_t at = 0; at < r.body.length; at += 4096) {
            auto end = at + 4096 < r.body.length ? at + 4096 : r.body.length;
            auto w = stream.borrow.blockingWriteAndFlush(wb(cast(const(ubyte)[]) r.body[at .. end]));
            if (w.isErr) {
                auto e = w.unwrapErr;
                e.witDrop;
                break;
            }
        }
        stream.witDrop;
    }
    auto finished = http.OutgoingBody.finish(outBody, Option!(http.Trailers).makeNone());
    if (finished.isErr) {
        auto e = finished.unwrapErr;
        e.witFree;
    }
}

private bool appendField(http.Fields f, const(char)[] name, const(char)[] value) @trusted {
    auto r = f.borrow.append(ws(name), wb(cast(const(ubyte)[]) value));
    if (!r.isErr) return true;
    auto e = r.unwrapErr;
    e.witFree;
    return false;
}

/// Logs a response header the host refused, without its value.
private void logLeftOut(const(char)[] name) @trusted {
    char[256] line;
    const n = snprintf(line.ptr, line.length, "response header \"%.*s\" left out: not a header's name or value\n",
        cast(int)(name.length < 180 ? name.length : 180), name.ptr);
    if (n > 0) write(2, line.ptr, n);
}

/// wasi-libc's: 2 is stderr, which goes to the host's log.
private extern (C) ptrdiff_t write(int fd, const(void)* bytes, size_t n);

// ------------------------------------------------------------------- hooks

/// Exports the hooks of H (a struct of static functions, each optional)
/// as the component's: mix it into the app's module once.
mixin template Actor(H) {
    static import wasmkeep;
    static import wit.common;
    static import wit.wasmkeep.actor.actor;
    static import wit.wasmkeep.actor.websockets.imports;
    static import wit.wasi.http.types.imports;

    private struct __WasmKeepExports {
    static:
        @(wit.common.witExport("on-init"))
        @(wit.common.witInterface("$root"))
        wit.common.Result!(void, wit.common.WitString) onInit() {
            // Every struct has an `init` property: only a static function
            // of that name is the hook.
            static if (__traits(isStaticFunction, __traits(getMember, H, "init"))) H.init();
            return wasmkeep.__finishHook();
        }

        @(wit.common.witExport("on-alarm"))
        @(wit.common.witInterface("$root"))
        wit.common.Result!(void, wit.common.WitString) onAlarm() {
            static if (__traits(hasMember, H, "alarm")) H.alarm();
            return wasmkeep.__finishHook();
        }

        @(wit.common.witExport("on-websocket-open"))
        @(wit.common.witInterface("$root"))
        wit.common.Result!(void, wit.common.WitString) onWebsocketOpen(ulong conn, in wit.common.WitString path) {
            static if (__traits(hasMember, H, "open")) {
                if (!H.open(conn, path[])) wasmkeep.fail("refused");
            } else static if (!__traits(hasMember, H, "message")) {
                wasmkeep.fail("this actor takes no WebSockets");
            }
            auto result = wasmkeep.__finishHook(); // copies a failure first: it may point into path
            wasmkeep.__freeArg(path.ptr);
            return result;
        }

        @(wit.common.witExport("on-websocket-message"))
        @(wit.common.witInterface("$root"))
        void onWebsocketMessage(ulong conn, in wit.wasmkeep.actor.websockets.imports.Message msg) {
            static if (__traits(hasMember, H, "message")) {
                if (msg.tag == wit.wasmkeep.actor.websockets.imports.Message.Tag.text) H.message(conn, cast(const(ubyte)[]) msg.getText[], false);
                else H.message(conn, msg.getBinary[], true);
            }
            if (msg.tag == wit.wasmkeep.actor.websockets.imports.Message.Tag.text) wasmkeep.__freeArg(msg.getText.ptr);
            else wasmkeep.__freeArg(msg.getBinary.ptr);
            wasmkeep.__endHook();
        }

        @(wit.common.witExport("on-websocket-close"))
        @(wit.common.witInterface("$root"))
        void onWebsocketClose(ulong conn, ushort code, in wit.common.WitString reason) {
            static if (__traits(hasMember, H, "close")) H.close(conn, code, reason[]);
            wasmkeep.__freeArg(reason.ptr);
            wasmkeep.__endHook();
        }

        @(wit.common.witExport("handle"))
        @(wit.common.witInterface("wasi:http/incoming-handler@0.2.12"))
        void handle(wit.wasi.http.types.imports.IncomingRequest request,
                wit.wasi.http.types.imports.ResponseOutparam responseOut) {
            static if (__traits(hasMember, H, "fetch")) {
                wasmkeep.__serve!(H.fetch)(request, responseOut);
            } else {
                wasmkeep.__serve!(wasmkeep.__notFound)(request, responseOut);
            }
        }
    }

    alias __wasmkeepExports = wit.wasmkeep.actor.actor.Exports!(wit.common.witExportsIn!__WasmKeepExports);
}

/// (For the Actor mixin.)
Result!(void, WitString) __finishHook() @trusted {
    if (failed) {
        failed = false;
        // A copy the generated post-return function frees once the host
        // has read it.
        auto msg = cast(char*) malloc(failure.length);
        if (!msg) assert(0, "out of memory");
        memcpy(msg, failure.ptr, failure.length);
        auto err = WitString(msg[0 .. failure.length]);
        __endHook();
        return Result!(void, WitString).makeErr(err);
    }
    __endHook();
    return Result!(void, WitString).makeOk();
}

/// (For the Actor mixin.) Frees an argument the host passed to an
/// export: the generated wrappers leave that to the implementation.
void __freeArg(const(void)* p) @trusted {
    if (p) free(cast(void*) p);
}

/// (For the Actor mixin.)
void __endHook() @trusted {
    freeRows();
    endEvent();
}

/// (For the Actor mixin.)
Response __notFound(ref Request) => replyText(404, "no fetch handler\n");

/// (For the Actor mixin.)
void __serve(alias fetch)(http.IncomingRequest request, http.ResponseOutparam out_) @trusted {
    auto req = incoming(request);
    Response r = fetch(req);
    respond(out_, r);
    request.witDrop;
    __endHook();
}

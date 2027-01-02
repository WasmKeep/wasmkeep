//! The WasmKeep Zig SDK: write actors as a Zig file with a few public
//! functions.
//!
//! ```zig
//! const wk = @import("wasmkeep");
//!
//! pub fn init() !void {
//!     _ = try wk.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)", .{});
//! }
//!
//! pub fn fetch(req: *wk.Request) !wk.Response {
//!     _ = try wk.exec("INSERT INTO hits (at) VALUES (?)", .{wk.nowMs()});
//!     const n = try wk.queryInt("SELECT count(*) FROM hits", .{});
//!     return wk.reply(200, "{d} hits on {s}\n", .{ n, req.path });
//! }
//!
//! comptime {
//!     wk.actor(@This());
//! }
//! ```
//!
//! Hooks, all optional: `init`, `fetch`, `alarm`, `wsOpen`, `wsMessage`,
//! `wsClose` (signatures below, at `actor`). A hook may return an error: in
//! `init` and `alarm` it fails the event (an alarm is retried), in `fetch` it
//! becomes a 500 that says only `actor error`, and the error is logged. Every hook runs one event at a time per actor: no locks
//! needed.
//!
//! Key-value and queue clients (ADR 0015): `wk.kv` and `wk.queue`, below;
//! the workflow client (ADR 0019): `wk.workflow`; the scaling patterns'
//! callers (ADR 0040, 0047, 0049): `wk.directory`, `wk.aggregate`,
//! `wk.shard`, `wk.kv.MapClient` and `wk.room`.
//!
//! This wraps the C SDK (sdks/c); see examples/zig-counter/build.sh for the
//! build.
const std = @import("std");

/// This SDK's version: the WasmKeep release it comes with, the server's
/// version (scripts/check-versions.py keeps them equal).
pub const version = "0.32.1";

/// The C SDK (`wasmkeep.h`), translated.
pub const c = @import("wasmkeep_c");

pub const Error = error{ Sql, Call, Body, TooLarge, Fetch };

/// What an actor has and a front (compiled with -DWK_FRONT) has not.
fn actorOnly() void {
    if (comptime c.WK_IS_FRONT != 0) @compileError("a front has no storage, alarms or WebSockets of its own, since each request gets a new one: keep state in an actor, and call it");
}

/// A blob parameter (a plain `[]const u8` binds as text).
pub const Blob = struct { bytes: []const u8 };

fn toValue(v: anytype) c.wk_value {
    const T = @TypeOf(v);
    if (T == Blob) return c.wk_blob(v.bytes.ptr, v.bytes.len);
    switch (@typeInfo(T)) {
        .null => return c.wk_null(),
        .bool => return c.wk_int(if (v) 1 else 0),
        .int, .comptime_int => return c.wk_int(@intCast(v)),
        .float, .comptime_float => return c.wk_real(@floatCast(v)),
        .optional => return if (v) |x| toValue(x) else c.wk_null(),
        .pointer => |p| {
            if (p.size == .slice and p.child == u8) return c.wk_text_n(v.ptr, v.len);
            if (p.size == .one) {
                const child = @typeInfo(p.child);
                if (child == .array and child.array.child == u8) return c.wk_text_n(v, child.array.len);
            }
        },
        else => {},
    }
    @compileError("cannot bind " ++ @typeName(T) ++ " to SQL");
}

fn Values(comptime T: type) type {
    return [@typeInfo(T).@"struct".field_names.len]c.wk_value;
}

/// (For this SDK's other files: `db.params`.) A tuple as the values of a
/// statement.
pub fn toValues(params: anytype) Values(@TypeOf(params)) {
    var out: Values(@TypeOf(params)) = undefined;
    inline for (params, 0..) |p, i| out[i] = toValue(p);
    return out;
}

/// The last failure's message (SQL, call or body read).
pub fn lastError() []const u8 {
    return std.mem.span(c.wk_error());
}

/// The last failure's kind: syntax, constraint, ... for SQL; timeout, ...
/// for calls; body for request body reads; unknown-connection or
/// backpressure for WebSocket messages.
pub fn lastErrorKind() []const u8 {
    return std.mem.span(c.wk_error_kind());
}

// ------------------------------------------------------------- storage

/// Runs a statement that returns no rows; returns the rows changed.
/// `params` is a tuple: `.{ 42, "text", null, wk.Blob{ .bytes = b } }`.
pub fn exec(sql: [*:0]const u8, params: anytype) Error!i64 {
    actorOnly();
    const values = toValues(params);
    const n = c.wk_exec_v(sql, &values, values.len);
    return if (n < 0) error.Sql else n;
}

/// Like `exec`, but returns only once the write is durable (replicated to
/// the cluster's bucket, or fsynced on a single node). Inside a transaction
/// it takes only `COMMIT` (or `END`), which makes the whole transaction
/// durable.
/// In a class with gated writes it returns once the write is committed on this
/// node: the host holds back what leaves the actor until the bucket has the
/// write, and flush is the call that waits for the bucket.
pub fn execDurable(sql: [*:0]const u8, params: anytype) Error!i64 {
    actorOnly();
    const values = toValues(params);
    const n = c.wk_exec_durable_v(sql, &values, values.len);
    return if (n < 0) error.Sql else n;
}

// A cell as `Rows` reads it, here and in `db.zig`.

pub fn intOf(v: c.wk_value) i64 {
    return switch (v.type) {
        c.WK_INTEGER => v.as.integer,
        c.WK_REAL => @intFromFloat(v.as.real),
        else => 0,
    };
}

pub fn realOf(v: c.wk_value) f64 {
    return switch (v.type) {
        c.WK_INTEGER => @floatFromInt(v.as.integer),
        c.WK_REAL => v.as.real,
        else => 0,
    };
}

pub fn textOf(v: c.wk_value) []const u8 {
    if ((v.type != c.WK_TEXT and v.type != c.WK_BLOB) or v.as.bytes.len == 0) return "";
    return v.as.bytes.ptr[0..v.as.bytes.len];
}

/// Query results; call `deinit` when done (text read from them is valid
/// until then).
pub const Rows = struct {
    raw: c.wk_rows,

    pub fn len(self: *const Rows) usize {
        return self.raw.count;
    }

    /// A column's index by name.
    pub fn column(self: *const Rows, name: [*:0]const u8) ?usize {
        const i = c.wk_column(&self.raw, name);
        return if (i < 0) null else @intCast(i);
    }

    pub fn get(self: *const Rows, row: usize, col: usize) c.wk_value {
        return c.wk_get(&self.raw, row, col);
    }

    pub fn int(self: *const Rows, row: usize, col: usize) i64 {
        return intOf(self.get(row, col));
    }

    pub fn real(self: *const Rows, row: usize, col: usize) f64 {
        return realOf(self.get(row, col));
    }

    /// Text or blob bytes; empty for other types.
    pub fn text(self: *const Rows, row: usize, col: usize) []const u8 {
        return textOf(self.get(row, col));
    }

    pub fn deinit(self: *Rows) void {
        c.wk_rows_free(&self.raw);
    }
};

/// Runs a query.
pub fn query(sql: [*:0]const u8, params: anytype) Error!Rows {
    actorOnly();
    const values = toValues(params);
    var rows: Rows = undefined;
    if (!c.wk_query_v(&rows.raw, sql, &values, values.len)) return error.Sql;
    return rows;
}

/// The first column of the first row as an integer; `error.Sql` if the
/// query failed, and if it gave no row.
pub fn queryInt(sql: [*:0]const u8, params: anytype) Error!i64 {
    actorOnly();
    const values = toValues(params);
    var n: i64 = 0;
    return if (c.wk_try_query_int_v(&n, sql, &values, values.len)) n else error.Sql;
}

/// Deletes this actor once the current event ends.
pub fn deleteSelf() void {
    actorOnly();
    c.wk_delete_self();
}

/// Deletes this actor now, and returns only once the delete is durable
/// (recorded in the cluster's bucket, or the files removed and fsynced on a
/// single node). Later storage calls in the same event fail with
/// `not-allowed`. `error.Sql` with the `lastErrorKind()` `not-allowed` inside
/// a transaction (nothing changed), `internal` when the delete is not known
/// to be durable (it may still land; calling it again is safe).
pub fn deleteSelfDurable() Error!void {
    actorOnly();
    if (!c.wk_delete_self_durable()) return error.Sql;
}

/// Returns once every write this actor committed before the call is durable
/// (in the cluster's bucket, or fsynced on a single node), without running a
/// statement. `error.Sql` with the `lastErrorKind()` `not-allowed` inside a
/// transaction (use `execDurable("COMMIT", .{})`), `internal` when those
/// writes are not known to be durable: fail the request. A `lastError()` that
/// starts `not durable: still uploading` means that they stay committed here
/// and usually become durable soon after.
pub fn flush() Error!void {
    actorOnly();
    if (!c.wk_flush()) return error.Sql;
}

/// An actor's address. Within a tenant, `class/name` is what `call` takes
/// (the name is not encoded).
pub const Address = struct {
    tenant: []const u8,
    class: []const u8,
    name: []const u8,
};

/// This actor's own address. The slices live as long as the instance.
pub fn selfAddress() Address {
    const a = c.wk_self_address();
    return .{
        .tenant = std.mem.span(a.tenant),
        .class = std.mem.span(a.class_name),
        .name = std.mem.span(a.name),
    };
}

/// Configuration and secrets the operator gives this class (`wasmkeep serve
/// --env CLASS=FILE`): the value of `name`, or null if it is not set. The
/// slice lives as long as the instance.
pub fn env(name: [*:0]const u8) ?[]const u8 {
    const v = c.wk_env(name) orelse return null;
    return std.mem.span(v);
}

/// Wall-clock time, in ms since the Unix epoch.
pub fn nowMs() i64 {
    return c.wk_now_ms();
}

// -------------------------------------------------------------- alarms

/// Sets (replaces) the actor's single alarm, in ms since the Unix epoch.
/// It fires `alarm` at least once, also after a crash or a move.
pub fn setAlarm(at_ms: i64) void {
    actorOnly();
    c.wk_alarm_set(at_ms);
}

pub fn getAlarm() ?i64 {
    actorOnly();
    var at: i64 = 0;
    return if (c.wk_alarm_get(&at)) at else null;
}

pub fn clearAlarm() void {
    actorOnly();
    c.wk_alarm_clear();
}

// ---------------------------------------------------------- WebSockets

/// Sends a text message. False if it was not queued; `lastErrorKind()` says
/// why: `unknown-connection` (gone) or `backpressure` (the client is not
/// reading fast enough, and this message was dropped).
pub fn send(conn: u64, text: []const u8) bool {
    actorOnly();
    return c.wk_send_n(conn, text.ptr, text.len);
}

pub fn sendBinary(conn: u64, data: []const u8) bool {
    actorOnly();
    return c.wk_send_binary(conn, data.ptr, data.len);
}

/// Sends text to every open connection of this actor.
pub fn broadcast(text: []const u8) void {
    actorOnly();
    c.wk_broadcast_n(text.ptr, text.len);
}

pub fn close(conn: u64, code: u16, reason: [*:0]const u8) void {
    actorOnly();
    c.wk_close(conn, code, reason);
}

/// How many connections this actor has open.
pub fn connectionCount() usize {
    actorOnly();
    return c.wk_connections(null, 0);
}

/// Fills `out` with open connection ids; returns those written.
pub fn connections(out: []u64) []u64 {
    actorOnly();
    const n = c.wk_connections(out.ptr, out.len);
    return out[0..@min(n, out.len)];
}

// --------------------------------------------------------- actor calls

/// Another actor's answer; call `deinit` when done.
pub const CallResponse = struct {
    raw: c.wk_call_response,

    pub fn status(self: *const CallResponse) u16 {
        return self.raw.status;
    }

    pub fn body(self: *const CallResponse) []const u8 {
        return self.raw.body.ptr[0..self.raw.body.len];
    }

    pub fn deinit(self: *CallResponse) void {
        c.wk_call_response_free(&self.raw);
    }
};

/// Calls actor "class/name" (same tenant) and waits for its response.
pub fn call(address: [*:0]const u8, method: [*:0]const u8, path: [*:0]const u8, body: []const u8) Error!CallResponse {
    var r: CallResponse = undefined;
    if (!c.wk_call(address, method, path, body.ptr, body.len, &r.raw)) return error.Call;
    return r;
}

/// One call of `callMany`.
pub const CallEntry = struct {
    /// "class/name", same tenant.
    address: [*:0]const u8,
    method: [*:0]const u8 = "GET",
    path: [*:0]const u8 = "/",
    headers: []const c.wk_header = &.{},
    body: []const u8 = "",
};

/// What one call of `callMany` gave: a response, or why there is none
/// (`errorKind`). Call `deinit` when done, in both cases.
pub const CallResult = struct {
    raw: c.wk_call_result,

    /// Whether there is a response (a status, 404 or 500 included).
    pub fn ok(self: *const CallResult) bool {
        return self.raw.ok;
    }

    pub fn status(self: *const CallResult) u16 {
        return self.raw.response.status;
    }

    pub fn body(self: *const CallResult) []const u8 {
        return self.raw.response.body.ptr[0..self.raw.response.body.len];
    }

    /// Why there is no response, as `lastErrorKind` says it of a `call`;
    /// null when there is one.
    pub fn errorKind(self: *const CallResult) ?[]const u8 {
        const kind = self.raw.error_kind orelse return null;
        return std.mem.span(kind);
    }

    pub fn deinit(self: *CallResult) void {
        c.wk_call_result_free(&self.raw);
    }
};

/// Calls several actors at once and waits until all have answered, or the
/// event's deadline for calls passed: `out[i]` (which must be as long as
/// `calls`) is what `call` gives for `calls[i]`. One failing does not fail
/// the others. At most 16 calls: a longer batch starts none, and every one
/// failed. No order between them is promised. `deinit` each result.
pub fn callMany(calls: []const CallEntry, out: []CallResult) void {
    std.debug.assert(out.len == calls.len);
    if (calls.len == 0) return;
    const alloc = std.heap.c_allocator;
    const raw = alloc.alloc(c.wk_call_entry, calls.len) catch @panic("out of memory");
    defer alloc.free(raw);
    const got = alloc.alloc(c.wk_call_result, calls.len) catch @panic("out of memory");
    defer alloc.free(got);
    for (calls, raw) |e, *into| into.* = .{
        .address = e.address,
        .method = e.method,
        .path = e.path,
        .headers = e.headers.ptr,
        .header_count = e.headers.len,
        .body = e.body.ptr,
        .body_len = e.body.len,
    };
    c.wk_call_many(raw.ptr, raw.len, got.ptr);
    for (got, out) |g, *into| into.* = .{ .raw = g };
}

// ---------------------------------------------------------------- HTTP

pub const Request = struct {
    raw: *c.wk_request,
    /// "GET", "POST", ...
    method: []const u8,
    /// With the query, relative to the actor.
    path: []const u8,

    /// The whole body, read on first use. A failed read stays failed.
    pub fn readBody(self: *Request) Error![]const u8 {
        var b: c.wk_bytes = undefined;
        if (!c.wk_request_body_read(self.raw, &b)) return error.Body;
        return b.ptr[0..b.len];
    }

    /// The body, up to `limit` bytes: a longer one is `error.TooLarge`, and no more
    /// than one byte past the limit was read, whatever Content-Length says. Check a
    /// size this way rather than after reading it all. The body is then gone: any
    /// later read says so too.
    pub fn readBodyUpTo(self: *Request, limit: usize) Error![]const u8 {
        var b: c.wk_bytes = undefined;
        if (c.wk_request_body_read_up_to(self.raw, limit, &b)) return b.ptr[0..b.len];
        return if (std.mem.eql(u8, lastErrorKind(), "too-large")) error.TooLarge else error.Body;
    }

    /// Compatibility helper: panics on failure. Use readBody to handle it.
    pub fn body(self: *Request) []const u8 {
        return self.readBody() catch @panic("request body read failed");
    }

    /// A header's value (names are lowercase). It lives until the handler returns,
    /// whatever is read after it.
    pub fn header(self: *Request, name: [*:0]const u8) ?[]const u8 {
        const v = c.wk_request_header(self.raw, name) orelse return null;
        return std.mem.span(v);
    }

    /// Who sent the request, as the node says in `x-wasmkeep-caller`:
    ///
    /// ```zig
    /// if (req.caller() != .front) return wk.reply(403, "forbidden\n", .{});
    /// ```
    ///
    /// Only the node sets that header: it takes away any that a client sends, and
    /// any that an actor sets on a call. A class that is `internal` is not
    /// reached from outside at all.
    pub fn caller(self: *Request) Caller {
        const who = c.wk_get_caller(self.raw);
        return switch (who.from) {
            c.WK_FROM_FRONT => .front,
            c.WK_FROM_ACTOR => .{ .actor = .{
                .tenant = std.mem.span(who.address.tenant),
                .class = std.mem.span(who.address.class_name),
                .name = std.mem.span(who.address.name),
            } },
            else => .outside,
        };
    }

    /// The request's authority: the client's `Host`, or null. Behind a proxy,
    /// the client's only if the proxy passes it. The client chooses it and the
    /// node does not check it: escape it where it goes, and hold it against the
    /// names you serve before you trust it.
    pub fn host(self: *Request) ?[]const u8 {
        return std.mem.span(c.wk_host(self.raw) orelse return null);
    }

    /// `https` when the first `X-Forwarded-Proto` value is `https`, else `http`.
    /// A client can send that header too: the answer is as good as the proxy in
    /// front of the node, which must replace it. Use it to build links and
    /// redirects, never to decide what a request may do.
    pub fn scheme(self: *Request) []const u8 {
        return std.mem.span(c.wk_scheme(self.raw));
    }

    /// Whether the request, received by the front, is a client's WebSocket upgrade,
    /// which the front may `handOff` to an actor (ADR 0027). The node says so; a
    /// client cannot send that header.
    pub fn isWebSocket(self: *Request) bool {
        return c.wk_is_websocket(self.raw);
    }

    /// Whether it is a channel's `sub` (ADR 0050): a request that the node made for
    /// one channel of a channel socket, which the front decides on its own and may
    /// `handOff` to an actor. `isWebSocket` is false for it: hand a `sub` off only
    /// where you mean to.
    pub fn isChannel(self: *Request) bool {
        return c.wk_is_channel(self.raw);
    }

    /// Whether it is a client's handshake for a channel socket (ADR 0050), which the
    /// front may accept with `acceptChannels`.
    pub fn isChannelHandshake(self: *Request) bool {
        return c.wk_is_channel_handshake(self.raw);
    }
};

/// Who sent a request: a client (or anything that the node does not vouch for),
/// the app's front, or another actor of the app, by its address.
pub const Caller = union(enum) { outside, front, actor: Address };

/// The answer for a call that failed just now (it reads `lastErrorKind`): 503 with
/// `Retry-After: 1` for `failed` and `timeout` (busy, overloaded or unreachable,
/// or out of time: trying again may work), 500 for anything else. The body says
/// nothing of the cause: that is for your log, not for the client.
pub fn unavailable() Response {
    return c.wk_unavailable();
}

pub const Response = c.wk_response;

/// The answer that accepts a channel socket (ADR 0050): its `sub`s may name `paths`
/// (one to eight: exact, or a prefix ending in `/*`), and each `sub` shows the front
/// again the handshake's headers named in `keep` (at most eight). Accepting
/// authorizes no actor: each `sub` comes to the front, which decides it. Check the
/// session and the `Origin` here, as for any socket that a browser opens with
/// cookies; a kept cookie must be checked again at each `sub`. A request that is no
/// channel handshake is refused (400). A list that is too long, or no path, is a
/// mistake of the front's: a 500, and the log says which.
pub fn acceptChannels(req: *Request, paths: []const [*:0]const u8, keep: []const [*:0]const u8) Response {
    return c.wk_accept_channels(req.raw, @ptrCast(paths.ptr), paths.len, @ptrCast(keep.ptr), keep.len);
}

/// The answer that hands the client's WebSocket to the actor `class`/`name` (ADR
/// 0027): the node opens the socket on that actor of the app as an inside caller, so
/// the class can be `internal`, and its `wsOpen` gets `path` (starting with `/`, query
/// included). Return it only when `req.isWebSocket()`: to any other request the node
/// passes it on as a plain 426. Check what you must (a token, the name) first: the
/// actor trusts the path when its class is `internal`. If the actor refuses, the
/// client gets a 403 with the actor's error. The strings are copied.
pub fn handOff(class: [*:0]const u8, name: [*:0]const u8, path: [*:0]const u8) Response {
    return c.wk_hand_off(class, name, path);
}

/// A text response, formatted with `std.fmt`.
pub fn reply(status: u16, comptime fmt: []const u8, args: anytype) Response {
    var buf: [4096]u8 = undefined;
    if (std.fmt.bufPrint(&buf, fmt, args)) |text| {
        return c.wk_reply_copy(status, null, text.ptr, text.len);
    } else |_| {
        const text = std.fmt.allocPrint(std.heap.c_allocator, fmt, args) catch
            return c.wk_reply_static(500, null, "out of memory\n", 14);
        defer std.heap.c_allocator.free(text);
        return c.wk_reply_copy(status, null, text.ptr, text.len);
    }
}

/// A response with the given content type; the body is copied.
pub fn replyBytes(status: u16, content_type: ?[*:0]const u8, body: []const u8) Response {
    return c.wk_reply_copy(status, content_type, body.ptr, body.len);
}

/// Adds a header to a response (`etag`, `cache-control`, ...); name and
/// value are copied. A `content-type` takes the place of the response's
/// own. A header the host refuses is left out, and logged.
pub fn setHeader(response: *Response, name: [*:0]const u8, value: []const u8) void {
    c.wk_response_header_n(response, name, value.ptr, value.len);
}

// ------------------------------------------------------- outbound HTTP

/// What `fetch` sends beside the URL. Every field is optional.
pub const FetchOptions = struct {
    /// GET unless given.
    method: ?[*:0]const u8 = null,
    headers: []const c.wk_header = &.{},
    /// Sent with its content-length.
    body: []const u8 = "",
    /// Bounds connecting, the first byte of the response and each gap
    /// between bytes; 0: 10 s.
    timeout_ms: u32 = 0,
    /// Bytes of the response body kept (the rest is dropped unread, and
    /// that is not an error); 0: 16 MiB.
    limit: usize = 0,
};

/// One request of a `fetchAll` batch.
pub const FetchRequest = struct {
    url: [*:0]const u8,
    options: FetchOptions = .{},
};

/// The strings are static. See lastError() or Fetched.err() for the message.
pub const FetchError = struct {
    kind: []const u8,
    sent: []const u8,
};

var fetch_failure: ?FetchError = null;

/// Details of error.Fetch until the next single fetch.
pub fn lastFetchError() ?FetchError {
    return fetch_failure;
}

/// What one request gave: a response, or why there is none (`err`). Call
/// `deinit` when done, in both cases.
pub const Fetched = struct {
    raw: c.wk_http_response,

    /// Whether there is a response (a status, 404 or 500 included).
    pub fn ok(self: *const Fetched) bool {
        return self.raw.ok;
    }

    pub fn status(self: *const Fetched) u16 {
        return self.raw.status;
    }

    pub fn failure(self: *const Fetched) ?FetchError {
        if (self.raw.ok) return null;
        return .{ .kind = std.mem.span(self.raw.kind), .sent = std.mem.span(self.raw.sent) };
    }

    pub fn truncated(self: *const Fetched) bool {
        return self.raw.truncated;
    }

    /// The whole body, or its first `limit` bytes.
    pub fn body(self: *const Fetched) []const u8 {
        return self.raw.body.ptr[0..self.raw.body.len];
    }

    /// The first value of a response header (any case), or null.
    pub fn header(self: *const Fetched, name: [*:0]const u8) ?[]const u8 {
        const v = c.wk_http_header(&self.raw, name) orelse return null;
        return std.mem.span(v);
    }

    /// Why there is no response: `<url>: connection-refused`, or
    /// `<url>: incomplete body: ...` for a body that broke before its end.
    pub fn err(self: *const Fetched) ?[]const u8 {
        const e = self.raw.@"error" orelse return null;
        return std.mem.span(e);
    }

    pub fn deinit(self: *Fetched) void {
        c.wk_http_response_free(&self.raw);
    }
};

fn toRequest(url: [*:0]const u8, o: FetchOptions) c.wk_http_request {
    return .{
        .url = url,
        .method = o.method,
        .headers = o.headers.ptr,
        .header_count = o.headers.len,
        .body = o.body.ptr,
        .body_len = o.body.len,
        .timeout_ms = o.timeout_ms,
        .limit = o.limit,
    };
}

/// Sends a request to `url` (`http://` or `https://`) and waits for its
/// response, as the C SDK's `wk_http_fetch` does. `error.Fetch` when there
/// is none, or when its body breaks before its end: `lastError()` says why.
/// The actor's event waits meanwhile; the host's egress rules apply.
pub fn fetch(url: [*:0]const u8, options: FetchOptions) Error!Fetched {
    var r: Fetched = undefined;
    const request = toRequest(url, options);
    fetch_failure = null;
    if (!c.wk_http_fetch(&request, &r.raw)) {
        fetch_failure = r.failure();
        r.deinit();
        return error.Fetch;
    }
    return r;
}

/// Sends every request at once and waits for all of them: `out[i]` (which
/// must be as long as `requests`) is what `fetch` gives for `requests[i]`,
/// its error kept in `err()`. One failing does not fail the others. The
/// requests are open together; past the host's 16 per actor, the rest
/// start as earlier ones finish. `deinit` each result.
pub fn fetchAll(requests: []const FetchRequest, out: []Fetched) void {
    std.debug.assert(out.len == requests.len);
    if (requests.len == 0) return;
    const alloc = std.heap.c_allocator;
    const raw = alloc.alloc(c.wk_http_request, requests.len) catch @panic("out of memory");
    defer alloc.free(raw);
    const got = alloc.alloc(c.wk_http_response, requests.len) catch @panic("out of memory");
    defer alloc.free(got);
    for (requests, raw) |r, *into| into.* = toRequest(r.url, r.options);
    c.wk_http_fetch_all(raw.ptr, raw.len, got.ptr);
    for (got, out) |g, *into| into.* = .{ .raw = g };
}

// ------------------------------------------------- key-value and queues

/// Key-value storage built from actors (ADR 0015): `wk.kv.Client`. See
/// kv.zig.
pub const kv = @import("kv.zig");

/// The client of a database kept by one actor (ADR 0029); add the C SDK's
/// `wasmkeep_db.c` to the build.
pub const db = @import("db.zig");

/// PostgreSQL (ADR 0032); add the C SDK's `wasmkeep_connect.c` to the build.
pub const pg = @import("pg.zig");

/// MySQL and MariaDB (ADR 0032); add `wasmkeep_connect.c` to the build.
pub const mysql = @import("mysql.zig");

/// Redis and Valkey (ADR 0032); add `wasmkeep_connect.c` to the build.
pub const redis = @import("redis.zig");

/// NATS (ADR 0032); add `wasmkeep_connect.c` to the build.
pub const webhook = @import("webhook.zig");
pub const nats = @import("nats.zig");
pub const s3 = @import("s3.zig");

/// Files (ADR 0030).
pub const blobs = @import("blobs.zig");

/// Queues with at-least-once delivery (ADR 0015): `wk.queue.Client` and
/// `wk.queue.handleDelivery`. See queue.zig.
pub const queue = @import("queue.zig");

// ----------------------------------------------------------- workflows

/// Durable workflows (ADR 0019), the client side: `wk.workflow.Client`
/// starts, queries, signals and cancels instances of a workflow class. See
/// workflow.zig.
pub const workflow = @import("workflow.zig");

// ---------------------------------------------------- scaling patterns

/// A directory actor's map (ADR 0040) and a key's point:
/// `wk.directory.Client`, `wk.directory.point`. See directory.zig.
pub const directory = @import("directory.zig");

/// An aggregation tree's client (ADR 0047): `wk.aggregate.Client`. See
/// aggregate.zig.
pub const aggregate = @import("aggregate.zig");

/// A sharded map's admin (ADR 0049): `wk.shard.Admin`; its key-value
/// calls are `wk.kv.MapClient`. See shard.zig.
pub const shard = @import("shard.zig");

/// A big room's client (ADR 0040): `wk.room.Client`. See room.zig.
pub const room = @import("room.zig");

// --------------------------------------------------------------- hooks

fn failed(err: anyerror) void {
    c.wk_fail(@errorName(err).ptr);
}

/// The caller only learns that the actor failed: the error, and what the SDK
/// last said if it is one of its own, go to the log.
fn logFailure(err: anyerror) void {
    switch (err) {
        error.Sql, error.Call, error.Body, error.TooLarge, error.Fetch => std.debug.print("{s}: {s}\n", .{ @errorName(err), lastError() }),
        else => std.debug.print("{s}\n", .{@errorName(err)}),
    }
}

fn ReturnType(comptime f: anytype) type {
    return @typeInfo(@TypeOf(f)).@"fn".return_type.?;
}

fn isErrorUnion(comptime T: type) bool {
    return @typeInfo(T) == .error_union;
}

/// `T.fetch` as the C SDK calls it; an error that it returns is a 500 which says
/// `failure`.
fn exportFetch(comptime T: type, comptime failure: []const u8) void {
    const S = struct {
        fn hook(raw: [*c]c.wk_request) callconv(.c) Response {
            var req = Request{
                .raw = raw,
                .method = std.mem.span(raw.*.method),
                .path = std.mem.span(raw.*.path),
            };
            if (comptime isErrorUnion(ReturnType(T.fetch))) {
                return T.fetch(&req) catch |e| {
                    logFailure(e);
                    return reply(500, failure, .{});
                };
            }
            return T.fetch(&req);
        }
    };
    @export(&S.hook, .{ .name = "wk_fetch" });
}

/// Exports `T`'s `pub fn fetch(req: *wk.Request) wk.Response` (or `!wk.Response`) as
/// an app's front (ADR 0023): its stateless component, which gets every request
/// outside `/actor/` and `/_wasmkeep/`, and calls the app's actors as an inside
/// caller, so that their classes can be `internal`.
///
/// ```zig
/// pub fn fetch(req: *wk.Request) !wk.Response {
///     _ = req;
///     var r = wk.call("todos/alice", "GET", "/", "") catch return wk.unavailable();
///     defer r.deinit();
///     return wk.reply(200, "{s}", .{r.body()});
/// }
///
/// comptime {
///     wk.front(@This());
/// }
/// ```
///
/// It is built for the front's world (examples/zig-todo-front/build.sh). Each request
/// gets a new instance: a front has no storage, alarms or WebSockets of its own, and
/// one that uses them does not compile. An error is a 500 which says nothing of it,
/// and is in the log.
pub fn front(comptime T: type) void {
    if (comptime c.WK_IS_FRONT == 0) @compileError("a front is built with -DWK_FRONT, for the front's world: see examples/zig-todo-front/build.sh");
    // The node's own words, as for a front that stopped.
    exportFetch(T, "internal server error\n");
}

/// Exports the hooks `T` declares (the others keep their defaults):
///
/// - `pub fn init() void` (or `!void`): once per component version, before
///   any other event; create or migrate tables here.
/// - `pub fn fetch(req: *wk.Request) wk.Response` (or `!wk.Response`).
/// - `pub fn alarm() void` (or `!void`): the alarm fired.
/// - `pub fn wsOpen(conn: u64, path: []const u8) bool`: false refuses it.
///   Without it, connections are accepted when `wsMessage` is declared, and
///   refused otherwise.
/// - `pub fn wsMessage(conn: u64, data: []const u8, binary: bool) void`.
/// - `pub fn wsClose(conn: u64, code: u16, reason: []const u8) void`.
pub fn actor(comptime T: type) void {
    if (@hasDecl(T, "init")) {
        const S = struct {
            fn hook() callconv(.c) void {
                if (comptime isErrorUnion(ReturnType(T.init))) T.init() catch |e| failed(e) else T.init();
            }
        };
        @export(&S.hook, .{ .name = "wk_init" });
    }
    if (@hasDecl(T, "alarm")) {
        const S = struct {
            fn hook() callconv(.c) void {
                if (comptime isErrorUnion(ReturnType(T.alarm))) T.alarm() catch |e| failed(e) else T.alarm();
            }
        };
        @export(&S.hook, .{ .name = "wk_alarm" });
    }
    if (@hasDecl(T, "fetch")) exportFetch(T, "actor error\n");
    if (@hasDecl(T, "wsOpen")) {
        const S = struct {
            fn hook(conn: u64, path: [*c]const u8) callconv(.c) bool {
                return T.wsOpen(conn, std.mem.span(path));
            }
        };
        @export(&S.hook, .{ .name = "wk_ws_open" });
    }
    if (@hasDecl(T, "wsMessage")) {
        const S = struct {
            fn hook(conn: u64, data: c.wk_bytes, binary: bool) callconv(.c) void {
                T.wsMessage(conn, data.ptr[0..data.len], binary);
            }
        };
        @export(&S.hook, .{ .name = "wk_ws_message" });
    }
    if (@hasDecl(T, "wsClose")) {
        const S = struct {
            fn hook(conn: u64, code: u16, reason: [*c]const u8) callconv(.c) void {
                T.wsClose(conn, code, std.mem.span(reason));
            }
        };
        @export(&S.hook, .{ .name = "wk_ws_close" });
    }
}

pub const StreamError = struct {
    kind: []const u8,
    sent: []const u8,
    bytes_read: u32,
};

var stream_failure: ?StreamError = null;

pub fn lastStreamError() ?StreamError {
    return stream_failure;
}

pub const ServerEvent = struct {
    event: []const u8,
    data: []const u8,
    id: []const u8,
    retry: ?u32,
};

/// The slices stay valid until the next batch or deinit.
pub const EventBatch = struct {
    items: []const c.wk_server_event,

    pub fn next(self: *EventBatch) ?ServerEvent {
        if (self.items.len == 0) return null;
        const e = self.items[0];
        self.items = self.items[1..];
        return .{
            .event = e.event.ptr[0..e.event.len],
            .data = e.data.ptr[0..e.data.len],
            .id = e.id.ptr[0..e.id.len],
            .retry = if (e.has_retry) e.retry else null,
        };
    }
};

/// Call deinit even after a failed read. Null means EOF.
pub const Answer = struct {
    raw: c.wk_http_stream,

    fn failed(self: *Answer) Error {
        stream_failure = .{
            .kind = std.mem.span(self.raw.kind),
            .sent = std.mem.span(self.raw.sent),
            .bytes_read = self.raw.bytes_read,
        };
        return error.Fetch;
    }

    pub fn status(self: *const Answer) u16 {
        return self.raw.head.status;
    }

    pub fn headers(self: *const Answer) []const c.wk_header {
        return self.raw.head.headers[0..self.raw.head.header_count];
    }

    pub fn header(self: *const Answer, name: [*:0]const u8) ?[]const u8 {
        return std.mem.span(c.wk_http_header(&self.raw.head, name) orelse return null);
    }

    pub fn read(self: *Answer) Error!?[]const u8 {
        if (!c.wk_http_read(&self.raw)) return self.failed();
        if (self.raw.done) return null;
        return self.raw.bytes.ptr[0..self.raw.bytes.len];
    }

    pub fn events(self: *Answer) Error!?EventBatch {
        if (!c.wk_http_events(&self.raw)) return self.failed();
        if (self.raw.done) return null;
        return .{ .items = self.raw.events[0..self.raw.count] };
    }

    pub fn close(self: *Answer) void {
        c.wk_http_close(&self.raw);
    }

    pub fn deinit(self: *Answer) void {
        c.wk_http_stream_free(&self.raw);
    }
};

/// Wait for the response head. See lastStreamError on error.Fetch.
pub fn open(url: [*:0]const u8, options: FetchOptions) Error!Answer {
    const request = toRequest(url, options);
    var answer: Answer = undefined;
    stream_failure = null;
    if (!c.wk_http_open(&request, &answer.raw)) {
        defer answer.deinit();
        return answer.failed();
    }
    return answer;
}

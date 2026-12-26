//! The behaviour script's routes (/sdk/...): what every SDK must answer
//! alike. crates/wasmkeep-server/tests/languages.rs holds the answers; the
//! guests of the other languages have the same routes.
const std = @import("std");
const wk = @import("wasmkeep");

const Response = wk.Response;
extern "c" fn arc4random() u32;

/// Why the last send failed.
fn why() []const u8 {
    const kind = wk.lastErrorKind();
    return if (std.mem.eql(u8, kind, "unknown-connection")) "gone" else kind;
}

pub fn init() !void {
    _ = try wk.exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)", .{});
}

pub fn alarm() !void {
    _ = try wk.exec("INSERT OR REPLACE INTO t VALUES ('fired', 1)", .{});
}

const frame: [65536]u8 = @splat(0);

/// Sends to a client that does not read, until a send fails: /sdk/why says
/// why it did.
pub fn fill(conn: u64) void {
    for (0..4096) |_| {
        if (!wk.sendBinary(conn, &frame)) {
            _ = wk.exec("INSERT OR REPLACE INTO t VALUES ('why', ?)", .{why()}) catch @panic("not kept");
            return;
        }
    }
}

fn values() !Response {
    const said = "d\u{e9}j\u{e0} vu, plus long que vingt-trois octets";
    var r = try wk.query("SELECT ?, ?, ?, ?, ?", .{
        null, @as(i64, -9007199254740993), 1.5, said, wk.Blob{ .bytes = &.{ 0, 255, 7 } },
    });
    defer r.deinit();
    const blob = r.text(0, 4);
    return wk.reply(200, "{d} {d} {} {d} {d} {s} {d}:{d}", .{
        r.len(),       r.raw.columns, r.get(0, 0).type == wk.c.WK_NULL, r.int(0, 1), r.real(0, 2),
        r.text(0, 3), blob.len,      blob[1],
    });
}

/// `ran`, or the last error as `kind: message`.
fn saidOf(buf: []u8, ran: wk.Error!void) []const u8 {
    ran catch return std.fmt.bufPrint(buf, "{s}: {s}", .{ wk.lastErrorKind(), wk.lastError() }) catch "too long";
    return "ran";
}

fn keep() !void {
    _ = try wk.exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')", .{});
}

/// A flush after a write, one inside a transaction, then a write that no
/// flush covers.
fn flush() !Response {
    var bufs: [2][256]u8 = undefined;
    try keep();
    const flushed = saidOf(&bufs[0], wk.flush());
    _ = try wk.exec("BEGIN", .{});
    const inside = saidOf(&bufs[1], wk.flush());
    _ = try wk.exec("ROLLBACK", .{});
    try keep();
    return wk.reply(200, "{s} | {s}", .{ flushed, inside });
}

/// A durable delete inside a transaction, one outside, then a statement.
fn deleteDurable() !Response {
    var bufs: [3][256]u8 = undefined;
    _ = try wk.exec("BEGIN", .{});
    const inside = saidOf(&bufs[0], wk.deleteSelfDurable());
    _ = try wk.exec("ROLLBACK", .{});
    const deleted = saidOf(&bufs[1], wk.deleteSelfDurable());
    const after = saidOf(&bufs[2], if (wk.exec("SELECT 1", .{})) |_| {} else |e| e);
    return wk.reply(200, "{s} | {s} | {s}", .{ inside, deleted, after });
}

fn tx() !Response {
    const count = "SELECT count(*) FROM t WHERE k = 'tx'";
    _ = try wk.exec("BEGIN", .{});
    _ = try wk.exec("INSERT INTO t VALUES ('tx', 1)", .{});
    _ = try wk.exec("ROLLBACK", .{});
    const rolled_back = try wk.queryInt(count, .{});
    _ = try wk.exec("BEGIN", .{});
    _ = try wk.exec("INSERT INTO t VALUES ('tx', 1)", .{});
    const inside = if (wk.execDurable("INSERT INTO t VALUES ('tx2', 1)", .{})) |_| "taken" else |_| wk.lastErrorKind();
    _ = try wk.execDurable("COMMIT", .{});
    return wk.reply(200, "{d} {s} {d}", .{ rolled_back, inside, try wk.queryInt(count, .{}) });
}

fn intText(buf: []u8, sql: [*:0]const u8) []const u8 {
    const n = wk.queryInt(sql, .{}) catch return "error";
    return std.fmt.bufPrint(buf, "{d}", .{n}) catch unreachable;
}

fn valueOf(store: *const wk.kv.Client, key: []const u8, buf: []u8) ![]const u8 {
    var e = try store.get(key) orelse return "none";
    defer e.deinit();
    return std.fmt.bufPrint(buf, "{s}", .{e.value});
}

fn ttl() !Response {
    const store = wk.kv.Client.init("kv", 1);
    _ = try store.putWith("at-once", "v", .{ .ttl_ms = 0 });
    _ = try store.put("kept", "v");
    var a: [32]u8 = undefined;
    var b: [32]u8 = undefined;
    return wk.reply(200, "{s} {s}", .{ try valueOf(&store, "at-once", &a), try valueOf(&store, "kept", &b) });
}

/// A copy of the last error's text: the next failure replaces it.
fn kept(buf: []u8) []const u8 {
    return std.fmt.bufPrint(buf, "{s}", .{wk.kv.lastError()}) catch unreachable;
}

fn texts() !Response {
    const store = wk.kv.Client.init("kv", 1);
    const nowhere = wk.kv.Client.init("nowhere", 1);
    const long: [1025]u8 = @splat('k');
    var bufs: [3][512]u8 = undefined;
    _ = try store.put("taken", "v");
    if (store.compareAndSet("taken", null, "w")) |_| return error.Taken else |_| {}
    const taken = kept(&bufs[0]);
    if (store.get(&long)) |_| return error.Taken else |_| {}
    const too_long = kept(&bufs[1]);
    if (nowhere.get("k")) |_| return error.Taken else |_| {}
    return wk.reply(200, "{s} | {s} | {s}", .{ taken, too_long, kept(&bufs[2]) });
}

/// The header `x-twice` of this request, of an actor's answer and of a
/// server's: each has it twice. (An answer's headers are the C SDK's.)
fn first(req: *wk.Request, url: [*:0]const u8) !Response {
    var called = try wk.call("counter/other", "GET", "/sdk/twice", "");
    defer called.deinit();
    var name: wk.c.wk_bytes = undefined;
    var value: wk.c.wk_bytes = undefined;
    var i: usize = 0;
    while (wk.c.wk_call_response_header(&called.raw, i, &name, &value)) : (i += 1) {
        if (std.mem.eql(u8, name.ptr[0..name.len], "x-twice")) break;
    }
    var got = try wk.fetch(url, .{});
    defer got.deinit();
    return wk.reply(200, "{s} {s} {s}", .{
        req.header("x-twice").?, value.ptr[0..value.len], got.header("x-twice").?,
    });
}

fn zero(url: [*:0]const u8) Response {
    var got = wk.fetch(url, .{ .timeout_ms = 0, .limit = 0 }) catch return wk.reply(200, "error: {s}", .{wk.lastError()});
    defer got.deinit();
    return wk.reply(200, "{d}:{s}", .{ got.status(), got.body() });
}

/// Answers `route` (the path after /sdk/); `url` is the query's.
pub fn serve(req: *wk.Request, route: []const u8, url: [*:0]const u8) !Response {
    const Route = enum {
        values, syntax, durable, tx, int, keep, delete, flush, @"delete-durable", who, random, env, many, alarm, fired,
        caller, called, unavailable, @"header-values",
        fails, ttl, @"many-calls", texts, gone, why, zero, first, twice, type, @"bad-header", echo,
    };
    var ok = wk.reply(200, "ok", .{});
    switch (std.meta.stringToEnum(Route, route) orelse return wk.reply(404, "no such route\n", .{})) {
        .values => return values(),
        .syntax => {
            const failed = if (wk.exec("NOT SQL", .{})) |_| "ran" else |_| wk.lastErrorKind();
            return wk.reply(200, "{s}", .{failed});
        },
        .durable => {
            const n = try wk.execDurable("INSERT INTO t VALUES ('durable', ?)", .{1});
            const began = if (wk.execDurable("BEGIN", .{})) |_| "began" else |_| "refused";
            return wk.reply(200, "{d} {s}", .{ n, began });
        },
        .tx => return tx(),
        .int => {
            var bufs: [3][32]u8 = undefined;
            const one = intText(&bufs[0], "SELECT 7");
            const failed = intText(&bufs[1], "NOT SQL");
            return wk.reply(200, "{s} {s} {s}", .{ one, failed, intText(&bufs[2], "SELECT 1 WHERE 0") });
        },
        .keep => {
            try keep();
            return wk.reply(200, "{d}", .{try wk.queryInt("SELECT count(*) FROM t WHERE v = 'kept'", .{})});
        },
        .delete => {
            wk.deleteSelf();
            return wk.reply(200, "deleted", .{});
        },
        .flush => return flush(),
        .@"delete-durable" => return deleteDurable(),
        .who => {
            const a = wk.selfAddress();
            return wk.reply(200, "{s}/{s}/{s}", .{ a.tenant, a.class, a.name });
        },
        // Another instance draws others (`rand` of C is the same everywhere).
        .random => return wk.reply(200, "{d}-{d}", .{ arc4random(), arc4random() }),
        .env => return wk.reply(200, "{s}", .{wk.env("NOT_SET") orelse "none"}),
        .many => {
            const kilobyte: [1000]u8 = @splat(1);
            var sum: i64 = 0;
            for (0..2000) |_| sum += try wk.queryInt("SELECT length(?)", .{wk.Blob{ .bytes = &kilobyte }});
            return wk.reply(200, "{d}", .{sum});
        },
        .alarm => {
            wk.setAlarm(wk.nowMs() + 50);
            return wk.reply(200, "{}", .{wk.getAlarm() != null});
        },
        .fired => return wk.reply(200, "{d}", .{try wk.queryInt("SELECT count(*) FROM t WHERE k = 'fired'", .{})}),
        .fails => {
            _ = try wk.exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)", .{});
            return ok;
        },
        .@"many-calls" => {
            var got: [3]wk.CallResult = undefined;
            wk.callMany(&.{
                .{ .address = "counter/other", .path = "/sdk/twice" },
                .{ .address = "nowhere/x", .path = "/sdk/twice" },
                .{ .address = "counter/a", .path = "/sdk/twice" },
            }, &got);
            defer for (&got) |*r| r.deinit();
            var bufs: [3][16]u8 = undefined;
            var answers: [3][]const u8 = undefined;
            for (&got, &bufs, &answers) |*r, *buf, *s| {
                s.* = r.errorKind() orelse std.fmt.bufPrint(buf, "{d}", .{r.status()}) catch unreachable;
            }
            return wk.reply(200, "{s} {s} {s}", .{ answers[0], answers[1], answers[2] });
        },
        .ttl => return ttl(),
        .texts => return texts(),
        .gone => return wk.reply(200, "{s}", .{if (wk.send(999999, "x")) "sent" else why()}),
        .why => {
            var r = try wk.query("SELECT v FROM t WHERE k = 'why'", .{});
            defer r.deinit();
            return wk.reply(200, "{s}", .{if (r.len() > 0) r.text(0, 0) else "nothing"});
        },
        .caller => {
            const host = req.host().?;
            const scheme = req.scheme();
            return switch (req.caller()) {
                .actor => |a| wk.reply(200, "actor {s}/{s}/{s} {s} {s}", .{ a.tenant, a.class, a.name, host, scheme }),
                else => |who| wk.reply(200, "{s} {s} {s}", .{ @tagName(who), host, scheme }),
            };
        },
        // A header read first, and used after the others were.
        .@"header-values" => {
            const one = req.header("x-one").?;
            const two = req.header("x-two").?;
            const who = req.caller();
            const scheme = req.scheme();
            return wk.reply(200, "{s} {s} {s} {s}", .{ one, two, scheme, @tagName(who) });
        },
        // What another actor reads of this one, which gives itself out as the front.
        .called => {
            const forged = [_]wk.c.wk_header{.{ .name = "x-wasmkeep-caller", .value = "default/_front/main" }};
            var r = [_]wk.CallResult{undefined};
            wk.callMany(&.{.{ .address = "counter/other", .path = "/sdk/caller", .headers = &forged }}, &r);
            defer r[0].deinit();
            return wk.reply(200, "{s}", .{r[0].body()});
        },
        .unavailable => {
            if (wk.call("nowhere/x", "GET", "/", "")) |_| return error.Taken else |_| {}
            return wk.unavailable();
        },
        .zero => return zero(url),
        .first => return first(req, url),
        .twice => {
            wk.setHeader(&ok, "x-twice", "one");
            wk.setHeader(&ok, "x-twice", "two");
            return ok;
        },
        .type => {
            wk.setHeader(&ok, "content-type", "a/b");
            return ok;
        },
        .@"bad-header" => {
            wk.setHeader(&ok, "x-good", "1");
            wk.setHeader(&ok, "bad name", "2");
            wk.setHeader(&ok, "x-bad", "a\nb");
            wk.setHeader(&ok, "x-after", "3");
            return ok;
        },
        .echo => {
            const kind = wk.c.wk_request_header(req.raw, "content-type");
            var out = wk.replyBytes(201, kind, try req.readBody());
            wk.setHeader(&out, "x-method", req.method);
            return out;
        },
    }
}

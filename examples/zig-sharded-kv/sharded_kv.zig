// A sharded key-value store and a page-view tree, with the app in Zig: an
// HTTP API over the Zig SDK's pattern callers (`wk.kv.MapClient`,
// `wk.shard.Admin`, `wk.shard.Operator`, `wk.aggregate.Client`), against the Rust
// classes (`kv`, `directory` and `operator` of examples/sharded-kv, `leaf` and `sum` of an
// aggregation tree). The routes are those of examples/c-sharded-kv; see its
// README. crates/wasmkeep-server/tests/patterns_langs.rs runs it, as it runs
// the Go and C fronts.
const std = @import("std");
const wk = @import("wasmkeep");

var users: wk.kv.MapClient = undefined;
var ready = false;
const admin = wk.shard.Admin.init("kv", "users");
const operator = wk.shard.Operator.init("kv", "users");
const views = wk.aggregate.Client.init("views").routeDirectory();

/// The answer, built up: it grows to what the answer needs (a listing of
/// 1,000 keys of 1,024 bytes is about a megabyte), never cut short. A
/// failed allocation traps, as the C SDK's does.
const gpa = std.heap.c_allocator;
var out: std.ArrayList(u8) = .empty;

fn put(bytes: []const u8) void {
    out.appendSlice(gpa, bytes) catch @trap();
}

fn param(query: []const u8, name: []const u8) ?u64 {
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |pair| {
        if (pair.len > name.len and std.mem.startsWith(u8, pair, name) and pair[name.len] == '=')
            return std.fmt.parseInt(u64, pair[name.len + 1 ..], 10) catch null;
    }
    return null;
}

fn kvFailed(err: wk.kv.Error) wk.Response {
    return switch (err) {
        error.Conflict => wk.reply(409, "conflict\n", .{}),
        error.Closed => wk.reply(503, "closed\n", .{}),
        error.KeyTooLong => wk.reply(414, "key longer than {d} bytes\n", .{wk.kv.max_key_len}),
        else => wk.reply(502, "{s}\n", .{wk.kv.lastError()}),
    };
}

fn kvRoute(req: *wk.Request, key: []const u8) !wk.Response {
    if (std.mem.eql(u8, req.method, "PUT")) {
        const v = users.put(key, try req.readBody()) catch |e| return kvFailed(e);
        return wk.reply(200, "{d}\n", .{v});
    }
    if (std.mem.eql(u8, req.method, "GET")) {
        var e = (users.get(key) catch |err| return kvFailed(err)) orelse return wk.reply(404, "no such key\n", .{});
        defer e.deinit();
        return wk.replyBytes(200, "text/plain", e.value);
    }
    if (std.mem.eql(u8, req.method, "DELETE")) {
        const removed = users.delete(key) catch |e| return kvFailed(e);
        return wk.reply(200, "{d}\n", .{@intFromBool(removed)});
    }
    return wk.reply(405, "use GET, PUT or DELETE\n", .{});
}

fn adminFailed() wk.Response {
    return wk.reply(502, "{s}\n", .{wk.shard.lastError()});
}

fn putHex(name: []const u8, bytes: []const u8) void {
    if (bytes.len == 0) return;
    put(name);
    for (bytes) |b| {
        var two: [2]u8 = undefined;
        put(std.fmt.bufPrint(&two, "{x:0>2}", .{b}) catch unreachable);
    }
    put("\n");
}

fn answerReply(a: *wk.shard.Answer) wk.Response {
    defer a.deinit();
    for (0..a.len()) |i| {
        put(a.line(i).text);
        put("\n");
    }
    // newer: rows that the map would leave behind. Export and compare them first.
    for ([_][]const [*c]const u8{ a.newer(), a.advice() }) |texts| {
        for (texts) |t| {
            put(std.mem.span(t));
            put("\n");
        }
    }
    putHex("accept: ", a.accept());
    if (a.again().len > 0) {
        put(a.waits());
        put("\n");
        putHex("again: ", a.again());
    }
    put(if (a.clean()) "clean\n" else "not clean\n");
    return wk.replyBytes(if (a.clean()) 200 else 409, "text/plain", out.items);
}

/// Checks and repairs the map after a restore.
fn operate(repair: bool, query: []const u8, body: []const u8) wk.Response {
    const highest = param(query, "highest");
    if (!repair) {
        var a = operator.check(highest) catch return adminFailed();
        return answerReply(&a);
    }
    if (highest == null) return wk.reply(400, "repair needs highest\n", .{});
    const more = if (std.mem.indexOf(u8, query, "again=")) |i| query[i + 6 ..] else "";
    const hex = std.mem.trim(u8, body, " \n");
    const accept = gpa.alloc(u8, hex.len / 2) catch return wk.reply(500, "no memory\n", .{});
    defer gpa.free(accept);
    const again = gpa.alloc(u8, more.len / 2) catch return wk.reply(500, "no memory\n", .{});
    defer gpa.free(again);
    _ = std.fmt.hexToBytes(accept, hex) catch return wk.reply(400, "not what a repair gave\n", .{});
    _ = std.fmt.hexToBytes(again, more) catch return wk.reply(400, "not what a repair gave\n", .{});
    var a = operator.repair(highest.?, accept, again) catch return adminFailed();
    return answerReply(&a);
}

fn adminRoute(op: []const u8, query: []const u8) wk.Response {
    const lo = param(query, "lo") orelse 0;
    const at = param(query, "at") orelse 0;
    if (std.mem.eql(u8, op, "setup")) {
        const have = admin.setup(param(query, "n") orelse 0) catch return adminFailed();
        return wk.reply(200, "{d}\n", .{have});
    } else if (std.mem.eql(u8, op, "split")) {
        const o = admin.split(lo, at) catch return adminFailed();
        return wk.reply(200, "{d}\n", .{o});
    } else if (std.mem.eql(u8, op, "merge")) {
        const o = admin.merge(lo, std.mem.indexOf(u8, query, "keep=right") != null) catch return adminFailed();
        return wk.reply(200, "{d}\n", .{o});
    } else if (std.mem.eql(u8, op, "move")) {
        admin.moveBoundary(lo, at) catch return adminFailed();
        return wk.reply(200, "ok\n", .{});
    } else if (std.mem.eql(u8, op, "cancel")) {
        const any = admin.cancel(param(query, "op") orelse 0) catch return adminFailed();
        return wk.reply(200, "{}\n", .{any});
    } else if (std.mem.eql(u8, op, "status")) {
        var s = admin.status() catch return adminFailed();
        defer s.deinit();
        var line: [512]u8 = undefined;
        if (s.raw.keeper.has_current) {
            put(std.fmt.bufPrint(&line, "busy {d}\n", .{s.raw.keeper.current.op}) catch unreachable);
        } else {
            put(std.fmt.bufPrint(&line, "idle {d}\n", .{s.raw.shard_count}) catch unreachable);
        }
        for (s.raw.shards[0..s.raw.shard_count]) |sh| {
            const name = std.mem.sliceTo(sh.shard, 0);
            if (sh.has_size) {
                put(std.fmt.bufPrint(&line, "{s} {d}\n", .{ name, sh.rows }) catch unreachable);
            } else {
                put(std.fmt.bufPrint(&line, "{s} -\n", .{name}) catch unreachable);
            }
        }
        return wk.replyBytes(200, "text/plain", out.items);
    }
    return wk.reply(404, "not found\n", .{});
}

pub fn fetch(req: *wk.Request) !wk.Response {
    if (!ready) {
        users = wk.kv.MapClient.init("kv", "users");
        users.routeShape(2);
        ready = true;
    }
    out.clearRetainingCapacity();
    const q = std.mem.indexOfScalar(u8, req.path, '?');
    const path = if (q) |i| req.path[0..i] else req.path;
    const query = if (q) |i| req.path[i + 1 ..] else "";
    const get = std.mem.eql(u8, req.method, "GET");
    const post = std.mem.eql(u8, req.method, "POST");
    if (std.mem.startsWith(u8, path, "/kv/")) return kvRoute(req, path[4..]);
    if (std.mem.eql(u8, path, "/kv") and get) {
        const prefix = if (std.mem.startsWith(u8, query, "prefix=")) query[7..] else query;
        var keys = users.list(prefix, null, 1000) catch |e| return kvFailed(e);
        defer keys.deinit();
        for (0..keys.len()) |i| {
            put(keys.at(i));
            put("\n");
        }
        return wk.replyBytes(200, "text/plain", out.items);
    }
    if (std.mem.startsWith(u8, path, "/admin/")) {
        const op = path[7..];
        const repair = std.mem.eql(u8, op, "repair");
        if (repair or std.mem.eql(u8, op, "check")) return operate(repair, query, try req.readBody());
        return adminRoute(op, query);
    }
    if (std.mem.startsWith(u8, path, "/hit/") and post) {
        var series: [160]u8 = undefined;
        const text = std.fmt.bufPrint(series[0 .. series.len - 1], "page:{s}", .{path[5..]}) catch
            return wk.reply(400, "page too long\n", .{});
        series[text.len] = 0;
        const page: [:0]const u8 = series[0..text.len :0];
        const key = req.header("x-key") orelse "";
        views.add(key, &.{ .{ .series = "total", .amount = 1 }, .{ .series = page.ptr, .amount = 1 } }) catch
            return wk.reply(502, "{s}\n", .{wk.aggregate.lastError()});
        return wk.reply(200, "ok\n", .{});
    }
    if (std.mem.eql(u8, path, "/tree/setup") and post) {
        const n: u32 = @intCast(@min(param(query, "n") orelse 0, std.math.maxInt(u32)));
        views.setup(n) catch return wk.reply(502, "{s}\n", .{wk.aggregate.lastError()});
        return wk.reply(200, "ok\n", .{});
    }
    if (std.mem.eql(u8, path, "/tree/read")) {
        var totals: [2]wk.aggregate.Total = undefined;
        views.read(&.{ "total", "page:a" }, &totals) catch return wk.reply(502, "{s}\n", .{wk.aggregate.lastError()});
        const a = if (totals[0]) |t| t.count else 0;
        const b = if (totals[1]) |t| t.count else 0;
        return wk.reply(200, "{d} {d}\n", .{ a, b });
    }
    return wk.reply(404, "not found\n", .{});
}

comptime {
    wk.actor(@This());
}

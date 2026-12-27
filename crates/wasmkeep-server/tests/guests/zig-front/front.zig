//! A front written with the Zig SDK, for the script that every SDK's front must answer
//! alike: crates/wasmkeep-server/tests/front_langs.rs says what each route is asked, and
//! holds the answers. Rust has the same routes (../sdk-front).
const std = @import("std");
const wk = @import("wasmkeep");
extern "c" fn arc4random() u32;

/// One request, one instance: what it allocates goes with it.
var memory: [1 << 18]u8 = undefined;
var fixed = std.heap.FixedBufferAllocator.init(&memory);

fn print(comptime fmt: []const u8, args: anytype) ![:0]u8 {
    return std.fmt.allocPrintSentinel(fixed.allocator(), fmt, args, 0);
}

fn param(query: []const u8, name: []const u8) ?[]const u8 {
    var pairs = std.mem.splitScalar(u8, query, '&');
    while (pairs.next()) |p| {
        if (p.len > name.len and std.mem.startsWith(u8, p, name) and p[name.len] == '=') return p[name.len + 1 ..];
    }
    return null;
}

fn decoded(s: []const u8) ![:0]u8 {
    const out = try fixed.allocator().dupe(u8, s);
    return fixed.allocator().dupeSentinel(u8, std.Uri.percentDecodeInPlace(out), 0);
}

fn is(a: []const u8, b: []const u8) bool {
    return std.mem.eql(u8, a, b);
}

fn trimmed(s: []const u8) []const u8 {
    return std.mem.trimEnd(u8, s, "\n");
}

fn text(s: []const u8) wk.Response {
    return wk.replyBytes(200, null, s);
}

fn call(query: []const u8) !wk.Response {
    const path = try decoded(param(query, "path") orelse "/");
    var r = wk.call(try decoded(param(query, "to") orelse ""), "GET", path, "") catch return text(wk.lastErrorKind());
    defer r.deinit();
    return wk.reply(200, "{d}:{s}", .{ r.status(), trimmed(r.body()) });
}

fn calls() !wk.Response {
    const asked = [_]wk.CallEntry{
        .{ .address = "t/one", .path = "/opened" },       .{ .address = "nowhere/x", .path = "/opened" },
        .{ .address = "_front/main", .path = "/opened" }, .{ .address = "t/two", .path = "/opened" },
    };
    var got: [asked.len]wk.CallResult = undefined;
    wk.callMany(&asked, &got);
    var said: []const u8 = "";
    for (&got, 0..) |*r, i| {
        const between: []const u8 = if (i == 0) "" else " | ";
        said = if (r.errorKind()) |kind|
            try print("{s}{s}{s}", .{ said, between, kind })
        else
            try print("{s}{s}{d}:{s}", .{ said, between, r.status(), trimmed(r.body()) });
        r.deinit();
    }
    return text(said);
}

fn fetched(query: []const u8) !wk.Response {
    var r = wk.fetch(try decoded(param(query, "url") orelse ""), .{}) catch return text(wk.lastError());
    defer r.deinit();
    return wk.reply(200, "{d}:{s} {s}", .{ r.status(), r.body(), r.header("x-twice") orelse "none" });
}

/// A key-value store: a version, what was put, a condition that does not hold, the keys.
fn stores() !wk.Response {
    const store = wk.kv.Client.init("kv", 2);
    const version = store.put("a", "one") catch return text(wk.kv.lastError());
    var got = (store.get("a") catch return text(wk.kv.lastError())).?;
    defer got.deinit();
    var stale: []const u8 = "ran";
    if (store.compareAndSet("a", version + 7, "two")) |_| {} else |_| stale = try print("{s}", .{wk.kv.lastError()});
    var keys = store.list("", null, 10) catch return text(wk.kv.lastError());
    defer keys.deinit();
    return wk.reply(200, "{d} {s} | {s} | {d}", .{ version, got.value, stale, keys.len() });
}

fn mapped() wk.Response {
    var map = wk.kv.MapClient.init("kv", "nowhere");
    defer map.deinit();
    _ = map.get("a") catch return text(wk.kv.lastError());
    return text("ran");
}

/// A database whose schema the client brings: an integer that a float does not hold, a
/// blob, and a statement that fails.
fn database() !wk.Response {
    const main = wk.db.Client.init("db/main").migrations(&.{"CREATE TABLE front (n INTEGER UNIQUE, r REAL, b BLOB)"});
    const add = "INSERT INTO front VALUES (?, ?, ?)";
    const big: i64 = 9007199254740993;
    const n = main.exec(add, .{ big, 0.5, wk.Blob{ .bytes = "ab" } }) catch return text(wk.db.lastError());
    var again: []const u8 = "ran";
    if (main.exec(add, .{ big, 0.5, null })) |_| {} else |_| again = try print("{s}", .{wk.db.lastError()});
    var rows = main.query("SELECT CAST(n AS TEXT), r * 2, length(b) FROM front", .{}) catch return text(wk.db.lastError());
    defer rows.deinit();
    return wk.reply(200, "{d} {s} {d} {d} | {s}", .{ n, rows.text(0, 0), rows.real(0, 1), rows.int(0, 2), again });
}

/// What a map's directory and its keeper say of a map that is not there.
fn noMap() !wk.Response {
    if (wk.directory.Client.init("directory/none").entries()) |_| return text("ran") else |_| {}
    const admin = wk.shard.Admin.init("kv", "none");
    if (admin.summary()) |_| return text("ran") else |_| {}
    return wk.reply(200, "{s} | {s}", .{ wk.directory.lastError(), wk.shard.lastError() });
}

fn queues() !wk.Response {
    const inbox = wk.queue.Client.init("queue/inbox");
    const id = inbox.send("hello") catch return text(wk.queue.lastError());
    var leased = inbox.lease(10, 5000) catch return text(wk.queue.lastError());
    defer leased.deinit();
    const m = leased.at(0);
    const first = inbox.ack(m.id, m.attempt) catch return text(wk.queue.lastError());
    const again = inbox.ack(m.id, m.attempt) catch return text(wk.queue.lastError());
    return wk.reply(200, "{d} {s} {} {}", .{ id, m.body, first, again });
}

fn workflows() !wk.Response {
    const orders = wk.workflow.Client.init("orders");
    if (orders.status("nobody")) |_| return text("ran") else |_| {}
    const none = try print("{s}", .{wk.workflow.lastError()});
    var started = orders.start("o-1", "item=tea") catch return text(wk.workflow.lastError());
    defer started.deinit();
    var ended = orders.cancel("o-1") catch return text(wk.workflow.lastError());
    defer ended.deinit();
    return wk.reply(200, "{s} | {} | {s}", .{ none, started.state.isFinished(), @tagName(ended.state) });
}

fn join(query: []const u8) !wk.Response {
    const name = param(query, "room") orelse "r";
    const at = if (param(query, "e")) |e| if (param(query, "n")) |n| wk.room.Position{
        .e = try std.fmt.parseInt(u64, e, 10),
        .n = try std.fmt.parseInt(u64, n, 10),
    } else null else null;
    const directory = if (param(query, "directory")) |d| try decoded(d) else try print("directory/bg:{s}", .{name});
    const room = wk.room.Client.init(try print("room/{s}", .{name}));
    return room.join(directory, try print("{s}", .{param(query, "c") orelse ""}), at) catch
        wk.reply(503, "{s}", .{wk.room.lastError()});
}

/// Who asks for a room of a page: `?name=`.
fn pageWho(room: [:0]const u8, req: *wk.Request) wk.room.Access {
    const mark = std.mem.indexOfScalar(u8, req.path, '?') orelse req.path.len;
    const name = param(req.path[@min(mark + 1, req.path.len)..], "name") orelse return .{ .status = 401 };
    if (is(name, "fails")) {
        std.debug.print("sdk-test-secret\n", .{});
        @panic("who fails");
    }
    if (is(name, "nothing")) return .{};
    if (!is(room, "new")) return .{ .status = 403 };
    if (is(name, "ann")) return .{ .name = "ann", .write = true };
    if (is(name, "reader")) return .{ .name = "reader" };
    return .{ .status = 403 };
}

fn pageLine(said: []const u8, name: [:0]const u8, room: [:0]const u8) ?[]const u8 {
    if (is(said, "no")) return null;
    return print("{s}@{s}: {s}", .{ name, room, said }) catch null;
}

pub fn fetch(req: *wk.Request) !wk.Response {
    const mark = std.mem.indexOfScalar(u8, req.path, '?') orelse req.path.len;
    const path = req.path[0..mark];
    const query = if (mark < req.path.len) req.path[mark + 1 ..] else "";
    const rooms = wk.room.Rooms{
        .path = "/rooms/",
        .who = pageWho,
        .message = pageLine,
        .origins = &.{"https://app.example"},
    };
    if (wk.room.serve(req, rooms)) |page| return page;
    if (std.mem.startsWith(u8, path, "/ws/")) {
        if (!req.isWebSocket()) return wk.reply(404, "no websocket", .{});
        const class = try decoded(param(query, "class") orelse "r");
        const to = try decoded(param(query, "to") orelse "/ws?from=front");
        return wk.handOff(class, try decoded(path["/ws/".len..]), to);
    }
    if (std.mem.startsWith(u8, path, "/sub/")) {
        if (!req.isChannel()) return wk.reply(404, "no channel", .{});
        if (!is(req.header("cookie") orelse "", "session=1")) return wk.reply(401, "who are you", .{});
        return wk.handOff("r", try decoded(path["/sub/".len..]), "/ws?from=channel");
    }
    if (is(path, "/who")) {
        const who = @tagName(req.caller());
        return wk.reply(200, "{s} {s} {s}", .{ who, req.host() orelse "", req.scheme() });
    }
    if (is(path, "/self")) {
        const a = wk.selfAddress();
        return wk.reply(200, "{s}/{s}/{s}", .{ a.tenant, a.class, a.name });
    }
    if (is(path, "/random")) return wk.reply(200, "{d}-{d}", .{ arc4random(), arc4random() });
    if (is(path, "/env")) {
        const greeting = try print("{s}", .{wk.env("GREETING") orelse "none"});
        return wk.reply(200, "{s} {s}", .{ greeting, wk.env("NOT_SET") orelse "none" });
    }
    if (is(path, "/call")) return call(query);
    if (is(path, "/calls")) return calls();
    if (is(path, "/unavailable")) {
        var r = wk.call("nowhere/x", "GET", "/", "") catch return wk.unavailable();
        r.deinit();
        return text("ran");
    }
    if (is(path, "/fetch")) return fetched(query);
    if (is(path, "/kv")) return stores();
    if (is(path, "/kv-map")) return mapped();
    if (is(path, "/db")) return database();
    if (is(path, "/no-map")) return noMap();
    if (is(path, "/queue")) return queues();
    if (is(path, "/workflow")) return workflows();
    if (is(path, "/twice")) return text(req.header("x-twice") orelse "none");
    if (is(path, "/headers")) {
        var r = wk.replyBytes(200, "a/b", "ok");
        wk.setHeader(&r, "x-good", "1");
        wk.setHeader(&r, "bad name", "2");
        wk.setHeader(&r, "x-after", "3");
        return r;
    }
    if (is(path, "/echo")) {
        var r = wk.replyBytes(201, null, try req.readBody());
        wk.setHeader(&r, "content-type", req.header("content-type") orelse "");
        return r;
    }
    if (is(path, "/fails")) {
        std.debug.print("sdk-test-secret\n", .{});
        return error.Unexpected;
    }
    // Without a look at what the request is: the node says no.
    if (is(path, "/hand-off-anything")) return wk.handOff("r", "x", "/ws");
    if (is(path, "/channels")) return wk.acceptChannels(req, &.{ "/sub/*", "/rooms/*" }, &.{"cookie"});
    if (is(path, "/disconnect")) {
        const done = wk.room.disconnect("new", try print("{s}", .{param(query, "name") orelse ""})) catch
            return text(wk.room.lastError());
        return wk.reply(200, "{d},{d}", .{ done.closed, done.moved });
    }
    if (is(path, "/join")) return join(query);
    return wk.reply(404, "not found", .{});
}

comptime {
    wk.front(@This());
}

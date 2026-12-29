//! Native tests of the Zig scaling-pattern callers over the C SDK and a
//! fake actors.call (fake_call.c), which answers 404 to every call. The C
//! SDK's own tests (sdks/c/test) run the shared vectors; these check the
//! Zig layer: addresses, errors and ownership. Run with run.sh.
const std = @import("std");
const wk = @import("wasmkeep");

extern var fake_calls: c_int;
extern var fake_address: [256]u8;
extern var fake_body: [512]u8;
extern var fake_path: [64]u8;
extern var fake_status: u16;
extern var fake_content: ?[*:0]const u8;
extern var fake_sent: [*:0]const u8;

fn address() []const u8 {
    return std.mem.sliceTo(&fake_address, 0);
}

test "a key's point is the shared one" {
    try std.testing.expectEqual(@as(u64, 0xefd01f60ba992926), wk.directory.point(""));
    try std.testing.expectEqual(@as(u64, 0x82a2a958a9bece5b), wk.directory.point("a"));
}

test "a directory without a map answers NoMap" {
    fake_calls = 0;
    const dir = wk.directory.Client.init("directory/agg:t");
    try std.testing.expectError(error.NoMap, dir.entries());
    try std.testing.expectEqual(@as(u16, 404), wk.directory.lastStatus());
    try std.testing.expectEqualStrings("directory/agg:t", address());
}

test "an add goes to the leaf its key routes to" {
    fake_calls = 0;
    const tree = wk.aggregate.Client.init("t").routeLeaves(2);
    const leaf = wk.aggregate.leafFor(wk.directory.point("a"), 2).?;
    try std.testing.expectError(error.Call, tree.add("a", &.{.{ .series = "s", .amount = 1 }}));
    var want: [32]u8 = undefined;
    try std.testing.expectEqualStrings(try std.fmt.bufPrint(&want, "leaf/t.{d}", .{leaf}), address());
    try std.testing.expectEqual(@as(c_int, 1), fake_calls);
    try std.testing.expectEqualStrings("aggregate answered 404: ", wk.aggregate.lastError());
}

test "an invalid tree or add is refused before any call" {
    fake_calls = 0;
    const bad = wk.aggregate.Client.init("Bad Name");
    try std.testing.expectError(error.Invalid, bad.add("a", &.{.{ .series = "s", .amount = 1 }}));
    const tree = wk.aggregate.Client.init("t");
    try std.testing.expectError(error.Invalid, tree.add("a", &.{}));
    try std.testing.expectEqual(@as(c_int, 0), fake_calls);
}

test "a read goes to the root" {
    fake_calls = 0;
    const tree = wk.aggregate.Client.init("t");
    var out: [1]wk.aggregate.Total = undefined;
    try std.testing.expectError(error.Call, tree.read(&.{"s"}, &out));
    try std.testing.expectEqualStrings("sum/t", address());
}

test "a mapped key goes to the shard its shape gives it" {
    fake_calls = 0;
    var users = wk.kv.MapClient.init("kv", "m");
    defer users.deinit();
    users.routeShape(2);
    const n = wk.shard.shapeShard(2, wk.directory.point("k")).?;
    try std.testing.expectError(error.Refused, users.put("k", "v"));
    try std.testing.expectEqual(@as(u16, 404), wk.kv.lastStatus());
    var want: [32]u8 = undefined;
    try std.testing.expectEqualStrings(try std.fmt.bufPrint(&want, "kv/m.{d}", .{n}), address());
    try std.testing.expectEqualStrings(address(), users.lastAnswered().?.shard);
    try std.testing.expect(users.lastAnswered().?.version == null);
    try std.testing.expect(wk.kv.MapClient.init("kv", "m").lastAnswered() == null);
}

test "the admin refuses invalid names before any call" {
    fake_calls = 0;
    const admin = wk.shard.Admin.init("kv", "Bad Map");
    try std.testing.expectError(error.Invalid, admin.setup(2));
    const operator = wk.shard.Operator.init("kv", "Bad Map");
    try std.testing.expectError(error.Invalid, operator.check(null));
    try std.testing.expectEqual(@as(c_int, 0), fake_calls);
}

test "a keeper without a policy route reads as off" {
    fake_calls = 0;
    const admin = wk.shard.Admin.init("kv", "m");
    var p = try admin.policy();
    defer p.deinit();
    try std.testing.expectEqualStrings("off", p.state());
    try std.testing.expectEqualStrings("kv/m", address());
    try std.testing.expectError(error.Refused, admin.autoOff());
}

test "a disconnect goes to the pusher, and an old one says so" {
    // The fake answers 404.
    const lobby = wk.room.Client.init("room/lobby");
    try std.testing.expectError(error.Refused, lobby.disconnect("ann"));
    try std.testing.expectEqualStrings("the room's pusher is from an SDK before 0.22 and disconnects nobody", wk.room.lastError());
    try std.testing.expectEqualStrings("pusher/lobby", address());
}

test "a room that refuses gives its status" {
    fake_calls = 0;
    const lobby = wk.room.Client.init("room/lobby");
    var out: [1]wk.room.Position = undefined;
    try std.testing.expectError(error.Refused, lobby.publish(&.{.of("hello", null)}, &out));
    try std.testing.expectEqualStrings("room answered 404", wk.room.lastError());
    try std.testing.expectError(error.Refused, lobby.history(.{ .last = 1 }));
    try std.testing.expectEqual(@as(u16, 404), wk.room.lastStatus());
    try std.testing.expectEqualStrings("room/lobby", address());
}

extern var fake_upgrade: ?[*:0]const u8;
extern var fake_header: [512]u8;

test "a front asks what a request opens, and answers" {
    defer fake_upgrade = null;
    var raw = std.mem.zeroes(wk.c.wk_request);
    var req = wk.Request{ .raw = &raw, .method = "GET", .path = "/" };
    for ([_]?[*:0]const u8{ null, "websocket", "channel", "channels" }, 0..) |mark, i| {
        fake_upgrade = mark;
        try std.testing.expectEqual(i == 1, req.isWebSocket());
        try std.testing.expectEqual(i == 2, req.isChannel());
        try std.testing.expectEqual(i == 3, req.isChannelHandshake());
        const accepted = wk.acceptChannels(&req, &.{ "/a/*", "/b" }, &.{ "cookie", "x-tenant" });
        try std.testing.expectEqual(@as(u16, if (i == 3) 200 else 400), accepted.status);
    }
    try std.testing.expectEqualStrings("x-wasmkeep-channels-keep: cookie, x-tenant", std.mem.sliceTo(&fake_header, 0));
    try std.testing.expectEqual(@as(u16, 426), wk.handOff("room", "a b", "/ws").status);
    try std.testing.expectEqualStrings("x-wasmkeep-handoff-path: /ws", std.mem.sliceTo(&fake_header, 0));
}

test "a join that cannot be made says why" {
    fake_calls = 0;
    const lobby = wk.room.Client.init("room/lobby");
    try std.testing.expectError(error.Call, lobby.join("directory/bg:lobby", "", null));
    try std.testing.expectEqual(@as(c_int, 0), fake_calls);
    try std.testing.expectError(error.Refused, lobby.join("directory/bg:lobby", "alice", .{ .e = 1, .n = 2 }));
    try std.testing.expectEqualStrings("join lookup answered 404", wk.room.lastError());
    // The lookup and the poke, and the lookup once more.
    try std.testing.expectEqual(@as(c_int, 3), fake_calls);
}

fn pageWho(room: [:0]const u8, req: *wk.Request) wk.room.Access {
    std.debug.assert(std.mem.eql(u8, room, "a"));
    if (std.mem.endsWith(u8, req.path, "nobody")) return .{};
    if (std.mem.endsWith(u8, req.path, "out")) return .{ .status = 401 };
    // C reads a name to its first zero byte: this would be served as `ann`.
    if (std.mem.endsWith(u8, req.path, "zero")) return .{ .name = "ann\x00x", .write = true };
    return .{ .name = "ann", .write = true };
}
fn pageLine(text: []const u8, name: [:0]const u8, room: [:0]const u8) ?[]const u8 {
    if (std.mem.eql(u8, text, "no")) return null;
    const S = struct {
        var line: [64]u8 = undefined;
    };
    return std.fmt.bufPrint(&S.line, "{s}@{s}: {s}", .{ name, room, text }) catch null;
}

// The C SDK's tests run the shared vectors; here, that a front's functions are asked, and
// what they say arrives.
test "a front serves a page's room" {
    defer {
        fake_content = null;
        fake_sent = "";
        fake_status = 404;
    }
    var raw = std.mem.zeroes(wk.c.wk_request);
    const Case = struct { [:0]const u8, [:0]const u8, [*:0]const u8, u16, c_int };
    for ([_]Case{
        .{ "GET", "/rooms/a/history", "", 200, 1 },
        .{ "GET", "/rooms/a/history?out", "", 401, 0 },
        .{ "GET", "/rooms/a/history?nobody", "", 500, 0 },
        .{ "GET", "/rooms/a/history?zero", "", 500, 0 },
        .{ "POST", "/rooms/a/publish", "{\"id\":\"k\",\"body\":\"no\"}", 422, 0 },
        .{ "POST", "/rooms/a/publish", "{\"id\":\"k\"}", 400, 0 },
        // The fake's answer is no position: as a room that is not there.
        .{ "POST", "/rooms/a/publish", "{\"id\":\"k\",\"body\":\"hello\"}", 503, 1 },
    }) |case| {
        const method, const path, const sent, const status, const calls = case;
        raw.method = method.ptr;
        raw.path = path.ptr;
        var req = wk.Request{ .raw = &raw, .method = method, .path = path };
        fake_calls = 0;
        fake_status = 200;
        fake_content = "application/json";
        fake_sent = sent;
        const rooms = wk.room.Rooms{ .path = "/rooms/", .who = pageWho, .message = pageLine, .origins = &.{"https://app.example"} };
        const answer = wk.room.serve(&req, rooms) orelse return error.NotServed;
        try std.testing.expectEqual(status, answer.status);
        try std.testing.expectEqual(calls, fake_calls);
        try std.testing.expectEqualStrings("vary: origin", std.mem.sliceTo(&fake_header, 0));
        if (calls == 1) try std.testing.expectEqualStrings("room/a", address());
    }
    // The author came to the text.
    const body = fake_body[0..];
    try std.testing.expect(std.mem.indexOf(u8, body, "ann@a: hello") != null);
    raw.path = "/x";
    var other = wk.Request{ .raw = &raw, .method = "GET", .path = "/x" };
    try std.testing.expect(wk.room.serve(&other, .{ .path = "/rooms/", .who = pageWho }) == null);
    fake_status = 404;
    try std.testing.expectError(error.Refused, wk.room.disconnect("a", "ann"));
    try std.testing.expectEqualStrings("pusher/a", address());
}

test "every declaration compiles" {
    inline for (.{
        wk.directory,        wk.directory.Entry, wk.directory.Map,    wk.directory.Client,
        wk.aggregate,        wk.aggregate.Page,  wk.aggregate.Client, wk.shard,
        wk.shard.AutoStatus, wk.shard.Status,    wk.shard.Answer,     wk.shard.Operator,
        wk.shard.Admin,      wk.kv.MapClient,    wk.room,             wk.room.Client,
        wk.room.History,     wk.room.Json,       wk.room.Publish,
    }) |T| std.testing.refAllDecls(T);
}

test "the default policy passes its own check" {
    const p = wk.shard.defaultPolicy();
    try std.testing.expect(wk.shard.checkPolicy(&p) == null);
    var bad = p;
    bad.max_shards = 0;
    try std.testing.expect(wk.shard.checkPolicy(&bad) != null);
}

test "the policy's shard bound is the directory's" {
    var p = wk.shard.defaultPolicy();
    try std.testing.expect(wk.shard.checkPolicy(&p) == null);
    p.max_shards = 65;
    try std.testing.expect(wk.shard.checkPolicy(&p) == null);
    p.max_shards = 4096;
    try std.testing.expect(wk.shard.checkPolicy(&p) == null);
    p.max_shards = 4097;
    try std.testing.expectEqualStrings("max_shards must be 1 to 4096", wk.shard.checkPolicy(&p).?);
}

test "the operator's calls go to the operator of the map" {
    fake_calls = 0;
    const operator = wk.shard.Operator.init("kv", "m");
    try std.testing.expectError(error.Call, operator.check(3));
    try std.testing.expectEqualStrings("operator/m", address());
    try std.testing.expectError(error.Call, operator.repair(3, "", ""));
    try std.testing.expectError(error.Call, operator.clearAside(3, 1, 0, .{ .rows = 2, .of = "0.1" }));
    try std.testing.expectEqual(@as(c_int, 3), fake_calls);
}

test "a cloned map client owns its own snapshot" {
    var users = wk.kv.MapClient.init("kv", "m");
    defer users.deinit();
    var entry = std.mem.zeroes(wk.c.wk_directory_entry);
    entry.target = "kv/m.0";
    entry.version = 1;
    entry.unbounded = true;
    var map = wk.directory.Map{ .raw = std.mem.zeroes(wk.c.wk_directory_map) };
    map.raw.version = 1;
    map.raw.entries = &entry;
    map.raw.count = 1;
    users.routeSnapshot(&map);
    var copy = users.clone();
    defer copy.deinit();
    try std.testing.expect(copy.raw.has_snapshot);
    try std.testing.expect(copy.raw.snapshot.entries != users.raw.snapshot.entries);
    // A change of route frees the old snapshot; the copy keeps its own.
    users.routeShape(2);
    try std.testing.expect(!users.raw.has_snapshot);
    try std.testing.expectEqual(@as(usize, 1), copy.raw.snapshot.count);
    try std.testing.expectEqualStrings("kv/m.0", std.mem.sliceTo(copy.raw.snapshot.entries[0].target, 0));
}

test "queue and KV writes with uncertain outcomes" {
    defer fake_status = 404;
    const q = wk.queue.Client.init("queue/jobs");
    const store = wk.kv.Client.init("kv", 1);
    for ([_]u16{ 500, 200 }) |status| {
        fake_status = status;
        try std.testing.expectError(error.Call, q.send("m"));
        try std.testing.expectError(error.Call, q.ack(1, 1));
        try std.testing.expectError(error.Call, store.put("k", "v"));
        try std.testing.expectError(error.Call, store.delete("k"));
    }
    fake_status = 413;
    try std.testing.expectError(error.Refused, q.send("m"));
    try std.testing.expectError(error.Refused, store.put("k", "v"));
}

extern var fake_answer: [*:0]const u8;

test "a page of dead letters and their deletion" {
    const q = wk.queue.Client.init("queue/jobs");
    defer fake_status = 404;
    defer fake_answer = "";
    defer fake_length = 0;
    var lines = std.mem.splitScalar(u8, @import("vectors").text, '\n');
    var seen: usize = 0;
    while (lines.next()) |line| {
        if (std.mem.indexOf(u8, line, "|queue.") == null) continue;
        seen += 1;
        errdefer std.debug.print("{s}\n", .{line});
        var f: [6][]const u8 = @splat("");
        var parts = std.mem.splitScalar(u8, line, '|');
        for (&f) |*p| p.* = parts.next() orelse break;
        const request = std.mem.eql(u8, f[0], "request");
        var bytes: [2048]u8 = @splat(0);
        const body = try std.fmt.hexToBytes(&bytes, if (request) "" else f[3]);
        fake_status = if (request) 503 else try std.fmt.parseInt(u16, f[2], 10);
        fake_answer = @ptrCast(&bytes);
        fake_length = body.len;
        var said_: [1024]u8 = undefined;
        const got = said(&q, f[1], &said_);
        if (request) {
            try std.testing.expectError(error.Refused, got);
            const path = std.mem.sliceTo(&fake_path, 0);
            try std.testing.expectEqualStrings(path, f[2][f[2].len - path.len ..]);
        } else if (std.mem.eql(u8, f[0], "answer")) {
            try std.testing.expectEqualStrings(f[4], try got);
        } else if (std.mem.eql(u8, f[0], "other")) {
            try std.testing.expectError(error.Refused, got);
            try std.testing.expect(std.mem.indexOf(u8, wk.queue.lastError(), "0.27") == null);
        } else {
            try std.testing.expectError(if (std.mem.eql(u8, f[4], "call")) error.Call else error.Refused, got);
            try std.testing.expectEqualStrings(f[5], wk.queue.lastError());
        }
    }
    try std.testing.expectEqual(@as(usize, 35), seen);
    // A page of none would look like the end: the queue is not asked.
    const calls = fake_calls;
    try std.testing.expectError(error.Refused, q.deadLettersAfter(0, 0, 0));
    try std.testing.expectEqual(calls, fake_calls);
}

/// What a case of helpers-0.27.0.txt reads, as the file writes it.
fn said(q: *const wk.queue.Client, case: []const u8, into: []u8) ![]const u8 {
    var n: usize = 0;
    if (std.mem.eql(u8, case, "queue.dead-delete")) {
        const flags = try q.deleteDeadLetters(std.testing.allocator, &.{ 2, 9, 4 });
        defer std.testing.allocator.free(flags);
        for (flags, 0..) |flag, i|
            n += (try std.fmt.bufPrint(into[n..], "{s}{d}", .{ if (i > 0) " " else "", @intFromBool(flag) })).len;
        return into[0..n];
    }
    var dead = if (std.mem.eql(u8, case, "queue.dead")) try q.deadLetters(100) else try q.deadLettersAfter(9, 2, 100);
    defer dead.deinit();
    for (0..dead.len()) |i| {
        const d = dead.at(i);
        const m = d.message;
        n += (try std.fmt.bufPrint(into[n..], "{s}{d}/{d}@{d}:{x}{s} {d} {s}", .{
            if (i > 0) " " else "", m.id, m.attempt, m.enqueued_at, m.body, if (d.body_omitted) "omitted" else "", d.failed_at, d.reason,
        })).len;
    }
    return into[0..n];
}

test "queue and KV clients ask the shard after a TTL write" {
    defer fake_status = 404;
    defer fake_answer = "";
    const store = wk.kv.Client.init("ttl", 1).withReadCache(60000);
    fake_status = 200;
    fake_answer = "12345678"; // one u64 version
    _ = try store.putWith("k", "v", .{ .ttl_ms = 100 });
    fake_status = 404;
    fake_calls = 0;
    try std.testing.expect(try store.get("k") == null);
    try std.testing.expectEqual(@as(c_int, 1), fake_calls);
}

extern var fake_now: i64;
extern var fake_delay: i64;
extern var fake_length: usize;

test "delayed replies spend the cache age" {
    defer {
        fake_status = 404;
        fake_answer = "";
        fake_length = 0;
        fake_delay = 0;
        fake_now = 1000;
    }
    const client = wk.kv.Client.init("slow", 1).withReadCache(50);
    const one = "\x00\x00\x00\x00\x00\x00\x00\x01";
    const frame = one ++ "\x00\x00\x00\x00\x00\x00\x00\x00" ++ "\x00\x00\x00\x01";
    for ([_][]const u8{ "get", "absent", "put", "delete" }, 0..) |key, i| {
        fake_now = 0;
        fake_delay = 200;
        fake_status = if (i == 1) 404 else 200;
        fake_answer = if (i == 0) frame ++ "A" else one;
        fake_length = if (i == 0) 21 else 8;
        switch (i) {
            0 => {
                var got = (try client.get(key)).?;
                got.deinit();
            },
            1 => try std.testing.expect(try client.get(key) == null),
            2 => _ = try client.put(key, "A"),
            else => try std.testing.expect(try client.delete(key)),
        }
        fake_now = 201;
        fake_delay = 0;
        fake_status = 200;
        fake_answer = frame ++ "B";
        fake_length = 21;
        fake_calls = 0;
        for (0..2) |_| {
            var got = (try client.get(key)).?;
            defer got.deinit();
            try std.testing.expectEqualStrings("B", got.value);
        }
        try std.testing.expectEqual(@as(c_int, 1), fake_calls);
    }
}

//! Native tests of the Zig scaling-pattern callers over the C SDK and a
//! fake actors.call (fake_call.c), which answers 404 to every call. The C
//! SDK's own tests (sdks/c/test) run the shared vectors; these check the
//! Zig layer: addresses, errors and ownership. Run with run.sh.
const std = @import("std");
const wk = @import("wasmkeep");

extern var fake_calls: c_int;
extern var fake_address: [256]u8;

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
    try std.testing.expectError(error.Invalid, admin.check(null));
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

test "every declaration compiles" {
    inline for (.{
        wk.directory,        wk.directory.Entry, wk.directory.Map,    wk.directory.Client,
        wk.aggregate,        wk.aggregate.Page,  wk.aggregate.Client, wk.shard,
        wk.shard.AutoStatus, wk.shard.Status,    wk.shard.Report,     wk.shard.Admin,
        wk.kv.MapClient,     wk.room,            wk.room.Client,      wk.room.History,
        wk.room.Json,        wk.room.Publish,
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

test "a report line stays inside its buffer" {
    const Raw = @TypeOf(@as(wk.shard.Report, undefined).raw);
    const Line = std.meta.Child(@TypeOf(@as(Raw, undefined).lines));
    const shards = [_]u64{ 1, 22, 333, 4444 };
    var line = std.mem.zeroes(Line);
    line.kind = wk.c.WK_SHARD_LINE_TWO;
    line.span.unbounded = true;
    line.shards = &shards;
    line.shard_count = shards.len;
    var report = wk.shard.Report{ .raw = std.mem.zeroes(Raw) };
    report.raw.lines = &line;
    report.raw.line_count = 1;
    var full: [128]u8 = undefined;
    const want = report.line(0, &full);
    try std.testing.expectEqualStrings("two 0-max 1,22,333,4444", want);
    // An empty buffer: nothing written, nothing scanned.
    var empty: [0]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 0), report.line(0, &empty).len);
    // Exact-size buffers from the heap: a write or scan past one is caught.
    for (1..want.len + 3) |size| {
        const buf = try std.testing.allocator.alloc(u8, size);
        defer std.testing.allocator.free(buf);
        @memset(buf, 'x');
        const got = report.line(0, buf);
        try std.testing.expectEqualStrings(want[0..@min(size - 1, want.len)], got);
    }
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

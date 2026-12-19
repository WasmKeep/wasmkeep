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
    try std.testing.expectEqualStrings(address(), users.answered());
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

test "every declaration compiles" {
    inline for (.{
        wk.directory,     wk.directory.Entry, wk.directory.Map, wk.directory.Client,
        wk.aggregate,     wk.aggregate.Page,  wk.aggregate.Client,
        wk.shard,         wk.shard.AutoStatus, wk.shard.Status, wk.shard.Report, wk.shard.Admin,
        wk.kv.MapClient,
    }) |T| std.testing.refAllDecls(T);
}

test "the default policy passes its own check" {
    const p = wk.shard.defaultPolicy();
    try std.testing.expect(wk.shard.checkPolicy(&p) == null);
    var bad = p;
    bad.max_shards = 0;
    try std.testing.expect(wk.shard.checkPolicy(&bad) != null);
}

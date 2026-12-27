//! The C tests cover WIT lifting. Exercise the Zig views and ownership here.
const std = @import("std");
const wk = @import("wasmkeep");
const c = wk.c;
const s3 = wk.s3;
var freed = false;

export fn wk_error_kind() [*:0]const u8 {
    return "bucket";
}

export fn wk_s3_last_error() c.wk_s3_error {
    var err = c.wk_s3_error{ .status = 403, .code = @splat(0), .unknown_outcome = false, .safe_to_retry = false };
    @memcpy(err.code[0..12], "AccessDenied");
    return err;
}

export fn wk_s3_get(out: *c.wk_s3_object, _: [*:0]const u8, _: [*:0]const u8, range: ?*const c.wk_s3_range, _: u32) bool {
    const r = range orelse return false;
    if (r.offset != 1 or r.length != 2) return false;
    out.* = .{
        .found = true,
        .size = 3,
        .etag = .{ .ptr = "\"v\"", .len = 3 },
        .body = .{ .ptr = "bc", .len = 2 },
    };
    return true;
}

export fn wk_s3_object_free(_: *c.wk_s3_object) void {
    freed = true;
}

test "a bucket refusal and a ranged object" {
    try std.testing.expectError(error.Bucket, s3.get("photos", "k", .{}));
    const e = s3.lastFailure();
    try std.testing.expect(!e.safeToRetry() and !e.unknownOutcome());
    try std.testing.expectEqual(403, e.status());
    try std.testing.expectEqualStrings("AccessDenied", e.code());
    var o = (try s3.get("photos", "k", .{ .range = .{ .offset = 1, .length = 2 } })).?;
    try std.testing.expectEqual(3, o.raw.size);
    try std.testing.expectEqualStrings("bc", o.body());
    try std.testing.expectEqualStrings("\"v\"", o.etag());
    o.deinit();
    try std.testing.expect(freed);
}

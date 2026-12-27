//! The C tests exercise the WIT boundary. Feed the same answers to Zig.
const std = @import("std");
const wk = @import("wasmkeep");
const c = wk.c;
const vectors = @import("vectors").text;

var reason: [64:0]u8 = undefined;
var result: c.wk_webhook_verified = undefined;
var freed: bool = false;

export fn wk_error_kind() [*:0]const u8 {
    return &reason;
}

export fn wk_webhook_free(_: *c.wk_webhook_verified) void {
    freed = true;
}

export fn wk_webhook_verify(_: *const c.wk_request, _: c.wk_bytes, _: [*]const c.wk_bytes, _: usize, _: c.wk_webhook_format, _: ?[*:0]const u8, _: ?*const u32, out: *c.wk_webhook_verified) bool {
    out.* = result;
    return std.mem.eql(u8, std.mem.span(wk_error_kind()), "ok");
}

test "webhook results and ownership" {
    var lines = std.mem.tokenizeScalar(u8, vectors, '\n');
    _ = lines.next();
    while (lines.next()) |line| {
        var it = std.mem.splitScalar(u8, line, '|');
        _ = it.next();
        const scheme = it.next().?;
        const format: wk.webhook.Format = if (std.mem.eql(u8, scheme, "standard")) .standard else if (std.mem.eql(u8, scheme, "hex")) .{ .hex = "x-sig" } else .{ .timestamped = "x-sig" };
        var buf: [128]u8 = undefined;
        const body = try std.fmt.hexToBytes(&buf, it.next().?);
        _ = it.next();
        var keys: [9][]const u8 = undefined;
        var count: usize = 0;
        var secrets = std.mem.splitScalar(u8, it.next().?, ';');
        while (secrets.next()) |key| {
            keys[count] = key;
            count += 1;
        }
        _ = it.next();
        const seconds = std.fmt.parseInt(u32, it.next().?, 10) catch null;
        const kind = it.next().?;
        @memcpy(reason[0..kind.len], kind);
        reason[kind.len] = 0;
        const id = it.next().?;
        const time = std.fmt.parseInt(u64, it.next().?, 10) catch null;
        result = .{ .id = .{ .ptr = id.ptr, .len = id.len }, .has_timestamp = time != null, .timestamp = time orelse 0 };
        var raw: c.wk_request = undefined;
        const req: wk.Request = .{ .raw = &raw, .method = "POST", .path = "/" };
        var got = wk.webhook.verify(&req, body, keys[0..count], format, seconds) catch |err| {
            const expected = switch (err) {
                error.NoSignature => "no-signature",
                error.NoMatch => "no-match",
                error.Malformed => "malformed",
                error.TooOld => "too-old",
                error.TooFarInTheFuture => "too-far-in-the-future",
                error.BadSecret => "bad-secret",
            };
            try std.testing.expectEqualStrings(expected, kind);
            continue;
        };
        try std.testing.expectEqualStrings("ok", kind);
        try std.testing.expectEqualStrings(id, got.id() orelse "");
        try std.testing.expectEqual(time, got.timestamp());
        freed = false;
        got.deinit();
        try std.testing.expect(freed);
    }
}

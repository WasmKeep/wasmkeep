// The C tests check WASI codes. Check what Zig retains after deinit.
const std = @import("std");
const wk = @import("wasmkeep");
const c = wk.c;
var answer: c.wk_http_response = .{};

export fn wk_http_fetch(_: *const c.wk_http_request, out: *c.wk_http_response) bool {
    out.* = answer;
    return answer.ok;
}

export fn wk_http_response_free(out: *c.wk_http_response) void {
    out.* = .{};
}

test "fetch retains the failure and reports a cut body" {
    var lines = std.mem.tokenizeScalar(u8, @import("vectors").text, '\n');
    var kind: [64]u8 = undefined;
    var sent: [8]u8 = undefined;
    while (lines.next()) |line| {
        var it = std.mem.tokenizeScalar(u8, line, ' ');
        _ = it.next();
        const k = it.next().?;
        const s = it.next().?;
        answer = .{
            .kind = (try std.fmt.bufPrintSentinel(&kind, "{s}", .{k}, 0)).ptr,
            .sent = (try std.fmt.bufPrintSentinel(&sent, "{s}", .{s}, 0)).ptr,
        };
        try std.testing.expectError(error.Fetch, wk.fetch("http://example.test", .{}));
        const e = wk.lastFetchError().?;
        try std.testing.expectEqualStrings(k, e.kind);
        try std.testing.expectEqualStrings(s, e.sent);
    }
    answer = .{ .ok = true, .truncated = true };
    var got = try wk.fetch("http://example.test", .{});
    defer got.deinit();
    try std.testing.expect(got.truncated());
    try std.testing.expect(got.failure() == null and wk.lastFetchError() == null);
}

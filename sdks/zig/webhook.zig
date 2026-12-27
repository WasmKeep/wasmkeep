//! Check a raw webhook through the C SDK. Deduplicate signed IDs in the app.
const std = @import("std");
const wk = @import("wasmkeep.zig");
const c = wk.c;

pub const Format = union(enum) {
    hex: [*:0]const u8,
    timestamped: [*:0]const u8,
    standard,
};

pub const Error = error{ NoSignature, Malformed, NoMatch, TooOld, TooFarInTheFuture, BadSecret };

pub const Verified = struct {
    raw: c.wk_webhook_verified,

    pub fn id(self: *const Verified) ?[]const u8 {
        return if (self.raw.id.len == 0) null else self.raw.id.ptr[0..self.raw.id.len];
    }

    pub fn timestamp(self: *const Verified) ?u64 {
        return if (self.raw.has_timestamp) self.raw.timestamp else null;
    }

    pub fn deinit(self: *Verified) void {
        c.wk_webhook_free(&self.raw);
    }
};

/// A null tolerance allows 300 seconds. On error send a bare 401.
pub fn verify(req: *const wk.Request, body: []const u8, secrets: []const []const u8, format: Format, tolerance: ?u32) Error!Verified {
    var keys: [8]c.wk_bytes = undefined;
    if (secrets.len > keys.len) return error.BadSecret;
    for (secrets, 0..) |key, i| keys[i] = .{ .ptr = key.ptr, .len = key.len };
    const scheme: c.wk_webhook_format = switch (format) {
        .hex => c.WK_WEBHOOK_HEX,
        .timestamped => c.WK_WEBHOOK_TIMESTAMPED,
        .standard => c.WK_WEBHOOK_STANDARD,
    };
    const header: ?[*:0]const u8 = switch (format) {
        .hex, .timestamped => |name| name,
        .standard => null,
    };
    var result: Verified = undefined;
    const seconds = if (tolerance) |*t| t else null;
    if (c.wk_webhook_verify(req.raw, .{ .ptr = body.ptr, .len = body.len }, &keys, secrets.len, scheme, header, seconds, &result.raw)) return result;
    const kind = std.mem.span(c.wk_error_kind());
    if (std.mem.eql(u8, kind, "no-signature")) return error.NoSignature;
    if (std.mem.eql(u8, kind, "no-match")) return error.NoMatch;
    if (std.mem.eql(u8, kind, "too-old")) return error.TooOld;
    if (std.mem.eql(u8, kind, "too-far-in-the-future")) return error.TooFarInTheFuture;
    if (std.mem.eql(u8, kind, "bad-secret")) return error.BadSecret;
    return error.Malformed;
}

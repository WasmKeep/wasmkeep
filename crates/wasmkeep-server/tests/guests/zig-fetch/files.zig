//! The files routes (../files-rust says what each does): what every SDK's
//! files must do alike. crates/wasmkeep-server/tests/cluster/blobs.rs asks.
const std = @import("std");
const wk = @import("wasmkeep");

/// The value of `name` in `query`, as it came.
fn param(query: []const u8, name: []const u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |pair| {
        const at = std.mem.indexOfScalar(u8, pair, '=') orelse pair.len;
        if (std.mem.eql(u8, pair[0..at], name)) return if (at < pair.len) pair[at + 1 ..] else "";
    }
    return null;
}

fn number(query: []const u8, name: []const u8) u32 {
    return std.fmt.parseInt(u32, param(query, name) orelse "1000", 10) catch 1000;
}

fn missing() wk.Response {
    return wk.reply(404, "none", .{});
}

/// Keys, each with the end of its line.
var keys_buf: [64 * 1024]u8 = undefined;

const Keys = struct {
    len: usize = 0,

    fn add(self: *Keys, key: []const u8) void {
        @memcpy(keys_buf[self.len..][0..key.len], key);
        keys_buf[self.len + key.len] = '\n';
        self.len += key.len + 1;
    }
};

/// Answers a files route; null for another path.
pub fn serve(req: *wk.Request, path: []const u8, query: []const u8) ?wk.Response {
    const slash = std.mem.indexOfScalarPos(u8, path, 1, '/') orelse path.len;
    const Route = enum { files, info, all, page, link, @"upload-link" };
    const route = std.meta.stringToEnum(Route, path[1..slash]) orelse return null;
    const key = if (slash < path.len) path[slash + 1 ..] else "";
    const answer = switch (route) {
        .files => file(req, key, query),
        .info => info(key),
        .all => all(query),
        .page => page(query),
        .link => link(wk.blobs.linkDownload(key, .{ .@"inline" = param(query, "inline") != null })),
        .@"upload-link" => link(wk.blobs.linkUpload(key, .{ .size = 10, .content_type = "image/png" })),
    };
    return answer catch |e| wk.reply(switch (e) {
        error.InvalidKey => 400,
        error.NotAllowed => 403,
        error.Conflict => 409,
        error.TooLarge => 413,
        error.QuotaExceeded => 507,
        error.Unavailable => 503,
    }, "err:{s}", .{wk.lastError()});
}

fn file(req: *wk.Request, key: []const u8, query: []const u8) wk.blobs.Error!wk.Response {
    if (std.mem.eql(u8, req.method, "PUT")) {
        var how = wk.blobs.PutOptions{ .content_type = param(query, "type") orelse "" };
        if (req.header("if-match")) |etag| {
            how.condition = .{ .etag = etag };
        } else if (req.header("if-none-match") != null) {
            how.condition = .absent;
        }
        var i = try wk.blobs.put(key, req.readBody() catch @panic("no body"), how);
        defer i.deinit();
        return wk.reply(200, "ok {s} {d} {s}", .{ i.etag, i.size, i.content_type });
    }
    if (std.mem.eql(u8, req.method, "DELETE")) {
        try wk.blobs.delete(key);
        return wk.reply(200, "ok", .{});
    }
    var found = try wk.blobs.get(key) orelse return missing();
    defer found.deinit();
    return wk.replyBytes(200, null, found.body);
}

fn info(key: []const u8) wk.blobs.Error!wk.Response {
    var i = try wk.blobs.head(key) orelse return missing();
    defer i.deinit();
    return wk.reply(200, "{d} {s}", .{ i.size, i.content_type });
}

fn all(query: []const u8) wk.blobs.Error!wk.Response {
    var keys = Keys{};
    var found = wk.blobs.listAll(param(query, "prefix") orelse "", .{ .page_size = number(query, "page") });
    defer found.deinit();
    while (try found.next()) |i| keys.add(i.key);
    return wk.replyBytes(200, null, keys_buf[0..keys.len -| 1]);
}

fn page(query: []const u8) wk.blobs.Error!wk.Response {
    var keys = Keys{};
    var found = try wk.blobs.list(param(query, "prefix") orelse "", .{
        .after = param(query, "after"),
        .limit = number(query, "limit"),
    });
    defer found.deinit();
    for (0..found.len()) |i| keys.add(found.at(i).key);
    return wk.reply(200, "{s}next={s}", .{ keys_buf[0..keys.len], found.next() orelse "-" });
}

fn link(made: wk.blobs.Error!wk.blobs.Link) wk.blobs.Error!wk.Response {
    var l = try made;
    defer l.deinit();
    return wk.reply(200, "{s}", .{l.url()});
}

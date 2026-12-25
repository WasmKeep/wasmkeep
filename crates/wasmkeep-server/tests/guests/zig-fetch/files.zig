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
    const Route = enum { files, info, all, page, parts, left, many, link, @"upload-link" };
    const route = std.meta.stringToEnum(Route, path[1..slash]) orelse return null;
    const key = if (slash < path.len) path[slash + 1 ..] else "";
    const answer = switch (route) {
        .files => file(req, key, query),
        .info => info(key),
        .all => all(query),
        .page => page(query),
        .parts => parts(req, key, query),
        .left => left(key),
        .many => many(key),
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

/// What an event left open, for a later one.
var left_reader: wk.blobs.Reader = undefined;
var left_writer: wk.blobs.Writer = undefined;

/// A part being read, and the pattern being written.
var part_buf: [1024 * 1024 + 251]u8 = undefined;

/// Reads `r` to its end in parts of `part`: how much, and whether each part of
/// it is the pattern's from `from`.
fn readParts(r: *wk.blobs.Reader, part: usize, from: usize) wk.blobs.Error!struct { usize, bool } {
    var at = from;
    var good = true;
    while (true) {
        const n = try r.read(part_buf[0..part]);
        if (n == 0) return .{ at - from, good };
        good = good and part_buf[0] == at % 251 and part_buf[n - 1] == (at + n - 1) % 251;
        at += n;
    }
}

fn left(key: []const u8) wk.blobs.Error!wk.Response {
    if (std.mem.eql(u8, key, "read")) {
        defer left_reader.close();
        return wk.reply(200, "read {d}", .{(try readParts(&left_reader, 65_536, 0))[0]});
    }
    defer left_writer.abandon();
    try left_writer.write("more");
    var i = try left_writer.finish();
    defer i.deinit();
    return wk.reply(200, "ok {d}", .{i.size});
}

fn many(key: []const u8) wk.blobs.Error!wk.Response {
    var open: [32]wk.blobs.Reader = undefined;
    var n: usize = 0;
    while (n < open.len) : (n += 1) open[n] = wk.blobs.openRead(key, .{}) catch break orelse return missing();
    var said: [256]u8 = undefined;
    const why = std.fmt.bufPrint(&said, "{s}", .{wk.lastError()}) catch unreachable;
    for (open[0..n]) |*r| r.close();
    var again = try wk.blobs.openRead(key, .{}) orelse return missing();
    defer again.close();
    return wk.reply(200, "{d} err:{s} 1", .{ n, why });
}

fn parts(req: *wk.Request, key: []const u8, query: []const u8) wk.blobs.Error!wk.Response {
    const size = struct {
        fn of(q: []const u8, name: []const u8) usize {
            return std.fmt.parseInt(usize, param(q, name) orelse "0", 10) catch 0;
        }
    }.of;
    const part = if (size(query, "part") == 0) 65_536 else size(query, "part");
    const then = param(query, "then") orelse "";
    if (std.mem.eql(u8, req.method, "POST")) {
        var w = try wk.blobs.openWrite(key, .{ .condition = if (req.header("if-none-match") != null) .absent else .any });
        errdefer w.abandon();
        for (part_buf[0 .. part + 251], 0..) |*b, i| b.* = @intCast(i % 251);
        const n = size(query, "n");
        var at: usize = 0;
        while (at < n) : (at += part) try w.write(part_buf[at % 251 ..][0..@min(part, n - at)]);
        if (std.mem.eql(u8, then, "leave")) {
            left_writer = w;
            return wk.reply(200, "left", .{});
        }
        if (!std.mem.eql(u8, then, "abandon")) {
            var i = try w.finish();
            defer i.deinit();
            w.abandon();
            return wk.reply(200, "ok {d}", .{i.size});
        }
        w.abandon();
        return wk.reply(200, "abandoned", .{});
    }
    const start = size(query, "start");
    var r = try wk.blobs.openRead(key, .{ .start = start, .length = size(query, "len") }) orelse return missing();
    if (then.len > 0) {
        _ = try r.read(part_buf[0..part]);
        left_reader = r;
        return wk.reply(200, "left", .{});
    }
    defer r.close();
    const read, const good = try readParts(&r, part, start);
    return wk.reply(200, "{d} {d} {s}", .{ r.info().size, read, if (good) "good" else "bad" });
}

fn link(made: wk.blobs.Error!wk.blobs.Link) wk.blobs.Error!wk.Response {
    var l = try made;
    defer l.deinit();
    return wk.reply(200, "{s}", .{l.url()});
}

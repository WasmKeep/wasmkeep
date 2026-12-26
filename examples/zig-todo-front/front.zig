//! The todo-front example's front in Zig: the JSON API of examples/todo-front/front, over
//! the same `todos` actor class (built from examples/todo-front/todos), which it reaches
//! as an inside caller.
//!
//! - `GET /api`: where the API is, built from `req.scheme()` and `req.host()`
//! - `GET /api/todos`, `POST /api/todos`, `DELETE /api/todos/<id>`: the signed-in user's
//!   list, with `Authorization: Bearer <token>`
//! - `GET /api/team`: for a signed-in user, how many items each user of `TOKENS` has, as
//!   JSON `{"alice":2,"bob":0}` (`null` for a list that did not answer), from every
//!   user's actor with one `wk.callMany`
//! - WebSocket `/api/live`, with the same header: handed to the signed-in user's `todos`
//!   actor (ADR 0027), which sends the list's size on every change. A browser cannot set
//!   that header on a WebSocket, and would need a short-lived ticket (never the token
//!   itself in a URL).
//!
//! Sign-in is a token per user, from the front's secret `TOKENS`
//! (`alice:<token>,bob:<token>`, each token at least 32 characters). With `TOKENS` unset,
//! empty or malformed, nobody is signed in. Tokens are compared in constant time, and the
//! user name, which becomes the actor's name, is checked before any call.
const std = @import("std");
const wk = @import("wasmkeep");

/// The class the front calls; deploy it `--access todos=internal`.
const class = "todos";
const min_token = 32;
const max_user = 32;
const max_body = 1000;
/// As many as one `wk.callMany` takes.
const max_users = 16;

/// One request, one instance: what it allocates goes with it.
var memory: [1 << 16]u8 = undefined;
var fixed = std.heap.FixedBufferAllocator.init(&memory);

const Login = struct { user: []const u8, token: []const u8 };

/// Who can sign in, and with what, as `TOKENS` says it.
const Logins = struct {
    entries: std.mem.SplitIterator(u8, .any),

    fn init() Logins {
        return .{ .entries = std.mem.splitAny(u8, wk.env("TOKENS") orelse "", ",\n") };
    }

    fn next(self: *Logins) ?Login {
        while (self.entries.next()) |entry| {
            const colon = std.mem.indexOfScalar(u8, entry, ':') orelse continue;
            const user = std.mem.trim(u8, entry[0..colon], " \t\r");
            const token = std.mem.trim(u8, entry[colon + 1 ..], " \t\r");
            if (made(user, "abcdefghijklmnopqrstuvwxyz0123456789-", max_user) and token.len >= min_token)
                return .{ .user = user, .token = token };
        }
        return null;
    }
};

/// Whether `s` is 1 to `most` characters, all of them in `set`.
fn made(s: []const u8, set: []const u8, most: usize) bool {
    return s.len > 0 and s.len <= most and std.mem.trim(u8, s, set).len == 0;
}

/// Equal, in time that depends on the lengths only.
fn same(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    var diff: u8 = 0;
    for (a, b) |x, y| diff |= x ^ y;
    std.mem.doNotOptimizeAway(diff);
    return diff == 0;
}

/// The user whose token the request carries. Every entry is compared, whatever matches.
fn signedIn(req: *wk.Request) ?[]const u8 {
    const auth = req.header("authorization") orelse return null;
    if (!std.mem.startsWith(u8, auth, "Bearer ")) return null;
    const token = std.mem.trim(u8, auth["Bearer ".len..], " \t");
    var found: ?[]const u8 = null;
    var logins = Logins.init();
    while (logins.next()) |l| {
        if (same(l.token, token)) found = l.user;
    }
    return found;
}

fn address(user: []const u8) ![:0]const u8 {
    return std.fmt.allocPrintSentinel(fixed.allocator(), class ++ "/{s}", .{user}, 0);
}

/// How many items each user has: every list at once, one round trip.
fn team() !wk.Response {
    var users: [max_users][]const u8 = undefined;
    var calls: [max_users]wk.CallEntry = undefined;
    var count: usize = 0;
    var logins = Logins.init();
    next: while (logins.next()) |l| {
        if (count == max_users) break;
        for (users[0..count]) |u| if (std.mem.eql(u8, u, l.user)) continue :next;
        users[count] = l.user;
        calls[count] = .{ .address = try address(l.user), .path = "/count" };
        count += 1;
    }
    var got: [max_users]wk.CallResult = undefined;
    wk.callMany(calls[0..count], got[0..count]);
    var json: []const u8 = "{";
    for (got[0..count], users[0..count], 0..) |*r, user, i| {
        defer r.deinit();
        if (r.errorKind()) |kind| std.debug.print("count of {s}: {s}\n", .{ user, kind });
        const said = if (r.ok()) std.mem.trim(u8, r.body(), " \n") else "";
        const n = if (r.ok() and r.status() == 200 and made(said, "0123456789", 19)) said else "null";
        json = try std.fmt.allocPrint(fixed.allocator(), "{s}{s}\"{s}\":{s}", .{ json, if (i == 0) "" else ",", user, n });
    }
    return wk.replyBytes(200, "application/json", try std.fmt.allocPrint(fixed.allocator(), "{s}}}\n", .{json}));
}

fn todos(req: *wk.Request, user: []const u8, rest: []const u8) !wk.Response {
    var body: []const u8 = "";
    if (std.mem.eql(u8, req.method, "POST") and rest.len == 0) {
        // At most max_body + 1 bytes are read, declared length or chunked.
        body = req.readBodyUpTo(max_body) catch |e| return switch (e) {
            error.TooLarge => wk.reply(413, "at most 1000 bytes\n", .{}),
            else => wk.reply(400, "{s}\n", .{wk.lastError()}),
        };
    } else if (!(std.mem.eql(u8, req.method, "GET") and rest.len == 0) and
        !(std.mem.eql(u8, req.method, "DELETE") and rest.len > 1 and made(rest[1..], "0123456789", 19)))
    {
        return wk.reply(404, "not found\n", .{});
    }
    const method = try fixed.allocator().dupeSentinel(u8, req.method, 0);
    const path = try fixed.allocator().dupeSentinel(u8, if (rest.len == 0) "/" else rest, 0);
    var r = wk.call(try address(user), method, path, body) catch {
        std.debug.print("call to " ++ class ++ "/{s}: {s}\n", .{ user, wk.lastError() });
        return wk.unavailable();
    };
    defer r.deinit();
    // The list as JSON, and what went wrong as text.
    const json = r.body().len > 0 and (r.body()[0] == '[' or r.body()[0] == '{');
    return wk.replyBytes(r.status(), if (json) "application/json" else null, r.body());
}

/// Where the API is. The client chooses Host: it is escaped like any input.
fn api(req: *wk.Request) !wk.Response {
    var escaped: std.ArrayList(u8) = .empty;
    for (req.host() orelse "localhost") |b| {
        if (b < 0x20 or b == '"' or b == '\\') {
            try escaped.print(fixed.allocator(), "\\u{x:0>4}", .{b});
        } else try escaped.append(fixed.allocator(), b);
    }
    const json = try std.fmt.allocPrint(fixed.allocator(), "{{\"todos\":\"{s}://{s}/api/todos\"}}\n", .{ req.scheme(), escaped.items });
    return wk.replyBytes(200, "application/json", json);
}

pub fn fetch(req: *wk.Request) !wk.Response {
    const path = req.path[0 .. std.mem.indexOfScalar(u8, req.path, '?') orelse req.path.len];
    const get = std.mem.eql(u8, req.method, "GET");
    if (get and std.mem.eql(u8, path, "/")) return wk.reply(200, "todo-front in Zig: the API is at /api\n", .{});
    if (get and std.mem.eql(u8, path, "/api")) return api(req);
    const live = get and std.mem.eql(u8, path, "/api/live");
    const counts = get and std.mem.eql(u8, path, "/api/team");
    if (live and !req.isWebSocket()) return wk.reply(426, "websocket upgrade required\n", .{});
    const list = "/api/todos";
    const rest = if (std.mem.startsWith(u8, path, list)) path[list.len..] else "";
    if (!live and !counts and (!std.mem.startsWith(u8, path, list) or (rest.len > 0 and rest[0] != '/')))
        return wk.reply(404, "not found\n", .{});
    const user = signedIn(req) orelse {
        var r = wk.reply(401, "sign in with Authorization: Bearer <token>\n", .{});
        wk.setHeader(&r, "www-authenticate", "Bearer");
        return r;
    };
    // The user's own list; the actor sees only `/live`.
    if (live) return wk.handOff(class, try fixed.allocator().dupeSentinel(u8, user, 0), "/live");
    return if (counts) team() else todos(req, user, rest);
}

comptime {
    wk.front(@This());
}

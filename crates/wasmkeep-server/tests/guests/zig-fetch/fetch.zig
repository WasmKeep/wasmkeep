// A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the Zig
// SDK's `fetch` behind the same route as the Rust test-actor's.
//
// GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout
// and a 4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0. It
// answers `STATUS:BODY`, or `error: ...`.
//
// GET /fetch-all?u=I&u=... (each I percent-encoded `N URL`) sends those
// requests, GETs or POSTs of N bytes, with `fetchAll`, and answers one line
// each, as /fetch words it; with seq=1, one `fetch` after the other instead.
//
// /sdk/... is the behaviour script of every SDK (script.zig), and /files/... and
// the like are the files routes of every SDK (files.zig).
const std = @import("std");
const wk = @import("wasmkeep");
const db = @import("db.zig");
const files = @import("files.zig");
const mysql = @import("mysql.zig");
const nats = @import("nats.zig");
const s3 = @import("s3.zig");
const pg = @import("pg.zig");
const redis = @import("redis.zig");
const room = @import("room.zig");
const script = @import("script.zig");

pub const init = script.init;
pub const alarm = script.alarm;

pub fn wsMessage(conn: u64, _: []const u8, _: bool) void {
    script.fill(conn);
}

const max_batch = 64;

/// The bytes a POST sends: `x`, as many as asked (at most this many).
var x_body: [200000]u8 = undefined;
var x_ready = false;

/// The answer, built up.
var out_buf: [256 * 1024]u8 = undefined;
var out_len: usize = 0;

fn put(bytes: []const u8) void {
    const n = @min(bytes.len, out_buf.len - out_len);
    @memcpy(out_buf[out_len..][0..n], bytes[0..n]);
    out_len += n;
}

/// Decoded query values, NUL-terminated, kept for the event.
var decoded: [max_batch + 4][4096]u8 = undefined;
var decoded_count: usize = 0;

/// The values of `key` in `query`, percent-decoded and NUL-terminated.
fn params(query: []const u8, key: []const u8, out: [][:0]const u8) usize {
    var found: usize = 0;
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |pair| {
        if (found == out.len or decoded_count == decoded.len) break;
        if (pair.len <= key.len or !std.mem.startsWith(u8, pair, key) or pair[key.len] != '=') continue;
        const raw = pair[key.len + 1 ..];
        const buf = &decoded[decoded_count];
        decoded_count += 1;
        var n: usize = 0;
        var i: usize = 0;
        while (i < raw.len and n < buf.len - 1) : (i += 1) {
            if (raw[i] == '%' and i + 2 < raw.len) {
                if (std.fmt.parseInt(u8, raw[i + 1 .. i + 3], 16)) |byte| {
                    buf[n] = byte;
                    n += 1;
                    i += 2;
                    continue;
                } else |_| {}
            }
            buf[n] = raw[i];
            n += 1;
        }
        buf[n] = 0;
        out[found] = buf[0..n :0];
        found += 1;
    }
    return found;
}

fn options(send: usize) wk.FetchOptions {
    if (!x_ready) {
        @memset(&x_body, 'x');
        x_ready = true;
    }
    if (send == 0) return .{ .timeout_ms = 5000, .limit = 4096 };
    return .{ .method = "POST", .body = x_body[0..@min(send, x_body.len)], .timeout_ms = 5000, .limit = 4096 };
}

fn line(r: *const wk.Fetched) void {
    if (r.err()) |e| {
        put("error: ");
        put(e);
        return;
    }
    var head: [16]u8 = undefined;
    put(std.fmt.bufPrint(&head, "{d}:", .{r.status()}) catch unreachable);
    put(r.body());
}

fn failedStream() wk.Response {
    const e = wk.lastStreamError().?;
    return wk.reply(200, "{s} {s} {d}", .{ e.kind, e.sent, e.bytes_read });
}

pub fn fetch(req: *wk.Request) !wk.Response {
    out_len = 0;
    decoded_count = 0;
    if (std.mem.startsWith(u8, req.path, "/sdk/")) {
        const at = std.mem.indexOf(u8, req.path, "?url=");
        // The path is NUL-terminated.
        const url: [*:0]const u8 = if (at) |i| req.raw.path + i + 5 else "";
        return script.serve(req, req.path[5 .. at orelse req.path.len], url);
    }
    const q = std.mem.indexOfScalar(u8, req.path, '?');
    const path = if (q) |i| req.path[0..i] else req.path;
    const query = if (q) |i| req.path[i + 1 ..] else "";
    if (std.mem.cutPrefix(u8, path, "/db/")) |route| return db.answer(req, route);
    if (std.mem.cutPrefix(u8, path, "/pg/")) |question| return pg.answer(question, query);
    if (std.mem.cutPrefix(u8, path, "/mysql/")) |question| return mysql.answer(question, query);
    if (std.mem.cutPrefix(u8, path, "/redis/")) |question| return redis.answer(question, query);
    if (std.mem.cutPrefix(u8, path, "/s3/")) |question| return s3.answer(question);
    if (std.mem.cutPrefix(u8, path, "/nats/")) |question| return nats.answer(question, query);
    if (std.mem.cutPrefix(u8, path, "/room/")) |question| return room.answer(question, query);
    if (files.serve(req, path, query)) |r| return r;
    if (!std.mem.eql(u8, req.method, "GET")) return wk.reply(404, "GET /fetch?url=...\n", .{});
    if (std.mem.eql(u8, path, "/stream")) {
        var url: [1][:0]const u8 = .{""};
        _ = params(query, "url", &url);
        var r = wk.open(url[0].ptr, .{ .timeout_ms = 350, .limit = 4096 }) catch return failedStream();
        defer r.deinit();
        if (std.mem.endsWith(u8, url[0], "/events")) {
            var buf: [128]u8 = undefined;
            put(try std.fmt.bufPrint(&buf, "{d}:{s}:", .{ r.status(), r.header("x-test") orelse "" }));
            while (r.events() catch return failedStream()) |group| {
                var batch = group;
                while (batch.next()) |e| put(try std.fmt.bufPrint(&buf, "{s}|{s}|{s}|{d};", .{ e.event, e.data, e.id, e.retry orelse 0 }));
            }
            return wk.replyBytes(200, null, out_buf[0..out_len]);
        }
        var n: usize = 0;
        while (r.read() catch return failedStream()) |b| n += b.len;
        return wk.reply(200, "{d}", .{n});
    }
    if (std.mem.eql(u8, path, "/fetch")) {
        var url: [1][:0]const u8 = .{""};
        var send: [1][:0]const u8 = .{"0"};
        _ = params(query, "url", &url);
        _ = params(query, "send", &send);
        const n = std.fmt.parseInt(usize, send[0], 10) catch 0;
        var flag: [1][:0]const u8 = undefined;
        const outcome = params(query, "outcome", &flag) > 0;
        var got = wk.fetch(url[0].ptr, options(n)) catch {
            if (outcome) {
                const e = wk.lastFetchError().?;
                return wk.reply(200, "{s} {s}", .{ e.kind, e.sent });
            }
            put("error: ");
            put(wk.lastError());
            return wk.replyBytes(200, null, out_buf[0..out_len]);
        };
        defer got.deinit();
        if (outcome) return wk.reply(200, "{s}", .{if (got.truncated()) "cut" else "whole"});
        line(&got);
    } else if (std.mem.eql(u8, path, "/fetch-all")) {
        var items: [max_batch][:0]const u8 = undefined;
        var seq: [1][:0]const u8 = undefined;
        const count = params(query, "u", &items);
        const one_by_one = params(query, "seq", &seq) > 0;
        var batch: [max_batch]wk.FetchRequest = undefined;
        for (items[0..count], batch[0..count]) |item, *r| {
            const space = std.mem.indexOfScalar(u8, item, ' ') orelse item.len;
            const n = std.fmt.parseInt(usize, item[0..space], 10) catch 0;
            const url: [:0]const u8 = if (space < item.len) item[space + 1 ..] else "";
            r.* = .{ .url = url.ptr, .options = options(n) };
        }
        var results: [max_batch]wk.Fetched = undefined;
        if (one_by_one) {
            for (batch[0..count], results[0..count]) |r, *into| {
                // The same result as a batch of one: kept even on failure.
                wk.fetchAll(&.{r}, into[0..1]);
            }
        } else {
            wk.fetchAll(batch[0..count], results[0..count]);
        }
        for (results[0..count]) |*r| {
            line(r);
            put("\n");
            r.deinit();
        }
    } else {
        return wk.reply(404, "GET /fetch?url=...\n", .{});
    }
    return wk.replyBytes(200, null, out_buf[0..out_len]);
}

comptime {
    wk.actor(@This());
}

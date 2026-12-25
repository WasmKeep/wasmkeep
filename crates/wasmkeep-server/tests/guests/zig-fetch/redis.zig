//! `GET /redis/<question>?<key>`: what every SDK's Redis client must answer
//! alike (../redis-actor/src/langs.rs is the Rust one;
//! crates/wasmkeep-server/tests/connect_langs.rs asks).
const std = @import("std");
const wk = @import("wasmkeep");
const redis = wk.redis;

/// The answer, built up.
var buf: [4096]u8 = undefined;
var len: usize = 0;

fn say(comptime fmt: []const u8, args: anytype) void {
    len += (std.fmt.bufPrint(buf[len..], fmt, args) catch @panic("too long")).len;
}

fn yes(b: bool) []const u8 {
    return if (b) "yes" else "no";
}

fn sayValue(v: redis.Value) void {
    switch (v.kind()) {
        .nil => say("nil", .{}),
        .status => say("status {s}", .{v.text().?}),
        .integer => say("integer {d}", .{v.int().?}),
        .bulk => {
            say("bulk ", .{});
            for (v.text().?) |b| say("{x:0>2}", .{b});
        },
        .err => say("error {s}", .{v.err().?}),
        .array => {
            say("[", .{});
            for (0..v.len()) |i| {
                if (i > 0) say(", ", .{});
                sayValue(v.at(i));
            }
            say("]", .{});
        },
        else => say("another", .{}),
    }
}

fn one(binding: [*:0]const u8, args: []const []const u8) redis.Error!void {
    var r = try redis.command(binding, args, .{});
    defer r.deinit();
    sayValue(r.value());
}

fn several(replies: []redis.Reply) void {
    for (replies, 0..) |*r, i| {
        if (i > 0) say(" ; ", .{});
        sayValue(r.value());
        r.deinit();
    }
}

fn asked(question: []const u8, key: []const u8) redis.Error!void {
    const Question = enum { set, get, incr, count, script, @"script-fails", refused, nowhere, down, large, pipeline, atomic, @"atomic-refused" };
    var name: [256]u8 = undefined;
    const n = std.fmt.bufPrint(&name, "{s}.n", .{key}) catch @panic("too long");
    var out: [4]redis.Reply = undefined;
    switch (std.meta.stringToEnum(Question, question) orelse return say("no such question", .{})) {
        .set => try one("main", &.{ "SET", key, "d\u{e9}j\u{e0}", "NX" }),
        .get => try one("main", &.{ "GET", key }),
        .incr => try one("main", &.{ "INCR", key }),
        .count => try one("main", &.{ "GET", n }),
        .script => try one("main", &.{ "EVAL", "return {1, redis.error_reply('ERR inner'), {'x', {}}, false}", "0" }),
        .@"script-fails" => try one("main", &.{ "eval", "return redis.error_reply('MINE no')", "0" }),
        .refused => try one("main", &.{ "BLPOP", key, "0" }),
        .nowhere => try one("nowhere", &.{ "GET", key }),
        .down => try one("down", &.{ "GET", key }),
        .large => try one("main", &.{ "EVAL", "local t = {} for i = 1, 1000 do t[i] = i end return t", "0" }),
        .pipeline => {
            try redis.pipeline("main", &.{
                .of(&.{ .of("SET"), .of(n), .of("40") }),
                .of(&.{ .of("INCRBY"), .of(n), .of("2") }),
                .of(&.{ .of("INCR"), .of(key) }),
                .of(&.{ .of("GET"), .of("langs.missing") }),
            }, .{}, &out);
            several(&out);
        },
        .atomic => {
            try redis.atomic("main", &.{
                .of(&.{ .of("INCR"), .of(n) }),
                .of(&.{ .of("EXPIRE"), .of(n), .of("60") }),
                .of(&.{ .of("INCR"), .of(key) }),
            }, .{}, out[0..3]);
            several(out[0..3]);
        },
        .@"atomic-refused" => {
            try redis.atomic("main", &.{ .of(&.{ .of("INCR"), .of(n) }), .of(&.{ .of("SET"), .of(n) }) }, .{}, out[0..2]);
            several(out[0..2]);
        },
    }
}

/// Answers `question` (the path after /redis/) on `key`.
pub fn answer(question: []const u8, key: []const u8) wk.Response {
    len = 0;
    asked(question, key) catch {
        const f = redis.lastFailure();
        say("{s} {s} {s}: {s}", .{ wk.lastErrorKind(), yes(f.unknownOutcome()), yes(f.safeToRetry()), wk.lastError() });
    };
    return wk.replyBytes(200, null, buf[0..len]);
}

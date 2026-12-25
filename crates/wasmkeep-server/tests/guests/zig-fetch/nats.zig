//! `GET /nats/<question>?<name>`: what every SDK's NATS client must answer alike
//! (../nats-actor/src/langs.rs is the Rust one;
//! crates/wasmkeep-server/tests/connect_langs.rs asks).
const std = @import("std");
const wk = @import("wasmkeep");
const nats = wk.nats;

fn yes(b: bool) []const u8 {
    return if (b) "yes" else "no";
}

fn failed() wk.Response {
    const f = nats.lastFailure();
    var codes: [16]u8 = undefined;
    const said = if (f.code() > 0) std.fmt.bufPrint(&codes, "{d} {d}", .{ f.code(), f.errCode() }) catch unreachable else "- -";
    return wk.reply(200, "{s} {s} {s} {s}: {s}", .{
        wk.lastErrorKind(), said, yes(f.unknownOutcome()), yes(f.safeToRetry()), wk.lastError(),
    });
}

fn stream(subject: [*:0]const u8, headers: []const nats.Header) nats.Error!wk.Response {
    var ack = try nats.publishToStream("main", subject, "1", .{ .headers = headers });
    defer ack.deinit();
    return wk.reply(200, "{s} {d} {}", .{ ack.stream(), ack.raw.sequence, ack.raw.duplicate });
}

fn request(subject: [*:0]const u8, payload: []const u8, options: nats.Options) nats.Error!wk.Response {
    var r = try nats.request("main", subject, payload, options);
    defer r.deinit();
    return wk.reply(200, "{s} {s}", .{ r.payload(), r.header("x-langs") orelse "nothing" });
}

fn publish(binding: [*:0]const u8, subject: [*:0]const u8, payload: []const u8) nats.Error!wk.Response {
    try nats.publish(binding, subject, payload, .{});
    return wk.reply(200, "published", .{});
}

const large: [1_500_000]u8 = @splat(0);

fn asked(question: []const u8, name: []const u8) nats.Error!wk.Response {
    const Question = enum { publish, stream, @"stream-refused", @"no-stream", request, nobody, late, refused, nowhere, down, large };
    var buf: [256]u8 = undefined;
    const q = std.meta.stringToEnum(Question, question) orelse return wk.reply(200, "no such question", .{});
    const what = switch (q) {
        .stream, .@"stream-refused" => "stream",
        .@"no-stream" => "none",
        .request => "echo",
        .nobody => "nobody",
        .late => "silent",
        else => "heard",
    };
    const subject: [*:0]const u8 = (std.fmt.bufPrintSentinel(&buf, "{s}.{s}", .{ name, what }, 0) catch @panic("too long")).ptr;
    return switch (q) {
        .publish => publish("main", subject, "1"),
        .stream => stream(subject, &.{.{ .name = "Nats-Msg-Id", .value = "k1" }}),
        .@"stream-refused" => stream(subject, &.{.{ .name = "Nats-Expected-Last-Sequence", .value = "9" }}),
        .@"no-stream" => stream(subject, &.{}),
        .request => request(subject, "h\u{e9}", .{ .headers = &.{.{ .name = "X-Asked", .value = "asked" }} }),
        .nobody => request(subject, "1", .{}),
        .late => request(subject, "1", .{ .timeout_ms = 200 }),
        .refused => publish("main", "$SYS.no", "1"),
        .nowhere => publish("nowhere", subject, "1"),
        .down => publish("down", subject, "1"),
        .large => publish("main", subject, &large),
    };
}

/// Answers `question` (the path after /nats/) on `name`.
pub fn answer(question: []const u8, name: []const u8) wk.Response {
    return asked(question, name) catch failed();
}

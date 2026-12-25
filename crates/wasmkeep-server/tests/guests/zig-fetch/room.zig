//! `GET /room/<question>?<name>`: what every SDK's client of a big room must
//! answer alike (crates/wasmkeep-server/tests/room_langs.rs asks).
const std = @import("std");
const wk = @import("wasmkeep");
const room = wk.room;

/// The answer, built up.
var buf: [4096]u8 = undefined;
var len: usize = 0;

fn say(comptime fmt: []const u8, args: anytype) void {
    len += (std.fmt.bufPrint(buf[len..], fmt, args) catch @panic("too long")).len;
}

fn sayAt(position: ?room.Position) void {
    if (position) |p| say("{d}.{d}", .{ p.e, p.n }) else say("-", .{});
}

fn publish(r: room.Client, messages: []const room.Publish) room.Error!void {
    var out: [2]room.Position = undefined;
    try r.publish(messages, out[0..messages.len]);
    for (out[0..messages.len], 0..) |p, i| {
        if (i > 0) say(" ", .{});
        sayAt(p);
    }
}

fn history(r: room.Client, options: room.HistoryOptions) room.Error!void {
    var h = try r.history(options);
    defer h.deinit();
    say("head ", .{});
    sayAt(h.head());
    say(" lost ", .{});
    sayAt(if (h.lost()) |l| .{ .e = l.e, .n = l.base } else null);
    say(" reset ", .{});
    sayAt(h.reset());
    say(" more {}", .{h.more()});
    for (0..h.len()) |i| {
        const m = h.at(i);
        say(" | ", .{});
        sayAt(m.position);
        say(" {s} {s}", .{ m.id orelse "-", m.body });
    }
}

fn asked(question: []const u8, name: []const u8) room.Error!void {
    const Question = enum { publish, again, head, history, after, last, elsewhere, page, empty, nowhere };
    var address: [256]u8 = undefined;
    const r = room.Client.init(std.fmt.bufPrintSentinel(&address, "room/{s}", .{name}, 0) catch @panic("too long"));
    switch (std.meta.stringToEnum(Question, question) orelse return say("no such question", .{})) {
        .publish => try publish(r, &.{ .of("plain", "x"), .of("\u{feff}body", "\u{feff}x") }),
        .again => try publish(r, &.{ .of("other", "x"), .of("third", null) }),
        .head => try history(r, .{}),
        .history => try history(r, .{ .after = .{ .e = 1, .n = 0 } }),
        .after => try history(r, .{ .after = .{ .e = 1, .n = 1 }, .limit = 1 }),
        .last => try history(r, .{ .last = 1 }),
        .elsewhere => try history(r, .{ .after = .{ .e = 9, .n = 9 } }),
        .page => {
            var page = try r.historyJson(.{ .e = 1, .n = 2 }, 256);
            defer page.deinit();
            say("{s}", .{page.bytes()});
        },
        .empty => try publish(r, &.{}),
        .nowhere => try history(room.Client.init("nobody/a"), .{}),
    }
}

/// Answers `question` (the path after /room/) on the room `name`.
pub fn answer(question: []const u8, name: []const u8) wk.Response {
    len = 0;
    asked(question, name) catch say("{s}", .{room.lastError()});
    return wk.replyBytes(200, null, buf[0..len]);
}

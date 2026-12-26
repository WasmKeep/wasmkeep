//! The test kit against examples/orders, where WASMKEEP_BIN names a wasmkeep command: what
//! every SDK's kit is asked, with one list of what comes of it (sdks/test-kit-story.txt).
//! Run with run.sh, once with a WASMKEEP_BIN that names nothing.
const std = @import("std");
const kit = @import("test_kit");
const story = @import("story").text;

const project = "../../../examples/orders";
const orders = "/actor/orders/main";
const key = [_]std.http.Header{.{ .name = "idempotency-key", .value = "k1" }};
const tea: kit.Request = .{ .method = .POST, .path = orders, .body = "tea", .headers = &key };
const no_key: kit.Request = .{ .method = .POST, .path = orders, .body = "tea" };

/// What came, line by line; the same again is noted once.
const Told = struct {
    text: [4096]u8 = undefined,
    len: usize = 0,
    last: usize = 0,

    fn note(t: *Told, comptime format: []const u8, args: anytype) !void {
        const line = try std.fmt.bufPrint(t.text[t.len..], format ++ "\n", args);
        if (std.mem.eql(u8, line, t.text[t.last..t.len])) return;
        t.last = t.len;
        t.len += line.len;
    }

    fn is(t: *Told, comptime name: []const u8) !void {
        const head = "\n[" ++ name ++ "]\n";
        const from = (std.mem.find(u8, story, head) orelse return error.NoSuchPart) + head.len;
        const part = std.mem.sliceTo(story[from..], '#');
        try std.testing.expectEqualStrings(std.mem.trimEnd(u8, part, "\n"), std.mem.trimEnd(u8, t.text[0..t.len], "\n"));
    }
};

fn listed(app: *kit.App, buffer: []u8) ![]const u8 {
    const body = std.mem.trimEnd(u8, (try app.get(orders)).body, "\n");
    @memcpy(buffer[0..body.len], body);
    std.mem.replaceScalar(u8, buffer[0..body.len], '\n', ',');
    return buffer[0..body.len];
}

fn answered(r: kit.Error!kit.Response) []const u8 {
    return if (r) |_| "an answer" else |e| if (e == error.NoAnswer) "no answer" else "an error";
}

fn upTo(text: []const u8, end: []const u8) []const u8 {
    return text[0 .. std.mem.find(u8, text, end) orelse text.len];
}

fn real() !void {
    const named = std.testing.environ.getPosix("WASMKEEP_BIN") orelse return error.SkipZigTest;
    if (std.mem.startsWith(u8, named, "/nowhere/")) return error.SkipZigTest;
}

test "without the command" {
    const named = std.testing.environ.getPosix("WASMKEEP_BIN") orelse "";
    if (!std.mem.startsWith(u8, named, "/nowhere/")) return error.SkipZigTest;
    var told: Told = .{};
    try std.testing.expectError(error.TestKit, kit.App.start(project, .{}));
    try told.note("fails: {s}", .{upTo(kit.why(), " (here")});
    try told.is("without the command");
}

test "an order sent again" {
    try real();
    var told: Told = .{};
    var b: [64]u8 = undefined;
    const app = try kit.App.start(project, .{});
    defer app.deinit();
    try app.nodeDies(.after_save, "orders/main");
    try told.note("after-save: {s}", .{answered(app.send(tea))});
    try told.note("orders: {s}", .{try listed(app, &b)});
    try told.note("sent again: {d}", .{(try app.send(tea)).status});
    try told.note("orders: {s}", .{try listed(app, &b)});
    try app.nodeDies(.before_save, "orders/main");
    try told.note("before-save: {s}", .{answered(app.send(.{ .method = .POST, .path = orders, .body = "milk" }))});
    try told.note("orders: {s}", .{try listed(app, &b)});
    try app.nodeDiesNow();
    try told.note("deaths: {d}", .{try app.deaths()});
    try app.finish();
    try told.is("an order sent again");
}

test "a death that does not come" {
    try real();
    var told: Told = .{};
    const app = try kit.App.start(project, .{ .values = &.{"A=x=y"}, .serve = &.{"--no-alarms"} });
    defer app.deinit();
    try std.testing.expectError(error.TestKit, app.nodeDies(.after_save, "x/y"));
    try told.note("refused: {s}", .{upTo(kit.why(), " in ")});
    try app.nodeDies(.after_save, "orders/other");
    try told.note("sent: {d}", .{(try app.sendUntilAnswered(no_key)).status});
    try std.testing.expectError(error.TestKit, app.finish());
    try told.note("fails: {s}", .{kit.why()});
    try told.is("a death that does not come");
}

const Order = struct {
    request: kit.Request,
    told: *Told,
    died: usize = 0,

    fn run(o: *Order, app: *kit.App) !void {
        _ = try app.sendUntilAnswered(o.request);
        var b: [64]u8 = undefined;
        const all = try listed(app, &b);
        const died = try app.deaths();
        try o.told.note("{s} death: {s}", .{ if (died > o.died) "a" else "no", all });
        o.died = died;
        if (!std.mem.eql(u8, all, "tea")) return error.NotOneTea;
    }
};

test "every death, with a key and without" {
    try real();
    var told: Told = .{};
    var with: Order = .{ .request = tea, .told = &told };
    try kit.everyDeath(project, .{}, &with, Order.run);
    try told.note("passes", .{});
    try told.is("every death, with a key");

    told = .{};
    var without: Order = .{ .request = no_key, .told = &told };
    try std.testing.expectError(error.NotOneTea, kit.everyDeath(project, .{}, &without, Order.run));
    try told.note("fails", .{});
    try told.is("every death, without a key");
    told = .{};
    try told.note("{s}", .{kit.why()});
    try told.is("where it was");
}

test "every death of a test that proves nothing" {
    try real();
    var told: Told = .{};
    const nothing = struct {
        fn run(_: void, _: *kit.App) !void {}
    }.run;
    try std.testing.expectError(error.TestKit, kit.everyDeath(project, .{}, {}, nothing));
    try told.note("fails: {s}", .{kit.why()});
    try told.is("every death, nothing saved");

    told = .{};
    var runs: usize = 0;
    const more = struct {
        fn run(n: *usize, app: *kit.App) !void {
            n.* += 1;
            for (0..n.*) |_| _ = try app.sendUntilAnswered(no_key);
        }
    }.run;
    try std.testing.expectError(error.TestKit, kit.everyDeath(project, .{}, &runs, more));
    try told.note("fails: {s}", .{kit.why()});
    try told.is("every death, otherwise each time");
}

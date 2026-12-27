//! Tests of an app whose node dies, at the moment of a write that no request from outside can
//! choose. For `zig test` on this machine, not for a component: this file needs no other of
//! the SDK, `zig test --dep test_kit -Mroot=deaths.zig -Mtest_kit=PATH/test_kit.zig`.
//!
//!     const kit = @import("test_kit");
//!
//!     test "an order sent again is kept once" {
//!         try kit.withApp("wasmkeep.toml", .{}, {}, struct {
//!             fn run(_: void, app: *kit.App) !void {
//!                 const order: kit.Request = .{ .method = .POST, .path = "/orders", .body = "tea", .headers = &key };
//!                 try app.nodeDies(.after_save, "orders/main"); // at its next durable write, once
//!                 try std.testing.expectError(error.NoAnswer, app.send(order)); // it may have happened
//!                 _ = try app.sendUntilAnswered(order); // on a new node, with an empty disk
//!                 const all = try app.sendUntilAnswered(.{ .path = "/orders" });
//!                 try std.testing.expectEqualStrings("tea\n", all.body);
//!             }
//!         }.run);
//!     }
//!
//! `everyDeath` takes such a test too, one that asks for no death: it tries each.
//!
//! It builds the project and runs it on a real node, with a bucket in memory, and needs the
//! `wasmkeep` command of this version: on PATH, or named by WASMKEEP_BIN. The app's language
//! does not matter. What it does not promise: docs/build/testing.md.

const std = @import("std");
const io = std.testing.io;
const gpa = std.testing.allocator;

/// The form of the lines that `wasmkeep test-kit` speaks.
const form = 1;
const misfit = "this SDK and the wasmkeep command do not fit each other: use the same version";
/// How long a request may take, whatever comes of it, and how long the same is sent again.
const minute: std.Io.Clock.Duration = .{ .raw = .fromSeconds(60), .clock = .awake };

/// `NoAnswer`: the node died, and what was asked for may have happened. `TestKit`: what is
/// wrong is on stderr, and in `why()`.
pub const Error = error{ NoAnswer, TestKit, OutOfMemory };

var why_buffer: [1024]u8 = undefined;
var why_len: usize = 0;

/// Why the last call that returned `error.TestKit` did, or where the node had died when a
/// test of `everyDeath` failed.
pub fn why() []const u8 {
    return why_buffer[0..why_len];
}

fn fail(comptime format: []const u8, args: anytype) error{TestKit} {
    var w: std.Io.Writer = .fixed(&why_buffer);
    w.print(format, args) catch {};
    why_len = w.end;
    std.debug.print("test kit: {s}\n", .{why()});
    return error.TestKit;
}

/// What a test gives its project.
pub const Options = struct {
    /// `NAME=VALUE`, read by the front and every class with `wk.env`: over `.env.local`,
    /// which reaches them as with `wasmkeep dev`. What the project `requires` needs one.
    values: []const []const u8 = &.{},
    /// Flags of `wasmkeep serve`, such as `--allow-outbound`, `127.0.0.1` for a server of the
    /// test's own.
    serve: []const []const u8 = &.{},
};

/// When the node dies, at a durable write of an actor.
pub const Moment = enum {
    /// The write is not in the bucket yet: nothing of it is left.
    before_save,
    /// The write is in the bucket, and nobody hears of it.
    after_save,
};

pub const Request = struct {
    method: std.http.Method = .GET,
    path: []const u8,
    headers: []const std.http.Header = &.{},
    body: []const u8 = "",
};

/// The app's answer. Its body lives as long as the app, or this run of `everyDeath`.
pub const Response = struct { status: u16, body: []const u8 };

/// A line of the kit's.
const Said = struct {
    const Armed = struct { actor: []const u8 };
    const Ok = struct {
        case: ?struct { number: usize } = null,
        failed: ?[]const u8 = null,
        says: ?[]const u8 = null,
        /// A list in a status, a number at the end of the cases.
        deaths: std.json.Value = .null,
        armed: ?Armed = null,
    };
    ready: ?struct { url: []const u8 = "", form: u32 } = null,
    ok: Ok = .{},
    @"error": ?[]const u8 = null,
};

/// An app of a wasmkeep.toml on a node of its own.
pub const App = struct {
    /// Where the app answers, the same through every death. A request that comes while a node
    /// is dead waits for the next one.
    url: []const u8,

    process: std.process.Child,
    said: std.Io.File.Reader,
    buffer: [8192]u8,
    /// What lives as long as the app, and what as long as one run of a test.
    whole: std.heap.ArenaAllocator,
    run: std.heap.ArenaAllocator,

    /// Builds the project (a wasmkeep.toml, or its directory) and starts it: for a test that
    /// `withApp` does not suit. `defer app.deinit()` ends it, and `try app.finish()` has to be
    /// the test's last line, or a death that never came passes.
    pub fn start(project: []const u8, options: Options) Error!*App {
        const app = try gpa.create(App);
        errdefer gpa.destroy(app);
        app.whole = .init(gpa);
        errdefer app.whole.deinit();
        app.run = .init(gpa);
        const arena = app.whole.allocator();

        const named = std.testing.environ.getPosix("WASMKEEP_BIN") orelse "";
        return app.startOf(if (named.len > 0) named else "wasmkeep", arena, project, options);
    }

    fn startOf(app: *App, program: []const u8, arena: std.mem.Allocator, project: []const u8, options: Options) Error!*App {
        var argv: std.ArrayList([]const u8) = .empty;
        try argv.appendSlice(arena, &.{ program, "test-kit", "--project", project });
        for (options.values) |value| try argv.append(arena, try std.mem.concat(arena, u8, &.{ "--value=", value }));
        try argv.append(arena, "--");
        try argv.appendSlice(arena, options.serve);
        app.process = std.process.spawn(io, .{ .argv = argv.items, .stdin = .pipe, .stdout = .pipe }) catch |e|
            return fail("the test kit needs the wasmkeep command, on PATH or named by WASMKEEP_BIN (here {s}): {t}", .{ program, e });
        errdefer app.end();
        app.said = app.process.stdout.?.readerStreaming(io, &app.buffer);
        const ready = (try app.line(arena)).ready;
        if (ready == null or ready.?.form != form) {
            return fail(misfit, .{});
        }
        app.url = ready.?.url;
        return app;
    }

    fn line(app: *App, arena: std.mem.Allocator) Error!Said {
        const text = (app.said.interface.takeDelimiter('\n') catch null) orelse
            return fail("the test kit ended: its log is above", .{});
        const said = std.json.parseFromSliceLeaky(Said, arena, text, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        }) catch |e| return fail("the kit's line is not understood ({t}): {s}", .{ e, text });
        if (said.@"error") |wrong| return fail("{s}", .{wrong});
        return said;
    }

    fn ask(app: *App, asked: anytype) Error!Said.Ok {
        const arena = app.run.allocator();
        const text = try std.json.Stringify.valueAlloc(arena, asked, .{});
        // One that ended says so in its next line.
        app.process.stdin.?.writeStreamingAll(io, text) catch {};
        app.process.stdin.?.writeStreamingAll(io, "\n") catch {};
        return (try app.line(arena)).ok;
    }

    /// The end of its input ends the kit, and its node.
    fn end(app: *App) void {
        app.process.stdin.?.close(io);
        app.process.stdin = null;
        _ = app.process.wait(io) catch {};
    }

    /// Ends the app. It cannot fail a test: `finish` does, before it.
    pub fn deinit(app: *App) void {
        app.end();
        app.run.deinit();
        app.whole.deinit();
        gpa.destroy(app);
    }

    /// Fails if a death that was asked for has not come: the test would have tested nothing.
    pub fn finish(app: *App) Error!void {
        const status = try app.ask(.{ .do = "status" });
        if (status.armed) |armed| {
            return fail("the node was to die at a write of {s}, and that actor saved nothing since", .{armed.actor});
        }
    }

    /// Kills the node at the next durable write of `actor` ("orders/main"), once. The next one
    /// starts by itself, with an empty disk: what it has is what the bucket has.
    pub fn nodeDies(app: *App, at: Moment, actor: []const u8) Error!void {
        const moment = if (at == .before_save) "before-save" else "after-save";
        _ = try app.ask(.{ .do = "die", .at = moment, .actor = actor });
    }

    /// Kills the node now, and returns when the next one is there.
    pub fn nodeDiesNow(app: *App) Error!void {
        _ = try app.ask(.{ .do = "die", .at = "now" });
    }

    /// How many nodes have died.
    pub fn deaths(app: *App) Error!usize {
        const status = try app.ask(.{ .do = "status" });
        return if (status.deaths == .array) status.deaths.array.items.len else 0;
    }

    /// Sends it once. A request that has no body by its method cannot carry one.
    pub fn send(app: *App, request: Request) Error!Response {
        const arena = app.run.allocator();
        if (request.body.len > 0 and !request.method.requestHasBody()) {
            return fail("a {t} carries no body here", .{request.method});
        }
        const url = try std.mem.concat(arena, u8, &.{ app.url, request.path });
        // It runs beside this, which ends it when its time is over.
        var over: std.Io.Event = .unset;
        var sent = io.concurrent(sendTo, .{ arena, url, request, &over }) catch return error.OutOfMemory;
        over.waitTimeout(io, .{ .duration = minute }) catch {};
        return sent.cancel(io) catch |e| if (e == error.OutOfMemory) error.OutOfMemory else error.NoAnswer;
    }

    fn sendTo(arena: std.mem.Allocator, url: []const u8, request: Request, over: *std.Io.Event) !Response {
        defer over.set(io);
        var client: std.http.Client = .{ .allocator = gpa, .io = io };
        defer client.deinit();
        var sending = try client.request(request.method, try .parse(url), .{
            .extra_headers = request.headers,
            .headers = .{ .accept_encoding = .omit },
            .redirect_behavior = .unhandled,
            .keep_alive = false,
        });
        defer sending.deinit();
        if (request.method.requestHasBody()) {
            sending.transfer_encoding = .{ .content_length = request.body.len };
            var body = try sending.sendBodyUnflushed(&.{});
            try body.writer.writeAll(request.body);
            try body.end();
            try sending.connection.?.flush();
        } else try sending.sendBodiless();
        var answer = try sending.receiveHead(&.{});
        const status = @backingInt(answer.head.status);
        const length = answer.head.content_length;
        const body = try answer.reader(&.{}).allocRemaining(arena, .unlimited);
        // std.http takes one that was cut for a whole one.
        if (length) |whole| if (request.method != .HEAD and body.len != whole) return error.Cut;
        return .{ .status = status, .body = body };
    }

    /// Sends it until an answer comes, a minute at most: as a client does that may send the
    /// same again.
    pub fn sendUntilAnswered(app: *App, request: Request) Error!Response {
        const began = std.Io.Clock.awake.now(io);
        while (true) {
            return app.send(request) catch |e| {
                if (e != error.NoAnswer or began.untilNow(io, .awake).toSeconds() >= minute.raw.toSeconds()) return e;
                io.sleep(.fromMilliseconds(10), .awake) catch {};
                continue;
            };
        }
    }

    /// `send` of a GET: once.
    pub fn get(app: *App, path: []const u8) Error!Response {
        return app.send(.{ .path = path });
    }
};

/// Starts the project, hands it to `run` with `context`, and ends it. It returns the error of
/// `run`; and `error.TestKit` if a death that was asked for has not come, or if the kit cannot
/// say: the test would have tested nothing.
pub fn withApp(
    project: []const u8,
    options: Options,
    context: anytype,
    comptime run: fn (@TypeOf(context), *App) anyerror!void,
) anyerror!void {
    const app = try App.start(project, options);
    defer app.deinit();
    try run(context, app);
    try app.finish();
}

/// Runs `run` twice without a death, and then once for each death that can come: before each
/// write that the app saved in the first run, and after it. Each run has the app as it was
/// deployed. Allow some 3 s for each. `context` is handed to each.
///
/// Write the test as its clients behave: one that has no answer sends the same again. And
/// have it save the same each time: no random number of requests, no alarm that may come or
/// not. It returns an error when something is wrong, as std.testing's do: a panic ends all.
///
/// It returns that error, after a line that says where the node died; and `error.TestKit` if
/// the app does not save the same in each run, or nothing. If the machine stood still, or was
/// too busy, meanwhile, the run is made again; the third time it says so, and nothing of the app.
pub fn everyDeath(
    project: []const u8,
    options: Options,
    context: anytype,
    comptime run: fn (@TypeOf(context), *App) anyerror!void,
) anyerror!void {
    const app = try App.start(project, options);
    defer app.deinit();
    var said = try app.ask(.{ .do = "case" });
    while (said.case != null) {
        _ = app.run.reset(.free_all);
        const wrong: ?anyerror = if (run(context, app)) null else |e| e;
        said = try app.ask(.{ .do = "case", .failed = wrong != null });
        if (said.says) |text| return fail("{s}", .{text});
        const e = wrong orelse continue;
        if (said.failed) |text| {
            fail("{s}", .{text}) catch {};
            return e;
        }
        // It is made again, or the kit has no word for it.
        if (said.case == null) return fail(misfit, .{});
    }
    if (said.deaths != .integer) return fail(misfit, .{});
    if (said.deaths.integer == 0) {
        return fail("the app saved nothing in this test, so no node died", .{});
    }
}

//! The client of a big room (ADR 0040), over the C SDK's
//! (`wasmkeep_patterns.h`): one ordered stream for more sockets than one actor
//! holds. The room, its pusher, edges, relays and directory are classes in Rust
//! or TypeScript; this publishes into a room and reads its history.
//!
//! ```zig
//! const lobby = wk.room.Client.init("room/lobby");
//! // Keyed by the caller's request: published again after a failure, it is
//! // kept once.
//! var at: [1]wk.room.Position = undefined;
//! try lobby.publish(&.{.of("hello", key)}, &at);
//!
//! var page = try lobby.history(.{ .after = at[0] });
//! defer page.deinit();
//! for (0..page.len()) |i| _ = page.at(i).body;
//! ```
//!
//! A browser joins through a front, which hands its WebSocket to the edge that has
//! the client:
//!
//! ```zig
//! // Authorize the client first.
//! if (req.isWebSocket()) return lobby.join("directory/bg:lobby", client, null);
//! ```
const std = @import("std");
const c = @import("wasmkeep_c");
const wk = @import("wasmkeep.zig");

/// Why a call failed; `lastError()` and `lastStatus()` say more.
/// - `Refused`: the room's status is not 200 (400: an invalid request; 503: it
///   could not);
/// - `Invalid`: its answer is not one this SDK can read;
/// - `Call`: the call got no answer (what was published may be there), or `join`
///   cannot be made as it was asked.
pub const Error = error{ Refused, Invalid, Call };

var last: c.wk_room_error = .{};

/// The last failure's message (valid until the next failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

/// The room's status for the last failure (0: the call failed, or its answer
/// could not be read).
pub fn lastStatus() u16 {
    return last.status;
}

fn failed() Error {
    if (last.status != 0) return error.Refused;
    return if (last.called) error.Invalid else error.Call;
}

/// A place in the ordered stream: its epoch `e` and its number `n`.
pub const Position = c.wk_room_position;

/// An epoch and the number before its first.
pub const Epoch = c.wk_room_epoch;

/// What `Client.disconnect` did, as the edges count it: connections of this client that
/// were `closed` for good (4403), and those `moved` (4801) because the edge had slept since
/// and no longer knew whose they were. These join again by themselves within 2 s and miss
/// nothing; this client is refused.
pub const Disconnected = c.wk_room_disconnected;

fn slice(b: c.wk_bytes) []const u8 {
    return if (b.len == 0) "" else b.ptr[0..b.len];
}

/// A message to publish: at most 64 KiB, and an id of at most 64 bytes. A room
/// that still holds a message with this id keeps that one, and answers its
/// position.
pub const Publish = extern struct {
    raw: c.wk_room_publish_message,

    pub fn of(body: []const u8, id: ?[]const u8) Publish {
        var raw = std.mem.zeroes(c.wk_room_publish_message);
        raw.body = .{ .ptr = body.ptr, .len = body.len };
        if (id) |i| {
            raw.id = .{ .ptr = i.ptr, .len = i.len };
            raw.has_id = true;
        }
        return .{ .raw = raw };
    }
};

/// A message of the room; `at` is when it was published (ms since the Unix
/// epoch).
pub const Message = struct {
    position: Position,
    at: u64,
    id: ?[]const u8,
    body: []const u8,
};

/// A page of the room's messages; call `deinit` when done.
pub const History = struct {
    raw: c.wk_room_history_page,

    /// The room's last position.
    pub fn head(self: *const History) Position {
        return self.raw.head;
    }

    /// Numbers of the reader's epoch above `base` were lost.
    pub fn lost(self: *const History) ?Epoch {
        return if (self.raw.has_lost) self.raw.lost else null;
    }

    /// The room no longer holds all that came after the reader's position: the
    /// page starts here, at the oldest it holds.
    pub fn reset(self: *const History) ?Position {
        return if (self.raw.has_reset) self.raw.reset else null;
    }

    /// There is more after this page.
    pub fn more(self: *const History) bool {
        return self.raw.more;
    }

    pub fn len(self: *const History) usize {
        return self.raw.count;
    }

    pub fn at(self: *const History, i: usize) Message {
        std.debug.assert(i < self.raw.count);
        const m = self.raw.messages[i];
        return .{ .position = m.position, .at = m.at, .id = if (m.has_id) slice(m.id) else null, .body = slice(m.body) };
    }

    pub fn deinit(self: *History) void {
        c.wk_room_history_free(&self.raw);
    }
};

/// Which messages `history` reads; without `after` or `last`, none: the room's
/// head alone.
pub const HistoryOptions = struct {
    /// The messages after this position (`.{ .e = 1, .n = 0 }`: from the first).
    after: ?Position = null,
    /// The last messages, this many (not with `after`).
    last: ?u32 = null,
    /// The most messages: 1 to 2,000. A page is also at most 256 KiB.
    limit: u32 = 2000,
};

/// A page as JSON; call `deinit` when done.
pub const Json = struct {
    raw: c.wk_call_response,

    pub fn bytes(self: *const Json) []const u8 {
        return slice(self.raw.body);
    }

    pub fn deinit(self: *Json) void {
        c.wk_call_response_free(&self.raw);
    }
};

/// Reaches one room; a plain value, copy it freely. Authorize what you publish
/// first: the room takes it as it is. Never call it from an edge or a relay.
pub const Client = struct {
    raw: c.wk_room,

    /// The room `address` (`class/name`, borrowed). Its pusher is the class
    /// `pusher` with the room's name: `room/lobby` has `pusher/lobby`.
    pub fn init(address: [*:0]const u8) Client {
        return .{ .raw = c.wk_room_client(address) };
    }

    /// The room's pusher (borrowed), when it is another.
    pub fn withPusher(self: Client, pusher: [*:0]const u8) Client {
        var out = self;
        out.raw.pusher = pusher;
        return out;
    }

    /// The answer that hands `client`'s WebSocket to the edge of the room that has it:
    /// return it from a front, to a request that `isWebSocket`. `directory` is the
    /// address of the room's directory, and `after` the browser's last position.
    /// Authorize the client first, and give it a name. A room that nobody opened
    /// before is made on its pusher's alarm, so a first join can fail until that ran;
    /// the reconnecting client tries again.
    pub fn join(self: *const Client, directory: [*:0]const u8, client: [*:0]const u8, after: ?Position) Error!c.wk_response {
        const position = after orelse std.mem.zeroes(Position);
        var out: c.wk_response = undefined;
        if (!c.wk_room_join(&self.raw, directory, client, if (after == null) null else &position, &out, &last)) return failed();
        return out;
    }

    /// Closes every connection that `client` has to the room, for an app that takes its
    /// access away. **Let the front refuse the client first:** a client that is closed
    /// joins again. For 30 s more the edge refuses it too, for a join that the front
    /// allowed a moment before; an edge that moves or restarts forgets that, so call again
    /// after 30 s where it matters. An edge that was not reached is an error: ask again.
    pub fn disconnect(self: *const Client, client: [*:0]const u8) Error!Disconnected {
        var out: Disconnected = undefined;
        if (!c.wk_room_disconnect(&self.raw, client, &out, &last)) return failed();
        return out;
    }

    /// Publishes 1 to 64 messages (at most 256 KiB in all), in order and
    /// together; `out[i]` is the position of `messages[i]`. After a failure
    /// they may be published: only messages with an id can be published again
    /// and be kept once.
    pub fn publish(self: *const Client, messages: []const Publish, out: []Position) Error!void {
        std.debug.assert(out.len == messages.len);
        if (!c.wk_room_publish(&self.raw, @ptrCast(messages.ptr), messages.len, out.ptr, &last)) return failed();
    }

    pub fn history(self: *const Client, options: HistoryOptions) Error!History {
        const after = options.after orelse std.mem.zeroes(Position);
        const n: i64 = if (options.last) |n| n else -1;
        var h: History = undefined;
        if (!c.wk_room_history(&self.raw, if (options.after == null) null else &after, options.limit, n, &h.raw, &last)) return failed();
        return h;
    }

    /// The page after a position (null: the head alone) as the JSON that
    /// `@wasmkeep/sdk/room-client` reads in a browser, to answer unread: the
    /// room renders it, at most `limit` messages, 256, and about 64 KiB of
    /// bodies.
    pub fn historyJson(self: *const Client, position: ?Position, limit: u32) Error!Json {
        const after = position orelse std.mem.zeroes(Position);
        var out: Json = undefined;
        if (!c.wk_room_history_json(&self.raw, if (position == null) null else &after, limit, &out.raw, &last)) return failed();
        return out;
    }
};

/// What the app says of a request to a room: a `status`, or the client's `name`.
pub const Access = struct {
    /// 401 for nobody signed in, 403 for one who is not in this room, as for a room that
    /// the app does not have. The page's client then stops. 0: `name` may read.
    status: u16 = 0,
    /// The user's, as `disconnect` takes it. One with a zero byte is none.
    name: [:0]const u8 = "",
    /// Publishes too.
    write: bool = false,
};

/// How `serve` serves the app's rooms to its pages.
pub const Rooms = struct {
    /// Where they are: `/rooms/` for `/rooms/<room>/join`, `history` and `publish`.
    path: [:0]const u8,
    /// Who asks, and what they may do in `room`. **Answer 403 for a room that your app does
    /// not have,** as a room is made by the first who gets in. Read the session here; the
    /// page's cookies come with every one of the three. An access with neither a name nor
    /// one of the two statuses is a fault of the app: it is logged, the page gets 500, and
    /// the room is not asked.
    who: *const fn (room: [:0]const u8, req: *wk.Request) Access,
    /// What is published for a text that the page sent: put the author in here, never trust
    /// one that the page writes. It is copied. null refuses the text (422). As it came,
    /// without this.
    message: ?*const fn (text: []const u8, name: [:0]const u8, room: [:0]const u8) ?[]const u8 = null,
    /// Other sites whose pages may use the rooms (`https://app.example`), with their user's
    /// cookies: their browsers are told so (CORS). **Such a page then acts as that user in
    /// every room that `who` allows.** Never `null`, which any page can be. The front's own
    /// may always; without `Host` from your proxy, name it here.
    origins: []const [*:0]const u8 = &.{},
};

const Serving = struct {
    req: *wk.Request,
    rooms: *const Rooms,

    fn who(room: [*c]const u8, _: [*c]c.wk_request, context: ?*anyopaque) callconv(.c) c.wk_room_access {
        const self: *Serving = @ptrCast(@alignCast(context.?));
        const access = self.rooms.who(std.mem.span(room), self.req);
        // C reads a name to its first zero byte, which would be somebody else's: no name then.
        if (std.mem.indexOfScalar(u8, access.name, 0) != null) return .{ .status = 0, .name = "", .write = false };
        return .{ .status = access.status, .name = access.name.ptr, .write = access.write };
    }

    fn message(text: c.wk_bytes, name: [*c]const u8, room: [*c]const u8, context: ?*anyopaque, out: [*c]c.wk_bytes) callconv(.c) bool {
        const self: *Serving = @ptrCast(@alignCast(context.?));
        const said = self.rooms.message.?(slice(text), std.mem.span(name), std.mem.span(room)) orelse return false;
        // The C SDK frees it.
        const copy = std.heap.c_allocator.dupe(u8, said) catch @panic("out of memory");
        out.* = .{ .ptr = copy.ptr, .len = copy.len };
        return true;
    }
};

/// Answers a page's request to a room: the join, the history and the publish of
/// `@wasmkeep/sdk/browser`. null if the request is not for one: go on with yours.
///
/// ```zig
/// fn who(room: [:0]const u8, req: *wk.Request) wk.room.Access {
///     const user = session(req) orelse return .{ .status = 401 }; // yours
///     if (!std.mem.eql(u8, room, "lobby")) return .{ .status = 403 };
///     return .{ .name = user, .write = true };
/// }
/// // The author is who you say, not who the page says.
/// if (wk.room.serve(req, .{ .path = "/rooms/", .who = who, .message = line })) |answer| return answer;
/// ```
///
/// The room `lobby` is `room/lobby`, with its map at `directory/bg:lobby`, as a release's
/// `big-room.wasm` has them by default.
pub fn serve(req: *wk.Request, rooms: Rooms) ?c.wk_response {
    var serving = Serving{ .req = req, .rooms = &rooms };
    const raw = c.wk_rooms{
        .path = rooms.path.ptr,
        .who = Serving.who,
        .message = if (rooms.message == null) null else Serving.message,
        .origins = @ptrCast(rooms.origins.ptr),
        .origin_count = rooms.origins.len,
        .context = &serving,
    };
    var out: c.wk_response = undefined;
    return if (c.wk_rooms_serve(req.raw, &raw, &out)) out else null;
}

/// Closes every connection that `name` has to the room `room` of `serve`: see
/// `Client.disconnect`, and let `who` refuse them first.
pub fn disconnect(room: [*:0]const u8, name: [*:0]const u8) Error!Disconnected {
    var out: Disconnected = undefined;
    if (!c.wk_rooms_disconnect(room, name, &out, &last)) return failed();
    return out;
}

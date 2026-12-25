//! Redis and Valkey through a binding the app declares (ADR 0032), over the C
//! SDK's (`wasmkeep_connect.h`: add `wasmkeep_connect.c` to the build): one
//! command (`command`), several in one round trip (`pipeline`), or several run
//! together as `MULTI` ... `EXEC` (`atomic`), on a connection the node keeps in a
//! pool. The app names the binding (`[connections.cache]` with `kind = "redis"`
//! in `wasmkeep.toml`); the node holds the URL and its password, and never hands
//! them over.
//!
//! ```zig
//! // A write keyed by the caller's request: run again after an unknown
//! // outcome, it lands once.
//! var set = try wk.redis.command("cache", &.{ "SET", key, token, "NX", "EX", "3600" }, .{});
//! defer set.deinit();
//!
//! var replies: [2]wk.redis.Reply = undefined;
//! try wk.redis.atomic("cache", &.{
//!     .of(&.{ .of("INCR"), .of("visits") }),
//!     .of(&.{ .of("EXPIRE"), .of("visits"), .of("60") }),
//! }, .{}, &replies);
//! defer for (&replies) |*r| r.deinit();
//! const visits = replies[0].value().int();
//! ```
//!
//! The host never sends a command twice: a retry is the caller's, and a write
//! retried after an unknown outcome (`lastFailure()`) must be keyed (`SET key
//! value NX`).
//!
//! A component that calls none of these imports no `wasmkeep:connect/redis`. One
//! that does is deployed only once every node of the app carries the Redis
//! connector.
const std = @import("std");
const c = @import("wasmkeep_c");

/// Why a call failed; `wk.lastError()` says it in words, and `lastFailure()`
/// what it means for a retry.
/// - `Server`: the server answered an error to `command` (`WRONGTYPE ...`): a
///   plain command did not run; a script or a function may have written;
/// - `NotAllowed`: the binding does not exist, is not a Redis binding, this
///   class is not listed, it has no URL, or the command was refused before
///   anything was sent. In `atomic`, the server refused the block or a command
///   while queueing: none of it ran;
/// - `Unavailable`: nothing of the call ran: safe to retry;
/// - `Timeout`: the deadline passed after the call was sent: an unknown
///   outcome;
/// - `UnknownOutcome`: the connection broke once a byte may have left. In
///   `atomic`, the block ran whole or not at all;
/// - `TooLarge`: the request or the answer passed a limit. A request over a
///   limit is not sent; an answer over a limit is read after the commands ran.
pub const Error = error{ Server, NotAllowed, Unavailable, Timeout, UnknownOutcome, TooLarge };

fn failed() Error {
    const kinds = .{
        .{ "server", error.Server },
        .{ "not-allowed", error.NotAllowed },
        .{ "unavailable", error.Unavailable },
        .{ "timeout", error.Timeout },
        .{ "too-large", error.TooLarge },
    };
    const kind = std.mem.span(c.wk_error_kind());
    inline for (kinds) |k| if (std.mem.eql(u8, kind, k[0])) return k[1];
    return error.UnknownOutcome;
}

/// What the last failure means.
pub const Failure = struct {
    raw: c.wk_redis_error,

    /// What the call changes may have happened: run it again only if it is
    /// keyed.
    pub fn unknownOutcome(self: *const Failure) bool {
        return self.raw.unknown_outcome;
    }

    /// Nothing of the call reached the server: running it again cannot run it
    /// twice.
    pub fn safeToRetry(self: *const Failure) bool {
        return self.raw.safe_to_retry;
    }
};

pub fn lastFailure() Failure {
    return .{ .raw = c.wk_redis_last_error() };
}

/// A reply, or a part of one; it lives until the reply's `deinit`.
pub const Value = struct {
    raw: c.wk_redis_value,

    pub const Kind = enum { nil, status, integer, double, boolean, bulk, array, map, err };

    pub fn kind(self: Value) Kind {
        return switch (self.raw.type) {
            c.WK_REDIS_STATUS => .status,
            c.WK_REDIS_INTEGER => .integer,
            c.WK_REDIS_DOUBLE => .double,
            c.WK_REDIS_BOOLEAN => .boolean,
            c.WK_REDIS_BULK => .bulk,
            c.WK_REDIS_ARRAY => .array,
            c.WK_REDIS_MAP => .map,
            c.WK_REDIS_ERROR => .err,
            else => .nil,
        };
    }

    fn bytes(self: Value) []const u8 {
        return if (self.raw.as.text.len == 0) "" else self.raw.as.text.ptr[0..self.raw.as.text.len];
    }

    /// A bulk string (as the server stored it: not always UTF-8) or a simple
    /// one (`OK`); null for any other reply, a key that does not exist among
    /// them.
    pub fn text(self: Value) ?[]const u8 {
        return switch (self.kind()) {
            .bulk, .status => self.bytes(),
            else => null,
        };
    }

    /// An integer reply.
    pub fn int(self: Value) ?i64 {
        return if (self.kind() == .integer) self.raw.as.integer else null;
    }

    /// An error in the place of a reply: one command's of several, or an item
    /// of a script's table. The server's first word (when it is 1 to 16 letters
    /// `A-Z`, else `ERR`), then the node's own text: match on the word.
    pub fn err(self: Value) ?[]const u8 {
        return if (self.kind() == .err) self.bytes() else null;
    }

    /// The items of an array, the pairs of a map; 0 for any other reply.
    pub fn len(self: Value) usize {
        return self.raw.count;
    }

    /// An array's item.
    pub fn at(self: Value, i: usize) Value {
        std.debug.assert(self.kind() == .array and i < self.raw.count);
        return .{ .raw = self.raw.items[i] };
    }

    /// A map's pair, in the server's order.
    pub fn pair(self: Value, i: usize) struct { key: Value, value: Value } {
        std.debug.assert(self.kind() == .map and i < self.raw.count);
        return .{ .key = .{ .raw = self.raw.items[2 * i] }, .value = .{ .raw = self.raw.items[2 * i + 1] } };
    }
};

/// A command's reply; call `deinit` when done.
pub const Reply = extern struct {
    raw: c.wk_redis_reply,

    pub fn value(self: *const Reply) Value {
        return .{ .raw = self.raw.value };
    }

    pub fn deinit(self: *Reply) void {
        c.wk_redis_reply_free(&self.raw);
    }
};

/// What a call takes.
pub const Options = struct {
    /// 0: 2,000; never past the event's deadline.
    timeout_ms: u32 = 0,
};

/// One command, its name first: `&.{ "SET", "k", "v", "NX" }`.
pub fn command(binding: [*:0]const u8, args: []const []const u8, options: Options) Error!Reply {
    var few: [16]c.wk_bytes = undefined;
    const many = args.len > few.len;
    const wire = if (many) std.heap.c_allocator.alloc(c.wk_bytes, args.len) catch @panic("out of memory") else few[0..args.len];
    defer if (many) std.heap.c_allocator.free(wire);
    for (args, wire) |a, *w| w.* = .{ .ptr = a.ptr, .len = a.len };
    var reply: Reply = undefined;
    if (!c.wk_redis_command_v(&reply.raw, binding, wire.ptr, wire.len, options.timeout_ms)) return failed();
    return reply;
}

/// An argument of one command of several.
pub const Arg = extern struct {
    raw: c.wk_bytes,

    pub fn of(bytes: []const u8) Arg {
        return .{ .raw = .{ .ptr = bytes.ptr, .len = bytes.len } };
    }
};

/// One command of several, its name first: `.of(&.{ .of("INCR"), .of("k") })`.
pub const Command = extern struct {
    raw: c.wk_redis_command_args,

    pub fn of(args: []const Arg) Command {
        return .{ .raw = .{ .args = @ptrCast(args.ptr), .count = args.len } };
    }
};

/// Several commands in one round trip, in order, not atomic: another client's
/// command can run between two of them. `out[i]` is what `commands[i]` answered,
/// or the server's error (`Value.err`). A refused command refuses the whole call
/// before anything is sent. At most 100. Call `deinit` on each of `out`.
pub fn pipeline(binding: [*:0]const u8, commands: []const Command, options: Options, out: []Reply) Error!void {
    std.debug.assert(out.len == commands.len);
    if (!c.wk_redis_pipeline(binding, @ptrCast(commands.ptr), commands.len, options.timeout_ms, @ptrCast(out.ptr))) return failed();
}

/// The same as `MULTI` ... `EXEC`: run together, with no other client's command
/// between them. As in Redis, a command that fails at run time does not undo the
/// others; one refused while queueing runs none of them (`error.NotAllowed`).
pub fn atomic(binding: [*:0]const u8, commands: []const Command, options: Options, out: []Reply) Error!void {
    std.debug.assert(out.len == commands.len);
    if (!c.wk_redis_atomic(binding, @ptrCast(commands.ptr), commands.len, options.timeout_ms, @ptrCast(out.ptr))) return failed();
}

//! A sharded map's admin (ADR 0049), over the C SDK's
//! (`wasmkeep_patterns.h`): setup, split, merge, boundary moves, status,
//! and the keeper's policy; and its operator, which checks and repairs it
//! after a restore. The app's key-value calls on the map are `wk.kv.MapClient`.
//!
//! ```zig
//! const admin = wk.shard.Admin.init("kv", "users");
//! _ = try admin.setup(4);
//! var st = try admin.summary();
//! defer st.deinit();
//! // st.raw.keeper, st.map(), st.raw.auto_status
//! ```
//!
//! Expose these calls only behind the application's access rule.
const std = @import("std");
const c = @import("wasmkeep_c");
const directory = @import("directory.zig");

/// The most shards a map has.
pub const max_shape: u64 = c.WK_SHARD_MAX_SHAPE;

/// Why a call failed; `lastError()` says more.
/// - `Closed`: the key's range stayed closed (moving) for the retry time;
/// - `NotBuilt`: setup or a boundary move did not finish in its time; run
///   it again;
/// - `Busy`: a change is in progress;
/// - `Refused`: not set up, a stale request, no entry at that lo, or a
///   change's refusal;
/// - `Forbidden`, `Conflict` (made before with other arguments), `Invalid`
///   (the request or the reply), `Storage` (the actor's database), `Call`
///   (the call failed, or another status).
pub const Error = error{ Closed, NotBuilt, Busy, Refused, Forbidden, Conflict, Invalid, Storage, Call };

var last: c.wk_shard_error = .{};

/// The last failure's message (valid until the next failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

fn failed() Error {
    return switch (last.kind) {
        c.WK_SHARD_CLOSED => error.Closed,
        c.WK_SHARD_NOT_BUILT => error.NotBuilt,
        c.WK_SHARD_BUSY => error.Busy,
        c.WK_SHARD_REFUSED => error.Refused,
        c.WK_SHARD_FORBIDDEN => error.Forbidden,
        c.WK_SHARD_CONFLICT => error.Conflict,
        c.WK_SHARD_INVALID => error.Invalid,
        c.WK_SHARD_STORAGE => error.Storage,
        else => error.Call,
    };
}

/// The shard setup(n) gives a point, with no call; null if n is not 1 to
/// `max_shape`.
pub fn shapeShard(n: u64, point: u64) ?u64 {
    var out: u64 = 0;
    return if (c.wk_shard_shape_shard(n, point, &out)) out else null;
}

/// When the keeper splits or merges a shard (ADR 0049).
pub const Policy = c.wk_shard_policy;

/// The ADR's default policy.
pub fn defaultPolicy() Policy {
    return c.wk_shard_default_policy();
}

/// Why `policy` could flap or is out of bounds; null if none.
pub fn checkPolicy(policy: *const Policy) ?[]const u8 {
    const why = c.wk_shard_policy_check(policy);
    return if (why == null) null else std.mem.sliceTo(why, 0);
}

/// The keeper's policy and its state ("off", "on", "stopped"); call
/// `deinit` when done.
pub const AutoStatus = struct {
    raw: c.wk_shard_auto_status,

    pub fn state(self: *const AutoStatus) []const u8 {
        return std.mem.sliceTo(self.raw.state, 0);
    }

    pub fn deinit(self: *AutoStatus) void {
        c.wk_shard_auto_status_free(&self.raw);
    }
};

/// What the admin read: the keeper's view (`raw.keeper`), the map, and as
/// each call reads them the policy (`raw.auto_status`), the source's view
/// of the change in progress (`raw.source`) and each shard's size
/// (`raw.shards`); call `deinit` when done.
pub const Status = struct {
    raw: c.wk_shard_admin_status,

    /// The map read, borrowed: valid until `deinit`; do not deinit it.
    pub fn map(self: *const Status) directory.Map {
        return .{ .raw = self.raw.map };
    }

    pub fn deinit(self: *Status) void {
        c.wk_shard_admin_status_free(&self.raw);
    }
};

/// What the operator answers; call `deinit` when done.
pub const Answer = struct {
    raw: c.wk_map_answer,

    /// A line of the report; its first word says of which kind it is.
    pub const Finding = struct {
        text: []const u8,
        /// The map is not clean because of it.
        blocks: bool,
    };

    /// Nothing is left to do, but to lift the hold. Never with rows in
    /// `newer`.
    pub fn clean(self: *const Answer) bool {
        return self.raw.clean;
    }

    pub fn len(self: *const Answer) usize {
        return self.raw.line_count;
    }

    pub fn line(self: *const Answer, i: usize) Finding {
        const l = self.raw.lines[i];
        return .{ .text = std.mem.span(l.text), .blocks = l.blocks };
    }

    /// What to do next, in words. The calls that it names are Rust's.
    pub fn advice(self: *const Answer) []const [*c]const u8 {
        return if (self.raw.advice_count == 0) &.{} else self.raw.advice[0..self.raw.advice_count];
    }

    /// `repair` stopped, and did nothing more: rows that the map leaves
    /// behind, one text for a range. Export and compare them, then repair
    /// with `accept`.
    pub fn newer(self: *const Answer) []const [*c]const u8 {
        return if (self.raw.newer_count == 0) &.{} else self.raw.newer[0..self.raw.newer_count];
    }

    /// Exactly those rows, as `repair` takes them.
    pub fn accept(self: *const Answer) []const u8 {
        return bytes(self.raw.accept);
    }

    /// Not empty: `repair` has more to do than one call has time for, and
    /// `waits` says what for.
    pub fn again(self: *const Answer) []const u8 {
        return bytes(self.raw.again);
    }

    pub fn waits(self: *const Answer) []const u8 {
        return std.mem.span(self.raw.waits);
    }

    fn bytes(b: c.wk_bytes) []const u8 {
        if (b.len == 0) return "";
        return @as([*]const u8, @ptrCast(b.ptr))[0..b.len];
    }

    pub fn deinit(self: *Answer) void {
        c.wk_map_answer_free(&self.raw);
    }
};

/// The operator of a map: `map-operator.wasm` of a release, which checks and
/// repairs it after a restore. A plain value, copy it freely. Expose it only
/// behind the application's access rule.
pub const Operator = struct {
    raw: c.wk_map_operator,

    /// The operator, in the class `operator`, of `map` of the shard class
    /// `class` (both borrowed). Usable at comptime.
    pub fn init(class: [*:0]const u8, map: [*:0]const u8) Operator {
        return .{ .raw = .{ .names = .{
            .class_name = class,
            .map = map,
            .directory_class = "directory",
        } } };
    }

    pub fn withDirectoryClass(self: Operator, class: [*:0]const u8) Operator {
        var out = self;
        out.raw.names.directory_class = class;
        return out;
    }

    /// Reads every part of the map, and says what is wrong and what to do
    /// about it: after a restore, with the map held. `highest` is the highest
    /// shard number that `wasmkeep actor list --map` prints; without it the
    /// answer is never clean. Changes nothing.
    pub fn check(self: *const Operator, highest: ?u64) Error!Answer {
        var a: Answer = .{ .raw = .{} };
        const h = highest orelse 0;
        if (!c.wk_map_operator_check(&self.raw, if (highest != null) &h else null, &a.raw, &last)) return failed();
        return a;
    }

    /// Repairs a held map, until it is clean or what is left is yours. If it
    /// stops with rows in `newer`, it has changed nothing more: export those
    /// shards, compare, and call it with `accept`. It goes on only if they are
    /// still exactly those rows. A call takes up to 20 s: if `again` is not
    /// empty, call it with that, and with the same `accept`, in another event.
    /// The first call has neither (""). After an error, keep the map held and
    /// call it again.
    pub fn repair(self: *const Operator, highest: u64, accept: []const u8, again: []const u8) Error!Answer {
        var a: Answer = .{ .raw = .{} };
        if (!c.wk_map_operator_repair(&self.raw, highest, borrowed(accept), borrowed(again), &a.raw, &last)) return failed();
        return a;
    }

    /// The rows to delete: at most `rows`, as they were read from the shard's
    /// incarnation `of`.
    pub const Drop = struct { rows: u64, of: [*:0]const u8 };

    /// Clears a range that a repair set aside, as the advice writes it out:
    /// served again by its shard (null), or its rows deleted. Answers what a
    /// check says then.
    pub fn clearAside(self: *const Operator, highest: u64, shard: u64, lo: u64, drop: ?Drop) Error!Answer {
        var a: Answer = .{ .raw = .{} };
        const d: c.wk_map_drop = if (drop) |x| .{ .rows = x.rows, .of = x.of } else .{};
        if (!c.wk_map_operator_clear_aside(&self.raw, highest, shard, lo, if (drop != null) &d else null, &a.raw, &last)) return failed();
        return a;
    }

    fn borrowed(b: []const u8) c.wk_bytes {
        return .{ .ptr = b.ptr, .len = b.len };
    }
};

/// The operator's and the app's calls on a map; a plain value, copy it
/// freely.
pub const Admin = struct {
    raw: c.wk_shard_admin,

    /// The map `map` (a-z, 0-9, _, -, at most 48) of the shard class
    /// `class`, with the directory class `directory` (both borrowed).
    /// Usable at comptime, so an admin can be a container-level constant.
    pub fn init(class: [*:0]const u8, map: [*:0]const u8) Admin {
        return .{ .raw = .{
            .names = .{ .class_name = class, .map = map, .directory_class = "directory" },
            .io = null,
        } };
    }

    /// The directory class (every participant must agree).
    pub fn withDirectoryClass(self: Admin, class: [*:0]const u8) Admin {
        var out = self;
        out.raw.names.directory_class = class;
        return out;
    }

    /// The map, from its directory.
    pub fn entries(self: *const Admin) Error!directory.Map {
        var m: directory.Map = .{ .raw = .{} };
        if (!c.wk_shard_admin_entries(&self.raw, &m.raw, &last)) return failed();
        return m;
    }

    /// Sets the map up with n shards; returns the entry count.
    /// `error.NotBuilt` if it did not finish in this call's time.
    pub fn setup(self: *const Admin, n: u64) Error!u64 {
        var have: u64 = 0;
        if (!c.wk_shard_admin_setup(&self.raw, n, &have, &last)) return failed();
        return have;
    }

    /// Starts splitting the entry at `lo` at `at`; returns the change's op.
    pub fn split(self: *const Admin, lo: u64, at: u64) Error!u64 {
        var op: u64 = 0;
        if (!c.wk_shard_admin_split(&self.raw, lo, at, &op, &last)) return failed();
        return op;
    }

    /// Asks the shard serving the entry at `lo` to give all of it to its left
    /// neighbour (`keep_right`: to its right one).
    pub fn merge(self: *const Admin, lo: u64, keep_right: bool) Error!u64 {
        var op: u64 = 0;
        if (!c.wk_shard_admin_merge(&self.raw, lo, keep_right, &op, &last)) return failed();
        return op;
    }

    /// Moves the boundary at the end of the entry at `lo` to `at`.
    pub fn moveBoundary(self: *const Admin, lo: u64, at: u64) Error!void {
        if (!c.wk_shard_admin_move_boundary(&self.raw, lo, at, &last)) return failed();
    }

    /// Cancels the change `op` (what `split` or `merge` answered, or `status`
    /// says); false if it is not in progress. After an error it is not known
    /// whether it is cancelled: call it again.
    pub fn cancel(self: *const Admin, op: u64) Error!bool {
        var cancelled = false;
        if (!c.wk_shard_admin_cancel(&self.raw, op, &cancelled, &last)) return failed();
        return cancelled;
    }

    fn read(self: *const Admin, comptime f: anytype) Error!Status {
        var s: Status = .{ .raw = .{} };
        if (!f(&self.raw, &s.raw, &last)) return failed();
        return s;
    }

    /// The keeper, the map and the policy: no call to a shard.
    pub fn summary(self: *const Admin) Error!Status {
        return self.read(c.wk_shard_admin_summary);
    }

    /// The keeper, the source's view of the change in progress and the map.
    pub fn source(self: *const Admin) Error!Status {
        return self.read(c.wk_shard_admin_source);
    }

    /// The map and the size of each shard it names (one call per shard).
    pub fn sizes(self: *const Admin) Error!Status {
        return self.read(c.wk_shard_admin_sizes);
    }

    /// `source` and `sizes`: every shard is asked.
    pub fn status(self: *const Admin) Error!Status {
        return self.read(c.wk_shard_admin_get_status);
    }

    /// The keeper's policy (a keeper before 0.17 reads as off).
    pub fn policy(self: *const Admin) Error!AutoStatus {
        var s: AutoStatus = .{ .raw = .{} };
        if (!c.wk_shard_admin_policy(&self.raw, &s.raw, &last)) return failed();
        return s;
    }

    /// Gives the map a policy.
    pub fn auto(self: *const Admin, p: Policy) Error!AutoStatus {
        var s: AutoStatus = .{ .raw = .{} };
        if (!c.wk_shard_admin_auto(&self.raw, &p, &s.raw, &last)) return failed();
        return s;
    }

    /// Turns the policy off.
    pub fn autoOff(self: *const Admin) Error!AutoStatus {
        var s: AutoStatus = .{ .raw = .{} };
        if (!c.wk_shard_admin_auto_off(&self.raw, &s.raw, &last)) return failed();
        return s;
    }
};

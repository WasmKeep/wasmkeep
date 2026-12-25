//! A sharded map's admin (ADR 0049), over the C SDK's
//! (`wasmkeep_patterns.h`): setup, split, merge, boundary moves, status,
//! check and repair after a restore, and the keeper's policy. The app's
//! key-value calls on the map are `wk.kv.MapClient`.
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
/// The most shards check visits.
pub const max_checked: u64 = c.WK_SHARD_MAX_CHECKED;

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

/// What check found; call `deinit` when done.
pub const Report = struct {
    raw: c.wk_shard_report,

    /// Clean only when the highest shard number was given and no line
    /// blocks.
    pub fn clean(self: *const Report) bool {
        return c.wk_shard_report_clean(&self.raw);
    }

    pub fn len(self: *const Report) usize {
        return self.raw.line_count;
    }

    /// Line i as the shared vectors write it, into buf; cut short (never
    /// past buf) when buf is too small, empty when buf is empty.
    pub fn line(self: *const Report, i: usize, buf: []u8) []const u8 {
        if (buf.len == 0) return buf[0..0];
        _ = c.wk_shard_line_format(&self.raw.lines[i], buf.ptr, buf.len);
        // Bounded by buf: the formatter terminates inside it whenever buf is not empty.
        return std.mem.sliceTo(buf, 0);
    }

    pub fn deinit(self: *Report) void {
        c.wk_shard_report_free(&self.raw);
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

    /// Starts merging the entry at `lo` into its left neighbour
    /// (`keep_right`: the merged entry is this entry's shard's).
    pub fn merge(self: *const Admin, lo: u64, keep_right: bool) Error!u64 {
        var op: u64 = 0;
        if (!c.wk_shard_admin_merge(&self.raw, lo, keep_right, &op, &last)) return failed();
        return op;
    }

    /// Moves the boundary at the end of the entry at `lo` to `at`.
    pub fn moveBoundary(self: *const Admin, lo: u64, at: u64) Error!void {
        if (!c.wk_shard_admin_move_boundary(&self.raw, lo, at, &last)) return failed();
    }

    /// Cancels the change in progress; false if none is. After an error it is
    /// not known whether it is cancelled: read `status` before you call it
    /// again. The second call is for the change that is in progress then, which
    /// can be another.
    pub fn cancel(self: *const Admin) Error!bool {
        var cancelled = false;
        if (!c.wk_shard_admin_cancel(&self.raw, &cancelled, &last)) return failed();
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

    /// Reads, after a restore, shards 0 to `highest` (null: those the map
    /// names), the keeper and the directory. Never clean without highest.
    pub fn check(self: *const Admin, highest: ?u64) Error!Report {
        var r: Report = .{ .raw = .{} };
        const h = highest orelse 0;
        if (!c.wk_shard_admin_check(&self.raw, if (highest != null) &h else null, &r.raw, &last)) return failed();
        return r;
    }

    /// Runs check and the repair's rule until the report is clean, with no
    /// change left to end (#835), or nothing more can be done by it; returns the last report.
    pub fn repair(self: *const Admin, highest: u64) Error!Report {
        var r: Report = .{ .raw = .{} };
        if (!c.wk_shard_admin_repair(&self.raw, highest, &r.raw, &last)) return failed();
        return r;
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

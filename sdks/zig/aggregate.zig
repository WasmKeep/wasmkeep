//! An aggregation tree's client (ADR 0047), over the C SDK's
//! (`wasmkeep_patterns.h`): adds go to a leaf chosen by the key, reads go
//! to the root.
//!
//! ```zig
//! const views = wk.aggregate.Client.init("views").routeLeaves(16);
//! try views.setup(16); // once
//! try views.add("visitor-7", &.{.{ .series = "page:/home", .amount = 1 }});
//! var totals: [1]wk.aggregate.Total = undefined;
//! try views.read(&.{"page:/home"}, &totals);
//! // totals[0].count, totals[0].sum (null if never seen)
//! ```
const std = @import("std");
const c = @import("wasmkeep_c");
const directory = @import("directory.zig");

/// The most leaves a tree has.
pub const max_leaves: u32 = c.WK_AGGREGATE_MAX_LEAVES;
/// The most amounts one add carries.
pub const max_amounts: usize = c.WK_AGGREGATE_MAX_AMOUNTS;
/// The most series one read asks for.
pub const max_read: usize = c.WK_AGGREGATE_MAX_READ;

/// Why a call failed; `lastError()` says more.
/// - `Invalid`: a bad name, series or count, or a reply that does not
///   decode;
/// - `Forbidden`: the node refused the caller;
/// - `Conflict`: a setup to fewer leaves than the tree has;
/// - `Full`: the leaf's series are full (and the next leaf's, for an add);
/// - `Call`: the call failed or the node answered another status; an add
///   may then have been counted.
pub const Error = error{ Invalid, Forbidden, Conflict, Full, Call };

var last: c.wk_aggregate_error = .{};

/// The last failure's message (valid until the next failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

fn failed() Error {
    return switch (last.kind) {
        c.WK_AGGREGATE_INVALID => error.Invalid,
        c.WK_AGGREGATE_FORBIDDEN => error.Forbidden,
        c.WK_AGGREGATE_CONFLICT => error.Conflict,
        c.WK_AGGREGATE_FULL => error.Full,
        else => error.Call,
    };
}

/// One series' signed amount in an add.
pub const Amount = struct {
    series: [*:0]const u8,
    amount: i64,
};

/// A series' add count and signed sum, each saturating; null for a series
/// never seen.
pub const Total = ?Sum;
pub const Sum = struct { count: u64, sum: i64 };

/// The leaf Leaves(n) picks for a point (`(point * n) >> 64`); null if n
/// is not 1 to `max_leaves`.
pub fn leafFor(point: u64, n: u32) ?u32 {
    const i = c.wk_aggregate_leaf_for(point, n);
    return if (i < 0) null else @intCast(i);
}

/// A page of series in byte order; call `deinit` when done.
pub const Page = struct {
    raw: c.wk_aggregate_page,

    pub fn len(self: *const Page) usize {
        return self.raw.count;
    }

    pub fn series(self: *const Page, i: usize) []const u8 {
        return std.mem.sliceTo(self.raw.series[i], 0);
    }

    pub fn total(self: *const Page, i: usize) Total {
        const t = self.raw.totals[i];
        return .{ .count = t.count, .sum = t.sum };
    }

    /// Another page follows: ask again after the last series.
    pub fn more(self: *const Page) bool {
        return self.raw.more;
    }

    pub fn deinit(self: *Page) void {
        c.wk_aggregate_page_free(&self.raw);
    }
};

/// The root's own counters.
pub const Stats = c.wk_aggregate_stats;

/// Reaches one tree; a plain value, copy it freely. The route decides only
/// how evenly the leaves are loaded, never what is counted. An add the
/// leaf provably never ran goes to the next leaf, once; an add that may
/// have run is never sent again.
pub const Client = struct {
    raw: c.wk_aggregate,

    /// The tree `tree` (borrowed), the classes `leaf`, `sum` and
    /// `directory`, the route Leaves(1). Usable at comptime, as are the
    /// builders but `routeSnapshot`.
    pub fn init(tree: [*:0]const u8) Client {
        return .{ .raw = .{
            .tree = tree,
            .leaf_class = "leaf",
            .sum_class = "sum",
            .directory_class = "directory",
            .route = c.WK_AGGREGATE_ROUTE_LEAVES,
            .leaves = 1,
            .snapshot = null,
        } };
    }

    /// The node classes (every participant must agree).
    pub fn withClasses(self: Client, leaf: [*:0]const u8, sum: [*:0]const u8, dir: [*:0]const u8) Client {
        var out = self;
        out.raw.leaf_class = leaf;
        out.raw.sum_class = sum;
        out.raw.directory_class = dir;
        return out;
    }

    /// Leaf `(point * n) >> 64` of n, with no call: n must be the count
    /// setup gave, or fewer.
    pub fn routeLeaves(self: Client, n: u32) Client {
        var out = self;
        out.raw.route = c.WK_AGGREGATE_ROUTE_LEAVES;
        out.raw.leaves = n;
        return out;
    }

    /// The leaf a copy of the tree's map names, with no call; `map` is
    /// borrowed, keep it alive.
    pub fn routeSnapshot(self: Client, map: *const directory.Map) Client {
        var out = self;
        c.wk_aggregate_route_snapshot(&out.raw, &map.raw);
        return out;
    }

    /// Ask the tree's directory for each add's leaf: one more call per add.
    pub fn routeDirectory(self: Client) Client {
        var out = self;
        out.raw.route = c.WK_AGGREGATE_ROUTE_DIRECTORY;
        return out;
    }

    /// The amounts as the C SDK takes them; more than `max_amounts` stay
    /// out of buf, and the C SDK refuses the count before any call.
    fn toC(amounts: []const Amount, buf: *[max_amounts]c.wk_aggregate_amount) []c.wk_aggregate_amount {
        const n = @min(amounts.len, max_amounts);
        for (amounts[0..n], 0..) |a, i| buf[i] = .{ .series = a.series, .amount = a.amount };
        return buf[0..n];
    }

    /// Adds each amount once to the leaf `key` routes to.
    pub fn add(self: *const Client, key: []const u8, amounts: []const Amount) Error!void {
        var buf: [max_amounts]c.wk_aggregate_amount = undefined;
        const raw = toC(amounts, &buf);
        if (!c.wk_aggregate_add(&self.raw, .{ .ptr = key.ptr, .len = key.len }, raw.ptr, amounts.len, &last))
            return failed();
    }

    /// `add`, answered once the bucket holds the add.
    pub fn addDurable(self: *const Client, key: []const u8, amounts: []const Amount) Error!void {
        var buf: [max_amounts]c.wk_aggregate_amount = undefined;
        const raw = toC(amounts, &buf);
        if (!c.wk_aggregate_add_durable(&self.raw, .{ .ptr = key.ptr, .len = key.len }, raw.ptr, amounts.len, &last))
            return failed();
    }

    /// Grows the tree to `leaves` leaves; fewer than it has is
    /// `error.Conflict`.
    pub fn setup(self: *const Client, leaves: u32) Error!void {
        if (!c.wk_aggregate_setup(&self.raw, leaves, &last)) return failed();
    }

    /// The root's totals of each series into `out` (as long as `series`),
    /// late by a flush or two.
    pub fn read(self: *const Client, series: []const [*:0]const u8, out: []Total) Error!void {
        std.debug.assert(out.len >= series.len);
        // More than max_read: the C SDK refuses the count before any call.
        var raw: [max_read]c.wk_aggregate_total = undefined;
        if (!c.wk_aggregate_read(&self.raw, @ptrCast(series.ptr), series.len, &raw, &last)) return failed();
        for (raw[0..series.len], 0..) |t, i| out[i] = if (t.present) .{ .count = t.count, .sum = t.sum } else null;
    }

    /// The series starting with `prefix`, in byte order, after `after`
    /// (null: from the start), at most `limit` (1 to 1,024).
    pub fn list(self: *const Client, prefix: [*:0]const u8, after: ?[*:0]const u8, limit: u32) Error!Page {
        var p: Page = .{ .raw = .{} };
        if (!c.wk_aggregate_list(&self.raw, prefix, after, limit, &p.raw, &last)) return failed();
        return p;
    }

    /// The root's own counters, not collected from descendants.
    pub fn stats(self: *const Client) Error!Stats {
        var s: Stats = .{};
        if (!c.wk_aggregate_get_stats(&self.raw, &s, &last)) return failed();
        return s;
    }
};

//! A directory actor's map (ADR 0040): the client side, over the C SDK's
//! (`wasmkeep_patterns.h`). A map gives each range of the 64-bit points
//! to one actor; a key's point is `point(key)`, the same in every SDK.
//!
//! ```zig
//! const dir = wk.directory.Client.init("directory/shard:users");
//! var map = try dir.entries();
//! defer map.deinit();
//! if (map.lookup(wk.directory.point("user:42"))) |e| {
//!     // e.target, e.lo, e.hi (null: to the end)
//! }
//! ```
const std = @import("std");
const c = @import("wasmkeep_c");

fn toBytes(s: []const u8) c.wk_bytes {
    return .{ .ptr = s.ptr, .len = s.len };
}

/// Why a call failed; `lastError()`, `lastStatus()` and `lastVersion()`
/// say more.
/// - `Invalid`: an invalid request, or a reply this SDK cannot read (400);
/// - `Forbidden`: the caller does not own the directory (403);
/// - `NoMap`: the directory has no map yet (404);
/// - `Conflict`: a version conflict; `lastVersion()` is the map's (409);
/// - `Call`: the call failed, or another status.
pub const Error = error{ Invalid, Forbidden, NoMap, Conflict, Call };

var last: c.wk_directory_error = .{};

/// The last failure's message (valid until the next failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

/// The directory's status for the last failure (0: the call failed).
pub fn lastStatus() u16 {
    return last.status;
}

/// The map's version for the last `error.Conflict`.
pub fn lastVersion() u64 {
    return last.version;
}

fn failed() Error {
    return switch (last.status) {
        400 => error.Invalid,
        403 => error.Forbidden,
        404 => error.NoMap,
        409 => error.Conflict,
        else => error.Call,
    };
}

/// A key's point: FNV-1a 64 of its bytes, then a 64-bit finalizer.
pub fn point(key: []const u8) u64 {
    return c.wk_directory_point(toBytes(key));
}

/// One range of a map.
pub const Entry = struct {
    lo: u64,
    /// The end (exclusive); null for the end of the points (2^64).
    hi: ?u64,
    /// The actor that takes the range (`class/name`).
    target: []const u8,
    /// The map version that last changed the entry.
    version: u64,
    meta: []const u8,

    pub fn fromC(e: c.wk_directory_entry) Entry {
        return .{
            .lo = e.lo,
            .hi = if (e.unbounded) null else e.hi,
            .target = std.mem.sliceTo(e.target, 0),
            .version = e.version,
            .meta = if (e.meta.len == 0) "" else e.meta.ptr[0..e.meta.len],
        };
    }

    pub fn contains(self: Entry, p: u64) bool {
        return self.lo <= p and (self.hi == null or p < self.hi.?);
    }
};

/// A map: its version and its entries in lo order, which cover every
/// point once. Call `deinit` when done.
pub const Map = struct {
    raw: c.wk_directory_map,

    pub fn version(self: *const Map) u64 {
        return self.raw.version;
    }

    pub fn len(self: *const Map) usize {
        return self.raw.count;
    }

    pub fn at(self: *const Map, i: usize) Entry {
        return Entry.fromC(self.raw.entries[i]);
    }

    /// The entry `p` falls in.
    pub fn lookup(self: *const Map, p: u64) ?Entry {
        const e = c.wk_directory_map_lookup(&self.raw, p);
        return if (e == null) null else Entry.fromC(e[0]);
    }

    pub fn deinit(self: *Map) void {
        c.wk_directory_map_free(&self.raw);
    }
};

/// Reaches one directory actor; a plain value, copy it freely. No
/// lookup cache.
pub const Client = struct {
    raw: c.wk_directory,

    /// The directory `address` (`class/name`, borrowed).
    pub fn init(address: [*:0]const u8) Client {
        return .{ .raw = .{ .address = address } };
    }

    /// The whole map.
    pub fn entries(self: *const Client) Error!Map {
        var m: Map = .{ .raw = .{} };
        if (!c.wk_directory_entries(&self.raw, &m.raw, &last)) return failed();
        return m;
    }

    /// The entry `p` falls in, and the map's version.
    pub fn lookup(self: *const Client, p: u64) Error!Map {
        var m: Map = .{ .raw = .{} };
        if (!c.wk_directory_lookup(&self.raw, p, &m.raw, &last)) return failed();
        return m;
    }
};

//! Key-value storage built from actors (ADR 0015): the client side, over
//! the C SDK's (`wasmkeep_kv.h`). Keys are spread over `shards` actors of one
//! class (`<class>/shard-0` ..), chosen by FNV-1a 64 of the key; the shard
//! class is the Rust SDK's (examples/jobs/kv).
//!
//! ```zig
//! const store = wk.kv.Client.init("kv", 8);
//! const v1 = try store.put("user:42", "Ada");
//! if (try store.get("user:42")) |found| {
//!     var entry = found;
//!     defer entry.deinit();
//!     // entry.value, entry.version
//! }
//! _ = try store.compareAndSet("user:42", v1, "Ada L."); // error.Conflict if it moved
//! ```
//!
//! `MapClient` is the same API on a sharded map (ADR 0049) that
//! `wk.shard.Admin` splits and merges while the app writes:
//!
//! ```zig
//! var users = wk.kv.MapClient.init("kv", "users"); // asks the directory
//! defer users.deinit();
//! _ = try users.put("user:42", "Ada"); // error.Closed if its range kept moving
//! ```
const std = @import("std");
const c = @import("wasmkeep_c");
const directory = @import("directory.zig");

fn toBytes(s: []const u8) c.wk_bytes {
    return .{ .ptr = s.ptr, .len = s.len };
}

fn fromBytes(b: c.wk_bytes) []const u8 {
    return if (b.len == 0) "" else b.ptr[0..b.len];
}

/// Keys are at most this long (bytes).
pub const max_key_len: usize = c.WK_KV_MAX_KEY_LEN;

/// Why an operation failed; `lastError()` and `lastStatus()` say more.
/// - `Conflict`: a conditional write found another version (or a key
///   where it expected none);
/// - `KeyTooLong`: the key is longer than `max_key_len`;
/// - `Storage`: the shard's database refused the operation;
/// - `Call`: the call to the shard failed; a write may have applied;
/// - `Refused`: the shard answered with an unexpected status;
/// - `Closed` (`MapClient` only): the key's range stayed closed (moving)
///   for the whole retry time; try again.
pub const Error = error{ Conflict, KeyTooLong, Storage, Call, Refused, Closed };

var last: c.wk_kv_error = .{};

/// The last failure's message, worded as in the Rust SDK (valid until
/// the next failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

/// The shard's status for the last `error.Refused` (200: a malformed
/// reply).
pub fn lastStatus() u16 {
    return last.status;
}

fn failed() Error {
    return switch (last.kind) {
        c.WK_KV_CONFLICT => error.Conflict,
        c.WK_KV_KEY_TOO_LONG => error.KeyTooLong,
        c.WK_KV_STORAGE => error.Storage,
        c.WK_KV_CALL => error.Call,
        c.WK_KV_CLOSED => error.Closed,
        else => error.Refused,
    };
}

/// What a conditional write expects to find.
pub const Expect = union(enum) {
    any,
    absent,
    version: u64,

    fn toC(self: Expect) c.wk_kv_expect {
        return switch (self) {
            .any => c.wk_kv_expect_any(),
            .absent => c.wk_kv_expect_absent(),
            .version => |v| c.wk_kv_expect_version(v),
        };
    }
};

/// Options for `Client.putWith`.
pub const PutOptions = struct {
    expect: Expect = .any,
    /// Expire the key this many milliseconds after the write.
    ttl_ms: ?u64 = null,
    /// Return only once the write is durable; false acknowledges once
    /// committed on the shard's node.
    durable: bool = true,
};

/// A stored value; call `deinit` when done.
pub const Entry = struct {
    value: []const u8,
    /// Changes on every write, never reused within a shard.
    version: u64,
    /// When it expires (ms since the Unix epoch), if it does.
    expires_at: ?u64,
    raw: c.wk_kv_entry,

    fn fromC(raw: c.wk_kv_entry) Entry {
        return .{
            .value = fromBytes(raw.value),
            .version = raw.version,
            .expires_at = if (raw.expires_at == 0) null else raw.expires_at,
            .raw = raw,
        };
    }

    pub fn deinit(self: *Entry) void {
        c.wk_kv_entry_free(&self.raw);
        self.value = "";
    }
};

/// Keys from `Client.list`; call `deinit` when done.
pub const Keys = struct {
    raw: c.wk_kv_keys,

    pub fn len(self: *const Keys) usize {
        return self.raw.count;
    }

    pub fn at(self: *const Keys, i: usize) []const u8 {
        return fromBytes(self.raw.keys[i]);
    }

    pub fn deinit(self: *Keys) void {
        c.wk_kv_keys_free(&self.raw);
    }
};

/// The shard (0-based) that holds `key` among `shards` (zero counts as
/// one); matches the Rust SDK.
pub fn shardFor(key: []const u8, shards: u32) u32 {
    return c.wk_kv_shard_for(toBytes(key), shards);
}

/// Reaches the shards of one class: a plain value, copy it freely.
pub const Client = struct {
    raw: c.wk_kv,

    /// Keys over `shards` actors of `class` (at least one); every
    /// caller must use the same count. `class` is borrowed. Usable at
    /// comptime, so a client can be a container-level constant.
    pub fn init(class: [*:0]const u8, shards: u32) Client {
        return .{ .raw = .{ .class_name = class, .shards = @max(shards, 1), .cache_ms = 0 } };
    }

    /// Serve `get` from this instance's cache for up to `max_age_ms`;
    /// this actor's own writes through the client update it. Any write to
    /// a key, through a client with or without a cache, drops its cached
    /// entry first. The cache holds at most 4,096 entries and 4 MiB; a
    /// larger value is not cached.
    pub fn withReadCache(self: Client, max_age_ms: u64) Client {
        var out = self;
        out.raw.cache_ms = max_age_ms;
        return out;
    }

    fn found(result: c_int, raw: c.wk_kv_entry) Error!?Entry {
        if (result < 0) return failed();
        if (result == 0) return null;
        return Entry.fromC(raw);
    }

    /// The entry at `key` (null if absent), from the read cache if one
    /// is set and fresh.
    pub fn get(self: *const Client, key: []const u8) Error!?Entry {
        var raw: c.wk_kv_entry = .{};
        return found(c.wk_kv_get(&self.raw, toBytes(key), &raw, &last), raw);
    }

    /// The entry at `key`, always asking the shard.
    pub fn getFresh(self: *const Client, key: []const u8) Error!?Entry {
        var raw: c.wk_kv_entry = .{};
        return found(c.wk_kv_get_fresh(&self.raw, toBytes(key), &raw, &last), raw);
    }

    /// Stores `value` at `key` (durably); returns the new version.
    pub fn put(self: *const Client, key: []const u8, value: []const u8) Error!u64 {
        return self.putWith(key, value, .{});
    }

    /// Stores `value` with `options`; returns the new version.
    pub fn putWith(self: *const Client, key: []const u8, value: []const u8, options: PutOptions) Error!u64 {
        const raw: c.wk_kv_put_options = .{
            .expect = options.expect.toC(),
            .has_ttl = options.ttl_ms != null,
            .ttl_ms = options.ttl_ms orelse 0,
            .local = !options.durable,
        };
        var version: u64 = 0;
        if (!c.wk_kv_put_with(&self.raw, toBytes(key), toBytes(value), &raw, &version, &last)) return failed();
        return version;
    }

    /// Stores `value` only if `key` is at `expected` (null: absent);
    /// `error.Conflict` otherwise.
    pub fn compareAndSet(self: *const Client, key: []const u8, expected: ?u64, value: []const u8) Error!u64 {
        const expect: Expect = if (expected) |v| .{ .version = v } else .absent;
        return self.putWith(key, value, .{ .expect = expect });
    }

    /// Removes `key`; true if it was there.
    pub fn delete(self: *const Client, key: []const u8) Error!bool {
        var removed = false;
        if (!c.wk_kv_delete(&self.raw, toBytes(key), &removed, &last)) return failed();
        return removed;
    }

    /// Removes `key` only if it holds `version`; `error.Conflict`
    /// otherwise.
    pub fn deleteIf(self: *const Client, key: []const u8, version: u64) Error!bool {
        var removed = false;
        if (!c.wk_kv_delete_if(&self.raw, toBytes(key), version, &removed, &last)) return failed();
        return removed;
    }

    /// Up to `limit` keys starting with `prefix`, in byte order, after
    /// `after` (exclusive) if given. Asks every shard.
    pub fn list(self: *const Client, prefix: []const u8, after: ?[]const u8, limit: u32) Error!Keys {
        var keys: Keys = .{ .raw = .{} };
        const a = toBytes(after orelse "");
        const after_ptr: [*c]const c.wk_bytes = if (after != null) &a else null;
        if (!c.wk_kv_list(&self.raw, toBytes(prefix), after_ptr, limit, &keys.raw, &last)) return failed();
        return keys;
    }
};

/// Which shard answered a map client's last key request (`class/name`, until its
/// next request), and under which map version: null from a shard before 0.16.1.
pub const Answered = struct {
    shard: []const u8,
    version: ?u64,
};

/// The key-value API on a sharded map (ADR 0049): keys spread over the
/// shards of a map that `wk.shard.Admin` splits and merges while the app
/// writes. A shard's refusal (moved, closed) was not run, so the client
/// reads the map and sends the request again, for at most the retry time,
/// then returns `error.Closed`; a write that may have run is never sent
/// again. No read cache. Not a plain value: keep it in one place, and call
/// `deinit` (it owns a snapshot route's map).
pub const MapClient = struct {
    raw: c.wk_kv_map,

    /// The map `map` of the shard class `class` (both borrowed), the
    /// directory class `directory`, the route Directory, a retry time of
    /// 10 s.
    pub fn init(class: [*:0]const u8, map: [*:0]const u8) MapClient {
        return .{ .raw = c.wk_kv_map_client(class, map) };
    }

    /// The directory class (every participant must agree), borrowed.
    pub fn directoryClass(self: *MapClient, class: [*:0]const u8) void {
        self.raw.names.directory_class = class;
    }

    /// Deprecated: it is `directoryClass`, as in every SDK; this name goes in
    /// 0.21.
    pub const withDirectoryClass = directoryClass;

    /// Guess the shard setup(n) gave the key, with no call.
    pub fn routeShape(self: *MapClient, n: u64) void {
        c.wk_kv_map_route_shape(&self.raw, n);
    }

    /// A copy of `map`, refreshed when a shard says the map moved past it.
    pub fn routeSnapshot(self: *MapClient, map: *const directory.Map) void {
        c.wk_kv_map_route_snapshot(&self.raw, &map.raw);
    }

    /// Ask the directory for each key's shard (the default).
    pub fn routeDirectory(self: *MapClient) void {
        c.wk_kv_map_route_directory(&self.raw);
    }

    /// An independent client (a snapshot route's map is copied deeply);
    /// call `deinit` on both. Never copy a `MapClient` by assignment: the
    /// copies would share one snapshot.
    pub fn clone(self: *const MapClient) MapClient {
        return .{ .raw = c.wk_kv_map_copy(&self.raw) };
    }

    /// How long a request follows the map through refusals.
    pub fn retryFor(self: *MapClient, ms: u64) void {
        self.raw.retry_for_ms = ms;
    }

    /// Which shard answered the last key request (`get`, a write or a delete),
    /// and under which map version; null if no shard's answer came. A conflict
    /// is an answer.
    pub fn lastAnswered(self: *const MapClient) ?Answered {
        const a = c.wk_kv_map_last_answered(&self.raw);
        if (a.shard == null) return null;
        return .{ .shard = std.mem.span(a.shard), .version = if (a.has_version) a.version else null };
    }

    /// Deprecated: it is `lastAnswered`, as in every SDK, which has the map's
    /// version too; this name goes in 0.21.
    pub fn answered(self: *const MapClient) []const u8 {
        return if (self.lastAnswered()) |a| a.shard else "";
    }

    pub fn deinit(self: *MapClient) void {
        c.wk_kv_map_free(&self.raw);
    }

    /// The entry at `key` (null if absent).
    pub fn get(self: *MapClient, key: []const u8) Error!?Entry {
        var raw: c.wk_kv_entry = .{};
        return Client.found(c.wk_kv_map_get(&self.raw, toBytes(key), &raw, &last), raw);
    }

    /// Stores `value` at `key` (durably); returns the new version.
    pub fn put(self: *MapClient, key: []const u8, value: []const u8) Error!u64 {
        return self.putWith(key, value, .{});
    }

    /// Stores `value` with `options`; returns the new version.
    pub fn putWith(self: *MapClient, key: []const u8, value: []const u8, options: PutOptions) Error!u64 {
        const raw: c.wk_kv_put_options = .{
            .expect = options.expect.toC(),
            .has_ttl = options.ttl_ms != null,
            .ttl_ms = options.ttl_ms orelse 0,
            .local = !options.durable,
        };
        var version: u64 = 0;
        if (!c.wk_kv_map_put_with(&self.raw, toBytes(key), toBytes(value), &raw, &version, &last)) return failed();
        return version;
    }

    /// Stores `value` only if `key` is at `expected` (null: absent).
    pub fn compareAndSet(self: *MapClient, key: []const u8, expected: ?u64, value: []const u8) Error!u64 {
        const expect: Expect = if (expected) |v| .{ .version = v } else .absent;
        return self.putWith(key, value, .{ .expect = expect });
    }

    /// Removes `key`; true if it was there.
    pub fn delete(self: *MapClient, key: []const u8) Error!bool {
        var removed = false;
        if (!c.wk_kv_map_delete(&self.raw, toBytes(key), &removed, &last)) return failed();
        return removed;
    }

    /// Removes `key` only if it holds `version`.
    pub fn deleteIf(self: *MapClient, key: []const u8, version: u64) Error!bool {
        var removed = false;
        if (!c.wk_kv_map_delete_if(&self.raw, toBytes(key), version, &removed, &last)) return failed();
        return removed;
    }

    /// Up to `limit` keys starting with `prefix`, in byte order, after
    /// `after` (exclusive) if given. Asks every shard the map names, 16 at once, and
    /// waits while a range moves. Not a snapshot across shards.
    pub fn list(self: *MapClient, prefix: []const u8, after: ?[]const u8, limit: u32) Error!Keys {
        var keys: Keys = .{ .raw = .{} };
        const a = toBytes(after orelse "");
        const after_ptr: [*c]const c.wk_bytes = if (after != null) &a else null;
        if (!c.wk_kv_map_list(&self.raw, toBytes(prefix), after_ptr, limit, &keys.raw, &last)) return failed();
        return keys;
    }
};

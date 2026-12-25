//! Files (ADR 0030), over the C SDK's (`wk_blobs_*` in `wasmkeep.h`): kept
//! in the app's part of the bucket, or on the node's disk without one, in the
//! actor's own namespace. No call names another's.
//!
//! ```zig
//! var info = try wk.blobs.put("photos/1.jpg", bytes, .{ .content_type = "image/jpeg", .condition = .absent });
//! defer info.deinit(); // error.Conflict if there is one already
//! if (try wk.blobs.get("photos/1.jpg")) |found| {
//!     var file = found;
//!     defer file.deinit();
//!     // file.info, file.body
//! }
//! var all = wk.blobs.listAll("photos/", .{});
//! defer all.deinit();
//! while (try all.next()) |i| { ... }
//! ```
//!
//! A key is 1 to 512 bytes of `[A-Za-z0-9._~-]` and `/`, in segments that are
//! not empty, `.` or `..`. `get` and `put` take a whole file, up to 16 MiB;
//! `openRead` and `openWrite` take a larger one in parts. A component that calls
//! none of these imports no `wasmkeep:actor/blobs`.
const std = @import("std");
const c = @import("wasmkeep_c");

fn toBytes(s: []const u8) c.wk_bytes {
    return .{ .ptr = s.ptr, .len = s.len };
}

fn fromBytes(b: c.wk_bytes) []const u8 {
    return if (b.len == 0) "" else b.ptr[0..b.len];
}

/// Why a call was refused or failed; `wk.lastError()` says more.
/// - `InvalidKey`: not a key;
/// - `TooLarge`: past a size limit;
/// - `QuotaExceeded`: the app is over its stored-bytes limit;
/// - `Conflict`: a write's condition did not hold;
/// - `NotAllowed`: refused as asked;
/// - `Unavailable`: the bucket or disk failed or did not answer in time, and
///   it is not known whether a write landed: read the file before writing
///   again.
pub const Error = error{ InvalidKey, TooLarge, QuotaExceeded, Conflict, NotAllowed, Unavailable };

fn failed() Error {
    const kinds = .{
        .{ "invalid-key", error.InvalidKey },
        .{ "too-large", error.TooLarge },
        .{ "quota-exceeded", error.QuotaExceeded },
        .{ "conflict", error.Conflict },
        .{ "not-allowed", error.NotAllowed },
    };
    const kind = std.mem.span(c.wk_error_kind());
    inline for (kinds) |k| if (std.mem.eql(u8, kind, k[0])) return k[1];
    return error.Unavailable;
}

/// A file's information. The slices live until `deinit` of what it came from.
pub const Info = struct {
    key: []const u8,
    size: u64,
    /// As given when written; `application/octet-stream` if none was.
    content_type: []const u8,
    /// Opaque: compare, never parse.
    etag: []const u8,
    /// Milliseconds since the epoch, by the bucket's clock.
    modified_ms: u64,
    raw: c.wk_blobs_info,

    fn of(raw: c.wk_blobs_info) Info {
        return .{
            .key = fromBytes(raw.key),
            .size = raw.size,
            .content_type = fromBytes(raw.content_type),
            .etag = fromBytes(raw.etag),
            .modified_ms = raw.modified_ms,
            .raw = raw,
        };
    }

    /// For what `head` and `put` give; an entry of a listing, or a file's
    /// information, goes with it.
    pub fn deinit(self: *Info) void {
        c.wk_blobs_info_free(&self.raw);
    }
};

/// A whole file: its information and its bytes, until `deinit`.
pub const File = struct {
    info: Info,
    body: []const u8,
    raw: c.wk_blobs_file,

    pub fn deinit(self: *File) void {
        c.wk_blobs_file_free(&self.raw);
    }
};

/// When a write is made: whatever is there, only if no file has the key, or
/// only if the file's ETag is this one (`error.Conflict` otherwise).
pub const Condition = union(enum) {
    any,
    absent,
    etag: []const u8,
};

/// What a write stores and when.
pub const PutOptions = struct {
    /// `type/subtype` with optional parameters; `application/octet-stream`
    /// by default.
    content_type: []const u8 = "",
    condition: Condition = .any,

    fn raw(self: PutOptions) c.wk_blobs_put_options {
        return .{
            .content_type = toBytes(self.content_type),
            .if_absent = self.condition == .absent,
            .if_match = switch (self.condition) {
                .etag => |e| toBytes(e),
                else => .{ .ptr = null, .len = 0 },
            },
        };
    }
};

/// The file's information, or null if there is none.
pub fn head(key: []const u8) Error!?Info {
    var raw: c.wk_blobs_info = undefined;
    const got = c.wk_blobs_head(toBytes(key), &raw);
    if (got < 0) return failed();
    return if (got == 0) null else Info.of(raw);
}

/// The whole file, up to 16 MiB (`error.TooLarge` past it), or null.
pub fn get(key: []const u8) Error!?File {
    var raw: c.wk_blobs_file = undefined;
    const got = c.wk_blobs_get(toBytes(key), &raw);
    if (got < 0) return failed();
    if (got == 0) return null;
    return .{ .info = Info.of(raw.info), .body = fromBytes(raw.body), .raw = raw };
}

/// Writes the whole file, up to 16 MiB; returns once it is durable.
pub fn put(key: []const u8, body: []const u8, options: PutOptions) Error!Info {
    var raw: c.wk_blobs_info = undefined;
    const how = options.raw();
    if (!c.wk_blobs_put(toBytes(key), body.ptr, body.len, &how, &raw)) return failed();
    return Info.of(raw);
}

/// The part of a file that `openRead` reads; without a field, all of it.
pub const ReadOptions = struct {
    /// The first byte; past the file's end is `error.NotAllowed`.
    start: u64 = 0,
    /// At most this many bytes; 0: to the file's end.
    length: u64 = 0,
};

/// A file being read in parts, by `openRead`; call `close` when done.
pub const Reader = struct {
    raw: c.wk_blobs_reader,

    /// The file's information, until `close`.
    pub fn info(self: *const Reader) Info {
        return Info.of(self.raw.info);
    }

    /// The next bytes into `buf`, at most 64 KiB at once: how many, 0 at the
    /// end. `error.Unavailable` when the file breaks off before it: what was
    /// read then is not the file.
    pub fn read(self: *Reader, buf: []u8) Error!usize {
        const n = c.wk_blobs_read(&self.raw, buf.ptr, buf.len);
        return if (n < 0) failed() else @intCast(n);
    }

    /// Ends the read, before the file's end too. At most 16 are open at once:
    /// one counts until it is read to its end or closed.
    pub fn close(self: *Reader) void {
        c.wk_blobs_reader_close(&self.raw);
    }
};

/// Opens a file of any size to read in parts, or null if there is none:
///
/// ```zig
/// var file = try wk.blobs.openRead("videos/1.mp4", .{}) orelse return error.Missing;
/// defer file.close();
/// while (true) {
///     const n = try file.read(&buf);
///     if (n == 0) break;
///     hash.update(buf[0..n]);
/// }
/// ```
///
/// The reader works only within the event that opened it. At most 16 are open
/// at once (`error.NotAllowed` past it).
pub fn openRead(key: []const u8, options: ReadOptions) Error!?Reader {
    var r: Reader = undefined;
    const got = c.wk_blobs_open_read(toBytes(key), options.start, options.length, &r.raw);
    if (got < 0) return failed();
    return if (got == 0) null else r;
}

/// A file being written in parts, by `openWrite`; `defer` its `abandon`.
pub const Writer = struct {
    raw: c.wk_blobs_writer,

    /// Adds a part. `error.TooLarge` past the node's limit for one file,
    /// `error.Unavailable` when it has no room to keep the parts: the write is
    /// over then, and nothing is written.
    pub fn write(self: *Writer, part: []const u8) Error!void {
        if (!c.wk_blobs_write(&self.raw, part.ptr, part.len)) return failed();
    }

    /// Makes what was written the file, with the condition; returns once it is
    /// durable. Until then nothing of it can be read. `error.Conflict` when the
    /// condition does not hold. `deinit` what it gives.
    pub fn finish(self: *Writer) Error!Info {
        var raw: c.wk_blobs_info = undefined;
        if (!c.wk_blobs_writer_finish(&self.raw, &raw)) return failed();
        return Info.of(raw);
    }

    /// Gives up a write that is not finished: nothing is written. Frees the
    /// writer: call it last, always. A write neither finished nor given up is
    /// given up when its event ends.
    pub fn abandon(self: *Writer) void {
        c.wk_blobs_writer_abandon(&self.raw);
    }
};

/// Starts writing a file in parts, up to the node's limit for one file
/// (`--max-blob-bytes`, 1 GiB by default; with a condition, 16 MiB):
///
/// ```zig
/// var file = try wk.blobs.openWrite("exports/1.csv", .{ .content_type = "text/csv" });
/// defer file.abandon();
/// for (rows) |row| try file.write(row);
/// var info = try file.finish(); // now it is the file
/// defer info.deinit();
/// ```
///
/// The writer works only within the event that opened it. At most 16 are open
/// at once (`error.NotAllowed` past it).
pub fn openWrite(key: []const u8, options: PutOptions) Error!Writer {
    var w: Writer = undefined;
    const how = options.raw();
    if (!c.wk_blobs_open_write(toBytes(key), &how, &w.raw)) return failed();
    return w;
}

/// Removes the file if it exists; durable when it returns.
pub fn delete(key: []const u8) Error!void {
    if (!c.wk_blobs_delete(toBytes(key))) return failed();
}

/// One page of files, in key order, until `deinit`.
pub const Listing = struct {
    raw: c.wk_blobs_listing,

    pub fn len(self: *const Listing) usize {
        return self.raw.count;
    }

    pub fn at(self: *const Listing, i: usize) Info {
        return Info.of(self.raw.entries[i]);
    }

    /// The `after` of the next page; null at the end.
    pub fn next(self: *const Listing) ?[]const u8 {
        return if (self.raw.next.len == 0) null else fromBytes(self.raw.next);
    }

    pub fn deinit(self: *Listing) void {
        c.wk_blobs_listing_free(&self.raw);
    }
};

/// What a page of a listing takes.
pub const ListOptions = struct {
    /// Keys after this one: a page's `next()`.
    after: ?[]const u8 = null,
    /// At most this many files, 1 to 1,000.
    limit: u32 = 1_000,
};

/// One page of the files whose key starts with `prefix` (as a string: `up`
/// finds `uploads/a`).
pub fn list(prefix: []const u8, options: ListOptions) Error!Listing {
    var page: Listing = undefined;
    const after = options.after orelse "";
    if (!c.wk_blobs_list(toBytes(prefix), toBytes(after), options.limit, &page.raw)) return failed();
    return page;
}

/// Every file whose key starts with `prefix`, page after page of `page_size`.
/// A page may be short, or empty, with more after it: this follows the page's
/// `next()`, not its length. What `next` gives lives until the next `next`.
pub fn listAll(prefix: []const u8, options: struct { page_size: u32 = 1_000 }) ListAll {
    return .{ .prefix = prefix, .page_size = options.page_size };
}

/// The iterator of `listAll`.
pub const ListAll = struct {
    prefix: []const u8,
    page_size: u32,
    page: ?Listing = null,
    i: usize = 0,

    pub fn next(self: *ListAll) Error!?Info {
        while (true) {
            const page = if (self.page) |*p| p else {
                self.page = try list(self.prefix, .{ .limit = self.page_size });
                continue;
            };
            if (self.i < page.len()) {
                self.i += 1;
                return page.at(self.i - 1);
            }
            const after = page.next() orelse return null;
            const more = try list(self.prefix, .{ .after = after, .limit = self.page_size });
            page.deinit();
            self.page = more;
            self.i = 0;
        }
    }

    pub fn deinit(self: *ListAll) void {
        if (self.page) |*p| p.deinit();
        self.page = null;
    }
};

/// How a download link is served.
pub const DownloadOptions = struct {
    /// Seconds the link works: 300 by default, at most 3,600.
    expires_in_secs: u32 = 0,
    /// Shown by the browser instead of downloaded: only for images, audio,
    /// video and plain text (`error.NotAllowed` otherwise).
    @"inline": bool = false,
    /// The download's file name (by default the key's last segment).
    filename: []const u8 = "",
};

/// What a browser must send: `method` to `url`, with exactly these headers,
/// and a body of exactly the size given. Until `deinit`.
pub const Link = struct {
    raw: c.wk_blobs_link,

    pub fn url(self: *const Link) []const u8 {
        return fromBytes(self.raw.url);
    }

    pub fn method(self: *const Link) []const u8 {
        return fromBytes(self.raw.method);
    }

    pub fn headerCount(self: *const Link) usize {
        return self.raw.header_count;
    }

    pub fn header(self: *const Link, i: usize) struct { name: []const u8, value: []const u8 } {
        const h = self.raw.headers[i];
        return .{ .name = fromBytes(h.name), .value = fromBytes(h.value) };
    }

    /// Milliseconds since the epoch; 0 for a download.
    pub fn expiresAtMs(self: *const Link) u64 {
        return self.raw.expires_at_ms;
    }

    pub fn deinit(self: *Link) void {
        c.wk_blobs_link_free(&self.raw);
    }
};

/// A link a browser downloads the file from, without this code (a `GET`).
pub fn linkDownload(key: []const u8, options: DownloadOptions) Error!Link {
    var link: Link = undefined;
    const how = c.wk_blobs_download_options{
        .expires_in_secs = options.expires_in_secs,
        .show_inline = options.@"inline",
        .filename = toBytes(options.filename),
    };
    if (!c.wk_blobs_link_download(toBytes(key), &how, &link.raw)) return failed();
    return link;
}

/// What an upload link allows.
pub const UploadOptions = struct {
    /// The exact size the browser will send.
    size: u64,
    content_type: []const u8,
    /// Seconds the link works: 900 by default, at most 3,600.
    expires_in_secs: u32 = 0,
};

/// A link a browser uploads one new file to, without this code.
pub fn linkUpload(key: []const u8, options: UploadOptions) Error!Link {
    var link: Link = undefined;
    if (!c.wk_blobs_link_upload(
        toBytes(key),
        options.size,
        toBytes(options.content_type),
        options.expires_in_secs,
        &link.raw,
    )) return failed();
    return link;
}

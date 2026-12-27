//! An app's own bucket. Every owned result has deinit.
const std = @import("std");
const c = @import("wasmkeep_c");
const String = [*:0]const u8;

pub const Error = error{ Conflict, Bucket, NotAllowed, Unavailable, Timeout, UnknownOutcome, TooLarge };

fn failed() Error {
    const kind = std.mem.span(c.wk_error_kind());
    const kinds = .{
        .{ "conflict", error.Conflict },
        .{ "bucket", error.Bucket },
        .{ "not-allowed", error.NotAllowed },
        .{ "unavailable", error.Unavailable },
        .{ "timeout", error.Timeout },
        .{ "too-large", error.TooLarge },
    };
    inline for (kinds) |k| if (std.mem.eql(u8, kind, k[0])) return k[1];
    return error.UnknownOutcome;
}

pub const Failure = struct {
    raw: c.wk_s3_error,
    pub fn unknownOutcome(self: *const Failure) bool {
        return self.raw.unknown_outcome;
    }
    pub fn safeToRetry(self: *const Failure) bool {
        return self.raw.safe_to_retry;
    }
    pub fn code(self: *const Failure) []const u8 {
        return std.mem.sliceTo(&self.raw.code, 0);
    }
    pub fn status(self: *const Failure) u16 {
        return self.raw.status;
    }
};

pub fn lastFailure() Failure {
    return .{ .raw = c.wk_s3_last_error() };
}

fn slice(b: c.wk_bytes) []const u8 {
    return if (b.len == 0) "" else b.ptr[0..b.len];
}

pub const Text = struct {
    raw: c.wk_bytes,
    pub fn bytes(self: *const Text) []const u8 {
        return slice(self.raw);
    }
    pub fn deinit(self: *Text) void {
        c.wk_s3_text_free(&self.raw);
    }
};

pub const Object = struct {
    raw: c.wk_s3_object,
    pub fn body(self: *const Object) []const u8 {
        return slice(self.raw.body);
    }
    pub fn etag(self: *const Object) []const u8 {
        return slice(self.raw.etag);
    }
    pub fn contentType(self: *const Object) []const u8 {
        return slice(self.raw.content_type);
    }
    pub fn deinit(self: *Object) void {
        c.wk_s3_object_free(&self.raw);
    }
};

pub const Page = struct {
    raw: c.wk_s3_page,
    pub fn key(self: *const Page, i: usize) []const u8 {
        return slice(self.raw.entries[0..self.raw.count][i].key);
    }
    pub fn etag(self: *const Page, i: usize) []const u8 {
        return slice(self.raw.entries[0..self.raw.count][i].etag);
    }
    pub fn next(self: *const Page) []const u8 {
        return slice(self.raw.next);
    }
    pub fn deinit(self: *Page) void {
        c.wk_s3_page_free(&self.raw);
    }
};

pub const Options = struct { timeout_ms: u32 = 0 };
pub const GetOptions = struct { range: ?c.wk_s3_range = null, timeout_ms: u32 = 0 };
pub const PutOptions = struct {
    content_type: ?String = null,
    if_absent: bool = false,
    if_match: ?String = null,
    timeout_ms: u32 = 0,
};
pub const ListOptions = struct { after: ?String = null, limit: u32 = 0, timeout_ms: u32 = 0 };
pub const DownloadOptions = struct {
    content_type: ?String = null,
    content_disposition: ?String = null,
    seconds: u32 = 0,
    timeout_ms: u32 = 0,
};
pub const UploadOptions = struct { size: u64, content_type: String, seconds: u32 = 0, timeout_ms: u32 = 0 };

pub fn head(binding: String, key: String, o: Options) Error!?Object {
    var result: Object = undefined;
    if (!c.wk_s3_head(&result.raw, binding, key, o.timeout_ms)) return failed();
    return if (result.raw.found) result else null;
}

pub fn get(binding: String, key: String, o: GetOptions) Error!?Object {
    var result: Object = undefined;
    if (!c.wk_s3_get(&result.raw, binding, key, if (o.range) |*r| r else null, o.timeout_ms)) return failed();
    return if (result.raw.found) result else null;
}

pub fn put(binding: String, key: String, body: []const u8, o: PutOptions) Error!Text {
    const options = c.wk_s3_put_options{ .content_type = o.content_type, .if_match = o.if_match, .if_absent = o.if_absent, .timeout_ms = o.timeout_ms };
    var result: Text = undefined;
    if (!c.wk_s3_put(&result.raw, binding, key, body.ptr, body.len, &options)) return failed();
    return result;
}

pub fn delete(binding: String, key: String, o: Options) Error!void {
    if (!c.wk_s3_delete(binding, key, o.timeout_ms)) return failed();
}

pub fn list(binding: String, prefix: String, o: ListOptions) Error!Page {
    var result: Page = undefined;
    if (!c.wk_s3_list(&result.raw, binding, prefix, o.after, o.limit, o.timeout_ms)) return failed();
    return result;
}

pub fn linkDownload(binding: String, key: String, o: DownloadOptions) Error!Text {
    var result: Text = undefined;
    const options = c.wk_s3_download_options{ .content_type = o.content_type, .content_disposition = o.content_disposition, .seconds = o.seconds, .timeout_ms = o.timeout_ms };
    if (!c.wk_s3_link_download(&result.raw, binding, key, &options)) return failed();
    return result;
}

pub fn linkUpload(binding: String, key: String, o: UploadOptions) Error!Text {
    var result: Text = undefined;
    if (!c.wk_s3_link_upload(&result.raw, binding, key, o.size, o.content_type, o.seconds, o.timeout_ms)) return failed();
    return result;
}

//! The S3 questions in connect_langs.rs.
const std = @import("std");
const wk = @import("wasmkeep");
const s3 = wk.s3;
const key = "a//b +.jpg";

fn asked(question: []const u8) s3.Error!wk.Response {
    const Question = enum { put, conflict, lost, head, get, broken, list, download, upload, delete };
    const q = std.meta.stringToEnum(Question, question) orelse return wk.reply(200, "unknown", .{});
    switch (q) {
        .put, .conflict, .lost => {
            const k: [*:0]const u8 = if (q == .put) key else if (q == .lost) "lost" else "conflict";
            var tag = try s3.put("main", k, "abc", .{ .content_type = "image/jpeg", .if_absent = true });
            defer tag.deinit();
            return wk.reply(200, "{s}", .{tag.bytes()});
        },
        .head, .get, .broken => {
            var o = (if (q == .head) try s3.head("main", key, .{}) else try s3.get("main", if (q == .broken) "broken" else key, .{ .range = .{ .offset = 1, .length = 2 } })) orelse return wk.reply(200, "none", .{});
            defer o.deinit();
            return wk.reply(200, "{d} {s}", .{ o.raw.size, if (q == .head) o.contentType() else o.body() });
        },
        .list => {
            var page = try s3.list("main", "a/", .{ .limit = 1 });
            defer page.deinit();
            return wk.reply(200, "{s} {s}", .{ page.key(0), page.next() });
        },
        .download, .upload => {
            var link = if (q == .upload) try s3.linkUpload("main", key, .{ .size = 3, .content_type = "image/jpeg" }) else try s3.linkDownload("main", key, .{});
            defer link.deinit();
            const word: []const u8 = if (q == .upload) "content-length%3Bcontent-type%3Bhost" else "X-Amz-Expires=300&";
            return wk.reply(200, "{}", .{std.mem.find(u8, link.bytes(), word) != null});
        },
        .delete => {
            try s3.delete("main", key, .{});
            return wk.reply(200, "ok", .{});
        },
    }
}

pub fn answer(q: []const u8) wk.Response {
    return asked(q) catch {
        const e = s3.lastFailure();
        return wk.reply(200, "{s} {} {}", .{ wk.lastErrorKind(), e.unknownOutcome(), e.safeToRetry() });
    };
}

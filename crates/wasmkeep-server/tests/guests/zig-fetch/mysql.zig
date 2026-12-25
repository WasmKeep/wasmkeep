//! `GET /mysql/<question>?<table>`: what every SDK's MySQL client must answer
//! alike (../mysql-actor/src/langs.rs is the Rust one;
//! crates/wasmkeep-server/tests/connect_langs.rs asks).
const std = @import("std");
const wk = @import("wasmkeep");
const mysql = wk.mysql;

/// The answer, built up.
var buf: [4096]u8 = undefined;
var len: usize = 0;

fn say(comptime fmt: []const u8, args: anytype) void {
    len += (std.fmt.bufPrint(buf[len..], fmt, args) catch @panic("too long")).len;
}

fn yes(b: bool) []const u8 {
    return if (b) "yes" else "no";
}

fn sayFailed() void {
    const f = mysql.lastFailure();
    say("{s} ", .{wk.lastErrorKind()});
    if (f.code() > 0) say("{d} {s}", .{ f.code(), f.sqlstate() }) else say("- -", .{});
    say(" {s} {s}: {s}", .{ yes(f.unknownOutcome()), yes(f.safeToRetry()), wk.lastError() });
}

fn sayCell(r: *const mysql.Rows, row: usize, col: usize) void {
    if (r.isNull(row, col)) return say("null", .{});
    if (r.int(row, col)) |i| return say("{d}", .{i});
    if (r.uint(row, col)) |i| return say("{d}", .{i});
    if (r.real(row, col)) |x| return say("{d}", .{x});
    const text = r.text(row, col).?;
    if (r.get(row, col).type == wk.c.WK_MYSQL_BYTES) {
        for (text) |b| say("{x:0>2}", .{b});
    } else say("{s}", .{text});
}

fn sayDid(done: mysql.Changed) void {
    if (done.last_insert_id) |id| say("{d} {d}", .{ done.rows, id }) else say("{d} -", .{done.rows});
}

var sql_buf: [3][256]u8 = undefined;

/// `head`, the table, `tail`, NUL-terminated.
fn sql(i: usize, head: []const u8, table: []const u8, tail: []const u8) [*:0]const u8 {
    return (std.fmt.bufPrintSentinel(&sql_buf[i], "{s}{s}{s}", .{ head, table, tail }, 0) catch @panic("too long")).ptr;
}

fn values() mysql.Error!void {
    var r = try mysql.query("main",
        \\SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, CAST(? AS DECIMAL(10,2)),
        \\  CAST(? AS CHAR), CAST(? AS BINARY), JSON_EXTRACT(?, '$'), CAST(? AS DATE),
        \\  CAST(? AS TIME), CAST(? AS DATETIME(6)), CAST(? AS SIGNED), ?
    , .{
        -9000000000,
        @as(u64, std.math.maxInt(u64)),
        @as(f32, 1.5),
        -2.25,
        mysql.decimal("-12.50"),
        "h\u{e9}llo",
        mysql.binary(&.{ 0, 1, 254, 255 }),
        mysql.json("{\"a\": [1, 2]}"),
        mysql.date("2026-11-14"),
        mysql.time("-838:59:59"),
        mysql.datetime("2026-11-14T13:05:00.123456"),
        true,
        null,
    }, .{});
    defer r.deinit();
    for (0..r.columns()) |i| {
        if (i > 0) say(" | ", .{});
        sayCell(&r, 0, i);
    }
}

fn rows(table: []const u8) mysql.Error!void {
    var r = try mysql.query("main", sql(0, "SELECT id, v, n, v AS id FROM ", table, " ORDER BY 1"), .{}, .{});
    defer r.deinit();
    for (0..r.columns()) |i| {
        if (i > 0) say(",", .{});
        say("{s}:{d}", .{ r.columnName(i), r.columnType(i) });
    }
    for (0..r.len()) |i| {
        say(" /", .{});
        for ([_][*:0]const u8{ "id", "v", "n", "missing" }) |name| {
            say(" ", .{});
            if (r.column(name)) |col| sayCell(&r, i, col) else say("none", .{});
        }
    }
}

fn asked(question: []const u8, table: []const u8) mysql.Error!void {
    const Question = enum { setup, insert, again, count, values, rows, batch, @"batch-fails", refused, nowhere, down, late, large };
    const insert = sql(0, "INSERT INTO ", table, " (v, n) VALUES (?, ?)");
    const again = sql(1, "INSERT INTO ", table, " (id, v) VALUES (?, ?)");
    const count = sql(2, "SELECT count(*) FROM ", table, "");
    var out: [2]mysql.Outcome = undefined;
    switch (std.meta.stringToEnum(Question, question) orelse return say("no such question", .{})) {
        .setup => sayDid(try mysql.exec("main", sql(0, "CREATE TABLE ", table, " (id BIGINT AUTO_INCREMENT PRIMARY KEY, v TEXT, n DECIMAL(10,2))"), .{}, .{})),
        .insert => sayDid(try mysql.exec("main", insert, .{ "d\u{e9}j\u{e0}", mysql.decimal("12.50") }, .{})),
        .again => sayDid(try mysql.exec("main", again, .{ 1, "b" }, .{})),
        .count => {
            var r = try mysql.query("main", count, .{}, .{});
            defer r.deinit();
            sayCell(&r, 0, 0);
        },
        .values => try values(),
        .rows => try rows(table),
        .batch => {
            const nothing = mysql.params(.{ null, null });
            try mysql.batch("main", &.{ mysql.execStmt(insert, &nothing), mysql.queryStmt(count, &.{}) }, .{}, &out);
            defer for (&out) |*o| o.deinit();
            sayDid(out[0].changed().?);
            say(" ", .{});
            sayCell(&out[1].rows().?, 0, 0);
        },
        .@"batch-fails" => {
            const c = mysql.params(.{ "c", null });
            const taken = mysql.params(.{ 1, "b" });
            try mysql.batch("main", &.{ mysql.execStmt(insert, &c), mysql.execStmt(again, &taken) }, .{}, &out);
            say("kept", .{});
        },
        .refused => sayDid(try mysql.exec("main", "BEGIN", .{}, .{})),
        .nowhere => _ = try mysql.query("nowhere", "SELECT 1", .{}, .{}),
        .down => _ = try mysql.query("down", "SELECT 1", .{}, .{}),
        .late => _ = try mysql.query("main", "SELECT SLEEP(5)", .{}, .{ .timeout_ms = 200 }),
        .large => _ = try mysql.query("main", "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 900) SELECT i FROM s", .{}, .{}),
    }
}

/// Answers `question` (the path after /mysql/) on `table`.
pub fn answer(question: []const u8, table: []const u8) wk.Response {
    len = 0;
    asked(question, table) catch sayFailed();
    return wk.replyBytes(200, null, buf[0..len]);
}

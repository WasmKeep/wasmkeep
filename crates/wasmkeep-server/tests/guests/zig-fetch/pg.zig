//! `GET /pg/<question>?<table>`: what every SDK's PostgreSQL client must answer
//! alike (../pg-actor/src/langs.rs is the Rust one;
//! crates/wasmkeep-server/tests/connect_langs.rs asks).
const std = @import("std");
const wk = @import("wasmkeep");
const pg = wk.pg;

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
    const f = pg.lastFailure();
    const state = if (f.sqlstate().len > 0) f.sqlstate() else "-";
    say("{s} {s} {s} {s}: {s}", .{ wk.lastErrorKind(), state, yes(f.unknownOutcome()), yes(f.safeToRetry()), wk.lastError() });
}

fn sayCell(r: *const pg.Rows, row: usize, col: usize) void {
    if (r.isNull(row, col)) return say("null", .{});
    if (r.boolean(row, col)) |b| return say("{}", .{b});
    if (r.int(row, col)) |i| return say("{d}", .{i});
    if (r.real(row, col)) |x| return say("{d}", .{x});
    const text = r.text(row, col).?;
    if (r.get(row, col).type == wk.c.WK_PG_BYTEA) {
        for (text) |b| say("{x:0>2}", .{b});
    } else say("{s}", .{text});
}

var sql_buf: [4][256]u8 = undefined;

/// `head`, the table, `tail`, NUL-terminated.
fn sql(i: usize, head: []const u8, table: []const u8, tail: []const u8) [*:0]const u8 {
    return (std.fmt.bufPrintSentinel(&sql_buf[i], "{s}{s}{s}", .{ head, table, tail }, 0) catch @panic("too long")).ptr;
}

fn sayCount(table: []const u8) pg.Error!void {
    var r = try pg.query("main", sql(3, "SELECT count(*) FROM ", table, ""), .{}, .{});
    defer r.deinit();
    sayCell(&r, 0, 0);
}

fn values() pg.Error!void {
    var r = try pg.query("main",
        \\SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8, $7::text,
        \\  $8::bytea, $9::numeric, $10::uuid, $11::jsonb, $12::date, $13::time,
        \\  $14::timestamp, $15::timestamptz, $16::text::inet, $17::int4
    , .{
        true,                                               @as(i16, -7),
        @as(i32, 123456),                                   -9000000000,
        @as(f32, 1.5),                                      -2.25,
        "h\u{e9}llo",                                       pg.bytea(&.{ 0, 1, 254, 255 }),
        pg.numeric("-12.50"),                               pg.uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        pg.json("{\"a\": [1, 2]}"),                         pg.date("2026-11-14"),
        pg.time("13:05:00.25"),                             pg.timestamp("2026-11-14 13:05:00.123456"),
        pg.timestamptz(1763125500123456),                   "10.0.0.1",
        null,
    }, .{});
    defer r.deinit();
    for (0..r.columns()) |i| {
        if (i > 0) say(" | ", .{});
        sayCell(&r, 0, i);
    }
}

fn rows(table: []const u8) pg.Error!void {
    var r = try pg.query("main", sql(0, "SELECT id, v, n, v AS id FROM ", table, " ORDER BY 1"), .{}, .{});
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

/// A transaction left in each of its ways, then what the table has.
fn transaction(how: []const u8, table: []const u8) pg.Error!void {
    const insert = sql(0, "INSERT INTO ", table, " (id) VALUES ($1)");
    var tx = try pg.begin("main", .{});
    defer tx.deinit();
    const changed = try tx.exec(insert, .{10}, .{});
    const plain = if (pg.exec("main", insert, .{11}, .{})) |_| "1" else |_| wk.lastErrorKind();
    var seen = try tx.query(sql(1, "SELECT count(*) FROM ", table, ""), .{}, .{});
    defer seen.deinit();
    if (std.mem.eql(u8, how, "tx-aborted")) {
        if (tx.exec(insert, .{10}, .{})) |_| say("1", .{}) else |_| sayFailed();
        say(" ; ", .{});
        if (tx.commit()) say("committed", .{}) else |_| sayFailed();
        say(" ; ", .{});
        return sayCount(table);
    }
    if (std.mem.eql(u8, how, "tx-commit")) try tx.commit();
    if (std.mem.eql(u8, how, "tx-rollback")) try tx.rollback();
    tx.deinit();
    say("{d} {s} ", .{ changed, plain });
    sayCell(&seen, 0, 0);
    say(" ", .{});
    return sayCount(table);
}

fn asked(question: []const u8, table: []const u8) pg.Error!void {
    const Question = enum { setup, insert, count, values, rows, batch, @"batch-fails", refused, nowhere, down, late, large };
    if (std.mem.startsWith(u8, question, "tx-")) return transaction(question, table);
    const insert = sql(2, "INSERT INTO ", table, " (id, v, n) VALUES ($1, $2, $3)");
    const one = pg.params(.{ 1, "d\u{e9}j\u{e0}", pg.numeric("12.50") });
    switch (std.meta.stringToEnum(Question, question) orelse return say("no such question", .{})) {
        .setup => say("{d}", .{
            try pg.exec("main", sql(0, "CREATE TABLE ", table, " (id int8 PRIMARY KEY, v text, n numeric)"), .{}, .{}),
        }),
        .insert => say("{d}", .{try pg.exec("main", insert, .{ 1, "d\u{e9}j\u{e0}", pg.numeric("12.50") }, .{})}),
        .count => try sayCount(table),
        .values => try values(),
        .rows => try rows(table),
        .batch => {
            const two = pg.params(.{ 2, null, null });
            var out: [2]pg.Outcome = undefined;
            try pg.batch("main", &.{
                pg.execStmt(insert, &two),
                pg.queryStmt(sql(0, "SELECT count(*) FROM ", table, ""), &.{}),
            }, .{}, &out);
            defer for (&out) |*o| o.deinit();
            say("{d} ", .{out[0].changed().?});
            sayCell(&out[1].rows().?, 0, 0);
        },
        .@"batch-fails" => {
            const three = pg.params(.{ 3, "c", null });
            var out: [2]pg.Outcome = undefined;
            try pg.batch("main", &.{ pg.execStmt(insert, &three), pg.execStmt(insert, &one) }, .{}, &out);
            say("kept", .{});
        },
        .refused => say("{d}", .{try pg.exec("main", "BEGIN", .{}, .{})}),
        .nowhere => _ = try pg.query("nowhere", "SELECT 1", .{}, .{}),
        .down => _ = try pg.query("down", "SELECT 1", .{}, .{}),
        .late => _ = try pg.query("main", "SELECT pg_sleep(5)", .{}, .{ .timeout_ms = 200 }),
        .large => _ = try pg.query("main", "SELECT generate_series(1, 1000)", .{}, .{}),
    }
}

/// Answers `question` (the path after /pg/) on `table`.
pub fn answer(question: []const u8, table: []const u8) wk.Response {
    len = 0;
    asked(question, table) catch sayFailed();
    return wk.replyBytes(200, null, buf[0..len]);
}

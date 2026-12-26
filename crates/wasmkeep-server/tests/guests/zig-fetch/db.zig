//! `/db/...`: the routes of the app in examples/db/app, whose answers every
//! SDK's client of a database gives alike
//! (crates/wasmkeep-server/tests/db_langs.rs asks).
const std = @import("std");
const wk = @import("wasmkeep");
const db = wk.db;

/// That of examples/db, which db.wasm takes from its client.
const main = db.Client.init("db/main").migrations(&.{
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
    "CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
    "CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
});
const insert_note = "INSERT INTO notes (body) VALUES (?1)";

/// The answer, built up.
var buf: [4096]u8 = undefined;
var len: usize = 0;

fn say(comptime fmt: []const u8, args: anytype) void {
    len += (std.fmt.bufPrint(buf[len..], fmt, args) catch @panic("too long")).len;
}

fn sayRows(sql: [*:0]const u8) db.Error!void {
    var rows = try main.query(sql, .{});
    defer rows.deinit();
    say("{d}\n", .{rows.len()});
}

fn sayCount(sql: [*:0]const u8) db.Error!void {
    var rows = try main.query(sql, .{});
    defer rows.deinit();
    say("{d}\n", .{rows.int(0, rows.column("n").?)});
}

fn sayBatch(statements: []const db.Statement) db.Error!void {
    var out: [16]db.Outcome = undefined;
    try main.batch(statements, out[0..statements.len]);
    var n: u64 = 0;
    for (out[0..statements.len]) |*o| {
        n += o.changed() orelse 0;
        o.deinit();
    }
    say("{d}\n", .{n});
}

fn note(text: []const u8) db.Error!void {
    const values = db.params(.{text});
    var out: [1]db.Outcome = undefined;
    try main.batch(&.{db.queryStmt(insert_note ++ " RETURNING id", &values)}, &out);
    defer out[0].deinit();
    say("{d}\n", .{out[0].rows().?.int(0, 0)});
}

fn noteLines(text: []const u8) db.Error!void {
    var values: [16][1]wk.c.wk_value = undefined;
    var statements: [16]db.Statement = undefined;
    var n: usize = 0;
    var lines = std.mem.tokenizeScalar(u8, text, '\n');
    while (lines.next()) |line| : (n += 1) {
        values[n] = db.params(.{line});
        statements[n] = db.execStmt(insert_note, &values[n]);
    }
    try sayBatch(statements[0..n]);
}

fn notes() db.Error!void {
    var rows = try main.query("SELECT id, body FROM notes ORDER BY id", .{});
    defer rows.deinit();
    for (0..rows.len()) |i| say("{d} {s}\n", .{ rows.int(i, 0), rows.text(i, 1) });
}

fn put(key: []const u8, value: anytype) db.Error!void {
    _ = try main.exec("INSERT OR REPLACE INTO vals (k, v) VALUES (?1, ?2)", .{ key, value });
}

fn types() db.Error!void {
    try put("a-max", @as(i64, std.math.maxInt(i64)));
    try put("b-min", @as(i64, std.math.minInt(i64)));
    try put("c-real", 2.0);
    try put("d-tenth", 0.1);
    try put("e-text", "tab\t\"\u{e9}\" \u{1f600}\x01");
    try put("f-blob", wk.Blob{ .bytes = "\x00\xff\x10" });
    try put("g-null", null);
    try put("h-empty", wk.Blob{ .bytes = "" });
    var rows = try main.query("SELECT k, typeof(v) AS t, v FROM vals ORDER BY k", .{});
    defer rows.deinit();
    for (0..rows.len()) |i| {
        const kind = rows.text(i, 1);
        say("{s} {s} ", .{ rows.text(i, 0), kind });
        if (rows.isNull(i, 2)) say("null", .{}) //
        else if (std.mem.eql(u8, kind, "integer")) say("{d}", .{rows.int(i, 2)}) //
        else if (std.mem.eql(u8, kind, "real")) say("{d}", .{rows.real(i, 2)}) //
        else for (rows.text(i, 2)) |byte| say("{x:0>2}", .{byte});
        say("\n", .{});
    }
}

fn asked(req: *wk.Request, route: []const u8) db.Error!bool {
    const post = std.mem.eql(u8, req.method, "POST");
    const Get = enum { notes, count, tags, types, @"error", big, nowhere };
    const Post = enum { notes, @"notes/batch", @"notes/delete-in-read", @"notes/clear", sneaky, orphan, many };
    if (!post) {
        switch (std.meta.stringToEnum(Get, route) orelse return false) {
            .notes => try notes(),
            .count => try sayCount("SELECT COUNT(*) AS n FROM notes"),
            .tags => try sayCount("SELECT COUNT(*) AS n FROM tags"),
            .types => try types(),
            .@"error" => try sayRows("SELEC 1"),
            .big => try sayRows("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT zeroblob(20000) AS b FROM n"),
            .nowhere => _ = try db.Client.init("nobody/a").exec("DELETE FROM notes", .{}),
        }
        return true;
    }
    switch (std.meta.stringToEnum(Post, route) orelse return false) {
        .notes => try note(req.body()),
        .@"notes/batch" => try noteLines(req.body()),
        .@"notes/delete-in-read" => try sayRows("DELETE FROM notes RETURNING id"),
        .@"notes/clear" => say("{d}\n", .{try main.exec("DELETE FROM notes", .{})}),
        .sneaky => try sayBatch(&.{
            db.execStmt("INSERT INTO notes (body) VALUES ('sneaky')", &.{}),
            db.execStmt("/* done */ commit", &.{}),
            db.execStmt("INSERT INTO notes (body) VALUES ('after')", &.{}),
        }),
        .orphan => try sayBatch(&.{
            db.execStmt("INSERT INTO notes (body) VALUES ('tagged')", &.{}),
            db.execStmt("INSERT INTO tags (note, tag) VALUES (999, 'x')", &.{}),
        }),
        .many => {
            const statements: [11]db.Statement = @splat(db.queryStmt("SELECT 1", &.{}));
            var out: [11]db.Outcome = undefined;
            try main.read(&statements, &out);
            for (&out) |*o| o.deinit();
        },
    }
    return true;
}

/// Answers `route` (the path after /db/).
pub fn answer(req: *wk.Request, route: []const u8) wk.Response {
    len = 0;
    const known = asked(req, route) catch |e| {
        switch (e) {
            error.Sql => if (db.lastStatement()) |i|
                say("sql {s} {d}\n", .{ db.lastSqlKind(), i })
            else
                say("sql {s} commit\n", .{db.lastSqlKind()}),
            error.NotAllowed => say("not-allowed {d}\n", .{db.lastStatement().?}),
            error.TooLarge => say("too-large\n", .{}),
            error.Call => say("call\n", .{}),
            error.Refused => say("refused {d}\n", .{db.lastStatus()}),
        }
        return wk.replyBytes(400, null, buf[0..len]);
    };
    return if (known) wk.replyBytes(200, null, buf[0..len]) else wk.reply(404, "no such route\n", .{});
}

//! Native tests of the Zig client of a database kept by one actor, over the C
//! SDK and a fake actors.call (fake_call.c). The C SDK's own tests
//! (sdks/c/test/db_test.c) run the shared vectors; these check the Zig layer:
//! what a tuple binds, rows, errors and ownership. Run with run.sh.
const std = @import("std");
const wk = @import("wasmkeep");
const db = wk.db;

extern var fake_address: [256]u8;
extern var fake_path: [64]u8;
extern var fake_body: [512]u8;
extern var fake_status: u16;
extern var fake_answer: [*:0]const u8;

const equal = std.testing.expectEqual;
const equalText = std.testing.expectEqualStrings;
const main = db.Client.init("db/main");

fn said(text: []const u8) []const u8 {
    return std.mem.sliceTo(text, 0);
}

fn answers(status: u16, body: [*:0]const u8) void {
    fake_status = status;
    fake_answer = body;
}

test "a query binds a tuple and reads its rows" {
    answers(200,
        \\{"results":[{"columns":["i","r","t","b","n"],"rows":[[{"integer":"-7"},{"real":"2.5"},"\u00e9",{"blob":"00ff"},null]]}]}
    );
    var rows = try main.query("SELECT ?1", .{ 1, 2.0, "a", wk.Blob{ .bytes = "\x00\xff" }, null, true });
    defer rows.deinit();
    try equalText("db/main", said(&fake_address));
    try equalText("/wasmkeep-db/v1/read", said(&fake_path));
    try equalText(
        \\{"statements":[{"sql":"SELECT ?1","params":[{"integer":"1"},{"real":"2"},"a",{"blob":"00ff"},null,{"integer":"1"}],"rows":true}]}
    , said(&fake_body));
    try equal(@as(usize, 1), rows.len());
    try equal(@as(i64, -7), rows.int(0, 0));
    try equal(@as(f64, 2.5), rows.real(0, 1));
    try equalText("\u{e9}", rows.text(0, 2));
    try equalText("\x00\xff", rows.text(0, 3));
    try std.testing.expect(rows.isNull(0, 4) and !rows.isNull(0, 0));
    try equal(@as(?usize, 2), rows.column("t"));
    try equal(@as(?usize, null), rows.column("x"));
    try equalText("b", rows.columnName(3));
}

test "exec answers the rows changed" {
    answers(200, "{\"results\":[{\"changes\":3}]}");
    try equal(@as(u64, 3), try main.exec("DELETE FROM t", .{}));
    try equalText("/wasmkeep-db/v1/write", said(&fake_path));
}

test "a batch and a read answer one outcome a statement" {
    answers(200, "{\"results\":[{\"columns\":[\"id\"],\"rows\":[[\"a\"]]},{\"changes\":1}]}");
    const values = db.params(.{"milk"});
    const statements = [_]db.Statement{ db.queryStmt("a", &values), db.execStmt("b", &.{}) };
    var out: [2]db.Outcome = undefined;
    try main.batch(&statements, &out);
    try equalText("/wasmkeep-db/v1/write", said(&fake_path));
    try equalText("a", out[0].rows().?.text(0, 0));
    try equal(@as(?u64, 1), out[1].changed());
    try std.testing.expect(out[0].changed() == null and out[1].rows() == null);
    for (&out) |*o| o.deinit();
    try main.read(&statements, &out);
    try equalText("/wasmkeep-db/v1/read", said(&fake_path));
    for (&out) |*o| o.deinit();
}

test "errors have their kind, their text and what they are about" {
    answers(400, "{\"error\":\"sql\",\"kind\":\"constraint\",\"statement\":1,\"message\":\"m\"}");
    try std.testing.expectError(error.Sql, main.exec("x", .{}));
    try equalText("statement 1: constraint error: m", db.lastError());
    try equalText("constraint", db.lastSqlKind());
    try equal(@as(?usize, 1), db.lastStatement());
    answers(400, "{\"error\":\"sql\",\"kind\":\"constraint\",\"message\":\"m\"}");
    try std.testing.expectError(error.Sql, main.exec("x", .{}));
    try equal(@as(?usize, null), db.lastStatement());
    answers(400, "{\"error\":\"not-allowed\",\"statement\":0,\"message\":\"m\"}");
    try std.testing.expectError(error.NotAllowed, main.query("x", .{}));
    answers(413, "{\"error\":\"too-large\",\"message\":\"m\"}");
    try std.testing.expectError(error.TooLarge, main.query("x", .{}));
    answers(500, "{\"error\":\"unknown-outcome\",\"message\":\"m\"}");
    try std.testing.expectError(error.Call, main.exec("x", .{}));
    try equalText("", db.lastSqlKind());
    // It says that the statement ran, and not what came of it.
    answers(200, "no");
    try std.testing.expectError(error.Call, main.exec("x", .{}));
    try equalText("database answered 200: malformed reply from database", db.lastError());
    answers(403, "no");
    try std.testing.expectError(error.Refused, main.query("x", .{}));
    try equal(@as(u16, 403), db.lastStatus());
    try equalText("database answered 403: no", db.lastError());
}

test "a client with a list migrates, and names it in each request" {
    const with = comptime main.migrations(&.{ "a", "bc" });
    answers(200, "{\"applied\":2,\"count\":2}");
    try equal(@as(u64, 2), try with.migrate());
    try equalText("/wasmkeep-db/v1/migrate", said(&fake_path));
    try equalText("{\"migrations\":[\"a\",\"bc\"]}", said(&fake_body));
    answers(200, "{\"results\":[{\"changes\":1}]}");
    _ = try with.exec("x", .{});
    try equalText(
        \\{"statements":[{"sql":"x","params":[],"rows":false}],"migrations":{"count":2,"digest":"0a1190b6b419b356"}}
    , said(&fake_body));
    answers(409, "{\"error\":\"migrations-differ\",\"statement\":0,\"message\":\"m\"}");
    try std.testing.expectError(error.Refused, with.migrate());
    try equalText("database answered 409: m", db.lastError());
    try equal(@as(u64, 0), try main.migrate());
}

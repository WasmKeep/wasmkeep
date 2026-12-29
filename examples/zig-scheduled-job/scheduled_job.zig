// Scheduled report target. Production scheduler enablement is pending.
const std = @import("std");
const wk = @import("wasmkeep");
const eql = std.mem.eql;

const SCHEMA: [*:0]const u8 =
    \\CREATE TABLE IF NOT EXISTS reports (
    \\  run_id TEXT PRIMARY KEY, scheduled_ms INTEGER NOT NULL,
    \\  manual INTEGER NOT NULL, reply TEXT NOT NULL)
;

const VALID: [*:0]const u8 =
    \\WITH input(body) AS (VALUES (?))
    \\SELECT CASE WHEN json_valid(body) THEN
    \\  json_type(body) = 'object'
    \\  AND json_extract(body, '$.job') = 'nightly'
    \\  AND json_type(body, '$.scheduled_ms') = 'integer'
    \\  AND json_extract(body, '$.scheduled_ms') >= 0
    \\  AND json_type(body, '$.attempt') = 'integer'
    \\  AND json_extract(body, '$.attempt') BETWEEN 1 AND 100
    \\  AND json_type(body, '$.manual') IN ('true', 'false')
    \\  AND json_type(body, '$.run_id') = 'text'
    \\  AND length(json_extract(body, '$.run_id')) = 64
    \\  AND json_extract(body, '$.run_id') NOT GLOB '*[^0-9a-f]*'
    \\ELSE 0 END AS valid FROM input
;

const LOOKUP: [*:0]const u8 =
    \\SELECT reply FROM reports WHERE run_id = json_extract(?, '$.run_id')
;

const SAVE: [*:0]const u8 =
    \\WITH input(body) AS (VALUES (?))
    \\INSERT INTO reports (run_id, scheduled_ms, manual, reply)
    \\SELECT json_extract(body, '$.run_id'), json_extract(body, '$.scheduled_ms'),
    \\  json_extract(body, '$.manual'),
    \\  'report:' || json_extract(body, '$.run_id') || ':' ||
    \\  json_extract(body, '$.scheduled_ms') || ':' ||
    \\  CASE json_extract(body, '$.manual') WHEN 1 THEN 'manual' ELSE 'scheduled' END || char(10)
    \\FROM input
;

pub fn init() !void { _ = try wk.exec(SCHEMA, .{}); }
fn saved(body: []const u8) !wk.Response {
    var old = try wk.query(LOOKUP, .{body});
    defer old.deinit();
    if (old.len() > 0) return wk.reply(200, "{s}", .{old.text(0, 0)});
    _ = try wk.exec("BEGIN", .{});
    errdefer { _ = wk.exec("ROLLBACK", .{}) catch 0; } // Commit may have landed.
    _ = try wk.exec(SAVE, .{body});
    var row = try wk.query(LOOKUP, .{body});
    defer row.deinit();
    if (row.len() != 1 or row.text(0, 0).len == 0) return error.SavedReplyMissing;
    _ = try wk.execDurable("COMMIT", .{});
    return wk.reply(200, "{s}", .{row.text(0, 0)});
}
pub fn fetch(req: *wk.Request) wk.Response {
    const from = switch (req.caller()) {
        .actor => |address| address,
        else => return wk.reply(403, "forbidden\n", .{}),
    };
    if (!eql(u8, from.tenant, wk.selfAddress().tenant) or !eql(u8, from.class, "_jobs") or !eql(u8, from.name, "nightly"))
        return wk.reply(403, "forbidden\n", .{});
    if (!eql(u8, req.path, "/daily")) return wk.reply(404, "not found\n", .{});
    if (!eql(u8, req.method, "POST")) return wk.reply(405, "use POST\n", .{});
    const body = req.readBodyUpTo(4096) catch return wk.reply(400, "invalid payload\n", .{});
    const good = wk.queryInt(VALID, .{body}) catch return wk.reply(503, "storage unavailable\n", .{});
    if (good != 1) return wk.reply(400, "invalid payload\n", .{});
    return saved(body) catch wk.reply(503, "storage unavailable\n", .{});
}
comptime { wk.actor(@This()); }

const std = @import("std");
const wk = @import("wasmkeep");
const eql = std.mem.eql;
const allocator = std.heap.c_allocator;
pub const panic = wk.workflow.panic;

pub fn init() !void {
    try wk.workflow.initHandler();
    _ = try wk.exec("CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, receipt BLOB NOT NULL)", .{});
}

fn charge(step: wk.workflow.Step) !void {
    if (step.signal != .event) return step.fail("approval timed out");
    const url = wk.env("PROVIDER_URL") orelse return step.retry("set PROVIDER_URL", null);
    if (url.len == 0) return step.retry("set PROVIDER_URL", null);
    const key = try allocator.dupeSentinel(u8, step.key, 0);
    defer allocator.free(key);
    const endpoint = try allocator.dupeSentinel(u8, url, 0);
    defer allocator.free(endpoint);
    var r = wk.fetch(endpoint, .{
        .method = "POST",
        .headers = &.{.{ .name = "Idempotency-Key", .value = key }},
        .body = step.input,
        .timeout_ms = 5000,
        .limit = 4096,
    }) catch return step.retry("payment unavailable", null);
    defer r.deinit();
    if (r.status() != 200 or r.truncated()) return step.retry("payment unavailable", null);
    _ = try wk.exec("INSERT INTO receipts VALUES (?, ?)", .{ step.key, wk.Blob{ .bytes = r.body() } });
    step.next(r.body(), .{ .name = "ship", .input = r.body() });
}

fn order(step: wk.workflow.Step) !void {
    if (!eql(u8, step.definition, "v1")) return;
    if (eql(u8, step.name, "reserve"))
        return step.sleep("reserved", .{ .name = "approval", .input = step.input }, 100);
    if (eql(u8, step.name, "approval"))
        return step.wait("", .{ .name = "charge", .input = step.input }, "approved", 60000);
    if (eql(u8, step.name, "charge")) return charge(step);
    if (eql(u8, step.name, "ship")) {
        const output = try std.mem.concat(allocator, u8, &.{ "shipped ", step.input });
        defer allocator.free(output);
        step.done(output);
    }
}

pub fn fetch(req: *wk.Request) wk.Response {
    return wk.workflow.handle("orders", req, order);
}

comptime {
    wk.actor(@This());
}

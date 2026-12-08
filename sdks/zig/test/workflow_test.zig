//! Native tests of the Zig workflow client over the C SDK and a fake
//! actors.call (fake_call.c). Run with run.sh.
const std = @import("std");
const workflow = @import("workflow");

extern var fake_calls: c_int;
extern var fake_address: [256]u8;

const orders = workflow.Client.init("orders");

test "an id reaches its own instance" {
    fake_calls = 0;
    try std.testing.expectError(error.Unknown, orders.cancel("order-42"));
    try std.testing.expectEqual(@as(c_int, 1), fake_calls);
    try std.testing.expectEqualStrings("orders/order-42", std.mem.sliceTo(&fake_address, 0));
}

test "an id holding a NUL is refused before any call" {
    fake_calls = 0;
    const id = "order-42\x00suffix";
    try std.testing.expectError(error.Call, orders.cancel(id));
    try std.testing.expectEqualStrings(
        "invalid address orders/order-42\\0suffix: name must not contain / or control characters",
        workflow.lastError(),
    );
    try std.testing.expectError(error.Call, orders.start(id, ""));
    try std.testing.expectError(error.Call, orders.status(id));
    try std.testing.expectError(error.Call, orders.sendEvent(id, "e", ""));
    try std.testing.expectEqual(@as(c_int, 0), fake_calls);
}

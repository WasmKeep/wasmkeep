//! Durable workflows built from actors (ADR 0019): the client side, over
//! the C SDK's (`wasmkeep_workflow.h`). Each instance is the actor
//! `<class>/<id>` of a workflow class run by the Rust (or TypeScript) SDK's
//! runner (examples/workflows: `orders`).
//!
//! ```zig
//! const orders = wk.workflow.Client.init("orders");
//! var status = try orders.start("order-42", "item=book"); // idempotent while kept
//! defer status.deinit();
//! try orders.sendEvent("order-42", "approved", "");
//! var now = try orders.status("order-42"); // error.Unknown if there is none
//! defer now.deinit();
//! // now.state, now.wake_at, now.waitingFor(i), now.output, now.failure
//! ```
const std = @import("std");
const c = @import("wasmkeep_c");

fn toBytes(s: []const u8) c.wk_bytes {
    return .{ .ptr = s.ptr, .len = s.len };
}

fn fromBytes(b: c.wk_bytes) []const u8 {
    return if (b.len == 0) "" else b.ptr[0..b.len];
}

/// Why an operation failed; `lastError()` and `lastStatus()` say more.
/// - `Unknown`: no instance with that id (never started, or deleted after
///   its retention);
/// - `Finished`: the instance has finished, so it takes no more events;
/// - `Call`: the call failed; the instance may or may not have recorded it.
///   Also a start or a cancel whose 200 cannot be read (it was carried out),
///   and an id holding a NUL byte (before any call);
/// - `Refused`: the instance answered with an unexpected status (200:
///   `Client.status` cannot read it).
pub const Error = error{ Unknown, Finished, Call, Refused };

var last: c.wk_workflow_error = .{};

/// The last failure's message, worded as in the Rust SDK (valid until
/// the next failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

/// The instance's status for the last `error.Refused` (200: `Client.status`
/// cannot read it).
pub fn lastStatus() u16 {
    return last.status;
}

fn failed() Error {
    return switch (last.kind) {
        c.WK_WORKFLOW_UNKNOWN => error.Unknown,
        c.WK_WORKFLOW_FINISHED => error.Finished,
        c.WK_WORKFLOW_CALL => error.Call,
        else => error.Refused,
    };
}

/// Where an instance stands.
pub const State = enum {
    /// Started, or continuing: its alarm runs it next.
    running,
    /// Waiting for a time or an event.
    waiting,
    /// Returned its output.
    completed,
    /// Failed with `Status.failure`.
    failed,
    /// Cancelled with `Client.cancel`.
    cancelled,

    fn fromC(state: c.wk_workflow_state) State {
        return switch (state) {
            c.WK_WORKFLOW_RUNNING => .running,
            c.WK_WORKFLOW_WAITING => .waiting,
            c.WK_WORKFLOW_COMPLETED => .completed,
            c.WK_WORKFLOW_FAILED => .failed,
            else => .cancelled,
        };
    }

    /// Whether the instance has finished (completed, failed or cancelled).
    pub fn isFinished(self: State) bool {
        return self == .completed or self == .failed or self == .cancelled;
    }
};

/// An instance's status; call `deinit` when done.
pub const Status = struct {
    state: State,
    /// When waiting: until when (ms since the Unix epoch), at the latest.
    wake_at: ?u64,
    /// When completed: the workflow's output.
    output: ?[]const u8,
    /// When failed: why.
    failure: ?[]const u8,
    /// Positions recorded so far (steps, sleeps and waits).
    positions: u64,
    raw: c.wk_workflow_status,

    fn fromC(raw: c.wk_workflow_status) Status {
        return .{
            .state = State.fromC(raw.state),
            .wake_at = if (raw.wake_at == 0) null else raw.wake_at,
            .output = if (raw.has_output) fromBytes(raw.output) else null,
            .failure = if (raw.@"error".len == 0) null else fromBytes(raw.@"error"),
            .positions = raw.positions,
            .raw = raw,
        };
    }

    /// How many events it waits for.
    pub fn waitingCount(self: *const Status) usize {
        return self.raw.waiting_count;
    }

    /// The name of the `i`th event it waits for.
    pub fn waitingFor(self: *const Status, i: usize) []const u8 {
        return fromBytes(self.raw.waiting_for[i]);
    }

    pub fn deinit(self: *Status) void {
        c.wk_workflow_status_free(&self.raw);
        self.output = null;
        self.failure = null;
    }
};

/// Starts and queries instances of one workflow class: a plain value,
/// copy it freely.
pub const Client = struct {
    raw: c.wk_workflow,

    /// Instances of `class` (the workflow class's name), borrowed. Usable
    /// at comptime, so a client can be a container-level constant.
    pub fn init(class: [*:0]const u8) Client {
        return .{ .raw = .{ .class_name = class } };
    }

    /// Starts instance `id` with `input`, or returns its status if it
    /// exists (a start is idempotent while the instance is kept). It runs
    /// in its own event, soon after: this call only records it.
    pub fn start(self: *const Client, id: []const u8, input: []const u8) Error!Status {
        var raw: c.wk_workflow_status = .{};
        if (!c.wk_workflow_start(&self.raw, toBytes(id), toBytes(input), &raw, &last)) return failed();
        return Status.fromC(raw);
    }

    /// The instance's status; `error.Unknown` if there is none.
    pub fn status(self: *const Client, id: []const u8) Error!Status {
        var raw: c.wk_workflow_status = .{};
        if (!c.wk_workflow_get_status(&self.raw, toBytes(id), &raw, &last)) return failed();
        return Status.fromC(raw);
    }

    /// Delivers event `name` with `payload`: recorded durably, then the
    /// instance runs. `error.Unknown` if it was never started,
    /// `error.Finished` if it has finished.
    pub fn sendEvent(self: *const Client, id: []const u8, name: []const u8, payload: []const u8) Error!void {
        if (!c.wk_workflow_send_event(&self.raw, toBytes(id), toBytes(name), toBytes(payload), &last)) return failed();
    }

    /// Cancels the instance: it runs no further step (one running now
    /// finishes first). Returns its status; a finished one is unchanged.
    pub fn cancel(self: *const Client, id: []const u8) Error!Status {
        var raw: c.wk_workflow_status = .{};
        if (!c.wk_workflow_cancel(&self.raw, toBytes(id), &raw, &last)) return failed();
        return Status.fromC(raw);
    }
};

/// A continuation. The reply methods copy the bytes before returning.
pub const Target = struct {
    name: []const u8,
    input: []const u8,

    fn raw(self: Target) c.wk_step_target {
        return .{ .name = toBytes(self.name), .input = toBytes(self.input) };
    }
};

/// Borrowed during a handler call. Forward key to outside providers.
pub const Step = struct {
    definition: []const u8,
    position: u64,
    name: []const u8,
    key: []const u8,
    input: []const u8,
    signal: enum { none, event, timeout },
    payload: []const u8,
    out: *c.wk_step_reply,

    pub fn next(self: Step, result: []const u8, to: Target) void {
        c.wk_step_next(self.out, toBytes(result), to.raw());
    }
    pub fn sleep(self: Step, result: []const u8, to: Target, delay_ms: u64) void {
        c.wk_step_sleep(self.out, toBytes(result), to.raw(), delay_ms);
    }
    pub fn wait(self: Step, result: []const u8, to: Target, event: []const u8, timeout_ms: u64) void {
        c.wk_step_wait(self.out, toBytes(result), to.raw(), toBytes(event), timeout_ms);
    }
    pub fn done(self: Step, output: []const u8) void {
        c.wk_step_done(self.out, toBytes(output));
    }
    pub fn retry(self: Step, reason: []const u8, exhausted: ?Target) void {
        c.wk_step_retry(self.out, toBytes(reason), if (exhausted) |to| &to.raw() else null);
    }
    pub fn fail(self: Step, reason: []const u8) void {
        c.wk_step_fail(self.out, toBytes(reason));
    }
};

pub fn initHandler() !void {
    if (!c.wk_step_init_handler()) return error.StepInit;
}

/// Set pub const panic = wk.workflow.panic in the handler's root file.
pub const panic = std.debug.FullPanic(struct {
    fn report(message: []const u8, _: ?usize) noreturn {
        c.wk_step_panic(toBytes(message));
        @trap();
    }
}.report);

/// Call one named step. Return without answering for unknown work.
pub fn handle(engine: [*:0]const u8, req: anytype, comptime work: fn (Step) anyerror!void) c.wk_response {
    const Adapter = struct {
        fn run(s: [*c]const c.wk_step, out: ?*c.wk_step_reply) callconv(.c) void {
            const step = Step{
                .definition = fromBytes(s.*.definition),
                .name = fromBytes(s.*.name),
                .key = fromBytes(s.*.key),
                .position = s.*.position,
                .input = fromBytes(s.*.input),
                .signal = switch (s.*.signal) {
                    c.WK_STEP_EVENT => .event,
                    c.WK_STEP_TIMEOUT => .timeout,
                    else => .none,
                },
                .payload = fromBytes(s.*.payload),
                .out = out.?,
            };
            work(step) catch |err| step.retry(@errorName(err), null);
        }
    };
    return c.wk_step_handle(engine, req.raw, Adapter.run);
}

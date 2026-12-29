//! NATS through a binding the app declares (ADR 0032), over the C SDK's
//! (`wasmkeep_connect.h`: add `wasmkeep_connect.c` to the build): `publish` a
//! message, into a JetStream stream with `publishToStream`, or send a `request`
//! and wait for its first reply, on a connection the node keeps in a pool. The
//! app names the binding (`[connections.events]` with `kind = "nats"` in
//! `wasmkeep.toml`); the node holds the URL and its credentials, and never hands
//! them over. There is no subscribe: an actor cannot be woken by a message.
//!
//! ```zig
//! // Core NATS: returns once the server has the message.
//! try wk.nats.publish("events", "orders.created", body, .{});
//!
//! // Into a stream, keyed by the caller's request: sent again after an
//! // unknown outcome, the stream keeps it once.
//! var ack = try wk.nats.publishToStream("events", "orders.created", body, .{
//!     .headers = &.{.{ .name = "Nats-Msg-Id", .value = key }},
//! });
//! defer ack.deinit(); // ack.stream(), ack.raw.sequence, ack.raw.duplicate
//!
//! // A service's answer.
//! var reply = try wk.nats.request("events", "pricing.quote", "sku-1", .{});
//! defer reply.deinit(); // reply.payload(), reply.header("Content-Type")
//! ```
//!
//! The host never sends a message twice: a retry is the caller's, and a publish
//! into a stream retried after an unknown outcome (`lastFailure()`) carries a
//! `Nats-Msg-Id` header, so that the stream keeps it once (within its duplicate
//! window).
//!
//! A component that calls none of these imports no `wasmkeep:connect/nats`. One
//! that does is deployed only once every node of the app carries the NATS
//! connector.
const std = @import("std");
const c = @import("wasmkeep_c");

/// Why a call failed; `wk.lastError()` says it in words, and `lastFailure()`
/// what it means for a retry.
/// - `Server`: the server's permissions refused the message (the node's text);
/// - `NoResponders` is a bare 503. Retry only if your services never send
///   that status themselves.
/// - `JetStream`: the stream refused the message and did not keep it
///   (`lastFailure().code()`, and `errCode()`: 10071 for a wrong last sequence);
/// - `NotAllowed`: the binding does not exist, this class is not listed, it has
///   no URL, or the subject or a header was refused before anything was sent
///   (`$SYS.`, `_INBOX.`, a wildcard);
/// - `Unavailable`: nothing was sent: safe to retry;
/// - `Timeout`: no answer in time after the message was sent: an unknown
///   outcome;
/// - `UnknownOutcome`: the connection broke once the message may have left;
/// - `TooLarge`: the message passed the server's largest payload or the request
///   cap (nothing sent), or a request's reply passed the binding's caps (the
///   request went).
pub const Error = error{ Server, NoResponders, JetStream, NotAllowed, Unavailable, Timeout, UnknownOutcome, TooLarge };

fn failed() Error {
    const kinds = .{
        .{ "server", error.Server },
        .{ "no-responders", error.NoResponders },
        .{ "jetstream", error.JetStream },
        .{ "not-allowed", error.NotAllowed },
        .{ "unavailable", error.Unavailable },
        .{ "timeout", error.Timeout },
        .{ "too-large", error.TooLarge },
    };
    const kind = std.mem.span(c.wk_error_kind());
    inline for (kinds) |k| if (std.mem.eql(u8, kind, k[0])) return k[1];
    return error.UnknownOutcome;
}

/// What the last failure means.
pub const Failure = struct {
    raw: c.wk_nats_error,

    /// The status code, for `error.JetStream`, else 0.
    pub fn code(self: *const Failure) u16 {
        return self.raw.code;
    }

    /// JetStream's own code, for `error.JetStream`, else 0.
    pub fn errCode(self: *const Failure) u16 {
        return self.raw.err_code;
    }

    /// The message may have been delivered or kept: send it again only if it is
    /// keyed.
    pub fn unknownOutcome(self: *const Failure) bool {
        return self.raw.unknown_outcome;
    }

    /// True for Unavailable and NoResponders. For NoResponders, retry
    /// only if your services never send a bare 503 themselves.
    pub fn safeToRetry(self: *const Failure) bool {
        return self.raw.safe_to_retry;
    }
};

pub fn lastFailure() Failure {
    return .{ .raw = c.wk_nats_last_error() };
}

/// A message header. A name may come more than once.
pub const Header = extern struct {
    name: [*:0]const u8,
    value: [*:0]const u8,
};

/// What a call takes.
pub const Options = struct {
    /// 0: 2,000; never past the event's deadline.
    timeout_ms: u32 = 0,
    headers: []const Header = &.{},

    fn raw(self: Options) c.wk_nats_options {
        return .{ .timeout_ms = self.timeout_ms, .headers = @ptrCast(self.headers.ptr), .header_count = self.headers.len };
    }
};

fn slice(b: c.wk_bytes) []const u8 {
    return if (b.len == 0) "" else b.ptr[0..b.len];
}

/// Publishes `payload` on `subject`: returns once the server has the message,
/// which says nothing of a JetStream stream (see `publishToStream`).
pub fn publish(binding: [*:0]const u8, subject: [*:0]const u8, payload: []const u8, options: Options) Error!void {
    const how = options.raw();
    if (!c.wk_nats_publish(binding, subject, payload.ptr, payload.len, &how)) return failed();
}

/// A JetStream stream's acknowledgement: `raw.sequence` is the message's, and
/// `raw.duplicate` says that the stream already held a message with this
/// `Nats-Msg-Id` within its duplicate window, and kept the earlier one.
pub const Ack = struct {
    raw: c.wk_nats_ack,

    pub fn stream(self: *const Ack) []const u8 {
        return slice(self.raw.stream);
    }

    pub fn deinit(self: *Ack) void {
        c.wk_nats_ack_free(&self.raw);
    }
};

/// Publishes into the JetStream stream that holds `subject`. No stream for the
/// subject is `error.NoResponders`.
pub fn publishToStream(binding: [*:0]const u8, subject: [*:0]const u8, payload: []const u8, options: Options) Error!Ack {
    const how = options.raw();
    var ack: Ack = undefined;
    if (!c.wk_nats_publish_to_stream(&ack.raw, binding, subject, payload.ptr, payload.len, &how)) return failed();
    return ack;
}

/// A reply; call `deinit` when done.
pub const Reply = struct {
    raw: c.wk_nats_reply,

    pub fn payload(self: *const Reply) []const u8 {
        return slice(self.raw.payload);
    }

    /// The first value of the header `name` (compared without case).
    pub fn header(self: *const Reply, name: [*:0]const u8) ?[]const u8 {
        var value: c.wk_bytes = undefined;
        return if (c.wk_nats_reply_header(&self.raw, name, &value)) slice(value) else null;
    }

    pub fn deinit(self: *Reply) void {
        c.wk_nats_reply_free(&self.raw);
    }
};

/// Sends `payload` on `subject` with a reply subject the node owns, and returns
/// the first reply. Nobody listening is `error.NoResponders`; no reply in time is
/// `error.Timeout`.
pub fn request(binding: [*:0]const u8, subject: [*:0]const u8, payload: []const u8, options: Options) Error!Reply {
    const how = options.raw();
    var reply: Reply = undefined;
    if (!c.wk_nats_request(&reply.raw, binding, subject, payload.ptr, payload.len, &how)) return failed();
    return reply;
}

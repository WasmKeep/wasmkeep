//! PostgreSQL through a binding the app declares (ADR 0032), over the C SDK's
//! (`wasmkeep_connect.h`: add `wasmkeep_connect.c` to the build): one statement
//! (`query`, `exec`) or several in one transaction (`batch`) on a connection
//! the node keeps in a pool. The app names the binding (`[connections.main]`
//! in `wasmkeep.toml`); the node holds the URL and its password, and never
//! hands them over.
//!
//! ```zig
//! var rows = try wk.pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", .{customer}, .{});
//! defer rows.deinit();
//! const total = rows.text(0, 1); // numeric, as exact text
//!
//! // A write keyed by the caller's request: run again after an unknown
//! // outcome, it lands once.
//! _ = try wk.pg.exec("main",
//!     "INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING",
//!     .{ key, customer, wk.pg.numeric("12.50") }, .{});
//! ```
//!
//! The host never sends a statement twice: a retry is the caller's, and a
//! write retried after an unknown outcome (`lastFailure()`) must be keyed (a
//! unique column and `ON CONFLICT DO NOTHING`), with a key that comes from the
//! caller's request, never from a counter in the actor's database.
//!
//! A component that calls none of these imports no `wasmkeep:connect`. One that
//! does is deployed only once every node of the app carries connectors, and
//! one that calls `begin` once every node carries transactions across calls.
const std = @import("std");
const c = @import("wasmkeep_c");

/// Why a call failed; `wk.lastError()` says it in words, and `lastFailure()`
/// what it means for a retry.
/// - `Sql`: the server answered an error (`lastFailure().sqlstate()`: `23505`
///   for a unique violation); nothing of the statement or the batch was kept;
/// - `NotAllowed`: the binding does not exist, this class is not listed, it
///   has no URL, or the statement was refused before anything was sent;
/// - `Unavailable`: no byte of the call can have reached the server: safe to
///   retry;
/// - `Timeout`: the deadline passed after the call was sent: an unknown
///   outcome;
/// - `UnknownOutcome`: the connection broke once a byte may have left;
/// - `TooLarge`: the request or the answer passed a limit. In a `batch` or a
///   transaction nothing is kept; after `query` or `exec`, what the statement
///   changed may have been kept.
pub const Error = error{ Sql, NotAllowed, Unavailable, Timeout, UnknownOutcome, TooLarge };

fn failed() Error {
    const kinds = .{
        .{ "sql", error.Sql },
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
    raw: c.wk_pg_error,

    /// For `error.Sql`, else empty.
    pub fn sqlstate(self: *const Failure) []const u8 {
        return std.mem.sliceTo(&self.raw.sqlstate, 0);
    }

    /// The failed statement's index in a batch, for `error.Sql`.
    pub fn statement(self: *const Failure) ?usize {
        return if (self.raw.statement < 0) null else @intCast(self.raw.statement);
    }

    /// What the call changes may have been kept: run it again only if it is
    /// keyed.
    pub fn unknownOutcome(self: *const Failure) bool {
        return self.raw.unknown_outcome;
    }

    /// Nothing of the call reached the server: running it again cannot run it
    /// twice.
    pub fn safeToRetry(self: *const Failure) bool {
        return self.raw.safe_to_retry;
    }
};

pub fn lastFailure() Failure {
    return .{ .raw = c.wk_pg_last_error() };
}

/// A parameter with its type spelled out, or a cell.
pub const Value = c.wk_pg_value;

fn bytes(kind: c_int, s: []const u8) Value {
    return c.wk_pg_bytes_(@intCast(kind), s.ptr, s.len);
}

/// `int2`.
pub fn int16(v: i16) Value {
    return c.wk_pg_int16(v);
}
/// `int4`.
pub fn int32(v: i32) Value {
    return c.wk_pg_int32(v);
}
/// `float4`.
pub fn float32(v: f32) Value {
    return c.wk_pg_float32(v);
}
/// `bytea`.
pub fn bytea(v: []const u8) Value {
    return bytes(c.WK_PG_BYTEA, v);
}
/// `numeric`, as exact decimal text (`-12.50`, `NaN`).
pub fn numeric(v: []const u8) Value {
    return bytes(c.WK_PG_NUMERIC, v);
}
/// `uuid`, as text.
pub fn uuid(v: []const u8) Value {
    return bytes(c.WK_PG_UUID, v);
}
/// `json` or `jsonb`, as text.
pub fn json(v: []const u8) Value {
    return bytes(c.WK_PG_JSON, v);
}
/// `date`, ISO 8601 (`2026-11-14`).
pub fn date(v: []const u8) Value {
    return bytes(c.WK_PG_DATE, v);
}
/// `time`, ISO 8601 (`13:05:00.25`).
pub fn time(v: []const u8) Value {
    return bytes(c.WK_PG_TIME, v);
}
/// `timestamp` (without time zone), ISO 8601.
pub fn timestamp(v: []const u8) Value {
    return bytes(c.WK_PG_TIMESTAMP, v);
}
/// `timestamptz`, in microseconds since the Unix epoch.
pub fn timestamptz(micros: i64) Value {
    return c.wk_pg_timestamptz(micros);
}

/// A parameter: null, a bool, an integer (an `i16` is an `int2`, an `i32` an
/// `int4`, any other an `int8`), a float (`f32` a `float4`, else `float8`), a
/// `[]const u8` (text: Postgres casts it where the statement says,
/// `$1::inet`), an optional of those, or a `Value`.
fn toValue(v: anytype) Value {
    const T = @TypeOf(v);
    if (T == Value) return v;
    switch (@typeInfo(T)) {
        .null => return c.wk_pg_null(),
        .bool => return c.wk_pg_boolean(v),
        .int, .comptime_int => return if (T == i16) int16(v) else if (T == i32) int32(v) else c.wk_pg_int64(@intCast(v)),
        .float, .comptime_float => return if (T == f32) float32(v) else c.wk_pg_float64(@floatCast(v)),
        .optional => return if (v) |x| toValue(x) else c.wk_pg_null(),
        .pointer => |p| {
            if (p.size == .slice and p.child == u8) return bytes(c.WK_PG_TEXT, v);
            if (p.size == .one) {
                const child = @typeInfo(p.child);
                if (child == .array and child.array.child == u8) return bytes(c.WK_PG_TEXT, v);
            }
        },
        else => {},
    }
    @compileError("cannot bind " ++ @typeName(T) ++ " to PostgreSQL");
}

fn Values(comptime T: type) type {
    return [@typeInfo(T).@"struct".field_names.len]Value;
}

/// The values of a tuple of parameters, for a `Statement`.
pub fn params(tuple: anytype) Values(@TypeOf(tuple)) {
    var out: Values(@TypeOf(tuple)) = undefined;
    inline for (@typeInfo(@TypeOf(tuple)).@"struct".field_names, 0..) |name, i| out[i] = toValue(@field(tuple, name));
    return out;
}

/// What a call takes.
pub const Options = struct {
    /// 0: 5,000; never past the event's deadline.
    timeout_ms: u32 = 0,
};

/// Query results; call `deinit` when done (text read from them is valid until
/// then).
pub const Rows = struct {
    raw: c.wk_pg_rows,

    pub fn len(self: *const Rows) usize {
        return self.raw.count;
    }

    pub fn columns(self: *const Rows) usize {
        return self.raw.columns;
    }

    /// The index of the first column of this name.
    pub fn column(self: *const Rows, name: [*:0]const u8) ?usize {
        const i = c.wk_pg_column(&self.raw, name);
        return if (i < 0) null else @intCast(i);
    }

    pub fn columnName(self: *const Rows, i: usize) []const u8 {
        const name = c.wk_pg_column_name(&self.raw, i);
        return if (name.len == 0) "" else name.ptr[0..name.len];
    }

    /// The type OID Postgres sent.
    pub fn columnType(self: *const Rows, i: usize) u32 {
        return c.wk_pg_column_type(&self.raw, i);
    }

    pub fn get(self: *const Rows, row: usize, col: usize) Value {
        return c.wk_pg_get(&self.raw, row, col);
    }

    pub fn isNull(self: *const Rows, row: usize, col: usize) bool {
        return self.get(row, col).type == c.WK_PG_NULL;
    }

    /// Null for another type.
    pub fn boolean(self: *const Rows, row: usize, col: usize) ?bool {
        const v = self.get(row, col);
        return if (v.type == c.WK_PG_BOOLEAN) v.as.boolean else null;
    }

    /// `int2`, `int4`, `int8`, and `timestamptz` (microseconds since the Unix
    /// epoch, UTC); null for another type.
    pub fn int(self: *const Rows, row: usize, col: usize) ?i64 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_PG_INT16, c.WK_PG_INT32, c.WK_PG_INT64, c.WK_PG_TIMESTAMPTZ => v.as.integer,
            else => null,
        };
    }

    /// `float4` and `float8`; null for another type.
    pub fn real(self: *const Rows, row: usize, col: usize) ?f64 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_PG_FLOAT32, c.WK_PG_FLOAT64 => v.as.real,
            else => null,
        };
    }

    /// Text, `bytea`, and every type that travels as text (`numeric` as exact
    /// text, `uuid`, `json`, `date`, `time`, `timestamp`, and a type with no
    /// case of its own); null for another type.
    pub fn text(self: *const Rows, row: usize, col: usize) ?[]const u8 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_PG_NULL, c.WK_PG_BOOLEAN, c.WK_PG_INT16, c.WK_PG_INT32, c.WK_PG_INT64 => null,
            c.WK_PG_FLOAT32, c.WK_PG_FLOAT64, c.WK_PG_TIMESTAMPTZ => null,
            else => if (v.as.text.len == 0) "" else v.as.text.ptr[0..v.as.text.len],
        };
    }

    pub fn deinit(self: *Rows) void {
        c.wk_pg_rows_free(&self.raw);
    }
};

/// One statement that returns rows (a `SELECT`, or a write with `RETURNING`).
/// `args` is a tuple: `.{ 42, "text", null, wk.pg.numeric("1.5") }`.
pub fn query(binding: [*:0]const u8, sql: [*:0]const u8, args: anytype, options: Options) Error!Rows {
    const values = params(args);
    var rows: Rows = undefined;
    if (!c.wk_pg_query_v(&rows.raw, binding, sql, &values, values.len, options.timeout_ms)) return failed();
    return rows;
}

/// One statement that returns no rows; returns the number of rows it changed.
pub fn exec(binding: [*:0]const u8, sql: [*:0]const u8, args: anytype, options: Options) Error!u64 {
    const values = params(args);
    const n = c.wk_pg_exec_v(binding, sql, &values, values.len, options.timeout_ms);
    return if (n < 0) failed() else @intCast(n);
}

/// One statement of a `batch`: `queryStmt`, `execStmt`.
pub const Statement = c.wk_pg_statement;

/// A statement of a `batch` answering its rows. `values`: what `params` makes,
/// which must outlive the batch.
pub fn queryStmt(sql: [*:0]const u8, values: []const Value) Statement {
    return .{ .sql = sql, .params = values.ptr, .param_count = values.len, .rows = true };
}

/// A statement of a `batch` answering the number of rows it changed.
pub fn execStmt(sql: [*:0]const u8, values: []const Value) Statement {
    return .{ .sql = sql, .params = values.ptr, .param_count = values.len, .rows = false };
}

/// What one statement of a `batch` answered; the rows go with `deinit`.
pub const Outcome = extern struct {
    raw: c.wk_pg_outcome,

    /// Of a `queryStmt`. They are the outcome's: do not `deinit` them.
    pub fn rows(self: *const Outcome) ?Rows {
        return if (self.raw.has_rows) .{ .raw = self.raw.rows } else null;
    }

    /// The number of rows an `execStmt` changed.
    pub fn changed(self: *const Outcome) ?u64 {
        return if (self.raw.has_rows) null else self.raw.changed;
    }

    pub fn deinit(self: *Outcome) void {
        c.wk_pg_outcomes_free(&self.raw, 1);
    }
};

/// Several statements in one transaction, in order, with no code between them:
/// all kept, or none. `out[i]` is what `statements[i]` answered. At most 100.
///
/// ```zig
/// const row = wk.pg.params(.{ 1, "a" });
/// var out: [2]wk.pg.Outcome = undefined;
/// try wk.pg.batch("main", &.{
///     wk.pg.execStmt("INSERT INTO t VALUES ($1, $2)", &row),
///     wk.pg.queryStmt("SELECT count(*) FROM t", &.{}),
/// }, .{}, &out);
/// defer for (&out) |*o| o.deinit();
/// ```
pub fn batch(binding: [*:0]const u8, statements: []const Statement, options: Options, out: []Outcome) Error!void {
    std.debug.assert(out.len == statements.len);
    if (!c.wk_pg_batch(binding, statements.ptr, statements.len, options.timeout_ms, @ptrCast(out.ptr))) return failed();
}

/// An open transaction across calls (`begin`), on a connection lent to this
/// event alone. After `commit`, `rollback`, its timeout or the end of its
/// event, every call on it fails (`error.Timeout` after its timeout,
/// `error.NotAllowed` otherwise). An `error.Sql` from a statement aborts it on
/// the server: its later statements are refused there, and a commit keeps
/// nothing.
pub const Transaction = struct {
    raw: c.wk_pg_transaction,

    /// One statement that returns rows, inside the transaction.
    pub fn query(self: *Transaction, sql: [*:0]const u8, args: anytype, options: Options) Error!Rows {
        const values = params(args);
        var rows: Rows = undefined;
        if (!c.wk_pg_tx_query_v(&self.raw, &rows.raw, sql, &values, values.len, options.timeout_ms)) return failed();
        return rows;
    }

    /// One statement that returns no rows, inside the transaction; returns the
    /// number of rows it changed.
    pub fn exec(self: *Transaction, sql: [*:0]const u8, args: anytype, options: Options) Error!u64 {
        const values = params(args);
        const n = c.wk_pg_tx_exec_v(&self.raw, sql, &values, values.len, options.timeout_ms);
        return if (n < 0) failed() else @intCast(n);
    }

    /// Commits, and gives the connection back. `error.Sql` (a deferred
    /// constraint, or a transaction an earlier error aborted) means nothing was
    /// kept; `error.UnknownOutcome`, that it may have been.
    pub fn commit(self: *Transaction) Error!void {
        if (!c.wk_pg_commit(&self.raw)) return failed();
    }

    /// Rolls back, and gives the connection back.
    pub fn rollback(self: *Transaction) Error!void {
        if (!c.wk_pg_rollback(&self.raw)) return failed();
    }

    /// Lets go of the transaction: rolled back if still open. Safe to call more
    /// than once, and after a commit or a rollback.
    pub fn deinit(self: *Transaction) void {
        c.wk_pg_close(&self.raw);
    }
};

/// Begins a transaction on a connection of `binding`; `options` bound the wait
/// for a connection and the `BEGIN`.
///
/// ```zig
/// var tx = try wk.pg.begin("main", .{});
/// defer tx.deinit(); // rolls back if not committed
/// _ = try tx.exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", .{ amount, id }, .{});
/// try tx.commit();
/// ```
///
/// One open transaction per event, across bindings, and while it is open
/// `query`, `exec` and `batch` on its binding are refused (`error.NotAllowed`):
/// run the statement in the transaction. It lives at most the binding's
/// `transaction-timeout-ms` (5 s by default, at most 10 s) and never past the
/// event: the node then rolls it back. Refused on a `read-only` binding.
pub fn begin(binding: [*:0]const u8, options: Options) Error!Transaction {
    var tx: Transaction = undefined;
    if (!c.wk_pg_begin(binding, options.timeout_ms, &tx.raw)) return failed();
    return tx;
}

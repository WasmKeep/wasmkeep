//! MySQL and MariaDB through a binding the app declares (ADR 0032), over the C
//! SDK's (`wasmkeep_connect.h`: add `wasmkeep_connect.c` to the build): one
//! statement (`query`, `exec`) or several in one transaction (`batch`) on a
//! connection the node keeps in a pool. The app names the binding
//! (`[connections.main]` with `kind = "mysql"` in `wasmkeep.toml`); the node
//! holds the URL and its password, and never hands them over.
//!
//! ```zig
//! var rows = try wk.mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", .{customer}, .{});
//! defer rows.deinit();
//! const total = rows.text(0, 1); // DECIMAL, as exact text
//!
//! // A write keyed by the caller's request: run again after an unknown
//! // outcome, it lands once.
//! const done = try wk.mysql.exec("main",
//!     "INSERT IGNORE INTO orders (`key`, customer, total) VALUES (?, ?, ?)",
//!     .{ key, customer, wk.mysql.decimal("12.50") }, .{});
//! // done.rows, done.last_insert_id (the AUTO_INCREMENT value, if one was generated)
//! ```
//!
//! The host never sends a statement twice: a retry is the caller's, and a
//! write retried after an unknown outcome (`lastFailure()`) must be keyed (a
//! unique key and `INSERT IGNORE` or `ON DUPLICATE KEY UPDATE`), with a key that
//! comes from the caller's request, never from a counter in the actor's
//! database.
//!
//! A component that calls none of these imports no `wasmkeep:connect/mysql`. One
//! that does is deployed only once every node of the app carries the MySQL
//! connector.
const std = @import("std");
const c = @import("wasmkeep_c");

/// Why a call failed; `wk.lastError()` says it in words, and `lastFailure()`
/// what it means for a retry.
/// - `Sql`: the server answered an error (`lastFailure().code()`: 1062 for a
///   duplicate key); in a `batch` nothing of it was kept;
/// - `NotAllowed`: the binding does not exist, this class is not listed, it
///   has no URL, or the statement was refused before anything was sent;
/// - `Unavailable`: no byte of the call can have reached the server: safe to
///   retry;
/// - `Timeout`: the deadline passed after the call was sent: an unknown
///   outcome;
/// - `UnknownOutcome`: the connection broke once a byte may have left;
/// - `TooLarge`: the request or the answer passed a limit. In a `batch`
///   nothing is kept; after `query` or `exec`, what the statement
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
    raw: c.wk_mysql_error,

    /// The MySQL error number, for `error.Sql`, else 0.
    pub fn code(self: *const Failure) u16 {
        return self.raw.code;
    }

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
    return .{ .raw = c.wk_mysql_last_error() };
}

/// A parameter with its type spelled out, or a cell.
pub const Value = c.wk_mysql_value;

fn bytes(kind: c_int, s: []const u8) Value {
    return c.wk_mysql_bytes_(@intCast(kind), s.ptr, s.len);
}

/// `FLOAT`.
pub fn float32(v: f32) Value {
    return c.wk_mysql_float32(v);
}
/// Binary: a plain `[]const u8` binds as text.
pub fn binary(v: []const u8) Value {
    return bytes(c.WK_MYSQL_BYTES, v);
}
/// `DECIMAL`, as exact decimal text (`-12.50`).
pub fn decimal(v: []const u8) Value {
    return bytes(c.WK_MYSQL_DECIMAL, v);
}
/// `JSON`, as text.
pub fn json(v: []const u8) Value {
    return bytes(c.WK_MYSQL_JSON, v);
}
/// `DATE` (`2026-11-14`).
pub fn date(v: []const u8) Value {
    return bytes(c.WK_MYSQL_DATE, v);
}
/// `TIME`, a duration (`13:05:00.25`, `-838:59:59`).
pub fn time(v: []const u8) Value {
    return bytes(c.WK_MYSQL_TIME, v);
}
/// `DATETIME` or `TIMESTAMP`: ISO 8601 without a zone, read as UTC.
pub fn datetime(v: []const u8) Value {
    return bytes(c.WK_MYSQL_DATETIME, v);
}

/// A parameter: null, a bool (1 or 0), an integer (a signed one as a signed
/// `BIGINT`, an unsigned one as an unsigned one), a float (`f32` a `FLOAT`, else
/// `DOUBLE`), a `[]const u8` (text), an optional of those, or a `Value`.
fn toValue(v: anytype) Value {
    const T = @TypeOf(v);
    if (T == Value) return v;
    switch (@typeInfo(T)) {
        .null => return c.wk_mysql_null(),
        .bool => return c.wk_mysql_int64(@intFromBool(v)),
        .int => |i| return if (i.signedness == .signed) c.wk_mysql_int64(@intCast(v)) else c.wk_mysql_uint64(@intCast(v)),
        .comptime_int => return c.wk_mysql_int64(v),
        .float, .comptime_float => return if (T == f32) float32(v) else c.wk_mysql_float64(@floatCast(v)),
        .optional => return if (v) |x| toValue(x) else c.wk_mysql_null(),
        .pointer => |p| {
            if (p.size == .slice and p.child == u8) return bytes(c.WK_MYSQL_TEXT, v);
            if (p.size == .one) {
                const child = @typeInfo(p.child);
                if (child == .array and child.array.child == u8) return bytes(c.WK_MYSQL_TEXT, v);
            }
        },
        else => {},
    }
    @compileError("cannot bind " ++ @typeName(T) ++ " to MySQL");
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
    raw: c.wk_mysql_rows,

    pub fn len(self: *const Rows) usize {
        return self.raw.count;
    }

    pub fn columns(self: *const Rows) usize {
        return self.raw.columns;
    }

    /// The index of the first column of this name.
    pub fn column(self: *const Rows, name: [*:0]const u8) ?usize {
        const i = c.wk_mysql_column(&self.raw, name);
        return if (i < 0) null else @intCast(i);
    }

    pub fn columnName(self: *const Rows, i: usize) []const u8 {
        const name = c.wk_mysql_column_name(&self.raw, i);
        return if (name.len == 0) "" else name.ptr[0..name.len];
    }

    /// The type MySQL sent (3 is `INT`, 253 `VARCHAR`).
    pub fn columnType(self: *const Rows, i: usize) u8 {
        return c.wk_mysql_column_type(&self.raw, i);
    }

    /// The flags MySQL sent (32 is `UNSIGNED`).
    pub fn columnFlags(self: *const Rows, i: usize) u16 {
        return c.wk_mysql_column_flags(&self.raw, i);
    }

    pub fn get(self: *const Rows, row: usize, col: usize) Value {
        return c.wk_mysql_get(&self.raw, row, col);
    }

    pub fn isNull(self: *const Rows, row: usize, col: usize) bool {
        return self.get(row, col).type == c.WK_MYSQL_NULL;
    }

    /// The signed integer types (`BOOLEAN` is 0 or 1), and an unsigned one that
    /// fits; null for another type.
    pub fn int(self: *const Rows, row: usize, col: usize) ?i64 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_MYSQL_INT64 => v.as.integer,
            c.WK_MYSQL_UINT64 => std.math.cast(i64, v.as.natural),
            else => null,
        };
    }

    /// The unsigned integer types and `YEAR`, and a signed one that is not
    /// negative; null for another type.
    pub fn uint(self: *const Rows, row: usize, col: usize) ?u64 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_MYSQL_UINT64 => v.as.natural,
            c.WK_MYSQL_INT64 => std.math.cast(u64, v.as.integer),
            else => null,
        };
    }

    /// `FLOAT` and `DOUBLE`; null for another type.
    pub fn real(self: *const Rows, row: usize, col: usize) ?f64 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_MYSQL_FLOAT32, c.WK_MYSQL_FLOAT64 => v.as.real,
            else => null,
        };
    }

    /// Text, binary, and every type that travels as text (`DECIMAL` as exact
    /// text, `JSON`, `DATE`, `TIME`, and `DATETIME` and `TIMESTAMP` in UTC); null
    /// for another type.
    pub fn text(self: *const Rows, row: usize, col: usize) ?[]const u8 {
        const v = self.get(row, col);
        return switch (v.type) {
            c.WK_MYSQL_NULL, c.WK_MYSQL_INT64, c.WK_MYSQL_UINT64, c.WK_MYSQL_FLOAT32, c.WK_MYSQL_FLOAT64 => null,
            else => if (v.as.text.len == 0) "" else v.as.text.ptr[0..v.as.text.len],
        };
    }

    pub fn deinit(self: *Rows) void {
        c.wk_mysql_rows_free(&self.raw);
    }
};

/// One statement that returns rows (a `SELECT`). `args` is a tuple: `.{ 42,
/// "text", null, wk.mysql.decimal("1.5") }`.
pub fn query(binding: [*:0]const u8, sql: [*:0]const u8, args: anytype, options: Options) Error!Rows {
    const values = params(args);
    var rows: Rows = undefined;
    if (!c.wk_mysql_query_v(&rows.raw, binding, sql, &values, values.len, options.timeout_ms)) return failed();
    return rows;
}

/// What a statement that returns no rows did.
pub const Changed = struct {
    /// It matched.
    rows: u64,
    /// The `AUTO_INCREMENT` value it generated, if any.
    last_insert_id: ?u64,

    fn of(raw: c.wk_mysql_changed) Changed {
        return .{ .rows = raw.rows, .last_insert_id = if (raw.has_insert_id) raw.last_insert_id else null };
    }
};

/// One statement that returns no rows.
pub fn exec(binding: [*:0]const u8, sql: [*:0]const u8, args: anytype, options: Options) Error!Changed {
    const values = params(args);
    var changed: c.wk_mysql_changed = undefined;
    if (!c.wk_mysql_exec_v(&changed, binding, sql, &values, values.len, options.timeout_ms)) return failed();
    return Changed.of(changed);
}

/// One statement of a `batch`: `queryStmt`, `execStmt`.
pub const Statement = c.wk_mysql_statement;

/// A statement of a `batch` answering its rows. `values`: what `params` makes,
/// which must outlive the batch.
pub fn queryStmt(sql: [*:0]const u8, values: []const Value) Statement {
    return .{ .sql = sql, .params = values.ptr, .param_count = values.len, .rows = true };
}

/// A statement of a `batch` answering what it changed.
pub fn execStmt(sql: [*:0]const u8, values: []const Value) Statement {
    return .{ .sql = sql, .params = values.ptr, .param_count = values.len, .rows = false };
}

/// What one statement of a `batch` answered; the rows go with `deinit`.
pub const Outcome = extern struct {
    raw: c.wk_mysql_outcome,

    /// Of a `queryStmt`. They are the outcome's: do not `deinit` them.
    pub fn rows(self: *const Outcome) ?Rows {
        return if (self.raw.has_rows) .{ .raw = self.raw.rows } else null;
    }

    /// What an `execStmt` did.
    pub fn changed(self: *const Outcome) ?Changed {
        return if (self.raw.has_rows) null else Changed.of(self.raw.changed);
    }

    pub fn deinit(self: *Outcome) void {
        c.wk_mysql_outcomes_free(&self.raw, 1);
    }
};

/// Several statements in one transaction, in order, with no code between them:
/// all kept, or none (on InnoDB; a statement MySQL commits on its own is
/// refused). `out[i]` is what `statements[i]` answered. At most 100.
///
/// ```zig
/// const row = wk.mysql.params(.{ 1, "a" });
/// var out: [2]wk.mysql.Outcome = undefined;
/// try wk.mysql.batch("main", &.{
///     wk.mysql.execStmt("INSERT INTO t VALUES (?, ?)", &row),
///     wk.mysql.queryStmt("SELECT count(*) FROM t", &.{}),
/// }, .{}, &out);
/// defer for (&out) |*o| o.deinit();
/// ```
pub fn batch(binding: [*:0]const u8, statements: []const Statement, options: Options, out: []Outcome) Error!void {
    std.debug.assert(out.len == statements.len);
    if (!c.wk_mysql_batch(binding, statements.ptr, statements.len, options.timeout_ms, @ptrCast(out.ptr))) return failed();
}

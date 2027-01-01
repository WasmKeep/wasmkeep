//! The client of a database kept by one actor (ADR 0029), over the C SDK's
//! (`wasmkeep_db.h`: add `wasmkeep_db.c` to the build): an actor whose SQLite
//! database holds an app's tables, one writer, which runs the SQL that the
//! app's other actors send it. The class that owns the tables is `db.wasm` of a
//! release, or one in Rust or TypeScript (examples/db, examples/ts-db).
//!
//! ```zig
//! const main = wk.db.Client.init("db/main").migrations(&.{
//!     "CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)",
//! });
//!
//! _ = try main.exec("INSERT INTO todos (text) VALUES (?1)", .{"buy milk"});
//! var rows = try main.query("SELECT id, text FROM todos WHERE done = ?1", .{0});
//! defer rows.deinit();
//! for (0..rows.len()) |i| {
//!     // rows.int(i, 0), rows.text(i, 1)
//! }
//! ```
//!
//! SQL comes from your code, never from a client: the database runs whatever
//! SQL its callers send. Never pass SQL text from a request to a `Client`, and
//! bind every value as a parameter (`?1`), never by formatting it into the SQL.
const std = @import("std");
const c = @import("wasmkeep_c");
const wk = @import("wasmkeep.zig");

/// Why a request failed; `lastError()` says it in words, and `lastSqlKind()`,
/// `lastStatement()` and `lastStatus()` say more.
/// - `Sql`: a statement failed in the database, or the transaction failed to
///   begin or commit. Nothing of the request was kept;
/// - `NotAllowed`: a statement controls the transaction (`BEGIN`, `COMMIT`,
///   ...), refused before anything ran;
/// - `TooLarge`: the request or its answer is over a limit of the database;
/// - `Call`: the call failed, the commit was kept locally but could not be made
///   durable, or the database answered 200 with something that cannot be read.
///   A write may then have been committed;
/// - `Refused`: any other answer (403 for a refused caller, 400 for text that
///   is not UTF-8).
pub const Error = error{ Sql, NotAllowed, TooLarge, Call, Refused };

var last: c.wk_db_error = .{};

/// The last failure's message, worded as in the Rust SDK (valid until the next
/// failure).
pub fn lastError() []const u8 {
    return std.mem.sliceTo(&last.message, 0);
}

/// The host's kind for the last `error.Sql`: `syntax`, `constraint`, `bind`,
/// `multiple-statements`, `quota-exceeded`, `not-allowed` or `internal`.
pub fn lastSqlKind() []const u8 {
    return if (last.sql_kind == null) "" else std.mem.span(last.sql_kind);
}

/// The failed statement's index, for `error.Sql` and `error.NotAllowed`; null
/// when the transaction failed to begin or commit.
pub fn lastStatement() ?usize {
    return if (last.statement < 0) null else @intCast(last.statement);
}

/// The database's status for the last `error.Refused`.
pub fn lastStatus() u16 {
    return last.status;
}

fn failed() Error {
    return switch (last.kind) {
        c.WK_DB_SQL => error.Sql,
        c.WK_DB_NOT_ALLOWED => error.NotAllowed,
        c.WK_DB_TOO_LARGE => error.TooLarge,
        c.WK_DB_CALL => error.Call,
        else => error.Refused,
    };
}

/// The rows of a query; call `deinit` when done (text read from them is valid
/// until then).
pub const Rows = struct {
    raw: c.wk_db_rows,

    pub fn len(self: *const Rows) usize {
        return self.raw.count;
    }

    /// The index of the first column of this name.
    pub fn column(self: *const Rows, name: [*:0]const u8) ?usize {
        const i = c.wk_db_column(&self.raw, name);
        return if (i < 0) null else @intCast(i);
    }

    pub fn columnName(self: *const Rows, i: usize) []const u8 {
        const name = c.wk_db_column_name(&self.raw, i);
        return if (name.len == 0) "" else name.ptr[0..name.len];
    }

    pub fn get(self: *const Rows, row: usize, col: usize) c.wk_value {
        return c.wk_db_get(&self.raw, row, col);
    }

    pub fn isNull(self: *const Rows, row: usize, col: usize) bool {
        return self.get(row, col).type == c.WK_NULL;
    }

    pub fn int(self: *const Rows, row: usize, col: usize) i64 {
        return wk.intOf(self.get(row, col));
    }

    pub fn real(self: *const Rows, row: usize, col: usize) f64 {
        return wk.realOf(self.get(row, col));
    }

    /// Text or blob bytes; empty for other types.
    pub fn text(self: *const Rows, row: usize, col: usize) []const u8 {
        return wk.textOf(self.get(row, col));
    }

    pub fn deinit(self: *Rows) void {
        c.wk_db_rows_free(&self.raw);
    }
};

/// A tuple as the values of a statement: `.{ 42, "text", null, wk.Blob{ .bytes
/// = b } }`.
pub const params = wk.toValues;

/// One statement of a `batch` or a `read`: `queryStmt`, `execStmt`.
pub const Statement = c.wk_db_statement;

/// A statement answering its rows: a `SELECT`, or a write with `RETURNING`.
/// `values`: what `params` makes, which must outlive the call.
pub fn queryStmt(sql: [*:0]const u8, values: []const c.wk_value) Statement {
    return .{ .sql = sql, .params = values.ptr, .param_count = values.len, .rows = true };
}

/// A statement answering the number of rows it changed.
pub fn execStmt(sql: [*:0]const u8, values: []const c.wk_value) Statement {
    return .{ .sql = sql, .params = values.ptr, .param_count = values.len, .rows = false };
}

/// What one statement answered; the rows go with `deinit`.
pub const Outcome = extern struct {
    raw: c.wk_db_outcome,

    /// Of a `queryStmt`. They are the outcome's: do not `deinit` them.
    pub fn rows(self: *const Outcome) ?Rows {
        return if (self.raw.has_rows) .{ .raw = self.raw.rows } else null;
    }

    /// The number of rows an `execStmt` changed.
    pub fn changed(self: *const Outcome) ?u64 {
        return if (self.raw.has_rows) null else self.raw.changed;
    }

    pub fn deinit(self: *Outcome) void {
        c.wk_db_outcomes_free(&self.raw, 1);
    }
};

/// Reaches one database actor: a plain value, copy it freely.
pub const Client = struct {
    raw: c.wk_db,

    /// The database at `address` (`class/name`, such as `db/main`), borrowed.
    /// If the name comes from a request (one database per tenant), check it
    /// against the names you serve first. Usable at comptime.
    pub fn init(address: [*:0]const u8) Client {
        return .{ .raw = .{ .address = address } };
    }

    /// The same with the schema, for a database whose class is `db.wasm` of a
    /// release: statements, in order, borrowed. A request to a database that has
    /// not applied them all brings them first, and is then sent again. Only ever
    /// append to the list, and give the same one to every client of the database.
    ///
    /// A list that is a beginning of what is applied goes on, so old code works
    /// while a deploy rolls: a migration must leave the version before working.
    pub fn migrations(self: Client, list: []const [*:0]const u8) Client {
        var with = self;
        with.raw.migrations = @ptrCast(list.ptr);
        with.raw.migration_count = list.len;
        return with;
    }

    /// Applies the migrations that the database lacks, each once and in its own
    /// durable transaction; how many. For a deploy step: a slow one is then in no
    /// user's request.
    pub fn migrate(self: *const Client) Error!u64 {
        var applied: u64 = 0;
        if (!c.wk_db_migrate(&self.raw, &applied, &last)) return failed();
        return applied;
    }

    /// Runs one read. It never changes the database: it runs in a transaction
    /// that is rolled back. `args` is a tuple, as for `wk.query`.
    pub fn query(self: *const Client, sql: [*:0]const u8, args: anytype) Error!Rows {
        const values = params(args);
        var rows: Rows = undefined;
        if (!c.wk_db_query_v(&self.raw, &rows.raw, &last, sql, &values, values.len)) return failed();
        return rows;
    }

    /// Runs one write, durably; returns the number of rows it changed.
    pub fn exec(self: *const Client, sql: [*:0]const u8, args: anytype) Error!u64 {
        const values = params(args);
        var changed: u64 = 0;
        if (!c.wk_db_exec_v(&self.raw, &changed, &last, sql, &values, values.len)) return failed();
        return changed;
    }

    /// Runs `statements` in order in one transaction, committed durably once
    /// all succeed: all are kept, or none. `out[i]` is what `statements[i]`
    /// answered.
    ///
    /// ```zig
    /// const milk = wk.db.params(.{"buy milk"});
    /// var out: [2]wk.db.Outcome = undefined;
    /// try main.batch(&.{
    ///     wk.db.queryStmt("INSERT INTO todos (text) VALUES (?1) RETURNING id", &milk),
    ///     wk.db.execStmt("DELETE FROM todos WHERE done = 1", &.{}),
    /// }, &out);
    /// defer for (&out) |*o| o.deinit();
    /// ```
    pub fn batch(self: *const Client, statements: []const Statement, out: []Outcome) Error!void {
        std.debug.assert(out.len == statements.len);
        if (!c.wk_db_batch(&self.raw, statements.ptr, statements.len, @ptrCast(out.ptr), &last)) return failed();
    }

    /// Runs reads in order in one transaction, so they see the same data; it is
    /// rolled back, so nothing they do is kept.
    pub fn read(self: *const Client, statements: []const Statement, out: []Outcome) Error!void {
        std.debug.assert(out.len == statements.len);
        if (!c.wk_db_read(&self.raw, statements.ptr, statements.len, @ptrCast(out.ptr), &last)) return failed();
    }
};

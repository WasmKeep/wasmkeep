/* The client of a database kept by one actor (ADR 0029), for C: an actor whose
 * SQLite database holds an app's tables, one writer, which runs the SQL that
 * the app's other actors send it. Included by wasmkeep.h; add wasmkeep_db.c to
 * the build to use it.
 *
 *     static const char *const schema[] = {"CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"};
 *     static const wk_db main_db = {.address = "db/main", .migrations = schema, .migration_count = 1};
 *
 *     wk_db_error err;
 *     if (!wk_db_exec(&main_db, NULL, &err, "INSERT INTO todos (text) VALUES (?1)", wk_text("buy milk")))
 *       return wk_reply(503, "%s\n", err.message);
 *     wk_db_rows rows;
 *     if (!wk_db_query(&main_db, &rows, &err, "SELECT id, text FROM todos WHERE done = ?1", wk_int(0)))
 *       return wk_reply(503, "%s\n", err.message);
 *     for (size_t i = 0; i < rows.count; i++) {
 *       int64_t id = wk_db_get_int(&rows, i, 0);
 *       wk_bytes text = wk_db_get_text(&rows, i, 1);
 *     }
 *     wk_db_rows_free(&rows);
 *
 * The class that owns the tables is db.wasm of a release, or one in Rust or
 * TypeScript (examples/db, examples/ts-db); this client speaks its protocol (`/wasmkeep-db/v1`) over
 * actors.call, byte for byte as their own clients do.
 *
 * SQL comes from your code, never from a client: the database runs whatever SQL
 * its callers send. Never pass SQL text from a request, and bind every value as
 * a parameter (`?1`), never by formatting it into the SQL. */
#ifndef WASMKEEP_DB_H
#define WASMKEEP_DB_H

#include "wasmkeep.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum wk_db_error_kind {
  WK_DB_OK = 0,
  /* A statement failed in the database (`statement`), or the transaction
   * failed to begin or commit (-1). Nothing of the request was kept. */
  WK_DB_SQL,
  /* A statement controls the transaction (BEGIN, COMMIT, ...), refused before
   * anything ran. */
  WK_DB_NOT_ALLOWED,
  /* The request or its answer is over a limit of the database. */
  WK_DB_TOO_LARGE,
  /* The call failed, the commit was kept locally but could not be made durable,
   * the database answered 200 with something that cannot be read, or this actor
   * has no memory left for the answer. A write may then have been committed. */
  WK_DB_CALL,
  /* Any other answer (`status`: 403 for a refused caller, 400 for text that is
   * not UTF-8). */
  WK_DB_REFUSED,
} wk_db_error_kind;

typedef struct wk_db_error {
  wk_db_error_kind kind;
  /* For WK_DB_SQL: syntax, constraint, bind, multiple-statements,
   * quota-exceeded, not-allowed or internal; else "". */
  const char *sql_kind;
  int statement;     /* for WK_DB_SQL and WK_DB_NOT_ALLOWED, from 0; else -1 */
  uint16_t status;   /* for WK_DB_REFUSED */
  char message[512]; /* NUL-terminated, as Rust's Display; cut where it is longer */
} wk_db_error;

/* ---------------------------------------------------------------- rows */

/* The rows of a query. Free with wk_db_rows_free. Reading an answer of many
 * small cells takes up to ten times its size: 80 MB for one of 8 MiB, the most
 * that a database answers unless its class says otherwise. An actor has 128 MB:
 * ask for fewer rows at a time (LIMIT) rather than raise that. */
typedef struct wk_db_rows {
  size_t count; /* rows */
  size_t columns;
  void *raw_; /* private */
} wk_db_rows;
void wk_db_rows_free(wk_db_rows *rows);
/* A cell; WK_NULL outside the result. Its bytes live until the rows are freed. */
wk_value wk_db_get(const wk_db_rows *rows, size_t row, size_t column);
/* The index of the first column of this name, or -1. */
long wk_db_column(const wk_db_rows *rows, const char *name);
wk_bytes wk_db_column_name(const wk_db_rows *rows, size_t column);
/* As wk_get_int and wk_get_text: a REAL is truncated, anything else is 0; the
 * bytes of a text or a blob, anything else is empty. */
static inline int64_t wk_db_get_int(const wk_db_rows *r, size_t row, size_t col) {
  wk_value v = wk_db_get(r, row, col);
  return v.type == WK_INTEGER ? v.as.integer : v.type == WK_REAL ? (int64_t)v.as.real : 0;
}
static inline wk_bytes wk_db_get_text(const wk_db_rows *r, size_t row, size_t col) {
  wk_value v = wk_db_get(r, row, col);
  wk_bytes empty = {"", 0};
  return v.type == WK_TEXT || v.type == WK_BLOB ? v.as.bytes : empty;
}

/* --------------------------------------------------------------- calls */

/* Reaches one database actor. A plain value: copy it freely. */
typedef struct wk_db {
  const char *address; /* class/name, borrowed */
  /* The schema, for a database whose class is db.wasm of a release: statements,
   * in order, borrowed. A request to a database that has not applied them all
   * brings them first, and is then sent again. Only ever append to the list, and
   * give the same one to every client of the database.
   *
   * A list that is a beginning of what is applied goes on, so old code works
   * while a deploy rolls: a migration must leave the version before working. */
  const char *const *migrations;
  size_t migration_count;
} wk_db;

/* The database at `address` (`db/main`). If the name comes from a request (one
 * database per tenant), check it against the names you serve first. */
wk_db wk_db_client(const char *address);

/* `err` may be NULL in every call. */

/* Applies the migrations that the database lacks, each once and in its own
 * durable transaction. *applied (may be NULL) gets how many. For a deploy step:
 * a slow one is then in no user's request. */
bool wk_db_migrate(const wk_db *db, uint64_t *applied, wk_db_error *err);

/* Runs one read. It never changes the database: it runs in a transaction that
 * is rolled back. False on failure, with *rows empty. */
bool wk_db_query_v(const wk_db *db, wk_db_rows *rows, wk_db_error *err, const char *sql, const wk_value *params,
                   size_t n);
#define wk_db_query(db, rows, err, sql, ...) wk_db_query_v((db), (rows), (err), (sql), WK_PARAMS(__VA_ARGS__))

/* Runs one write, durably. *changed (may be NULL) gets the number of rows it
 * changed. */
bool wk_db_exec_v(const wk_db *db, uint64_t *changed, wk_db_error *err, const char *sql, const wk_value *params,
                  size_t n);
#define wk_db_exec(db, changed, err, sql, ...) \
  wk_db_exec_v((db), (changed), (err), (sql), WK_PARAMS(__VA_ARGS__))

/* One statement of a batch or a read. Zero what you do not set. */
typedef struct wk_db_statement {
  const char *sql;
  const wk_value *params; /* `param_count` of them */
  size_t param_count;
  bool rows; /* answer its rows, else the number of rows it changed */
} wk_db_statement;

/* What one statement answered. */
typedef struct wk_db_outcome {
  bool has_rows;
  wk_db_rows rows;  /* has_rows; freed by wk_db_outcomes_free */
  uint64_t changed; /* !has_rows */
} wk_db_outcome;
void wk_db_outcomes_free(wk_db_outcome *out, size_t count);

/* Runs statements in order in one transaction, committed durably once all
 * succeed: all are kept, or none. out[i] is what statements[i] answered; free
 * them with wk_db_outcomes_free. False on failure, with nothing in out. */
bool wk_db_batch(const wk_db *db, const wk_db_statement *statements, size_t count, wk_db_outcome *out,
                 wk_db_error *err);
/* Runs reads in order in one transaction, so they see the same data; it is
 * rolled back, so nothing they do is kept. */
bool wk_db_read(const wk_db *db, const wk_db_statement *statements, size_t count, wk_db_outcome *out,
                wk_db_error *err);

#ifdef __cplusplus
}
#endif

#endif

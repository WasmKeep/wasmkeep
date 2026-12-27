/* External databases and brokers through a binding the app declares (ADR 0032):
 * PostgreSQL (wk_pg_*), MySQL and MariaDB (wk_mysql_*), Redis and Valkey
 * (wk_redis_*), NATS (wk_nats_*), and S3 (wk_s3_*). Included by wasmkeep.h; add wasmkeep_connect.c to the build to
 * use it. The app names the binding (`[connections.main]` in wasmkeep.toml);
 * the node holds the URL and its password, and never hands them over.
 *
 *     wk_pg_rows rows;
 *     if (!wk_pg_query(&rows, "main", "SELECT id, total FROM orders WHERE customer = $1", wk_pg_text(customer)))
 *       return wk_reply(503, "%s\n", wk_error());
 *     for (size_t i = 0; i < rows.count; i++) {
 *       wk_bytes total = wk_pg_get(&rows, i, 1).as.text; // numeric, as exact text
 *     }
 *     wk_pg_rows_free(&rows);
 *
 *     // A write keyed by the caller's request: run again after an unknown
 *     // outcome, it lands once.
 *     int64_t changed = wk_pg_exec("main",
 *         "INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING",
 *         wk_pg_text(key), wk_pg_text(customer), wk_pg_numeric("12.50"));
 *
 * A component that calls none of these imports no wasmkeep:connect. One that
 * does is deployed only once every node of the app carries connectors, and one
 * that calls wk_pg_begin once every node carries transactions across calls. */
#ifndef WASMKEEP_CONNECT_H
#define WASMKEEP_CONNECT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "wasmkeep.h"

#ifdef __cplusplus
extern "C" {
#endif

/* ================================================ PostgreSQL: errors */

/* Why the last call failed, beside wk_error_kind() and wk_error():
 * - sql: the server answered an error (`sqlstate`: 23505 for a unique
 *   violation, and `statement`, its index in a batch); nothing of the
 *   statement or the batch was kept. wk_error() has the node's name for the
 *   SQLSTATE, never the server's text, which goes to the node's log;
 * - not-allowed: the binding does not exist, this class is not listed, it has
 *   no URL, or the statement was refused before anything was sent;
 * - unavailable: no byte of the call can have reached the server: safe to
 *   retry;
 * - timeout: the deadline passed after the call was sent: an unknown outcome;
 * - unknown-outcome: the connection broke once a byte may have left;
 * - too-large: the request or the answer passed a limit. In a batch or a
 *   transaction nothing is kept; after wk_pg_query or wk_pg_exec, what the
 *   statement changed may have been kept.
 *
 * The host never sends a statement twice: a retry is the caller's, and a write
 * retried after an unknown outcome must be keyed (a unique column and ON
 * CONFLICT DO NOTHING), with a key that comes from the caller's request, never
 * from a counter in the actor's database. */
typedef struct wk_pg_error {
  char sqlstate[6];     /* for sql, else empty */
  int statement;        /* for sql in a batch, else -1 */
  bool unknown_outcome; /* what it changes may have been kept: run it again only if it is keyed */
  bool safe_to_retry;   /* nothing of the call reached the server */
} wk_pg_error;
wk_pg_error wk_pg_last_error(void);

/* ------------------------------------------------------------- values */

typedef enum wk_pg_type {
  WK_PG_NULL,
  WK_PG_BOOLEAN,   /* as.boolean */
  WK_PG_INT16,     /* as.integer */
  WK_PG_INT32,     /* as.integer */
  WK_PG_INT64,     /* as.integer */
  WK_PG_FLOAT32,   /* as.real */
  WK_PG_FLOAT64,   /* as.real */
  WK_PG_TEXT,      /* as.text, and every type below but two */
  WK_PG_BYTEA,     /* as.text: the bytes */
  WK_PG_NUMERIC,   /* exact decimal text: -12.50, NaN */
  WK_PG_UUID,
  WK_PG_JSON,      /* json and jsonb */
  WK_PG_DATE,      /* ISO 8601: 2026-11-14 */
  WK_PG_TIME,      /* 13:05:00.25 */
  WK_PG_TIMESTAMP, /* without time zone */
  WK_PG_TIMESTAMPTZ, /* as.integer: microseconds since the Unix epoch, UTC */
  WK_PG_OTHER      /* a type with no case of its own, as Postgres writes it; type_oid says which */
} wk_pg_type;

/* A parameter or a cell. A cell's text is not NUL-terminated and lives until
 * the rows are freed. */
typedef struct wk_pg_value {
  wk_pg_type type;
  union {
    bool boolean;
    int64_t integer;
    double real;
    wk_bytes text;
  } as;
  uint32_t type_oid; /* of WK_PG_OTHER */
} wk_pg_value;

static inline wk_pg_value wk_pg_null(void) {
  wk_pg_value v;
  memset(&v, 0, sizeof v);
  return v;
}
static inline wk_pg_value wk_pg_integer_(wk_pg_type type, int64_t i) {
  wk_pg_value v = wk_pg_null();
  v.type = type;
  v.as.integer = i;
  return v;
}
static inline wk_pg_value wk_pg_real_(wk_pg_type type, double r) {
  wk_pg_value v = wk_pg_null();
  v.type = type;
  v.as.real = r;
  return v;
}
static inline wk_pg_value wk_pg_bytes_(wk_pg_type type, const void *p, size_t n) {
  wk_pg_value v = wk_pg_null();
  v.type = type;
  v.as.text.ptr = (const char *)p;
  v.as.text.len = n;
  return v;
}
static inline wk_pg_value wk_pg_boolean(bool b) {
  wk_pg_value v = wk_pg_null();
  v.type = WK_PG_BOOLEAN;
  v.as.boolean = b;
  return v;
}
static inline wk_pg_value wk_pg_int16(int16_t i) { return wk_pg_integer_(WK_PG_INT16, i); }
static inline wk_pg_value wk_pg_int32(int32_t i) { return wk_pg_integer_(WK_PG_INT32, i); }
static inline wk_pg_value wk_pg_int64(int64_t i) { return wk_pg_integer_(WK_PG_INT64, i); }
static inline wk_pg_value wk_pg_float32(float r) { return wk_pg_real_(WK_PG_FLOAT32, r); }
static inline wk_pg_value wk_pg_float64(double r) { return wk_pg_real_(WK_PG_FLOAT64, r); }
/* Postgres casts a text where the statement says so ($1::inet). */
static inline wk_pg_value wk_pg_text_n(const char *s, size_t n) { return wk_pg_bytes_(WK_PG_TEXT, s, n); }
static inline wk_pg_value wk_pg_text(const char *s) { return wk_pg_text_n(s, strlen(s)); }
static inline wk_pg_value wk_pg_bytea(const void *p, size_t n) { return wk_pg_bytes_(WK_PG_BYTEA, p, n); }
static inline wk_pg_value wk_pg_numeric(const char *s) { return wk_pg_bytes_(WK_PG_NUMERIC, s, strlen(s)); }
static inline wk_pg_value wk_pg_uuid(const char *s) { return wk_pg_bytes_(WK_PG_UUID, s, strlen(s)); }
static inline wk_pg_value wk_pg_json(const char *s) { return wk_pg_bytes_(WK_PG_JSON, s, strlen(s)); }
static inline wk_pg_value wk_pg_date(const char *s) { return wk_pg_bytes_(WK_PG_DATE, s, strlen(s)); }
static inline wk_pg_value wk_pg_time(const char *s) { return wk_pg_bytes_(WK_PG_TIME, s, strlen(s)); }
static inline wk_pg_value wk_pg_timestamp(const char *s) { return wk_pg_bytes_(WK_PG_TIMESTAMP, s, strlen(s)); }
static inline wk_pg_value wk_pg_timestamptz(int64_t micros) { return wk_pg_integer_(WK_PG_TIMESTAMPTZ, micros); }

/* The parameters of the macros below: an array and its length. */
#define WK_PG_PARAMS(...) ((const wk_pg_value[]){wk_pg_null(), ##__VA_ARGS__} + 1), \
  (sizeof((const wk_pg_value[]){wk_pg_null(), ##__VA_ARGS__}) / sizeof(wk_pg_value) - 1)

/* --------------------------------------------------------------- rows */

/* Rows of a query. Free with wk_pg_rows_free. */
typedef struct wk_pg_rows {
  size_t count;
  size_t columns;
  void *raw_; /* private */
} wk_pg_rows;
void wk_pg_rows_free(wk_pg_rows *rows);
/* A cell; WK_PG_NULL outside the result. */
wk_pg_value wk_pg_get(const wk_pg_rows *rows, size_t row, size_t column);
/* The index of the first column of this name, or -1. */
long wk_pg_column(const wk_pg_rows *rows, const char *name);
wk_bytes wk_pg_column_name(const wk_pg_rows *rows, size_t column);
/* The type OID Postgres sent. */
uint32_t wk_pg_column_type(const wk_pg_rows *rows, size_t column);

/* -------------------------------------------------------------- calls */

/* One statement that returns rows (a SELECT, or a write with RETURNING).
 * `timeout_ms`: 0 is 5,000; never past the event's deadline. Returns false on
 * failure (see wk_pg_last_error), with *rows empty. */
bool wk_pg_query_v(wk_pg_rows *rows, const char *binding, const char *sql, const wk_pg_value *params, size_t n,
                   uint32_t timeout_ms);
#define wk_pg_query(rows, binding, sql, ...) wk_pg_query_v((rows), (binding), (sql), WK_PG_PARAMS(__VA_ARGS__), 0)

/* One statement that returns no rows: the number of rows it changed, or -1. */
int64_t wk_pg_exec_v(const char *binding, const char *sql, const wk_pg_value *params, size_t n, uint32_t timeout_ms);
#define wk_pg_exec(binding, sql, ...) wk_pg_exec_v((binding), (sql), WK_PG_PARAMS(__VA_ARGS__), 0)

/* One statement of a batch. Zero what you do not set. */
typedef struct wk_pg_statement {
  const char *sql;
  const wk_pg_value *params; /* `param_count` of them */
  size_t param_count;
  bool rows; /* answer its rows, else the number of rows it changed */
} wk_pg_statement;

/* What one statement of a batch answered. */
typedef struct wk_pg_outcome {
  bool has_rows;
  wk_pg_rows rows;  /* has_rows; freed by wk_pg_outcomes_free */
  uint64_t changed; /* !has_rows */
} wk_pg_outcome;

/* Several statements in one transaction, in order, with no code between them:
 * all kept, or none. At most 100. out[i] is what statements[i] answered; free
 * them with wk_pg_outcomes_free. Returns false on failure, with nothing in
 * `out` to free. */
bool wk_pg_batch(const char *binding, const wk_pg_statement *statements, size_t count, uint32_t timeout_ms,
                 wk_pg_outcome *out);
void wk_pg_outcomes_free(wk_pg_outcome *out, size_t count);

/* --------------------------------------- transactions across calls */

/* An open transaction, on a connection lent to this event alone.
 *
 *     wk_pg_transaction tx;
 *     if (!wk_pg_begin("main", 0, &tx)) ...
 *     if (wk_pg_tx_exec(&tx, "UPDATE ...") < 0 || !wk_pg_commit(&tx)) ...
 *     wk_pg_close(&tx); // rolls back if not committed
 *
 * One open transaction per event, across bindings, and while it is open
 * wk_pg_query, wk_pg_exec and wk_pg_batch on its binding are refused
 * (not-allowed): run the statement in the transaction. It lives at most the
 * binding's transaction-timeout-ms (5 s by default, at most 10 s) and never
 * past the event: the node then rolls it back, and every later call on it is a
 * timeout. A sql error from a statement aborts it on the server: its later
 * statements are refused there, and a commit keeps nothing. Refused on a
 * read-only binding. */
typedef struct wk_pg_transaction {
  int32_t handle_; /* private */
  bool open_;      /* private */
} wk_pg_transaction;

/* `timeout_ms` bounds the wait for a connection and the BEGIN (0: 5,000). */
bool wk_pg_begin(const char *binding, uint32_t timeout_ms, wk_pg_transaction *out);
bool wk_pg_tx_query_v(wk_pg_transaction *tx, wk_pg_rows *rows, const char *sql, const wk_pg_value *params, size_t n,
                      uint32_t timeout_ms);
#define wk_pg_tx_query(tx, rows, sql, ...) wk_pg_tx_query_v((tx), (rows), (sql), WK_PG_PARAMS(__VA_ARGS__), 0)
int64_t wk_pg_tx_exec_v(wk_pg_transaction *tx, const char *sql, const wk_pg_value *params, size_t n,
                        uint32_t timeout_ms);
#define wk_pg_tx_exec(tx, sql, ...) wk_pg_tx_exec_v((tx), (sql), WK_PG_PARAMS(__VA_ARGS__), 0)
/* Commits, and gives the connection back. A sql error (a deferred constraint,
 * or a transaction an earlier error aborted) means nothing was kept;
 * unknown-outcome, that it may have been. */
bool wk_pg_commit(wk_pg_transaction *tx);
/* Rolls back, and gives the connection back. */
bool wk_pg_rollback(wk_pg_transaction *tx);
/* Lets go of the transaction: rolled back if still open. Safe to call more
 * than once, and after a commit or a rollback. */
void wk_pg_close(wk_pg_transaction *tx);

/* ===================================================== MySQL: errors */

/* Why the last call failed, beside wk_error_kind() and wk_error(): the kinds of
 * wk_pg_error, but for `sql`: the server answered an error (`code`: 1062 for a
 * duplicate key, `sqlstate`: 23000, and `statement`, its index in a batch); in a
 * batch nothing of it was kept. A write retried after an unknown outcome must be
 * keyed (a unique key and INSERT IGNORE or ON DUPLICATE KEY UPDATE). */
typedef struct wk_mysql_error {
  uint16_t code;        /* for sql, else 0 */
  char sqlstate[6];     /* for sql, else empty */
  int statement;        /* for sql in a batch, else -1 */
  bool unknown_outcome; /* what it changes may have been kept: run it again only if it is keyed */
  bool safe_to_retry;   /* nothing of the call reached the server */
} wk_mysql_error;
wk_mysql_error wk_mysql_last_error(void);

/* ------------------------------------------------------------- values */

typedef enum wk_mysql_type {
  WK_MYSQL_NULL,
  WK_MYSQL_INT64,    /* as.integer: TINYINT to BIGINT, BOOLEAN too (0 or 1) */
  WK_MYSQL_UINT64,   /* as.natural: the same, UNSIGNED, and YEAR */
  WK_MYSQL_FLOAT32,  /* as.real */
  WK_MYSQL_FLOAT64,  /* as.real */
  WK_MYSQL_DECIMAL,  /* as.text, and every type below: exact decimal text, -12.50 */
  WK_MYSQL_TEXT,
  WK_MYSQL_BYTES,    /* binary strings, BIT and spatial values */
  WK_MYSQL_JSON,
  WK_MYSQL_DATE,     /* 2026-11-14 */
  WK_MYSQL_TIME,     /* a duration: 13:05:00.25, -838:59:59 */
  WK_MYSQL_DATETIME  /* DATETIME and TIMESTAMP, in UTC: 2026-11-14T13:05:00.25 */
} wk_mysql_type;

/* A parameter or a cell. A cell's text is not NUL-terminated and lives until
 * the rows are freed. */
typedef struct wk_mysql_value {
  wk_mysql_type type;
  union {
    int64_t integer;
    uint64_t natural;
    double real;
    wk_bytes text;
  } as;
} wk_mysql_value;

static inline wk_mysql_value wk_mysql_null(void) {
  wk_mysql_value v;
  memset(&v, 0, sizeof v);
  return v;
}
static inline wk_mysql_value wk_mysql_bytes_(wk_mysql_type type, const void *p, size_t n) {
  wk_mysql_value v = wk_mysql_null();
  v.type = type;
  v.as.text.ptr = (const char *)p;
  v.as.text.len = n;
  return v;
}
static inline wk_mysql_value wk_mysql_int64(int64_t i) {
  wk_mysql_value v = wk_mysql_null();
  v.type = WK_MYSQL_INT64;
  v.as.integer = i;
  return v;
}
static inline wk_mysql_value wk_mysql_uint64(uint64_t i) {
  wk_mysql_value v = wk_mysql_null();
  v.type = WK_MYSQL_UINT64;
  v.as.natural = i;
  return v;
}
static inline wk_mysql_value wk_mysql_float32(float r) {
  wk_mysql_value v = wk_mysql_null();
  v.type = WK_MYSQL_FLOAT32;
  v.as.real = r;
  return v;
}
static inline wk_mysql_value wk_mysql_float64(double r) {
  wk_mysql_value v = wk_mysql_null();
  v.type = WK_MYSQL_FLOAT64;
  v.as.real = r;
  return v;
}
static inline wk_mysql_value wk_mysql_text_n(const char *s, size_t n) { return wk_mysql_bytes_(WK_MYSQL_TEXT, s, n); }
static inline wk_mysql_value wk_mysql_text(const char *s) { return wk_mysql_text_n(s, strlen(s)); }
static inline wk_mysql_value wk_mysql_bytes(const void *p, size_t n) { return wk_mysql_bytes_(WK_MYSQL_BYTES, p, n); }
static inline wk_mysql_value wk_mysql_decimal(const char *s) { return wk_mysql_bytes_(WK_MYSQL_DECIMAL, s, strlen(s)); }
static inline wk_mysql_value wk_mysql_json(const char *s) { return wk_mysql_bytes_(WK_MYSQL_JSON, s, strlen(s)); }
static inline wk_mysql_value wk_mysql_date(const char *s) { return wk_mysql_bytes_(WK_MYSQL_DATE, s, strlen(s)); }
static inline wk_mysql_value wk_mysql_time(const char *s) { return wk_mysql_bytes_(WK_MYSQL_TIME, s, strlen(s)); }
static inline wk_mysql_value wk_mysql_datetime(const char *s) {
  return wk_mysql_bytes_(WK_MYSQL_DATETIME, s, strlen(s));
}

/* The parameters of the macros below: an array and its length. */
#define WK_MYSQL_PARAMS(...) ((const wk_mysql_value[]){wk_mysql_null(), ##__VA_ARGS__} + 1), \
  (sizeof((const wk_mysql_value[]){wk_mysql_null(), ##__VA_ARGS__}) / sizeof(wk_mysql_value) - 1)

/* --------------------------------------------------------------- rows */

/* Rows of a query. Free with wk_mysql_rows_free. */
typedef struct wk_mysql_rows {
  size_t count;
  size_t columns;
  void *raw_; /* private */
} wk_mysql_rows;
void wk_mysql_rows_free(wk_mysql_rows *rows);
/* A cell; WK_MYSQL_NULL outside the result. */
wk_mysql_value wk_mysql_get(const wk_mysql_rows *rows, size_t row, size_t column);
/* The index of the first column of this name, or -1. */
long wk_mysql_column(const wk_mysql_rows *rows, const char *name);
wk_bytes wk_mysql_column_name(const wk_mysql_rows *rows, size_t column);
/* The type and the flags MySQL sent (type 3 is INT, 253 VARCHAR; flag 32 is
 * UNSIGNED). */
uint8_t wk_mysql_column_type(const wk_mysql_rows *rows, size_t column);
uint16_t wk_mysql_column_flags(const wk_mysql_rows *rows, size_t column);

/* -------------------------------------------------------------- calls */

/* One statement that returns rows (a SELECT). `timeout_ms`: 0 is 5,000; never
 * past the event's deadline. Returns false on failure (see
 * wk_mysql_last_error), with *rows empty. */
bool wk_mysql_query_v(wk_mysql_rows *rows, const char *binding, const char *sql, const wk_mysql_value *params, size_t n,
                      uint32_t timeout_ms);
#define wk_mysql_query(rows, binding, sql, ...) \
  wk_mysql_query_v((rows), (binding), (sql), WK_MYSQL_PARAMS(__VA_ARGS__), 0)

/* What a statement that returns no rows did. */
typedef struct wk_mysql_changed {
  uint64_t rows; /* it matched */
  bool has_insert_id;
  uint64_t last_insert_id; /* the AUTO_INCREMENT value it generated */
} wk_mysql_changed;

/* One statement that returns no rows; `changed` may be NULL. */
bool wk_mysql_exec_v(wk_mysql_changed *changed, const char *binding, const char *sql, const wk_mysql_value *params,
                     size_t n, uint32_t timeout_ms);
#define wk_mysql_exec(changed, binding, sql, ...) \
  wk_mysql_exec_v((changed), (binding), (sql), WK_MYSQL_PARAMS(__VA_ARGS__), 0)

/* One statement of a batch. Zero what you do not set. */
typedef struct wk_mysql_statement {
  const char *sql;
  const wk_mysql_value *params; /* `param_count` of them */
  size_t param_count;
  bool rows; /* answer its rows, else what it changed */
} wk_mysql_statement;

/* What one statement of a batch answered. */
typedef struct wk_mysql_outcome {
  bool has_rows;
  wk_mysql_rows rows;       /* has_rows; freed by wk_mysql_outcomes_free */
  wk_mysql_changed changed; /* !has_rows */
} wk_mysql_outcome;

/* Several statements in one transaction, in order, with no code between them:
 * all kept, or none (on InnoDB; a statement MySQL commits on its own is
 * refused). At most 100. out[i] is what statements[i] answered; free them with
 * wk_mysql_outcomes_free. Returns false on failure, with nothing in `out` to
 * free. */
bool wk_mysql_batch(const char *binding, const wk_mysql_statement *statements, size_t count, uint32_t timeout_ms,
                    wk_mysql_outcome *out);
void wk_mysql_outcomes_free(wk_mysql_outcome *out, size_t count);

/* ============================================================= Redis */

/* Why the last call failed, beside wk_error_kind() and wk_error():
 * - server: the server answered an error to wk_redis_command (WRONGTYPE ...): a
 *   plain command did not run; a script or a function may have written;
 * - not-allowed: the binding does not exist, is not a Redis binding, this class
 *   is not listed, it has no URL, or the command was refused before anything was
 *   sent. In wk_redis_atomic, the server refused the block or a command while
 *   queueing: none of it ran;
 * - unavailable: nothing of the call ran: safe to retry;
 * - timeout: the deadline passed after the call was sent: an unknown outcome;
 * - unknown-outcome: the connection broke once a byte may have left. In
 *   wk_redis_atomic, the block ran whole or not at all;
 * - too-large: the request or the answer passed a limit. A request over a limit is
 *   not sent; an answer over a limit is read after the commands ran.
 *
 * The host never sends a command twice: a write retried after an unknown outcome
 * must be keyed (SET key value NX). */
typedef struct wk_redis_error {
  bool unknown_outcome; /* what it changes may have happened: run it again only if it is keyed */
  bool safe_to_retry;   /* nothing of the call reached the server */
} wk_redis_error;
wk_redis_error wk_redis_last_error(void);

typedef enum wk_redis_type {
  WK_REDIS_NIL,     /* a key that does not exist */
  WK_REDIS_STATUS,  /* as.text: OK, PONG */
  WK_REDIS_INTEGER, /* as.integer */
  WK_REDIS_DOUBLE,  /* as.real: RESP3's, for a later release, as the next */
  WK_REDIS_BOOLEAN, /* as.boolean */
  WK_REDIS_BULK,    /* as.text: bytes, as the server stored them */
  WK_REDIS_ARRAY,   /* `count` items */
  WK_REDIS_MAP,     /* `count` pairs: items[2 * i] is a key, items[2 * i + 1] its value */
  WK_REDIS_ERROR    /* as.text: one command's of several, or an item of a script's table. The server's first
                     * word (1 to 16 letters A-Z, else ERR), then the node's own text: match on the word */
} wk_redis_type;

/* A reply, or a part of one. Its text is not NUL-terminated; all of it lives
 * until the reply is freed. */
typedef struct wk_redis_value {
  wk_redis_type type;
  union {
    int64_t integer;
    double real;
    bool boolean;
    wk_bytes text;
  } as;
  const struct wk_redis_value *items;
  size_t count;
} wk_redis_value;

/* Free with wk_redis_reply_free. */
typedef struct wk_redis_reply {
  wk_redis_value value;
  void *raw_;   /* private */
  void *error_; /* private */
} wk_redis_reply;
void wk_redis_reply_free(wk_redis_reply *reply);

/* One command, its name first:
 *
 *     wk_redis_reply reply;
 *     if (!wk_redis_command(&reply, "cache", wk_str("GET"), wk_str("k"))) ...
 *     if (reply.value.type == WK_REDIS_BULK) ...
 *     wk_redis_reply_free(&reply);
 *
 * `timeout_ms`: 0 is 2,000; never past the event's deadline. Returns false on
 * failure (see wk_redis_last_error), with *reply empty. */
bool wk_redis_command_v(wk_redis_reply *reply, const char *binding, const wk_bytes *args, size_t n,
                        uint32_t timeout_ms);
#define wk_redis_command(reply, binding, ...) \
  wk_redis_command_v((reply), (binding), (const wk_bytes[]){__VA_ARGS__}, \
                     sizeof((const wk_bytes[]){__VA_ARGS__}) / sizeof(wk_bytes), 0)

/* One command of several: WK_REDIS_ARGS(wk_str("INCR"), wk_str("visits")). */
typedef struct wk_redis_command_args {
  const wk_bytes *args;
  size_t count;
} wk_redis_command_args;
#define WK_REDIS_ARGS(...) \
  {(const wk_bytes[]){__VA_ARGS__}, sizeof((const wk_bytes[]){__VA_ARGS__}) / sizeof(wk_bytes)}

/* Several commands in one round trip, in order, not atomic: another client's
 * command can run between two of them. out[i] is what commands[i] answered, or
 * the server's error (WK_REDIS_ERROR). A refused command refuses the whole call
 * before anything is sent. At most 100. Free them with wk_redis_replies_free.
 * Returns false on failure, with nothing in `out` to free. */
bool wk_redis_pipeline(const char *binding, const wk_redis_command_args *commands, size_t count, uint32_t timeout_ms,
                       wk_redis_reply *out);

/* The same as MULTI ... EXEC: run together, with no other client's command
 * between them. As in Redis, a command that fails at run time does not undo the
 * others; one refused while queueing runs none of them (not-allowed). */
bool wk_redis_atomic(const char *binding, const wk_redis_command_args *commands, size_t count, uint32_t timeout_ms,
                     wk_redis_reply *out);
void wk_redis_replies_free(wk_redis_reply *out, size_t count);

/* ============================================================== NATS */

/* Why the last call failed, beside wk_error_kind() and wk_error():
 * - server: the server's permissions refused the message (the node's text);
 * - no-responders: nobody listens (no subscriber for a request, no stream for a
 *   publish to a stream): nothing was kept, safe to retry;
 * - jetstream: the stream refused the message and did not keep it (`code`, and
 *   `err_code`: 10071 for a wrong last sequence);
 * - not-allowed: the binding does not exist, this class is not listed, it has no
 *   URL, or the subject or a header was refused before anything was sent ($SYS.,
 *   _INBOX., a wildcard);
 * - unavailable: nothing was sent: safe to retry;
 * - timeout: no answer in time after the message was sent: an unknown outcome;
 * - unknown-outcome: the connection broke once the message may have left;
 * - too-large: the message passed the server's largest payload or the request cap
 *   (nothing sent), or a request's reply passed the binding's caps (it went).
 *
 * The host never sends a message twice: a publish into a stream retried after an
 * unknown outcome carries a Nats-Msg-Id header, so that the stream keeps it once
 * (within its duplicate window). */
typedef struct wk_nats_error {
  uint16_t code;        /* for jetstream, else 0 */
  uint16_t err_code;    /* for jetstream, else 0 */
  bool unknown_outcome; /* the message may have been delivered or kept: send it again only if it is keyed */
  bool safe_to_retry;   /* nothing was published */
} wk_nats_error;
wk_nats_error wk_nats_last_error(void);

/* What a call takes, or NULL. Zero what you do not set. */
typedef struct wk_nats_options {
  uint32_t timeout_ms;      /* 0: 2,000; never past the event's deadline */
  const wk_header *headers; /* `header_count` of them; a name may come more than once */
  size_t header_count;
} wk_nats_options;

/* Publishes a message: returns once the server has it, which says nothing of a
 * JetStream stream. There is no subscribe: an actor cannot be woken by a
 * message. */
bool wk_nats_publish(const char *binding, const char *subject, const void *payload, size_t len,
                     const wk_nats_options *options);

/* A JetStream stream's acknowledgement. Free with wk_nats_ack_free. */
typedef struct wk_nats_ack {
  wk_bytes stream;
  uint64_t sequence;
  bool duplicate; /* the stream already held a message with this Nats-Msg-Id, and kept the earlier one */
  void *raw_;     /* private */
} wk_nats_ack;
void wk_nats_ack_free(wk_nats_ack *ack);

/* Publishes into the JetStream stream that holds the subject. No stream for it is
 * no-responders. */
bool wk_nats_publish_to_stream(wk_nats_ack *ack, const char *binding, const char *subject, const void *payload,
                               size_t len, const wk_nats_options *options);

/* A request's reply. Free with wk_nats_reply_free. */
typedef struct wk_nats_reply {
  wk_bytes payload;
  size_t header_count;
  void *raw_; /* private */
} wk_nats_reply;
void wk_nats_reply_free(wk_nats_reply *reply);
/* The first value of a header (compared without case), or the i-th header; false
 * without one. */
bool wk_nats_reply_header(const wk_nats_reply *reply, const char *name, wk_bytes *value);
bool wk_nats_reply_header_at(const wk_nats_reply *reply, size_t i, wk_bytes *name, wk_bytes *value);

/* Sends a message with a reply subject the node owns, and waits for the first
 * reply. Nobody listening is no-responders; no reply in time is timeout. */
bool wk_nats_request(wk_nats_reply *reply, const char *binding, const char *subject, const void *payload, size_t len,
                     const wk_nats_options *options);

/* S3. Zero or NULL selects the default for optional inputs. The caller
 * owns successful results. Use the matching free function once. */
typedef struct wk_s3_error {
  uint16_t status;
  char code[65];
  bool unknown_outcome, safe_to_retry;
} wk_s3_error;
wk_s3_error wk_s3_last_error(void);

typedef struct wk_s3_object {
  bool found, has_modified_ms;
  uint64_t size, modified_ms;
  wk_bytes content_type, etag, body;
} wk_s3_object;
void wk_s3_object_free(wk_s3_object *out);

typedef struct wk_s3_range {
  uint64_t offset, length;
} wk_s3_range;

typedef struct wk_s3_put_options {
  const char *content_type, *if_match;
  bool if_absent;
  uint32_t timeout_ms;
} wk_s3_put_options;

typedef struct wk_s3_entry {
  wk_bytes key, etag;
  uint64_t size, modified_ms;
  bool has_modified_ms;
} wk_s3_entry;

typedef struct wk_s3_page {
  wk_s3_entry *entries;
  size_t count;
  wk_bytes next;
} wk_s3_page;
void wk_s3_page_free(wk_s3_page *out);

typedef struct wk_s3_download_options {
  const char *content_type, *content_disposition;
  uint32_t seconds, timeout_ms;
} wk_s3_download_options;

/* A missing key is a success with found false. Pass NULL for the whole object. */
bool wk_s3_head(wk_s3_object *out, const char *binding, const char *key, uint32_t timeout_ms);
bool wk_s3_get(wk_s3_object *out, const char *binding, const char *key, const wk_s3_range *range, uint32_t timeout_ms);
/* The optional ETag and the links are owned strings. Free with wk_s3_text_free. */
bool wk_s3_put(wk_bytes *etag, const char *binding, const char *key, const void *body, size_t len,
               const wk_s3_put_options *options);
bool wk_s3_delete(const char *binding, const char *key, uint32_t timeout_ms);
bool wk_s3_list(wk_s3_page *out, const char *binding, const char *prefix, const char *after, uint32_t limit,
                uint32_t timeout_ms);
bool wk_s3_link_download(wk_bytes *out, const char *binding, const char *key, const wk_s3_download_options *options);
bool wk_s3_link_upload(wk_bytes *out, const char *binding, const char *key, uint64_t size, const char *content_type,
                       uint32_t seconds, uint32_t timeout_ms);
void wk_s3_text_free(wk_bytes *out);

#ifdef __cplusplus
}
#endif

#endif

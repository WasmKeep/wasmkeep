/* External databases (ADR 0032), on the bindings `wit-bindgen c` generates for
 * the `actor` world. See wasmkeep_connect.h. */
#include "wasmkeep_connect.h"

#include <stdio.h>
#include <stdlib.h>

#include "actor.h"

static actor_string_t str(const char *s) {
  actor_string_t out = {(uint8_t *)s, strlen(s)};
  return out;
}

static wk_bytes view(const actor_string_t *s) {
  wk_bytes out = {(const char *)s->ptr, s->len};
  return out;
}

static void *checked(void *p) {
  if (!p) abort();
  return p;
}

/* ------------------------------------------------------------- errors */

/* What the last failure of any connector was, beside its kind and text. */
static struct {
  char sqlstate[6];
  int code, err_code; /* MySQL's; a stream's */
  int statement;
  bool unknown_outcome, safe_to_retry;
} last = {"", 0, 0, -1, false, false};

/* Keeps the error, with the text every SDK gives it. */
static void failed(const char *kind, const char *words, const actor_string_t *detail, bool unknown) {
  char said[512];
  if (detail) snprintf(said, sizeof said, "%s: %.*s", words, (int)detail->len, (const char *)detail->ptr);
  else snprintf(said, sizeof said, "%s", words);
  memset(&last, 0, sizeof last);
  last.statement = -1;
  last.unknown_outcome = unknown;
  last.safe_to_retry = strcmp(kind, "unavailable") == 0;
  wk_set_error_(kind, said);
}

/* A SQL error: `words` is what comes before the statement's index. */
static void sql_failed(const char *words, const actor_string_t *sqlstate, const actor_option_u32_t *statement,
                       const actor_string_t *message) {
  char all[96];
  if (statement->is_some) snprintf(all, sizeof all, "%s at statement %u", words, (unsigned)statement->val);
  else snprintf(all, sizeof all, "%s", words);
  failed("sql", all, message, false);
  memcpy(last.sqlstate, sqlstate->ptr, sqlstate->len < 5 ? sqlstate->len : 5);
  if (statement->is_some) last.statement = (int)statement->val;
}

/* What a connector says of a deadline that passed, and of a limit; after one
 * that `may_have_run`, the outcome is unknown. */
static void connect_failed(const wasmkeep_connect_types_connect_error_t *e, const char *timeout, const char *too_large,
                           bool may_have_run) {
  switch (e->tag) {
    case WASMKEEP_CONNECT_TYPES_CONNECT_ERROR_NOT_ALLOWED:
      failed("not-allowed", "not allowed", &e->val.not_allowed, false);
      break;
    case WASMKEEP_CONNECT_TYPES_CONNECT_ERROR_UNAVAILABLE:
      failed("unavailable", "unavailable", &e->val.unavailable, false);
      break;
    case WASMKEEP_CONNECT_TYPES_CONNECT_ERROR_TIMEOUT: failed("timeout", timeout, NULL, true); break;
    case WASMKEEP_CONNECT_TYPES_CONNECT_ERROR_TOO_LARGE: failed("too-large", too_large, NULL, may_have_run); break;
    default: failed("unknown-outcome", "unknown outcome", &e->val.unknown_outcome, true); break;
  }
}

/* After one statement (`single`) its rows alone may be lost; after a batch, or
 * in a transaction, nothing is kept. */
static void database_failed(const wasmkeep_connect_types_connect_error_t *e, bool single) {
  connect_failed(e, "timeout: the call may have run",
                 single ? "too large: the statement may have run" : "too large: nothing of the batch was kept", single);
}

/* ------------------------------------------------- PostgreSQL: errors */

wk_pg_error wk_pg_last_error(void) {
  wk_pg_error e = {"", last.statement, last.unknown_outcome, last.safe_to_retry};
  memcpy(e.sqlstate, last.sqlstate, sizeof e.sqlstate);
  return e;
}

static void pg_failed(wasmkeep_connect_postgres_error_t *e, bool single) {
  if (e->tag == WASMKEEP_CONNECT_POSTGRES_ERROR_SQL) {
    const wasmkeep_connect_postgres_sql_error_t *s = &e->val.sql;
    char words[32];
    snprintf(words, sizeof words, "sql %.*s", (int)(s->sqlstate.len < 5 ? s->sqlstate.len : 5), (char *)s->sqlstate.ptr);
    sql_failed(words, &s->sqlstate, &s->statement, &s->message);
  } else {
    database_failed(&e->val.connect, single);
  }
  wasmkeep_connect_postgres_error_free(e);
}

/* ------------------------------------------------- PostgreSQL: values */

static wasmkeep_connect_postgres_value_t to_host(const wk_pg_value *v) {
  wasmkeep_connect_postgres_value_t out;
  memset(&out, 0, sizeof out);
  /* The WIT's cases are in the order of wk_pg_type. */
  out.tag = (uint8_t)v->type;
  actor_string_t text = {(uint8_t *)v->as.text.ptr, v->as.text.len};
  switch (v->type) {
    case WK_PG_NULL: break;
    case WK_PG_BOOLEAN: out.val.boolean = v->as.boolean; break;
    case WK_PG_INT16: out.val.int16 = (int16_t)v->as.integer; break;
    case WK_PG_INT32: out.val.int32 = (int32_t)v->as.integer; break;
    case WK_PG_INT64: out.val.int64 = v->as.integer; break;
    case WK_PG_FLOAT32: out.val.float32 = (float)v->as.real; break;
    case WK_PG_FLOAT64: out.val.float64 = v->as.real; break;
    case WK_PG_TEXT: out.val.text = text; break;
    case WK_PG_BYTEA:
      out.val.bytea.ptr = text.ptr;
      out.val.bytea.len = text.len;
      break;
    case WK_PG_NUMERIC: out.val.numeric = text; break;
    case WK_PG_UUID: out.val.uuid = text; break;
    case WK_PG_JSON: out.val.json = text; break;
    case WK_PG_DATE: out.val.date = text; break;
    case WK_PG_TIME: out.val.time = text; break;
    case WK_PG_TIMESTAMP: out.val.timestamp = text; break;
    case WK_PG_TIMESTAMPTZ: out.val.timestamptz = v->as.integer; break;
    case WK_PG_OTHER:
      out.val.other.f0 = v->type_oid;
      out.val.other.f1 = text;
      break;
  }
  return out;
}

static wk_pg_value from_host(const wasmkeep_connect_postgres_value_t *v) {
  wk_pg_value out = wk_pg_null();
  out.type = (wk_pg_type)v->tag;
  switch (out.type) {
    case WK_PG_NULL: break;
    case WK_PG_BOOLEAN: out.as.boolean = v->val.boolean; break;
    case WK_PG_INT16: out.as.integer = v->val.int16; break;
    case WK_PG_INT32: out.as.integer = v->val.int32; break;
    case WK_PG_INT64: out.as.integer = v->val.int64; break;
    case WK_PG_FLOAT32: out.as.real = v->val.float32; break;
    case WK_PG_FLOAT64: out.as.real = v->val.float64; break;
    case WK_PG_TEXT: out.as.text = view(&v->val.text); break;
    case WK_PG_BYTEA:
      out.as.text.ptr = (const char *)v->val.bytea.ptr;
      out.as.text.len = v->val.bytea.len;
      break;
    case WK_PG_NUMERIC: out.as.text = view(&v->val.numeric); break;
    case WK_PG_UUID: out.as.text = view(&v->val.uuid); break;
    case WK_PG_JSON: out.as.text = view(&v->val.json); break;
    case WK_PG_DATE: out.as.text = view(&v->val.date); break;
    case WK_PG_TIME: out.as.text = view(&v->val.time); break;
    case WK_PG_TIMESTAMP: out.as.text = view(&v->val.timestamp); break;
    case WK_PG_TIMESTAMPTZ: out.as.integer = v->val.timestamptz; break;
    case WK_PG_OTHER:
      out.type_oid = v->val.other.f0;
      out.as.text = view(&v->val.other.f1);
      break;
  }
  return out;
}

/* The values themselves are borrowed: free the list's `ptr` alone. */
static wasmkeep_connect_postgres_list_value_t to_params(const wk_pg_value *params, size_t n) {
  wasmkeep_connect_postgres_list_value_t list = {NULL, n};
  if (n == 0) return list;
  list.ptr = checked(calloc(n, sizeof *list.ptr));
  for (size_t i = 0; i < n; i++) list.ptr[i] = to_host(&params[i]);
  return list;
}

static wasmkeep_connect_postgres_options_t options(uint32_t timeout_ms) {
  wasmkeep_connect_postgres_options_t out;
  out.timeout_ms.is_some = timeout_ms > 0;
  out.timeout_ms.val = timeout_ms;
  return out;
}

/* --------------------------------------------------- PostgreSQL: rows */

/* Takes the host's rows. */
static void to_rows(const wasmkeep_connect_postgres_rows_t *raw, wk_pg_rows *out) {
  out->count = raw->values.len;
  out->columns = raw->columns.len;
  out->raw_ = checked(malloc(sizeof *raw));
  memcpy(out->raw_, raw, sizeof *raw);
}

void wk_pg_rows_free(wk_pg_rows *rows) {
  if (rows->raw_) {
    wasmkeep_connect_postgres_rows_free(rows->raw_);
    free(rows->raw_);
  }
  memset(rows, 0, sizeof *rows);
}

wk_pg_value wk_pg_get(const wk_pg_rows *rows, size_t row, size_t column) {
  const wasmkeep_connect_postgres_rows_t *raw = rows->raw_;
  if (!raw || row >= raw->values.len || column >= raw->values.ptr[row].len) return wk_pg_null();
  return from_host(&raw->values.ptr[row].ptr[column]);
}

long wk_pg_column(const wk_pg_rows *rows, const char *name) {
  size_t len = strlen(name);
  for (size_t i = 0; i < rows->columns; i++) {
    wk_bytes c = wk_pg_column_name(rows, i);
    if (c.len == len && memcmp(c.ptr, name, len) == 0) return (long)i;
  }
  return -1;
}

wk_bytes wk_pg_column_name(const wk_pg_rows *rows, size_t column) {
  const wasmkeep_connect_postgres_rows_t *raw = rows->raw_;
  wk_bytes none = {"", 0};
  return raw && column < raw->columns.len ? view(&raw->columns.ptr[column].name) : none;
}

uint32_t wk_pg_column_type(const wk_pg_rows *rows, size_t column) {
  const wasmkeep_connect_postgres_rows_t *raw = rows->raw_;
  return raw && column < raw->columns.len ? raw->columns.ptr[column].type_oid : 0;
}

/* -------------------------------------------------- PostgreSQL: calls */

bool wk_pg_query_v(wk_pg_rows *rows, const char *binding, const char *sql, const wk_pg_value *params, size_t n,
                   uint32_t timeout_ms) {
  memset(rows, 0, sizeof *rows);
  actor_string_t b = str(binding), s = str(sql);
  wasmkeep_connect_postgres_list_value_t list = to_params(params, n);
  wasmkeep_connect_postgres_options_t o = options(timeout_ms);
  wasmkeep_connect_postgres_rows_t raw;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_query(&b, &s, &list, &o, &raw, &err);
  free(list.ptr);
  if (ok) to_rows(&raw, rows);
  else pg_failed(&err, true);
  return ok;
}

int64_t wk_pg_exec_v(const char *binding, const char *sql, const wk_pg_value *params, size_t n, uint32_t timeout_ms) {
  actor_string_t b = str(binding), s = str(sql);
  wasmkeep_connect_postgres_list_value_t list = to_params(params, n);
  wasmkeep_connect_postgres_options_t o = options(timeout_ms);
  uint64_t changed = 0;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_exec(&b, &s, &list, &o, &changed, &err);
  free(list.ptr);
  if (!ok) pg_failed(&err, true);
  return ok ? (int64_t)changed : -1;
}

bool wk_pg_batch(const char *binding, const wk_pg_statement *statements, size_t count, uint32_t timeout_ms,
                 wk_pg_outcome *out) {
  if (count) memset(out, 0, count * sizeof *out);
  actor_string_t b = str(binding);
  wasmkeep_connect_postgres_list_statement_t list = {NULL, count};
  if (count) list.ptr = checked(calloc(count, sizeof *list.ptr));
  for (size_t i = 0; i < count; i++) {
    list.ptr[i].sql = str(statements[i].sql);
    list.ptr[i].params = to_params(statements[i].params, statements[i].param_count);
    list.ptr[i].rows = statements[i].rows;
  }
  wasmkeep_connect_postgres_options_t o = options(timeout_ms);
  wasmkeep_connect_postgres_list_outcome_t raw;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_batch(&b, &list, &o, &raw, &err);
  for (size_t i = 0; i < count; i++) free(list.ptr[i].params.ptr);
  free(list.ptr);
  if (!ok) {
    pg_failed(&err, false);
    return false;
  }
  /* The host answers one outcome per statement. */
  if (raw.len != count) abort();
  for (size_t i = 0; i < count; i++) {
    out[i].has_rows = raw.ptr[i].tag == WASMKEEP_CONNECT_POSTGRES_OUTCOME_ROWS;
    if (out[i].has_rows) to_rows(&raw.ptr[i].val.rows, &out[i].rows);
    else out[i].changed = raw.ptr[i].val.changed;
  }
  /* The rows are the outcomes' now: the array alone goes. */
  if (raw.len) free(raw.ptr);
  return true;
}

void wk_pg_outcomes_free(wk_pg_outcome *out, size_t count) {
  for (size_t i = 0; i < count; i++) wk_pg_rows_free(&out[i].rows);
}

/* ------------------------------------------- PostgreSQL: transactions */

static wasmkeep_connect_postgres_transactions_borrow_transaction_t borrowed(const wk_pg_transaction *tx) {
  wasmkeep_connect_postgres_transactions_own_transaction_t own = {tx->handle_};
  return wasmkeep_connect_postgres_transactions_borrow_transaction(own);
}

static bool is_open(const wk_pg_transaction *tx) {
  if (tx->open_) return true;
  actor_string_t closed = str("the transaction is closed");
  failed("not-allowed", "not allowed", &closed, false);
  return false;
}

bool wk_pg_begin(const char *binding, uint32_t timeout_ms, wk_pg_transaction *out) {
  memset(out, 0, sizeof *out);
  actor_string_t b = str(binding);
  wasmkeep_connect_postgres_options_t o = options(timeout_ms);
  wasmkeep_connect_postgres_transactions_own_transaction_t own;
  wasmkeep_connect_postgres_error_t err;
  if (!wasmkeep_connect_postgres_transactions_begin(&b, &o, &own, &err)) {
    pg_failed(&err, false);
    return false;
  }
  out->handle_ = own.__handle;
  out->open_ = true;
  return true;
}

bool wk_pg_tx_query_v(wk_pg_transaction *tx, wk_pg_rows *rows, const char *sql, const wk_pg_value *params, size_t n,
                      uint32_t timeout_ms) {
  memset(rows, 0, sizeof *rows);
  if (!is_open(tx)) return false;
  actor_string_t s = str(sql);
  wasmkeep_connect_postgres_list_value_t list = to_params(params, n);
  wasmkeep_connect_postgres_transactions_list_value_t values = {list.ptr, list.len};
  wasmkeep_connect_postgres_options_t o = options(timeout_ms);
  wasmkeep_connect_postgres_rows_t raw;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_transactions_method_transaction_query(borrowed(tx), &s, &values, &o, &raw, &err);
  free(list.ptr);
  if (ok) to_rows(&raw, rows);
  else pg_failed(&err, false);
  return ok;
}

int64_t wk_pg_tx_exec_v(wk_pg_transaction *tx, const char *sql, const wk_pg_value *params, size_t n,
                        uint32_t timeout_ms) {
  if (!is_open(tx)) return -1;
  actor_string_t s = str(sql);
  wasmkeep_connect_postgres_list_value_t list = to_params(params, n);
  wasmkeep_connect_postgres_transactions_list_value_t values = {list.ptr, list.len};
  wasmkeep_connect_postgres_options_t o = options(timeout_ms);
  uint64_t changed = 0;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_transactions_method_transaction_exec(borrowed(tx), &s, &values, &o, &changed, &err);
  free(list.ptr);
  if (!ok) pg_failed(&err, false);
  return ok ? (int64_t)changed : -1;
}

bool wk_pg_commit(wk_pg_transaction *tx) {
  if (!is_open(tx)) return false;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_transactions_method_transaction_commit(borrowed(tx), &err);
  if (!ok) pg_failed(&err, false);
  wk_pg_close(tx);
  return ok;
}

bool wk_pg_rollback(wk_pg_transaction *tx) {
  if (!is_open(tx)) return false;
  wasmkeep_connect_postgres_error_t err;
  bool ok = wasmkeep_connect_postgres_transactions_method_transaction_rollback(borrowed(tx), &err);
  if (!ok) pg_failed(&err, false);
  wk_pg_close(tx);
  return ok;
}

void wk_pg_close(wk_pg_transaction *tx) {
  if (tx->open_) {
    wasmkeep_connect_postgres_transactions_own_transaction_t own = {tx->handle_};
    wasmkeep_connect_postgres_transactions_transaction_drop_own(own);
  }
  memset(tx, 0, sizeof *tx);
}

/* ------------------------------------------------------ MySQL: errors */

wk_mysql_error wk_mysql_last_error(void) {
  wk_mysql_error e = {(uint16_t)last.code, "", last.statement, last.unknown_outcome, last.safe_to_retry};
  memcpy(e.sqlstate, last.sqlstate, sizeof e.sqlstate);
  return e;
}

static void mysql_failed(wasmkeep_connect_mysql_error_t *e, bool single) {
  if (e->tag == WASMKEEP_CONNECT_MYSQL_ERROR_SQL) {
    const wasmkeep_connect_mysql_sql_error_t *s = &e->val.sql;
    char words[48];
    snprintf(words, sizeof words, "sql %u (%.*s)", s->code, (int)(s->sqlstate.len < 5 ? s->sqlstate.len : 5),
             (char *)s->sqlstate.ptr);
    sql_failed(words, &s->sqlstate, &s->statement, &s->message);
    last.code = s->code;
  } else {
    database_failed(&e->val.connect, single);
  }
  wasmkeep_connect_mysql_error_free(e);
}

/* ------------------------------------------------- MySQL: values */

static wasmkeep_connect_mysql_value_t mysql_to_host(const wk_mysql_value *v) {
  wasmkeep_connect_mysql_value_t out;
  memset(&out, 0, sizeof out);
  /* The WIT's cases are in the order of wk_mysql_type. */
  out.tag = (uint8_t)v->type;
  actor_string_t text = {(uint8_t *)v->as.text.ptr, v->as.text.len};
  switch (v->type) {
    case WK_MYSQL_NULL: break;
    case WK_MYSQL_INT64: out.val.int64 = v->as.integer; break;
    case WK_MYSQL_UINT64: out.val.uint64 = v->as.natural; break;
    case WK_MYSQL_FLOAT32: out.val.float32 = (float)v->as.real; break;
    case WK_MYSQL_FLOAT64: out.val.float64 = v->as.real; break;
    case WK_MYSQL_DECIMAL: out.val.decimal = text; break;
    case WK_MYSQL_TEXT: out.val.text = text; break;
    case WK_MYSQL_BYTES:
      out.val.bytes.ptr = text.ptr;
      out.val.bytes.len = text.len;
      break;
    case WK_MYSQL_JSON: out.val.json = text; break;
    case WK_MYSQL_DATE: out.val.date = text; break;
    case WK_MYSQL_TIME: out.val.time = text; break;
    case WK_MYSQL_DATETIME: out.val.datetime = text; break;
  }
  return out;
}

static wk_mysql_value mysql_from_host(const wasmkeep_connect_mysql_value_t *v) {
  wk_mysql_value out = wk_mysql_null();
  out.type = (wk_mysql_type)v->tag;
  switch (out.type) {
    case WK_MYSQL_NULL: break;
    case WK_MYSQL_INT64: out.as.integer = v->val.int64; break;
    case WK_MYSQL_UINT64: out.as.natural = v->val.uint64; break;
    case WK_MYSQL_FLOAT32: out.as.real = v->val.float32; break;
    case WK_MYSQL_FLOAT64: out.as.real = v->val.float64; break;
    case WK_MYSQL_DECIMAL: out.as.text = view(&v->val.decimal); break;
    case WK_MYSQL_TEXT: out.as.text = view(&v->val.text); break;
    case WK_MYSQL_BYTES:
      out.as.text.ptr = (const char *)v->val.bytes.ptr;
      out.as.text.len = v->val.bytes.len;
      break;
    case WK_MYSQL_JSON: out.as.text = view(&v->val.json); break;
    case WK_MYSQL_DATE: out.as.text = view(&v->val.date); break;
    case WK_MYSQL_TIME: out.as.text = view(&v->val.time); break;
    case WK_MYSQL_DATETIME: out.as.text = view(&v->val.datetime); break;
  }
  return out;
}

/* The values themselves are borrowed: free the list's `ptr` alone. */
static wasmkeep_connect_mysql_list_value_t mysql_params(const wk_mysql_value *params, size_t n) {
  wasmkeep_connect_mysql_list_value_t list = {NULL, n};
  if (n == 0) return list;
  list.ptr = checked(calloc(n, sizeof *list.ptr));
  for (size_t i = 0; i < n; i++) list.ptr[i] = mysql_to_host(&params[i]);
  return list;
}

static wasmkeep_connect_mysql_options_t mysql_options(uint32_t timeout_ms) {
  wasmkeep_connect_mysql_options_t out;
  out.timeout_ms.is_some = timeout_ms > 0;
  out.timeout_ms.val = timeout_ms;
  return out;
}

/* --------------------------------------------------- MySQL: rows */

/* Takes the host's rows. */
static void mysql_to_rows(const wasmkeep_connect_mysql_rows_t *raw, wk_mysql_rows *out) {
  out->count = raw->values.len;
  out->columns = raw->columns.len;
  out->raw_ = checked(malloc(sizeof *raw));
  memcpy(out->raw_, raw, sizeof *raw);
}

void wk_mysql_rows_free(wk_mysql_rows *rows) {
  if (rows->raw_) {
    wasmkeep_connect_mysql_rows_free(rows->raw_);
    free(rows->raw_);
  }
  memset(rows, 0, sizeof *rows);
}

wk_mysql_value wk_mysql_get(const wk_mysql_rows *rows, size_t row, size_t column) {
  const wasmkeep_connect_mysql_rows_t *raw = rows->raw_;
  if (!raw || row >= raw->values.len || column >= raw->values.ptr[row].len) return wk_mysql_null();
  return mysql_from_host(&raw->values.ptr[row].ptr[column]);
}

long wk_mysql_column(const wk_mysql_rows *rows, const char *name) {
  size_t len = strlen(name);
  for (size_t i = 0; i < rows->columns; i++) {
    wk_bytes c = wk_mysql_column_name(rows, i);
    if (c.len == len && memcmp(c.ptr, name, len) == 0) return (long)i;
  }
  return -1;
}

wk_bytes wk_mysql_column_name(const wk_mysql_rows *rows, size_t column) {
  const wasmkeep_connect_mysql_rows_t *raw = rows->raw_;
  wk_bytes none = {"", 0};
  return raw && column < raw->columns.len ? view(&raw->columns.ptr[column].name) : none;
}

uint8_t wk_mysql_column_type(const wk_mysql_rows *rows, size_t column) {
  const wasmkeep_connect_mysql_rows_t *raw = rows->raw_;
  return raw && column < raw->columns.len ? raw->columns.ptr[column].type_code : 0;
}

uint16_t wk_mysql_column_flags(const wk_mysql_rows *rows, size_t column) {
  const wasmkeep_connect_mysql_rows_t *raw = rows->raw_;
  return raw && column < raw->columns.len ? raw->columns.ptr[column].flags : 0;
}

/* -------------------------------------------------- MySQL: calls */

bool wk_mysql_query_v(wk_mysql_rows *rows, const char *binding, const char *sql, const wk_mysql_value *params, size_t n,
                   uint32_t timeout_ms) {
  memset(rows, 0, sizeof *rows);
  actor_string_t b = str(binding), s = str(sql);
  wasmkeep_connect_mysql_list_value_t list = mysql_params(params, n);
  wasmkeep_connect_mysql_options_t o = mysql_options(timeout_ms);
  wasmkeep_connect_mysql_rows_t raw;
  wasmkeep_connect_mysql_error_t err;
  bool ok = wasmkeep_connect_mysql_query(&b, &s, &list, &o, &raw, &err);
  free(list.ptr);
  if (ok) mysql_to_rows(&raw, rows);
  else mysql_failed(&err, true);
  return ok;
}

static wk_mysql_changed to_changed(const wasmkeep_connect_mysql_changed_t *c) {
  wk_mysql_changed out = {c->rows, c->last_insert_id.is_some, c->last_insert_id.is_some ? c->last_insert_id.val : 0};
  return out;
}

bool wk_mysql_exec_v(wk_mysql_changed *changed, const char *binding, const char *sql, const wk_mysql_value *params,
                     size_t n, uint32_t timeout_ms) {
  if (changed) memset(changed, 0, sizeof *changed);
  actor_string_t b = str(binding), s = str(sql);
  wasmkeep_connect_mysql_list_value_t list = mysql_params(params, n);
  wasmkeep_connect_mysql_options_t o = mysql_options(timeout_ms);
  wasmkeep_connect_mysql_changed_t raw;
  wasmkeep_connect_mysql_error_t err;
  bool ok = wasmkeep_connect_mysql_exec(&b, &s, &list, &o, &raw, &err);
  free(list.ptr);
  if (!ok) mysql_failed(&err, true);
  else if (changed) *changed = to_changed(&raw);
  return ok;
}

bool wk_mysql_batch(const char *binding, const wk_mysql_statement *statements, size_t count, uint32_t timeout_ms,
                 wk_mysql_outcome *out) {
  if (count) memset(out, 0, count * sizeof *out);
  actor_string_t b = str(binding);
  wasmkeep_connect_mysql_list_statement_t list = {NULL, count};
  if (count) list.ptr = checked(calloc(count, sizeof *list.ptr));
  for (size_t i = 0; i < count; i++) {
    list.ptr[i].sql = str(statements[i].sql);
    list.ptr[i].params = mysql_params(statements[i].params, statements[i].param_count);
    list.ptr[i].rows = statements[i].rows;
  }
  wasmkeep_connect_mysql_options_t o = mysql_options(timeout_ms);
  wasmkeep_connect_mysql_list_outcome_t raw;
  wasmkeep_connect_mysql_error_t err;
  bool ok = wasmkeep_connect_mysql_batch(&b, &list, &o, &raw, &err);
  for (size_t i = 0; i < count; i++) free(list.ptr[i].params.ptr);
  free(list.ptr);
  if (!ok) {
    mysql_failed(&err, false);
    return false;
  }
  /* The host answers one outcome per statement. */
  if (raw.len != count) abort();
  for (size_t i = 0; i < count; i++) {
    out[i].has_rows = raw.ptr[i].tag == WASMKEEP_CONNECT_MYSQL_OUTCOME_ROWS;
    if (out[i].has_rows) mysql_to_rows(&raw.ptr[i].val.rows, &out[i].rows);
    else out[i].changed = to_changed(&raw.ptr[i].val.changed);
  }
  /* The rows are the outcomes' now: the array alone goes. */
  if (raw.len) free(raw.ptr);
  return true;
}

void wk_mysql_outcomes_free(wk_mysql_outcome *out, size_t count) {
  for (size_t i = 0; i < count; i++) wk_mysql_rows_free(&out[i].rows);
}

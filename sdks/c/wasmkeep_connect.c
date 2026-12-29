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
  char bucket_code[65];
} last = {"", 0, 0, -1, false, false, ""};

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

/* ------------------------------------------------------------- Redis */

wk_redis_error wk_redis_last_error(void) {
  wk_redis_error e = {last.unknown_outcome, last.safe_to_retry};
  return e;
}

static void redis_connect_failed(wasmkeep_connect_types_connect_error_t *e) {
  connect_failed(e, "timeout: the call may have run", "too large: the commands may have run", true);
  wasmkeep_connect_types_connect_error_free(e);
}

/* Whether a command runs code, which can write and then answer an error. */
static bool is_script(wk_bytes name) {
  static const char *const scripts[] = {"EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO"};
  for (size_t i = 0; i < sizeof scripts / sizeof *scripts; i++) {
    size_t n = strlen(scripts[i]), same = 0;
    while (name.len == n && same < n && (name.ptr[same] == '_' ? '_' : (name.ptr[same] & ~0x20)) == scripts[i][same]) same++;
    if (name.len == n && same == n) return true;
  }
  return false;
}

/* The value that starts at node `*at`, and past it. A list cut short reads its
 * missing children as nil. The node bounds a reply's depth. */
static wk_redis_value redis_read(const wasmkeep_connect_redis_list_node_t *nodes, size_t *at) {
  wk_redis_value v;
  memset(&v, 0, sizeof v);
  if (*at >= nodes->len) return v;
  const wasmkeep_connect_redis_node_t *n = &nodes->ptr[(*at)++];
  size_t children = 0;
  switch (n->tag) {
    case WASMKEEP_CONNECT_REDIS_NODE_STATUS: v.type = WK_REDIS_STATUS, v.as.text = view(&n->val.status); break;
    case WASMKEEP_CONNECT_REDIS_NODE_INTEGER: v.type = WK_REDIS_INTEGER, v.as.integer = n->val.integer; break;
    case WASMKEEP_CONNECT_REDIS_NODE_DOUBLE: v.type = WK_REDIS_DOUBLE, v.as.real = n->val.double_; break;
    case WASMKEEP_CONNECT_REDIS_NODE_BOOLEAN: v.type = WK_REDIS_BOOLEAN, v.as.boolean = n->val.boolean; break;
    case WASMKEEP_CONNECT_REDIS_NODE_BULK:
      v.type = WK_REDIS_BULK;
      v.as.text.ptr = (const char *)n->val.bulk.ptr;
      v.as.text.len = n->val.bulk.len;
      break;
    case WASMKEEP_CONNECT_REDIS_NODE_ERROR: v.type = WK_REDIS_ERROR, v.as.text = view(&n->val.error); break;
    case WASMKEEP_CONNECT_REDIS_NODE_ARRAY: v.type = WK_REDIS_ARRAY, children = n->val.array; break;
    case WASMKEEP_CONNECT_REDIS_NODE_MAP: v.type = WK_REDIS_MAP, children = 2 * (size_t)n->val.map; break;
    default: break;
  }
  if (children > nodes->len - *at) children = nodes->len - *at;
  if (v.type == WK_REDIS_MAP) children += children % 2;
  if (children == 0) return v;
  wk_redis_value *items = checked(malloc(children * sizeof *items));
  for (size_t i = 0; i < children; i++) items[i] = redis_read(nodes, at);
  v.items = items;
  v.count = v.type == WK_REDIS_MAP ? children / 2 : children;
  return v;
}

static void redis_free_items(const wk_redis_value *v) {
  if (!v->items) return;
  size_t children = v->type == WK_REDIS_MAP ? 2 * v->count : v->count;
  for (size_t i = 0; i < children; i++) redis_free_items(&v->items[i]);
  free((void *)v->items);
}

/* Takes the host's reply. */
static void to_reply(const wasmkeep_connect_redis_reply_t *raw, wk_redis_reply *out) {
  size_t at = 0;
  out->value = redis_read(&raw->nodes, &at);
  out->raw_ = checked(malloc(sizeof *raw));
  memcpy(out->raw_, raw, sizeof *raw);
}

void wk_redis_reply_free(wk_redis_reply *reply) {
  redis_free_items(&reply->value);
  if (reply->raw_) {
    wasmkeep_connect_redis_reply_free(reply->raw_);
    free(reply->raw_);
  }
  free(reply->error_);
  memset(reply, 0, sizeof *reply);
}

void wk_redis_replies_free(wk_redis_reply *out, size_t count) {
  for (size_t i = 0; i < count; i++) wk_redis_reply_free(&out[i]);
}

static wasmkeep_connect_redis_options_t redis_options(uint32_t timeout_ms) {
  wasmkeep_connect_redis_options_t out;
  out.timeout_ms.is_some = timeout_ms > 0;
  out.timeout_ms.val = timeout_ms;
  return out;
}

/* The arguments themselves are borrowed: free the list's `ptr` alone. */
static actor_list_list_u8_t redis_args(const wk_bytes *args, size_t n) {
  actor_list_list_u8_t list = {NULL, n};
  if (n == 0) return list;
  list.ptr = checked(malloc(n * sizeof *list.ptr));
  for (size_t i = 0; i < n; i++) {
    list.ptr[i].ptr = (uint8_t *)args[i].ptr;
    list.ptr[i].len = args[i].len;
  }
  return list;
}

bool wk_redis_command_v(wk_redis_reply *reply, const char *binding, const wk_bytes *args, size_t n,
                        uint32_t timeout_ms) {
  memset(reply, 0, sizeof *reply);
  actor_string_t b = str(binding);
  actor_list_list_u8_t list = redis_args(args, n);
  wasmkeep_connect_redis_options_t o = redis_options(timeout_ms);
  wasmkeep_connect_redis_reply_t raw;
  wasmkeep_connect_redis_error_t err;
  bool ok = wasmkeep_connect_redis_command(&b, &list, &o, &raw, &err);
  free(list.ptr);
  if (ok) {
    to_reply(&raw, reply);
  } else if (err.tag == WASMKEEP_CONNECT_REDIS_ERROR_SERVER) {
    failed("server", "server", &err.val.server, n > 0 && is_script(args[0]));
    wasmkeep_connect_redis_error_free(&err);
  } else {
    redis_connect_failed(&err.val.connect);
  }
  return ok;
}

typedef bool (*several_fn)(actor_string_t *, actor_list_list_list_u8_t *, wasmkeep_connect_redis_options_t *,
                           wasmkeep_connect_redis_list_result_reply_string_t *, wasmkeep_connect_redis_connect_error_t *);

static bool redis_several(several_fn f, const char *binding, const wk_redis_command_args *commands, size_t count,
                          uint32_t timeout_ms, wk_redis_reply *out) {
  if (count) memset(out, 0, count * sizeof *out);
  actor_string_t b = str(binding);
  actor_list_list_list_u8_t list = {NULL, count};
  if (count) list.ptr = checked(calloc(count, sizeof *list.ptr));
  for (size_t i = 0; i < count; i++) list.ptr[i] = redis_args(commands[i].args, commands[i].count);
  wasmkeep_connect_redis_options_t o = redis_options(timeout_ms);
  wasmkeep_connect_redis_list_result_reply_string_t raw;
  wasmkeep_connect_redis_connect_error_t err;
  bool ok = f(&b, &list, &o, &raw, &err);
  for (size_t i = 0; i < count; i++) free(list.ptr[i].ptr);
  free(list.ptr);
  if (!ok) {
    redis_connect_failed(&err);
    return false;
  }
  /* The host answers one result per command. */
  if (raw.len != count) abort();
  for (size_t i = 0; i < count; i++) {
    if (raw.ptr[i].is_err) {
      out[i].value.type = WK_REDIS_ERROR;
      out[i].value.as.text = view(&raw.ptr[i].val.err);
      if (raw.ptr[i].val.err.len) out[i].error_ = raw.ptr[i].val.err.ptr;
    } else {
      to_reply(&raw.ptr[i].val.ok, &out[i]);
    }
  }
  /* What it holds is the replies' now: the array alone goes. */
  if (raw.len) free(raw.ptr);
  return true;
}

bool wk_redis_pipeline(const char *binding, const wk_redis_command_args *commands, size_t count, uint32_t timeout_ms,
                       wk_redis_reply *out) {
  return redis_several(wasmkeep_connect_redis_pipeline, binding, commands, count, timeout_ms, out);
}

bool wk_redis_atomic(const char *binding, const wk_redis_command_args *commands, size_t count, uint32_t timeout_ms,
                     wk_redis_reply *out) {
  return redis_several(wasmkeep_connect_redis_atomic, binding, commands, count, timeout_ms, out);
}

/* -------------------------------------------------------------- NATS */

wk_nats_error wk_nats_last_error(void) {
  wk_nats_error e = {(uint16_t)last.code, (uint16_t)last.err_code, last.unknown_outcome, last.safe_to_retry};
  return e;
}

/* A request that is too large may have gone: its reply can be the one over the
 * cap. */
static void nats_failed(wasmkeep_connect_nats_error_t *e, bool request) {
  switch (e->tag) {
    case WASMKEEP_CONNECT_NATS_ERROR_SERVER: failed("server", "server", &e->val.server, false); break;
    case WASMKEEP_CONNECT_NATS_ERROR_NO_RESPONDERS:
      failed("no-responders", "no responders: retry only if your services never send a bare 503", NULL, false);
      last.safe_to_retry = true;
      break;
    case WASMKEEP_CONNECT_NATS_ERROR_JETSTREAM: {
      const wasmkeep_connect_nats_jetstream_error_t *j = &e->val.jetstream;
      char words[48];
      snprintf(words, sizeof words, "jetstream %u (%u)", j->code, j->err_code);
      failed("jetstream", words, &j->description, false);
      last.code = j->code;
      last.err_code = j->err_code;
      break;
    }
    default:
      connect_failed(&e->val.connect, "timeout: the message may have been delivered",
                     request ? "too large: the request may have been delivered" : "too large: nothing was sent", request);
      break;
  }
  wasmkeep_connect_nats_error_free(e);
}

/* The headers themselves are borrowed: free the list's `ptr` alone. */
static wasmkeep_connect_nats_list_header_t nats_headers(const wk_nats_options *options) {
  wasmkeep_connect_nats_list_header_t list = {NULL, options ? options->header_count : 0};
  if (list.len == 0) return list;
  list.ptr = checked(malloc(list.len * sizeof *list.ptr));
  for (size_t i = 0; i < list.len; i++) {
    list.ptr[i].name = str(options->headers[i].name);
    list.ptr[i].value = str(options->headers[i].value);
  }
  return list;
}

static bool nats_publish(const char *binding, const char *subject, const void *payload, size_t len,
                         const wk_nats_options *options, bool stream, wasmkeep_connect_nats_option_ack_t *ack) {
  actor_string_t b = str(binding), s = str(subject);
  wasmkeep_connect_nats_list_header_t headers = nats_headers(options);
  actor_list_u8_t body = {(uint8_t *)payload, len};
  wasmkeep_connect_nats_publish_options_t o;
  o.timeout_ms.is_some = options && options->timeout_ms > 0;
  o.timeout_ms.val = options ? options->timeout_ms : 0;
  o.jetstream = stream;
  wasmkeep_connect_nats_error_t err;
  bool ok = wasmkeep_connect_nats_publish(&b, &s, &headers, &body, &o, ack, &err);
  free(headers.ptr);
  if (!ok) nats_failed(&err, false);
  return ok;
}

bool wk_nats_publish(const char *binding, const char *subject, const void *payload, size_t len,
                     const wk_nats_options *options) {
  wasmkeep_connect_nats_option_ack_t none;
  return nats_publish(binding, subject, payload, len, options, false, &none);
}

bool wk_nats_publish_to_stream(wk_nats_ack *ack, const char *binding, const char *subject, const void *payload,
                               size_t len, const wk_nats_options *options) {
  memset(ack, 0, sizeof *ack);
  wasmkeep_connect_nats_option_ack_t raw;
  if (!nats_publish(binding, subject, payload, len, options, true, &raw)) return false;
  if (!raw.is_some) {
    actor_string_t missing = str("the stream's acknowledgement is missing");
    failed("unknown-outcome", "unknown outcome", &missing, true);
    return false;
  }
  ack->stream = view(&raw.val.stream);
  ack->sequence = raw.val.sequence;
  ack->duplicate = raw.val.duplicate;
  ack->raw_ = checked(malloc(sizeof raw.val));
  memcpy(ack->raw_, &raw.val, sizeof raw.val);
  return true;
}

void wk_nats_ack_free(wk_nats_ack *ack) {
  if (ack->raw_) {
    wasmkeep_connect_nats_ack_free(ack->raw_);
    free(ack->raw_);
  }
  memset(ack, 0, sizeof *ack);
}

bool wk_nats_request(wk_nats_reply *reply, const char *binding, const char *subject, const void *payload, size_t len,
                     const wk_nats_options *options) {
  memset(reply, 0, sizeof *reply);
  actor_string_t b = str(binding), s = str(subject);
  wasmkeep_connect_nats_list_header_t headers = nats_headers(options);
  actor_list_u8_t body = {(uint8_t *)payload, len};
  wasmkeep_connect_nats_request_options_t o;
  o.timeout_ms.is_some = options && options->timeout_ms > 0;
  o.timeout_ms.val = options ? options->timeout_ms : 0;
  wasmkeep_connect_nats_reply_t raw;
  wasmkeep_connect_nats_error_t err;
  bool ok = wasmkeep_connect_nats_request(&b, &s, &headers, &body, &o, &raw, &err);
  free(headers.ptr);
  if (!ok) {
    nats_failed(&err, true);
    return false;
  }
  reply->payload.ptr = (const char *)raw.payload.ptr;
  reply->payload.len = raw.payload.len;
  reply->header_count = raw.headers.len;
  reply->raw_ = checked(malloc(sizeof raw));
  memcpy(reply->raw_, &raw, sizeof raw);
  return true;
}

bool wk_nats_reply_header_at(const wk_nats_reply *reply, size_t i, wk_bytes *name, wk_bytes *value) {
  const wasmkeep_connect_nats_reply_t *raw = reply->raw_;
  if (!raw || i >= raw->headers.len) return false;
  *name = view(&raw->headers.ptr[i].name);
  *value = view(&raw->headers.ptr[i].value);
  return true;
}

static char lower(char c) { return c >= 'A' && c <= 'Z' ? (char)(c + 32) : c; }

bool wk_nats_reply_header(const wk_nats_reply *reply, const char *name, wk_bytes *value) {
  size_t len = strlen(name);
  wk_bytes n;
  for (size_t i = 0; wk_nats_reply_header_at(reply, i, &n, value); i++) {
    size_t same = 0;
    while (n.len == len && same < len && lower(n.ptr[same]) == lower(name[same])) same++;
    if (n.len == len && same == len) return true;
  }
  return false;
}

void wk_nats_reply_free(wk_nats_reply *reply) {
  if (reply->raw_) {
    wasmkeep_connect_nats_reply_free(reply->raw_);
    free(reply->raw_);
  }
  memset(reply, 0, sizeof *reply);
}

/* --------------------------------------------------------------- S3 */

wk_s3_error wk_s3_last_error(void) {
  wk_s3_error e = {(uint16_t)last.code, "", last.unknown_outcome, last.safe_to_retry};
  memcpy(e.code, last.bucket_code, sizeof e.code);
  return e;
}

static bool s3_failed(wasmkeep_connect_s3_error_t *e) {
  switch (e->tag) {
    case WASMKEEP_CONNECT_S3_ERROR_CONFLICT: failed("conflict", "conflict", NULL, false); break;
    case WASMKEEP_CONNECT_S3_ERROR_BUCKET: {
      const actor_string_t *code = &e->val.bucket.code;
      failed("bucket", "bucket", code, false);
      last.code = e->val.bucket.status;
      if (code->len) memcpy(last.bucket_code, code->ptr, code->len < 64 ? code->len : 64);
      break;
    }
    default: connect_failed(&e->val.connect, "timeout", "too large", false); break;
  }
  wasmkeep_connect_s3_error_free(e);
  return false;
}

static actor_option_u32_t s3_number(uint32_t n) {
  return (actor_option_u32_t){n != 0, n};
}

static actor_option_string_t s3_string(const char *s) {
  actor_option_string_t value = {0};
  if (s) { value.is_some = true; value.val = str(s); }
  return value;
}

static wk_bytes s3_text(const actor_option_string_t *s) {
  return s->is_some ? view(&s->val) : (wk_bytes){0};
}

void wk_s3_text_free(wk_bytes *out) {
  if (out->len) free((void *)out->ptr);
  *out = (wk_bytes){0};
}

void wk_s3_object_free(wk_s3_object *out) {
  wk_s3_text_free(&out->content_type);
  wk_s3_text_free(&out->etag);
  wk_s3_text_free(&out->body);
  *out = (wk_s3_object){0};
}

static void s3_info(wk_s3_object *out, const wasmkeep_connect_s3_info_t *i) {
  out->found = true;
  out->size = i->size;
  out->content_type = s3_text(&i->content_type);
  out->etag = s3_text(&i->etag);
  out->has_modified_ms = i->modified_ms.is_some;
  if (out->has_modified_ms) out->modified_ms = i->modified_ms.val;
}

bool wk_s3_head(wk_s3_object *out, const char *binding, const char *key, uint32_t timeout_ms) {
  *out = (wk_s3_object){0};
  actor_string_t b = str(binding), k = str(key);
  wasmkeep_connect_s3_options_t o = {s3_number(timeout_ms)};
  wasmkeep_connect_s3_option_info_t r;
  wasmkeep_connect_s3_error_t e;
  if (!wasmkeep_connect_s3_head(&b, &k, &o, &r, &e)) return s3_failed(&e);
  if (r.is_some) s3_info(out, &r.val);
  return true;
}

bool wk_s3_get(wk_s3_object *out, const char *binding, const char *key, const wk_s3_range *range, uint32_t timeout_ms) {
  *out = (wk_s3_object){0};
  actor_string_t b = str(binding), k = str(key);
  wasmkeep_connect_s3_get_options_t o = {0};
  o.timeout_ms = s3_number(timeout_ms);
  if (range) {
    o.range.is_some = true;
    o.range.val.offset = range->offset;
    o.range.val.length = range->length;
  }
  wasmkeep_connect_s3_option_object_t r;
  wasmkeep_connect_s3_error_t e;
  if (!wasmkeep_connect_s3_get(&b, &k, &o, &r, &e)) return s3_failed(&e);
  if (r.is_some) {
    s3_info(out, &r.val.info);
    out->body = (wk_bytes){(const char *)r.val.body.ptr, r.val.body.len};
  }
  return true;
}

bool wk_s3_put(wk_bytes *etag, const char *binding, const char *key, const void *body, size_t len,
               const wk_s3_put_options *options) {
  *etag = (wk_bytes){0};
  actor_string_t b = str(binding), k = str(key);
  actor_list_u8_t data = {(uint8_t *)body, len};
  wasmkeep_connect_s3_put_options_t o = {0};
  if (options) {
    o.content_type = s3_string(options->content_type);
    o.if_absent = options->if_absent;
    o.if_match = s3_string(options->if_match);
    o.timeout_ms = s3_number(options->timeout_ms);
  }
  actor_option_string_t r;
  wasmkeep_connect_s3_error_t e;
  if (!wasmkeep_connect_s3_put(&b, &k, &data, &o, &r, &e)) return s3_failed(&e);
  *etag = s3_text(&r);
  return true;
}

bool wk_s3_delete(const char *binding, const char *key, uint32_t timeout_ms) {
  actor_string_t b = str(binding), k = str(key);
  wasmkeep_connect_s3_options_t o = {s3_number(timeout_ms)};
  wasmkeep_connect_s3_error_t e;
  return wasmkeep_connect_s3_delete(&b, &k, &o, &e) || s3_failed(&e);
}

bool wk_s3_list(wk_s3_page *out, const char *binding, const char *prefix, const char *after, uint32_t limit,
                uint32_t timeout_ms) {
  *out = (wk_s3_page){0};
  actor_string_t b = str(binding), p = str(prefix);
  wasmkeep_connect_s3_list_options_t o = {s3_string(after), s3_number(limit), s3_number(timeout_ms)};
  wasmkeep_connect_s3_page_t r;
  wasmkeep_connect_s3_error_t e;
  if (!wasmkeep_connect_s3_list(&b, &p, &o, &r, &e)) return s3_failed(&e);
  out->next = s3_text(&r.next);
  out->count = r.entries.len;
  if (out->count) out->entries = checked(calloc(out->count, sizeof *out->entries));
  for (size_t i = 0; i < out->count; i++) {
    const wasmkeep_connect_s3_entry_t *v = &r.entries.ptr[i];
    wk_s3_entry *entry = &out->entries[i];
    entry->key = view(&v->key);
    entry->etag = s3_text(&v->etag);
    entry->size = v->size;
    entry->has_modified_ms = v->modified_ms.is_some;
    if (entry->has_modified_ms) entry->modified_ms = v->modified_ms.val;
  }
  if (out->count) free(r.entries.ptr);
  return true;
}

void wk_s3_page_free(wk_s3_page *out) {
  for (size_t i = 0; i < out->count; i++) {
    wk_s3_text_free(&out->entries[i].key);
    wk_s3_text_free(&out->entries[i].etag);
  }
  free(out->entries);
  wk_s3_text_free(&out->next);
  *out = (wk_s3_page){0};
}

bool wk_s3_link_download(wk_bytes *out, const char *binding, const char *key, const wk_s3_download_options *options) {
  *out = (wk_bytes){0};
  actor_string_t b = str(binding), k = str(key), r;
  wasmkeep_connect_s3_download_options_t o = {0};
  if (options) {
    o.content_type = s3_string(options->content_type);
    o.content_disposition = s3_string(options->content_disposition);
    o.seconds = s3_number(options->seconds);
    o.timeout_ms = s3_number(options->timeout_ms);
  }
  wasmkeep_connect_s3_error_t e;
  if (!wasmkeep_connect_s3_link_download(&b, &k, &o, &r, &e)) return s3_failed(&e);
  *out = view(&r);
  return true;
}

bool wk_s3_link_upload(wk_bytes *out, const char *binding, const char *key, uint64_t size, const char *content_type,
                       uint32_t seconds, uint32_t timeout_ms) {
  *out = (wk_bytes){0};
  actor_string_t b = str(binding), k = str(key), r;
  wasmkeep_connect_s3_upload_options_t o = {size, str(content_type ? content_type : ""), s3_number(seconds),
                                             s3_number(timeout_ms)};
  wasmkeep_connect_s3_error_t e;
  if (!wasmkeep_connect_s3_link_upload(&b, &k, &o, &r, &e)) return s3_failed(&e);
  *out = view(&r);
  return true;
}

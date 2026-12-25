/* `GET /pg/<question>?<table>`: what every SDK's PostgreSQL client must answer
 * alike (../pg-actor/src/langs.rs is the Rust one;
 * crates/wasmkeep-server/tests/connect_langs.rs asks). */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wasmkeep.h"

typedef struct said {
  char text[2048];
  size_t len;
} said;

__attribute__((format(printf, 2, 3))) static void say(said *s, const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  int n = vsnprintf(s->text + s->len, sizeof s->text - s->len, fmt, args);
  va_end(args);
  if (n < 0 || (size_t)n >= sizeof s->text - s->len) abort();
  s->len += (size_t)n;
}

static void say_failed(said *s) {
  wk_pg_error e = wk_pg_last_error();
  say(s, "%s %s %s %s: %s", wk_error_kind(), e.sqlstate[0] ? e.sqlstate : "-", e.unknown_outcome ? "yes" : "no",
      e.safe_to_retry ? "yes" : "no", wk_error());
}

static void say_cell(said *s, wk_pg_value v) {
  switch (v.type) {
    case WK_PG_NULL: say(s, "null"); break;
    case WK_PG_BOOLEAN: say(s, "%s", v.as.boolean ? "true" : "false"); break;
    case WK_PG_INT16:
    case WK_PG_INT32:
    case WK_PG_INT64:
    case WK_PG_TIMESTAMPTZ: say(s, "%lld", (long long)v.as.integer); break;
    case WK_PG_FLOAT32:
    case WK_PG_FLOAT64: say(s, "%g", v.as.real); break;
    case WK_PG_BYTEA:
      for (size_t i = 0; i < v.as.text.len; i++) say(s, "%02x", (unsigned char)v.as.text.ptr[i]);
      break;
    default: say(s, "%.*s", (int)v.as.text.len, v.as.text.ptr); break;
  }
}

static void say_changed(said *s, int64_t changed) {
  if (changed < 0) say_failed(s);
  else say(s, "%lld", (long long)changed);
}

/* The rows of a statement that is not to answer. */
static void say_unexpected(said *s, bool answered, wk_pg_rows *rows) {
  if (!answered) say_failed(s);
  else say(s, "answered");
  wk_pg_rows_free(rows);
}

static void say_count(said *s, const char *count) {
  wk_pg_rows rows;
  if (!wk_pg_query_v(&rows, "main", count, NULL, 0, 0)) {
    say_failed(s);
    return;
  }
  say_cell(s, wk_pg_get(&rows, 0, 0));
  wk_pg_rows_free(&rows);
}

static void say_values(said *s) {
  static const unsigned char raw[] = {0, 1, 254, 255};
  wk_pg_rows rows;
  if (!wk_pg_query(&rows, "main",
                   "SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8, $7::text, "
                   "$8::bytea, $9::numeric, $10::uuid, $11::jsonb, $12::date, $13::time, "
                   "$14::timestamp, $15::timestamptz, $16::text::inet, $17::int4",
                   wk_pg_boolean(true), wk_pg_int16(-7), wk_pg_int32(123456), wk_pg_int64(-9000000000),
                   wk_pg_float32(1.5f), wk_pg_float64(-2.25), wk_pg_text("h\xc3\xa9llo"), wk_pg_bytea(raw, sizeof raw),
                   wk_pg_numeric("-12.50"), wk_pg_uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                   wk_pg_json("{\"a\": [1, 2]}"), wk_pg_date("2026-11-14"), wk_pg_time("13:05:00.25"),
                   wk_pg_timestamp("2026-11-14 13:05:00.123456"), wk_pg_timestamptz(1763125500123456),
                   wk_pg_text("10.0.0.1"), wk_pg_null())) {
    say_failed(s);
    return;
  }
  for (size_t i = 0; i < rows.columns; i++) {
    if (i) say(s, " | ");
    say_cell(s, wk_pg_get(&rows, 0, i));
  }
  wk_pg_rows_free(&rows);
}

static void say_rows(said *s, const char *select) {
  static const char *const names[] = {"id", "v", "n", "missing"};
  wk_pg_rows rows;
  if (!wk_pg_query_v(&rows, "main", select, NULL, 0, 0)) {
    say_failed(s);
    return;
  }
  for (size_t i = 0; i < rows.columns; i++) {
    wk_bytes name = wk_pg_column_name(&rows, i);
    say(s, "%s%.*s:%u", i ? "," : "", (int)name.len, name.ptr, (unsigned)wk_pg_column_type(&rows, i));
  }
  for (size_t r = 0; r < rows.count; r++) {
    say(s, " /");
    for (size_t i = 0; i < 4; i++) {
      long column = wk_pg_column(&rows, names[i]);
      say(s, " ");
      if (column < 0) say(s, "none");
      else say_cell(s, wk_pg_get(&rows, r, (size_t)column));
    }
  }
  wk_pg_rows_free(&rows);
}

/* A transaction left in each of its ways, then what the table has. */
static void say_transaction(said *s, const char *how, const char *insert, const char *count) {
  wk_pg_value ten = wk_pg_int64(10), eleven = wk_pg_int64(11);
  wk_pg_transaction tx;
  wk_pg_rows seen;
  if (!wk_pg_begin("main", 0, &tx)) {
    say_failed(s);
    return;
  }
  int64_t changed = wk_pg_tx_exec_v(&tx, insert, &ten, 1, 0);
  const char *plain = changed >= 0 && wk_pg_exec_v("main", insert, &eleven, 1, 0) < 0 ? wk_error_kind() : "1";
  if (changed < 0 || !wk_pg_tx_query(&tx, &seen, count)) {
    say_failed(s);
    wk_pg_close(&tx);
    return;
  }
  if (strcmp(how, "tx-aborted") == 0) {
    say_changed(s, wk_pg_tx_exec_v(&tx, insert, &ten, 1, 0));
    say(s, " ; ");
    if (wk_pg_commit(&tx)) say(s, "committed");
    else say_failed(s);
    say(s, " ; ");
  } else {
    if (strcmp(how, "tx-commit") == 0 && !wk_pg_commit(&tx)) say_failed(s);
    if (strcmp(how, "tx-rollback") == 0 && !wk_pg_rollback(&tx)) say_failed(s);
    say(s, "%lld %s ", (long long)changed, plain);
    say_cell(s, wk_pg_get(&seen, 0, 0));
    say(s, " ");
  }
  wk_pg_close(&tx);
  wk_pg_rows_free(&seen);
  say_count(s, count);
}

/* Answers `question` (the path after /pg/) on `table`. */
wk_response pg(const char *question, const char *table) {
  char create[256], insert[256], insert_id[256], count[256], select[256];
  snprintf(create, sizeof create, "CREATE TABLE %s (id int8 PRIMARY KEY, v text, n numeric)", table);
  snprintf(insert, sizeof insert, "INSERT INTO %s (id, v, n) VALUES ($1, $2, $3)", table);
  snprintf(insert_id, sizeof insert_id, "INSERT INTO %s (id) VALUES ($1)", table);
  snprintf(count, sizeof count, "SELECT count(*) FROM %s", table);
  snprintf(select, sizeof select, "SELECT id, v, n, v AS id FROM %s ORDER BY 1", table);
  wk_pg_value one[] = {wk_pg_int64(1), wk_pg_text("d\xc3\xa9j\xc3\xa0"), wk_pg_numeric("12.50")};
  wk_pg_value two[] = {wk_pg_int64(2), wk_pg_null(), wk_pg_null()};
  wk_pg_value three[] = {wk_pg_int64(3), wk_pg_text("c"), wk_pg_null()};
  said s = {.len = 0};
  wk_pg_rows rows;
#define IS(name) (strcmp(question, name) == 0)
  if (IS("setup")) say_changed(&s, wk_pg_exec("main", create));
  else if (IS("insert")) say_changed(&s, wk_pg_exec_v("main", insert, one, 3, 0));
  else if (IS("count")) say_count(&s, count);
  else if (IS("values")) say_values(&s);
  else if (IS("rows")) say_rows(&s, select);
  else if (IS("batch")) {
    wk_pg_statement statements[] = {{.sql = insert, .params = two, .param_count = 3}, {.sql = count, .rows = true}};
    wk_pg_outcome out[2];
    if (wk_pg_batch("main", statements, 2, 0, out)) {
      say(&s, "%llu ", (unsigned long long)out[0].changed);
      say_cell(&s, wk_pg_get(&out[1].rows, 0, 0));
      wk_pg_outcomes_free(out, 2);
    } else {
      say_failed(&s);
    }
  } else if (IS("batch-fails")) {
    wk_pg_statement statements[] = {{.sql = insert, .params = three, .param_count = 3},
                                    {.sql = insert, .params = one, .param_count = 3}};
    wk_pg_outcome out[2];
    if (wk_pg_batch("main", statements, 2, 0, out)) say(&s, "kept");
    else say_failed(&s);
  } else if (IS("refused")) say_changed(&s, wk_pg_exec("main", "BEGIN"));
  else if (IS("nowhere")) say_unexpected(&s, wk_pg_query(&rows, "nowhere", "SELECT 1"), &rows);
  else if (IS("down")) say_unexpected(&s, wk_pg_query(&rows, "down", "SELECT 1"), &rows);
  else if (IS("late")) say_unexpected(&s, wk_pg_query_v(&rows, "main", "SELECT pg_sleep(5)", NULL, 0, 200), &rows);
  else if (IS("large")) say_unexpected(&s, wk_pg_query(&rows, "main", "SELECT generate_series(1, 1000)"), &rows);
  else if (strncmp(question, "tx-", 3) == 0) say_transaction(&s, question, insert_id, count);
  else say(&s, "no such question");
  return wk_reply(200, "%s", s.text);
}

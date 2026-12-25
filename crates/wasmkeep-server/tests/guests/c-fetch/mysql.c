/* `GET /mysql/<question>?<table>`: what every SDK's MySQL client must answer
 * alike (../mysql-actor/src/langs.rs is the Rust one;
 * crates/wasmkeep-server/tests/connect_langs.rs asks). */
#include <string.h>

#include "said.h"

static void say_failed(said *s) {
  wk_mysql_error e = wk_mysql_last_error();
  say(s, "%s ", wk_error_kind());
  if (e.code) say(s, "%u %s", e.code, e.sqlstate);
  else say(s, "- -");
  say(s, " %s %s: %s", yes(e.unknown_outcome), yes(e.safe_to_retry), wk_error());
}

static void say_cell(said *s, wk_mysql_value v) {
  switch (v.type) {
    case WK_MYSQL_NULL: say(s, "null"); break;
    case WK_MYSQL_INT64: say(s, "%lld", (long long)v.as.integer); break;
    case WK_MYSQL_UINT64: say(s, "%llu", (unsigned long long)v.as.natural); break;
    case WK_MYSQL_FLOAT32:
    case WK_MYSQL_FLOAT64: say(s, "%g", v.as.real); break;
    case WK_MYSQL_BYTES: say_hex(s, v.as.text); break;
    default: say(s, "%.*s", (int)v.as.text.len, v.as.text.ptr); break;
  }
}

static void say_did(said *s, bool ok, const wk_mysql_changed *c) {
  if (!ok) say_failed(s);
  else if (c->has_insert_id) say(s, "%llu %llu", (unsigned long long)c->rows, (unsigned long long)c->last_insert_id);
  else say(s, "%llu -", (unsigned long long)c->rows);
}

static void say_unexpected(said *s, bool answered, wk_mysql_rows *rows) {
  if (!answered) say_failed(s);
  else say(s, "answered");
  wk_mysql_rows_free(rows);
}

static void say_values(said *s) {
  static const unsigned char raw[] = {0, 1, 254, 255};
  wk_mysql_rows rows;
  if (!wk_mysql_query(&rows, "main",
                      "SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, CAST(? AS DECIMAL(10,2)), "
                      "CAST(? AS CHAR), CAST(? AS BINARY), JSON_EXTRACT(?, '$'), CAST(? AS DATE), "
                      "CAST(? AS TIME), CAST(? AS DATETIME(6)), CAST(? AS SIGNED), ?",
                      wk_mysql_int64(-9000000000), wk_mysql_uint64(UINT64_MAX), wk_mysql_float32(1.5f),
                      wk_mysql_float64(-2.25), wk_mysql_decimal("-12.50"), wk_mysql_text("h\xc3\xa9llo"),
                      wk_mysql_bytes(raw, sizeof raw), wk_mysql_json("{\"a\": [1, 2]}"), wk_mysql_date("2026-11-14"),
                      wk_mysql_time("-838:59:59"), wk_mysql_datetime("2026-11-14T13:05:00.123456"), wk_mysql_int64(1),
                      wk_mysql_null())) {
    say_failed(s);
    return;
  }
  for (size_t i = 0; i < rows.columns; i++) {
    if (i) say(s, " | ");
    say_cell(s, wk_mysql_get(&rows, 0, i));
  }
  wk_mysql_rows_free(&rows);
}

static void say_rows(said *s, const char *select) {
  static const char *const names[] = {"id", "v", "n", "missing"};
  wk_mysql_rows rows;
  if (!wk_mysql_query(&rows, "main", select)) {
    say_failed(s);
    return;
  }
  for (size_t i = 0; i < rows.columns; i++) {
    wk_bytes name = wk_mysql_column_name(&rows, i);
    say(s, "%s%.*s:%u", i ? "," : "", (int)name.len, name.ptr, wk_mysql_column_type(&rows, i));
  }
  for (size_t r = 0; r < rows.count; r++) {
    say(s, " /");
    for (size_t i = 0; i < 4; i++) {
      long column = wk_mysql_column(&rows, names[i]);
      say(s, " ");
      if (column < 0) say(s, "none");
      else say_cell(s, wk_mysql_get(&rows, r, (size_t)column));
    }
  }
  wk_mysql_rows_free(&rows);
}

/* Answers `question` (the path after /mysql/) on `table`. */
wk_response mysql(const char *question, const char *table) {
  char create[256], insert[256], again[256], count[256], select[256];
  snprintf(create, sizeof create, "CREATE TABLE %s (id BIGINT AUTO_INCREMENT PRIMARY KEY, v TEXT, n DECIMAL(10,2))", table);
  snprintf(insert, sizeof insert, "INSERT INTO %s (v, n) VALUES (?, ?)", table);
  snprintf(again, sizeof again, "INSERT INTO %s (id, v) VALUES (?, ?)", table);
  snprintf(count, sizeof count, "SELECT count(*) FROM %s", table);
  snprintf(select, sizeof select, "SELECT id, v, n, v AS id FROM %s ORDER BY 1", table);
  wk_mysql_value nothing[] = {wk_mysql_null(), wk_mysql_null()};
  wk_mysql_value c[] = {wk_mysql_text("c"), wk_mysql_null()}, taken[] = {wk_mysql_int64(1), wk_mysql_text("b")};
  wk_mysql_outcome out[2];
  wk_mysql_changed did;
  wk_mysql_rows rows;
  said s = {.len = 0};
#define IS(name) (strcmp(question, name) == 0)
#define DID(...)                                      \
  do {                                                \
    bool ok = wk_mysql_exec(&did, "main", __VA_ARGS__); \
    say_did(&s, ok, &did);                            \
  } while (0)
  if (IS("setup")) DID(create);
  else if (IS("insert")) DID(insert, wk_mysql_text("d\xc3\xa9j\xc3\xa0"), wk_mysql_decimal("12.50"));
  else if (IS("again")) DID(again, wk_mysql_int64(1), wk_mysql_text("b"));
  else if (IS("count")) {
    if (wk_mysql_query(&rows, "main", count)) say_cell(&s, wk_mysql_get(&rows, 0, 0));
    else say_failed(&s);
    wk_mysql_rows_free(&rows);
  } else if (IS("values")) say_values(&s);
  else if (IS("rows")) say_rows(&s, select);
  else if (IS("batch")) {
    wk_mysql_statement statements[] = {{.sql = insert, .params = nothing, .param_count = 2}, {.sql = count, .rows = true}};
    if (wk_mysql_batch("main", statements, 2, 0, out)) {
      say_did(&s, true, &out[0].changed);
      say(&s, " ");
      say_cell(&s, wk_mysql_get(&out[1].rows, 0, 0));
      wk_mysql_outcomes_free(out, 2);
    } else {
      say_failed(&s);
    }
  } else if (IS("batch-fails")) {
    wk_mysql_statement statements[] = {{.sql = insert, .params = c, .param_count = 2},
                                       {.sql = again, .params = taken, .param_count = 2}};
    if (wk_mysql_batch("main", statements, 2, 0, out)) say(&s, "kept");
    else say_failed(&s);
  } else if (IS("refused")) DID("BEGIN");
  else if (IS("nowhere")) say_unexpected(&s, wk_mysql_query(&rows, "nowhere", "SELECT 1"), &rows);
  else if (IS("down")) say_unexpected(&s, wk_mysql_query(&rows, "down", "SELECT 1"), &rows);
  else if (IS("late")) say_unexpected(&s, wk_mysql_query_v(&rows, "main", "SELECT SLEEP(5)", NULL, 0, 200), &rows);
  else if (IS("large"))
    say_unexpected(&s, wk_mysql_query(&rows, "main", "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE "
                                                     "i < 900) SELECT i FROM s"), &rows);
  else say(&s, "no such question");
  return wk_reply(200, "%s", s.text);
}

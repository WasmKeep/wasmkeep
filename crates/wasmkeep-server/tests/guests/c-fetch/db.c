/* `/db/...`: the routes of the app in examples/db/app, whose answers every
 * SDK's client of a database gives alike
 * (crates/wasmkeep-server/tests/db_langs.rs asks). */
#include <inttypes.h>
#include <string.h>

#include "said.h"

/* That of examples/db, which db.wasm takes from its client. */
static const char *const schema[] = {
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
    "CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
    "CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
};
static const wk_db main_db = {.address = "db/main", .migrations = schema, .migration_count = 3};
static const char NOTE[] = "INSERT INTO notes (body) VALUES (?1)";
static wk_db_error err;

static wk_response failed(void) {
  char at[24] = "commit";
  if (err.statement >= 0) snprintf(at, sizeof at, "%d", err.statement);
  switch (err.kind) {
    case WK_DB_SQL: return wk_reply(400, "sql %s %s\n", err.sql_kind, at);
    case WK_DB_NOT_ALLOWED: return wk_reply(400, "not-allowed %s\n", at);
    case WK_DB_TOO_LARGE: return wk_reply(400, "too-large\n");
    case WK_DB_CALL: return wk_reply(400, "call\n");
    default: return wk_reply(400, "refused %u\n", (unsigned)err.status);
  }
}

/* The rows, or the changes, of a request that succeeded. */
static wk_response number(uint64_t n) { return wk_reply(200, "%" PRIu64 "\n", n); }

static wk_response rows_of(const char *sql) {
  wk_db_rows rows;
  if (!wk_db_query(&main_db, &rows, &err, sql)) return failed();
  size_t n = rows.count;
  wk_db_rows_free(&rows);
  return number(n);
}

static wk_response count(const char *sql) {
  wk_db_rows rows;
  if (!wk_db_query(&main_db, &rows, &err, sql)) return failed();
  int64_t n = wk_db_get_int(&rows, 0, (size_t)wk_db_column(&rows, "n"));
  wk_db_rows_free(&rows);
  return number((uint64_t)n);
}

static wk_response batch(const wk_db_statement *all, size_t count) {
  wk_db_outcome out[16];
  if (count > 16) abort();
  if (!wk_db_batch(&main_db, all, count, out, &err)) return failed();
  uint64_t n = 0;
  for (size_t i = 0; i < count; i++) n += out[i].changed;
  wk_db_outcomes_free(out, count);
  return number(n);
}

static wk_response note(wk_bytes text) {
  wk_value value = wk_text_n(text.ptr, text.len);
  wk_db_statement s = {"INSERT INTO notes (body) VALUES (?1) RETURNING id", &value, 1, true};
  wk_db_outcome out;
  if (!wk_db_batch(&main_db, &s, 1, &out, &err)) return failed();
  int64_t id = wk_db_get_int(&out.rows, 0, 0);
  wk_db_outcomes_free(&out, 1);
  return number((uint64_t)id);
}

static wk_response note_lines(wk_bytes text) {
  wk_value values[16];
  wk_db_statement all[16];
  size_t n = 0;
  for (const char *p = text.ptr, *end = p + text.len; p < end && n < 16; n++) {
    const char *stop = memchr(p, '\n', (size_t)(end - p));
    if (!stop) stop = end;
    values[n] = wk_text_n(p, (size_t)(stop - p));
    all[n] = (wk_db_statement){NOTE, &values[n], 1, false};
    p = stop + 1;
  }
  return batch(all, n);
}

static void show(said *s, wk_value v) {
  switch (v.type) {
    case WK_NULL: say(s, "null"); break;
    case WK_INTEGER: say(s, "%" PRId64, v.as.integer); break;
    case WK_REAL: say(s, "%g", v.as.real); break;
    default: say_hex(s, v.as.bytes); break;
  }
}

static wk_response types(void) {
  wk_value pairs[][2] = {
      {wk_text("a-max"), wk_int(INT64_MAX)},
      {wk_text("b-min"), wk_int(INT64_MIN)},
      {wk_text("c-real"), wk_real(2)},
      {wk_text("d-tenth"), wk_real(0.1)},
      {wk_text("e-text"), wk_text("tab\t\"\xc3\xa9\" \xf0\x9f\x98\x80\x01")},
      {wk_text("f-blob"), wk_blob("\x00\xff\x10", 3)},
      {wk_text("g-null"), wk_null()},
      {wk_text("h-empty"), wk_blob(NULL, 0)},
  };
  enum { COUNT = sizeof pairs / sizeof *pairs };
  wk_db_statement all[COUNT];
  for (size_t i = 0; i < COUNT; i++)
    all[i] = (wk_db_statement){"INSERT OR REPLACE INTO vals (k, v) VALUES (?1, ?2)", pairs[i], 2, false};
  wk_response put = batch(all, COUNT);
  if (put.status != 200) return put;
  wk_db_rows rows;
  if (!wk_db_query(&main_db, &rows, &err, "SELECT k, typeof(v) AS t, v FROM vals ORDER BY k")) return failed();
  said s = {.len = 0};
  for (size_t i = 0; i < rows.count; i++) {
    wk_bytes k = wk_db_get_text(&rows, i, 0), t = wk_db_get_text(&rows, i, 1);
    say(&s, "%.*s %.*s ", (int)k.len, k.ptr, (int)t.len, t.ptr);
    show(&s, wk_db_get(&rows, i, 2));
    say(&s, "\n");
  }
  wk_db_rows_free(&rows);
  return wk_reply(200, "%s", s.text);
}

static wk_response notes(void) {
  wk_db_rows rows;
  if (!wk_db_query(&main_db, &rows, &err, "SELECT id, body FROM notes ORDER BY id")) return failed();
  said s = {.len = 0};
  for (size_t i = 0; i < rows.count; i++) {
    wk_bytes body = wk_db_get_text(&rows, i, 1);
    say(&s, "%" PRId64 " %.*s\n", wk_db_get_int(&rows, i, 0), (int)body.len, body.ptr);
  }
  wk_db_rows_free(&rows);
  return wk_reply(200, "%s", s.text);
}

/* Answers `method` on `route` (the path after /db/). */
wk_response db(wk_request *req, const char *route) {
#define IS(m, r) (strcmp(req->method, m) == 0 && strcmp(route, r) == 0)
  if (IS("POST", "notes")) return note(wk_request_body(req));
  if (IS("GET", "notes")) return notes();
  if (IS("GET", "count")) return count("SELECT COUNT(*) AS n FROM notes");
  if (IS("GET", "tags")) return count("SELECT COUNT(*) AS n FROM tags");
  if (IS("POST", "notes/batch")) return note_lines(wk_request_body(req));
  if (IS("POST", "notes/delete-in-read")) return rows_of("DELETE FROM notes RETURNING id");
  if (IS("POST", "notes/clear")) {
    uint64_t n;
    return wk_db_exec(&main_db, &n, &err, "DELETE FROM notes") ? number(n) : failed();
  }
  if (IS("GET", "nowhere")) {
    wk_db nobody = wk_db_client("nobody/a");
    return wk_db_exec(&nobody, NULL, &err, "DELETE FROM notes") ? number(0) : failed();
  }
  if (IS("POST", "sneaky")) {
    wk_db_statement all[] = {{.sql = "INSERT INTO notes (body) VALUES ('sneaky')"},
                             {.sql = "/* done */ commit"},
                             {.sql = "INSERT INTO notes (body) VALUES ('after')"}};
    return batch(all, 3);
  }
  if (IS("POST", "orphan")) {
    wk_db_statement all[] = {{.sql = "INSERT INTO notes (body) VALUES ('tagged')"},
                             {.sql = "INSERT INTO tags (note, tag) VALUES (999, 'x')"}};
    return batch(all, 2);
  }
  if (IS("GET", "types")) return types();
  if (IS("GET", "error")) return rows_of("SELEC 1");
  if (IS("GET", "big"))
    return rows_of("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) "
                   "SELECT zeroblob(20000) AS b FROM n");
  if (IS("POST", "many")) {
    wk_db_statement all[11];
    wk_db_outcome out[11];
    for (size_t i = 0; i < 11; i++) all[i] = (wk_db_statement){.sql = "SELECT 1", .rows = true};
    if (!wk_db_read(&main_db, all, 11, out, &err)) return failed();
    wk_db_outcomes_free(out, 11);
    return number(11);
  }
  return wk_reply(404, "no such route\n");
}

/* Native tests of the client of a database kept by one actor (wasmkeep_db.c):
 * its wire against the vectors that every SDK reads
 * (crates/wasmkeep-sdk/src/db/wire-vectors.txt), and its calls against a fake
 * actors.call. Run with sdks/c/test/run.sh. */
#include <inttypes.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>

#include "wasmkeep_wire.h"

/* The client itself, whose allocations fail from the `fail_at`th on (0: none). */
static int fail_at, asked;
static bool no_room(void) { return fail_at && ++asked >= fail_at; }
static void *test_malloc(size_t n) { return no_room() ? NULL : malloc(n); }
static void *test_calloc(size_t n, size_t size) { return no_room() ? NULL : calloc(n, size); }
static void *test_realloc(void *p, size_t n) { return no_room() ? NULL : realloc(p, n); }
#define malloc test_malloc
#define calloc test_calloc
#define realloc test_realloc
#include "../wasmkeep_db.c"
#undef malloc
#undef calloc
#undef realloc

static int failures, checks;

#define CHECK(cond)                                                            \
  do {                                                                         \
    checks++;                                                                  \
    if (!(cond)) {                                                             \
      failures++;                                                              \
      fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #cond); \
    }                                                                          \
  } while (0)

static void check_text(const char *got, const char *want, const char *line) {
  checks++;
  if (strcmp(got, want) == 0) return;
  failures++;
  fprintf(stderr, "%s\n  got  %s\n  want %s\n", line, got, want);
}

/* ---------------------------------------------------- a fake actors.call */

static struct {
  int calls;
  char address[64], method[8], path[64], header[64], body[512];
  uint16_t status;
  const char *answer;
  const struct step {
    uint16_t status;
    const char *answer;
  } *steps; /* one for each call, instead of those */
} fake;

const char *wk_error(void) { return "timeout"; }
const char *wk_error_kind(void) { return "timeout"; }
int64_t wk_now_ms(void) { return 0; }
bool wk_call_with_headers(const char *address, const char *method, const char *path, const wk_header *headers,
                          size_t count, const void *body, size_t len, wk_call_response *out) {
  fake.calls++;
  snprintf(fake.address, sizeof fake.address, "%s", address);
  snprintf(fake.method, sizeof fake.method, "%s", method);
  snprintf(fake.path, sizeof fake.path, "%s", path);
  if (count == 1) snprintf(fake.header, sizeof fake.header, "%s: %s", headers[0].name, headers[0].value);
  snprintf(fake.body, sizeof fake.body, "%.*s", (int)len, (const char *)body);
  memset(out, 0, sizeof *out);
  if (fake.steps) {
    fake.status = fake.steps[fake.calls - 1].status;
    fake.answer = fake.steps[fake.calls - 1].answer;
  }
  if (!fake.answer) return false;
  out->status = fake.status;
  out->body = wk_bytes_dup(fake.answer, strlen(fake.answer));
  out->raw_ = (void *)out->body.ptr;
  return true;
}
void wk_call_response_free(wk_call_response *r) {
  free(r->raw_);
  memset(r, 0, sizeof *r);
}
bool wk_call_response_header(const wk_call_response *r, size_t i, wk_bytes *name, wk_bytes *value) {
  (void)r, (void)i, (void)name, (void)value;
  return false;
}
/* The queue's delivery handler links against these. */
const char *wk_request_header(wk_request *req, const char *name) { return (void)req, (void)name, NULL; }
wk_bytes wk_request_body(wk_request *req) { return (void)req, wk_bytes_of(NULL, 0); }
wk_response wk_reply_static(uint16_t status, const char *type, const void *body, size_t len) {
  wk_response r = {0};
  (void)status, (void)type, (void)body, (void)len;
  return r;
}
wk_response wk_reply_copy(uint16_t status, const char *type, const void *body, size_t len) {
  return wk_reply_static(status, type, body, len);
}

/* ------------------------------------------------------------- vectors */

#define SOURCE "../../../crates/wasmkeep-sdk/src/"

static char *vectors(const char *path) {
  FILE *f = fopen(path, "rb");
  if (!f) {
    fprintf(stderr, "cannot read %s\n", path);
    exit(2);
  }
  fseek(f, 0, SEEK_END);
  size_t n = (size_t)ftell(f);
  rewind(f);
  char *out = malloc(n + 1);
  if (fread(out, 1, n, f) != n) exit(2);
  fclose(f);
  out[n] = 0;
  return out;
}

/* What is before the next `separator` in *rest (cut there), or NULL at its
 * end. */
static char *next(char **rest, const char *separator) {
  char *at = *rest;
  if (!at) return NULL;
  char *end = strstr(at, separator);
  if (end) *end = 0;
  *rest = end ? end + strlen(separator) : NULL;
  return at;
}

static wk_bytes unhex(const char *s) {
  size_t n = strlen(s) / 2;
  wk_bytes b = wk_bytes_dup(s, n); /* never freed before the end: the values point to it */
  for (size_t i = 0; i < n; i++) {
    unsigned v;
    sscanf(s + 2 * i, "%2x", &v);
    ((char *)b.ptr)[i] = (char)v;
  }
  return b;
}

static double real(const char *bits) {
  uint64_t v = strtoull(bits, NULL, 16);
  double out;
  memcpy(&out, &v, 8);
  return out;
}

/* Everything that the values of one line point to. */
static void *held[64];
static size_t held_count;
static wk_bytes hold(wk_bytes b) {
  held[held_count++] = (void *)b.ptr;
  return b;
}

static wk_value value(const char *s) {
  if (strncmp(s, "int:", 4) == 0) return wk_int(strtoll(s + 4, NULL, 10));
  if (strncmp(s, "real:", 5) == 0) return wk_real(real(s + 5));
  if (strcmp(s, "null") == 0) return wk_null();
  wk_bytes b = hold(unhex(s + 5));
  return s[0] == 't' ? wk_text_n(b.ptr, b.len) : wk_blob(b.ptr, b.len);
}

/* The statements of a request, or (asked) only which kind each is. */
static size_t statements(char *spec, bool asked, wk_db_statement *out, wk_value *params) {
  size_t n = 0;
  for (char *s; *spec && strcmp(spec, "-") != 0 && (s = next(&spec, asked ? "," : " ;; "));) {
    const char *kind = asked ? s : next(&s, " ");
    wk_db_statement *q = &out[n++];
    *q = (wk_db_statement){.sql = "x", .rows = strcmp(kind, "query") == 0};
    if (asked) {
      if (!spec) break;
      continue;
    }
    char *values = next(&s, " ");
    q->sql = s;
    q->params = params;
    if (strcmp(values, "-") != 0)
      for (const char *v; (v = next(&values, ","));) {
        *params++ = value(v);
        q->param_count++;
      }
    if (!spec) break;
  }
  return n;
}

static char said[4096];
static void say(const char *s) { snprintf(said + strlen(said), sizeof said - strlen(said), "%s", s); }
static void say_hex(const char *tag, wk_bytes b) {
  static char hex[2048];
  say(tag);
  say(wk_hex(hex, b.ptr, b.len));
}

static void say_value(wk_value v) {
  char s[64];
  uint64_t bits;
  switch (v.type) {
    case WK_NULL: say("null"); break;
    case WK_INTEGER:
      snprintf(s, sizeof s, "int:%" PRId64, v.as.integer);
      say(s);
      break;
    case WK_REAL:
      memcpy(&bits, &v.as.real, 8);
      if (isnan(v.as.real)) bits = 0x7ff8000000000000;
      snprintf(s, sizeof s, "real:%016" PRIx64, bits);
      say(s);
      break;
    case WK_TEXT: say_hex("text:", v.as.bytes); break;
    case WK_BLOB: say_hex("blob:", v.as.bytes); break;
  }
}

static const char *const kinds[] = {"ok", "sql", "not-allowed", "too-large", "call", "refused"};

static void say_result(bool ok, const wk_db_outcome *out, size_t count, const wk_db_error *err) {
  char s[640], at[16] = "-";
  said[0] = 0;
  if (!ok) {
    if (err->statement >= 0) snprintf(at, sizeof at, "%d", err->statement);
    snprintf(s, sizeof s, "error %s %s %s %s", kinds[err->kind], *err->sql_kind ? err->sql_kind : "-", at,
             err->message);
    say(s);
    return;
  }
  for (size_t i = 0; i < count; i++) {
    if (i) say(" ;; ");
    if (!out[i].has_rows) {
      snprintf(s, sizeof s, "changes %" PRIu64, out[i].changed);
      say(s);
      continue;
    }
    const wk_db_rows *r = &out[i].rows;
    say(r->columns ? "rows " : "rows -");
    for (size_t c = 0; c < r->columns; c++) say_hex(c ? "," : "", wk_db_column_name(r, c));
    for (size_t row = 0; row < r->count; row++)
      for (size_t c = 0; c < r->columns; c++) {
        say(c ? "," : " ");
        say_value(wk_db_get(r, row, c));
      }
  }
}

static void test_wire(void) {
  char *all = vectors(SOURCE "db/wire-vectors.txt"), *rest = all, *line;
  int seen = 0;
  while ((line = next(&rest, "\n"))) {
    if (!*line || *line == '#') continue;
    seen++;
    char *copy = strdup(line), *f = copy;
    wk_db_statement s[8];
    wk_value params[16];
    if (strcmp(next(&f, "|"), "request") == 0) {
      size_t n = statements(next(&f, "|"), false, s, params);
      wk_writer w = {0};
      wk_db_encode_request(&w, s, n);
      wk_reserve(&w, 1);
      w.ptr[w.len] = 0;
      check_text((char *)w.ptr, next(&f, "|"), line);
      free(w.ptr);
    } else {
      uint16_t status = (uint16_t)atoi(next(&f, "|"));
      size_t n = statements(next(&f, "|"), true, s, params);
      const char *text = next(&f, "|");
      wk_bytes body = hold(strncmp(text, "hex:", 4) == 0 ? unhex(text + 4) : wk_bytes_dup(text, strlen(text)));
      wk_db_outcome out[8];
      wk_db_error err = {.sql_kind = "", .statement = -1};
      bool ok = wk_db_decode_reply(status, body, s, n, out, &err);
      say_result(ok, out, n, &err);
      check_text(said, f, line);
      if (ok) wk_db_outcomes_free(out, n);
    }
    while (held_count) free(held[--held_count]);
    free(copy);
  }
  CHECK(seen > 170);
  free(all);
}

static void test_digits_read_back(void) {
  char *all = vectors(SOURCE "real-vectors.txt"), *rest = all, *line;
  int seen = 0;
  while ((line = next(&rest, "\n"))) {
    if (!*line || *line == '#') continue;
    seen++;
    const char *bits = next(&line, "|"), *digits = next(&line, "|");
    wk_value v[] = {wk_real(real(bits)), wk_real(-real(bits))};
    wk_db_statement s = {"x", v, 2, false};
    char want[160];
    snprintf(want, sizeof want,
             "{\"statements\":[{\"sql\":\"x\",\"params\":[{\"real\":\"%s\"},{\"real\":\"-%s\"}],\"rows\":false}]}", digits,
             digits);
    wk_writer w = {0};
    wk_db_encode_request(&w, &s, 1);
    wk_reserve(&w, 1);
    w.ptr[w.len] = 0;
    check_text((char *)w.ptr, want, bits);
    free(w.ptr);
  }
  CHECK(seen == 46);
  free(all);
}

static void test_a_long_message_is_cut_between_characters(void) {
  char body[1400] = "{\"error\":\"too-large\",\"message\":\"";
  for (int i = 0; i < 600; i++) strcat(body, "\xc3\xa9");
  strcat(body, "\"}");
  wk_db_error err = {.sql_kind = "", .statement = -1};
  CHECK(!wk_db_decode_reply(413, wk_str(body), NULL, 0, NULL, &err));
  CHECK(err.kind == WK_DB_TOO_LARGE && strlen(err.message) > 500 && wk_utf8_valid(err.message, strlen(err.message)));
}

/* More values than the first room for them. */
static void test_many_rows(void) {
  enum { ROWS = 3000 };
  char *body = malloc(ROWS * 40 + 100), *p = body;
  p += sprintf(p, "{\"results\":[{\"columns\":[\"i\",\"t\"],\"rows\":[");
  for (int i = 0; i < ROWS; i++) p += sprintf(p, "%s[{\"integer\":\"%d\"},\"t%d\"]", i ? "," : "", i, i);
  sprintf(p, "]}]}");
  wk_db_statement s = {.sql = "x", .rows = true};
  wk_db_outcome out;
  wk_db_error err = {.sql_kind = "", .statement = -1};
  CHECK(wk_db_decode_reply(200, wk_str(body), &s, 1, &out, &err) && out.rows.count == ROWS);
  free(body);
  bool same = true;
  for (int i = 0; i < ROWS; i++) {
    char want[16];
    snprintf(want, sizeof want, "t%d", i);
    same = same && wk_db_get_int(&out.rows, (size_t)i, 0) == i && strcmp(wk_db_get_text(&out.rows, (size_t)i, 1).ptr, want) == 0;
  }
  CHECK(same);
  wk_db_outcomes_free(&out, 1);
}

/* Without memory for the answer the event goes on, and nothing leaks (the
 * sanitizer says): not "malformed", and not "nothing was kept". */
static void test_no_room_for_an_answer(void) {
  static const char body[] =
      "{\"results\":[{\"columns\":[\"a\"],\"rows\":[[1],[2]]},{\"changes\":1}]}";
  static const char good[] =
      "{\"results\":[{\"columns\":[\"a\"],\"rows\":[[\"x\"],[{\"real\":\"1\"}]]},{\"changes\":1}]}";
  wk_db_statement s[] = {{.sql = "x", .rows = true}, {.sql = "y"}};
  wk_db_outcome out[2];
  wk_db_error err = {.sql_kind = "", .statement = -1};
  int refused_at = 0;
  for (fail_at = 1; fail_at < 20; fail_at++) {
    asked = 0;
    if (wk_db_decode_reply(200, wk_str(good), s, 2, out, &err)) {
      wk_db_outcomes_free(out, 2);
      break;
    }
    refused_at++;
    CHECK(err.kind == WK_DB_CALL && !out[0].rows.raw_);
    check_text(err.message, "no memory left for the database's answer: a write has been kept", "no room");
  }
  CHECK(refused_at == 5);
  fail_at = 0;
  CHECK(!wk_db_decode_reply(200, wk_str(body), s, 2, out, &err) && err.kind == WK_DB_CALL && strstr(err.message, "malformed"));
}

/* Refused as the host would refuse it, before it is encoded. */
static void test_a_parameter_over_what_a_call_carries(void) {
  wk_db db = wk_db_client("db/main");
  wk_db_error err;
  size_t half = (8 << 20) + 1;
  char *big = calloc(1, half);
  fake.calls = 0;
  CHECK(!wk_db_exec(&db, NULL, &err, "x", wk_blob(big, half), wk_int(1), wk_text_n(big, half)));
  CHECK(!wk_db_exec(&db, NULL, &err, "x", wk_blob(big, SIZE_MAX / 2 + 1))); /* its bytes are not looked at */
  CHECK(fake.calls == 0 && err.kind == WK_DB_CALL);
  check_text(err.message, "call to db/main: body too large", "a big parameter");
  free(big);
}

static void test_client(void) {
  wk_db db = wk_db_client("db/main");
  wk_db_error err;
  wk_db_rows rows;
  fake.status = 200;
  fake.answer = "{\"results\":[{\"columns\":[\"n\",\"t\"],\"rows\":[[{\"integer\":\"7\"},\"a\"]]}]}";
  CHECK(wk_db_query(&db, &rows, &err, "SELECT ?1", wk_int(1)) && err.kind == WK_DB_OK);
  check_text(fake.address, "db/main", "address");
  check_text(fake.method, "POST", "method");
  check_text(fake.path, "/wasmkeep-db/v1/read", "query");
  check_text(fake.header, "content-type: application/json", "header");
  check_text(fake.body, "{\"statements\":[{\"sql\":\"SELECT ?1\",\"params\":[{\"integer\":\"1\"}],\"rows\":true}]}", "body");
  CHECK(rows.count == 1 && rows.columns == 2 && wk_db_get_int(&rows, 0, 0) == 7);
  CHECK(wk_db_column(&rows, "t") == 1 && wk_db_column(&rows, "x") == -1);
  CHECK(wk_db_get_text(&rows, 0, 1).len == 1 && *wk_db_get_text(&rows, 0, 1).ptr == 'a');
  CHECK(wk_db_get(&rows, 1, 0).type == WK_NULL && wk_db_get(&rows, 0, 2).type == WK_NULL);
  wk_db_rows_free(&rows);

  fake.answer = "{\"results\":[{\"changes\":2}]}";
  uint64_t changed = 0;
  CHECK(wk_db_exec(&db, &changed, NULL, "DELETE FROM t") && changed == 2);
  check_text(fake.path, "/wasmkeep-db/v1/write", "exec");
  CHECK(wk_db_exec(&db, NULL, &err, "DELETE FROM t"));

  /* Two results that point into one answer: freed one by one. */
  fake.answer = "{\"results\":[{\"columns\":[\"n\"],\"rows\":[[\"a\"]]},{\"columns\":[\"n\"],\"rows\":[[\"b\"]]}]}";
  wk_db_statement two[] = {{.sql = "a", .rows = true}, {.sql = "b", .rows = true}};
  wk_db_outcome out[2];
  CHECK(wk_db_batch(&db, two, 2, out, &err));
  check_text(fake.path, "/wasmkeep-db/v1/write", "batch");
  wk_db_outcomes_free(&out[0], 1);
  CHECK(*wk_db_get_text(&out[1].rows, 0, 0).ptr == 'b');
  wk_db_outcomes_free(&out[1], 1);
  CHECK(wk_db_read(&db, two, 2, out, &err));
  check_text(fake.path, "/wasmkeep-db/v1/read", "read");
  wk_db_outcomes_free(out, 2);

  fake.answer = "{\"results\":[{\"changes\":2}]}";
  CHECK(!wk_db_query(&db, &rows, &err, "SELECT 1") && !rows.raw_ && err.kind == WK_DB_CALL && err.status == 0);
  fake.answer = NULL;
  CHECK(!wk_db_query(&db, &rows, NULL, "SELECT 1") && !rows.raw_);
  CHECK(!wk_db_exec(&db, &changed, &err, "x") && err.kind == WK_DB_CALL && err.statement == -1 && !*err.sql_kind);
  check_text(err.message, "call to db/main timed out", "a call that failed");
}

/* ---------------------------------------------------------- migrations */

/* The statements in hex, with commas, as a client's list. */
static wk_db with_list(char *spec) {
  static const char *list[8];
  wk_db db = {.address = "db/main", .migrations = list};
  if (strcmp(spec, "-") == 0) return db;
  for (char *s; (s = next(&spec, ","));) {
    wk_bytes sql = hold(unhex(s));
    char *text = calloc(1, sql.len + 1);
    memcpy(text, sql.ptr, sql.len);
    list[db.migration_count++] = hold(wk_bytes_of(text, sql.len)).ptr;
  }
  return db;
}
static void let_go(void) {
  while (held_count) free(held[--held_count]);
}

static void test_migrations(void) {
  char *text = vectors(SOURCE "db/migrate-vectors.txt"), *rest = text;
  int seen = 0;
  for (char *line; (line = next(&rest, "\n"));) {
    if (!*line || *line == '#') continue;
    char *whole = strdup(line), *f = line;
    const char *what = next(&f, "|");
    char got[1024] = "";
    wk_writer w = {0};
    seen++;
    if (strcmp(what, "digest") == 0) {
      wk_db db = with_list(next(&f, "|"));
      digest_of(&db, got);
    } else if (strcmp(what, "request") == 0) {
      wk_db_statement s = {.sql = next(&f, "|")};
      wk_db db = with_list(next(&f, "|"));
      wk_db_encode_request(&w, &s, 1);
      put_named(&w, &db);
    } else if (strcmp(what, "list") == 0) {
      wk_db db = with_list(next(&f, "|"));
      put_list(&w, &db);
    } else {
      wk_db_error err, unread;
      fresh(&err, &unread);
      uint64_t applied;
      if (strcmp(what, "unknown") == 0) {
        set(&err, WK_DB_CALL, 0, "", wk_str(next(&f, "|")));
        migrate_failed(&err);
        snprintf(got, sizeof got, "%s", err.message);
      } else {
        uint16_t status = (uint16_t)atoi(next(&f, "|"));
        if (decode_migrated(status, wk_str(next(&f, "|")), &applied, &err))
          snprintf(got, sizeof got, "applied %" PRIu64, applied);
        else snprintf(got, sizeof got, "error %s", err.message);
      }
    }
    if (w.ptr) snprintf(got, sizeof got, "%.*s", (int)w.len, (const char *)w.ptr);
    check_text(got, f, whole);
    free(w.ptr);
    free(whole);
    let_go();
  }
  CHECK(seen > 20);
  free(text);
}

static void test_the_database_is_migrated_first(void) {
  static const char *const list[] = {"CREATE TABLE a (x)"};
  const wk_db db = {.address = "db/main", .migrations = list, .migration_count = 1};
  const char *behind = "{\"error\":\"migrate-first\",\"message\":\"0 are applied\"}";
  const char *applied = "{\"applied\":1,\"count\":1}", *done = "{\"results\":[{\"changes\":1}]}";
  const char *failed = "{\"error\":\"migration-failed\",\"statement\":0,\"message\":\"migration 0 (from 0) failed\"}";
  const char *older = "{\"error\":\"bad-request\",\"message\":\"no\"}";
  const struct {
    struct step steps[3];
    int calls;
    const char *says;
  } all[] = {
      {{{409, behind}, {200, applied}, {200, done}}, 3, ""},
      {{{409, behind}, {200, applied}, {409, behind}}, 3, "database answered 409: 0 are applied"},
      {{{409, behind}, {409, failed}}, 2, "database answered 409: migration 0 (from 0) failed"},
      {{{409, behind}, {0, NULL}},
       2,
       "migrations: call to db/main timed out. Nothing else of this request ran, and each migration is applied once: "
       "it is safe to send again"},
      {{{400, older}},
       1,
       "database answered 400: no (a database class that is older than this client takes no migrations from it: deploy "
       "db.wasm of 0.21 or later, or leave them out of the client)"},
  };
  wk_db_error err;
  for (size_t i = 0; i < sizeof all / sizeof *all; i++) {
    fake.calls = 0;
    fake.steps = all[i].steps;
    CHECK(wk_db_exec(&db, NULL, &err, "x") == !*all[i].says);
    check_text(err.message, all[i].says, "migrated first");
    CHECK(fake.calls == all[i].calls);
    check_text(fake.path, all[i].calls == 2 ? "/wasmkeep-db/v1/migrate" : "/wasmkeep-db/v1/write", "the last call");
  }
  fake.steps = NULL;

  /* By hand, and nothing without a list. */
  uint64_t n = 7;
  fake.calls = 0;
  fake.status = 200;
  fake.answer = applied;
  CHECK(wk_db_migrate(&db, &n, NULL) && n == 1 && fake.calls == 1);
  check_text(fake.body, "{\"migrations\":[\"CREATE TABLE a (x)\"]}", "the list");
  wk_db none = wk_db_client("db/main");
  CHECK(wk_db_migrate(&none, &n, &err) && n == 0 && fake.calls == 1);
  fake.status = 409;
  fake.answer = behind;
  CHECK(!wk_db_exec(&none, NULL, &err, "x") && fake.calls == 2);
  check_text(err.message, "database answered 409: 0 are applied", "without a list");

  /* A long reason is cut between two characters, and what to do is still said. */
  wk_db_error unread;
  fresh(&err, &unread);
  for (size_t i = 0; i + 2 < sizeof err.message; i += 2) memcpy(err.message + i, "\xc3\xa9", 3);
  migrate_failed(&err);
  CHECK(strlen(err.message) >= sizeof err.message - 3 && strstr(err.message, "\xc3\xa9. Nothing else"));
  CHECK(strcmp(err.message + strlen(err.message) - 21, &"it is safe to send again"[3]) == 0);

  /* No memory for the answer: said so, and nothing leaks. */
  fake.status = 200;
  fake.answer = applied;
  for (fail_at = 1; fail_at < 3; fail_at++) {
    asked = 0;
    CHECK(!wk_db_migrate(&db, &n, &err) && err.kind == WK_DB_CALL && strstr(err.message, "no memory left"));
  }
  fail_at = 0;
}

int main(void) {
  test_wire();
  test_digits_read_back();
  test_a_long_message_is_cut_between_characters();
  test_many_rows();
  test_no_room_for_an_answer();
  test_a_parameter_over_what_a_call_carries();
  test_client();
  test_migrations();
  test_the_database_is_migrated_first();
  if (failures) {
    fprintf(stderr, "%d of %d checks failed\n", failures, checks);
    return 1;
  }
  printf("ok: %d database checks passed\n", checks);
  return 0;
}

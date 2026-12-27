/* Native tests of the connectors' client (wasmkeep_connect.c), with the
 * generated actor.h and a fake host: parameters, values, rows and errors
 * against the vectors every SDK reads (crates/wasmkeep-sdk/src/pg), and what a
 * transaction does to the host's. run-http.sh builds and runs it. */
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../wasmkeep_connect.c"

#define VECTORS "../../../crates/wasmkeep-sdk/src/"

static int checks, faults;
static void check(bool ok, const char *line, const char *what) {
  checks++;
  if (ok) return;
  faults++;
  fprintf(stderr, "%s: %s\n", line, what);
}

/* ---------------------------------------------------------- the host */

static char kind_said[32], text_said[512];
void wk_set_error_(const char *kind, const char *message) {
  snprintf(kind_said, sizeof kind_said, "%s", kind);
  snprintf(text_said, sizeof text_said, "%s", message);
}

/* What the next call answers, and what it was asked. */
static wasmkeep_connect_postgres_error_t *answer_error;
static wasmkeep_connect_postgres_rows_t answer_rows;
static wasmkeep_connect_postgres_value_t asked;
static size_t asked_count;
static int commits, drops, frees;

void wasmkeep_connect_postgres_error_free(wasmkeep_connect_postgres_error_t *e) {
  (void)e;
  frees++;
}
void wasmkeep_connect_postgres_rows_free(wasmkeep_connect_postgres_rows_t *r) {
  (void)r;
  frees++;
}

static bool answered(wasmkeep_connect_postgres_error_t *err) {
  if (answer_error) *err = *answer_error;
  return !answer_error;
}

bool wasmkeep_connect_postgres_query(actor_string_t *b, actor_string_t *sql, wasmkeep_connect_postgres_list_value_t *params,
                                     wasmkeep_connect_postgres_options_t *o, wasmkeep_connect_postgres_rows_t *ret,
                                     wasmkeep_connect_postgres_error_t *err) {
  (void)b, (void)sql, (void)o;
  asked_count = params->len;
  if (params->len) asked = params->ptr[0];
  *ret = answer_rows;
  return answered(err);
}
bool wasmkeep_connect_postgres_exec(actor_string_t *b, actor_string_t *sql, wasmkeep_connect_postgres_list_value_t *params,
                                    wasmkeep_connect_postgres_options_t *o, uint64_t *ret,
                                    wasmkeep_connect_postgres_error_t *err) {
  (void)b, (void)sql, (void)params;
  *ret = o->timeout_ms.is_some ? o->timeout_ms.val : 0;
  return answered(err);
}
bool wasmkeep_connect_postgres_batch(actor_string_t *b, wasmkeep_connect_postgres_list_statement_t *list,
                                     wasmkeep_connect_postgres_options_t *o, wasmkeep_connect_postgres_list_outcome_t *ret,
                                     wasmkeep_connect_postgres_error_t *err) {
  (void)b, (void)o;
  ret->len = list->len;
  ret->ptr = answer_error || !list->len ? NULL : calloc(list->len, sizeof *ret->ptr);
  for (size_t i = 0; ret->ptr && i < list->len; i++) {
    ret->ptr[i].tag = list->ptr[i].rows ? WASMKEEP_CONNECT_POSTGRES_OUTCOME_ROWS : WASMKEEP_CONNECT_POSTGRES_OUTCOME_CHANGED;
    if (!list->ptr[i].rows) ret->ptr[i].val.changed = list->ptr[i].params.len;
  }
  return answered(err);
}
bool wasmkeep_connect_postgres_transactions_begin(actor_string_t *b, wasmkeep_connect_postgres_options_t *o,
                                                  wasmkeep_connect_postgres_transactions_own_transaction_t *ret,
                                                  wasmkeep_connect_postgres_error_t *err) {
  (void)b, (void)o;
  ret->__handle = 7;
  return answered(err);
}
wasmkeep_connect_postgres_transactions_borrow_transaction_t wasmkeep_connect_postgres_transactions_borrow_transaction(
    wasmkeep_connect_postgres_transactions_own_transaction_t h) {
  return (wasmkeep_connect_postgres_transactions_borrow_transaction_t){h.__handle};
}
bool wasmkeep_connect_postgres_transactions_method_transaction_query(
    wasmkeep_connect_postgres_transactions_borrow_transaction_t self, actor_string_t *sql,
    wasmkeep_connect_postgres_transactions_list_value_t *params, wasmkeep_connect_postgres_options_t *o,
    wasmkeep_connect_postgres_rows_t *ret, wasmkeep_connect_postgres_error_t *err) {
  (void)self, (void)sql, (void)params, (void)o;
  *ret = answer_rows;
  return answered(err);
}
bool wasmkeep_connect_postgres_transactions_method_transaction_exec(
    wasmkeep_connect_postgres_transactions_borrow_transaction_t self, actor_string_t *sql,
    wasmkeep_connect_postgres_transactions_list_value_t *params, wasmkeep_connect_postgres_options_t *o, uint64_t *ret,
    wasmkeep_connect_postgres_error_t *err) {
  (void)self, (void)sql, (void)params, (void)o;
  *ret = 1;
  return answered(err);
}
bool wasmkeep_connect_postgres_transactions_method_transaction_commit(
    wasmkeep_connect_postgres_transactions_borrow_transaction_t self, wasmkeep_connect_postgres_error_t *err) {
  commits += self.__handle == 7;
  return answered(err);
}
bool wasmkeep_connect_postgres_transactions_method_transaction_rollback(
    wasmkeep_connect_postgres_transactions_borrow_transaction_t self, wasmkeep_connect_postgres_error_t *err) {
  (void)self;
  return answered(err);
}
void wasmkeep_connect_postgres_transactions_transaction_drop_own(wasmkeep_connect_postgres_transactions_own_transaction_t h) {
  drops += h.__handle == 7;
}

/* -------------------------------------------------------- the vectors */

/* Splits `s` in place at `by`: how many parts. */
static size_t split(char *s, char by, char **out, size_t max) {
  size_t n = 0;
  out[n++] = s;
  for (; *s; s++)
    if (*s == by && n < max) *s = 0, out[n++] = s + 1;
  return n;
}

static size_t unhex(char *s) {
  size_t n = strlen(s) / 2;
  for (size_t i = 0; i < n; i++) {
    char two[3] = {s[2 * i], s[2 * i + 1], 0};
    s[i] = (char)strtoul(two, NULL, 16);
  }
  return n;
}

/* A value as the vectors write it (its case, a space, its payload), or as C
 * writes the parameter. Changes `s`. */
static wk_pg_value value(char *s) {
  char *rest = strchr(s, ' ');
  if (rest) *rest++ = 0;
  else rest = s + strlen(s);
#define IS(name) (strcmp(s, name) == 0)
  if (IS("null") || IS("none")) return wk_pg_null();
  if (IS("boolean") || IS("bool")) return wk_pg_boolean(strcmp(rest, "true") == 0);
  if (IS("int16")) return wk_pg_int16((int16_t)strtoll(rest, NULL, 10));
  if (IS("int32")) return wk_pg_int32((int32_t)strtoll(rest, NULL, 10));
  if (IS("int64") || IS("int") || IS("big")) return wk_pg_int64(strtoll(rest, NULL, 10));
  if (IS("float32")) return wk_pg_float32(strtof(rest, NULL));
  if (IS("float64") || IS("float")) return wk_pg_float64(strtod(rest, NULL));
  if (IS("text")) return wk_pg_text(rest);
  if (IS("bytea") || IS("bytes")) {
    size_t n = unhex(rest);
    return wk_pg_bytea(rest, n);
  }
  if (IS("numeric")) return wk_pg_numeric(rest);
  if (IS("uuid")) return wk_pg_uuid(rest);
  if (IS("json")) return wk_pg_json(rest);
  if (IS("date")) return wk_pg_date(rest);
  if (IS("time")) return wk_pg_time(rest);
  if (IS("timestamp")) return wk_pg_timestamp(rest);
  if (IS("timestamptz")) return wk_pg_timestamptz(strtoll(rest, NULL, 10));
  if (IS("other")) {
    char *text = strchr(rest, ' ');
    wk_pg_value v = wk_pg_bytes_(WK_PG_OTHER, text + 1, strlen(text + 1));
    v.type_oid = (uint32_t)strtoul(rest, NULL, 10);
    return v;
  }
#undef IS
  fprintf(stderr, "no such value: %s\n", s);
  exit(1);
}

static bool is_text(wk_pg_type t) { return t >= WK_PG_TEXT && t != WK_PG_TIMESTAMPTZ; }

static bool same(wk_pg_value a, wk_pg_value b) {
  if (a.type != b.type || a.type_oid != b.type_oid) return false;
  if (is_text(a.type)) return a.as.text.len == b.as.text.len && memcmp(a.as.text.ptr, b.as.text.ptr, a.as.text.len) == 0;
  if (a.type == WK_PG_FLOAT32 || a.type == WK_PG_FLOAT64)
    return a.as.real == b.as.real || (isnan(a.as.real) && isnan(b.as.real));
  if (a.type == WK_PG_BOOLEAN) return a.as.boolean == b.as.boolean;
  return a.as.integer == b.as.integer;
}

/* Runs `each` on every line of the vectors that is not a comment. */
static void lines(const char *file, void (*each)(char *line, const char *whole)) {
  char path[256], line[1024], whole[1024];
  snprintf(path, sizeof path, VECTORS "%s", file);
  FILE *f = fopen(path, "r");
  if (!f) {
    perror(path);
    exit(1);
  }
  int seen = 0;
  while (fgets(line, sizeof line, f)) {
    line[strcspn(line, "\n")] = 0;
    if (!line[0] || line[0] == '#') continue;
    memcpy(whole, line, sizeof whole);
    each(line, whole);
    seen++;
  }
  fclose(f);
  check(seen >= 6, path, "too few lines");
}

static void one_param(char *line, const char *whole) {
  char *p[2];
  split(line, '|', p, 2);
  wk_pg_value given = value(p[0]), want = value(p[1]);
  wk_pg_rows rows;
  check(wk_pg_query(&rows, "main", "SELECT $1", given), whole, "failed");
  check(asked_count == 1 && same(from_host(&asked), want), whole, "another value");
  wk_pg_rows_free(&rows);
}

static void one_value(char *line, const char *whole) {
  char *p[3];
  split(line, '|', p, 3);
  wk_pg_value v = value(p[0]);
  wasmkeep_connect_postgres_value_t host = to_host(&v);
  v = from_host(&host);
  bool ok = false;
  if (strcmp(p[1], "null") == 0) ok = v.type == WK_PG_NULL;
  if (strcmp(p[1], "bool") == 0) ok = v.type == WK_PG_BOOLEAN && v.as.boolean == (strcmp(p[2], "true") == 0);
  if (strcmp(p[1], "int") == 0) ok = v.as.integer == strtoll(p[2], NULL, 10);
  if (strcmp(p[1], "float") == 0) {
    double want = strtod(p[2], NULL);
    ok = v.as.real == want || (isnan(v.as.real) && isnan(want));
  }
  if (strcmp(p[1], "text") == 0)
    ok = is_text(v.type) && v.as.text.len == strlen(p[2]) && memcmp(v.as.text.ptr, p[2], v.as.text.len) == 0;
  if (strcmp(p[1], "bytes") == 0) {
    size_t n = unhex(p[2]);
    ok = v.type == WK_PG_BYTEA && v.as.text.len == n && memcmp(v.as.text.ptr, p[2], n) == 0;
  }
  check(ok, whole, "read as another");
}

static void one_rows(char *line, const char *whole) {
  char *p[5], *part[8], *cells[8], *two[2];
  split(line, '|', p, 5);
  wasmkeep_connect_postgres_column_t columns[8];
  wasmkeep_connect_postgres_value_t values[8][8];
  wasmkeep_connect_postgres_list_value_t rows[8];
  size_t n = split(p[0], ',', part, 8);
  for (size_t i = 0; i < n; i++) {
    split(part[i], ':', two, 2);
    columns[i].name = str(two[0]);
    columns[i].type_oid = (uint32_t)strtoul(two[1], NULL, 10);
  }
  size_t count = split(p[1], '/', part, 8);
  for (size_t r = 0; r < count; r++) {
    rows[r].len = split(part[r], ';', cells, 8);
    rows[r].ptr = values[r];
    for (size_t i = 0; i < rows[r].len; i++) {
      wk_pg_value v = value(cells[i]);
      values[r][i] = to_host(&v);
    }
  }
  answer_rows.columns.ptr = columns;
  answer_rows.columns.len = n;
  answer_rows.values.ptr = rows;
  answer_rows.values.len = count;
  wk_pg_rows got;
  check(wk_pg_query(&got, "main", "SELECT"), whole, "failed");
  check(asked_count == 0 && got.count == count && got.columns == n, whole, "another shape");
  long column = wk_pg_column(&got, p[3]);
  size_t row = strtoul(p[2], NULL, 10);
  if (strcmp(p[4], "-") == 0) {
    check(column < 0 || (row >= count && wk_pg_get(&got, row, (size_t)column).type == WK_PG_NULL), whole, "found");
  } else {
    check(column >= 0 && same(wk_pg_get(&got, row, (size_t)column), value(p[4])), whole, "another value");
    check(wk_pg_column_type(&got, (size_t)column) == columns[column].type_oid, whole, "another type");
  }
  wk_pg_rows_free(&got);
  memset(&answer_rows, 0, sizeof answer_rows);
}

static void one_error(char *line, const char *whole) {
  char *p[10];
  split(line, '|', p, 10);
  wasmkeep_connect_postgres_error_t e;
  memset(&e, 0, sizeof e);
  if (strcmp(p[1], "sql") == 0) {
    e.tag = WASMKEEP_CONNECT_POSTGRES_ERROR_SQL;
    e.val.sql.sqlstate = str(p[3]);
    e.val.sql.message = str(p[2]);
    e.val.sql.statement.is_some = strcmp(p[4], "-") != 0;
    e.val.sql.statement.val = (uint32_t)strtoul(p[4], NULL, 10);
  } else {
    static const char *const kinds[] = {"not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large"};
    e.tag = WASMKEEP_CONNECT_POSTGRES_ERROR_CONNECT;
    while (strcmp(kinds[e.val.connect.tag], p[1]) != 0) e.val.connect.tag++;
    /* The three texts share the union's place. */
    e.val.connect.val.unavailable = str(p[2]);
  }
  answer_error = &e;
  int before = frees;
  wk_pg_rows rows;
  if (strcmp(p[0], "query") == 0) check(!wk_pg_query(&rows, "main", "x"), whole, "worked");
  if (strcmp(p[0], "exec") == 0) check(wk_pg_exec("main", "x") == -1, whole, "worked");
  if (strcmp(p[0], "batch") == 0) check(!wk_pg_batch("main", NULL, 0, 0, NULL), whole, "worked");
  if (strcmp(p[0], "transaction") == 0) {
    wk_pg_transaction tx = {7, true};
    check(wk_pg_tx_exec(&tx, "x") == -1, whole, "worked");
  }
  answer_error = NULL;
  wk_pg_error last_one = wk_pg_last_error();
  check(frees == before + 1, whole, "the error was not freed once");
  check(strcmp(kind_said, p[6]) == 0, whole, kind_said);
  check(strcmp(text_said, p[9]) == 0, whole, text_said);
  check(last_one.unknown_outcome == (strcmp(p[7], "yes") == 0), whole, "unknown outcome");
  check(last_one.safe_to_retry == (strcmp(p[8], "yes") == 0), whole, "safe to retry");
  check(strcmp(last_one.sqlstate, strcmp(p[3], "-") == 0 ? "" : p[3]) == 0, whole, last_one.sqlstate);
  check(last_one.statement == (strcmp(p[4], "-") == 0 ? -1 : atoi(p[4])), whole, "statement");
}

static void calls(void) {
  check(wk_pg_exec_v("main", "x", NULL, 0, 250) == 250, "timeout", "not passed");
  check(wk_pg_exec("main", "x") == 0, "timeout", "not the default");
  wk_pg_value two[] = {wk_pg_int32(1), wk_pg_text("a")};
  wk_pg_statement statements[] = {{.sql = "INSERT", .params = two, .param_count = 2}, {.sql = "SELECT", .rows = true}};
  wk_pg_outcome out[2];
  check(wk_pg_batch("main", statements, 2, 0, out), "batch", "failed");
  check(!out[0].has_rows && out[0].changed == 2 && out[1].has_rows && out[1].rows.count == 0, "batch", "outcomes");
  wk_pg_outcomes_free(out, 2);
}

static void transactions(void) {
  wk_pg_transaction tx;
  wk_pg_rows rows;
  check(wk_pg_begin("main", 0, &tx), "transaction", "not begun");
  check(wk_pg_tx_exec(&tx, "x", wk_pg_int64(1)) == 1, "transaction", "exec");
  check(wk_pg_tx_query(&tx, &rows, "x"), "transaction", "query");
  wk_pg_rows_free(&rows);
  check(wk_pg_commit(&tx) && commits == 1 && drops == 1, "transaction", "not let go once committed");
  check(!wk_pg_commit(&tx) && wk_pg_tx_exec(&tx, "x") == -1 && !wk_pg_tx_query(&tx, &rows, "x"), "transaction", "open");
  check(strcmp(text_said, "not allowed: the transaction is closed") == 0, "transaction", text_said);
  wk_pg_close(&tx);
  check(commits == 1 && drops == 1, "transaction", "let go twice");
  check(wk_pg_begin("main", 0, &tx), "transaction", "not begun again");
  wk_pg_close(&tx);
  check(commits == 1 && drops == 2, "transaction", "not dropped");
}

void wasmkeep_connect_s3_error_free(wasmkeep_connect_s3_error_t *e) {
  (void)e;
  frees++;
}

bool wasmkeep_connect_s3_get(actor_string_t *b, actor_string_t *key, wasmkeep_connect_s3_get_options_t *o,
                             wasmkeep_connect_s3_option_object_t *out, wasmkeep_connect_s3_error_t *err) {
  (void)b;
  if (key->len == 0) {
    err->tag = WASMKEEP_CONNECT_S3_ERROR_CONNECT;
    err->val.connect.tag = WASMKEEP_CONNECT_TYPES_CONNECT_ERROR_UNAVAILABLE;
    err->val.connect.val.unavailable = str("down");
    return false;
  }
  check(o->range.is_some && o->range.val.offset == 1 && o->range.val.length == 2, "get", "range");
  *out = (wasmkeep_connect_s3_option_object_t){.is_some = true};
  out->val.info.size = 3;
  out->val.info.etag = s3_string(strdup("\"v\""));
  out->val.body = (actor_list_u8_t){(uint8_t *)strdup("bc"), 2};
  return true;
}

bool wasmkeep_connect_s3_put(actor_string_t *b, actor_string_t *key, actor_list_u8_t *body,
                             wasmkeep_connect_s3_put_options_t *o, actor_option_string_t *out,
                             wasmkeep_connect_s3_error_t *err) {
  (void)b, (void)key, (void)out;
  check(body->len == 3 && o->if_match.is_some && o->if_match.val.len == 3, "put", "condition");
  err->tag = WASMKEEP_CONNECT_S3_ERROR_CONNECT;
  err->val.connect.tag = WASMKEEP_CONNECT_TYPES_CONNECT_ERROR_UNKNOWN_OUTCOME;
  err->val.connect.val.unknown_outcome = str("lost");
  return false;
}

bool wasmkeep_connect_s3_delete(actor_string_t *b, actor_string_t *key, wasmkeep_connect_s3_options_t *o,
                                wasmkeep_connect_s3_error_t *err) {
  (void)b, (void)key, (void)o;
  err->tag = WASMKEEP_CONNECT_S3_ERROR_BUCKET;
  err->val.bucket.status = 403;
  err->val.bucket.code = str("AccessDenied");
  return false;
}

static void objects(void) {
  wk_s3_object o;
  wk_s3_range range = {1, 2};
  int before = frees;
  check(wk_s3_get(&o, "main", "key", &range, 0), "get", "failed");
  check(o.found && o.size == 3 && o.body.len == 2 && !memcmp(o.body.ptr, "bc", 2), "get", "body");
  check(o.etag.len == 3 && !memcmp(o.etag.ptr, "\"v\"", 3), "get", "etag");
  wk_s3_object_free(&o);
  check(!o.found && !o.body.ptr && !o.etag.ptr, "get", "not cleared");
  check(!wk_s3_get(&o, "main", "", NULL, 0) && wk_s3_last_error().safe_to_retry, "get", "retry");
  wk_s3_put_options opts = {.if_match = "\"v\""};
  wk_bytes tag;
  check(!wk_s3_put(&tag, "main", "key", "abc", 3, &opts), "put", "expected an error");
  check(wk_s3_last_error().unknown_outcome && !wk_s3_last_error().safe_to_retry, "put", "retry");
  check(!wk_s3_delete("main", "key", 0), "delete", "expected a refusal");
  wk_s3_error e = wk_s3_last_error();
  check(e.status == 403 && !strcmp(e.code, "AccessDenied") && !e.unknown_outcome, "delete", "bucket error");
  check(frees == before + 3, "s3", "wrong number of errors freed");
}

int main(void) {
  objects();
  lines("pg/param-vectors.txt", one_param);
  lines("pg/value-vectors.txt", one_value);
  lines("pg/rows-vectors.txt", one_rows);
  lines("pg/error-vectors.txt", one_error);
  calls();
  transactions();
  if (faults) return fprintf(stderr, "%d of %d connector checks failed\n", faults, checks), 1;
  printf("ok: %d connector checks passed\n", checks);
  return 0;
}

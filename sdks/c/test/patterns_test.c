/* Native tests of the C SDK's scaling patterns' callers (wasmkeep_patterns.c)
 * against the shared vectors, the specification of every SDK
 * (conformance/patterns/README.md): the directory's points, the aggregation
 * tree's wire, errors, retry and routes, and the sharded map's wire, errors,
 * hint, retry budget, shape, check report and repair plan. The vector files
 * are read where the Rust SDK keeps them (crates/wasmkeep-sdk/src), as the
 * Go and Python SDKs' tests read them. The clients run against a fake
 * actors.call and a fake clock. Run with sdks/c/test/run.sh. */
#define _POSIX_C_SOURCE 200809L
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <strings.h>

#include "wasmkeep_wire.h"

static int failures, checks;

#define CHECK(cond)                                                                \
  do {                                                                             \
    checks++;                                                                      \
    if (!(cond)) {                                                                 \
      failures++;                                                                  \
      fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #cond);     \
    }                                                                              \
  } while (0)

#define CHECK_LINE(cond, line)                                                     \
  do {                                                                             \
    checks++;                                                                      \
    if (!(cond)) {                                                                 \
      failures++;                                                                  \
      fprintf(stderr, "%s:%d: %s: check failed: %s\n", __FILE__, __LINE__, (line), #cond); \
    }                                                                              \
  } while (0)

#define CHECK_STR(got, want, line)                                                 \
  do {                                                                             \
    checks++;                                                                      \
    const char *g_ = (got), *w_ = (want);                                          \
    if (strcmp(g_, w_) != 0) {                                                     \
      failures++;                                                                  \
      fprintf(stderr, "%s:%d: %s\n  got  \"%s\"\n  want \"%s\"\n", __FILE__, __LINE__, (line), g_, w_); \
    }                                                                              \
  } while (0)

/* ------------------------------------------------------------- vectors */

#ifndef VECTORS
#define VECTORS "../../../crates/wasmkeep-sdk/src/"
#endif

/* The lines of a vector file that are neither comments nor empty: one
 * malloc'd buffer, the lines NUL-terminated in it. */
typedef struct lines {
  char *buf;
  char **at;
  size_t count;
} lines;

static lines vectors(const char *name) {
  char path[512];
  snprintf(path, sizeof path, "%s%s", VECTORS, name);
  FILE *f = fopen(path, "rb");
  if (!f) {
    fprintf(stderr, "cannot read %s\n", path);
    exit(2);
  }
  fseek(f, 0, SEEK_END);
  long n = ftell(f);
  fseek(f, 0, SEEK_SET);
  lines out = {malloc((size_t)n + 1), NULL, 0};
  if (fread(out.buf, 1, (size_t)n, f) != (size_t)n) exit(2);
  fclose(f);
  out.buf[n] = 0;
  out.at = malloc(sizeof(char *) * ((size_t)n + 1));
  for (char *p = out.buf; *p;) {
    char *end = strchr(p, '\n');
    if (end) *end = 0;
    if (*p && *p != '#') out.at[out.count++] = p;
    if (!end) break;
    p = end + 1;
  }
  if (out.count == 0) {
    fprintf(stderr, "no vectors in %s\n", path);
    exit(2);
  }
  return out;
}

static void lines_free(lines *l) {
  free(l->buf);
  free(l->at);
}

/* Splits a copy of s at sep into at most max fields (the copy is *own;
 * free it). */
static size_t split(const char *s, char sep, char **out, size_t max, char **own) {
  char *c = strdup(s);
  *own = c;
  size_t n = 0;
  out[n++] = c;
  for (char *p = c; *p && n < max; p++)
    if (*p == sep) {
      *p = 0;
      out[n++] = p + 1;
    }
  return n;
}

static uint64_t hx(const char *s) { return strtoull(s, NULL, 16); }
static uint64_t dec(const char *s) { return strtoull(s, NULL, 10); }

/* Hex into a malloc'd buffer (*len bytes). */
static uint8_t *unhex(const char *s, size_t *len) {
  size_t n = strlen(s) / 2;
  uint8_t *out = malloc(n + 1);
  for (size_t i = 0; i < n; i++) {
    unsigned v;
    sscanf(s + 2 * i, "%2x", &v);
    out[i] = (uint8_t)v;
  }
  *len = n;
  return out;
}

static const char *hex_of(const void *p, size_t len) {
  static char buf[8192];
  if (len > 4000) len = 4000;
  return wk_hex(buf, p, len);
}

/* Appends to a fixed text buffer. */
static void cat(char *out, size_t size, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static void cat(char *out, size_t size, const char *fmt, ...) {
  size_t at = strlen(out);
  va_list a;
  va_start(a, fmt);
  vsnprintf(out + at, size - at, fmt, a);
  va_end(a);
}

/* --------------------------------------------------------- the fakes */

typedef struct reply {
  bool fail;
  const char *fail_kind, *fail_message;
  uint16_t status;
  wk_writer body;
  wk_header headers[4];
  size_t header_count;
} reply;

typedef struct call_seen {
  char address[WK_SHARD_ADDRESS_LEN], method[16], path[512], headers[512];
  wk_bytes body;
} call_seen;

/* The calls in order (up to 64), and the function that answers each. */
static struct {
  call_seen calls[64];
  int count;
  void (*answer)(int index, const call_seen *call, reply *out);
  void *ctx;
} fake;

static void fake_reset(void (*answer)(int, const call_seen *, reply *), void *ctx) {
  for (int i = 0; i < fake.count && i < 64; i++) free((void *)fake.calls[i].body.ptr);
  memset(&fake, 0, sizeof fake);
  fake.answer = answer;
  fake.ctx = ctx;
}

/* The most calls of one batch. */
static size_t many_most;

static const char *error_message = "", *error_kind = "";
const char *wk_error(void) { return error_message; }
const char *wk_error_kind(void) { return error_kind; }
int64_t wk_now_ms(void) { return 1000; }

typedef struct raw_response {
  wk_writer body;
  wk_header headers[4];
  size_t header_count;
} raw_response;

bool wk_call_with_headers(const char *address, const char *method, const char *path, const wk_header *headers,
                          size_t count, const void *body, size_t body_len, wk_call_response *out) {
  memset(out, 0, sizeof *out);
  int index = fake.count++;
  call_seen scratch, *c = index < 64 ? &fake.calls[index] : &scratch;
  memset(c, 0, sizeof *c);
  snprintf(c->address, sizeof c->address, "%s", address);
  snprintf(c->method, sizeof c->method, "%s", method);
  snprintf(c->path, sizeof c->path, "%s", path);
  for (size_t i = 0; i < count; i++) cat(c->headers, sizeof c->headers, "%s: %s\n", headers[i].name, headers[i].value);
  c->body = wk_bytes_dup(body ? body : "", body ? body_len : 0);
  reply r;
  memset(&r, 0, sizeof r);
  r.status = 200;
  fake.answer(index, c, &r);
  if (index >= 64) free((void *)c->body.ptr);
  if (r.fail) {
    free(r.body.ptr);
    error_kind = r.fail_kind;
    error_message = r.fail_message ? r.fail_message : "";
    return false;
  }
  raw_response *raw = calloc(1, sizeof *raw);
  raw->body = r.body;
  memcpy(raw->headers, r.headers, sizeof r.headers);
  raw->header_count = r.header_count;
  out->status = r.status;
  out->body.ptr = raw->body.ptr ? (const char *)raw->body.ptr : "";
  out->body.len = raw->body.len;
  out->raw_ = raw;
  return true;
}

/* Each entry through the fake, one after the other. */
void wk_call_many(const wk_call_entry *calls, size_t count, wk_call_result *out) {
  many_most = count > many_most ? count : many_most;
  memset(out, 0, count * sizeof *out);
  for (size_t i = 0; i < count; i++) {
    const wk_call_entry *c = &calls[i];
    out[i].ok = wk_call_with_headers(c->address, c->method ? c->method : "GET", c->path ? c->path : "/", c->headers,
                                     c->header_count, c->body, c->body_len, &out[i].response);
    if (out[i].ok) continue;
    out[i].error_kind = error_kind;
    out[i].error = strdup(error_message);
  }
}

void wk_call_result_free(wk_call_result *r) {
  wk_call_response_free(&r->response);
  free((char *)r->error);
  memset(r, 0, sizeof *r);
}

void wk_call_response_free(wk_call_response *r) {
  raw_response *raw = r->raw_;
  if (raw) free(raw->body.ptr);
  free(raw);
  memset(r, 0, sizeof *r);
}

size_t wk_call_response_header_count(const wk_call_response *r) {
  const raw_response *raw = r->raw_;
  return raw ? raw->header_count : 0;
}

bool wk_call_response_header(const wk_call_response *r, size_t i, wk_bytes *name, wk_bytes *value) {
  const raw_response *raw = r->raw_;
  if (!raw || i >= raw->header_count) return false;
  *name = wk_str(raw->headers[i].name);
  *value = wk_str(raw->headers[i].value);
  return true;
}

/* wasmkeep_kv.c's delivery handler links against these; unused here. */
const char *wk_request_header(wk_request *req, const char *name) {
  (void)req, (void)name;
  return NULL;
}
wk_bytes wk_request_body(wk_request *req) {
  (void)req;
  return wk_bytes_of(NULL, 0);
}
wk_response wk_reply_static(uint16_t status, const char *content_type, const void *body, size_t len) {
  (void)content_type, (void)body, (void)len;
  wk_response r;
  memset(&r, 0, sizeof r);
  r.status = status;
  return r;
}
wk_response wk_reply_copy(uint16_t status, const char *content_type, const void *body, size_t len) {
  return wk_reply_static(status, content_type, body, len);
}

/* Appends raw bytes to a reply's body. */
static void raw_body(reply *r, const void *p, size_t len) {
  for (size_t i = 0; i < len; i++) {
    if (r->body.len == r->body.cap) wk_write_u64(&r->body, 0), r->body.len -= 8;
    r->body.ptr[r->body.len++] = ((const uint8_t *)p)[i];
  }
}
static void text_body(reply *r, const char *text) { raw_body(r, text, strlen(text)); }

/* -------------------------------------------------------- a fake map */

/* A map built in a test: entries in a static array, strings borrowed. */
typedef struct test_map {
  wk_directory_entry entries[80];
  char targets[80][64];
  wk_directory_map map;
} test_map;

/* "lo:target;..." in lo order (lo hex), each entry up to the next lo; the
 * last unbounded. `prefix` before each target. */
static void map_of(test_map *t, const char *spec, char sep, const char *prefix, uint64_t version) {
  memset(t, 0, sizeof *t);
  char *f[80], *own;
  size_t n = split(spec, sep, f, 80, &own);
  for (size_t i = 0; i < n; i++) {
    char *colon = strchr(f[i], ':');
    *colon = 0;
    snprintf(t->targets[i], sizeof t->targets[i], "%s%s", prefix, colon + 1);
    t->entries[i].lo = hx(f[i]);
    t->entries[i].target = t->targets[i];
    t->entries[i].version = version;
    if (i > 0) t->entries[i - 1].hi = t->entries[i].lo;
  }
  t->entries[n - 1].unbounded = true;
  free(own);
  t->map.version = version;
  t->map.entries = t->entries;
  t->map.count = n;
}

/* A span "lo-hi" (hex, "max"). */
static wk_shard_span span_of(const char *s) {
  wk_shard_span sp = {0, 0, false};
  char *dash = strchr(s, '-');
  sp.lo = strtoull(s, NULL, 16);
  if (strcmp(dash + 1, "max") == 0) sp.unbounded = true;
  else sp.hi = hx(dash + 1);
  return sp;
}

/* "lo-hi:shard,..." (the report vectors' map), prefix "kv/m.". */
static void map_of_spans(test_map *t, const char *spec, uint64_t version) {
  memset(t, 0, sizeof *t);
  char *f[80], *own;
  size_t n = split(spec, ',', f, 80, &own);
  for (size_t i = 0; i < n; i++) {
    char *colon = strchr(f[i], ':');
    *colon = 0;
    wk_shard_span sp = span_of(f[i]);
    snprintf(t->targets[i], sizeof t->targets[i], "kv/m.%s", colon + 1);
    t->entries[i] = (wk_directory_entry){sp.lo, sp.hi, sp.unbounded, t->targets[i], version, {"", 0}};
  }
  free(own);
  t->map.version = version;
  t->map.entries = t->entries;
  t->map.count = n;
}

/* --------------------------------------------------------- directory */

static void test_point_vectors(void) {
  lines v = vectors("directory/point-vectors.txt");
  for (size_t i = 0; i < v.count; i++) {
    char *f[2], *own;
    split(v.at[i], ' ', f, 2, &own);
    size_t len;
    uint8_t *key = unhex(f[0], &len);
    CHECK_LINE(wk_directory_point(wk_bytes_of(key, len)) == hx(f[1]), v.at[i]);
    free(key);
    free(own);
  }
  lines_free(&v);
}

static void three_entries(test_map *t) {
  map_of(t, "0:kv/m.0;4000000000000000:kv/m.2;8000000000000000:kv/m.1", ';', "", 3);
  t->entries[0].version = 2;
  t->entries[2].version = 2;
  t->entries[2].meta = wk_bytes_of("\x01", 1);
}

static void test_directory_map(void) {
  test_map t;
  three_entries(&t);
  const uint64_t points[] = {0, (1ull << 62) - 1, 1ull << 62, 1ull << 63, UINT64_MAX};
  const char *want[] = {"kv/m.0", "kv/m.0", "kv/m.2", "kv/m.1", "kv/m.1"};
  for (int i = 0; i < 5; i++) {
    const wk_directory_entry *e = wk_directory_map_lookup(&t.map, points[i]);
    CHECK(e && strcmp(e->target, want[i]) == 0);
  }
  wk_writer w = {0};
  wk_directory_encode_map(&w, &t.map);
  wk_directory_map back;
  CHECK(wk_directory_decode_map(w.ptr, w.len, &back));
  CHECK(back.count == 3 && back.version == 3 && strcmp(back.entries[2].target, "kv/m.1") == 0 &&
        back.entries[2].unbounded && back.entries[2].meta.len == 1);
  wk_directory_map copy = wk_directory_map_copy(&back);
  wk_directory_map_free(&back);
  CHECK(copy.count == 3 && strcmp(copy.entries[1].target, "kv/m.2") == 0);
  wk_directory_map_free(&copy);
  /* A trailing byte, a cut-off body, a hole: not a map. */
  wk_write_u64(&w, 0);
  CHECK(!wk_directory_decode_map(w.ptr, w.len - 7, &back));
  CHECK(!wk_directory_decode_map(w.ptr, 20, &back));
  free(w.ptr);
  t.entries[1].lo++;
  w = (wk_writer){0};
  wk_directory_encode_map(&w, &t.map);
  CHECK(!wk_directory_decode_map(w.ptr, w.len, &back));
  free(w.ptr);
}

static void directory_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  test_map t;
  three_entries(&t);
  if (strcmp(c->path, WK_DIRECTORY_PREFIX "entries") == 0) {
    wk_directory_encode_map(&r->body, &t.map);
  } else if (strcmp(c->path, WK_DIRECTORY_PREFIX "lookup") == 0) {
    wk_writer w = {0};
    wk_directory_map one = {3, &t.entries[2], 1, NULL};
    wk_directory_encode_map(&w, &one);
    /* The version, then the entry: the map's count left out. */
    wk_write_u64(&r->body, 3);
    wk_writer rest = {0};
    for (size_t i = 16; i < w.len; i++) {
      if (rest.len == rest.cap) wk_write_u64(&rest, 0), rest.len -= 8;
      rest.ptr[rest.len++] = w.ptr[i];
    }
    for (size_t i = 0; i < rest.len; i++) {
      if (r->body.len == r->body.cap) wk_write_u64(&r->body, 0), r->body.len -= 8;
      r->body.ptr[r->body.len++] = rest.ptr[i];
    }
    free(w.ptr);
    free(rest.ptr);
  } else {
    r->status = 409;
    wk_write_u64(&r->body, 9);
  }
}

static void test_directory_client(void) {
  fake_reset(directory_answer, NULL);
  wk_directory d = wk_directory_client("directory/shard:m");
  wk_directory_map m;
  wk_directory_error err;
  CHECK(wk_directory_entries(&d, &m, &err) && m.count == 3);
  wk_directory_map_free(&m);
  CHECK_STR(fake.calls[0].address, "directory/shard:m", "entries");
  CHECK_STR(fake.calls[0].path, "/wasmkeep-directory/v1/entries", "entries");
  CHECK_STR(fake.calls[0].method, "POST", "entries");
  CHECK(wk_directory_lookup(&d, 1ull << 63, &m, &err) && m.version == 3 && m.count == 1 &&
        strcmp(m.entries[0].target, "kv/m.1") == 0);
  CHECK_STR(hex_of(fake.calls[1].body.ptr, fake.calls[1].body.len), "8000000000000000", "lookup");
  wk_directory_map_free(&m);
  fake_reset(NULL, NULL);
}

static void conflict_answer(int index, const call_seen *c, reply *r) {
  (void)index, (void)c;
  r->status = 409;
  wk_write_u64(&r->body, 9);
}

static void test_directory_refusal(void) {
  fake_reset(conflict_answer, NULL);
  wk_directory d = wk_directory_client("directory/shard:m");
  wk_directory_map m;
  wk_directory_error err;
  CHECK(!wk_directory_entries(&d, &m, &err) && err.status == 409 && err.version == 9);
  CHECK_STR(err.message, "directory 409: directory refused request", "refusal");
  fake_reset(NULL, NULL);
}

/* --------------------------------------------------------- aggregate */

static const char *agg_kind(bool ok, const wk_aggregate_error *e) {
  if (ok) return "ok";
  static const char *const names[] = {"ok", "invalid", "forbidden", "conflict", "full", "call"};
  return e->kind <= WK_AGGREGATE_CALL ? names[e->kind] : "?";
}

/* An outcome of client-vectors.txt as the fake's reply. */
static void outcome_reply(const char *o, reply *r) {
  if (strncmp(o, "status:", 7) == 0) {
    char *f[8], *own;
    size_t n = split(o + 7, '+', f, 8, &own);
    r->status = (uint16_t)dec(f[0]);
    static char values[8][32];
    for (size_t i = 1; i < n && i <= 4; i++) {
      snprintf(values[i], sizeof values[i], "%s", f[i]);
      r->headers[r->header_count].name = (i - 1) % 2 == 1 ? "X-WasmKeep-Outcome" : "x-wasmkeep-outcome";
      r->headers[r->header_count].value = values[i];
      r->header_count++;
    }
    if (r->status != 200 && r->status != 204) wk_write_u64(&r->body, 0), r->body.len = 1, r->body.ptr[0] = 'x';
    free(own);
    return;
  }
  static char kind[32], message[64];
  const char *rest = o + 5; /* call: */
  const char *colon = strchr(rest, ':');
  snprintf(kind, sizeof kind, "%.*s", (int)(colon ? (size_t)(colon - rest) : strlen(rest)), rest);
  snprintf(message, sizeof message, "%s", colon ? colon + 1 : "");
  r->fail = true;
  r->fail_kind = kind;
  r->fail_message = message;
}

static const char *agg_first, *agg_second;

static void agg_two_answers(int index, const call_seen *c, reply *r) {
  (void)c;
  outcome_reply(index == 0 ? agg_first : agg_second, r);
}

static void test_aggregate_client_errors(void) {
  lines v = vectors("aggregate/client-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[5], *own;
    split(v.at[i], '|', f, 5, &own);
    if (strcmp(f[0], "error") != 0) {
      free(own);
      continue;
    }
    seen++;
    /* The outcome alone: one leaf, no retry. */
    agg_first = f[1];
    agg_second = "status:200";
    fake_reset(agg_two_answers, NULL);
    wk_aggregate t1 = wk_aggregate_client("t");
    wk_aggregate_amount one[] = {{"total", 1}};
    wk_aggregate_error err;
    bool ok = wk_aggregate_add(&t1, wk_str("a"), one, 1, &err);
    CHECK_STR(agg_kind(ok, &err), f[2], v.at[i]);
    CHECK_LINE(fake.count == 1, v.at[i]);
    /* Through two leaves: "a" picks leaf 1 of 2 (shape-vectors.txt); the
     * next is leaf 0. The second answers 200 or 503 (its failure is the
     * add's; there is no third attempt). */
    const char *seconds[] = {"status:200", "status:503"};
    for (int s = 0; s < 2; s++) {
      agg_second = seconds[s];
      fake_reset(agg_two_answers, NULL);
      wk_aggregate t2 = wk_aggregate_client("t");
      wk_aggregate_route_leaves(&t2, 2);
      ok = wk_aggregate_add_durable(&t2, wk_str("a"), one, 1, &err);
      const char *want = f[2];
      CHECK_STR(fake.calls[0].address, "leaf/t.1", v.at[i]);
      CHECK_STR(fake.calls[0].path, "/wasmkeep-aggregate/v1/add-durable", v.at[i]);
      if (strcmp(f[3], "next") == 0) {
        CHECK_LINE(fake.count == 2, v.at[i]);
        CHECK_STR(fake.calls[1].address, "leaf/t.0", v.at[i]);
        CHECK_STR(fake.calls[1].path, "/wasmkeep-aggregate/v1/add-durable", v.at[i]);
        want = s == 0 ? "ok" : "full";
      } else {
        CHECK_LINE(fake.count == 1, v.at[i]);
      }
      CHECK_STR(agg_kind(ok, &err), want, v.at[i]);
    }
    free(own);
  }
  CHECK(seen >= 10);
  fake_reset(NULL, NULL);
  lines_free(&v);
}

static test_map *lookup_map;

/* The directory of the route Directory: lookup's answer from lookup_map. */
static void agg_directory_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  CHECK_STR(c->address, "directory/agg:t", "directory route");
  CHECK_STR(c->path, "/wasmkeep-directory/v1/lookup", "directory route");
  wk_reader rd = wk_reader_of(c->body.ptr, c->body.len);
  uint64_t p = 0;
  wk_read_u64(&rd, &p);
  const wk_directory_entry *e = wk_directory_map_lookup(&lookup_map->map, p);
  wk_writer w = {0};
  wk_write_u64(&w, e->lo);
  wk_write_u64(&w, e->unbounded ? 0 : 1);
  wk_write_u64(&w, e->unbounded ? 0 : e->hi);
  wk_write_bytes(&w, e->target, strlen(e->target));
  wk_write_u64(&w, e->version);
  wk_write_bytes(&w, "", 0);
  wk_write_u64(&r->body, lookup_map->map.version);
  for (size_t i = 0; i < w.len; i++) {
    if (r->body.len == r->body.cap) wk_write_u64(&r->body, 0), r->body.len -= 8;
    r->body.ptr[r->body.len++] = w.ptr[i];
  }
  free(w.ptr);
}

static void test_aggregate_next_leaf(void) {
  lines v = vectors("aggregate/client-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[5], *own;
    split(v.at[i], '|', f, 5, &own);
    if (strcmp(f[0], "next") != 0) {
      free(own);
      continue;
    }
    seen++;
    uint64_t p = hx(f[2]);
    char want_first[64], want_next[64];
    snprintf(want_first, sizeof want_first, "leaf/t.%s", f[3]);
    snprintf(want_next, sizeof want_next, "%s", strcmp(f[4], "-") == 0 ? "" : "leaf/t.");
    if (strcmp(f[4], "-") != 0) cat(want_next, sizeof want_next, "%s", f[4]);
    wk_aggregate routes[2];
    int count = 0;
    test_map t;
    if (strncmp(f[1], "leaves:", 7) == 0) {
      routes[0] = wk_aggregate_client("t");
      wk_aggregate_route_leaves(&routes[0], (uint32_t)dec(f[1] + 7));
      count = 1;
    } else {
      map_of(&t, f[1] + 4, ';', "leaf/t.", 1);
      routes[0] = wk_aggregate_client("t");
      wk_aggregate_route_snapshot(&routes[0], &t.map);
      routes[1] = wk_aggregate_client("t");
      wk_aggregate_route_directory(&routes[1]);
      lookup_map = &t;
      count = 2;
    }
    for (int r = 0; r < count; r++) {
      fake_reset(agg_directory_answer, NULL);
      char first[WK_SHARD_ADDRESS_LEN], next[WK_SHARD_ADDRESS_LEN];
      uint64_t next_point = 0;
      wk_aggregate_error err;
      CHECK_LINE(wk_aggregate_leaf_at(&routes[r], p, first, &next_point, &err), v.at[i]);
      CHECK_STR(first, want_first, v.at[i]);
      bool has = wk_aggregate_next_leaf(&routes[r], p, first, next_point, next);
      CHECK_STR(has ? next : "", want_next, v.at[i]);
    }
    free(own);
  }
  CHECK(seen > 0);
  fake_reset(NULL, NULL);
  lines_free(&v);
}

static void test_aggregate_shape(void) {
  lines v = vectors("aggregate/shape-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[4], *own;
    split(v.at[i], '|', f, 4, &own);
    if (strcmp(f[0], "route") == 0) {
      seen++;
      size_t len;
      uint8_t *key = unhex(f[1], &len);
      int got = wk_aggregate_leaf_for(wk_directory_point(wk_bytes_of(key, len)), (uint32_t)dec(f[2]));
      CHECK_LINE(got == (int)dec(f[3]), v.at[i]);
      free(key);
    }
    free(own);
  }
  CHECK(seen > 0);
  CHECK(wk_aggregate_leaf_for(0, 0) == -1 && wk_aggregate_leaf_for(0, WK_AGGREGATE_MAX_LEAVES + 1) == -1);
  lines_free(&v);
}

static void agg_decoded(const char *message, const uint8_t *body, size_t len, char *out, size_t size) {
  out[0] = 0;
  if (strncmp(message, "read-reply:", 11) == 0) {
    size_t asked = dec(message + 11);
    wk_aggregate_total t[16];
    if (!wk_aggregate_decode_read(body, len, asked, t)) {
      snprintf(out, size, "invalid");
      return;
    }
    for (size_t i = 0; i < asked; i++) {
      if (i) cat(out, size, ";");
      if (t[i].present) cat(out, size, "%" PRIu64 ",%" PRId64, t[i].count, t[i].sum);
      else cat(out, size, "-");
    }
  } else if (strncmp(message, "list-reply:", 11) == 0) {
    wk_aggregate_page p;
    if (!wk_aggregate_decode_list(body, len, (uint32_t)dec(message + 11), &p)) {
      snprintf(out, size, "invalid");
      return;
    }
    cat(out, size, "%d", p.more ? 1 : 0);
    for (size_t i = 0; i < p.count; i++)
      cat(out, size, ";%s,%" PRIu64 ",%" PRId64, p.series[i], p.totals[i].count, p.totals[i].sum);
    wk_aggregate_page_free(&p);
  } else {
    wk_aggregate_stats s;
    if (!wk_aggregate_decode_stats(body, len, &s)) {
      snprintf(out, size, "invalid");
      return;
    }
    cat(out, size, "%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
                   ",%" PRIu64 ",%" PRIu64,
        s.children, s.batches_applied, s.repeats_skipped, s.gaps, s.batches_missed, s.saturations, s.unconfirmed,
        s.series, s.wanted, s.reached);
  }
}

/* The bytes this client writes for a request, from what it decodes to;
 * false for a message a caller does not write. */
static bool agg_encoded(const char *message, const char *value, wk_writer *w) {
  char *f[80], *own;
  if (strcmp(message, "add") == 0) {
    size_t n = split(value, ';', f, 80, &own);
    wk_aggregate_amount a[80];
    for (size_t i = 0; i < n; i++) {
      char *eq = strchr(f[i], '=');
      *eq = 0;
      a[i].series = f[i];
      a[i].amount = strtoll(eq + 1, NULL, 10);
    }
    wk_aggregate_encode_add(w, a, n);
    free(own);
    return true;
  }
  if (strcmp(message, "setup") == 0) {
    wk_write_u64(w, dec(value));
    return true;
  }
  if (strcmp(message, "read") == 0) {
    size_t n = split(value, ';', f, 80, &own);
    wk_write_u64(w, n);
    for (size_t i = 0; i < n; i++) wk_write_bytes(w, f[i], strlen(f[i]));
    free(own);
    return true;
  }
  if (strcmp(message, "list") == 0) {
    split(value, ',', f, 3, &own);
    wk_write_bytes(w, f[0], strlen(f[0]));
    wk_write_bytes(w, f[1], strlen(f[1]));
    wk_write_u64(w, dec(f[2]));
    free(own);
    return true;
  }
  return strcmp(message, "stats") == 0;
}

/* The client's requests are what it writes (through the client, captured
 * by the fake), compared with each request's first line. */
static void agg_capture(int index, const call_seen *c, reply *r) {
  (void)index, (void)c;
  r->status = 204;
}

static void test_aggregate_wire(void) {
  lines v = vectors("aggregate/wire-vectors.txt");
  int replies = 0, requests = 0;
  char firsts[256] = "";
  for (size_t i = 0; i < v.count; i++) {
    char *f[3], *own;
    split(v.at[i], '|', f, 3, &own);
    size_t len;
    uint8_t *body = unhex(f[1], &len);
    if (strncmp(f[0], "read-reply:", 11) == 0 || strncmp(f[0], "list-reply:", 11) == 0 ||
        strcmp(f[0], "stats-reply") == 0) {
      replies++;
      char got[1024];
      agg_decoded(f[0], body, len, got, sizeof got);
      CHECK_STR(got, f[2], v.at[i]);
    } else {
      char tag[40];
      snprintf(tag, sizeof tag, "|%s|", f[0]);
      wk_writer w = {0};
      if (!strstr(firsts, tag) && agg_encoded(f[0], f[2], &w)) {
        cat(firsts, sizeof firsts, "%s", tag);
        requests++;
        CHECK_STR(hex_of(w.ptr, w.len), f[1], v.at[i]);
      }
      free(w.ptr);
    }
    free(body);
    free(own);
  }
  CHECK(replies >= 10 && requests == 5);
  lines_free(&v);

  /* And the client sends those bytes. */
  fake_reset(agg_capture, NULL);
  wk_aggregate t = wk_aggregate_client("t");
  wk_aggregate_amount a[] = {{"page:42", 1}, {"total", -3}};
  wk_aggregate_error err;
  CHECK(wk_aggregate_add(&t, wk_str("k"), a, 2, &err));
  CHECK_STR(hex_of(fake.calls[0].body.ptr, fake.calls[0].body.len),
            "000000000000000200000007706167653a3432000000000000000100000005746f74616cfffffffffffffffd", "add");
  fake_reset(NULL, NULL);
}

static void test_aggregate_batch(void) {
  lines v = vectors("aggregate/batch-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[3], *own;
    split(v.at[i], '|', f, 3, &own);
    if (strncmp(f[0], "cut:", 4) == 0) {
      free(own);
      continue;
    }
    size_t len;
    uint8_t *body = unhex(f[1], &len);
    wk_reader r = wk_reader_of(body, len);
    uint64_t n = 0;
    wk_read_u64(&r, &n);
    wk_aggregate_amount amounts[64];
    char names[64][160];
    uint64_t sums[64];
    bool ok = n <= 64;
    for (uint64_t k = 0; ok && k < n; k++) {
      const uint8_t *s;
      size_t sl;
      uint64_t count;
      ok = wk_read_bytes(&r, &s, &sl) && sl < 160 && wk_read_u64(&r, &count) && wk_read_u64(&r, &sums[k]);
      if (ok) {
        memcpy(names[k], s, sl);
        names[k][sl] = 0;
        amounts[k].series = names[k];
        amounts[k].amount = (int64_t)sums[k];
      }
    }
    CHECK_LINE(ok, v.at[i]);
    if (ok) {
      seen++;
      wk_writer w = {0};
      wk_aggregate_encode_add(&w, amounts, n);
      wk_reader back = wk_reader_of(w.ptr, w.len);
      uint64_t k2 = 0;
      CHECK_LINE(wk_read_u64(&back, &k2) && k2 == n, v.at[i]);
      for (uint64_t k = 0; k < n; k++) {
        const uint8_t *s;
        size_t sl;
        uint64_t sum;
        CHECK_LINE(wk_read_bytes(&back, &s, &sl) && wk_read_u64(&back, &sum) && sl == strlen(names[k]) &&
                       memcmp(s, names[k], sl) == 0 && sum == sums[k],
                   v.at[i]);
      }
      free(w.ptr);
    }
    free(body);
    free(own);
  }
  CHECK(seen > 0);
  lines_free(&v);
}

static void agg_requests_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  size_t n = strlen(c->path);
  if (n >= 5 && strcmp(c->path + n - 5, "/read") == 0) {
    wk_write_u64(&r->body, 1);
    wk_write_u64(&r->body, 3);
    wk_write_u64(&r->body, UINT64_MAX - 1);
    wk_write_u64(&r->body, 0);
  } else if (n >= 5 && strcmp(c->path + n - 5, "/list") == 0) {
    wk_write_u64(&r->body, 0);
    wk_write_u64(&r->body, 1);
    wk_write_bytes(&r->body, "page:a", 6);
    wk_write_u64(&r->body, 2);
    wk_write_u64(&r->body, 2);
  } else if (n >= 6 && strcmp(c->path + n - 6, "/setup") == 0) {
    r->status = 409;
  } else {
    r->status = 204;
  }
}

static void test_aggregate_requests(void) {
  fake_reset(agg_requests_answer, NULL);
  wk_aggregate c = wk_aggregate_client("views");
  wk_aggregate_with_classes(&c, "l", "s", "d");
  wk_aggregate_route_leaves(&c, 8);
  wk_aggregate_error err;
  wk_aggregate_amount total[] = {{"total", 1}};
  CHECK(wk_aggregate_add(&c, wk_str("user:42"), total, 1, &err));
  char want[64];
  snprintf(want, sizeof want, "l/views.%d", wk_aggregate_leaf_for(wk_directory_point(wk_str("user:42")), 8));
  CHECK_STR(fake.calls[0].address, want, "add");
  CHECK_STR(fake.calls[0].path, "/wasmkeep-aggregate/v1/add", "add");
  const char *series[] = {"total", "page:x"};
  wk_aggregate_total t[2];
  CHECK(wk_aggregate_read(&c, series, 2, t, &err) && t[0].present && t[0].count == 3 && t[0].sum == -2 &&
        !t[1].present);
  CHECK_STR(fake.calls[1].address, "s/views", "read");
  wk_aggregate_page p;
  CHECK(wk_aggregate_list(&c, "page:", NULL, 10, &p, &err) && !p.more && p.count == 1 &&
        strcmp(p.series[0], "page:a") == 0 && p.totals[0].count == 2);
  wk_aggregate_page_free(&p);
  CHECK(!wk_aggregate_setup(&c, 4, &err) && err.kind == WK_AGGREGATE_CONFLICT);
  int sent = fake.count;
  wk_aggregate_amount empty_series[] = {{"", 1}}, control[] = {{"a\n", 1}}, bad_utf8[] = {{"\xff", 1}},
                      fine[] = {{"a", 1}};
  CHECK(!wk_aggregate_add(&c, wk_str("k"), NULL, 0, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(!wk_aggregate_add(&c, wk_str("k"), empty_series, 1, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(!wk_aggregate_add(&c, wk_str("k"), control, 1, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(!wk_aggregate_add(&c, wk_str("k"), bad_utf8, 1, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(!wk_aggregate_setup(&c, 0, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(!wk_aggregate_setup(&c, WK_AGGREGATE_MAX_LEAVES + 1, &err) && err.kind == WK_AGGREGATE_INVALID);
  wk_aggregate bad = wk_aggregate_client("Bad");
  CHECK(!wk_aggregate_add(&bad, wk_str("k"), fine, 1, &err) && err.kind == WK_AGGREGATE_INVALID);
  wk_directory_entry other = {0, 0, true, "leaf/other.0", 1, {"", 0}};
  wk_directory_map m = {1, &other, 1, NULL};
  wk_aggregate snap = wk_aggregate_client("t");
  wk_aggregate_route_snapshot(&snap, &m);
  CHECK(!wk_aggregate_add(&snap, wk_str("k"), fine, 1, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(!wk_aggregate_list(&c, "p", NULL, 0, &p, &err) && err.kind == WK_AGGREGATE_INVALID);
  CHECK(fake.count == sent); /* no invalid request was sent */
  fake_reset(NULL, NULL);
}

/* -------------------------------------------------------------- shard */

static const wk_shard_names USERS = {"kv", "users", "directory"};
static const wk_shard_names M = {"kv", "m", "directory"};

static void test_shard_shape(void) {
  lines v = vectors("shard/shape-vectors.txt");
  int routes = 0, shapes = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[4], *own;
    split(v.at[i], '|', f, 4, &own);
    if (strcmp(f[0], "route") == 0) {
      routes++;
      size_t len;
      uint8_t *key = unhex(f[1], &len);
      uint64_t got = 0;
      CHECK_LINE(wk_shard_shape_shard(dec(f[2]), wk_directory_point(wk_bytes_of(key, len)), &got) &&
                     got == dec(f[3]),
                 v.at[i]);
      free(key);
    } else if (strcmp(f[0], "shape") == 0) {
      /* The map setup(n) builds: n - 1 widest cuts, each to the next shard. */
      shapes++;
      uint64_t n = dec(f[1]);
      static wk_directory_entry e[WK_SHARD_MAX_SHAPE];
      static char names[WK_SHARD_MAX_SHAPE][24];
      e[0] = (wk_directory_entry){0, 0, true, "0", 1, {"", 0}};
      wk_directory_map m = {1, e, 1, NULL};
      for (uint64_t s = 1; s < n; s++) {
        uint64_t lo, at;
        CHECK_LINE(wk_shard_widest_cut(&m, &lo, &at), v.at[i]);
        for (size_t k = 0; k < m.count; k++) {
          if (e[k].lo != lo) continue;
          memmove(&e[k + 2], &e[k + 1], (m.count - k - 1) * sizeof e[0]);
          snprintf(names[s], sizeof names[s], "%" PRIu64, s);
          e[k + 1] = (wk_directory_entry){at, e[k].hi, e[k].unbounded, names[s], 1, {"", 0}};
          e[k].hi = at;
          e[k].unbounded = false;
          m.count++;
          break;
        }
      }
      char got[8192] = "", want[8192] = "";
      for (size_t k = 0; k < m.count; k++) cat(got, sizeof got, "%s%" PRIx64 ":%s", k ? ";" : "", e[k].lo, e[k].target);
      char *g[WK_SHARD_MAX_SHAPE], *own2;
      size_t gn = split(f[3], ';', g, WK_SHARD_MAX_SHAPE, &own2);
      for (size_t k = 0; k < gn; k++) {
        char *colon = strchr(g[k], ':');
        *colon = 0;
        cat(want, sizeof want, "%s%" PRIx64 ":%s", k ? ";" : "", hx(g[k]), colon + 1);
      }
      free(own2);
      CHECK_STR(got, want, v.at[i]);
    }
    free(own);
  }
  CHECK(routes > 0 && shapes > 0);
  lines_free(&v);
}

static void test_check_vectors_as_refusals(void) {
  lines v = vectors("shard/check-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[4], *own;
    split(v.at[i], '|', f, 4, &own);
    char *space = strchr(f[3], ' ');
    if (!space) {
      free(own);
      continue;
    }
    *space = 0;
    seen++;
    uint64_t n = dec(space + 1);
    bool moved = strcmp(f[3], "moved") == 0;
    uint16_t status = moved ? 409 : 503;
    wk_writer w = {0};
    wk_write_bytes(&w, f[3], strlen(f[3]));
    wk_write_u64(&w, n);
    wk_shard_refusal a;
    bool ok = wk_shard_parse_refusal(status, w.ptr, w.len, &a);
    CHECK_LINE(ok && a.moved == moved && (!moved || a.version == n) && (moved || a.delay_ms == n) && a.hint.len == 0,
               v.at[i]);
    CHECK_LINE(!wk_shard_parse_refusal(moved ? 503 : 409, w.ptr, w.len, &a), v.at[i]);
    free(w.ptr);
    free(own);
  }
  CHECK(seen > 0);
  lines_free(&v);
}

static void opt(char *out, size_t size, bool has, uint64_t v) {
  if (has) cat(out, size, "%" PRIu64, v);
  else cat(out, size, "-");
}

static void granted_text(char *out, size_t size, const wk_shard_granted *g) {
  cat(out, size, "%" PRIu64 ",%s,%s,%s,%" PRIu64 ",", g->op, g->source, g->target, g->state, g->begun);
  opt(out, size, g->has_ended, g->ended);
}

/* What this SDK's decoder reads, as wire-vectors.txt writes it; false for
 * a message a caller does not read. */
static bool shard_decoded(const char *message, const uint8_t *body, size_t len, char *out, size_t size) {
  out[0] = 0;
  char sp[40];
  if (strncmp(message, "refusal:", 8) == 0) {
    wk_shard_refusal a;
    if (!wk_shard_parse_refusal((uint16_t)dec(message + 8), body, len, &a)) cat(out, size, "none");
    else if (!a.moved) cat(out, size, "closed %" PRIu64, a.delay_ms);
    else if (a.hint.len) cat(out, size, "moved %" PRIu64 " %.*s", a.version, (int)a.hint.len, a.hint.ptr);
    else cat(out, size, "moved %" PRIu64, a.version);
    return true;
  }
  if (strcmp(message, "entry") == 0) {
    wk_kv_entry e;
    if (!wk_kv_map_decode_entry(body, len, &e)) {
      cat(out, size, "invalid");
      return true;
    }
    cat(out, size, "%" PRIu64 ",", e.version);
    opt(out, size, e.expires_at != 0, e.expires_at);
    cat(out, size, ",%.*s", (int)e.value.len, e.value.ptr);
    wk_kv_entry_free(&e);
    return true;
  }
  if (strcmp(message, "listing") == 0) {
    wk_shard_span *spans;
    size_t count;
    wk_kv_keys keys = {NULL, 0};
    if (!wk_kv_map_decode_listing(body, len, &spans, &count, &keys)) {
      cat(out, size, "invalid");
      return true;
    }
    for (size_t i = 0; i < count; i++) cat(out, size, "%s%s", i ? "," : "", wk_shard_span_format(spans[i], sp));
    cat(out, size, ";");
    for (size_t i = 0; i < keys.count; i++)
      cat(out, size, "%s%.*s", i ? "," : "", (int)keys.keys[i].len, keys.keys[i].ptr);
    free(spans);
    wk_kv_keys_free(&keys);
    return true;
  }
  if (strcmp(message, "version") == 0) {
    wk_reader r = wk_reader_of(body, len);
    uint64_t v;
    if (wk_read_u64(&r, &v)) cat(out, size, "%" PRIu64, v);
    else cat(out, size, "invalid");
    return true;
  }
  if (strcmp(message, "start-reply") == 0) {
    wk_reader r = wk_reader_of(body, len);
    const uint8_t *p;
    size_t n;
    if (wk_read_bytes(&r, &p, &n)) cat(out, size, "%s", hex_of(p, n));
    else cat(out, size, "invalid");
    return true;
  }
  if (strcmp(message, "keeper-status") == 0) {
    wk_shard_keeper_status s;
    if (!wk_shard_decode_keeper_status(body, len, &s)) {
      cat(out, size, "invalid");
      return true;
    }
    cat(out, size, "current=");
    if (s.has_current) granted_text(out, size, &s.current);
    else cat(out, size, "-");
    cat(out, size, ";last=%" PRIu64 ";changes=", s.last_ended);
    for (size_t i = 0; i < s.change_count; i++) {
      if (i) cat(out, size, ";");
      granted_text(out, size, &s.changes[i]);
    }
    wk_shard_keeper_status_free(&s);
    return true;
  }
  if (strcmp(message, "shard-status") == 0) {
    wk_shard_status s;
    if (!wk_shard_decode_status(body, len, &s)) {
      cat(out, size, "invalid");
      return true;
    }
    cat(out, size, "change=");
    if (s.has_change) {
      const wk_shard_change_status *c = &s.change;
      cat(out, size, "%s,", c->source ? "source" : "target");
      opt(out, size, c->has_op, c->op);
      cat(out, size, ",%s,", hex_of(c->request.ptr, c->request.len));
      cat(out, size, "%s,%" PRIu64 ",%s,%s,%" PRIu64 ",%d,%" PRIu64 ",%" PRIu64 ",%" PRIu64, c->step, c->round,
          wk_shard_span_format(c->span, sp), c->peer, c->delta, c->stalled ? 1 : 0, c->closed_ms, c->reopenings,
          c->pages);
    } else {
      cat(out, size, "-");
    }
    cat(out, size, ";outcomes=");
    for (size_t i = 0; i < s.outcome_count; i++) {
      cat(out, size, "%s%s,", i ? ";" : "", hex_of(s.outcomes[i].request.ptr, s.outcomes[i].request.len));
      opt(out, size, s.outcomes[i].has_op, s.outcomes[i].op);
      cat(out, size, ",%s", s.outcomes[i].result);
    }
    wk_shard_status_free(&s);
    return true;
  }
  if (strcmp(message, "inspect") == 0) {
    wk_shard_view v;
    if (!wk_shard_decode_view(body, len, &v)) {
      cat(out, size, "invalid");
      return true;
    }
    cat(out, size, "held=%d;version=%" PRIu64 ";seen=%" PRIu64 ";ended=%" PRIu64 ";ranges=", v.held ? 1 : 0,
        v.version, v.seen, v.ended);
    for (size_t i = 0; i < v.range_count; i++) {
      const wk_shard_range_view *g = &v.ranges[i];
      cat(out, size, "%s%s:%s:%d:%" PRIu64 ":", i ? "," : "", wk_shard_span_format(g->span, sp), g->state,
          g->held ? 1 : 0, g->version);
      opt(out, size, g->has_rows, g->rows);
      cat(out, size, ":");
      opt(out, size, g->has_bytes, g->bytes);
    }
    cat(out, size, ";change=");
    if (v.has_change) {
      const wk_shard_change_view *c = &v.change;
      cat(out, size, "%s,", c->source ? "source" : "target");
      opt(out, size, c->has_op, c->op);
      cat(out, size, ",%s,%s,%s,%s,%" PRIu64 ",%" PRIu64, c->step, c->kind, wk_shard_span_format(c->span, sp), c->peer,
          c->round, c->sealed);
    } else {
      cat(out, size, "-");
    }
    wk_shard_view_free(&v);
    return true;
  }
  return false;
}

/* A repair step as wire-vectors.txt decodes it. */
static wk_shard_step step_of(const char *s) {
  char *f[8], *own;
  size_t n = split(s, ' ', f, 8, &own);
  wk_shard_step st;
  memset(&st, 0, sizeof st);
  if (strcmp(f[0], "aside") == 0) {
    st.kind = WK_SHARD_STEP_ASIDE, st.span = span_of(f[2]), st.op = dec(f[4]);
  } else if (strcmp(f[0], "open") == 0) {
    st.kind = WK_SHARD_STEP_OPEN, st.span = span_of(f[2]), st.op = dec(f[4]), st.version = dec(f[5] + 1);
  } else if (strcmp(f[0], "end-target") == 0) {
    st.kind = WK_SHARD_STEP_END_TARGET, st.op = dec(f[2]);
  } else if (strcmp(f[0], "move") == 0) {
    st.kind = WK_SHARD_STEP_MOVE, st.span = span_of(f[2]);
  } else {
    st.kind = WK_SHARD_STEP_ADOPT, st.op = dec(f[2]);
    if (n > 4 && strcmp(f[3], "committed") == 0) st.how = "commit", st.version = dec(f[4]);
    else st.how = strcmp(f[3], "cancel") == 0 ? "cancel" : strcmp(f[3], "forget") == 0 ? "forget" : "forget-aside";
  }
  free(own);
  return st;
}

static void test_shard_wire(void) {
  lines v = vectors("shard/wire-vectors.txt");
  int read = 0, wrote = 0, repairs = 0;
  char firsts[256] = "";
  for (size_t i = 0; i < v.count; i++) {
    char *f[3], *own;
    split(v.at[i], '|', f, 3, &own);
    size_t len;
    uint8_t *body = unhex(f[1], &len);
    char got[4096];
    wk_writer w = {0};
    char tag[40];
    snprintf(tag, sizeof tag, "|%s|", f[0]);
    if (shard_decoded(f[0], body, len, got, sizeof got)) {
      read++;
      CHECK_STR(got, f[2], v.at[i]);
    } else if (strcmp(f[0], "repair") == 0 || strcmp(f[0], "keeper-raise") == 0) {
      if (strcmp(f[2], "invalid") != 0) {
        /* Each valid line starts with what this client writes. */
        repairs++;
        if (strcmp(f[0], "repair") == 0) {
          wk_shard_step s = step_of(f[2]);
          CHECK_LINE(wk_shard_encode_step(&w, &s), v.at[i]);
          /* An adoption's version is the map's, which the line does not decode. */
          if (s.kind == WK_SHARD_STEP_ADOPT && strcmp(s.how, "commit") != 0) w.len -= 8;
        } else {
          char *comma = strchr(f[2], ',');
          wk_write_u64(&w, dec(f[2]));
          wk_write_u64(&w, dec(comma + 1));
        }
        const char *h = hex_of(w.ptr, w.len);
        CHECK_LINE(strncmp(f[1], h, strlen(h)) == 0, v.at[i]);
      }
    } else if (!strstr(firsts, tag)) {
      bool wrote_it = true;
      if (strcmp(f[0], "keeper-setup") == 0) {
        char *comma = strchr(f[2], ',');
        wk_write_u64(&w, dec(f[2]));
        wk_write_bytes(&w, comma + 1, strlen(comma + 1));
      } else if (strcmp(f[0], "ask") == 0) {
        char *g[5], *own2;
        split(f[2], ' ', g, 5, &own2);
        wk_shard_span sp = span_of(g[1]);
        if (strcmp(g[0], "split") == 0) wk_shard_encode_ask(&w, sp, false, hx(g[3]), false);
        else if (strcmp(g[0], "merge") == 0) wk_shard_encode_ask(&w, sp, true, 0, strcmp(g[2], "right") == 0);
        else wrote_it = false; /* move: the keeper's, not a caller's */
        free(own2);
      } else if (strcmp(f[0], "cancel") == 0) {
        char *comma = strchr(f[2], ',');
        size_t rl;
        uint8_t *req = unhex(comma + 1, &rl);
        wk_write_u64(&w, dec(f[2]));
        wk_write_bytes(&w, req, rl);
        free(req);
      } else {
        wrote_it = false;
      }
      if (wrote_it) {
        cat(firsts, sizeof firsts, "%s", tag);
        wrote++;
        CHECK_STR(hex_of(w.ptr, w.len), f[1], v.at[i]);
      }
    }
    free(w.ptr);
    free(body);
    free(own);
  }
  CHECK(read >= 25 && wrote == 3 && repairs >= 8);
  wk_writer w = {0};
  wk_shard_step keep = {WK_SHARD_STEP_ADOPT, 0, 0, {0, 0, false}, "keep", 0};
  CHECK(!wk_shard_encode_step(&w, &keep));
  free(w.ptr);
  lines_free(&v);
}

static void test_shard_client_admin_and_hint(void) {
  lines v = vectors("shard/client-vectors.txt");
  int admins = 0, hints = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[5], *own;
    split(v.at[i], '|', f, 5, &own);
    if (strcmp(f[0], "admin") == 0) {
      admins++;
      wk_shard_error e;
      wk_shard_answer_error((uint16_t)dec(f[1]), wk_str(f[2]), &e);
      CHECK_STR(wk_shard_kind_name(e.kind), f[3], v.at[i]);
      char want[600];
      snprintf(want, sizeof want, "answered %s: %s", f[1], f[2]);
      CHECK_STR(e.message, e.kind == WK_SHARD_CALL ? want : f[2], v.at[i]);
    } else if (strcmp(f[0], "hint") == 0) {
      hints++;
      CHECK_LINE(wk_shard_follows_hint(&USERS, f[1], wk_str(f[2])) == (strcmp(f[3], "follow") == 0), v.at[i]);
    }
    free(own);
  }
  CHECK(admins > 0 && hints > 0);
  lines_free(&v);
}

/* A clock that moves only when the client sleeps (or by what an attempt
 * takes), and a map of two shards at version 2. */
typedef struct fake_io {
  uint64_t now;
  uint64_t slept[64];
  int sleeps, lookups;
  test_map m;
} fake_io;

static uint64_t fio_now(void *ctx) { return ((fake_io *)ctx)->now; }
static void fio_sleep(void *ctx, uint64_t ms) {
  fake_io *f = ctx;
  if (f->sleeps < 64) f->slept[f->sleeps] = ms;
  f->sleeps++;
  f->now += ms;
}
static uint64_t fio_random(void *ctx) {
  (void)ctx;
  return 7;
}
static bool fio_lookup(void *ctx, uint64_t p, wk_directory_map *out, wk_shard_error *err) {
  (void)err;
  fake_io *f = ctx;
  f->lookups++;
  const wk_directory_entry *e = wk_directory_map_lookup(&f->m.map, p);
  wk_directory_map one = {f->m.map.version, (wk_directory_entry *)e, 1, NULL};
  *out = wk_directory_map_copy(&one);
  return true;
}
static bool fio_entries(void *ctx, wk_directory_map *out, wk_shard_error *err) {
  (void)err;
  fake_io *f = ctx;
  f->lookups++;
  *out = wk_directory_map_copy(&f->m.map);
  return true;
}

static void two_shards(test_map *t) { map_of(t, "0:kv/users.0;8000000000000000:kv/users.1", ';', "", 2); }

static wk_shard_io io_of(fake_io *f) {
  wk_shard_io io = {fio_now, fio_sleep, fio_random, fio_lookup, fio_entries, f};
  return io;
}

static const char *kv_line[5];

static void kv_vector_answer(int index, const call_seen *c, reply *r) {
  const char *line = kv_line[0];
  size_t hl = strlen(c->headers);
  const char *last = "x-wasmkeep-shard-hint: 1\n";
  CHECK_LINE(hl >= strlen(last) && strcmp(c->headers + hl - strlen(last), last) == 0, line);
  char upper[16];
  size_t k = 0;
  for (; kv_line[1][k] && k < 15; k++) upper[k] = (char)(kv_line[1][k] - 32);
  upper[k] = 0;
  CHECK_STR(c->method, upper, line);
  if (index == 0) {
    r->status = (uint16_t)dec(kv_line[2]);
    if (strncmp(kv_line[3], "hex:", 4) == 0) {
      size_t len;
      uint8_t *b = unhex(kv_line[3] + 4, &len);
      for (size_t i = 0; i < len; i++) {
        if (r->body.len == r->body.cap) wk_write_u64(&r->body, 0), r->body.len -= 8;
        r->body.ptr[r->body.len++] = b[i];
      }
      free(b);
    } else {
      text_body(r, kv_line[3]);
    }
    return;
  }
  /* After a refusal: the request's own answer. */
  r->status = 200;
  if (strcmp(kv_line[1], "get") == 0) {
    wk_write_u64(&r->body, 5);
    wk_write_u64(&r->body, 0);
    wk_write_bytes(&r->body, "v", 1);
  } else {
    wk_write_u64(&r->body, 1);
  }
}

static const char *kv_outcome(bool ok, bool served, const wk_kv_error *e) {
  if (ok && served) return "served";
  if (ok) return "absent";
  if (e->kind == WK_KV_CONFLICT) return "conflict";
  if (e->kind == WK_KV_REFUSED) return "refused";
  return e->message;
}

static void test_shard_client_key_requests(void) {
  lines v = vectors("shard/client-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[5], *own;
    split(v.at[i], '|', f, 5, &own);
    if (strcmp(f[0], "kv") != 0) {
      free(own);
      continue;
    }
    seen++;
    kv_line[0] = v.at[i];
    for (int k = 1; k < 5; k++) kv_line[k] = f[k];
    for (int route = 0; route < 3; route++) {
      fake_io fio;
      memset(&fio, 0, sizeof fio);
      two_shards(&fio.m);
      wk_shard_io io = io_of(&fio);
      wk_kv_map c = wk_kv_map_client("kv", "users");
      if (route == 1) wk_kv_map_route_shape(&c, 2);
      if (route == 2) wk_kv_map_route_snapshot(&c, &fio.m.map);
      c.io = &io;
      fake_reset(kv_vector_answer, NULL);
      wk_kv_error err;
      bool ok = false, served = false;
      if (strcmp(f[1], "get") == 0) {
        wk_kv_entry e;
        int found = wk_kv_map_get(&c, wk_str("user:42"), &e, &err);
        ok = found >= 0;
        served = found == 1;
        if (found == 1) wk_kv_entry_free(&e);
      } else if (strcmp(f[1], "put") == 0) {
        uint64_t version;
        ok = wk_kv_map_put(&c, wk_str("user:42"), wk_str("v"), &version, &err);
        served = true;
      } else {
        bool removed;
        ok = wk_kv_map_delete(&c, wk_str("user:42"), &removed, &err);
        served = true;
      }
      if (strcmp(f[4], "follow") == 0 || strcmp(f[4], "wait") == 0) {
        CHECK_LINE(fake.count == 2 && ok, v.at[i]);
        if (strcmp(f[4], "wait") == 0) CHECK_LINE(fio.sleeps == 1, v.at[i]);
        if (strstr(f[3], "6b762f75736572732e33")) CHECK_STR(fake.calls[1].address, "kv/users.3", v.at[i]);
      } else {
        CHECK_LINE(fake.count == 1, v.at[i]);
        CHECK_STR(kv_outcome(ok, served, &err), f[4], v.at[i]);
      }
      wk_kv_map_free(&c);
    }
    free(own);
  }
  CHECK(seen >= 10);
  fake_reset(NULL, NULL);
  lines_free(&v);
}

/* The budget lines: the replies in order, each attempt's. */
static struct {
  char *replies[16];
  size_t count, next;
  fake_io *fio;
} budget;

static void budget_answer(int index, const call_seen *c, reply *r) {
  (void)index, (void)c;
  if (budget.next >= budget.count) {
    wk_write_u64(&r->body, 1);
    return;
  }
  char *reply_text = budget.replies[budget.next++];
  char *plus = strchr(reply_text, '+');
  if (plus) budget.fio->now += dec(plus + 1);
  char *p[3], *own;
  size_t n = split(reply_text, ':', p, 3, &own);
  if (plus) *strchr(n > 2 ? p[2] : p[1], '+') = 0;
  if (strcmp(p[0], "closed") == 0) {
    r->status = 503;
    wk_write_bytes(&r->body, "closed", 6);
    wk_write_u64(&r->body, dec(p[1]));
  } else {
    r->status = 409;
    wk_write_bytes(&r->body, "moved", 5);
    wk_write_u64(&r->body, dec(p[1]));
    if (n > 2) wk_write_bytes(&r->body, p[2], strlen(p[2]));
  }
  free(own);
}

static void test_shard_client_budget(void) {
  lines v = vectors("shard/client-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[5], *own;
    split(v.at[i], '|', f, 5, &own);
    if (strcmp(f[0], "budget") != 0) {
      free(own);
      continue;
    }
    seen++;
    char *own2 = NULL;
    memset(&budget, 0, sizeof budget);
    if (*f[2]) budget.count = split(f[2], ';', budget.replies, 16, &own2);
    fake_io fio;
    memset(&fio, 0, sizeof fio);
    two_shards(&fio.m);
    budget.fio = &fio;
    wk_shard_io io = io_of(&fio);
    wk_kv_map c = wk_kv_map_client("kv", "users");
    wk_kv_map_route_shape(&c, 2);
    c.retry_for_ms = dec(f[1]);
    c.io = &io;
    fake_reset(budget_answer, NULL);
    wk_kv_error err;
    bool ok = wk_kv_map_put(&c, wk_str("k"), wk_str("v"), NULL, &err);
    const char *outcome = ok ? "served" : err.kind == WK_KV_CLOSED ? "closed" : err.message;
    char got[600], want[600];
    snprintf(got, sizeof got, "%d|%s", fake.count, outcome);
    snprintf(want, sizeof want, "%s|%s", f[3], f[4]);
    CHECK_STR(got, want, v.at[i]);
    wk_kv_map_free(&c);
    free(own2);
    free(own);
  }
  CHECK(seen >= 6);
  fake_reset(NULL, NULL);
  lines_free(&v);
}

static void loop_answer(int index, const call_seen *c, reply *r) {
  (void)c;
  if (index < 2) {
    r->status = 409;
    wk_write_bytes(&r->body, "moved", 5);
    wk_write_u64(&r->body, 9);
    wk_write_bytes(&r->body, "kv/users.7", 10);
    return;
  }
  wk_write_u64(&r->body, 3);
}

static void closed_answer(int index, const call_seen *c, reply *r) {
  (void)index, (void)c;
  r->status = 503;
  wk_write_bytes(&r->body, "closed", 6);
  wk_write_u64(&r->body, 50);
}

static void test_refusal_loop(void) {
  /* The hint is followed once per request; a second one is not. */
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  two_shards(&fio.m);
  wk_shard_io io = io_of(&fio);
  wk_kv_map c = wk_kv_map_client("kv", "users");
  wk_kv_map_route_shape(&c, 2);
  c.io = &io;
  fake_reset(loop_answer, NULL);
  uint64_t version = 0;
  wk_kv_error err;
  CHECK(wk_kv_map_put(&c, wk_str("a"), wk_str(""), &version, &err) && version == 3);
  CHECK(strcmp(fake.calls[1].address, "kv/users.7") == 0 && strcmp(fake.calls[2].address, "kv/users.7") != 0 &&
        fio.lookups == 1);
  CHECK_STR(wk_kv_map_last_answered(&c).shard, fake.calls[2].address, "answered");
  wk_kv_map_free(&c);

  /* Closed for the whole retry time: closed, each wait capped. */
  memset(&fio, 0, sizeof fio);
  two_shards(&fio.m);
  c = wk_kv_map_client("kv", "users");
  c.retry_for_ms = 1000;
  c.io = &io;
  fake_reset(closed_answer, NULL);
  wk_kv_entry e;
  CHECK(wk_kv_map_get(&c, wk_str("a"), &e, &err) == -1 && err.kind == WK_KV_CLOSED);
  CHECK_STR(err.message, "closed: the key's range is moving; try again", "closed");
  CHECK(!wk_kv_map_last_answered(&c).shard);
  for (int i = 0; i < fio.sleeps && i < 64; i++) CHECK(fio.slept[i] <= 800);
  wk_kv_map_free(&c);
  fake_reset(NULL, NULL);
}

/* A listing of every key over the whole map from shard 0; shard 1 serves
 * nothing. */
static void list_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  bool zero = strcmp(c->address, "kv/users.0") == 0;
  wk_write_u64(&r->body, zero ? 1 : 0);
  if (zero) wk_write_u64(&r->body, 0), wk_write_u64(&r->body, 0), wk_write_u64(&r->body, 0);
  wk_writer keys = {0};
  /* A shard answers at most the limit it was asked. */
  const char *lim = strstr(c->path, "limit=");
  uint64_t limit = lim ? strtoull(lim + 6, NULL, 10) : 2;
  uint64_t n = !zero ? 0 : limit < 2 ? limit : 2;
  wk_write_u64(&keys, n);
  if (n > 0) wk_write_bytes(&keys, "b", 1);
  if (n > 1) wk_write_bytes(&keys, "a", 1);
  wk_write_bytes(&r->body, keys.ptr, keys.len);
  free(keys.ptr);
}

static void test_mapped_list(void) {
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  two_shards(&fio.m);
  wk_shard_io io = io_of(&fio);
  wk_kv_map c = wk_kv_map_client("kv", "users");
  c.io = &io;
  fake_reset(list_answer, NULL);
  wk_kv_keys keys;
  wk_kv_error err;
  CHECK(wk_kv_map_list(&c, wk_str("p"), NULL, 10, &keys, &err) && keys.count == 2 && keys.keys[0].ptr[0] == 'a');
  CHECK(fake.count == 2);
  CHECK_STR(fake.calls[0].path, "/wasmkeep-shard/v1/kv/list?prefix=70&limit=10", "list");
  wk_kv_keys_free(&keys);
  wk_bytes after = wk_str("a");
  fake_reset(list_answer, NULL);
  CHECK(wk_kv_map_list(&c, wk_str(""), &after, 1, &keys, &err) && keys.count == 1);
  CHECK_STR(fake.calls[0].path, "/wasmkeep-shard/v1/kv/list?prefix=&limit=1&after=61", "list after");
  wk_kv_keys_free(&keys);
  /* A key too long is refused before any call. */
  char key[WK_KV_MAX_KEY_LEN + 2];
  memset(key, 'k', sizeof key - 1);
  key[sizeof key - 1] = 0;
  fake_reset(list_answer, NULL);
  CHECK(!wk_kv_map_put(&c, wk_str(key), wk_str("v"), NULL, &err) && err.kind == WK_KV_KEY_TOO_LONG && fake.count == 0);
  wk_kv_map_free(&c);
  fake_reset(NULL, NULL);
}

/* --------------------------------------------------- report and repair */

/* What check read, as report-vectors.txt and repair-vectors.txt write it
 * (highest|shards|map|keeper), analyzed. The parts are the test's; free
 * with report_parts_free. */
typedef struct report_parts {
  wk_shard_report r;
  wk_shard_view views[16];
  wk_shard_view *ptrs[16];
  wk_shard_range_view ranges[16][8];
  char peers[16][32];
  test_map map;
  wk_shard_keeper_status keeper;
  char source[32];
  char target[32];
} report_parts;

static void report_of(report_parts *p, char **f) {
  memset(p, 0, sizeof *p);
  wk_shard_report *r = &p->r;
  if (strcmp(f[0], "-") != 0) r->has_highest = true, r->highest = dec(f[0]);
  if (strcmp(f[2], "!") != 0) {
    map_of_spans(&p->map, f[2], 1);
    r->map = &p->map.map;
  }
  if (strcmp(f[3], "!") != 0) {
    char *slash = strchr(f[3], '/');
    *slash = 0;
    p->keeper.last_ended = dec(slash + 1);
    if (strcmp(f[3], "-") != 0) {
      /* "op:source", or "op:source:target". */
      char *colon = strchr(f[3], ':');
      *colon = 0;
      char *to = strchr(colon + 1, ':');
      if (to) *to = 0;
      p->keeper.has_current = true;
      p->keeper.current.op = dec(f[3]);
      snprintf(p->source, sizeof p->source, "kv/m.%s", colon + 1);
      p->keeper.current.source = p->source;
      if (to) snprintf(p->target, sizeof p->target, "kv/m.%s", to + 1);
      p->keeper.current.target = to ? p->target : "";
      p->keeper.current.state = "";
    }
    r->keeper = &p->keeper;
  }
  char *sh[16], *own;
  size_t n = split(f[1], ';', sh, 16, &own);
  for (size_t i = 0; i < n; i++) {
    char *s = sh[i];
    if (strcmp(s, "!") == 0) {
      p->ptrs[i] = NULL;
      continue;
    }
    wk_shard_view *v = &p->views[i];
    v->held = true;
    if (*s == '@') {
      char *space = strchr(s, ' ');
      *space = 0;
      v->ended = dec(s + 1);
      s = space + 1;
    }
    if (*s == '~') v->held = false, s++;
    char *slash = strchr(s, '/');
    if (slash) *slash = 0;
    if (strcmp(s, "-") != 0) {
      char *g[8], *own2;
      size_t gn = split(s, ',', g, 8, &own2);
      for (size_t k = 0; k < gn; k++) {
        char *colon = strchr(g[k], ':');
        *colon = 0;
        wk_shard_range_view *rv = &p->ranges[i][k];
        rv->span = span_of(g[k]);
        char *state = colon + 1;
        /* "*": it has rows; "?": not counted; else none. */
        char *last = state + strlen(state) - 1;
        rv->has_rows = *last != '?';
        rv->rows = *last == '*';
        if (*last == '*' || *last == '?') *last = 0;
        rv->state = strcmp(state, "serving") == 0 ? "serving" : strcmp(state, "held") == 0 ? "serving"
                  : strcmp(state, "closed") == 0  ? "closed"
                  : strcmp(state, "incoming") == 0 ? "incoming"
                                                   : "aside";
        rv->held = strcmp(state, "held") == 0;
      }
      v->ranges = p->ranges[i];
      v->range_count = gn;
      free(own2);
    }
    if (slash) {
      char *g[7], *own2;
      size_t gn = split(slash + 1, ':', g, 7, &own2);
      wk_shard_change_view *c = &v->change;
      v->has_change = true;
      c->source = strcmp(g[0], "src") == 0;
      static const char *const steps[] = {"asked", "copying", "closed", "sealed", "committed", "cleaning",
                                          "finishing", "cancelling", "open", "pending", "incoming", NULL};
      c->step = "?";
      for (int k = 0; steps[k]; k++)
        if (strcmp(g[2], steps[k]) == 0) c->step = steps[k];
      CHECK_LINE(strcmp(c->step, "?") != 0, g[2]);
      c->span = span_of(g[3]);
      c->round = 1;
      c->kind = "";
      if (strcmp(g[1], "-") != 0) c->has_op = true, c->op = dec(g[1]);
      p->peers[i][0] = 0;
      if (strcmp(g[4], "-") != 0) snprintf(p->peers[i], sizeof p->peers[i], "kv/m.%s", g[4]);
      c->peer = p->peers[i];
      /* A field "rN" past the peer gives the round (1 if none). */
      for (size_t k = 5; k < gn; k++) {
        if (g[k][0] == 'r') c->round = dec(g[k] + 1);
        else if (k == 5) c->sealed = dec(g[5]);
      }
      free(own2);
    }
    p->ptrs[i] = v;
  }
  free(own);
  r->shards = p->ptrs;
  r->shard_count = n;
  wk_shard_analyze(&M, r);
}

static void lines_text(const wk_shard_report *r, char *out, size_t size) {
  out[0] = 0;
  char line[512];
  for (size_t i = 0; i < r->line_count; i++)
    cat(out, size, "%s%s", i ? ";" : "", wk_shard_line_format(&r->lines[i], line, sizeof line));
}

static void test_report_vectors(void) {
  lines v = vectors("shard/report-vectors.txt");
  for (size_t i = 0; i < v.count; i++) {
    char *f[6], *own;
    split(v.at[i], '|', f, 6, &own);
    report_parts p;
    report_of(&p, f);
    char got[4096];
    lines_text(&p.r, got, sizeof got);
    cat(got, sizeof got, "|%s", wk_shard_report_clean(&p.r) ? "clean" : "unclean");
    char want[4096];
    snprintf(want, sizeof want, "%s|%s", f[5], f[4]);
    CHECK_STR(got, want, v.at[i]);
    p.r.shards = NULL, p.r.keeper = NULL, p.r.map = NULL;
    wk_shard_report_free(&p.r);
    free(own);
  }
  CHECK(v.count >= 10);
  lines_free(&v);
}

/* ADR 0058: only the repair of the Rust or the TypeScript SDK confirms a keeper
 * that was put back. This one says so, and does not call the map clean. */
static void test_a_keeper_put_back_is_told(void) {
  lines v = vectors("shard/wire-019-vectors.txt");
  int seen = 0;
  for (size_t i = 0; i < v.count; i++) {
    char *f[3], *own;
    split(v.at[i], '|', f, 3, &own);
    if (strcmp(f[0], "keeper-status-0.19") == 0) {
      seen++;
      bool back = strncmp(f[2], "unconfirmed=1", 13) == 0;
      size_t len;
      uint8_t *body = unhex(f[1], &len);
      wk_shard_keeper_status k;
      CHECK_LINE(wk_shard_decode_keeper_status(body, len, &k) && k.unconfirmed == back, v.at[i]);
      wk_shard_line line = {.kind = WK_SHARD_LINE_UNCONFIRMED};
      char text[64];
      CHECK_STR(wk_shard_line_format(&line, text, sizeof text), "unconfirmed", "line");
      CHECK(wk_shard_line_blocks(&line));
      wk_shard_report r = {0};
      r.lines = &line;
      r.line_count = 1;
      wk_shard_step *steps = NULL;
      size_t count = 0;
      wk_shard_error err;
      CHECK(!wk_shard_repair_plan(&M, &r, &steps, &count, &err) && err.kind == WK_SHARD_REFUSED &&
            strstr(err.message, "the Rust or the TypeScript SDK") != NULL);
      wk_shard_keeper_status_free(&k);
      free(body);
    }
    free(own);
  }
  CHECK(seen > 1);
  lines_free(&v);
}

static void test_repair_vectors(void) {
  lines v = vectors("shard/repair-vectors.txt");
  for (size_t i = 0; i < v.count; i++) {
    char *f[5], *own;
    split(v.at[i], '|', f, 5, &own);
    report_parts p;
    report_of(&p, f);
    wk_shard_step *steps = NULL;
    size_t count = 0;
    wk_shard_error err;
    char got[4096] = "";
    if (wk_shard_repair_plan(&M, &p.r, &steps, &count, &err)) {
      char s[256];
      for (size_t k = 0; k < count; k++) {
        cat(got, sizeof got, "%s%s", k ? ";" : "", wk_shard_step_format(&steps[k], s, sizeof s));
        wk_writer w = {0};
        bool encodes = wk_shard_encode_step(&w, &steps[k]);
        bool keepers = steps[k].kind == WK_SHARD_STEP_RAISE || steps[k].kind == WK_SHARD_STEP_ABANDON;
        CHECK_LINE(encodes != keepers && (!encodes || w.len >= 16), v.at[i]);
        free(w.ptr);
      }
    } else {
      CHECK_LINE(err.kind == WK_SHARD_REFUSED, v.at[i]);
      snprintf(got, sizeof got, "refused");
    }
    CHECK_STR(got, f[4], v.at[i]);
    free(steps);
    p.r.shards = NULL, p.r.keeper = NULL, p.r.map = NULL;
    wk_shard_report_free(&p.r);
    free(own);
  }
  CHECK(v.count >= 20);
  lines_free(&v);
}

/* The repair's loop over a fake io: reports given in turn (the parts the
 * fake's, the lines the loop's to free), steps recorded, the plan
 * optionally failing. Run under the sanitizers, a report the loop leaks or
 * frees twice fails the run. */
typedef struct fake_repair {
  const char *const *specs;
  size_t count, given;
  report_parts parts[4];
  char applied[1024];
  wk_shard_error_kind plan_error; /* 0: the real plan */
  bool apply_fails;
  bool moving[4]; /* report i's shard 0 change is a move still running */
  bool wait_ok;
  int waits;
} fake_repair;

static bool shard_fail_test(wk_shard_error *err, const char *message) {
  err->kind = WK_SHARD_CALL;
  snprintf(err->message, sizeof err->message, "%s", message);
  return false;
}

static bool fake_repair_report(void *ctx, wk_shard_report *out, wk_shard_error *err) {
  fake_repair *f = ctx;
  if (f->given == f->count) return shard_fail_test(err, "a report too many");
  char *g[5], *own;
  split(f->specs[f->given], '|', g, 5, &own);
  report_of(&f->parts[f->given], g);
  free(own);
  if (f->moving[f->given]) f->parts[f->given].views[0].change.kind = "move";
  *out = f->parts[f->given++].r;
  return true;
}

static bool fake_repair_apply(void *ctx, const wk_shard_step *s, wk_shard_error *err) {
  fake_repair *f = ctx;
  char text[256];
  cat(f->applied, sizeof f->applied, "%s%s", f->applied[0] ? ";" : "", wk_shard_step_format(s, text, sizeof text));
  if (f->apply_fails) return shard_fail_test(err, "apply failed");
  return true;
}

static bool fake_repair_wait(void *ctx) {
  fake_repair *f = ctx;
  f->waits++;
  return f->wait_ok;
}

static bool fake_repair_plan(void *ctx, const wk_shard_names *n, const wk_shard_report *r, wk_shard_step **steps,
                             size_t *count, wk_shard_error *err) {
  fake_repair *f = ctx;
  if (!f->plan_error) return wk_shard_repair_plan(n, r, steps, count, err);
  err->kind = f->plan_error;
  snprintf(err->message, sizeof err->message, "the plan failed");
  return false;
}

/* Runs the loop over specs; *out the last report (freed here, after the
 * caller's checks, by repair_done). */
static bool repair_loop(fake_repair *f, const char *const *specs, size_t count, wk_shard_report *out,
                        wk_shard_error *err) {
  memset(f, 0, sizeof *f);
  f->specs = specs, f->count = count;
  wk_shard_repair_io io = {fake_repair_report, fake_repair_apply, fake_repair_wait, fake_repair_plan, f};
  return wk_shard_repair_run(&M, &io, out, err);
}

/* A repair refuses before its first step what it cannot compare, clean or
 * not. */
static void test_repair_behind_vectors(void) {
  lines v = vectors("shard/repair-behind-vectors.txt");
  fake_repair *f = calloc(1, sizeof *f);
  for (size_t i = 0; i < v.count; i++) {
    const char *bar = strrchr(v.at[i], '|');
    const char *two[] = {v.at[i], v.at[i]};
    wk_shard_report out;
    wk_shard_error err = {0};
    bool ok = repair_loop(f, two, 2, &out, &err);
    char got[128] = "goes on";
    unsigned long long n, to;
    char sp[48];
    if (!ok) {
      CHECK_LINE(err.kind == WK_SHARD_REFUSED && strstr(err.message, "does not compare them: run the repair of the Rust"),
                 v.at[i]);
      CHECK_LINE(sscanf(err.message, "shard %llu has rows in %47[^,], which the map gives to shard %llu", &n, sp, &to) == 3,
                 v.at[i]);
      snprintf(got, sizeof got, "%llu %s %llu", n, sp, to);
      CHECK_STR(f->applied, "", v.at[i]);
    } else {
      wk_shard_report_free(&out);
    }
    CHECK_STR(got, bar + 1, v.at[i]);
  }
  CHECK(v.count == 11);
  free(f);
  lines_free(&v);
}

static bool report_empty(const wk_shard_report *r) {
  return !r->lines && !r->line_count && !r->shards && !r->keeper && !r->map && !r->mem_;
}

static void test_repair_loop_on_a_clean_report(void) {
  /* Clean: a copy in progress, the keeper granting, its target holding a
   * copy (#835); its plan acts. */
  const char *acting = "1|0-8000000000000000:serving,8000000000000000-max:serving/src:6:copying:8000000000000000-"
                       "max:1;8000000000000000-max:incoming/tgt:6:incoming:8000000000000000-max:0:0|0-max:0|6:0/5";
  /* Clean, nothing in progress: its plan raises the counters only. */
  const char *raise = "1|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,"
                      "8000000000000000-max:1|-/1";
  /* Clean, a shard not held: its plan is refused. */
  const char *refused = "1|0-8000000000000000:serving;~8000000000000000-max:serving|0-8000000000000000:0,"
                        "8000000000000000-max:1|-/1";
  const char *unclean = "-|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,"
                        "8000000000000000-max:1|-/1";
  fake_repair *f = calloc(1, sizeof *f);
  wk_shard_report out;
  wk_shard_error err;
  /* Each is clean but the last. */
  const char *all[] = {acting, raise, refused, unclean};
  for (size_t i = 0; i < 4; i++) {
    char *g[5], *own;
    split(all[i], '|', g, 5, &own);
    report_of(&f->parts[0], g);
    CHECK_LINE(wk_shard_report_clean(&f->parts[0].r) == (i < 3), all[i]);
    wk_shard_report_free(&f->parts[0].r);
    free(own);
  }
  /* An acting plan is applied, then the next report, raise only, returned. */
  const char *two[] = {acting, raise};
  CHECK(repair_loop(f, two, 2, &out, &err));
  CHECK_STR(f->applied, "raise op=6 shard=2;adopt 0 6 forget;aside 1 8000000000000000-max end 6", "acting");
  CHECK(f->given == 2 && out.shards == f->parts[1].ptrs && out.line_count == f->parts[1].r.line_count);
  wk_shard_report_free(&out);
  /* Raise only: applied once, and the report read again after it. */
  const char *once[] = {raise, raise};
  CHECK(repair_loop(f, once, 2, &out, &err));
  CHECK_STR(f->applied, "raise op=1 shard=2", "raise only");
  CHECK(f->given == 2 && out.shards == f->parts[1].ptrs);
  wk_shard_report_free(&out);
  /* What happened meanwhile is in it, and the repair goes on. */
  const char *meanwhile[] = {raise, acting, raise};
  CHECK(repair_loop(f, meanwhile, 3, &out, &err));
  CHECK_STR(f->applied,
            "raise op=1 shard=2;raise op=6 shard=2;adopt 0 6 forget;aside 1 8000000000000000-max end 6",
            "meanwhile");
  CHECK(f->given == 3 && out.shards == f->parts[2].ptrs);
  wk_shard_report_free(&out);
  /* A refused plan: returned, nothing applied. */
  CHECK(repair_loop(f, &refused, 1, &out, &err));
  CHECK_STR(f->applied, "", "refused");
  CHECK(out.shards == f->parts[0].ptrs && !out.shards[1]->held);
  wk_shard_report_free(&out);
  /* Any other plan error is raised (#850), not taken for a clean map: the
   * report freed, *out empty. */
  const wk_shard_error_kind kinds[] = {WK_SHARD_INVALID, WK_SHARD_STORAGE};
  for (size_t i = 0; i < 2; i++) {
    memset(f, 0, sizeof *f);
    f->specs = &raise, f->count = 1, f->plan_error = kinds[i];
    wk_shard_repair_io io = {fake_repair_report, fake_repair_apply, fake_repair_wait, fake_repair_plan, f};
    err.kind = WK_SHARD_CLOSED;
    CHECK(!wk_shard_repair_run(&M, &io, &out, &err));
    CHECK(err.kind == kinds[i] && strcmp(err.message, "the plan failed") == 0);
    CHECK(report_empty(&out) && f->given == 1);
    CHECK_STR(f->applied, "", "plan error");
  }
  /* Unclean, a refused plan is raised as before. */
  CHECK(!repair_loop(f, &unclean, 1, &out, &err));
  CHECK(err.kind == WK_SHARD_REFUSED && report_empty(&out));
  /* A step that fails: raised, the report and the plan freed. */
  memset(f, 0, sizeof *f);
  f->specs = &acting, f->count = 1, f->apply_fails = true;
  wk_shard_repair_io io = {fake_repair_report, fake_repair_apply, fake_repair_wait, NULL, f};
  CHECK(!wk_shard_repair_run(&M, &io, &out, &err));
  CHECK(err.kind == WK_SHARD_CALL && report_empty(&out));
  CHECK_STR(f->applied, "raise op=6 shard=2", "apply fails");
  /* No report: raised, nothing to free. */
  CHECK(!repair_loop(f, NULL, 0, &out, &err));
  CHECK(err.kind == WK_SHARD_CALL && report_empty(&out));
  /* The same plan twice: the second report returned, the first freed. */
  const char *both = "1|0-max:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1";
  const char *again[] = {both, both};
  CHECK(repair_loop(f, again, 2, &out, &err));
  CHECK_STR(f->applied, "raise op=1 shard=2;aside 0 8000000000000000-max", "repeated");
  CHECK(f->given == 2 && out.shards == f->parts[1].ptrs && !wk_shard_report_clean(&out));
  wk_shard_report_free(&out);
  /* A move still running: waited for, then the next report planned. */
  const char *moved[] = {acting, raise, raise};
  memset(f, 0, sizeof *f);
  f->specs = moved, f->count = 3, f->moving[0] = true, f->wait_ok = true;
  io = (wk_shard_repair_io){fake_repair_report, fake_repair_apply, fake_repair_wait, NULL, f};
  CHECK(wk_shard_repair_run(&M, &io, &out, &err));
  CHECK(f->waits == 1 && f->given == 3 && out.shards == f->parts[2].ptrs);
  CHECK_STR(f->applied, "raise op=1 shard=2", "moving");
  wk_shard_report_free(&out);
  /* ... and its time out: not built, the report freed, *out empty. */
  memset(f, 0, sizeof *f);
  f->specs = moved, f->count = 1, f->moving[0] = true;
  io = (wk_shard_repair_io){fake_repair_report, fake_repair_apply, fake_repair_wait, NULL, f};
  CHECK(!wk_shard_repair_run(&M, &io, &out, &err));
  CHECK(err.kind == WK_SHARD_NOT_BUILT && f->waits == 1 && report_empty(&out));
  free(f);
}

/* ------------------------------------------------- names, cuts, steps */

static void test_names_and_widest_cut(void) {
  const char *addrs[] = {"kv/users.0", "kv/users.12", "kv/users.012", "kv/users.", "kv/users.x",
                         "kv/users.9223372036854775808", "kv/users.9223372036854775807", "kv/people.1"};
  const bool want[] = {true, true, false, false, false, false, true, false};
  for (int i = 0; i < 8; i++) {
    uint64_t n;
    CHECK_LINE(wk_shard_number(&USERS, addrs[i], strlen(addrs[i]), &n) == want[i], addrs[i]);
  }
  wk_shard_names bad1 = {"kv", "Users", "directory"}, bad2 = {"k/v", "users", "directory"},
                 bad3 = {"kv", "users", ""};
  CHECK(!wk_shard_names_valid(&bad1) && !wk_shard_names_valid(&bad2) && !wk_shard_names_valid(&bad3));
  CHECK(wk_shard_names_valid(&USERS));
  char a[WK_SHARD_ADDRESS_LEN];
  CHECK_STR(wk_shard_address(&USERS, 3, a), "kv/users.3", "address");
  CHECK_STR(wk_shard_keeper_address(&USERS, a), "kv/users", "keeper");
  CHECK_STR(wk_shard_directory_address(&USERS, a), "directory/shard:users", "directory");
  test_map t;
  uint64_t lo, at;
  map_of_spans(&t, "0-8000000000000000:0,8000000000000000-max:1", 1);
  CHECK(wk_shard_widest_cut(&t.map, &lo, &at) && lo == 0 && at == 1ull << 62);
  map_of_spans(&t, "0-4000000000000000:0,4000000000000000-max:1", 1);
  CHECK(wk_shard_widest_cut(&t.map, &lo, &at) && lo == 1ull << 62 && at == (1ull << 62) + ((1ull << 63) - (1ull << 61)));
  map_of_spans(&t, "0-1:0,1-max:1", 1);
  CHECK(wk_shard_widest_cut(&t.map, &lo, &at));
}

static void test_next_boundary_step(void) {
  test_map three, after;
  map_of_spans(&three, "0-40:0,40-80:1,80-max:2", 1);
  map_of_spans(&after, "0-20:0,20-40:3,40-80:1,80-max:2", 1);
  struct {
    const wk_directory_map *m;
    const char *src, *tgt;
    uint64_t lo, at;
    wk_shard_boundary_step want;
    wk_shard_error_kind err;
  } cases[] = {
      {&three.map, NULL, NULL, 0, 0x40, {true, false, 0, 0, false}, WK_SHARD_OK},
      {&three.map, NULL, NULL, 0, 0x20, {false, false, 0, 0x20, false}, WK_SHARD_OK},
      {&three.map, NULL, NULL, 0, 0x60, {false, false, 0x40, 0x60, false}, WK_SHARD_OK},
      {&three.map, NULL, NULL, 0, 0x80, {false, true, 0x40, 0, false}, WK_SHARD_OK},
      {&after.map, "kv/m.0", "kv/m.3", 0, 0x20, {false, true, 0x20, 0, true}, WK_SHARD_OK},
      {&three.map, NULL, NULL, 0, 0x81, {0}, WK_SHARD_INVALID},
      {&three.map, NULL, NULL, 0x80, 0x90, {0}, WK_SHARD_INVALID},
      {&three.map, NULL, NULL, 5, 0x90, {0}, WK_SHARD_REFUSED},
  };
  for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
    wk_shard_boundary_step got;
    wk_shard_error err;
    bool ok = wk_shard_next_boundary_step(cases[i].m, cases[i].src, cases[i].tgt, cases[i].lo, cases[i].at, &got, &err);
    if (cases[i].err != WK_SHARD_OK) {
      CHECK(!ok && err.kind == cases[i].err);
      continue;
    }
    CHECK(ok && got.done == cases[i].want.done && got.merge == cases[i].want.merge && got.lo == cases[i].want.lo &&
          got.at == cases[i].want.at && got.keep_right == cases[i].want.keep_right);
  }
}

static void test_policy(void) {
  wk_shard_policy p = wk_shard_default_policy();
  CHECK(wk_shard_policy_check(&p) == NULL);
  p.merge_below = p.split_above;
  CHECK_STR(wk_shard_policy_check(&p) ? wk_shard_policy_check(&p) : "", "merge_below must be at most half of split_above", "policy");
  p = wk_shard_default_policy();
  p.interval_ms = 1000;
  p.gap_ms = 1000;
  CHECK_STR(wk_shard_policy_check(&p) ? wk_shard_policy_check(&p) : "", "interval must be 1 min to 1 h", "policy");
  wk_writer w = {0};
  wk_shard_encode_auto(&w, NULL);
  CHECK_STR(hex_of(w.ptr, w.len), "0000000000000000", "auto off");
  w.len = 0;
  p = wk_shard_default_policy();
  wk_shard_encode_auto(&w, &p);
  CHECK(w.len == 80);
  free(w.ptr);
  /* A status: stopped, its reason, a policy, a reading. */
  wk_writer s = {0};
  wk_write_u64(&s, 2);
  wk_write_bytes(&s, "flaps", 5);
  wk_write_bytes(&s, "two 0-max 0,1", 13);
  wk_write_u64(&s, 77);
  wk_write_u64(&s, 1);
  uint64_t fields[9] = {300000, 64 << 20, 16 << 20, 6, 600000, 64, 0, 3, 0};
  for (int i = 0; i < 9; i++) wk_write_u64(&s, fields[i]);
  wk_write_u64(&s, 99);
  wk_write_bytes(&s, "idle", 4);
  wk_shard_auto_status st;
  CHECK(wk_shard_decode_auto_status(s.ptr, s.len, &st) && strcmp(st.state, "stopped") == 0 &&
        strcmp(st.reason, "flaps") == 0 && st.stopped_at == 77 && st.has_policy && st.policy.max_shards == 64 &&
        st.last_at == 99 && strcmp(st.found, "idle") == 0);
  wk_shard_auto_status_free(&st);
  CHECK(!wk_shard_decode_auto_status(s.ptr, s.len - 1, &st));
  free(s.ptr);
}

/* -------------------------------------------------------- the admin */

static wk_writer keeper_status_body, view_body, status_body;

static void admin_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  const char *op = strrchr(c->path, '/') + 1;
  const wk_writer *from = NULL;
  if (strcmp(c->address, "kv/m") == 0 && strcmp(op, "status") == 0) from = &keeper_status_body;
  else if (strcmp(c->address, "kv/m") == 0 && strcmp(op, "policy") == 0) r->status = 404, text_body(r, "not a shard path\n");
  else if (strcmp(c->address, "kv/m.0") == 0 && strcmp(op, "inspect") == 0) from = &view_body;
  else if (strcmp(c->address, "kv/m.1") == 0 && strcmp(op, "inspect") == 0) r->status = 404, text_body(r, "not a shard path\n");
  else if (strcmp(op, "status") == 0) from = &status_body;
  else if (strcmp(c->address, "kv/m.0") == 0 && strcmp(op, "cancel") == 0) text_body(r, "cancelling");
  else r->status = 500;
  if (from)
    for (size_t i = 0; i < from->len; i++) {
      if (r->body.len == r->body.cap) wk_write_u64(&r->body, 0), r->body.len -= 8;
      r->body.ptr[r->body.len++] = from->ptr[i];
    }
}

static void test_admin_summary_and_status(void) {
  /* The keeper: grant 7 from kv/m.0 to kv/m.1. */
  keeper_status_body = (wk_writer){0};
  wk_write_u64(&keeper_status_body, 1);
  wk_write_u64(&keeper_status_body, 7);
  wk_write_bytes(&keeper_status_body, "kv/m.0", 6);
  wk_write_bytes(&keeper_status_body, "kv/m.1", 6);
  wk_write_bytes(&keeper_status_body, "granted", 7);
  wk_write_u64(&keeper_status_body, 100);
  wk_write_u64(&keeper_status_body, 0);
  wk_write_u64(&keeper_status_body, 6);
  wk_write_u64(&keeper_status_body, 0);
  /* A shard's status: no change, no outcomes. */
  status_body = (wk_writer){0};
  wk_write_u64(&status_body, 0);
  wk_write_u64(&status_body, 0);
  /* kv/m.0's inspect: held, one range, 3 rows of 30 bytes (n + 1). */
  view_body = (wk_writer){0};
  uint64_t head[] = {1, 2, 4, 3, 1, 0, 1, 1ull << 63};
  for (int i = 0; i < 8; i++) wk_write_u64(&view_body, head[i]);
  wk_write_bytes(&view_body, "serving", 7);
  uint64_t tail[] = {0, 2, 4, 31, 0};
  for (int i = 0; i < 5; i++) wk_write_u64(&view_body, tail[i]);

  test_map t;
  map_of(&t, "0:kv/m.0;8000000000000000:kv/m.1", ';', "", 2);
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  fio.m = t;
  fio.m.map.entries = fio.m.entries;
  wk_shard_io io = io_of(&fio);
  wk_shard_admin a = wk_shard_admin_of("kv", "m");
  a.io = &io;
  wk_shard_error err;
  wk_shard_admin_status st;
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_summary(&a, &st, &err) && st.keeper.has_current && st.keeper.current.op == 7 &&
        st.map.count == 2 && !st.has_source && st.shard_count == 0);
  /* A keeper without a policy route reads as off. */
  CHECK(st.has_auto && strcmp(st.auto_status.state, "off") == 0);
  CHECK(fake.count == 2 && strcmp(fake.calls[0].path, "/wasmkeep-shard/v1/status") == 0 &&
        strcmp(fake.calls[1].path, "/wasmkeep-shard/v1/policy") == 0 && fio.lookups == 1);
  wk_shard_admin_status_free(&st);
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_source(&a, &st, &err) && st.has_source && fake.count == 2 &&
        strcmp(fake.calls[1].address, "kv/m.0") == 0);
  wk_shard_admin_status_free(&st);
  /* A cancel is for the change that it names, and no other. */
  bool cancelled = true;
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_cancel(&a, 6, &cancelled, &err) && !cancelled && fake.count == 1);
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_cancel(&a, 7, &cancelled, &err) && cancelled && fake.count == 2 &&
        strcmp(fake.calls[1].address, "kv/m.0") == 0);
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_sizes(&a, &st, &err) && st.shard_count == 2 && st.shards[0].rows == 3 && fake.count == 2);
  wk_shard_admin_status_free(&st);
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_get_status(&a, &st, &err) && st.has_source && st.shard_count == 2 && st.shards[0].has_size &&
        st.shards[0].rows == 3 && st.shards[0].bytes == 30 && !st.shards[1].has_size);
  const char *want[] = {"kv/m status", "kv/m.0 status", "kv/m.0 inspect", "kv/m.1 inspect"};
  CHECK(fake.count == 4);
  for (int i = 0; i < 4 && i < fake.count; i++) {
    char got[600];
    snprintf(got, sizeof got, "%s %s", fake.calls[i].address, strrchr(fake.calls[i].path, '/') + 1);
    CHECK_STR(got, want[i], "status");
  }
  wk_shard_admin_status_free(&st);
  wk_shard_auto_status auto_status;
  fake_reset(admin_answer, NULL);
  CHECK(wk_shard_admin_policy(&a, &auto_status, &err) && strcmp(auto_status.state, "off") == 0);
  wk_shard_auto_status_free(&auto_status);
  /* Invalid names: refused before any call. */
  wk_shard_admin bad = wk_shard_admin_of("kv", "M");
  fake_reset(admin_answer, NULL);
  uint64_t have;
  CHECK(!wk_shard_admin_setup(&bad, 2, &have, &err) && err.kind == WK_SHARD_INVALID && fake.count == 0);
  CHECK(!wk_shard_admin_setup(&a, 0, &have, &err) && err.kind == WK_SHARD_INVALID && fake.count == 0);
  free(keeper_status_body.ptr);
  free(status_body.ptr);
  free(view_body.ptr);
  fake_reset(NULL, NULL);
}


/* ADR 0058, section 4: a keeper that has no map yet may ask back whether the
 * map has lived, and one that is set up asks for nothing more. */
typedef struct first_shard {
  bool asks;
  uint16_t status;
  int says; /* -1: no body */
} first_shard;

static void setup_answer(int index, const call_seen *c, reply *r) {
  const first_shard *f = fake.ctx;
  (void)index;
  if (strstr(c->path, "/lived")) {
    CHECK_STR(c->address, "kv/m.0", "lived");
    r->status = f->status;
    if (f->says >= 0) wk_write_u64(&r->body, (uint64_t)f->says);
    return;
  }
  CHECK_STR(c->address, "kv/m", "setup");
  static const char ask[] = "ask the first shard whether the map has lived, then set up again\n";
  size_t plain = 8 + 4 + strlen("directory");
  if (f->asks && c->body.len == plain) {
    r->status = 409;
    text_body(r, ask);
    return;
  }
  r->status = 200;
  wk_write_u64(&r->body, 1);
}

static void test_setup_brings_the_first_shards_word(void) {
  static first_shard cases[] = {{false, 0, -1}, {true, 200, 0}, {true, 200, 1}, {true, 404, -1}, {true, 503, -1}};
  const int calls[] = {1, 3, 3, 3, 2}, word[] = {0, 0, 1, 1, 0};
  wk_shard_admin a = wk_shard_admin_of("kv", "m");
  for (int i = 0; i < 5; i++) {
    wk_shard_error err = {0};
    uint64_t have = 0;
    fake_reset(setup_answer, &cases[i]);
    bool ok = wk_shard_admin_setup(&a, 1, &have, &err);
    CHECK(ok == (i != 4) && fake.count == calls[i]);
    if (calls[i] == 3) CHECK(have == 1 && fake.calls[2].body.len == 29 && fake.calls[2].body.ptr[28] == word[i]);
  }
  fake_reset(NULL, NULL);
}

/* ------------------------------------------------ review fixes (0.17) */

/* A report line is formatted inside its buffer, whatever its size (a
 * heap buffer of exactly `size` bytes, so the sanitizer sees any write or
 * read past it). */
static void test_line_format_bounds(void) {
  const uint64_t shards[] = {1, 22, 333, 4444};
  wk_shard_line l;
  memset(&l, 0, sizeof l);
  l.kind = WK_SHARD_LINE_TWO;
  l.span = span_of("0-max");
  l.shards = shards;
  l.shard_count = 4;
  char want[128];
  CHECK(wk_shard_line_format(&l, want, sizeof want) == want);
  CHECK_STR(want, "two 0-max 1,22,333,4444", "two");
  /* Size 0: nothing written, nothing read (a buffer with no terminator). */
  char *raw = malloc(1);
  raw[0] = 'x';
  CHECK(wk_shard_line_format(&l, raw, 0) == raw && raw[0] == 'x');
  free(raw);
  size_t full = strlen(want);
  for (size_t size = 1; size <= full + 2; size++) {
    char *buf = malloc(size);
    memset(buf, 'x', size);
    CHECK(wk_shard_line_format(&l, buf, size) == buf);
    size_t n = size - 1 < full ? size - 1 : full;
    CHECK(buf[n] == 0 && memcmp(buf, want, n) == 0);
    free(buf);
  }
  /* Every other kind, on a one-byte and a zero-length buffer. */
  for (int kind = WK_SHARD_LINE_NO_NUMBER; kind <= WK_SHARD_LINE_STALE; kind++) {
    l.kind = (wk_shard_line_kind)kind;
    l.target = "kv/m.1";
    l.named = "kv/m.2";
    l.step = "sealed";
    char *one = malloc(1);
    one[0] = 'x';
    CHECK(wk_shard_line_format(&l, one, 1) == one && one[0] == 0);
    one[0] = 'x';
    wk_shard_line_format(&l, one, 0);
    CHECK(one[0] == 'x');
    free(one);
  }
}

/* The policy's bounds are the directory's: max_shards up to
 * WK_DIRECTORY_MAX_ENTRIES (ADR 0049), as the Rust SDK checks. */
static void test_policy_bounds(void) {
  wk_shard_policy p = wk_shard_default_policy();
  CHECK(p.max_shards == 64 && wk_shard_policy_check(&p) == NULL);
  p.max_shards = 65;
  CHECK(wk_shard_policy_check(&p) == NULL);
  p.max_shards = WK_DIRECTORY_MAX_ENTRIES;
  CHECK(wk_shard_policy_check(&p) == NULL);
  p.max_shards = WK_DIRECTORY_MAX_ENTRIES + 1;
  CHECK_STR(wk_shard_policy_check(&p) ? wk_shard_policy_check(&p) : "", "max_shards must be 1 to 4096", "over");
  p.max_shards = 0;
  CHECK(wk_shard_policy_check(&p) != NULL);
}

/* A hint with an embedded NUL names no shard: the client does not follow
 * the part before the NUL. */
static void nul_hint_answer(int index, const call_seen *c, reply *r) {
  (void)c;
  if (index == 0) {
    r->status = 409;
    wk_write_bytes(&r->body, "moved", 5);
    wk_write_u64(&r->body, 9);
    wk_write_bytes(&r->body, "kv/users.3\0suffix", 17);
    return;
  }
  wk_write_u64(&r->body, 3);
}

static void test_nul_hint(void) {
  wk_writer w = {0};
  wk_write_bytes(&w, "moved", 5);
  wk_write_u64(&w, 9);
  wk_write_bytes(&w, "kv/users.3\0suffix", 17);
  wk_shard_refusal a;
  CHECK(wk_shard_parse_refusal(409, w.ptr, w.len, &a) && a.moved && a.version == 9 && a.hint.len == 0);
  free(w.ptr);
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  two_shards(&fio.m);
  wk_shard_io io = io_of(&fio);
  wk_kv_map c = wk_kv_map_client("kv", "users");
  wk_kv_map_route_shape(&c, 2);
  c.io = &io;
  fake_reset(nul_hint_answer, NULL);
  uint64_t version = 0;
  wk_kv_error err;
  CHECK(wk_kv_map_put(&c, wk_str("a"), wk_str(""), &version, &err) && version == 3);
  CHECK(fake.count == 2 && strcmp(fake.calls[1].address, "kv/users.3") != 0 && fio.lookups == 1);
  wk_kv_map_free(&c);
  fake_reset(NULL, NULL);
}

/* A snapshot route owns its map: copies are deep, a refresh and a change of
 * route free what the client held, and the sanitizer sees any leak, use after
 * free or double free. */
static void moved_once_answer(int index, const call_seen *c, reply *r) {
  (void)c;
  if (index == 0) {
    r->status = 409;
    wk_write_bytes(&r->body, "moved", 5);
    wk_write_u64(&r->body, 9);
    wk_write_bytes(&r->body, "", 0);
    return;
  }
  wk_write_u64(&r->body, 4);
}

static void test_snapshot_ownership(void) {
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  two_shards(&fio.m);
  wk_shard_io io = io_of(&fio);
  test_map old;
  map_of(&old, "0:kv/users.0;8000000000000000:kv/users.1", ';', "", 1);
  wk_kv_map c = wk_kv_map_client("kv", "users");
  c.io = &io;
  wk_kv_map_route_snapshot(&c, &old.map);
  CHECK(c.route == WK_SHARD_ROUTE_SNAPSHOT && c.has_snapshot && c.snapshot.entries != old.map.entries);
  wk_kv_map copy = wk_kv_map_copy(&c);
  CHECK(copy.has_snapshot && copy.snapshot.entries != c.snapshot.entries && copy.snapshot.version == 1);
  /* A refresh on one (the shard says the map moved past it) leaves the other whole. */
  fake_reset(moved_once_answer, NULL);
  uint64_t version = 0;
  wk_kv_error err;
  CHECK(wk_kv_map_put(&c, wk_str("a"), wk_str(""), &version, &err) && version == 4);
  CHECK(c.snapshot.version == 2 && fio.lookups >= 1);
  CHECK(copy.snapshot.version == 1 && copy.snapshot.count == 2 && strcmp(copy.snapshot.entries[1].target, "kv/users.1") == 0);
  /* Freeing one leaves the other usable. */
  wk_kv_map_free(&c);
  CHECK(!c.has_snapshot);
  fake_reset(moved_once_answer, NULL);
  CHECK(wk_kv_map_put(&copy, wk_str("a"), wk_str(""), &version, &err) && version == 4);
  /* A snapshot taken from the client's own map, and a change of route, free the old one. */
  wk_kv_map_route_snapshot(&copy, &copy.snapshot);
  CHECK(copy.has_snapshot && copy.snapshot.count == 2);
  wk_kv_map_route_shape(&copy, 2);
  CHECK(!copy.has_snapshot && copy.route == WK_SHARD_ROUTE_SHAPE);
  wk_kv_map_route_snapshot(&copy, &old.map);
  wk_kv_map_route_directory(&copy);
  CHECK(!copy.has_snapshot && copy.route == WK_SHARD_ROUTE_DIRECTORY);
  wk_kv_map_free(&copy);
  wk_kv_map_free(&copy);
  fake_reset(NULL, NULL);
}

/* A mapped listing keeps at most `limit` keys between pages, and refuses a
 * page past what was asked. */
#define LIST_SHARDS 8
static struct {
  wk_kv_keys *out;
  size_t most;
  uint32_t per_page, key_len;
  int mode; /* 0 normal, 1 one key too many, 2 a key too long, 3 a page cut short */
} lst;

static void many_list_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  if (lst.out && lst.out->count > lst.most) lst.most = lst.out->count;
  int shard = atoi(strrchr(c->address, '.') + 1);
  bool last = shard == LIST_SHARDS - 1;
  wk_write_u64(&r->body, 1);
  wk_write_u64(&r->body, (uint64_t)shard << 61);
  if (last) wk_write_u64(&r->body, 0), wk_write_u64(&r->body, 0);
  else wk_write_u64(&r->body, 1), wk_write_u64(&r->body, (uint64_t)(shard + 1) << 61);
  wk_writer keys = {0};
  uint32_t n = lst.per_page + (lst.mode == 1);
  wk_write_u64(&keys, n);
  /* Mode 3: the count says one more key than the page holds, after some decoded. */
  for (uint32_t j = 0; j < n - (lst.mode == 3); j++) {
    char key[2048];
    size_t len = lst.mode == 2 ? WK_KV_MAX_KEY_LEN + 1 : lst.key_len;
    snprintf(key, sizeof key, "k%02u%d", j, shard);
    memset(key + strlen(key), 'z', len - strlen(key));
    wk_write_bytes(&keys, key, len);
  }
  wk_write_bytes(&r->body, keys.ptr, keys.len);
  free(keys.ptr);
}

static void test_mapped_list_bounded(void) {
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  char spec[1024] = "";
  for (int i = 0; i < LIST_SHARDS; i++)
    cat(spec, sizeof spec, "%s%llx:kv/users.%d", i ? ";" : "", (unsigned long long)i << 61, i);
  map_of(&fio.m, spec, ';', "", 2);
  wk_shard_io io = io_of(&fio);
  wk_kv_map c = wk_kv_map_client("kv", "users");
  c.io = &io;
  wk_kv_keys keys;
  wk_kv_error err;
  memset(&lst, 0, sizeof lst);
  lst.out = &keys;
  lst.per_page = 5;
  lst.key_len = 6;
  keys.keys = NULL;
  keys.count = 0;
  fake_reset(many_list_answer, NULL);
  CHECK(wk_kv_map_list(&c, wk_str(""), NULL, 5, &keys, &err) && keys.count == 5);
  /* The 5 smallest of 40: k00 of shards 0 to 4. */
  for (size_t i = 0; i < keys.count && i < 5; i++) {
    char want[8];
    snprintf(want, sizeof want, "k00%zu", i);
    CHECK(keys.keys[i].len == 6 && memcmp(keys.keys[i].ptr, want, 4) == 0);
  }
  CHECK(fake.count == LIST_SHARDS && lst.most <= 5 && many_most == LIST_SHARDS);
  wk_kv_keys_free(&keys);
  /* A shard that answers more than the limit, or a key no store holds, is no answer. */
  for (int mode = 1; mode <= 3; mode++) {
    lst.mode = mode;
    lst.most = 0;
    fake_reset(many_list_answer, NULL);
    CHECK(!wk_kv_map_list(&c, wk_str(""), NULL, 5, &keys, &err) && err.kind == WK_KV_REFUSED && keys.count == 0);
  }
  /* Keys at the limit's length are fine. */
  lst.mode = 0;
  lst.key_len = WK_KV_MAX_KEY_LEN;
  fake_reset(many_list_answer, NULL);
  CHECK(wk_kv_map_list(&c, wk_str(""), NULL, 5, &keys, &err) && keys.count == 5 && keys.keys[0].len == WK_KV_MAX_KEY_LEN);
  wk_kv_keys_free(&keys);
  wk_kv_map_free(&c);
  fake_reset(NULL, NULL);
}

/* ---------------------------------- what each client says of an answer */

static const char *said_answer;

/* The answer of client-error-vectors.txt: `<status>[?] <body>`, or
 * `call:<case>[:<detail>]`. */
static void said_reply(int index, const call_seen *c, reply *r) {
  (void)index, (void)c;
  const char *a = said_answer;
  if (strncmp(a, "call:", 5) == 0) {
    static char kind[32];
    size_t n = strcspn(a + 5, ":");
    snprintf(kind, sizeof kind, "%.*s", (int)n, a + 5);
    r->fail = true;
    r->fail_kind = kind;
    r->fail_message = a[5 + n] ? a + 6 + n : "";
    return;
  }
  char *body;
  r->status = (uint16_t)strtoul(a, &body, 10);
  if (*body == '?') {
    r->headers[r->header_count++] = (wk_header){"X-WasmKeep-Outcome", "unknown"};
    body++;
  }
  body++;
  wk_bytes copy = wk_bytes_dup(body, strlen(body));
  r->body.ptr = (uint8_t *)copy.ptr;
  r->body.len = r->body.cap = copy.len;
}

static void test_client_error_vectors(void) {
  static const char *const kv_kinds[] = {[WK_KV_CONFLICT] = "conflict", [WK_KV_KEY_TOO_LONG] = "key-too-long",
                                         [WK_KV_STORAGE] = "storage",   [WK_KV_CALL] = "call",
                                         [WK_KV_REFUSED] = "refused",   [WK_KV_CLOSED] = "closed"};
  static const char *const queue_kinds[] = {[WK_QUEUE_STORAGE] = "storage", [WK_QUEUE_CALL] = "call",
                                            [WK_QUEUE_REFUSED] = "refused"};
  static const char *const workflow_kinds[] = {[WK_WORKFLOW_UNKNOWN] = "unknown", [WK_WORKFLOW_FINISHED] = "finished",
                                               [WK_WORKFLOW_CALL] = "call", [WK_WORKFLOW_REFUSED] = "refused"};
  lines v = vectors("client-error-vectors.txt");
  for (size_t i = 0; i < v.count; i++) {
    char *f[4], *own, kind[32] = "";
    split(v.at[i], '|', f, 4, &own);
    said_answer = f[1];
    fake_reset(said_reply, NULL);
    const char *text = "";
    wk_kv_error ke;
    wk_queue_error qe;
    wk_workflow_error we;
    wk_aggregate_error ae;
    wk_directory_error de;
    wk_shard_error se;
    bool ok = true;
    if (strcmp(f[0], "kv") == 0) {
      wk_kv kv = wk_kv_client("kv", 1);
      uint64_t version;
      char key[1026] = "k";
      if (strcmp(f[2], "key-too-long") == 0) memset(key, 'k', 1025);
      if (strcmp(f[2], "closed") == 0) {
        fake_io fio;
        memset(&fio, 0, sizeof fio);
        two_shards(&fio.m);
        wk_shard_io io = io_of(&fio);
        wk_kv_map m = wk_kv_map_client("kv", "users");
        m.retry_for_ms = 100;
        m.io = &io;
        fake_reset(closed_answer, NULL);
        ok = wk_kv_map_put(&m, wk_str("k"), wk_str("v"), &version, &ke);
        wk_kv_map_free(&m);
      } else {
        ok = wk_kv_put(&kv, wk_str(key), wk_str("v"), &version, &ke);
      }
      snprintf(kind, sizeof kind, "%s", ok ? "ok" : kv_kinds[ke.kind]);
      text = ke.message;
    } else if (strcmp(f[0], "queue") == 0) {
      wk_queue q = wk_queue_client("queue/jobs");
      uint64_t id;
      ok = wk_queue_send(&q, wk_str("m"), &id, &qe);
      snprintf(kind, sizeof kind, "%s", ok ? "ok" : queue_kinds[qe.kind]);
      text = qe.message;
    } else if (strcmp(f[0], "workflow") == 0) {
      wk_workflow w = wk_workflow_client("orders");
      wk_workflow_status s;
      ok = wk_workflow_get_status(&w, wk_str("o1"), &s, &we);
      snprintf(kind, sizeof kind, "%s", ok ? "ok" : workflow_kinds[we.kind]);
      text = we.message;
    } else if (strcmp(f[0], "aggregate") == 0) {
      wk_aggregate t = wk_aggregate_client("t");
      const char *series[] = {"s"};
      wk_aggregate_total total;
      ok = wk_aggregate_read(&t, series, 1, &total, &ae);
      snprintf(kind, sizeof kind, "%s", agg_kind(ok, &ae));
      text = ae.message;
    } else if (strcmp(f[0], "shard") == 0) {
      wk_shard_admin a = wk_shard_admin_of("kv", "m");
      wk_shard_admin_status s;
      ok = wk_shard_admin_summary(&a, &s, &se);
      snprintf(kind, sizeof kind, "%s", wk_shard_kind_name(se.kind));
      text = se.message;
    } else {
      wk_directory d = wk_directory_client("directory/d");
      wk_directory_map m;
      ok = wk_directory_entries(&d, &m, &de);
      if (de.status) snprintf(kind, sizeof kind, "%u", (unsigned)de.status);
      else snprintf(kind, sizeof kind, "call");
      text = de.message;
    }
    CHECK(!ok);
    CHECK_STR(kind, f[2], v.at[i]);
    CHECK_STR(text, f[3], v.at[i]);
    free(own);
  }
  lines_free(&v);
  fake_reset(NULL, NULL);
}

/* A listing asks at most 16 shards at once, and says which one failed. */
static void failed_list_answer(int index, const call_seen *c, reply *r) {
  (void)c;
  r->fail = index == 0;
  r->fail_kind = "timeout";
  r->fail_message = "timeout";
}

/* The range's version, from the answer's header. */
static void version_answer(int index, const call_seen *c, reply *r) {
  (void)index, (void)c;
  wk_write_u64(&r->body, 3);
  r->headers[r->header_count++] = (wk_header){"WasmKeep-Shard-Version", said_answer};
}

static void test_mapped_list_failure_and_version(void) {
  fake_io fio;
  memset(&fio, 0, sizeof fio);
  two_shards(&fio.m);
  wk_shard_io io = io_of(&fio);
  wk_kv_map c = wk_kv_map_client("kv", "users");
  c.io = &io;
  wk_kv_keys keys;
  wk_kv_error err;
  fake_reset(failed_list_answer, NULL);
  CHECK(!wk_kv_map_list(&c, wk_str(""), NULL, 5, &keys, &err) && err.kind == WK_KV_CALL);
  CHECK_STR(err.message, "listing a shard: call to kv/users.0 timed out", "a failed listing");
  static const struct {
    const char *header;
    bool has;
    uint64_t version;
  } cases[] = {{"7", true, 7}, {"18446744073709551615", true, UINT64_MAX}, {"18446744073709551616", false, 0},
               {"x", false, 0}, {"", false, 0}};
  for (size_t i = 0; i < sizeof cases / sizeof *cases; i++) {
    said_answer = cases[i].header;
    fake_reset(version_answer, NULL);
    CHECK(wk_kv_map_put(&c, wk_str("a"), wk_str("v"), NULL, &err));
    wk_kv_answered a = wk_kv_map_last_answered(&c);
    CHECK(a.shard && a.has_version == cases[i].has && a.version == cases[i].version);
  }
  wk_kv_map_free(&c);
  fake_reset(NULL, NULL);
}

/* --------------------------------------------------------------- room */

typedef struct room_case {
  size_t len[6];
  uint8_t *v[6];
  bool no_poke;
} room_case;

static void put_raw(wk_writer *w, const void *p, size_t len) {
  for (size_t i = 0; i < len; i++) {
    if (w->len == w->cap) wk_write_u64(w, 0), w->len -= 8;
    w->ptr[w->len++] = ((const uint8_t *)p)[i];
  }
}

static void room_answer(int index, const call_seen *c, reply *r) {
  (void)index;
  room_case *k = fake.ctx;
  if (strstr(c->path, "/wasmkeep-room/v1/publish")) put_raw(&r->body, k->v[1], k->len[1]);
  else if (strstr(c->path, "/wasmkeep-room/v1/history-json")) put_raw(&r->body, k->v[5], k->len[5]);
  else if (strstr(c->path, "/wasmkeep-room/v1/history")) put_raw(&r->body, k->v[3], k->len[3]);
  else if (k->no_poke) r->fail = true, r->fail_kind = "timeout";
}

/* The room's bytes, shared with every SDK: a publish and its answer, a history
 * request and its answer, the browser's page and its answer. */
static void test_room(void) {
  lines l = vectors("broadcast/unicode-vectors.txt");
  room_case k = {{0}, {0}, false};
  CHECK(l.count == 6);
  for (size_t i = 0; i < 6; i++) k.v[i] = unhex(l.at[i], &k.len[i]);
#define SENT(i, vector) \
  (fake.calls[i].body.len == k.len[vector] && memcmp(fake.calls[i].body.ptr, k.v[vector], k.len[vector]) == 0)
  wk_room room = wk_room_client("room/lobby");
  wk_room_publish_message m[] = {
      {.body = wk_str("plain"), .id = wk_str("x"), .has_id = true},
      {.body = wk_str("\xef\xbb\xbf" "body"), .id = wk_str("\xef\xbb\xbf" "x"), .has_id = true},
  };
  wk_room_position at[2], start = {1, 0};
  wk_room_error err;
  fake_reset(room_answer, &k);
  CHECK(wk_room_publish(&room, m, 2, at, &err) && at[1].e == 1 && at[1].n == 2);
  CHECK(fake.count == 2 && SENT(0, 0));
  CHECK_STR(fake.calls[1].address, "pusher/lobby", "the pusher");
  CHECK_STR(fake.calls[1].path, "/wasmkeep-pusher/v1/poke", "the poke");
  wk_room_history_page h;
  CHECK(wk_room_history(&room, &start, 2000, -1, &h, &err) && SENT(2, 2));
  CHECK(h.head.n == 2 && !h.has_lost && !h.has_reset && !h.more && h.count == 2);
  CHECK_STR(h.messages[1].id.ptr, "\xef\xbb\xbf" "x", "an id");
  CHECK_STR(h.messages[1].body.ptr, "\xef\xbb\xbf" "body", "a body");
  wk_room_history_free(&h);
  wk_call_response page;
  CHECK(wk_room_history_json(&room, &start, 256, &page, &err) && SENT(3, 4));
  CHECK(page.body.len == k.len[5] && memcmp(page.body.ptr, k.v[5], k.len[5]) == 0);
  wk_call_response_free(&page);
  /* A poke is tried three times, and never fails the publish. */
  k.no_poke = true;
  fake_reset(room_answer, &k);
  room.pusher = "push/me";
  CHECK(wk_room_publish(&room, m, 2, at, &err) && fake.count == 4);
  CHECK_STR(fake.calls[3].address, "push/me", "another pusher");
  /* What it cannot read, and a refusal. */
  k.len[1] = 16;
  CHECK(!wk_room_publish(&room, m, 2, at, &err) && err.status == 0 && err.called);
  CHECK_STR(err.message, "invalid room protocol", "a short answer");
  for (size_t n = 0; n < k.len[3]; n += 7) {
    size_t whole = k.len[3];
    k.len[3] = n;
    CHECK(!wk_room_history(&room, &start, 2000, -1, &h, &err));
    k.len[3] = whole;
  }
  fake_reset(conflict_answer, NULL);
  CHECK(!wk_room_history(&room, NULL, 0, -1, &h, &err) && err.status == 409);
  CHECK_STR(err.message, "room answered 409", "a refusal");
  fake_reset(NULL, NULL);
  for (size_t i = 0; i < 6; i++) free(k.v[i]);
  lines_free(&l);
}

/* -------------------------------------------------------- a request */

/* The first value of header `name` (lower case) in a vector's headers, malloc'd;
 * NULL without one. The host gives names in lower case. */
static char *vector_header(const char *headers, const char *name) {
  size_t n = strlen(name);
  for (const char *h = headers; *h;) {
    const char *end = strstr(h, " ;; ");
    size_t len = end ? (size_t)(end - h) : strlen(h);
    if (len >= n + 2 && strncasecmp(h, name, n) == 0 && h[n] == ':') return strndup(h + n + 2, len - n - 2);
    h += len + (end ? 4 : 0);
  }
  return NULL;
}

/* What every SDK reads of a request, and answers for a failed call. */
static void test_request_vectors(void) {
  lines l = vectors("request-vectors.txt");
  CHECK(l.count > 50);
  for (size_t i = 0; i < l.count; i++) {
    char *f[3], *own, got[256];
    CHECK(split(l.at[i], '|', f, 3, &own) == 3);
    if (strcmp(f[0], "caller") == 0) {
      char *mem, *value = vector_header(f[1], "x-wasmkeep-caller");
      wk_caller who = wk_caller_parse(value, &mem);
      if (who.from == WK_FROM_ACTOR)
        snprintf(got, sizeof got, "actor %s %s %s", who.address.tenant, who.address.class_name,
                 hex_of(who.address.name, strlen(who.address.name)));
      else snprintf(got, sizeof got, "%s", who.from == WK_FROM_FRONT ? "front" : "outside");
      CHECK_LINE((who.from == WK_FROM_ACTOR) == (mem != NULL) && (who.address.name != NULL) == (mem != NULL), l.at[i]);
      free(mem);
      free(value);
    } else if (strcmp(f[0], "scheme") == 0) {
      char *value = vector_header(f[1], "x-forwarded-proto");
      snprintf(got, sizeof got, "%s", wk_scheme_parse(value));
      free(value);
    } else {
      snprintf(got, sizeof got, "%s", wk_call_may_work_again(f[1]) ? "503 1 unavailable, retry" : "500 - internal error");
    }
    CHECK_STR(got, f[2], l.at[i]);
    free(own);
  }
  lines_free(&l);
}

int main(void) {
  test_request_vectors();
  test_room();
  test_mapped_list_failure_and_version();
  test_client_error_vectors();
  test_point_vectors();
  test_directory_map();
  test_directory_client();
  test_directory_refusal();
  test_aggregate_client_errors();
  test_aggregate_next_leaf();
  test_aggregate_shape();
  test_aggregate_wire();
  test_aggregate_batch();
  test_aggregate_requests();
  test_shard_shape();
  test_check_vectors_as_refusals();
  test_shard_wire();
  test_shard_client_admin_and_hint();
  test_shard_client_key_requests();
  test_shard_client_budget();
  test_refusal_loop();
  test_mapped_list();
  test_report_vectors();
  test_a_keeper_put_back_is_told();
  test_repair_vectors();
  test_repair_behind_vectors();
  test_repair_loop_on_a_clean_report();
  test_names_and_widest_cut();
  test_next_boundary_step();
  test_policy();
  test_admin_summary_and_status();
  test_setup_brings_the_first_shards_word();
  test_line_format_bounds();
  test_policy_bounds();
  test_nul_hint();
  test_snapshot_ownership();
  test_mapped_list_bounded();
  if (failures) {
    fprintf(stderr, "%d of %d checks failed\n", failures, checks);
    return 1;
  }
  printf("ok: %d pattern checks passed\n", checks);
  return 0;
}

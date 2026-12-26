/* A sharded key-value store and a page-view tree, with the app in C: an HTTP
 * API over the C SDK's pattern callers (wasmkeep_patterns.h), against the
 * Rust classes (`kv`, `directory` and `operator` of examples/sharded-kv, `leaf` and
 * `sum` of an aggregation tree). Deployed as class `app`; each name is its
 * own actor (`app/main`, `app/w0`, ...). crates/wasmkeep-server/tests/
 * patterns_langs.rs runs it, as it runs the Go and Zig fronts.
 *
 * The map `users`, routed by the shape setup(2) builds, then by the map as
 * the shards say: PUT, GET and DELETE /kv/<key>, GET /kv?prefix=P.
 *
 * Administration (open here: put the app's own access check in front of it
 * before exposing it): POST /admin/setup?n=N, /admin/split?lo=L&at=A,
 * /admin/merge?lo=L&keep=left|right, /admin/move?lo=L&at=A, /admin/cancel?op=N;
 * GET /admin/status (`idle <shards>` or `busy <op>`, then `<shard> <rows>`
 * per shard); after a restore, with the map held, POST /admin/check?highest=H and
 * /admin/repair?highest=H (the report's lines, what to do next, then `clean` (200)
 * or `not clean` (409)). The next repair takes what is after `accept: ` as its
 * body, and what is after `again: ` as `&again=`.
 *
 * The aggregation tree `views` (route Directory): POST /hit/<page> adds 1 to
 * `total` and `page:<page>` (key: the x-key header), POST /tree/setup?n=N
 * grows the tree, GET /tree/read answers the counts of `total` and
 * `page:a`. */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wasmkeep.h"

/* A growing string. */
typedef struct text {
  char *ptr;
  size_t len, cap;
} text;

static void put_n(text *t, const char *s, size_t n) {
  if (t->len + n + 1 > t->cap) {
    size_t cap = t->cap ? t->cap * 2 : 256;
    while (cap < t->len + n + 1) cap *= 2;
    t->ptr = realloc(t->ptr, cap);
    if (!t->ptr) abort();
    t->cap = cap;
  }
  memcpy(t->ptr + t->len, s, n);
  t->ptr[t->len + n] = 0;
  t->len += n;
}

static void put(text *t, const char *s) { put_n(t, s, strlen(s)); }

static wk_response reply_text(uint16_t status, text *t) {
  wk_response r = wk_reply_copy(status, "text/plain", t->ptr ? t->ptr : "", t->len);
  free(t->ptr);
  return r;
}

static wk_kv_map users;
static bool ready;

static void setup_clients(void) {
  if (ready) return;
  users = wk_kv_map_client("kv", "users");
  wk_kv_map_route_shape(&users, 2);
  ready = true;
}

/* The query's value of `name` as a number. */
static bool param(const char *query, const char *name, uint64_t *out) {
  size_t n = strlen(name);
  for (const char *p = query; p && *p;) {
    const char *end = strchr(p, '&');
    if (strncmp(p, name, n) == 0 && p[n] == '=') {
      char *stop;
      *out = strtoull(p + n + 1, &stop, 10);
      return stop != p + n + 1;
    }
    p = end ? end + 1 : NULL;
  }
  return false;
}

static wk_response kv_failed(const wk_kv_error *err) {
  if (err->kind == WK_KV_CONFLICT) return wk_reply(409, "conflict\n");
  if (err->kind == WK_KV_CLOSED) return wk_reply(503, "closed\n");
  return wk_reply(502, "%s\n", err->message);
}

static wk_response kv_route(const char *method, wk_bytes k, wk_request *req) {
  wk_kv_error err;
  if (k.len > WK_KV_MAX_KEY_LEN) return wk_reply(414, "key longer than %d bytes\n", WK_KV_MAX_KEY_LEN);
  if (strcmp(method, "PUT") == 0) {
    uint64_t version;
    if (!wk_kv_map_put(&users, k, wk_request_body(req), &version, &err)) return kv_failed(&err);
    return wk_reply(200, "%" PRIu64 "\n", version);
  }
  if (strcmp(method, "GET") == 0) {
    wk_kv_entry e;
    int found = wk_kv_map_get(&users, k, &e, &err);
    if (found < 0) return kv_failed(&err);
    if (found == 0) return wk_reply(404, "no such key\n");
    wk_response r = wk_reply_copy(200, "text/plain", e.value.ptr, e.value.len);
    wk_kv_entry_free(&e);
    return r;
  }
  if (strcmp(method, "DELETE") == 0) {
    bool removed;
    if (!wk_kv_map_delete(&users, k, &removed, &err)) return kv_failed(&err);
    return wk_reply(200, "%d\n", removed ? 1 : 0);
  }
  return wk_reply(405, "use GET, PUT or DELETE\n");
}

static wk_response list(const char *query) {
  const char *prefix = strncmp(query, "prefix=", 7) == 0 ? query + 7 : query;
  wk_kv_keys keys;
  wk_kv_error err;
  if (!wk_kv_map_list(&users, wk_str(prefix), NULL, 1000, &keys, &err)) return kv_failed(&err);
  text t = {0};
  for (size_t i = 0; i < keys.count; i++) {
    put_n(&t, keys.keys[i].ptr, keys.keys[i].len);
    put(&t, "\n");
  }
  wk_kv_keys_free(&keys);
  return reply_text(200, &t);
}

static void put_hex(text *t, const char *name, wk_bytes b) {
  char two[3];
  if (b.len == 0) return;
  put(t, name);
  for (size_t i = 0; i < b.len; i++) {
    snprintf(two, sizeof two, "%02x", ((const unsigned char *)b.ptr)[i]);
    put(t, two);
  }
  put(t, "\n");
}

/* The bytes that hex says, in place. */
static wk_bytes from_hex(char *hex) {
  size_t n = 0;
  unsigned byte;
  for (const char *p = hex; sscanf(p, "%2x", &byte) == 1; p += 2) {
    hex[n++] = (char)byte;
    if (!p[1]) break;
  }
  wk_bytes b = {hex, n};
  return b;
}

static wk_response answer_reply(wk_map_answer *a) {
  text t = {0};
  for (size_t i = 0; i < a->line_count; i++) put(&t, a->lines[i].text), put(&t, "\n");
  /* newer: rows that the map would leave behind. Export and compare them first. */
  for (size_t i = 0; i < a->newer_count; i++) put(&t, a->newer[i]), put(&t, "\n");
  for (size_t i = 0; i < a->advice_count; i++) put(&t, a->advice[i]), put(&t, "\n");
  put_hex(&t, "accept: ", a->accept);
  if (a->again.len) put(&t, a->waits), put(&t, "\n");
  put_hex(&t, "again: ", a->again);
  bool clean = a->clean;
  put(&t, clean ? "clean\n" : "not clean\n");
  wk_map_answer_free(a);
  return reply_text(clean ? 200 : 409, &t);
}

/* Checks and repairs the map after a restore: map-operator.wasm of a release. */
static wk_response operate(bool repair, const char *query, wk_bytes body) {
  wk_map_operator operator = wk_map_operator_of("kv", "users");
  wk_shard_error err;
  wk_map_answer a;
  uint64_t highest;
  bool has = param(query, "highest", &highest);
  if (!repair) {
    if (!wk_map_operator_check(&operator, has ? &highest : NULL, &a, &err)) return wk_reply(502, "%s\n", err.message);
    return answer_reply(&a);
  }
  if (!has) return wk_reply(400, "repair needs highest\n");
  const char *more = strstr(query, "again=");
  char *accept = strndup(body.ptr, body.len), *again = strdup(more ? more + 6 : "");
  bool ok = wk_map_operator_repair(&operator, highest, from_hex(accept), from_hex(again), &a, &err);
  free(accept);
  free(again);
  return ok ? answer_reply(&a) : wk_reply(502, "%s\n", err.message);
}

static wk_response admin_route(const char *op, const char *query) {
  wk_shard_admin admin = wk_shard_admin_of("kv", "users");
  wk_shard_error err;
  uint64_t lo = 0, at = 0, n = 0, out = 0;
  param(query, "lo", &lo);
  param(query, "at", &at);
  if (strcmp(op, "setup") == 0) {
    param(query, "n", &n);
    if (wk_shard_admin_setup(&admin, n, &out, &err)) return wk_reply(200, "%" PRIu64 "\n", out);
  } else if (strcmp(op, "split") == 0) {
    if (wk_shard_admin_split(&admin, lo, at, &out, &err)) return wk_reply(200, "%" PRIu64 "\n", out);
  } else if (strcmp(op, "merge") == 0) {
    if (wk_shard_admin_merge(&admin, lo, strstr(query, "keep=right") != NULL, &out, &err))
      return wk_reply(200, "%" PRIu64 "\n", out);
  } else if (strcmp(op, "move") == 0) {
    if (wk_shard_admin_move_boundary(&admin, lo, at, &err)) return wk_reply(200, "ok\n");
  } else if (strcmp(op, "cancel") == 0) {
    bool cancelled;
    uint64_t change = 0;
    param(query, "op", &change);
    if (wk_shard_admin_cancel(&admin, change, &cancelled, &err)) return wk_reply(200, "%s\n", cancelled ? "true" : "false");
  } else if (strcmp(op, "status") == 0) {
    wk_shard_admin_status s;
    if (wk_shard_admin_get_status(&admin, &s, &err)) {
      text t = {0};
      char line[WK_SHARD_ADDRESS_LEN + 64];
      if (s.keeper.has_current) snprintf(line, sizeof line, "busy %" PRIu64 "\n", s.keeper.current.op);
      else snprintf(line, sizeof line, "idle %zu\n", s.shard_count);
      put(&t, line);
      for (size_t i = 0; i < s.shard_count; i++) {
        if (s.shards[i].has_size) snprintf(line, sizeof line, "%s %" PRIu64 "\n", s.shards[i].shard, s.shards[i].rows);
        else snprintf(line, sizeof line, "%s -\n", s.shards[i].shard);
        put(&t, line);
      }
      wk_shard_admin_status_free(&s);
      return reply_text(200, &t);
    }
  } else {
    return wk_reply(404, "not found\n");
  }
  return wk_reply(502, "%s\n", err.message);
}

static wk_aggregate views(void) {
  wk_aggregate a = wk_aggregate_client("views");
  wk_aggregate_route_directory(&a);
  return a;
}

static wk_response hit(wk_request *req, const char *page, size_t page_len) {
  char series[160];
  if (page_len > sizeof series - sizeof "page:") return wk_reply(400, "page too long\n");
  snprintf(series, sizeof series, "page:%.*s", (int)page_len, page);
  wk_aggregate_amount amounts[] = {{"total", 1}, {series, 1}};
  const char *key = wk_request_header(req, "x-key");
  wk_aggregate a = views();
  wk_aggregate_error err;
  if (!wk_aggregate_add(&a, wk_str(key ? key : ""), amounts, 2, &err)) return wk_reply(502, "%s\n", err.message);
  return wk_reply(200, "ok\n");
}

wk_response wk_fetch(wk_request *req) {
  setup_clients();
  /* The request's own path, by its length: a key of any length the SDK allows (1,024 bytes) stays
   * whole, and a longer one is refused, never cut. */
  const char *path = req->path;
  size_t plen = strcspn(path, "?");
  const char *query = path[plen] ? path + plen + 1 : "";
  const char *m = req->method;
#define PATH_IS(lit) (plen == sizeof lit - 1 && memcmp(path, lit, plen) == 0)
#define PATH_HAS(lit) (plen >= sizeof lit - 1 && memcmp(path, lit, sizeof lit - 1) == 0)
  if (PATH_HAS("/kv/")) return kv_route(m, wk_bytes_of(path + 4, plen - 4), req);
  if (PATH_IS("/kv") && strcmp(m, "GET") == 0) return list(query);
  if (PATH_HAS("/admin/")) {
    char op[32];
    if (plen - 7 >= sizeof op) return wk_reply(404, "not found\n");
    memcpy(op, path + 7, plen - 7);
    op[plen - 7] = 0;
    bool repair = strcmp(op, "repair") == 0;
    if (repair || strcmp(op, "check") == 0) return operate(repair, query, wk_request_body(req));
    return admin_route(op, query);
  }
  if (PATH_HAS("/hit/") && strcmp(m, "POST") == 0) return hit(req, path + 5, plen - 5);
  if (PATH_IS("/tree/setup") && strcmp(m, "POST") == 0) {
    uint64_t n = 0;
    param(query, "n", &n);
    wk_aggregate a = views();
    wk_aggregate_error err;
    if (!wk_aggregate_setup(&a, (uint32_t)n, &err)) return wk_reply(502, "%s\n", err.message);
    return wk_reply(200, "ok\n");
  }
  if (PATH_IS("/tree/read")) {
    const char *series[] = {"total", "page:a"};
    wk_aggregate_total totals[2];
    wk_aggregate a = views();
    wk_aggregate_error err;
    if (!wk_aggregate_read(&a, series, 2, totals, &err)) return wk_reply(502, "%s\n", err.message);
    return wk_reply(200, "%" PRIu64 " %" PRIu64 "\n", totals[0].present ? totals[0].count : 0,
                    totals[1].present ? totals[1].count : 0);
  }
  return wk_reply(404, "not found\n");
}

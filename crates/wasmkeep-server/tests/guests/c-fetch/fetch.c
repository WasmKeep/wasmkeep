/* A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the C SDK's
 * wk_http_fetch behind the same route as the Rust test-actor's.
 *
 * GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout and
 * a 4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0. It
 * answers `STATUS:BODY`, or `error: ...`.
 *
 * GET /fetch-all?u=I&u=... (each I percent-encoded `N URL`) sends those
 * requests, GETs or POSTs of N bytes, with wk_http_fetch_all, and answers
 * one line each, as /fetch words it; with seq=1, one wk_http_fetch after
 * the other instead.
 *
 * /sdk/... is the behaviour script of every SDK (script.c), and /files/...,
 * /info/..., /all, /page, /link/... and /upload-link/... are the files routes
 * of every SDK (files.c); /pg/..., /mysql/..., /redis/... and /nats/... the
 * connectors' questions (pg.c, mysql.c, redis.c, nats.c); /room/... a big room's (room.c). */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wasmkeep.h"

/* A growing string. */
typedef struct text {
  char *ptr;
  size_t len, cap;
} text;

static void put(text *t, const char *p, size_t n) {
  if (t->len + n + 1 > t->cap) {
    size_t cap = t->cap ? t->cap * 2 : 256;
    while (cap < t->len + n + 1) cap *= 2;
    t->ptr = realloc(t->ptr, cap);
    if (!t->ptr) abort();
    t->cap = cap;
  }
  memcpy(t->ptr + t->len, p, n);
  t->len += n;
  t->ptr[t->len] = 0;
}

static int hex(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

/* `n` bytes at `p`, percent-decoded (and `+` as a space), as a new string. */
static char *decode(const char *p, size_t n) {
  char *out = malloc(n + 1);
  if (!out) abort();
  size_t o = 0;
  for (size_t i = 0; i < n; i++) {
    if (p[i] == '%' && i + 2 < n && hex(p[i + 1]) >= 0 && hex(p[i + 2]) >= 0) {
      out[o++] = (char)(hex(p[i + 1]) * 16 + hex(p[i + 2]));
      i += 2;
    } else {
      out[o++] = p[i] == '+' ? ' ' : p[i];
    }
  }
  out[o] = 0;
  return out;
}

/* The values of `key` in `query`, decoded: up to `max`, returns how many. */
static size_t params(const char *query, const char *key, char **out, size_t max) {
  size_t found = 0, klen = strlen(key);
  const char *p = query;
  while (p && *p) {
    const char *end = strchr(p, '&');
    size_t len = end ? (size_t)(end - p) : strlen(p);
    if (len > klen && strncmp(p, key, klen) == 0 && p[klen] == '=' && found < max)
      out[found++] = decode(p + klen + 1, len - klen - 1);
    p = end ? end + 1 : NULL;
  }
  return found;
}

/* The bytes a POST sends: `x`, as many as asked (at most this many). */
static char x_body[200000];

/* A GET of `url`, or a POST of `send` bytes when send > 0. */
static wk_http_request request(const char *url, long send) {
  wk_http_request r = {.url = url, .timeout_ms = 5000, .limit = 4096};
  if (send > 0) {
    if (x_body[0] != 'x') memset(x_body, 'x', sizeof x_body);
    if ((size_t)send > sizeof x_body) send = sizeof x_body;
    r.method = "POST";
    r.body = x_body;
    r.body_len = (size_t)send;
  }
  return r;
}

static void line(text *t, wk_http_response *r) {
  char head[32];
  if (!r->ok) {
    put(t, "error: ", 7);
    put(t, r->error, strlen(r->error));
  } else {
    int n = snprintf(head, sizeof head, "%u:", r->status);
    put(t, head, (size_t)n);
    put(t, r->body.ptr, r->body.len);
  }
}

#define MAX_BATCH 64

wk_response script(wk_request *req, const char *route, const char *url);
bool files(wk_request *req, const char *query, wk_response *out);
wk_response db(wk_request *req, const char *route);
wk_response pg(const char *question, const char *table);
wk_response mysql(const char *question, const char *table);
wk_response redis(const char *question, const char *key);
wk_response bucket(const char *question, const char *name);
wk_response nats(const char *question, const char *name);
wk_response room(const char *question, const char *name);
static const struct {
  const char *route;
  wk_response (*answer)(const char *question, const char *table);
} connectors[] = {{"/pg/", pg}, {"/mysql/", mysql}, {"/redis/", redis}, {"/nats/", nats}, {"/s3/", bucket}, {"/room/", room}};

wk_response wk_fetch(wk_request *req) {
  const char *q = strchr(req->path, '?');
  size_t path_len = q ? (size_t)(q - req->path) : strlen(req->path);
  const char *query = q ? q + 1 : "";
  if (strncmp(req->path, "/sdk/", 5) == 0) {
    char *route = decode(req->path + 5, path_len - 5);
    wk_response r = script(req, route, strncmp(query, "url=", 4) == 0 ? query + 4 : "");
    free(route);
    return r;
  }
  if (strncmp(req->path, "/db/", 4) == 0) return db(req, req->path + 4);
  for (size_t i = 0; i < sizeof connectors / sizeof *connectors; i++) {
    size_t n = strlen(connectors[i].route);
    if (strncmp(req->path, connectors[i].route, n) != 0) continue;
    char *question = decode(req->path + n, path_len - n);
    wk_response r = connectors[i].answer(question, query);
    free(question);
    return r;
  }
  wk_response filed;
  if (files(req, query, &filed)) return filed;
  if (strcmp(req->method, "GET") != 0) return wk_reply(404, "GET /fetch?url=...\n");
  text out = {0};
  put(&out, "", 0);
  if (path_len == 7 && strncmp(req->path, "/stream", 7) == 0) {
    char *url[1] = {0};
    params(query, "url", url, 1);
    wk_http_stream s;
    wk_http_request r = {.url = url[0], .timeout_ms = 350, .limit = 4096};
    char buf[128];
    if (wk_http_open(&r, &s)) {
      if (url[0] && strstr(url[0], "/events")) {
        snprintf(buf, sizeof buf, "%u:%s:", s.head.status, wk_http_header(&s.head, "x-test"));
        put(&out, buf, strlen(buf));
        while (wk_http_events(&s) && !s.done) {
          for (size_t i = 0; i < s.count; i++) {
            wk_server_event e = s.events[i];
            put(&out, e.event.ptr, e.event.len);
            put(&out, "|", 1);
            put(&out, e.data.ptr, e.data.len);
            put(&out, "|", 1);
            put(&out, e.id.ptr, e.id.len);
            snprintf(buf, sizeof buf, "|%u;", e.retry);
            put(&out, buf, strlen(buf));
          }
        }
      } else {
        size_t n = 0;
        while (wk_http_read(&s) && !s.done) n += s.bytes.len;
        snprintf(buf, sizeof buf, "%zu", n);
        put(&out, buf, strlen(buf));
      }
    }
    if (s.kind) {
      out.len = 0;
      snprintf(buf, sizeof buf, "%s %s %u", s.kind, s.sent, s.bytes_read);
      put(&out, buf, strlen(buf));
    }
    wk_http_stream_free(&s);
    free(url[0]);
  } else if (path_len == 6 && strncmp(req->path, "/fetch", 6) == 0) {
    char *url[1] = {0}, *send[1] = {0};
    params(query, "url", url, 1);
    params(query, "send", send, 1);
    wk_http_request r = request(url[0] ? url[0] : "", send[0] ? atol(send[0]) : 0);
    wk_http_response got;
    wk_http_fetch(&r, &got);
    if (strstr(query, "&outcome=1")) {
      if (got.ok) {
        put(&out, got.truncated ? "cut" : "whole", got.truncated ? 3 : 5);
      } else {
        put(&out, got.kind, strlen(got.kind));
        put(&out, " ", 1);
        put(&out, got.sent, strlen(got.sent));
      }
    } else {
      line(&out, &got);
    }
    wk_http_response_free(&got);
    free(url[0]);
    free(send[0]);
  } else if (path_len == 10 && strncmp(req->path, "/fetch-all", 10) == 0) {
    char *items[MAX_BATCH];
    char *seq[1] = {0};
    size_t n = params(query, "u", items, MAX_BATCH);
    bool one_by_one = params(query, "seq", seq, 1) > 0;
    free(seq[0]);
    wk_http_request batch[MAX_BATCH];
    wk_http_response results[MAX_BATCH];
    for (size_t i = 0; i < n; i++) {
      char *space = strchr(items[i], ' ');
      const char *url = space ? space + 1 : "";
      batch[i] = request(url, atol(items[i]));
    }
    if (one_by_one) {
      for (size_t i = 0; i < n; i++) wk_http_fetch(&batch[i], &results[i]);
    } else {
      wk_http_fetch_all(batch, n, results);
    }
    for (size_t i = 0; i < n; i++) {
      line(&out, &results[i]);
      put(&out, "\n", 1);
      wk_http_response_free(&results[i]);
      free(items[i]);
    }
  } else {
    free(out.ptr);
    return wk_reply(404, "GET /fetch?url=...\n");
  }
  wk_response r = wk_reply_copy(200, NULL, out.ptr, out.len);
  free(out.ptr);
  return r;
}

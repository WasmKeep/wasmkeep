/* The todo-front example's front in C: the JSON API of examples/todo-front/front, over
 * the same `todos` actor class (built from examples/todo-front/todos), which it reaches
 * as an inside caller.
 *
 * - `GET /api`: where the API is, built from wk_scheme and wk_host
 * - `GET /api/todos`, `POST /api/todos`, `DELETE /api/todos/<id>`: the signed-in user's
 *   list, with `Authorization: Bearer <token>`
 * - `GET /api/team`: for a signed-in user, how many items each user of `TOKENS` has, as
 *   JSON `{"alice":2,"bob":0}` (`null` for a list that did not answer), from every
 *   user's actor with one wk_call_many
 * - WebSocket `/api/live`, with the same header: handed to the signed-in user's `todos`
 *   actor (ADR 0027), which sends the list's size on every change. A browser cannot set
 *   that header on a WebSocket, and would need a short-lived ticket (never the token
 *   itself in a URL).
 *
 * Sign-in is a token per user, from the front's secret `TOKENS`
 * (`alice:<token>,bob:<token>`, each token at least 32 characters). With `TOKENS` unset,
 * empty or malformed, nobody is signed in. Tokens are compared in constant time, and the
 * user name, which becomes the actor's name, is checked before any call. */
#include <stdio.h>
#include <stdlib.h>

#include "wasmkeep.h"

/* The class the front calls; deploy it `--access todos=internal`. */
#define CLASS "todos"
#define MIN_TOKEN 32
#define MAX_BODY 1000
#define MAX_USER 32
/* As many as one wk_call_many takes. */
#define MAX_USERS WK_CALL_MANY_MAX

typedef struct login {
  char user[MAX_USER + 1];
  const char *token;
  size_t token_len;
} login;

/* Whether s is 1 to `most` characters, all of them in `set`. */
static bool made(const char *s, size_t len, const char *set, size_t most) {
  if (len < 1 || len > most) return false;
  for (size_t i = 0; i < len; i++)
    if (!s[i] || !strchr(set, s[i])) return false;
  return true;
}

static wk_bytes trimmed(const char *s, size_t len) {
  while (len && (*s == ' ' || *s == '\t' || *s == '\r')) s++, len--;
  while (len && (s[len - 1] == ' ' || s[len - 1] == '\t' || s[len - 1] == '\r')) len--;
  return (wk_bytes){s, len};
}

/* The next user of `TOKENS` from *at on, with its token; false at the end. */
static bool next_login(const char **at, login *out) {
  while (*at && **at) {
    const char *entry = *at;
    size_t len = strcspn(entry, ",\n");
    *at = entry[len] ? entry + len + 1 : entry + len;
    const char *colon = memchr(entry, ':', len);
    if (!colon) continue;
    wk_bytes user = trimmed(entry, (size_t)(colon - entry));
    wk_bytes token = trimmed(colon + 1, len - (size_t)(colon + 1 - entry));
    if (!made(user.ptr, user.len, "abcdefghijklmnopqrstuvwxyz0123456789-", MAX_USER) || token.len < MIN_TOKEN) continue;
    memcpy(out->user, user.ptr, user.len);
    out->user[user.len] = 0;
    out->token = token.ptr;
    out->token_len = token.len;
    return true;
  }
  return false;
}

/* Equal, in time that depends on the lengths only. */
static bool same(const char *a, size_t a_len, const char *b, size_t b_len) {
  if (a_len != b_len) return false;
  volatile unsigned char diff = 0;
  for (size_t i = 0; i < a_len; i++) diff |= (unsigned char)(a[i] ^ b[i]);
  return diff == 0;
}

/* The user whose token the request carries, in *user; false without one. Every entry is
 * compared, whatever matches. */
static bool signed_in(wk_request *req, char user[MAX_USER + 1]) {
  const char *auth = wk_request_header(req, "authorization"), *at = wk_env("TOKENS");
  if (!auth || strncmp(auth, "Bearer ", 7) != 0) return false;
  wk_bytes token = trimmed(auth + 7, strlen(auth + 7));
  bool found = false;
  login l;
  while (next_login(&at, &l)) {
    if (same(l.token, l.token_len, token.ptr, token.len)) {
      memcpy(user, l.user, sizeof l.user);
      found = true;
    }
  }
  return found;
}

/* How many items each user has: every list at once, one round trip. */
static wk_response team(void) {
  char address[MAX_USERS][sizeof CLASS + 1 + MAX_USER];
  wk_call_entry calls[MAX_USERS] = {{0}};
  wk_call_result got[MAX_USERS];
  size_t count = 0;
  const char *at = wk_env("TOKENS");
  login l;
  while (count < MAX_USERS && next_login(&at, &l)) {
    snprintf(address[count], sizeof address[count], CLASS "/%s", l.user);
    bool seen = false;
    for (size_t i = 0; i < count; i++) seen = seen || strcmp(address[i], address[count]) == 0;
    if (seen) continue;
    calls[count] = (wk_call_entry){.address = address[count], .path = "/count"};
    count++;
  }
  wk_call_many(calls, count, got);
  char json[MAX_USERS * (MAX_USER + 32) + 8] = "{";
  size_t len = 1;
  for (size_t i = 0; i < count; i++) {
    if (!got[i].ok) fprintf(stderr, "count of %s: %s\n", address[i], got[i].error);
    wk_bytes body = got[i].ok ? trimmed(got[i].response.body.ptr, got[i].response.body.len) : (wk_bytes){0};
    while (body.len && body.ptr[body.len - 1] == '\n') body.len--;
    bool counted = got[i].ok && got[i].response.status == 200 && made(body.ptr, body.len, "0123456789", 19);
    len += (size_t)snprintf(json + len, sizeof json - len, "%s\"%s\":%.*s", i ? "," : "", address[i] + sizeof CLASS,
                            counted ? (int)body.len : 4, counted ? body.ptr : "null");
    wk_call_result_free(&got[i]);
  }
  len += (size_t)snprintf(json + len, sizeof json - len, "}\n");
  return wk_reply_copy(200, "application/json", json, len);
}

static wk_response todos(wk_request *req, const char *user, const char *rest) {
  wk_bytes body = {0};
  bool post = strcmp(req->method, "POST") == 0, remove = strcmp(req->method, "DELETE") == 0;
  if (post && !*rest) {
    /* At most MAX_BODY + 1 bytes are read, declared length or chunked. */
    if (!wk_request_body_read_up_to(req, MAX_BODY, &body))
      return strcmp(wk_error_kind(), "too-large") == 0 ? wk_reply(413, "at most 1000 bytes\n")
                                                       : wk_reply(400, "%s\n", wk_error());
  } else if (!(remove && *rest == '/' && made(rest + 1, strlen(rest + 1), "0123456789", 19)) &&
             !(strcmp(req->method, "GET") == 0 && !*rest)) {
    return wk_reply(404, "not found\n");
  }
  char address[sizeof CLASS + 1 + MAX_USER];
  snprintf(address, sizeof address, CLASS "/%s", user);
  wk_header text = {"content-type", "text/plain; charset=utf-8"};
  wk_call_response r;
  if (!wk_call_with_headers(address, req->method, *rest ? rest : "/", &text, 1, body.ptr, body.len, &r)) {
    fprintf(stderr, "call to %s: %s\n", address, wk_error());
    return wk_unavailable();
  }
  wk_response out = wk_reply_copy(r.status, NULL, r.body.ptr, r.body.len);
  wk_bytes name, value;
  for (size_t i = 0; wk_call_response_header(&r, i, &name, &value); i++)
    if (name.len == 12 && memcmp(name.ptr, "content-type", 12) == 0)
      wk_response_header_n(&out, "content-type", value.ptr, value.len);
  wk_call_response_free(&r);
  return out;
}

/* Where the API is. The client chooses Host: it is escaped like any input. */
static wk_response api(wk_request *req) {
  const char *host = wk_host(req);
  if (!host) host = "localhost";
  char *escaped = malloc(6 * strlen(host) + 1), *to = escaped;
  if (!escaped) abort();
  for (const char *p = host; *p; p++) {
    unsigned char c = (unsigned char)*p;
    to += c < 0x20 || c == '"' || c == '\\' ? sprintf(to, "\\u%04x", c) : sprintf(to, "%c", *p);
  }
  *to = 0;
  wk_response r = wk_reply(200, "{\"todos\":\"%s://%s/api/todos\"}\n", wk_scheme(req), escaped);
  free(escaped);
  wk_response_header(&r, "content-type", "application/json");
  return r;
}

wk_response wk_fetch(wk_request *req) {
  size_t len = strcspn(req->path, "?");
  char *path = strndup(req->path, len), user[MAX_USER + 1];
  if (!path) abort();
  bool get = strcmp(req->method, "GET") == 0, live = get && strcmp(path, "/api/live") == 0;
  const char *rest = strncmp(path, "/api/todos", 10) == 0 && (!path[10] || path[10] == '/') ? path + 10 : NULL;
  bool counts = get && strcmp(path, "/api/team") == 0;
  wk_response r;
  if (get && strcmp(path, "/") == 0) {
    r = wk_reply(200, "todo-front in C: the API is at /api\n");
  } else if (get && strcmp(path, "/api") == 0) {
    r = api(req);
  } else if (live && !wk_is_websocket(req)) {
    r = wk_reply(426, "websocket upgrade required\n");
  } else if (!live && !counts && !rest) {
    r = wk_reply(404, "not found\n");
  } else if (!signed_in(req, user)) {
    r = wk_reply(401, "sign in with Authorization: Bearer <token>\n");
    wk_response_header(&r, "www-authenticate", "Bearer");
  } else if (live) {
    /* The user's own list; the actor sees only `/live`. */
    r = wk_hand_off(CLASS, user, "/live");
  } else {
    r = counts ? team() : todos(req, user, rest);
  }
  free(path);
  return r;
}

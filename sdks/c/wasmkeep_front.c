/* What a front does that an actor does not (wasmkeep_front.h). */
#include "wasmkeep_front.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "wasmkeep_wire.h"

static bool upgrade_is(wk_request *req, const char *what) {
  const char *mark = wk_request_header(req, "x-wasmkeep-upgrade");
  return mark && strcmp(mark, what) == 0;
}

bool wk_is_websocket(wk_request *req) { return upgrade_is(req, "websocket"); }
bool wk_is_channel(wk_request *req) { return upgrade_is(req, "channel"); }
bool wk_is_channel_handshake(wk_request *req) { return upgrade_is(req, "channels"); }

static wk_response say(uint16_t status, const char *text) { return wk_reply_static(status, NULL, text, strlen(text)); }

wk_response wk_accept_channels(wk_request *req, const char *const *paths, size_t path_count, const char *const *keep,
                               size_t keep_count) {
  if (!wk_is_channel_handshake(req)) return say(400, "not a channel handshake\n");
  if (path_count < 1 || path_count > 8 || keep_count > 8) {
    fprintf(stderr, "wk_accept_channels: one to eight paths and at most eight kept headers\n");
    return say(500, "internal server error\n");
  }
  wk_response r = say(200, "");
  wk_response_header(&r, "x-wasmkeep-channels", "v1");
  for (size_t i = 0; i < path_count; i++) wk_response_header(&r, "x-wasmkeep-channels-path", paths[i]);
  if (keep_count) {
    size_t len = 1;
    for (size_t i = 0; i < keep_count; i++) len += strlen(keep[i]) + 2;
    char *all = malloc(len);
    if (!all) abort();
    size_t at = 0;
    for (size_t i = 0; i < keep_count; i++) at += (size_t)sprintf(all + at, "%s%s", i ? ", " : "", keep[i]);
    wk_response_header(&r, "x-wasmkeep-channels-keep", all);
    free(all);
  }
  return r;
}

/* Every byte percent-encoded but ASCII letters, digits and `-._~`, as the node
 * encodes an actor's name in `x-wasmkeep-caller`. Free it. */
static char *encoded(const char *name) {
  static const char digits[] = "0123456789ABCDEF";
  char *out = malloc(3 * strlen(name) + 1), *to = out;
  if (!out) abort();
  for (const char *p = name; *p; p++) {
    unsigned char c = (unsigned char)*p;
    if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || strchr("-._~", c)) {
      *to++ = *p;
    } else {
      *to++ = '%';
      *to++ = digits[c >> 4];
      *to++ = digits[c & 15];
    }
  }
  *to = 0;
  return out;
}

wk_response wk_hand_off(const char *class_name, const char *name, const char *path) {
  char *at = encoded(name);
  wk_response r = say(426, "websocket upgrade required\n");
  wk_response_header(&r, "x-wasmkeep-handoff-class", class_name);
  wk_response_header(&r, "x-wasmkeep-handoff-name", at);
  wk_response_header(&r, "x-wasmkeep-handoff-path", path);
  free(at);
  return r;
}

/* ---------------------------------------------------------------- join */

static bool cannot(wk_room_error *err, uint16_t status, bool called, const char *message) {
  if (!err) return false;
  err->status = status;
  err->called = called;
  snprintf(err->message, sizeof err->message, "%s", message);
  return false;
}

/* An edge takes a client without a name for one that has moved, and it would join
 * again for ever. */
static const char NAMELESS[] = "a client needs a name to join";

bool wk_room_joined(const char *client, const char *target, const wk_room_position *after, wk_response *out,
                    wk_room_error *err) {
  /* The last whole number that every browser has. */
  const uint64_t most = (1ull << 53) - 1;
  const char *slash = strchr(target, '/');
  if (!*client) return cannot(err, 0, false, NAMELESS);
  if (!slash || slash == target) return cannot(err, 0, true, "invalid join target");
  if (after && (after->e > most || after->n > most)) return cannot(err, 0, false, "invalid browser position");
  char *name = encoded(client);
  size_t size = strlen(name) + 96;
  char *path = malloc(size), *class_name = malloc((size_t)(slash - target) + 1);
  if (!path || !class_name) abort();
  int n = snprintf(path, size, "/?c=%s&p=%016" PRIx64, name, wk_directory_point(wk_str(client)));
  if (after) snprintf(path + n, size - (size_t)n, "&e=%" PRIu64 "&n=%" PRIu64, after->e, after->n);
  memcpy(class_name, target, (size_t)(slash - target));
  class_name[slash - target] = 0;
  *out = wk_hand_off(class_name, slash + 1, path);
  free(name);
  free(path);
  free(class_name);
  return true;
}

bool wk_room_join(const wk_room *room, const char *directory, const char *client, const wk_room_position *after,
                  wk_response *out, wk_room_error *err) {
  if (!*client) return cannot(err, 0, false, NAMELESS);
  char failure[512];
  char *pusher = wk_room_pusher(room);
  wk_writer w = {0};
  wk_write_u64(&w, wk_directory_point(wk_str(client)));
  /* The poke goes to the pusher (ADR 0040, section 13), which creates the group. */
  const char *lookup = WK_DIRECTORY_PREFIX "lookup";
  wk_call_entry calls[2] = {
      {.address = directory, .method = "POST", .path = lookup, .body = w.ptr, .body_len = w.len},
      {.address = pusher, .method = "POST", .path = "/wasmkeep-pusher/v1/poke"},
  };
  wk_call_result results[2];
  wk_call_many(calls, 2, results);
  free(pusher);
  bool ok = wk_call_result_known(directory, &results[0], failure, sizeof failure);
  wk_call_response found = results[0].response;
  results[0].response = (wk_call_response){0};
  wk_call_result_free(&results[0]);
  wk_call_result_free(&results[1]);
  if (ok && found.status == 404) {
    wk_call_response_free(&found);
    ok = wk_call_known(directory, "POST", lookup, NULL, 0, w.ptr, w.len, &found, failure, sizeof failure);
    if (!ok) found = (wk_call_response){0};
  }
  free(w.ptr);
  if (!ok) {
    wk_call_response_free(&found);
    return cannot(err, 0, false, failure);
  }
  uint16_t status = found.status;
  wk_directory_map map;
  bool read = status == 200 && wk_directory_decode_lookup_reply(found.body.ptr, found.body.len, &map);
  wk_call_response_free(&found);
  if (status != 200) {
    snprintf(failure, sizeof failure, "join lookup answered %u", (unsigned)status);
    return cannot(err, status, true, failure);
  }
  if (!read) return cannot(err, 0, true, "invalid room protocol");
  ok = wk_room_joined(client, map.entries[0].target, after, out, err);
  wk_directory_map_free(&map);
  return ok;
}

/* ------------------------------------------------ the rooms of a page */

/* The rows of a page at most, the bytes of a text, and the last whole number of a browser. */
#define PAGE 256
#define TEXT 65536
#define MOST ((1ull << 53) - 1)

static char lower(char c) { return c >= 'A' && c <= 'Z' ? (char)(c | 0x20) : c; }
/* ASCII alone. */
static bool same(const char *a, const char *b, size_t n) {
  for (size_t i = 0; i < n; i++)
    if (lower(a[i]) != lower(b[i])) return false;
  return true;
}

/* The first `name` in the query, as it stands: nothing in it is decoded. Without a `=` it is
 * there, and empty. {NULL, 0} without it. */
static wk_bytes arg(const char *target, const char *name) {
  size_t n = strlen(name);
  const char *p = strchr(target, '?');
  while (p) {
    p++;
    size_t pair = strcspn(p, "&"), key = strcspn(p, "=&");
    if (key == n && memcmp(p, name, n) == 0) return (wk_bytes){p + key + (key < pair), pair - key - (key < pair)};
    p = p[pair] ? p + pair : NULL;
  }
  return (wk_bytes){0};
}

static bool whole(wk_bytes s, uint64_t *out) {
  if (!s.ptr || s.len < 1 || s.len > 16) return false;
  *out = 0;
  for (size_t i = 0; i < s.len; i++) {
    if (s.ptr[i] < '0' || s.ptr[i] > '9') return false;
    *out = *out * 10 + (uint64_t)(s.ptr[i] - '0');
  }
  return *out <= MOST;
}

/* The position and the rows that the query asks for. */
static bool page(const char *target, wk_serve_decision *d) {
  wk_bytes e, n = {0}, limit = arg(target, "limit");
  if (d->op == WK_SERVE_JOIN) {
    e = arg(target, "e");
    n = arg(target, "n");
  } else {
    e = arg(target, "after");
    const char *dot = e.ptr ? memchr(e.ptr, '.', e.len) : NULL;
    if (dot) {
      n = (wk_bytes){dot + 1, (size_t)(e.ptr + e.len - dot - 1)};
      e.len = (size_t)(dot - e.ptr);
    }
  }
  uint64_t rows = PAGE;
  if (limit.ptr && !whole(limit, &rows)) return false;
  d->limit = rows < 1 ? 1 : rows > PAGE ? PAGE : (uint32_t)rows;
  d->has_after = e.ptr || n.ptr;
  /* A browser client before 0.26 could come to hold `n = -1`, after a reset in a room with no
   * message. It is before every position: the join has none, and the history is asked from
   * 0.0, which the room answers with a reset that puts the page right. */
  if (n.ptr && n.len == 2 && !memcmp(n.ptr, "-1", 2) && whole(e, &d->after.e)) {
    d->has_after = d->op != WK_SERVE_JOIN;
    d->after = (wk_room_position){0, 0};
    return true;
  }
  return !d->has_after || (whole(e, &d->after.e) && whole(n, &d->after.n));
}

static int hex(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  c = lower(c);
  return c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
}

/* The room's name in a path: 1 to 64 of these, after one decoding, and it begins with none of
 * `.` and `-`. */
static bool room_name(const char *s, size_t len, char out[65]) {
  size_t n = 0;
  for (size_t i = 0; i < len; i++) {
    char c = s[i];
    if (c == '%') {
      int high = i + 2 < len ? hex(s[i + 1]) : -1, low = i + 2 < len ? hex(s[i + 2]) : -1;
      if (high < 0 || low < 0) return false;
      c = (char)(high << 4 | low);
      i += 2;
    }
    bool named = (c >= '0' && c <= '9') || (lower(c) >= 'a' && lower(c) <= 'z') || c == '_' || (n && (c == '.' || c == '-'));
    if (!named || n == 64) return false;
    out[n++] = c;
  }
  out[n] = 0;
  return n > 0;
}

/* Whether the origin is the front's own site. A page that came over http is not, where the
 * front is behind https: anybody on the way can write it. */
static bool own(const wk_serve_facts *f) {
  size_t len = strlen(f->origin), https = strlen("https://"), http = strlen("http://"), skip;
  if (len > https && same(f->origin, "https://", https))
    skip = https;
  else if (!f->https && len > http && same(f->origin, "http://", http))
    skip = http;
  else
    return false;
  return f->host && strlen(f->host) == len - skip && same(f->origin + skip, f->host, len - skip);
}

static bool is_json(const char *content) {
  static const char json[] = "application/json";
  if (!content) return false;
  content += strspn(content, " \t");
  if (strlen(content) < sizeof json - 1 || !same(content, json, sizeof json - 1)) return false;
  content += sizeof json - 1;
  content += strspn(content, " \t");
  return !*content || *content == ';';
}

/* In this order: whose request it is, the room's name (404), the method (405, or the answer to a
 * preflight), the query (400), the page's site (403), who asks (401, 403, or 500 where the app
 * says nothing usable), and what they may do (426, 403, 415). */
wk_serve_decision wk_serve_decide(const wk_rooms *rooms, const wk_serve_facts *f, wk_request *req) {
  static const char *const ops[] = {"join", "history", "publish"};
  wk_serve_decision d = {0};
  size_t path = strcspn(f->target, "?"), at = strlen(rooms->path);
  if (path < at || memcmp(f->target, rooms->path, at) != 0) return d;
  const char *name = f->target + at, *slash = memchr(name, '/', path - at);
  if (!slash) return d;
  size_t op_len = (size_t)(f->target + path - slash - 1), op = 0;
  while (op < 3 && (strlen(ops[op]) != op_len || memcmp(ops[op], slash + 1, op_len) != 0)) op++;
  if (op == 3) return d;
  d.op = (wk_serve_op)op;
  bool listed = false;
  for (size_t i = 0; f->origin && i < rooms->origin_count; i++) listed |= strcmp(f->origin, rooms->origins[i]) == 0;
  /* A WebSocket is not subject to CORS. */
  d.shared = listed && d.op != WK_SERVE_JOIN;
  d.what = WK_SERVE_STATUS;
  d.why = "";
#define STATUS(code, text) return d.status = (code), d.why = (text), d
  if (!room_name(name, (size_t)(slash - name), d.room)) STATUS(404, "");
  d.method = d.op == WK_SERVE_PUBLISH ? "POST" : "GET";
  if (strcmp(f->method, d.method) != 0) {
    if (strcmp(f->method, "OPTIONS") != 0 || !d.shared) STATUS(405, "");
    d.what = WK_SERVE_PREFLIGHT;
    return d;
  }
  if (!page(f->target, &d)) STATUS(400, "");
  if (f->origin && !listed && !own(f)) STATUS(403, "another site\n");
  wk_room_access access = rooms->who(d.room, req, rooms->context);
  if (access.status == 401 || access.status == 403) STATUS(access.status, "");
  if (access.status || !access.name || !*access.name) STATUS(500, "");
  bool opens = f->upgrade && (strcmp(f->upgrade, "websocket") == 0 || strcmp(f->upgrade, "channel") == 0);
  if (d.op == WK_SERVE_JOIN && !opens) STATUS(426, "a WebSocket\n");
  if (d.op == WK_SERVE_PUBLISH && !access.write) STATUS(403, "");
  /* A form of another site cannot send this without the browser's question. */
  if (d.op == WK_SERVE_PUBLISH && !is_json(f->content)) STATUS(415, "content-type: application/json\n");
#undef STATUS
  d.what = WK_SERVE_ASK;
  /* The app's own may be gone, or be another's, before the room has answered. */
  size_t name_size = strlen(access.name) + 1;
  d.name = malloc(name_size);
  if (!d.name) abort();
  memcpy(d.name, access.name, name_size);
  return d;
}

void wk_serve_decision_free(wk_serve_decision *d) {
  free(d->name);
  d->name = NULL;
}

bool wk_serve_message(wk_bytes sent, wk_bytes *id, wk_bytes *text, char **memory) {
  static const char *const keys[] = {"id", "body"};
  wk_bytes got[2];
  bool ok = wk_json_texts(sent.ptr, sent.len, keys, 2, got, memory);
  *id = got[0];
  *text = got[1];
  return ok && id->len >= 1 && id->len <= 64 && text->len >= 1 && text->len <= TEXT;
}

/* The answer's headers but for the type. */
static wk_response served(wk_response r) {
  wk_response_header(&r, "cache-control", "no-store");
  wk_response_header(&r, "x-content-type-options", "nosniff");
  if (r.status == 503) wk_response_header(&r, "retry-after", "1");
  return r;
}

static bool publish(const wk_rooms *rooms, const wk_serve_decision *d, const wk_room *room, wk_request *req,
                    wk_response *out, wk_room_error *err) {
  wk_bytes sent, id, text, said = {0};
  /* Every byte of a text can be six in JSON. */
  if (!wk_request_body_read_up_to(req, 6 * TEXT + 1024, &sent)) {
    bool large = strcmp(wk_error_kind(), "too-large") == 0;
    *out = served(large ? say(413, "") : say(400, "the body broke off\n"));
    return true;
  }
  char *memory;
  bool ok = wk_serve_message(sent, &id, &text, &memory), done = true;
  wk_room_position at;
  if (!ok) {
    *out = served(say(400, "an id of 1 to 64 bytes and a body of 1 to 65536\n"));
  } else if (rooms->message && !rooms->message(text, d->name, d->room, rooms->context, &said)) {
    *out = served(say(422, ""));
  } else {
    if (!rooms->message) said = text;
    wk_room_publish_message m = {.body = said, .id = id, .has_id = true};
    if (said.len > TEXT)
      *out = served(say(413, ""));
    else if ((done = wk_room_publish(room, &m, 1, &at, err))) {
      char body[64];
      int n = snprintf(body, sizeof body, "{\"e\":%" PRIu64 ",\"n\":%" PRIu64 "}", at.e, at.n);
      *out = served(wk_reply_copy(200, "application/json", body, (size_t)n));
    }
    if (rooms->message) free((void *)said.ptr);
  }
  free(memory);
  return done;
}

/* Asks the room; false if it gave no answer, or none that is one. */
static bool ask(const wk_rooms *rooms, const wk_serve_decision *d, wk_request *req, wk_response *out, wk_room_error *err) {
  char address[70], directory[80];
  snprintf(address, sizeof address, "room/%s", d->room);
  wk_room room = wk_room_client(address);
  const wk_room_position *after = d->has_after ? &d->after : NULL;
  if (d->op == WK_SERVE_JOIN) {
    snprintf(directory, sizeof directory, "directory/bg:%s", d->room);
    return wk_room_join(&room, directory, d->name, after, out, err);
  }
  if (d->op == WK_SERVE_PUBLISH) return publish(rooms, d, &room, req, out, err);
  wk_call_response page;
  if (!wk_room_history_json(&room, after, d->limit, &page, err)) return false;
  *out = served(wk_reply_copy(200, "application/json", page.body.ptr, page.body.len));
  wk_call_response_free(&page);
  return true;
}

bool wk_rooms_serve(wk_request *req, const wk_rooms *rooms, wk_response *out) {
  const char *scheme = wk_scheme(req);
  wk_serve_facts facts = {
      .method = req->method,
      .target = req->path,
      .upgrade = wk_request_header(req, "x-wasmkeep-upgrade"),
      .origin = wk_request_header(req, "origin"),
      .host = wk_host(req),
      .https = strcmp(scheme, "https") == 0,
      .content = wk_request_header(req, "content-type"),
  };
  wk_serve_decision d = wk_serve_decide(rooms, &facts, req);
  wk_room_error err = {0};
  switch (d.what) {
    case WK_SERVE_ELSE: return false;
    case WK_SERVE_STATUS:
      if (d.status == 500)
        fprintf(stderr, "%.*s: `who` gave neither 401 or 403, nor a name\n", (int)strcspn(req->path, "?"), req->path);
      *out = served(say(d.status, d.why));
      break;
    case WK_SERVE_PREFLIGHT:
      *out = served(say(204, ""));
      wk_response_header(out, "access-control-allow-methods", d.method);
      wk_response_header(out, "access-control-allow-headers", "content-type");
      wk_response_header(out, "access-control-max-age", "600");
      break;
    case WK_SERVE_ASK:
      if (ask(rooms, &d, req, out, &err)) break;
      fprintf(stderr, "room %s: %s\n", d.room, err.message);
      /* A room that was not reached is asked again; one that refuses says the same each time. */
      *out = served(d.op != WK_SERVE_JOIN && err.status == 400 ? say(400, "the room refuses this\n")
                                                               : say(503, "room unavailable, retry\n"));
  }
  wk_serve_decision_free(&d);
  if (rooms->origin_count) wk_response_header(out, "vary", "origin");
  /* Never `*`: the request came with the user's cookies. */
  if (d.shared) {
    wk_response_header(out, "access-control-allow-origin", facts.origin);
    wk_response_header(out, "access-control-allow-credentials", "true");
    wk_response_header(out, "access-control-expose-headers", "retry-after");
  }
  return true;
}

bool wk_rooms_disconnect(const char *room, const char *name, wk_room_disconnected *out, wk_room_error *err) {
  char *address = malloc(strlen(room) + 6);
  if (!address) abort();
  sprintf(address, "room/%s", room);
  wk_room to = wk_room_client(address);
  bool ok = wk_room_disconnect(&to, name, out, err);
  free(address);
  return ok;
}

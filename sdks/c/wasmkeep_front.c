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

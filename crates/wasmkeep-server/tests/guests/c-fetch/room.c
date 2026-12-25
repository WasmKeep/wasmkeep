/* `GET /room/<question>?<name>`: what every SDK's client of a big room must
 * answer alike (crates/wasmkeep-server/tests/room_langs.rs asks). */
#include <string.h>

#include "said.h"

static wk_room_error err;

static void say_at(said *s, bool has, wk_room_position p) {
  if (has) say(s, "%llu.%llu", (unsigned long long)p.e, (unsigned long long)p.n);
  else say(s, "-");
}

static void say_published(said *s, const wk_room *room, const wk_room_publish_message *messages, size_t count) {
  wk_room_position at[2];
  if (!wk_room_publish(room, messages, count, at, &err)) {
    say(s, "%s", err.message);
    return;
  }
  for (size_t i = 0; i < count; i++) {
    if (i) say(s, " ");
    say_at(s, true, at[i]);
  }
}

static void say_history(said *s, const wk_room *room, const wk_room_position *after, uint32_t limit, int64_t last) {
  wk_room_history_page h;
  if (!wk_room_history(room, after, limit, last, &h, &err)) {
    say(s, "%s", err.message);
    return;
  }
  say(s, "head ");
  say_at(s, true, h.head);
  say(s, " lost ");
  say_at(s, h.has_lost, (wk_room_position){h.lost.e, h.lost.base});
  say(s, " reset ");
  say_at(s, h.has_reset, h.reset);
  say(s, " more %s", h.more ? "true" : "false");
  for (size_t i = 0; i < h.count; i++) {
    const wk_room_message *m = &h.messages[i];
    say(s, " | ");
    say_at(s, true, m->position);
    say(s, " %s %s", m->has_id ? m->id.ptr : "-", m->body.ptr);
  }
  wk_room_history_free(&h);
}

/* Answers `question` (the path after /room/) on the room `name`. */
wk_response room(const char *question, const char *name) {
  char address[256];
  snprintf(address, sizeof address, "room/%s", name);
  wk_room r = wk_room_client(address), nobody = wk_room_client("nobody/a");
  said s = {.len = 0};
#define IS(name) (strcmp(question, name) == 0)
  if (IS("publish")) {
    wk_room_publish_message m[] = {
        {.body = wk_str("plain"), .id = wk_str("x"), .has_id = true},
        {.body = wk_str("\xef\xbb\xbf" "body"), .id = wk_str("\xef\xbb\xbf" "x"), .has_id = true},
    };
    say_published(&s, &r, m, 2);
  } else if (IS("again")) {
    wk_room_publish_message m[] = {{.body = wk_str("other"), .id = wk_str("x"), .has_id = true},
                                   {.body = wk_str("third")}};
    say_published(&s, &r, m, 2);
  } else if (IS("head")) say_history(&s, &r, NULL, 2000, -1);
  else if (IS("history")) say_history(&s, &r, &(wk_room_position){1, 0}, 2000, -1);
  else if (IS("after")) say_history(&s, &r, &(wk_room_position){1, 1}, 1, -1);
  else if (IS("last")) say_history(&s, &r, NULL, 2000, 1);
  else if (IS("elsewhere")) say_history(&s, &r, &(wk_room_position){9, 9}, 2000, -1);
  else if (IS("page")) {
    wk_call_response page;
    if (wk_room_history_json(&r, &(wk_room_position){1, 2}, 256, &page, &err)) {
      say(&s, "%.*s", (int)page.body.len, page.body.ptr);
      wk_call_response_free(&page);
    } else {
      say(&s, "%s", err.message);
    }
  } else if (IS("empty")) say_published(&s, &r, NULL, 0);
  else if (IS("nowhere")) say_history(&s, &nobody, NULL, 2000, -1);
  else say(&s, "no such question");
  return wk_reply(200, "%s", s.text);
}

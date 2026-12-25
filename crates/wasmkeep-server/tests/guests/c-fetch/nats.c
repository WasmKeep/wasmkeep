/* `GET /nats/<question>?<name>`: what every SDK's NATS client must answer alike
 * (../nats-actor/src/langs.rs is the Rust one;
 * crates/wasmkeep-server/tests/connect_langs.rs asks). */
#include <string.h>

#include "said.h"

static void say_failed(said *s) {
  wk_nats_error e = wk_nats_last_error();
  say(s, "%s ", wk_error_kind());
  if (e.code) say(s, "%u %u", e.code, e.err_code);
  else say(s, "- -");
  say(s, " %s %s: %s", yes(e.unknown_outcome), yes(e.safe_to_retry), wk_error());
}

static void say_published(said *s, bool ok) {
  if (ok) say(s, "published");
  else say_failed(s);
}

static void say_stream(said *s, const char *subject, const wk_header *header) {
  wk_nats_options how = {.headers = header, .header_count = header ? 1 : 0};
  wk_nats_ack ack;
  if (wk_nats_publish_to_stream(&ack, "main", subject, "1", 1, &how)) {
    say(s, "%.*s %llu %s", (int)ack.stream.len, ack.stream.ptr, (unsigned long long)ack.sequence,
        ack.duplicate ? "true" : "false");
  } else {
    say_failed(s);
  }
  wk_nats_ack_free(&ack);
}

static void say_reply(said *s, const char *subject, const char *payload, const wk_nats_options *how) {
  wk_nats_reply reply;
  wk_bytes first;
  if (wk_nats_request(&reply, "main", subject, payload, strlen(payload), how)) {
    if (!wk_nats_reply_header(&reply, "x-langs", &first)) first = wk_str("nothing");
    say(s, "%.*s %.*s", (int)reply.payload.len, reply.payload.ptr, (int)first.len, first.ptr);
  } else {
    say_failed(s);
  }
  wk_nats_reply_free(&reply);
}

/* Answers `question` (the path after /nats/) on `name`. */
wk_response nats(const char *question, const char *name) {
  static const wk_header id = {"Nats-Msg-Id", "k1"}, expected = {"Nats-Expected-Last-Sequence", "9"},
                         asked = {"X-Asked", "asked"};
  char subject[256];
  said s = {.len = 0};
#define IS(name) (strcmp(question, name) == 0)
#define ON(what) (snprintf(subject, sizeof subject, "%s." what, name), subject)
  if (IS("publish")) say_published(&s, wk_nats_publish("main", ON("heard"), "1", 1, NULL));
  else if (IS("stream")) say_stream(&s, ON("stream"), &id);
  else if (IS("stream-refused")) say_stream(&s, ON("stream"), &expected);
  else if (IS("no-stream")) say_stream(&s, ON("none"), NULL);
  else if (IS("request")) say_reply(&s, ON("echo"), "h\xc3\xa9", &(wk_nats_options){.headers = &asked, .header_count = 1});
  else if (IS("nobody")) say_reply(&s, ON("nobody"), "1", NULL);
  else if (IS("late")) say_reply(&s, ON("silent"), "1", &(wk_nats_options){.timeout_ms = 200});
  else if (IS("refused")) say_published(&s, wk_nats_publish("main", "$SYS.no", "1", 1, NULL));
  else if (IS("nowhere") || IS("down")) say_published(&s, wk_nats_publish(question, ON("heard"), "1", 1, NULL));
  else if (IS("large")) {
    void *large = calloc(1, 1500000);
    if (!large) abort();
    say_published(&s, wk_nats_publish("main", ON("heard"), large, 1500000, NULL));
    free(large);
  } else {
    say(&s, "no such question");
  }
  return wk_reply(200, "%s", s.text);
}

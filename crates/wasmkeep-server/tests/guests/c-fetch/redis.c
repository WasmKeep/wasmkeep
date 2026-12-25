/* `GET /redis/<question>?<key>`: what every SDK's Redis client must answer alike
 * (../redis-actor/src/langs.rs is the Rust one;
 * crates/wasmkeep-server/tests/connect_langs.rs asks). */
#include <string.h>

#include "said.h"

static void say_failed(said *s) {
  wk_redis_error e = wk_redis_last_error();
  say(s, "%s %s %s: %s", wk_error_kind(), yes(e.unknown_outcome), yes(e.safe_to_retry), wk_error());
}

static void say_value(said *s, const wk_redis_value *v) {
  switch (v->type) {
    case WK_REDIS_NIL: say(s, "nil"); break;
    case WK_REDIS_STATUS: say(s, "status %.*s", (int)v->as.text.len, v->as.text.ptr); break;
    case WK_REDIS_INTEGER: say(s, "integer %lld", (long long)v->as.integer); break;
    case WK_REDIS_BULK:
      say(s, "bulk ");
      say_hex(s, v->as.text);
      break;
    case WK_REDIS_ERROR: say(s, "error %.*s", (int)v->as.text.len, v->as.text.ptr); break;
    case WK_REDIS_ARRAY:
      say(s, "[");
      for (size_t i = 0; i < v->count; i++) {
        if (i) say(s, ", ");
        say_value(s, &v->items[i]);
      }
      say(s, "]");
      break;
    default: say(s, "another"); break;
  }
}

static void say_reply(said *s, bool ok, wk_redis_reply *reply) {
  if (ok) say_value(s, &reply->value);
  else say_failed(s);
  wk_redis_reply_free(reply);
}

static void say_replies(said *s, bool ok, wk_redis_reply *out, size_t count) {
  if (!ok) {
    say_failed(s);
    return;
  }
  for (size_t i = 0; i < count; i++) {
    if (i) say(s, " ; ");
    say_value(s, &out[i].value);
  }
  wk_redis_replies_free(out, count);
}

/* Answers `question` (the path after /redis/) on `key`. */
wk_response redis(const char *question, const char *key) {
  char name[256];
  snprintf(name, sizeof name, "%s.n", key);
  wk_bytes k = wk_str(key), n = wk_str(name), zero = wk_str("0");
  wk_redis_reply r, out[4];
  said s = {.len = 0};
  bool ok;
#define IS(name) (strcmp(question, name) == 0)
#define ONE(...) (ok = wk_redis_command(&r, "main", __VA_ARGS__), say_reply(&s, ok, &r))
  if (IS("set")) ONE(wk_str("SET"), k, wk_str("d\xc3\xa9j\xc3\xa0"), wk_str("NX"));
  else if (IS("get")) ONE(wk_str("GET"), k);
  else if (IS("incr")) ONE(wk_str("INCR"), k);
  else if (IS("count")) ONE(wk_str("GET"), n);
  else if (IS("script"))
    ONE(wk_str("EVAL"), wk_str("return {1, redis.error_reply('ERR inner'), {'x', {}}, false}"), zero);
  else if (IS("script-fails")) ONE(wk_str("eval"), wk_str("return redis.error_reply('MINE no')"), zero);
  else if (IS("refused")) ONE(wk_str("BLPOP"), k, zero);
  else if (IS("nowhere") || IS("down")) {
    ok = wk_redis_command(&r, question, wk_str("GET"), k);
    say_reply(&s, ok, &r);
  } else if (IS("large"))
    ONE(wk_str("EVAL"), wk_str("local t = {} for i = 1, 1000 do t[i] = i end return t"), zero);
  else if (IS("pipeline")) {
    wk_redis_command_args commands[] = {WK_REDIS_ARGS(wk_str("SET"), n, wk_str("40")),
                                        WK_REDIS_ARGS(wk_str("INCRBY"), n, wk_str("2")), WK_REDIS_ARGS(wk_str("INCR"), k),
                                        WK_REDIS_ARGS(wk_str("GET"), wk_str("langs.missing"))};
    ok = wk_redis_pipeline("main", commands, 4, 0, out);
    say_replies(&s, ok, out, 4);
  } else if (IS("atomic")) {
    wk_redis_command_args commands[] = {WK_REDIS_ARGS(wk_str("INCR"), n), WK_REDIS_ARGS(wk_str("EXPIRE"), n, wk_str("60")),
                                        WK_REDIS_ARGS(wk_str("INCR"), k)};
    ok = wk_redis_atomic("main", commands, 3, 0, out);
    say_replies(&s, ok, out, 3);
  } else if (IS("atomic-refused")) {
    wk_redis_command_args commands[] = {WK_REDIS_ARGS(wk_str("INCR"), n), WK_REDIS_ARGS(wk_str("SET"), n)};
    ok = wk_redis_atomic("main", commands, 2, 0, out);
    say_replies(&s, ok, out, 2);
  } else {
    say(&s, "no such question");
  }
  return wk_reply(200, "%s", s.text);
}

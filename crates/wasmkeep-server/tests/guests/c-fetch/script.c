/* The behaviour script's routes (/sdk/...): what every SDK must answer
 * alike. crates/wasmkeep-server/tests/languages.rs holds the answers; the
 * guests of the other languages have the same routes. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wasmkeep.h"

static bool is(const char *route, const char *name) { return strcmp(route, name) == 0; }

/* Ends the event when a statement that must run did not. */
static int64_t must(int64_t changed) {
  if (changed < 0) abort();
  return changed;
}

static void int_text(char *out, size_t cap, const char *sql) {
  int64_t n;
  if (wk_try_query_int(&n, sql)) snprintf(out, cap, "%lld", (long long)n);
  else snprintf(out, cap, "error");
}

static const char *why(void) {
  return strcmp(wk_error_kind(), "unknown-connection") == 0 ? "gone" : wk_error_kind();
}

void wk_init(void) { must(wk_exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)")); }

void wk_alarm(void) { must(wk_exec("INSERT OR REPLACE INTO t VALUES ('fired', 1)")); }

/* Sends to a client that does not read, until a send fails: /sdk/why says
 * why it did. */
void wk_ws_message(uint64_t conn, wk_bytes data, bool binary) {
  static char frame[65536];
  (void)data;
  (void)binary;
  for (int i = 0; i < 4096; i++) {
    if (!wk_send_binary(conn, frame, sizeof frame)) {
      must(wk_exec("INSERT OR REPLACE INTO t VALUES ('why', ?)", wk_text(why())));
      return;
    }
  }
}

static wk_response values(void) {
  const char *text = "d\xc3\xa9j\xc3\xa0 vu, plus long que vingt-trois octets";
  const unsigned char raw[3] = {0, 255, 7};
  wk_rows r;
  if (!wk_query(&r, "SELECT ?, ?, ?, ?, ?", wk_null(), wk_int(-9007199254740993), wk_real(1.5), wk_text(text),
                wk_blob(raw, 3)))
    abort();
  wk_bytes said = wk_get_text(&r, 0, 3), blob = wk_get_text(&r, 0, 4);
  wk_response out = wk_reply(200, "%zu %zu %s %lld %g %.*s %zu:%u", r.count, r.columns,
                             wk_get(&r, 0, 0).type == WK_NULL ? "true" : "false", (long long)wk_get_int(&r, 0, 1),
                             wk_get(&r, 0, 2).as.real, (int)said.len, said.ptr, blob.len, (unsigned char)blob.ptr[1]);
  wk_rows_free(&r);
  return out;
}

/* `ran`, or the last error as `kind: message`. */
static void said(char out[256], bool ran) {
  if (ran) snprintf(out, 256, "ran");
  else snprintf(out, 256, "%s: %s", wk_error_kind(), wk_error());
}

static void keep(void) { must(wk_exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')")); }

/* A flush after a write, one inside a transaction, then a write that no
 * flush covers. */
static wk_response flush(void) {
  char flushed[256], inside[256];
  keep();
  said(flushed, wk_flush());
  must(wk_exec("BEGIN"));
  said(inside, wk_flush());
  must(wk_exec("ROLLBACK"));
  keep();
  return wk_reply(200, "%s | %s", flushed, inside);
}

/* A durable delete inside a transaction, one outside, then a statement. */
static wk_response delete_durable(void) {
  char inside[256], deleted[256], after[256];
  wk_rows r;
  must(wk_exec("BEGIN"));
  said(inside, wk_delete_self_durable());
  must(wk_exec("ROLLBACK"));
  said(deleted, wk_delete_self_durable());
  said(after, wk_query(&r, "SELECT 1"));
  return wk_reply(200, "%s | %s | %s", inside, deleted, after);
}

static wk_response tx(void) {
  const char *count = "SELECT count(*) FROM t WHERE k = 'tx'";
  must(wk_exec("BEGIN"));
  must(wk_exec("INSERT INTO t VALUES ('tx', 1)"));
  must(wk_exec("ROLLBACK"));
  int64_t rolled_back = wk_query_int(count);
  must(wk_exec("BEGIN"));
  must(wk_exec("INSERT INTO t VALUES ('tx', 1)"));
  bool taken = wk_exec_durable("INSERT INTO t VALUES ('tx2', 1)") >= 0;
  char inside[32];
  snprintf(inside, sizeof inside, "%s", taken ? "taken" : wk_error_kind());
  must(wk_exec_durable("COMMIT"));
  return wk_reply(200, "%lld %s %lld", (long long)rolled_back, inside, (long long)wk_query_int(count));
}

/* The value at `key`, or `none`, after `out`. */
static void value_of(const wk_kv *store, const char *key, char *out, size_t cap) {
  wk_kv_error err;
  wk_kv_entry e;
  int got = wk_kv_get(store, wk_str(key), &e, &err);
  if (got < 0) abort();
  if (got == 0) {
    snprintf(out, cap, "none");
    return;
  }
  snprintf(out, cap, "%.*s", (int)e.value.len, e.value.ptr);
  wk_kv_entry_free(&e);
}

static wk_response ttl(void) {
  wk_kv store = wk_kv_client("kv", 1);
  wk_kv_error err;
  uint64_t version;
  wk_kv_put_options options = {.has_ttl = true, .ttl_ms = 0};
  if (!wk_kv_put_with(&store, wk_str("at-once"), wk_str("v"), &options, &version, &err)) abort();
  if (!wk_kv_put(&store, wk_str("kept"), wk_str("v"), &version, &err)) abort();
  char gone[32], kept[32];
  value_of(&store, "at-once", gone, sizeof gone);
  value_of(&store, "kept", kept, sizeof kept);
  return wk_reply(200, "%s %s", gone, kept);
}

static wk_response texts(void) {
  wk_kv store = wk_kv_client("kv", 1), nowhere = wk_kv_client("nowhere", 1);
  wk_kv_error taken, too_long, no_class;
  wk_kv_entry e;
  uint64_t version;
  char key[1026];
  memset(key, 'k', 1025);
  key[1025] = 0;
  if (!wk_kv_put(&store, wk_str("taken"), wk_str("v"), &version, &taken)) abort();
  if (wk_kv_compare_and_set(&store, wk_str("taken"), NULL, wk_str("w"), &version, &taken)) abort();
  if (wk_kv_get(&store, wk_str(key), &e, &too_long) >= 0) abort();
  if (wk_kv_get(&nowhere, wk_str("k"), &e, &no_class) >= 0) abort();
  return wk_reply(200, "%s | %s | %s", taken.message, too_long.message, no_class.message);
}

/* The header `x-twice` of this request, of an actor's answer and of a
 * server's: each has it twice. */
static wk_response first(wk_request *req, const char *url) {
  wk_call_response called;
  if (!wk_call("counter/other", "GET", "/sdk/twice", NULL, 0, &called)) abort();
  wk_bytes name, value = {"", 0};
  for (size_t i = 0; wk_call_response_header(&called, i, &name, &value); i++)
    if (name.len == 7 && memcmp(name.ptr, "x-twice", 7) == 0) break;
  wk_http_response got;
  if (!wk_http_fetch(&(wk_http_request){.url = url}, &got)) abort();
  wk_response out = wk_reply(200, "%s %.*s %s", wk_request_header(req, "x-twice"), (int)value.len, value.ptr,
                             wk_http_header(&got, "x-twice"));
  wk_call_response_free(&called);
  wk_http_response_free(&got);
  return out;
}

static wk_response called_by(wk_request *req) {
  wk_caller who = wk_get_caller(req);
  const char *host = wk_host(req), *scheme = wk_scheme(req);
  /* Asked again, it says the same, and what it said before stays. */
  wk_caller again = wk_get_caller(req);
  if (who.from != again.from || who.address.name != again.address.name) abort();
  if (who.from == WK_FROM_ACTOR)
    return wk_reply(200, "actor %s/%s/%s %s %s", who.address.tenant, who.address.class_name, who.address.name, host,
                    scheme);
  return wk_reply(200, "%s %s %s", who.from == WK_FROM_FRONT ? "front" : "outside", host, scheme);
}

/* A header read first, and used after the others were. */
static wk_response header_values(wk_request *req) {
  const char *one = wk_request_header(req, "x-one");
  const char *two = wk_request_header(req, "x-two");
  wk_caller who = wk_get_caller(req);
  const char *scheme = wk_scheme(req);
  return wk_reply(200, "%s %s %s %s", one, two, scheme, who.from == WK_FROM_OUTSIDE ? "outside" : "inside");
}

/* What another actor reads of this one, which gives itself out as the front. */
static wk_response called(void) {
  static const wk_header forged = {"x-wasmkeep-caller", "default/_front/main"};
  wk_call_response r;
  if (!wk_call_with_headers("counter/other", "GET", "/sdk/caller", &forged, 1, NULL, 0, &r)) abort();
  wk_response out = wk_reply(200, "%.*s", (int)r.body.len, r.body.ptr);
  wk_call_response_free(&r);
  return out;
}

static wk_response unavailable(void) {
  wk_call_response r;
  if (wk_call("nowhere/x", "GET", "/", NULL, 0, &r)) abort();
  return wk_unavailable();
}

static wk_response zero(const char *url) {
  wk_http_response got;
  wk_http_fetch(&(wk_http_request){.url = url, .timeout_ms = 0, .limit = 0}, &got);
  wk_response out = got.ok ? wk_reply(200, "%u:%.*s", got.status, (int)got.body.len, got.body.ptr)
                           : wk_reply(200, "error: %s", got.error);
  wk_http_response_free(&got);
  return out;
}

static wk_response many_calls(void) {
  static const char *const to[3] = {"counter/other", "nowhere/x", "counter/a"};
  wk_call_entry calls[3] = {0};
  wk_call_result got[3];
  char said[3][32];
  for (int i = 0; i < 3; i++) calls[i].address = to[i], calls[i].path = "/sdk/twice";
  wk_call_many(calls, 3, got);
  for (int i = 0; i < 3; i++) {
    if (got[i].ok) snprintf(said[i], sizeof said[i], "%u", got[i].response.status);
    else snprintf(said[i], sizeof said[i], "%s", got[i].error_kind);
    wk_call_result_free(&got[i]);
  }
  return wk_reply(200, "%s %s %s", said[0], said[1], said[2]);
}

static wk_response many(void) {
  static char kilobyte[1000];
  int64_t sum = 0;
  for (int i = 0; i < 2000; i++) sum += wk_query_int("SELECT length(?)", wk_blob(kilobyte, sizeof kilobyte));
  return wk_reply(200, "%lld", (long long)sum);
}

/* Answers `route` (the path after /sdk/); `url` is the query's. */
wk_response script(wk_request *req, const char *route, const char *url) {
  wk_response ok = wk_reply(200, "ok");
  if (is(route, "values")) return values();
  if (is(route, "syntax")) return wk_reply(200, "%s", wk_exec("NOT SQL") < 0 ? wk_error_kind() : "ran");
  if (is(route, "durable")) {
    int64_t n = must(wk_exec_durable("INSERT INTO t VALUES ('durable', ?)", wk_int(1)));
    return wk_reply(200, "%lld %s", (long long)n, wk_exec_durable("BEGIN") >= 0 ? "began" : "refused");
  }
  if (is(route, "tx")) return tx();
  if (is(route, "int")) {
    char one[32], failed[32], none[32];
    int_text(one, sizeof one, "SELECT 7");
    int_text(none, sizeof none, "SELECT 1 WHERE 0");
    int_text(failed, sizeof failed, "NOT SQL");
    return wk_reply(200, "%s %s %s", one, failed, none);
  }
  if (is(route, "keep")) {
    keep();
    return wk_reply(200, "%lld", (long long)wk_query_int("SELECT count(*) FROM t WHERE v = 'kept'"));
  }
  if (is(route, "delete")) {
    wk_delete_self();
    return wk_reply(200, "deleted");
  }
  if (is(route, "flush")) return flush();
  if (is(route, "delete-durable")) return delete_durable();
  if (is(route, "who")) {
    wk_address a = wk_self_address();
    return wk_reply(200, "%s/%s/%s", a.tenant, a.class_name, a.name);
  }
  /* What the language draws from: another instance draws others. (`rand()` is
   * the same in every program that does not call `srand`.) */
  if (is(route, "random")) return wk_reply(200, "%u-%u", arc4random(), arc4random());
  if (is(route, "env")) return wk_reply(200, "%s", wk_env("NOT_SET") ? wk_env("NOT_SET") : "none");
  if (is(route, "many")) return many();
  if (is(route, "alarm")) {
    wk_alarm_set(wk_now_ms() + 50);
    return wk_reply(200, "%s", wk_alarm_get(NULL) ? "true" : "false");
  }
  if (is(route, "fired"))
    return wk_reply(200, "%lld", (long long)wk_query_int("SELECT count(*) FROM t WHERE k = 'fired'"));
  if (is(route, "fails")) must(wk_exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)"));
  if (is(route, "many-calls")) return many_calls();
  if (is(route, "ttl")) return ttl();
  if (is(route, "texts")) return texts();
  if (is(route, "gone")) return wk_reply(200, "%s", wk_send(999999, "x") ? "sent" : why());
  if (is(route, "why")) {
    wk_rows r;
    if (!wk_query(&r, "SELECT v FROM t WHERE k = 'why'")) abort();
    wk_bytes said = wk_get_text(&r, 0, 0);
    wk_response out = r.count ? wk_reply(200, "%.*s", (int)said.len, said.ptr) : wk_reply(200, "nothing");
    wk_rows_free(&r);
    return out;
  }
  if (is(route, "caller")) return called_by(req);
  if (is(route, "called")) return called();
  if (is(route, "header-values")) return header_values(req);
  if (is(route, "unavailable")) return unavailable();
  if (is(route, "zero")) return zero(url);
  if (is(route, "first")) return first(req, url);
  if (is(route, "twice")) {
    wk_response_header(&ok, "x-twice", "one");
    wk_response_header(&ok, "x-twice", "two");
    return ok;
  }
  if (is(route, "type")) {
    wk_response_header(&ok, "content-type", "a/b");
    return ok;
  }
  if (is(route, "bad-header")) {
    wk_response_header(&ok, "x-good", "1");
    wk_response_header(&ok, "bad name", "2");
    wk_response_header(&ok, "x-bad", "a\nb");
    wk_response_header(&ok, "x-after", "3");
    return ok;
  }
  if (is(route, "echo")) {
    wk_bytes body = wk_request_body(req);
    wk_response out = wk_reply_copy(201, wk_request_header(req, "content-type"), body.ptr, body.len);
    wk_response_header(&out, "x-method", req->method);
    return out;
  }
  return wk_reply(404, "no such route\n");
}

/* The C SDK (sdks/c) flat, for the languages that call C but cannot hold its
 * structs: the Blood and Goose SDKs (sdks/blood, sdks/goose) build on it.
 *
 * Only integers, floats and byte slices (pointer, size_t) cross. Bytes for
 * the caller wait in `out` until it copies them (wk_flat_take). Results live
 * until the event ends. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "actor.h"
#include "wasmkeep.h"

#ifdef snprintf
/* Blood's runtime for wasm defines some libc functions itself, and they win
 * over wasi-libc's for all the C linked with it. Its snprintf writes an
 * empty string, so build.sh compiles the C with snprintf named this. */
__attribute__((format(printf, 3, 4))) int snprintf(char *restrict into, size_t n, const char *restrict format, ...) {
  va_list args;
  va_start(args, format);
  int wrote = vsnprintf(into, n, format, args);
  va_end(args);
  return wrote;
}
#endif

/* ------------------------------------------------- the app's hooks */

/* What an app may export. These defaults stand in for the ones it leaves
 * out. actor_start comes before each of them, for a language whose runtime
 * must be started: on-init is not run at every wake. */
__attribute__((weak)) void actor_start(void) {}
__attribute__((weak)) void actor_init(void) {}
__attribute__((weak)) void actor_alarm(void) {}
__attribute__((weak)) void actor_fetch(void);

/* ------------------------------------------------- one event's memory */

typedef struct block {
  struct block *next;
} block;

static block *blocks;       /* freed when the event ends */
static wk_request *request; /* during fetch */
static wk_response response;
static bool responded;

static wk_rows *rows;
static size_t row_sets;
static wk_http_response *fetched;
static size_t fetches;

/* Out of memory ends the event: a trap, and nothing is acknowledged. */
static void *checked(void *p) {
  if (!p) __builtin_trap();
  return p;
}

static void *event_alloc(size_t n) {
  if (n > SIZE_MAX - 16) __builtin_trap();
  block *b = checked(malloc(16 + n));
  b->next = blocks;
  blocks = b;
  return (char *)b + 16;
}

/* A slice as a C string that lives until the event ends. A NUL
 * inside would cut it short, so it is refused by `has_nul` first. */
static char *text(const uint8_t *p, size_t n) {
  char *s = event_alloc(n + 1);
  if (n) memcpy(s, p, n);
  s[n] = 0;
  return s;
}

static bool has_nul(const uint8_t *p, size_t n) { return n && memchr(p, 0, n); }

static wk_value *params;
static size_t param_count, param_cap;
static wk_header *headers;
static size_t header_count, header_cap;

static void event_end(void) {
  for (size_t i = 0; i < row_sets; i++) wk_rows_free(&rows[i]);
  for (size_t i = 0; i < fetches; i++) wk_http_response_free(&fetched[i]);
  row_sets = fetches = param_count = header_count = 0;
  while (blocks) {
    block *next = blocks->next;
    free(blocks);
    blocks = next;
  }
}

/* ------------------------------------------------------ bytes to the caller */

static const char *out;
static size_t out_size;

static size_t give(const char *p, size_t n) {
  out = p;
  out_size = p ? n : 0;
  return out_size;
}
static size_t give_text(const char *s) { return give(s, s ? strlen(s) : 0); }

/* Copies what the last call gave; `n` is the length that call returned. */
void wk_flat_take(uint8_t *into, size_t n) {
  if (n != out_size) __builtin_trap();
  if (n) memcpy(into, out, n);
}

/* ------------------------------------------------------------- errors */

static const char *error_kind = "", *error_text = "";

static void sdk_error(void) {
  error_kind = wk_error_kind();
  error_text = wk_error();
}
static void own_error(const char *kind, const char *message) {
  error_kind = kind;
  error_text = message;
}
size_t wk_flat_error_kind(void) { return give_text(error_kind); }
size_t wk_flat_error(void) { return give_text(error_text); }

/* ------------------------------------------------------------ storage */

static wk_value *param(void) {
  if (param_count == param_cap) {
    param_cap = param_cap ? param_cap * 2 : 8;
    params = checked(realloc(params, param_cap * sizeof *params));
  }
  return &params[param_count++];
}
void wk_flat_param_null(void) { *param() = wk_null(); }
void wk_flat_param_int(int64_t v) { *param() = wk_int(v); }
void wk_flat_param_real(double v) { *param() = wk_real(v); }
void wk_flat_param_text(const uint8_t *p, size_t n) { *param() = wk_text_n(text(p, n), n); }
void wk_flat_param_blob(const uint8_t *p, size_t n) { *param() = wk_blob(text(p, n), n); }

typedef int64_t statement(const char *sql, const wk_value *params, size_t n);
static int64_t run(statement *f, const uint8_t *sql, size_t n) {
  size_t count = param_count;
  param_count = 0;
  if (has_nul(sql, n)) return own_error("syntax", "a NUL byte in the statement"), -1;
  int64_t changed = f(text(sql, n), params, count);
  if (changed < 0) sdk_error();
  return changed;
}

/* With the parameters given since the last statement; -1: failed. */
int64_t wk_flat_exec(const uint8_t *sql, size_t n) { return run(wk_exec_v, sql, n); }
int64_t wk_flat_exec_durable(const uint8_t *sql, size_t n) { return run(wk_exec_durable_v, sql, n); }

/* 0, or -1: failed. */
static int64_t done(bool ok) {
  if (!ok) sdk_error();
  return ok ? 0 : -1;
}
int64_t wk_flat_flush(void) { return done(wk_flush()); }
int64_t wk_flat_delete_self_durable(void) { return done(wk_delete_self_durable()); }

/* The result's number, for the calls below; -1: failed. */
int32_t wk_flat_query(const uint8_t *sql, size_t n) {
  size_t count = param_count;
  param_count = 0;
  if (has_nul(sql, n)) return own_error("syntax", "a NUL byte in the statement"), -1;
  rows = checked(realloc(rows, (row_sets + 1) * sizeof *rows));
  if (!wk_query_v(&rows[row_sets], text(sql, n), params, count)) return sdk_error(), -1;
  return (int32_t)row_sets++;
}

static wk_value cell(uint32_t set, uint32_t row, uint32_t column) {
  return set < row_sets ? wk_get(&rows[set], row, column) : wk_null();
}
uint32_t wk_flat_row_count(uint32_t set) { return set < row_sets ? (uint32_t)rows[set].count : 0; }
uint32_t wk_flat_column_count(uint32_t set) { return set < row_sets ? (uint32_t)rows[set].columns : 0; }
uint32_t wk_flat_cell_type(uint32_t set, uint32_t row, uint32_t column) { return cell(set, row, column).type; }
int64_t wk_flat_cell_int(uint32_t set, uint32_t row, uint32_t column) {
  return set < row_sets ? wk_get_int(&rows[set], row, column) : 0;
}
double wk_flat_cell_real(uint32_t set, uint32_t row, uint32_t column) {
  wk_value v = cell(set, row, column);
  return v.type == WK_REAL ? v.as.real : v.type == WK_INTEGER ? (double)v.as.integer : 0;
}
size_t wk_flat_cell_bytes(uint32_t set, uint32_t row, uint32_t column) {
  wk_value v = cell(set, row, column);
  return v.type == WK_TEXT || v.type == WK_BLOB ? give(v.as.bytes.ptr, v.as.bytes.len) : give(NULL, 0);
}

/* ------------------------------------------- alarm, clock, who and env */

void wk_flat_alarm_set(int64_t at_ms) { wk_alarm_set(at_ms); }
void wk_flat_alarm_clear(void) { wk_alarm_clear(); }
/* -1: none. */
int64_t wk_flat_alarm_get(void) {
  int64_t at;
  return wk_alarm_get(&at) ? at : -1;
}
int64_t wk_flat_now_ms(void) { return wk_now_ms(); }

size_t wk_flat_self(uint32_t part) {
  wk_address self = wk_self_address();
  return give_text(part == 0 ? self.tenant : part == 1 ? self.class_name : self.name);
}
/* Whether it is set; wk_flat_env_len then gives it. */
bool wk_flat_env(const uint8_t *name, size_t n) {
  if (has_nul(name, n)) return false;
  const char *value = wk_env(text(name, n));
  give_text(value);
  return value != NULL;
}
size_t wk_flat_given(void) { return out_size; }

/* The message of a failed init or alarm: the event is tried again. */
void wk_flat_fail(const uint8_t *p, size_t n) {
  static char *kept; /* read after the hook returns, so past event_end */
  free(kept);
  kept = checked(malloc(n + 1));
  if (n) memcpy(kept, p, n);
  kept[n] = 0;
  wk_fail(kept);
}

/* A line in the node's log. Through the world's own stderr: write(2) would
 * make the adapter import wasi:filesystem, which is not in the world. */
void wk_flat_log(const uint8_t *p, size_t n) {
  wasi_io_streams_own_output_stream_t err = wasi_cli_stderr_get_stderr();
  while (n) {
    actor_list_u8_t part = {(uint8_t *)p, n < 4096 ? n : 4096};
    wasi_io_streams_stream_error_t e;
    if (!wasi_io_streams_method_output_stream_blocking_write_and_flush(wasi_io_streams_borrow_output_stream(err), &part,
                                                                       &e)) {
      wasi_io_streams_stream_error_free(&e);
      break;
    }
    p += part.len;
    n -= part.len;
  }
  wasi_io_streams_output_stream_drop_own(err);
}

/* ------------------------------------------------------------- request */

size_t wk_flat_method(void) { return give_text(request ? request->method : NULL); }
size_t wk_flat_path(void) { return give_text(request ? request->path : NULL); }
bool wk_flat_header(const uint8_t *name, size_t n) {
  if (!request || has_nul(name, n)) return false;
  const char *value = wk_request_header(request, text(name, n));
  give_text(value);
  return value != NULL;
}
bool wk_flat_body(void) {
  wk_bytes body = {NULL, 0};
  if (!request) return own_error("body", "no request"), false;
  if (!wk_request_body_read(request, &body)) return sdk_error(), false;
  give(body.ptr, body.len);
  return true;
}

void wk_flat_reply(uint32_t status, const uint8_t *type, size_t type_len, const uint8_t *body, size_t n) {
  /* The type outlives the hook: the C SDK reads it after wk_fetch returns. */
  static char *kept;
  free(kept);
  kept = checked(malloc(type_len + 1));
  if (type_len) memcpy(kept, type, type_len);
  kept[type_len] = 0;
  response = wk_reply_copy((uint16_t)status, type_len ? kept : NULL, body, n);
  responded = true;
}
void wk_flat_reply_header(const uint8_t *name, size_t name_len, const uint8_t *value, size_t value_len) {
  if (responded && !has_nul(name, name_len))
    wk_response_header_n(&response, text(name, name_len), (const char *)value, value_len);
}

/* ------------------------------------------------------- outbound HTTP */

void wk_flat_fetch_header(const uint8_t *name, size_t name_len, const uint8_t *value, size_t value_len) {
  if (header_count == header_cap) {
    header_cap = header_cap ? header_cap * 2 : 8;
    headers = checked(realloc(headers, header_cap * sizeof *headers));
  }
  headers[header_count++] = (wk_header){text(name, name_len), text(value, value_len)};
}

/* The response's number, with the headers given since the last request;
 * -1: none came whole. */
int32_t wk_flat_fetch(const uint8_t *method, size_t method_len, const uint8_t *url, size_t url_len, const uint8_t *body,
                  size_t body_len, uint32_t timeout_ms, uint32_t limit) {
  wk_http_request r = {.url = text(url, url_len),
                       .method = text(method, method_len),
                       .headers = headers,
                       .header_count = header_count,
                       .body = body_len ? body : NULL,
                       .body_len = body_len,
                       .timeout_ms = timeout_ms,
                       .limit = limit};
  header_count = 0;
  if (has_nul(url, url_len) || has_nul(method, method_len))
    return own_error("fetch", "a NUL byte in the URL or the method"), -1;
  fetched = checked(realloc(fetched, (fetches + 1) * sizeof *fetched));
  wk_http_response *got = &fetched[fetches++]; /* freed in both cases */
  if (!wk_http_fetch(&r, got)) return own_error("fetch", got->error ? got->error : wk_error()), -1;
  return (int32_t)(fetches - 1);
}
uint32_t wk_flat_fetched_status(uint32_t i) { return i < fetches ? fetched[i].status : 0; }
size_t wk_flat_fetched_body(uint32_t i) {
  return i < fetches ? give(fetched[i].body.ptr, fetched[i].body.len) : give(NULL, 0);
}
bool wk_flat_fetched_header(uint32_t i, const uint8_t *name, size_t n) {
  if (i >= fetches || has_nul(name, n)) return false;
  const char *value = wk_http_header(&fetched[i], text(name, n));
  give_text(value);
  return value != NULL;
}

/* -------------------------------------------------- the C SDK's hooks */

void wk_init(void) {
  actor_start();
  actor_init();
  event_end();
}
void wk_alarm(void) {
  actor_start();
  actor_alarm();
  event_end();
}

__attribute__((weak)) void actor_fetch(void) {
  static const char none[] = "no fetch handler\n";
  wk_flat_reply(404, NULL, 0, (const uint8_t *)none, sizeof none - 1);
}
wk_response wk_fetch(wk_request *req) {
  request = req;
  responded = false;
  actor_start();
  actor_fetch();
  request = NULL;
  event_end();
  if (!responded) return wk_reply_static(500, NULL, "actor error\n", strlen("actor error\n"));
  return response;
}

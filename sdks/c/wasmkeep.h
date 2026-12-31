/* The WasmKeep C SDK: write actors as a few plain C functions.
 *
 *   #include "wasmkeep.h"
 *
 *   void wk_init(void) {
 *     wk_exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)");
 *   }
 *
 *   wk_response wk_fetch(wk_request *req) {
 *     wk_exec("INSERT INTO hits (at) VALUES (?)", wk_int(wk_now_ms()));
 *     return wk_reply(200, "%lld hits on %s\n", (long long)wk_query_int("SELECT count(*) FROM hits"), req->path);
 *   }
 *
 * Define only the hooks you need; the others have defaults (fetch answers
 * 404, a WebSocket is refused). Every hook runs one event at a
 * time per actor: no locks needed.
 *
 * Build: compile wasmkeep.c, wasmkeep_kv.c, wasmkeep_wire.c,
 * wasmkeep_workflow.c and wasmkeep_patterns.c and your file together with
 * the bindings `wit-bindgen c` generates for the `actor` world (see
 * examples/c-counter). The key-value and queue clients are declared in
 * wasmkeep_kv.h, the workflow client in wasmkeep_workflow.h, the scaling
 * patterns' callers in wasmkeep_patterns.h; this header includes them.
 *
 * Strings passed in are NUL-terminated. Text and blobs read back are
 * `wk_bytes` (pointer and length, not NUL-terminated: print them with
 * "%.*s", (int)b.len, b.ptr), valid until the rows or response holding them
 * are freed. */
#ifndef WASMKEEP_H
#define WASMKEEP_H

/* This SDK's version: the WasmKeep release it comes with, the server's
 * version (scripts/check-versions.py keeps them equal). */
#define WASMKEEP_SDK_VERSION "0.31.0"

#include <stdarg.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ------------------------------------------------------------- values */

/* What an actor has and a front (compiled with -DWK_FRONT, wasmkeep_front.h) has not:
 * the compiler says why. */
#ifdef WK_FRONT
#define WK_IS_FRONT 1
#define WK_ACTOR_ONLY                                                                                  \
  __attribute__((unavailable("a front has no storage, alarms or WebSockets of its own, since each "    \
                             "request gets a new one: keep state in an actor, and call it")))
#else
#define WK_IS_FRONT 0
#define WK_ACTOR_ONLY
#endif

typedef struct wk_bytes {
  const char *ptr;
  size_t len;
} wk_bytes;

typedef enum wk_type { WK_NULL, WK_INTEGER, WK_REAL, WK_TEXT, WK_BLOB } wk_type;

/* A value bound to or read from SQL. */
typedef struct wk_value {
  wk_type type;
  union {
    int64_t integer;
    double real;
    wk_bytes bytes; /* text or blob */
  } as;
} wk_value;

static inline wk_value wk_null(void) { wk_value v = {WK_NULL, {0}}; return v; }
static inline wk_value wk_int(int64_t i) { wk_value v = {WK_INTEGER, {0}}; v.as.integer = i; return v; }
static inline wk_value wk_real(double r) { wk_value v = {WK_REAL, {0}}; v.as.real = r; return v; }
static inline wk_value wk_text_n(const char *s, size_t n) { wk_value v = {WK_TEXT, {0}}; v.as.bytes.ptr = s; v.as.bytes.len = n; return v; }
static inline wk_value wk_text(const char *s) { return wk_text_n(s, strlen(s)); }
static inline wk_value wk_blob(const void *p, size_t n) { wk_value v = {WK_BLOB, {0}}; v.as.bytes.ptr = (const char *)p; v.as.bytes.len = n; return v; }

/* (params, count) from a variable list of wk_value: wk_exec(sql, wk_int(1), wk_text("x")). */
#define WK_PARAMS(...) \
  ((const wk_value[]){wk_null(), ##__VA_ARGS__} + 1), \
  (sizeof((const wk_value[]){wk_null(), ##__VA_ARGS__}) / sizeof(wk_value) - 1)

/* ------------------------------------------------------------ storage */

/* The last failure (SQL, call, body read), NUL-terminated; "" if none. */
const char *wk_error(void);
/* SQL failures: syntax, constraint, bind, multiple-statements,
 * quota-exceeded, not-allowed, internal. Calls: invalid-address, reentrant,
 * too-large, timeout, failed. Request body reads: body. Outbound HTTP
 * (wk_http_fetch): fetch. WebSocket messages: unknown-connection,
 * backpressure. */
const char *wk_error_kind(void);
/* (For this SDK's other files.) Sets both. `kind` must be a literal. */
void wk_set_error_(const char *kind, const char *message);

/* Runs a statement that returns no rows. Returns the rows changed, or -1
 * (see wk_error). */
int64_t wk_exec_v(const char *sql, const wk_value *params, size_t n) WK_ACTOR_ONLY;
#define wk_exec(sql, ...) wk_exec_v((sql), WK_PARAMS(__VA_ARGS__))

/* Like wk_exec, but returns only once the write is durable (replicated to
 * the cluster's bucket, or fsynced on a single node). Inside a transaction it
 * takes only COMMIT (or END), which makes the whole transaction durable.
 * In a class with gated writes it returns once the write is committed on this
 * node: the host holds back what leaves the actor until the bucket has the
 * write, and flush is the call that waits for the bucket. */
int64_t wk_exec_durable_v(const char *sql, const wk_value *params, size_t n) WK_ACTOR_ONLY;
#define wk_exec_durable(sql, ...) wk_exec_durable_v((sql), WK_PARAMS(__VA_ARGS__))

/* Rows from a query. Free with wk_rows_free. */
typedef struct wk_rows {
  size_t count;   /* rows */
  size_t columns;
  void *raw_;     /* private */
} wk_rows;

/* Runs a query. Returns false on failure (see wk_error), with *rows empty. */
bool wk_query_v(wk_rows *rows, const char *sql, const wk_value *params, size_t n) WK_ACTOR_ONLY;
#define wk_query(rows, sql, ...) wk_query_v((rows), (sql), WK_PARAMS(__VA_ARGS__))
void wk_rows_free(wk_rows *rows);

/* A cell; WK_NULL outside the result. */
wk_value wk_get(const wk_rows *rows, size_t row, size_t column);
/* A column's index by name, or -1. */
long wk_column(const wk_rows *rows, const char *name);
static inline int64_t wk_get_int(const wk_rows *r, size_t row, size_t col) {
  wk_value v = wk_get(r, row, col);
  return v.type == WK_INTEGER ? v.as.integer : v.type == WK_REAL ? (int64_t)v.as.real : 0;
}
static inline wk_bytes wk_get_text(const wk_rows *r, size_t row, size_t col) {
  wk_value v = wk_get(r, row, col);
  wk_bytes empty = {"", 0};
  return v.type == WK_TEXT || v.type == WK_BLOB ? v.as.bytes : empty;
}

/* The first column of the first row as an integer, into *value. Returns false
 * (see wk_error) if the query failed, and if it gave no row (kind
 * "internal"); *value is then 0. */
bool wk_try_query_int_v(int64_t *value, const char *sql, const wk_value *params, size_t n) WK_ACTOR_ONLY;
#define wk_try_query_int(value, sql, ...) wk_try_query_int_v((value), (sql), WK_PARAMS(__VA_ARGS__))
/* The same, for a query that cannot fail or be without a row (a count):
 * either ends the event as a trap does, with the reason in the log. */
int64_t wk_query_int_v(const char *sql, const wk_value *params, size_t n) WK_ACTOR_ONLY;
#define wk_query_int(sql, ...) wk_query_int_v((sql), WK_PARAMS(__VA_ARGS__))

/* Deletes this actor once the current event ends. */
void wk_delete_self(void) WK_ACTOR_ONLY;

/* Deletes this actor now, and returns only once the delete is durable
 * (recorded in the cluster's bucket, or the files removed and fsynced on a
 * single node). Later storage calls in the same event fail with not-allowed.
 * Returns false on failure (see wk_error_kind): not-allowed inside a
 * transaction (nothing changed), internal when the delete is not known to be
 * durable (it may still land; calling it again is safe). */
bool wk_delete_self_durable(void) WK_ACTOR_ONLY;

/* Returns once every write this actor committed before the call is durable
 * (in the cluster's bucket, or fsynced on a single node), without running a
 * statement. Returns false on failure (see wk_error_kind): not-allowed inside
 * a transaction (use wk_exec_durable("COMMIT")), internal when those writes
 * are not known to be durable: fail the request. A wk_error() that starts
 * `not durable: still uploading` means that they stay committed here and
 * usually become durable soon after. */
bool wk_flush(void) WK_ACTOR_ONLY;

/* This actor's own address. The strings are NUL-terminated and live as long
 * as the instance; "class_name/name" is what wk_call takes (the name is not
 * encoded). */
typedef struct wk_address {
  const char *tenant;
  const char *class_name;
  const char *name;
} wk_address;
wk_address wk_self_address(void);

/* Configuration and secrets the operator gives this class (wasmkeep serve
 * --env CLASS=FILE): the value of `name`, or NULL if it is not set. The
 * string lives as long as the instance. */
const char *wk_env(const char *name);

/* Wall-clock time, in ms since the Unix epoch. */
int64_t wk_now_ms(void);

/* ------------------------------------------------------------- alarms */

/* The actor's single alarm (ms since the Unix epoch). It fires wk_alarm()
 * at least once, also after a crash or a move to another node. */
void wk_alarm_set(int64_t at_ms) WK_ACTOR_ONLY;
bool wk_alarm_get(int64_t *at_ms) WK_ACTOR_ONLY;
void wk_alarm_clear(void) WK_ACTOR_ONLY;

/* --------------------------------------------------------- WebSockets */

/* Sends a message. Returns false if it was not queued; wk_error_kind says why:
 * "unknown-connection" (closed, or another actor's) or "backpressure" (the
 * client is not reading fast enough, and this message was dropped). */
bool wk_send(uint64_t conn, const char *text) WK_ACTOR_ONLY;
bool wk_send_n(uint64_t conn, const char *text, size_t len) WK_ACTOR_ONLY;
bool wk_send_binary(uint64_t conn, const void *data, size_t len) WK_ACTOR_ONLY;
/* Sends text to every open connection of this actor. */
void wk_broadcast(const char *text) WK_ACTOR_ONLY;
void wk_broadcast_n(const char *text, size_t len) WK_ACTOR_ONLY;
void wk_close(uint64_t conn, uint16_t code, const char *reason) WK_ACTOR_ONLY;
/* This actor's open connections: writes up to `max` ids, returns how many
 * there are. wk_connections(NULL, 0) counts them. */
size_t wk_connections(uint64_t *out, size_t max) WK_ACTOR_ONLY;

/* -------------------------------------------------------- actor calls */

typedef struct wk_call_response {
  uint16_t status;
  wk_bytes body;
  void *raw_; /* private */
} wk_call_response;

/* Calls actor "class/name" (same tenant) and waits for its response. Other
 * events to this actor wait meanwhile. Returns false if no answer came (see
 * wk_error_kind). Free the response with wk_call_response_free. */
bool wk_call(const char *address, const char *method, const char *path,
             const void *body, size_t body_len, wk_call_response *out);

/* A request header for wk_call_with_headers (NUL-terminated strings). */
typedef struct wk_header {
  const char *name;
  const char *value;
} wk_header;

/* wk_call with `count` request headers. The callee reads them as any
 * request's headers, except `x-wasmkeep-caller`, which the host sets. */
bool wk_call_with_headers(const char *address, const char *method, const char *path,
                          const wk_header *headers, size_t count,
                          const void *body, size_t body_len, wk_call_response *out);
void wk_call_response_free(wk_call_response *response);
/* The response's headers: how many, and the i-th (name and value, not
 * NUL-terminated, valid until the response is freed; false past the end). */
size_t wk_call_response_header_count(const wk_call_response *response);
bool wk_call_response_header(const wk_call_response *response, size_t i, wk_bytes *name, wk_bytes *value);

/* One call of wk_call_many. Zero every field you do not set. */
typedef struct wk_call_entry {
  const char *address;       /* "class/name" */
  const char *method;        /* NULL: GET */
  const char *path;          /* NULL: "/" */
  const wk_header *headers;  /* `header_count` request headers */
  size_t header_count;
  const void *body;          /* `body_len` bytes */
  size_t body_len;
} wk_call_entry;

/* What one call of wk_call_many gave: a response (ok), or why there is none.
 * Free with wk_call_result_free. */
typedef struct wk_call_result {
  bool ok;
  wk_call_response response;
  /* When !ok: the kind, as wk_error_kind gives it for a call, and the host's
   * words for invalid-address and failed (NUL-terminated); NULL when ok. */
  const char *error_kind;
  const char *error;
} wk_call_result;

/* The most calls of one wk_call_many. */
#define WK_CALL_MANY_MAX 16

/* Calls several actors at once and waits until all have answered, or the
 * event's deadline for calls passed: out[i] is what wk_call_with_headers would
 * give for calls[i]. One failing does not fail the others. A longer batch than
 * WK_CALL_MANY_MAX starts no call: every entry failed. The bodies together,
 * and the answers together, hold at most 16 MB. No order between the calls is
 * promised. Free each out[i] with wk_call_result_free. */
void wk_call_many(const wk_call_entry *calls, size_t count, wk_call_result *out);
void wk_call_result_free(wk_call_result *result);

/* --------------------------------------------------------------- HTTP */

typedef struct wk_request {
  const char *method; /* "GET", "POST", ... */
  const char *path;   /* with the query, relative to the actor */
  void *raw_;         /* private */
} wk_request;

/* The whole request body, read on first use. On failure returns false,
 * clears out and sets wk_error() (kind "body"). A failed read stays failed;
 * successful bytes live until the handler returns. */
bool wk_request_body_read(wk_request *req, wk_bytes *out);
/* The same, up to `limit` bytes: a longer body is false with the kind "too-large",
 * and no more than one byte past the limit was read, whatever Content-Length says.
 * Check a size this way rather than after reading it all. The body is then gone: any
 * later read says so too. */
bool wk_request_body_read_up_to(wk_request *req, size_t limit, wk_bytes *out);
/* Compatibility helper: traps on failure. Use wk_request_body_read to
 * handle a broken stream or allocation failure without trapping. */
wk_bytes wk_request_body(wk_request *req);
/* A header's value (NUL-terminated), or NULL. Names are lowercase. Lives until the
 * handler returns, whatever is read after it. */
const char *wk_request_header(wk_request *req, const char *name);

/* Verify the raw body and every occurrence of the requested headers.
 * Pass one to eight UTF-8 secrets. A NULL tolerance means 300 seconds.
 * A failure sets wk_error_kind() for the log. Send a bare 401.
 * On success call wk_webhook_free when done. Deduplicate IDs in the app. */
typedef enum wk_webhook_format {
  WK_WEBHOOK_HEX, WK_WEBHOOK_TIMESTAMPED, WK_WEBHOOK_STANDARD
} wk_webhook_format;

typedef struct wk_webhook_verified {
  wk_bytes id; /* empty unless standard */
  bool has_timestamp;
  uint64_t timestamp;
} wk_webhook_verified;

bool wk_webhook_verify(const wk_request *req, wk_bytes body, const wk_bytes *secrets, size_t count,
                       wk_webhook_format format, const char *header, const uint32_t *tolerance,
                       wk_webhook_verified *out);
void wk_webhook_free(wk_webhook_verified *verified);

typedef enum wk_origin {
  WK_FROM_OUTSIDE, /* a client, or anything that the node does not vouch for */
  WK_FROM_FRONT,   /* the app's front */
  WK_FROM_ACTOR    /* another actor of the app: `address` is its own */
} wk_origin;
typedef struct wk_caller {
  wk_origin from;
  wk_address address; /* for WK_FROM_ACTOR, until the handler returns; else NULLs */
} wk_caller;
/* Who sent the request, as the node says in x-wasmkeep-caller:
 *
 *     if (wk_get_caller(req).from != WK_FROM_FRONT) return wk_reply(403, "forbidden\n");
 *
 * Only the node sets that header: it takes away any that a client sends, and any
 * that an actor sets on a call. A class that is `internal` is not reached from
 * outside at all. */
wk_caller wk_get_caller(wk_request *req);

/* The request's authority: the client's Host, or NULL. Behind a proxy, the
 * client's only if the proxy passes it. The client chooses it and the node does
 * not check it: escape it where it goes, and hold it against the names you serve
 * before you trust it. Lives until the handler returns. */
const char *wk_host(wk_request *req);

/* "https" when the first X-Forwarded-Proto value is https, else "http". A client
 * can send that header too: the answer is as good as the proxy in front of the
 * node, which must replace it. Use it to build links and redirects, never to
 * decide what a request may do. */
const char *wk_scheme(wk_request *req);

typedef struct wk_response {
  uint16_t status;
  const char *content_type; /* NULL: text/plain; charset=utf-8 */
  wk_bytes body;
  bool owned_;              /* private: body was allocated by wk_reply */
  void *headers_;           /* private: wk_response_header's list */
} wk_response;

/* A response whose body is printf-formatted. */
wk_response wk_reply(uint16_t status, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
wk_response wk_vreply(uint16_t status, const char *fmt, va_list args);
/* A response with a body that stays valid after the handler returns (static
 * data), or one that is copied (wk_reply_copy). */
wk_response wk_reply_static(uint16_t status, const char *content_type, const void *body, size_t len);
wk_response wk_reply_copy(uint16_t status, const char *content_type, const void *body, size_t len);

/* Adds a header to a response (`etag`, `cache-control`, ...). Name and
 * value are copied, so they may be temporary; the SDK frees them once the
 * response is sent. A `content-type` takes the place of the response's own.
 * A header the host refuses (its name or its value is not a header's) is
 * left out, and logged. */
void wk_response_header_n(wk_response *r, const char *name, const char *value, size_t value_len);
static inline void wk_response_header(wk_response *r, const char *name, const char *value) {
  wk_response_header_n(r, name, value, strlen(value));
}

/* Fails the current init or alarm event (it is retried); the message shows
 * in the host's logs. */
void wk_fail(const char *message) WK_ACTOR_ONLY;

/* ------------------------------------------------------ outbound HTTP */

/* An outbound request: what wk_http_fetch sends. Zero every field you do
 * not set ({0} or `= {.url = ...}`). */
typedef struct wk_http_request {
  const char *url;           /* http:// or https:// */
  const char *method;        /* NULL: GET */
  const wk_header *headers;  /* `header_count` request headers */
  size_t header_count;
  const void *body;          /* `body_len` bytes; sent with its content-length */
  size_t body_len;
  /* Bounds connecting, the first byte of the response and each gap
   * between bytes; 0: 10 s. */
  uint32_t timeout_ms;
  /* Bytes of the response body kept (the rest is dropped unread, and that
   * is not an error); 0: 16 MiB. */
  size_t limit;
} wk_http_request;

/* What one request gave: a response (ok), or why there is none. Free with
 * wk_http_response_free. */
typedef struct wk_http_response {
  bool ok;
  uint16_t status;
  /* The whole body, or its first `limit` bytes. */
  wk_bytes body;
  /* Every header in the order received, names in lower case (NUL-terminated
   * strings). */
  const wk_header *headers;
  size_t header_count;
  /* When !ok, why (NUL-terminated): `<url>: connection-refused`, or
   * `<url>: incomplete body: ...` for a body that broke before its end.
   * NULL when ok. */
  const char *error;
  /* Static strings on failure. sent is "no" or "maybe". Both NULL on success. */
  const char *kind;
  const char *sent;
  /* Reading stopped at the limit before confirming the end. */
  bool truncated;
} wk_http_response;

/* A batch belongs to the stream until the next read, events or free.
 * Check done for EOF. An empty batch alone means idle. On failure
 * inspect kind, sent and bytes_read. Call wk_http_stream_free in all cases.
 * Close releases the connection early and keeps the last batch. */
typedef struct wk_server_event {
  wk_bytes event, data, id;
  bool has_retry;
  uint32_t retry;
} wk_server_event;

typedef struct wk_http_stream {
  wk_http_response head;
  bool done;
  const char *kind, *sent;
  uint32_t bytes_read; /* on failure */
  wk_bytes bytes;
  const wk_server_event *events;
  size_t count;
  uint64_t handle;
  void *batch;
} wk_http_stream;

bool wk_http_open(const wk_http_request *request, wk_http_stream *out);
bool wk_http_read(wk_http_stream *stream);
bool wk_http_events(wk_http_stream *stream);
void wk_http_close(wk_http_stream *stream);
void wk_http_stream_free(wk_http_stream *stream);

/* Sends a request and waits for its response, as the Rust SDK's
 * `http::fetch` does. Returns false when there is no response, or when its
 * body breaks before its end (a reset, a close short of its Content-Length
 * or inside a chunk, a timeout between bytes): out->error says why, and so
 * does wk_error() (kind "fetch"). A status, 404 or 500 included, is not an
 * error. The actor's event waits meanwhile; waiting does not count against
 * its CPU budget, but does against its wall-clock limit (30 s by default).
 * The host's egress rules apply. Free out with wk_http_response_free, in
 * both cases. */
bool wk_http_fetch(const wk_http_request *request, wk_http_response *out);

/* Sends `count` requests at once and waits for all of them: out[i] is what
 * wk_http_fetch would give for requests[i]. One failing does not fail the
 * others. The requests are open together, so the batch takes about as long
 * as its slowest request; past the host's 16 open requests per actor, the
 * rest start as earlier ones finish. Request bodies are written one after
 * the other. Free each out[i] with wk_http_response_free. */
void wk_http_fetch_all(const wk_http_request *requests, size_t count, wk_http_response *out);

/* The first value of a response header (any case), NUL-terminated, or NULL. */
const char *wk_http_header(const wk_http_response *response, const char *name);

void wk_http_response_free(wk_http_response *response);

/* The answer for a call that failed just now (it reads wk_error_kind): 503 with
 * Retry-After: 1 for failed and timeout (busy, overloaded or unreachable, or out
 * of time: trying again may work), 500 for anything else. The body says nothing
 * of the cause: that is for your log, not for the client. */
wk_response wk_unavailable(void);

/* -------------------------------------------------------------- hooks */

/* Define the ones you need; each has a default. */
void wk_init(void);
wk_response wk_fetch(wk_request *req);
void wk_alarm(void);
/* Return false to refuse the connection. Without it, connections are accepted
 * when wk_ws_message is defined, and refused otherwise. */
bool wk_ws_open(uint64_t conn, const char *path);
void wk_ws_message(uint64_t conn, wk_bytes data, bool binary);
void wk_ws_close(uint64_t conn, uint16_t code, const char *reason);

#ifdef __cplusplus
}
#endif

/* Key-value and queue clients (ADR 0015): wasmkeep_kv.c. */
#include "wasmkeep_kv.h"

/* -------------------------------------------------------------- files */

/* Files (ADR 0030): kept in the app's part of the bucket, or on the node's
 * disk without one, in the actor's own namespace. No call names another's.
 *
 *     wk_blobs_put_options once = {.content_type = wk_str("image/jpeg"), .if_absent = true};
 *     if (!wk_blobs_put(wk_str("photos/1.jpg"), data, len, &once, NULL)) {
 *       // wk_error_kind() is "conflict" when there is one already
 *     }
 *     wk_blobs_file file;
 *     if (wk_blobs_get(wk_str("photos/1.jpg"), &file) == 1) {
 *       // file.info, file.body
 *       wk_blobs_file_free(&file);
 *     }
 *
 * A key is 1 to 512 bytes of [A-Za-z0-9._~-] and /, in segments that are not
 * empty, . or .. . wk_blobs_get and wk_blobs_put take a whole file, up to
 * 16 MiB; wk_blobs_open_read and wk_blobs_open_write take a larger one in
 * parts. A component that calls none of these imports no
 * wasmkeep:actor/blobs.
 *
 * On failure wk_error_kind() is one of invalid-key, too-large,
 * quota-exceeded, conflict (a write's condition did not hold), not-allowed
 * (refused as asked) and unavailable (the bucket or disk failed or did not
 * answer in time, and it is not known whether a write landed: read the file
 * before writing again). */

#ifdef __cplusplus
extern "C" {
#endif

/* A file's information. The bytes are not NUL-terminated and live until what
 * they came from is freed. */
typedef struct wk_blobs_info {
  wk_bytes key;
  uint64_t size;
  wk_bytes content_type; /* as given when written, or application/octet-stream */
  wk_bytes etag;         /* opaque: compare, never parse */
  uint64_t modified_ms;  /* since the epoch, by the bucket's clock */
  void *raw_;            /* private */
} wk_blobs_info;
void wk_blobs_info_free(wk_blobs_info *info);

/* The file's information: 1 found, 0 no such file, -1 failed. */
int wk_blobs_head(wk_bytes key, wk_blobs_info *out);

/* A whole file. Free with wk_blobs_file_free (not its info apart). */
typedef struct wk_blobs_file {
  wk_blobs_info info;
  wk_bytes body;
  void *raw_; /* private */
} wk_blobs_file;
void wk_blobs_file_free(wk_blobs_file *file);

/* The whole file, up to 16 MiB (too-large past it): 1 found, 0 no such file,
 * -1 failed. */
int wk_blobs_get(wk_bytes key, wk_blobs_file *out);

/* What a write stores and when. Zero what you do not set. */
typedef struct wk_blobs_put_options {
  wk_bytes content_type; /* type/subtype; by default application/octet-stream */
  bool if_absent;        /* only if no file has this key (else conflict) */
  wk_bytes if_match;     /* only if the file's ETag is this one (else conflict) */
} wk_blobs_put_options;

/* Writes the whole file, up to 16 MiB; returns once it is durable. `options`
 * and `out` may be NULL; free out with wk_blobs_info_free. */
bool wk_blobs_put(wk_bytes key, const void *body, size_t len, const wk_blobs_put_options *options,
                  wk_blobs_info *out);

/* A file being read in parts:
 *
 *     wk_blobs_reader file;
 *     if (wk_blobs_open_read(wk_str("videos/1.mp4"), 0, 0, &file) == 1) {
 *       int64_t n;
 *       while ((n = wk_blobs_read(&file, buf, sizeof buf)) > 0) hash(buf, (size_t)n);
 *       wk_blobs_reader_close(&file); // n < 0: it broke off, wk_error() says why
 *     }
 */
typedef struct wk_blobs_reader {
  wk_blobs_info info;
  uint64_t left; /* the bytes still to read */
  void *raw_;    /* private */
} wk_blobs_reader;

/* Opens a file of any size: 1 found, 0 no such file, -1 failed. Reads at most
 * `length` bytes (0: to the end) from `start` (past the file's end:
 * not-allowed). The reader works only within the event that opened it. At most
 * 16 are open at once (else not-allowed): one counts until it is read to its end
 * or closed. */
int wk_blobs_open_read(wk_bytes key, uint64_t start, uint64_t length, wk_blobs_reader *out);

/* The next bytes into `buf`, at most `max` and 64 KiB: how many, 0 at the end,
 * -1 (unavailable) when the file breaks off before it: what was read then is not
 * the file. */
int64_t wk_blobs_read(wk_blobs_reader *reader, void *buf, size_t max);

/* Ends the read, before the file's end too, and frees `info`. */
void wk_blobs_reader_close(wk_blobs_reader *reader);

/* A file being written in parts:
 *
 *     wk_blobs_writer file;
 *     bool ok = wk_blobs_open_write(wk_str("exports/1.csv"), NULL, &file);
 *     for (size_t i = 0; ok && i < rows; i++) ok = wk_blobs_write(&file, row[i], strlen(row[i]));
 *     ok = ok && wk_blobs_writer_finish(&file, NULL); // now it is the file
 *     wk_blobs_writer_abandon(&file);                 // nothing, once finished
 */
typedef struct wk_blobs_writer {
  void *raw_; /* private */
} wk_blobs_writer;

/* Starts a write of up to the node's limit for one file (--max-blob-bytes,
 * 1 GiB by default; with a condition, 16 MiB). `options` may be NULL. The writer
 * works only within the event that opened it. At most 16 are open at once (else
 * not-allowed). */
bool wk_blobs_open_write(wk_bytes key, const wk_blobs_put_options *options, wk_blobs_writer *out);

/* Adds a part. False: too-large past the node's limit for one file, unavailable
 * when it has no room to keep the parts; the write is over then, and nothing is
 * written. */
bool wk_blobs_write(wk_blobs_writer *writer, const void *part, size_t len);

/* Makes what was written the file, with the condition; returns once it is
 * durable. Until then nothing of it can be read. `out` may be NULL; free it with
 * wk_blobs_info_free. False: conflict when the condition does not hold. */
bool wk_blobs_writer_finish(wk_blobs_writer *writer, wk_blobs_info *out);

/* Gives up a write that is not finished: nothing is written. Frees the writer:
 * call it last, always. A write neither finished nor given up is given up when
 * its event ends. */
void wk_blobs_writer_abandon(wk_blobs_writer *writer);

/* Removes the file if it exists; durable when it returns. */
bool wk_blobs_delete(wk_bytes key);

/* One page of files, in key order. Free with wk_blobs_listing_free. */
typedef struct wk_blobs_listing {
  const wk_blobs_info *entries;
  size_t count;
  wk_bytes next; /* the `after` of the next page; empty at the end */
  void *raw_;    /* private */
} wk_blobs_listing;
void wk_blobs_listing_free(wk_blobs_listing *listing);

/* The files whose key starts with `prefix` (as a string: up finds uploads/a),
 * after the key `after` (empty: from the start), at most `limit` of them (1 to
 * 1,000; 0: 1,000). */
bool wk_blobs_list(wk_bytes prefix, wk_bytes after, uint32_t limit, wk_blobs_listing *out);

/* Gives `each` every file whose key starts with `prefix`, page after page of
 * `page_size` (0: 1,000), until it returns false. A page may be short, or
 * empty, with more after it: this follows `next`, not the page's length. */
bool wk_blobs_list_all(wk_bytes prefix, uint32_t page_size, bool (*each)(const wk_blobs_info *info, void *context),
                       void *context);

/* What a browser must send: `method` to `url`, with exactly these headers
 * and a body of exactly the size given. Free with wk_blobs_link_free. */
typedef struct wk_blobs_link_header {
  wk_bytes name;
  wk_bytes value;
} wk_blobs_link_header;
typedef struct wk_blobs_link {
  wk_bytes url;
  wk_bytes method;
  const wk_blobs_link_header *headers;
  size_t header_count;
  uint64_t expires_at_ms; /* 0 for a download */
  void *raw_;             /* private */
} wk_blobs_link;
void wk_blobs_link_free(wk_blobs_link *link);

typedef struct wk_blobs_download_options {
  uint32_t expires_in_secs; /* 0: 300; at most 3,600 */
  bool show_inline;         /* shown by the browser: images, audio, video and plain text (else not-allowed) */
  wk_bytes filename;        /* the download's; by default the key's last segment */
} wk_blobs_download_options;

/* A link a browser downloads the file from, without this code (a GET).
 * `options` may be NULL. */
bool wk_blobs_link_download(wk_bytes key, const wk_blobs_download_options *options, wk_blobs_link *out);

/* A link a browser uploads one new file to, without this code: exactly
 * `size` bytes of `content_type`, within `expires_in_secs` (0: 900; at most
 * 3,600). */
bool wk_blobs_link_upload(wk_bytes key, uint64_t size, wk_bytes content_type, uint32_t expires_in_secs,
                          wk_blobs_link *out);

#ifdef __cplusplus
}
#endif

/* External databases (ADR 0032): wasmkeep_connect.c, in the build only of an app
 * that uses one. */
#include "wasmkeep_connect.h"
/* The client of a database kept by one actor (ADR 0029): wasmkeep_db.c, in the
 * build only of an app that uses it. */
#include "wasmkeep_db.h"
/* The workflow client (ADR 0019): wasmkeep_workflow.c. */
#include "wasmkeep_workflow.h"
#include "wasmkeep_steps.h"
/* The scaling patterns' callers (ADR 0040, 0047, 0049): wasmkeep_patterns.c,
 * included by wasmkeep_kv.h after the key-value types it uses. */

#endif

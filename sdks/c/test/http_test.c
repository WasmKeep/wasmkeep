/* Native tests of a request's body and headers, with generated actor.h and fake WASI imports.
 * run-http.sh links only the exercised SDK sections; no component is built. */
#include <assert.h>
#include <stdlib.h>
#include <string.h>

static unsigned allocations, fail_allocation;
static void *body_realloc(void *ptr, size_t n) {
  if (++allocations == fail_allocation) return NULL;
  return realloc(ptr, n);
}

#define realloc body_realloc
#include "../wasmkeep.c"
#undef realloc

static unsigned reads, consumes, stream_drops, body_drops, error_drops, chunk_frees;
static unsigned finishes, gets, blocks, pollable_drops, trailers_drops, fields_drops, code_frees;
static bool fail_consume, fail_open, fail_read, empty_body;
/* What the body's future-trailers gets: ready at once or after a block,
 * with trailers, failed, already taken, or never ready. */
enum completion { DONE, DONE_WITH_TRAILERS, DONE_AFTER_BLOCK, FAILED, TAKEN, NEVER };
static enum completion completion;

bool wasi_http_types_method_incoming_request_consume(
    wasi_http_types_borrow_incoming_request_t self, wasi_http_types_own_incoming_body_t *out) {
  (void)self;
  consumes++;
  *out = (wasi_http_types_own_incoming_body_t){1};
  return !fail_consume;
}

bool wasi_http_types_method_incoming_body_stream(
    wasi_http_types_borrow_incoming_body_t self, wasi_http_types_own_input_stream_t *out) {
  (void)self;
  *out = (wasi_http_types_own_input_stream_t){2};
  return !fail_open;
}

bool wasi_io_streams_method_input_stream_blocking_read(
    wasi_io_streams_borrow_input_stream_t self, uint64_t n,
    actor_list_u8_t *out, wasi_io_streams_stream_error_t *err) {
  (void)self;
  (void)n;
  reads++;
  if (empty_body || reads == 3 || (fail_read && reads == 2)) {
    memset(err, 0, sizeof *err);
    err->tag = fail_read ? WASI_IO_STREAMS_STREAM_ERROR_LAST_OPERATION_FAILED : WASI_IO_STREAMS_STREAM_ERROR_CLOSED;
    return false;
  }
  out->ptr = malloc(3);
  assert(out->ptr);
  memcpy(out->ptr, reads == 1 ? "one" : "two", 3);
  out->len = 3;
  return true;
}

wasi_http_types_borrow_incoming_request_t wasi_http_types_borrow_incoming_request(wasi_http_types_own_incoming_request_t h) {
  return (wasi_http_types_borrow_incoming_request_t){h.__handle};
}
wasi_http_types_borrow_incoming_body_t wasi_http_types_borrow_incoming_body(wasi_http_types_own_incoming_body_t h) {
  return (wasi_http_types_borrow_incoming_body_t){h.__handle};
}
wasi_io_streams_borrow_input_stream_t wasi_io_streams_borrow_input_stream(wasi_io_streams_own_input_stream_t h) {
  return (wasi_io_streams_borrow_input_stream_t){h.__handle};
}
void wasi_io_streams_input_stream_drop_own(wasi_io_streams_own_input_stream_t h) {
  (void)h;
  assert(body_drops == 0);
  stream_drops++;
}
void wasi_http_types_incoming_body_drop_own(wasi_http_types_own_incoming_body_t h) {
  (void)h;
  assert(fail_open || stream_drops == 1);
  body_drops++;
}
void wasi_io_error_error_drop_own(wasi_io_error_own_error_t h) { (void)h; error_drops++; }
void wasi_io_streams_stream_error_free(wasi_io_streams_stream_error_t *err) { (void)err; }
void actor_list_u8_free(actor_list_u8_t *chunk) { free(chunk->ptr); chunk_frees++; }

wasi_http_types_own_future_trailers_t wasi_http_types_static_incoming_body_finish(wasi_http_types_own_incoming_body_t h) {
  (void)h;
  assert(stream_drops == 1 && body_drops == 0);
  finishes++;
  body_drops++; /* the body is taken */
  return (wasi_http_types_own_future_trailers_t){3};
}
wasi_http_types_borrow_future_trailers_t wasi_http_types_borrow_future_trailers(wasi_http_types_own_future_trailers_t h) {
  return (wasi_http_types_borrow_future_trailers_t){h.__handle};
}
bool wasi_http_types_method_future_trailers_get(
    wasi_http_types_borrow_future_trailers_t self, wasi_http_types_result_result_option_own_trailers_error_code_void_t *ret) {
  (void)self;
  assert(trailers_drops == 0);
  gets++;
  if (completion == NEVER || (completion == DONE_AFTER_BLOCK && blocks == 0)) return false;
  memset(ret, 0, sizeof *ret);
  ret->is_err = completion == TAKEN;
  ret->val.ok.is_err = completion == FAILED;
  if (completion == FAILED) ret->val.ok.val.err.tag = WASI_HTTP_TYPES_ERROR_CODE_CONNECTION_TERMINATED;
  if (completion == DONE_WITH_TRAILERS) ret->val.ok.val.ok = (wasi_http_types_option_own_trailers_t){true, {4}};
  return true;
}
wasi_http_types_own_pollable_t wasi_http_types_method_future_trailers_subscribe(wasi_http_types_borrow_future_trailers_t self) {
  (void)self;
  return (wasi_http_types_own_pollable_t){5};
}
wasi_io_poll_borrow_pollable_t wasi_io_poll_borrow_pollable(wasi_io_poll_own_pollable_t h) {
  return (wasi_io_poll_borrow_pollable_t){h.__handle};
}
void wasi_io_poll_method_pollable_block(wasi_io_poll_borrow_pollable_t self) { (void)self; blocks++; }
void wasi_io_poll_pollable_drop_own(wasi_io_poll_own_pollable_t h) { (void)h; pollable_drops++; }
void wasi_http_types_fields_drop_own(wasi_http_types_own_fields_t h) {
  (void)h;
  assert(trailers_drops == 0);
  fields_drops++;
}
void wasi_http_types_error_code_free(wasi_http_types_error_code_t *ptr) { (void)ptr; code_frees++; }
void wasi_http_types_future_trailers_drop_own(wasi_http_types_own_future_trailers_t h) { (void)h; trailers_drops++; }

static void reset(void) {
  allocations = fail_allocation = 0;
  reads = consumes = stream_drops = body_drops = error_drops = chunk_frees = 0;
  finishes = gets = blocks = pollable_drops = trailers_drops = fields_drops = code_frees = 0;
  fail_consume = fail_open = fail_read = empty_body = false;
  completion = DONE;
}

static void check_failure(void) {
  request_state state = {0};
  wk_request req = {.raw_ = &state};
  wk_bytes out = {"stale", 5};
  assert(!wk_request_body_read(&req, &out));
  assert(out.ptr == NULL && out.len == 0);
  assert(state.body == NULL && state.body_len == 0);
  assert(strcmp(wk_error_kind(), "body") == 0);
  unsigned previous_reads = reads;
  /* Retrying must not turn the failed prefix into a cached success. */
  assert(!wk_request_body_read(&req, &out));
  assert(consumes == 1 && reads == previous_reads);
  assert(body_drops == (fail_consume ? 0u : 1u));
  assert(stream_drops == (fail_consume || fail_open ? 0u : 1u));
}

static wasi_http_types_tuple2_field_name_field_value_t header(const char *name, const char *value) {
  wasi_http_types_tuple2_field_name_field_value_t h;
  h.f0.ptr = (uint8_t *)name, h.f0.len = strlen(name);
  h.f1.ptr = (uint8_t *)value, h.f1.len = strlen(value);
  return h;
}

/* A header's value stays until the request ends, whatever is read after it. */
static void check_headers(void) {
  wasi_http_types_tuple2_field_name_field_value_t raw[] = {
      header("authorization", "Bearer one"), header("x-two", "Bearer two"), header("x-two", "the second one"),
      header("x-wasmkeep-caller", "acme/room/a"), header("x-forwarded-proto", "https"), header("x-empty", ""),
      header("x-wasmkeep-upgrade", "channels")};
  request_state state = {0};
  state.headers.ptr = raw, state.headers.len = sizeof raw / sizeof *raw;
  wk_request req = {.raw_ = &state};
  const char *first = wk_request_header(&req, "authorization");
  const char *second = wk_request_header(&req, "x-two");
  assert(strcmp(first, "Bearer one") == 0 && strcmp(second, "Bearer two") == 0);
  assert(wk_get_caller(&req).from == WK_FROM_ACTOR);
  assert(strcmp(first, "Bearer one") == 0);
  assert(strcmp(wk_scheme(&req), "https") == 0);
  assert(strcmp(wk_request_header(&req, "x-empty"), "") == 0 && !wk_request_header(&req, "x-none"));
  assert(strcmp(first, "Bearer one") == 0 && strcmp(second, "Bearer two") == 0);
  /* What a front asks reads a header too. */
  assert(!wk_is_websocket(&req) && !wk_is_channel(&req) && wk_is_channel_handshake(&req));
  wk_response accepted = wk_accept_channels(&req, (const char *const[]){"/sub/a"}, 1, (const char *const[]){"cookie"}, 1);
  assert(accepted.status == 200);
  free_headers(&accepted);
  assert(strcmp(first, "Bearer one") == 0 && strcmp(second, "Bearer two") == 0);
  /* Asked again, it is the same text and no more memory. */
  for (int i = 0; i < 1000; i++) assert(wk_request_header(&req, "authorization") == first);
  free_request(&state);
  puts("HTTP headers: passed");
}

int main(void) {
  check_headers();
  for (unsigned empty = 0; empty < 2; empty++) {
    reset();
    empty_body = empty;
    request_state state = {0};
    wk_request req = {.raw_ = &state};
    wk_bytes out;
    assert(wk_request_body_read(&req, &out));
    assert(out.len == (empty ? 0u : 6u));
    assert(strcmp(out.ptr, empty ? "" : "onetwo") == 0);
    assert(wk_request_body_read(&req, &out) && consumes == 1);
    assert(stream_drops == 1 && body_drops == 1 && error_drops == 0);
    assert(finishes == 1 && trailers_drops == 1);
    free(state.body);
  }
  /* Trailers received are released before their future; a future not yet
   * ready is waited for. */
  reset(); completion = DONE_WITH_TRAILERS;
  {
    request_state state = {0};
    wk_request req = {.raw_ = &state};
    wk_bytes out;
    assert(wk_request_body_read(&req, &out) && out.len == 6);
    assert(fields_drops == 1 && trailers_drops == 1 && blocks == 0);
    free(state.body);
  }
  reset(); completion = DONE_AFTER_BLOCK;
  {
    request_state state = {0};
    wk_request req = {.raw_ = &state};
    wk_bytes out;
    assert(wk_request_body_read(&req, &out) && out.len == 6);
    assert(blocks == 1 && pollable_drops == 1 && gets == 2 && trailers_drops == 1);
    free(state.body);
  }
  /* A stream that ended but whose completion failed is not a body. */
  for (enum completion c = FAILED; c <= NEVER; c++) {
    reset(); completion = c; check_failure();
    assert(finishes == 1 && trailers_drops == 1 && fields_drops == 0);
    assert(code_frees == (c == FAILED ? 1u : 0u));
  }
  reset(); fail_consume = true; check_failure();
  reset(); fail_open = true; check_failure();
  reset(); fail_read = true; check_failure();
  assert(reads == 2 && chunk_frees == 1 && error_drops == 1);
  for (unsigned allocation = 1; allocation <= 2; allocation++) {
    reset(); fail_allocation = allocation; check_failure();
    assert(reads == allocation && chunk_frees == allocation);
  }
  puts("HTTP body reader: passed");
  return 0;
}

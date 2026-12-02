/* Native body-reader tests, with generated actor.h and fake WASI imports.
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
static bool fail_consume, fail_open, fail_read, empty_body;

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

static void reset(void) {
  allocations = fail_allocation = 0;
  reads = consumes = stream_drops = body_drops = error_drops = chunk_frees = 0;
  fail_consume = fail_open = fail_read = empty_body = false;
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

int main(void) {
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
    free(state.body);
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

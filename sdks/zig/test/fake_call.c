/* A fake actors.call for the Zig SDK's native tests (run.sh): counts the
 * calls, keeps the last address, path and body, and answers 404 (no such
 * instance) unless a test sets the answer. */
#include "wasmkeep_wire.h"

#include <stdio.h>
#include <stdlib.h>

int fake_calls;
char fake_address[256], fake_path[64], fake_body[512];
uint16_t fake_status = 404;
const char *fake_answer = "";
const char *fake_upgrade, *fake_content, *fake_sent = "";
char fake_header[512];

const char *wk_error(void) { return ""; }
const char *wk_error_kind(void) { return ""; }
int64_t fake_now = 1000, fake_delay;
size_t fake_length;
int64_t wk_now_ms(void) { return fake_now; }

bool wk_call_with_headers(const char *address, const char *method, const char *path, const wk_header *headers,
                          size_t count, const void *body, size_t body_len, wk_call_response *out) {
  (void)method, (void)headers, (void)count;
  fake_calls++;
  fake_now += fake_delay;
  snprintf(fake_address, sizeof fake_address, "%s", address);
  snprintf(fake_path, sizeof fake_path, "%s", path);
  /* As it is, NULs and all, and zeros after it. */
  memset(fake_body, 0, sizeof fake_body);
  if (body) memcpy(fake_body, body, body_len < sizeof fake_body ? body_len : sizeof fake_body - 1);
  memset(out, 0, sizeof *out);
  out->status = fake_status;
  out->body = wk_bytes_dup(fake_answer, fake_length ? fake_length : strlen(fake_answer));
  out->raw_ = (void *)out->body.ptr;
  return true;
}

void wk_call_response_free(wk_call_response *r) {
  free(r->raw_);
  memset(r, 0, sizeof *r);
}

void wk_call_many(const wk_call_entry *calls, size_t count, wk_call_result *out) {
  memset(out, 0, count * sizeof *out);
  for (size_t i = 0; i < count; i++)
    out[i].ok = wk_call_with_headers(calls[i].address, "GET", "/", NULL, 0, NULL, 0, &out[i].response);
}
void wk_call_result_free(wk_call_result *r) { wk_call_response_free(&r->response); }

/* The fake's answers carry no header. */
size_t wk_call_response_header_count(const wk_call_response *r) {
  (void)r;
  return 0;
}
bool wk_call_response_header(const wk_call_response *r, size_t i, wk_bytes *name, wk_bytes *value) {
  (void)r, (void)i, (void)name, (void)value;
  return false;
}

/* The queue's delivery handler (wasmkeep_kv.c) links against these; the
 * tests here do not use it. */
const char *wk_request_header(wk_request *req, const char *name) {
  (void)req;
  if (strcmp(name, "content-type") == 0) return fake_content;
  return strcmp(name, "x-wasmkeep-upgrade") == 0 ? fake_upgrade : NULL;
}
const char *wk_host(wk_request *req) { return (void)req, "h"; }
const char *wk_scheme(wk_request *req) { return (void)req, "http"; }
bool wk_request_body_read_up_to(wk_request *req, size_t limit, wk_bytes *out) {
  (void)req, (void)limit;
  *out = wk_str(fake_sent);
  return true;
}
/* The last header that a response was given. */
void wk_response_header_n(wk_response *r, const char *name, const char *value, size_t len) {
  (void)r;
  snprintf(fake_header, sizeof fake_header, "%s: %.*s", name, (int)len, value);
}
wk_bytes wk_request_body(wk_request *req) {
  (void)req;
  return wk_bytes_of(NULL, 0);
}
wk_response wk_reply_static(uint16_t status, const char *content_type, const void *body, size_t len) {
  (void)content_type, (void)body, (void)len;
  wk_response r = {0};
  r.status = status;
  return r;
}
wk_response wk_reply_copy(uint16_t status, const char *content_type, const void *body, size_t len) {
  return wk_reply_static(status, content_type, body, len);
}

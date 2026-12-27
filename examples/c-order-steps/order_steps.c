/* A retry uses the same payment key. */
#include "wasmkeep.h"
#include <stdio.h>
#include <stdlib.h>

void wk_init(void) {
  if (!wk_step_init_handler() ||
      wk_exec("CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, receipt BLOB NOT NULL)") < 0) {
    fprintf(stderr, "%s\n", wk_error());
    abort();
  }
}

static bool is(wk_bytes b, const char *s) { return b.len == strlen(s) && !memcmp(b.ptr, s, b.len); }

static void charge(const wk_step *s, wk_step_reply *out) {
  if (s->signal != WK_STEP_EVENT) {
    wk_step_fail(out, wk_str("approval timed out"));
    return;
  }
  const char *url = wk_env("PROVIDER_URL");
  if (!url || !*url) {
    wk_step_retry(out, wk_str("set PROVIDER_URL"), NULL);
    return;
  }
  char key[38];
  memcpy(key, s->key.ptr, s->key.len);
  key[s->key.len] = 0;
  wk_header header = {"Idempotency-Key", key};
  wk_http_request req = {.method = "POST",
                         .url = url,
                         .headers = &header,
                         .header_count = 1,
                         .body = s->input.ptr,
                         .body_len = s->input.len,
                         .timeout_ms = 5000,
                         .limit = 4096};
  wk_http_response r;
  if (!wk_http_fetch(&req, &r) || r.status != 200 || r.truncated)
    wk_step_retry(out, wk_str("payment unavailable"), NULL);
  else if (wk_exec("INSERT INTO receipts VALUES (?, ?)", wk_text(key), wk_blob(r.body.ptr, r.body.len)) < 0)
    wk_step_retry(out, wk_str(wk_error()), NULL);
  else
    wk_step_next(out, r.body, (wk_step_target){wk_str("ship"), r.body});
  wk_http_response_free(&r);
}

static void order(const wk_step *s, wk_step_reply *out) {
  if (!is(s->definition, "v1"))
    return;
  if (is(s->name, "reserve"))
    wk_step_sleep(out, wk_str("reserved"), (wk_step_target){wk_str("approval"), s->input}, 100);
  else if (is(s->name, "approval"))
    wk_step_wait(out, wk_str(""), (wk_step_target){wk_str("charge"), s->input}, wk_str("approved"), 60000);
  else if (is(s->name, "charge"))
    charge(s, out);
  else if (is(s->name, "ship")) {
    char *output = malloc(8 + s->input.len);
    if (!output) {
      wk_step_retry(out, wk_str("out of memory"), NULL);
      return;
    }
    memcpy(output, "shipped ", 8);
    memcpy(output + 8, s->input.ptr, s->input.len);
    wk_step_done(out, (wk_bytes){output, 8 + s->input.len});
    free(output);
  }
}

wk_response wk_fetch(wk_request *req) { return wk_step_handle("orders", req, order); }

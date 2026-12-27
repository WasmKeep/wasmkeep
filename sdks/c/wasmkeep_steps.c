/* The handler is the only writer of this actor's reply log. */
#include "wasmkeep_wire.h"
#include <stdlib.h>

static bool check(const char *sql, int64_t expected, const char *reason) {
  int64_t n;
  if (!wk_try_query_int(&n, sql))
    return false;
  if (n == expected)
    return true;
  wk_set_error_("workflow", reason);
  return false;
}

bool wk_step_init_handler(void) {
  return check("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN "
               "('wasmkeep_wf','wasmkeep_steps')",
               0, "found a replay workflow or a different workflow role. Use a dedicated class") &&
         wk_exec("CREATE TABLE IF NOT EXISTS wasmkeep_schema (pattern TEXT PRIMARY KEY, version INTEGER NOT "
                 "NULL)") >= 0 &&
         wk_exec("INSERT OR IGNORE INTO wasmkeep_schema VALUES ('workflow.handler',1)") >= 0 &&
         check("SELECT count(*) FROM wasmkeep_schema WHERE pattern='workflow.handler' AND version IS NOT 1",
               0, "unknown workflow.handler schema") &&
         wk_exec("CREATE TABLE IF NOT EXISTS wasmkeep_step_reply (key TEXT PRIMARY KEY, form INTEGER NOT "
                 "NULL, request BLOB NOT NULL, reply BLOB NOT NULL)") >= 0 &&
         check("SELECT count(*) FROM pragma_table_info('wasmkeep_step_reply') WHERE (name,upper(type)) IN "
               "(('key','TEXT'),('form','INTEGER'),('request','BLOB'),('reply','BLOB'))",
               4, "invalid workflow.handler schema");
}

static wk_response failure(void) { return wk_reply(500, "%s", wk_error()); }
static wk_response success(wk_bytes b) {
  return wk_reply_copy(200, "application/octet-stream", b.ptr, b.len);
}

static bool known_forms(void) {
  return check("SELECT EXISTS(SELECT 1 FROM wasmkeep_step_reply WHERE form IS NOT 1)", 0,
               "unknown workflow row form");
}

static wk_response forget(wk_bytes id) {
  if (!wk_step_id(id))
    return wk_reply(400, "invalid run id");
  if (!known_forms())
    return failure();
  int64_t other;
  if (!wk_try_query_int(&other,
                        "SELECT EXISTS(SELECT 1 FROM wasmkeep_step_reply "
                        "WHERE rtrim(key,'0123456789') IS NOT ? || '-')",
                        wk_text_n(id.ptr, id.len)))
    return failure();
  if (!other && !wk_delete_self_durable())
    return failure();
  return success(wk_str(""));
}

static wk_response replay(wk_rows *rows, wk_bytes body) {
  wk_value request = wk_get(rows, 0, 0), reply = wk_get(rows, 0, 1);
  if (request.type != WK_BLOB || wk_bytes_compare(request.as.bytes, body))
    return wk_reply(409, "same key with different work");
  if (reply.type != WK_BLOB || !wk_step_valid(reply.as.bytes, true))
    return wk_reply(500, "invalid saved step reply");
  return success(reply.as.bytes);
}

static wk_response marked(wk_response response) {
  wk_response_header(&response, WK_STEP_HEADER, WK_STEP_LIMITS);
  return response;
}

/* Only the current callback may report a panic. The mailbox is serial. */
static wk_request *active;
void wk_step_panic(wk_bytes reason) {
  if (active) {
    wk_request *req = active;
    active = NULL;
    if (wk_exec("ROLLBACK") >= 0) {
      if (reason.len > 1024)
        reason.len = 1024;
      while (reason.len && !wk_utf8_valid(reason.ptr, reason.len))
        reason.len--;
      wk_step_reply out = {0};
      wk_step_retry(&out, reason.len ? reason : wk_str("handler failed"), NULL);
      wk_step_abort_response(req, marked(success((wk_bytes){(const char *)out.frame.ptr, out.frame.len})));
    }
  }
  abort();
}

static wk_response settle(wk_step_reply *out, wk_value key, wk_bytes body) {
  wk_bytes reply = {(const char *)out->frame.ptr, out->frame.len};
  bool valid = reply.len && !out->invalid && wk_step_valid(reply, false);
  if (!valid || out->retry) {
    if (wk_exec("ROLLBACK") < 0)
      return failure();
    if (!reply.len)
      return wk_reply(404, "no handler for this definition and step");
    if (!valid)
      return wk_reply(422, "invalid or oversized step reply");
  } else if (wk_exec("INSERT INTO wasmkeep_step_reply (key,form,request,reply) VALUES (?,1,?,?)", key,
                     wk_blob(body.ptr, body.len), wk_blob(reply.ptr, reply.len)) < 0 ||
             wk_exec_durable("COMMIT") < 0) {
    wk_response error = failure();
    wk_exec("ROLLBACK");
    return error;
  }
  return success(reply);
}

static wk_response refused(uint16_t status, const char *why) {
  int64_t any;
  if (wk_try_query_int(&any, "SELECT EXISTS(SELECT 1 FROM wasmkeep_step_reply)") && !any)
    wk_delete_self();
  return wk_reply(status, "%s", why);
}

static wk_response handle(const char *engine, wk_request *req, wk_step_handler work) {
  wk_caller caller = wk_get_caller(req);
  if (caller.from != WK_FROM_ACTOR || strcmp(caller.address.class_name, engine) ||
      strcmp(caller.address.name, wk_self_address().name))
    return refused(403, "step caller refused");
  bool deleting = !strcmp(req->path, "/wasmkeep-steps/v1/delete");
  if (strcmp(req->method, "POST") || (!deleting && strcmp(req->path, "/wasmkeep-steps/v1/run")))
    return refused(404, "unknown step route");
  wk_bytes body;
  if (!wk_request_body_read_up_to(req, 133120, &body))
    return !strcmp(wk_error_kind(), "too-large") ? wk_reply(413, "body exceeds 133120 bytes")
                                                 : wk_reply(400, "incomplete body");
  if (deleting)
    return forget(body);
  wk_step step;
  if (!wk_step_decode(body, &step))
    return wk_reply(400, "invalid step");
  wk_value key = wk_text_n(step.key.ptr, step.key.len);
  wk_rows rows;
  if (!known_forms() || !wk_query(&rows, "SELECT request, reply FROM wasmkeep_step_reply WHERE key=?", key))
    return failure();
  if (rows.count) {
    wk_response response = replay(&rows, body);
    wk_rows_free(&rows);
    return response;
  }
  wk_rows_free(&rows);
  if (wk_exec("BEGIN") < 0)
    return failure();
  wk_step_reply out = {0};
  active = req;
  work(&step, &out);
  active = NULL;
  wk_response response = settle(&out, key, body);
  free(out.frame.ptr);
  return response;
}

wk_response wk_step_handle(const char *engine, wk_request *req, wk_step_handler work) {
  return marked(handle(engine, req, work));
}

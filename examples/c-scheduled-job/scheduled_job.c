/* Scheduled report target. Production scheduler enablement is pending. */
#include "wasmkeep.h"
#include <stdlib.h>
#include <string.h>

static const char *SCHEMA = "CREATE TABLE IF NOT EXISTS reports (\n  run_id TEXT PRIMARY KEY, scheduled_ms INTEGER NOT NULL,\n  manual INTEGER NOT NULL, reply TEXT NOT NULL)";
static const char *VALID = "WITH input(body) AS (VALUES (?))\nSELECT CASE WHEN json_valid(body) THEN\n  json_type(body) = 'object'\n  AND json_extract(body, '$.job') = 'nightly'\n  AND json_type(body, '$.scheduled_ms') = 'integer'\n  AND json_extract(body, '$.scheduled_ms') >= 0\n  AND json_type(body, '$.attempt') = 'integer'\n  AND json_extract(body, '$.attempt') BETWEEN 1 AND 100\n  AND json_type(body, '$.manual') IN ('true', 'false')\n  AND json_type(body, '$.run_id') = 'text'\n  AND length(json_extract(body, '$.run_id')) = 64\n  AND json_extract(body, '$.run_id') NOT GLOB '*[^0-9a-f]*'\nELSE 0 END AS valid FROM input";
static const char *LOOKUP = "SELECT reply FROM reports WHERE run_id = json_extract(?, '$.run_id')";
static const char *SAVE = "WITH input(body) AS (VALUES (?))\nINSERT INTO reports (run_id, scheduled_ms, manual, reply)\nSELECT json_extract(body, '$.run_id'), json_extract(body, '$.scheduled_ms'),\n  json_extract(body, '$.manual'),\n  'report:' || json_extract(body, '$.run_id') || ':' ||\n  json_extract(body, '$.scheduled_ms') || ':' ||\n  CASE json_extract(body, '$.manual') WHEN 1 THEN 'manual' ELSE 'scheduled' END || char(10)\nFROM input";

void wk_init(void) {
  if (wk_exec(SCHEMA) < 0) abort();
}
static wk_response unavailable(void) { return wk_reply(503, "storage unavailable\n"); }
static wk_response saved(wk_value body) {
  wk_rows rows;
  if (!wk_query(&rows, LOOKUP, body)) return unavailable();
  if (rows.count) {
    wk_bytes reply = wk_get_text(&rows, 0, 0);
    wk_response result = wk_reply(200, "%.*s", (int)reply.len, reply.ptr);
    wk_rows_free(&rows);
    return result;
  }
  wk_rows_free(&rows);
  if (wk_exec("BEGIN") < 0) return unavailable();
  if (wk_exec(SAVE, body) < 0 || !wk_query(&rows, LOOKUP, body)) {
    wk_exec("ROLLBACK");
    return unavailable();
  }
  if (rows.count != 1 || wk_get_text(&rows, 0, 0).len == 0) {
    wk_rows_free(&rows);
    wk_exec("ROLLBACK");
    return unavailable();
  }
  if (wk_exec_durable("COMMIT") < 0) {
    wk_rows_free(&rows);
    /* Cleanup only: the commit may already have landed. */
    wk_exec("ROLLBACK");
    return unavailable();
  }
  wk_bytes reply = wk_get_text(&rows, 0, 0);
  wk_response result = wk_reply(200, "%.*s", (int)reply.len, reply.ptr);
  wk_rows_free(&rows);
  return result;
}
wk_response wk_fetch(wk_request *req) {
  wk_caller from = wk_get_caller(req);
  if (from.from != WK_FROM_ACTOR || strcmp(from.address.tenant, wk_self_address().tenant) ||
      strcmp(from.address.class_name, "_jobs") || strcmp(from.address.name, "nightly"))
    return wk_reply(403, "forbidden\n");
  if (strcmp(req->path, "/daily")) return wk_reply(404, "not found\n");
  if (strcmp(req->method, "POST")) return wk_reply(405, "use POST\n");
  wk_bytes body;
  if (!wk_request_body_read_up_to(req, 4096, &body)) return wk_reply(400, "invalid payload\n");
  wk_value text = wk_text_n(body.ptr, body.len);
  wk_rows rows;
  if (!wk_query(&rows, VALID, text)) return unavailable();
  bool good = wk_get_int(&rows, 0, 0) == 1;
  wk_rows_free(&rows);
  if (!good) return wk_reply(400, "invalid payload\n");
  return saved(text);
}

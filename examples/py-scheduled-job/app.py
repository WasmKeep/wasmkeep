"""Scheduled report target; production scheduler enablement is pending."""
from wasmkeep import Actor, Response, actors, caller, storage

SCHEMA = """CREATE TABLE IF NOT EXISTS reports (
  run_id TEXT PRIMARY KEY, scheduled_ms INTEGER NOT NULL,
  manual INTEGER NOT NULL, reply TEXT NOT NULL)"""
VALID = """WITH input(body) AS (VALUES (?))
SELECT CASE WHEN json_valid(body) THEN
  json_type(body) = 'object'
  AND json_extract(body, '$.job') = 'nightly'
  AND json_type(body, '$.scheduled_ms') = 'integer'
  AND json_extract(body, '$.scheduled_ms') >= 0
  AND json_type(body, '$.attempt') = 'integer'
  AND json_extract(body, '$.attempt') BETWEEN 1 AND 100
  AND json_type(body, '$.manual') IN ('true', 'false')
  AND json_type(body, '$.run_id') = 'text'
  AND length(json_extract(body, '$.run_id')) = 64
  AND json_extract(body, '$.run_id') NOT GLOB '*[^0-9a-f]*'
ELSE 0 END AS valid FROM input"""
LOOKUP = """SELECT reply FROM reports WHERE run_id = json_extract(?, '$.run_id')"""
SAVE = """WITH input(body) AS (VALUES (?))
INSERT INTO reports (run_id, scheduled_ms, manual, reply)
SELECT json_extract(body, '$.run_id'), json_extract(body, '$.scheduled_ms'),
  json_extract(body, '$.manual'),
  'report:' || json_extract(body, '$.run_id') || ':' ||
  json_extract(body, '$.scheduled_ms') || ':' ||
  CASE json_extract(body, '$.manual') WHEN 1 THEN 'manual' ELSE 'scheduled' END || char(10)
FROM input"""

class Reports(Actor):
    def init(self):
        storage.exec(SCHEMA)

    def fetch(self, req):
        who = caller(req)
        if (who.kind != "actor" or who.address.tenant != actors.self_address().tenant or
                who.address.class_name != "_jobs" or who.address.name != "nightly"):
            return Response("forbidden\n", 403)
        if req.path != "/daily":
            return Response("not found\n", 404)
        if req.method != "POST":
            return Response("use POST\n", 405)
        try:
            body = req.text(4096)
        except (UnicodeError, ValueError):
            return Response("invalid payload\n", 400)
        if body is None:
            return Response("invalid payload\n", 400)
        transaction = False
        try:
            if storage.query(VALID, body)[0]["valid"] != 1:
                return Response("invalid payload\n", 400)
            old = storage.query(LOOKUP, body)
            if old:
                return old[0]["reply"]
            storage.exec("BEGIN")
            transaction = True
            storage.exec(SAVE, body)
            reply = storage.query(LOOKUP, body)[0]["reply"]
            storage.exec_durable("COMMIT")
            transaction = False
            return reply
        except Exception:
            if transaction:
                try:
                    storage.exec("ROLLBACK")
                except Exception:
                    pass  # Cleanup only; a failed commit may have landed.
            return Response("storage unavailable\n", 503)


WitWorld, IncomingHandler = Reports.exports()

// The target of a scheduled job: one report for each run; see docs/build/scheduled-jobs.md.
import { actors, caller, defineActor, storage } from "@wasmkeep/sdk";

const SCHEMA = `CREATE TABLE IF NOT EXISTS reports (
  run_id TEXT PRIMARY KEY, scheduled_ms INTEGER NOT NULL,
  manual INTEGER NOT NULL, reply TEXT NOT NULL)`;
const VALID = `WITH input(body) AS (VALUES (?))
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
ELSE 0 END AS valid FROM input`;
const LOOKUP = `SELECT reply FROM reports WHERE run_id = json_extract(?, '$.run_id')`;
const SAVE = `WITH input(body) AS (VALUES (?))
INSERT INTO reports (run_id, scheduled_ms, manual, reply)
SELECT json_extract(body, '$.run_id'), json_extract(body, '$.scheduled_ms'),
  json_extract(body, '$.manual'),
  'report:' || json_extract(body, '$.run_id') || ':' ||
  json_extract(body, '$.scheduled_ms') || ':' ||
  CASE json_extract(body, '$.manual') WHEN 1 THEN 'manual' ELSE 'scheduled' END || char(10)
FROM input`;

export default defineActor({
  init() { storage.exec(SCHEMA); },
  fetch(req) {
    const from = caller(req);
    if (from.kind !== "actor" || from.address.tenant !== actors.selfAddress().tenant ||
        from.address.class !== "_jobs" || from.address.name !== "nightly") {
      return { status: 403, body: "forbidden\n" };
    }
    if (req.path !== "/daily") return { status: 404, body: "not found\n" };
    if (req.method !== "POST") return { status: 405, body: "use POST\n" };
    const body = req.text(4096);
    if (body === undefined) return { status: 400, body: "invalid payload\n" };
    let transaction = false;
    try {
      if (storage.query(VALID, body)[0].valid !== 1) return { status: 400, body: "invalid payload\n" };
      const old = storage.query(LOOKUP, body);
      if (old.length) {
        if (typeof old[0].reply !== "string") throw new Error("saved reply missing");
        return old[0].reply;
      }
      storage.exec("BEGIN"); transaction = true;
      // The report and its exact answer are one saved effect.
      storage.exec(SAVE, body);
      const reply = storage.query(LOOKUP, body)[0].reply;
      if (typeof reply !== "string") throw new Error("saved reply missing");
      storage.execDurable("COMMIT"); transaction = false;
      return reply;
    } catch {
      if (transaction) { try { storage.exec("ROLLBACK"); } catch {} }
      // A failed durable commit may have landed. Retry the same run_id.
      return { status: 503, body: "storage unavailable\n" };
    }
  },
});

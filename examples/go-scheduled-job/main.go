// Scheduled report target. Production scheduler enablement is pending.
package main

import (
	"errors"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

const schema = `CREATE TABLE IF NOT EXISTS reports (
  run_id TEXT PRIMARY KEY, scheduled_ms INTEGER NOT NULL,
  manual INTEGER NOT NULL, reply TEXT NOT NULL)`
const valid = `WITH input(body) AS (VALUES (?))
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
ELSE 0 END AS valid FROM input`
const lookup = `SELECT reply FROM reports WHERE run_id = json_extract(?, '$.run_id')`
const save = `WITH input(body) AS (VALUES (?))
INSERT INTO reports (run_id, scheduled_ms, manual, reply)
SELECT json_extract(body, '$.run_id'), json_extract(body, '$.scheduled_ms'),
  json_extract(body, '$.manual'),
  'report:' || json_extract(body, '$.run_id') || ':' ||
  json_extract(body, '$.scheduled_ms') || ':' ||
  CASE json_extract(body, '$.manual') WHEN 1 THEN 'manual' ELSE 'scheduled' END || char(10)
FROM input`

func init()          { wasmkeep.Serve(wasmkeep.Actor{Init: migrate, Fetch: fetch}) }
func main()          {}
func migrate() error { _, err := wasmkeep.Exec(schema); return err }
func saved(body string) (reply string, err error) {
	old, err := wasmkeep.Query(lookup, body)
	if err != nil {
		return "", err
	}
	if old.Len() > 0 {
		return old.String(0, 0), nil
	}
	if _, err = wasmkeep.Exec("BEGIN"); err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			_, _ = wasmkeep.Exec("ROLLBACK")
		} // Commit may have landed.
	}()
	if _, err = wasmkeep.Exec(save, body); err != nil {
		return "", err
	}
	rows, err := wasmkeep.Query(lookup, body)
	if err != nil {
		return "", err
	}
	reply = rows.String(0, 0)
	if reply == "" {
		return "", errors.New("saved reply missing")
	}
	_, err = wasmkeep.ExecDurable("COMMIT")
	return reply, err
}
func fetch(req *wasmkeep.Request) wasmkeep.Response {
	from, address := req.Caller()
	if from != wasmkeep.FromActor || address.Tenant != wasmkeep.SelfAddress().Tenant || address.Class != "_jobs" || address.Name != "nightly" {
		return wasmkeep.Text(403, "forbidden\n")
	}
	if req.Path != "/daily" {
		return wasmkeep.Text(404, "not found\n")
	}
	if req.Method != "POST" {
		return wasmkeep.Text(405, "use POST\n")
	}
	body, err := req.ReadBodyUpTo(4096)
	if err != nil {
		return wasmkeep.Text(400, "invalid payload\n")
	}
	good, err := wasmkeep.QueryInt(valid, string(body))
	if err != nil {
		return wasmkeep.Text(503, "storage unavailable\n")
	}
	if good != 1 {
		return wasmkeep.Text(400, "invalid payload\n")
	}
	reply, err := saved(string(body))
	if err != nil {
		return wasmkeep.Text(503, "storage unavailable\n")
	}
	return wasmkeep.Text(200, reply)
}

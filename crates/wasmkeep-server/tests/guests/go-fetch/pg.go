package main

// `GET /pg/<question>?<table>`: what every SDK's PostgreSQL client must answer
// alike (../pg-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/wasmkeep/wasmkeep/sdks/go/pg"
)

func yes(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func pgFailed(err error) string {
	var e *pg.Error
	if !errors.As(err, &e) {
		panic(err)
	}
	state := e.SQLState
	if state == "" {
		state = "-"
	}
	return fmt.Sprintf("%s %s %s %s: %s", e.Kind, state, yes(e.UnknownOutcome), yes(e.SafeToRetry()), e)
}

func pgSaid[T any](v T, err error) string {
	if err != nil {
		return pgFailed(err)
	}
	return fmt.Sprint(v)
}

func pgCell(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case []byte:
		return hex.EncodeToString(v)
	}
	return fmt.Sprint(v)
}

func pgCount(table string) (string, error) {
	r, err := pg.Query("main", "SELECT count(*) FROM "+table)
	if err != nil {
		return "", err
	}
	return pgCell(r.Values[0][0]), nil
}

func pgValues() (string, error) {
	r, err := pg.Query("main", `SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8, $7::text,
		$8::bytea, $9::numeric, $10::uuid, $11::jsonb, $12::date, $13::time,
		$14::timestamp, $15::timestamptz, $16::text::inet, $17::int4`,
		true, int16(-7), int32(123456), int64(-9000000000), float32(1.5), -2.25, "héllo", []byte{0, 1, 254, 255},
		pg.Numeric("-12.50"), pg.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), pg.JSON(`{"a": [1, 2]}`),
		pg.Date("2026-11-14"), pg.Time("13:05:00.25"), pg.Timestamp("2026-11-14 13:05:00.123456"),
		time.UnixMicro(1763125500123456), "10.0.0.1", nil)
	if err != nil {
		return "", err
	}
	var cells []string
	for _, v := range r.Values[0] {
		cells = append(cells, pgCell(v))
	}
	return strings.Join(cells, " | "), nil
}

func pgRows(table string) (string, error) {
	r, err := pg.Query("main", "SELECT id, v, n, v AS id FROM "+table+" ORDER BY 1")
	if err != nil {
		return "", err
	}
	var names []string
	for _, c := range r.Columns {
		names = append(names, fmt.Sprintf("%s:%d", c.Name, c.TypeOID))
	}
	out := strings.Join(names, ",")
	for i := range r.Len() {
		var named []string
		for _, n := range []string{"id", "v", "n", "missing"} {
			if v, ok := r.Get(i, n); ok {
				named = append(named, pgCell(v))
			} else {
				named = append(named, "none")
			}
		}
		out += " / " + strings.Join(named, " ")
	}
	return out, nil
}

// pgTransaction is a transaction left in each of its ways, then what the table
// has.
func pgTransaction(how, table string) (string, error) {
	insert := "INSERT INTO " + table + " (id) VALUES ($1)"
	tx, err := pg.Begin("main")
	if err != nil {
		return "", err
	}
	defer tx.Close()
	changed, err := tx.Exec(insert, 10)
	if err != nil {
		return "", err
	}
	plain, _, _ := strings.Cut(pgSaid(pg.Exec("main", insert, 11)), " ")
	r, err := tx.Query("SELECT count(*) FROM " + table)
	if err != nil {
		return "", err
	}
	switch how {
	case "tx-commit":
		err = tx.Commit()
	case "tx-rollback":
		err = tx.Rollback()
	case "tx-aborted":
		again := pgSaid(tx.Exec(insert, 10))
		after := pgSaid("committed", tx.Commit())
		n, err := pgCount(table)
		return again + " ; " + after + " ; " + n, err
	default:
		tx.Close()
	}
	if err != nil {
		return "", err
	}
	n, err := pgCount(table)
	return fmt.Sprint(changed, " ", plain, " ", pgCell(r.Values[0][0]), " ", n), err
}

// pgAnswer answers question (the path after /pg/) on table.
func pgAnswer(question, table string) string {
	insert := "INSERT INTO " + table + " (id, v, n) VALUES ($1, $2, $3)"
	one := []any{1, "déjà", pg.Numeric("12.50")}
	switch question {
	case "setup":
		return pgSaid(pg.Exec("main", "CREATE TABLE "+table+" (id int8 PRIMARY KEY, v text, n numeric)"))
	case "insert":
		return pgSaid(pg.Exec("main", insert, one...))
	case "count":
		return pgSaid(pgCount(table))
	case "values":
		return pgSaid(pgValues())
	case "rows":
		return pgSaid(pgRows(table))
	case "batch":
		o, err := pg.Batch("main", pg.ExecStmt(insert, 2, nil, nil), pg.QueryStmt("SELECT count(*) FROM "+table))
		if err != nil {
			return pgFailed(err)
		}
		return fmt.Sprint(o[0].Changed, " ", pgCell(o[1].Rows.Values[0][0]))
	case "batch-fails":
		return pgSaid(pg.Batch("main", pg.ExecStmt(insert, 3, "c", nil), pg.ExecStmt(insert, one...)))
	case "refused":
		return pgSaid(pg.Exec("main", "BEGIN"))
	case "nowhere":
		return pgSaid(pg.Query("nowhere", "SELECT 1"))
	case "down":
		return pgSaid(pg.Query("down", "SELECT 1"))
	case "late":
		return pgSaid(pg.QueryWith(pg.Options{Timeout: 200 * time.Millisecond}, "main", "SELECT pg_sleep(5)"))
	case "large":
		return pgSaid(pg.Query("main", "SELECT generate_series(1, 1000)"))
	case "tx-commit", "tx-rollback", "tx-dropped", "tx-aborted":
		return pgSaid(pgTransaction(question, table))
	}
	return "no such question"
}

package main

// `GET /mysql/<question>?<table>`: what every SDK's MySQL client must answer
// alike (../mysql-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/wasmkeep/wasmkeep/sdks/go/mysql"
)

func mysqlFailed(err error) string {
	var e *mysql.Error
	if !errors.As(err, &e) {
		panic(err)
	}
	codes := "- -"
	if e.Kind == mysql.SQL {
		codes = fmt.Sprint(e.Code, " ", e.SQLState)
	}
	return fmt.Sprintf("%s %s %s %s: %s", e.Kind, codes, yes(e.UnknownOutcome), yes(e.SafeToRetry()), e)
}

func mysqlDid(c mysql.Changed, err error) string {
	if err != nil {
		return mysqlFailed(err)
	}
	if !c.HasInsertID {
		return fmt.Sprint(c.Rows, " -")
	}
	return fmt.Sprint(c.Rows, " ", c.LastInsertID)
}

func mysqlAnswered(_ *mysql.Rows, err error) string {
	if err != nil {
		return mysqlFailed(err)
	}
	return "answered"
}

func mysqlValues() string {
	at := time.Date(2026, 11, 14, 13, 5, 0, 123456000, time.UTC)
	r, err := mysql.Query("main", `SELECT CAST(? AS SIGNED), CAST(? AS UNSIGNED), ?, ?, CAST(? AS DECIMAL(10,2)),
		CAST(? AS CHAR), CAST(? AS BINARY), JSON_EXTRACT(?, '$'), CAST(? AS DATE),
		CAST(? AS TIME), CAST(? AS DATETIME(6)), CAST(? AS SIGNED), ?`,
		int64(-9000000000), uint64(math.MaxUint64), float32(1.5), -2.25, mysql.Decimal("-12.50"), "héllo",
		[]byte{0, 1, 254, 255}, mysql.JSON(`{"a": [1, 2]}`), mysql.Date("2026-11-14"), mysql.Time("-838:59:59"), at, true, nil)
	if err != nil {
		return mysqlFailed(err)
	}
	var cells []string
	for _, v := range r.Values[0] {
		cells = append(cells, pgCell(v))
	}
	return strings.Join(cells, " | ")
}

func mysqlRows(table string) string {
	r, err := mysql.Query("main", "SELECT id, v, n, v AS id FROM "+table+" ORDER BY 1")
	if err != nil {
		return mysqlFailed(err)
	}
	var names []string
	for _, c := range r.Columns {
		names = append(names, fmt.Sprintf("%s:%d", c.Name, c.TypeCode))
	}
	out := strings.Join(names, ",")
	for i := range r.Len() {
		out += " /"
		for _, n := range []string{"id", "v", "n", "missing"} {
			if v, ok := r.Get(i, n); ok {
				out += " " + pgCell(v)
			} else {
				out += " none"
			}
		}
	}
	return out
}

// mysqlAnswer answers question (the path after /mysql/) on table.
func mysqlAnswer(question, table string) string {
	insert := "INSERT INTO " + table + " (v, n) VALUES (?, ?)"
	again := "INSERT INTO " + table + " (id, v) VALUES (?, ?)"
	count := "SELECT count(*) FROM " + table
	switch question {
	case "setup":
		return mysqlDid(mysql.Exec("main", "CREATE TABLE "+table+
			" (id BIGINT AUTO_INCREMENT PRIMARY KEY, v TEXT, n DECIMAL(10,2))"))
	case "insert":
		return mysqlDid(mysql.Exec("main", insert, "déjà", mysql.Decimal("12.50")))
	case "again":
		return mysqlDid(mysql.Exec("main", again, 1, "b"))
	case "count":
		r, err := mysql.Query("main", count)
		if err != nil {
			return mysqlFailed(err)
		}
		return pgCell(r.Values[0][0])
	case "values":
		return mysqlValues()
	case "rows":
		return mysqlRows(table)
	case "batch":
		o, err := mysql.Batch("main", mysql.ExecStmt(insert, nil, nil), mysql.QueryStmt(count))
		if err != nil {
			return mysqlFailed(err)
		}
		return mysqlDid(o[0].Changed, nil) + " " + pgCell(o[1].Rows.Values[0][0])
	case "batch-fails":
		if _, err := mysql.Batch("main", mysql.ExecStmt(insert, "c", nil), mysql.ExecStmt(again, 1, "b")); err != nil {
			return mysqlFailed(err)
		}
		return "kept"
	case "refused":
		return mysqlDid(mysql.Exec("main", "BEGIN"))
	case "nowhere":
		return mysqlAnswered(mysql.Query("nowhere", "SELECT 1"))
	case "down":
		return mysqlAnswered(mysql.Query("down", "SELECT 1"))
	case "late":
		return mysqlAnswered(mysql.QueryWith(mysql.Options{Timeout: 200 * time.Millisecond}, "main", "SELECT SLEEP(5)"))
	case "large":
		return mysqlAnswered(mysql.Query("main", "WITH RECURSIVE s(i) AS "+
			"(SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 900) SELECT i FROM s"))
	}
	return "no such question"
}

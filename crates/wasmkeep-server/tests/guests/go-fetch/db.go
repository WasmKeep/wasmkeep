package main

// `/db/...`: the routes of the app in examples/db/app, whose answers every
// SDK's client of a database gives alike
// (crates/wasmkeep-server/tests/db_langs.rs asks).

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/db"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

// schema is that of examples/db, which db.wasm takes from its client.
var schema = []string{
	"CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
	"CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
	"CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
}

const insertNote = "INSERT INTO notes (body) VALUES (?1)"

func dbShow(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case string, []byte:
		return fmt.Sprintf("%x", v)
	default:
		return fmt.Sprint(v)
	}
}

func dbSaid(err error) string {
	var e *db.Error
	switch {
	case !errors.As(err, &e):
		return err.Error()
	case e.Kind == db.SQL && e.Statement < 0:
		return "sql " + e.SQLKind + " commit"
	case e.Kind == db.SQL:
		return fmt.Sprint("sql ", e.SQLKind, " ", e.Statement)
	case e.Kind == db.NotAllowed:
		return fmt.Sprint("not-allowed ", e.Statement)
	case e.Kind == db.Refused:
		return fmt.Sprint("refused ", e.Status)
	}
	return string(e.Kind)
}

func dbAnswer(method, route, text string) wasmkeep.Response {
	out, err := dbAsked(db.New("db/main", wasmkeep.Caller).Migrations(schema...), method+" "+route, text)
	if err != nil {
		return wasmkeep.Text(400, dbSaid(err)+"\n")
	}
	return wasmkeep.Text(200, out)
}

func dbAsked(main *db.Client, route, text string) (string, error) {
	count := func(rows *db.Rows, err error) (string, error) {
		if err != nil {
			return "", err
		}
		return fmt.Sprintln(rows.Int(0, rows.Column("n"))), nil
	}
	length := func(rows *db.Rows, err error) (string, error) {
		if err != nil {
			return "", err
		}
		return fmt.Sprintln(rows.Len()), nil
	}
	changed := func(n uint64, err error) (string, error) { return fmt.Sprintln(n), err }
	batch := func(statements ...db.Statement) (string, error) {
		out, err := main.Batch(statements...)
		n := uint64(0)
		for _, o := range out {
			n += o.Changed
		}
		return fmt.Sprintln(n), err
	}
	switch route {
	case "POST notes":
		out, err := main.Batch(db.QueryStmt(insertNote+" RETURNING id", text))
		if err != nil {
			return "", err
		}
		return fmt.Sprintln(out[0].Rows.Int(0, 0)), nil
	case "GET notes":
		rows, err := main.Query("SELECT id, body FROM notes ORDER BY id")
		if err != nil {
			return "", err
		}
		var all strings.Builder
		for i := range rows.Len() {
			fmt.Fprintf(&all, "%d %s\n", rows.Int(i, 0), rows.String(i, 1))
		}
		return all.String(), nil
	case "GET count":
		return count(main.Query("SELECT COUNT(*) AS n FROM notes"))
	case "GET tags":
		return count(main.Query("SELECT COUNT(*) AS n FROM tags"))
	case "POST notes/batch":
		var all []db.Statement
		for line := range strings.Lines(text) {
			all = append(all, db.ExecStmt(insertNote, strings.TrimSuffix(line, "\n")))
		}
		return batch(all...)
	case "POST notes/delete-in-read":
		return length(main.Query("DELETE FROM notes RETURNING id"))
	case "POST notes/clear":
		return changed(main.Exec("DELETE FROM notes"))
	case "GET nowhere":
		return changed(db.New("nobody/a", wasmkeep.Caller).Exec("DELETE FROM notes"))
	case "POST sneaky":
		return batch(db.ExecStmt("INSERT INTO notes (body) VALUES ('sneaky')"), db.ExecStmt("/* done */ commit"),
			db.ExecStmt("INSERT INTO notes (body) VALUES ('after')"))
	case "POST orphan":
		return batch(db.ExecStmt("INSERT INTO notes (body) VALUES ('tagged')"),
			db.ExecStmt("INSERT INTO tags (note, tag) VALUES (999, 'x')"))
	case "GET types":
		var all []db.Statement
		for _, v := range [][2]any{
			{"a-max", int64(math.MaxInt64)}, {"b-min", int64(math.MinInt64)}, {"c-real", 2.0}, {"d-tenth", 0.1},
			{"e-text", "tab\t\"é\" \U0001f600\x01"}, {"f-blob", []byte{0, 255, 16}}, {"g-null", nil}, {"h-empty", []byte{}},
		} {
			all = append(all, db.ExecStmt("INSERT OR REPLACE INTO vals (k, v) VALUES (?1, ?2)", v[:]...))
		}
		if _, err := batch(all...); err != nil {
			return "", err
		}
		rows, err := main.Query("SELECT k, typeof(v) AS t, v FROM vals ORDER BY k")
		if err != nil {
			return "", err
		}
		var said strings.Builder
		for i := range rows.Len() {
			fmt.Fprintf(&said, "%s %s %s\n", rows.String(i, 0), rows.String(i, 1), dbShow(rows.Get(i, 2)))
		}
		return said.String(), nil
	case "GET error":
		return length(main.Query("SELEC 1"))
	case "GET big":
		return length(main.Query("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT zeroblob(20000) AS b FROM n"))
	case "POST many":
		all := make([]db.Statement, 11)
		for i := range all {
			all[i] = db.QueryStmt("SELECT 1")
		}
		out, err := main.Read(all...)
		return fmt.Sprintln(len(out)), err
	}
	return "", errors.New("no such route")
}

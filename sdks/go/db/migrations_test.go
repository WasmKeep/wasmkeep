package db

import (
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestMigrationsAreAsInEverySDK(t *testing.T) {
	listed := func(s string) []string {
		var out []string
		for _, sql := range list(s, ",") {
			out = append(out, string(must(hex.DecodeString(sql))))
		}
		return out
	}
	seen := map[string]int{}
	for _, line := range lines(t, "db/migrate-vectors.txt") {
		f := strings.Split(line, "|")
		seen[f[0]]++
		var got string
		switch f[0] {
		case "digest":
			got = digest(listed(f[1]))
		case "request":
			c := New("db/main", func(_, _, _ string, _ [][2]string, body []byte) (uint16, []byte, error) {
				got = string(body)
				return 200, []byte(`{"results":[{"changes":1}]}`), nil
			}).Migrations(listed(f[2])...)
			must(c.Exec(f[1]))
		case "list":
			got = string(encodeList(listed(f[1])))
		case "migrated":
			n, err := decodeMigrated(uint16(must(strconv.Atoi(f[1]))), []byte(f[2]))
			if got = fmt.Sprintf("applied %d", n); err != nil {
				got = "error " + err.Error()
			}
		case "unknown":
			got = migrateFailed(f[1]).Error()
		}
		if got != f[len(f)-1] {
			t.Errorf("%s\n  got %s", line, got)
		}
	}
	if len(seen) != 5 {
		t.Error(seen)
	}
}

func TestTheDatabaseIsMigratedFirst(t *testing.T) {
	type answer struct {
		status uint16
		body   string
	}
	behind := answer{409, `{"error":"migrate-first","message":"0 are applied"}`}
	applied := answer{200, `{"applied":1,"count":1}`}
	done := answer{200, `{"results":[{"changes":1}]}`}
	failed := answer{409, `{"error":"migration-failed","statement":0,"message":"migration 0 (from 0) failed"}`}
	older := answer{400, `{"error":"bad-request","message":"no"}`}
	silent := answer{}
	for _, c := range []struct {
		answers []answer
		paths   string
		says    string
	}{
		{[]answer{behind, applied, done}, "write migrate write", ""},
		{[]answer{behind, applied, behind}, "write migrate write", "database answered 409: 0 are applied"},
		{[]answer{behind, failed}, "write migrate", "database answered 409: migration 0 (from 0) failed"},
		{[]answer{behind, silent}, "write migrate", migrateFailed("timeout").Error()},
		{[]answer{older}, "write", "database answered 400: no (a database class that is older than this client takes no " +
			"migrations from it: deploy db.wasm of 0.21 or later, or leave them out of the client)"},
	} {
		var paths []string
		client := New("db/main", func(_, _, path string, _ [][2]string, _ []byte) (uint16, []byte, error) {
			a := c.answers[len(paths)]
			paths = append(paths, path[strings.LastIndex(path, "/")+1:])
			if a == silent {
				return 0, nil, errors.New("timeout")
			}
			return a.status, []byte(a.body), nil
		})
		n, err := client.Migrations("CREATE TABLE a (x)").Exec("x")
		if got := strings.Join(paths, " "); got != c.paths {
			t.Errorf("%s: %s", c.says, got)
		}
		if (c.says == "") != (err == nil) || err != nil && err.Error() != c.says || err == nil && n != 1 {
			t.Error(n, err)
		}
	}
}

func TestWithoutAListNobodyMigrates(t *testing.T) {
	calls := 0
	c := New("db/main", func(string, string, string, [][2]string, []byte) (uint16, []byte, error) {
		calls++
		return 409, []byte(`{"error":"migrate-first","message":"m"}`), nil
	})
	if n, err := c.Migrate(); n != 0 || err != nil || calls != 0 {
		t.Error(n, err, calls)
	}
	if _, err := c.Exec("x"); err == nil || err.Error() != "database answered 409: m" || calls != 1 {
		t.Error(err, calls)
	}
	// The one that it comes from stays without.
	if with := c.Migrations("a"); reflect.DeepEqual(with, c) || c.named != "" {
		t.Error("changed in place")
	}
}

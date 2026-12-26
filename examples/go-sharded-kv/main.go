// A sharded key-value store, with its app in Go: an HTTP API over the Go SDK's
// mapped kv client and shard.Admin. The shards, their keeper and the directory
// are the ready components of a release (sharded-kv.wasm, directory.wasm),
// deployed as classes kv and directory.
//
// The map users:
//
//   - PUT /kv/<key>: stores the body; answers the version.
//   - GET /kv/<key>: the value; 404 if absent.
//   - DELETE /kv/<key>: 1 if it was there, else 0.
//   - GET /kv?prefix=P: the keys, one per line, at most 1,000.
//
// Administration (open here: put the app's own access check in front of it
// before exposing it):
//
//   - POST /admin/setup?n=N: makes the map with N shards; answers their count.
//   - POST /admin/split?lo=L&at=A, POST /admin/merge?lo=L&keep=left|right:
//     start a change; answer its number.
//   - POST /admin/cancel?op=N: cancels that change, if it is in progress.
//   - POST /admin/auto: from now on the map splits and merges by itself.
//   - GET /admin/status: idle <shards> or busy <op>, then <shard> <rows> per
//     shard.
//   - POST /admin/check?highest=H, POST /admin/repair?highest=H: after a
//     restore, with the map held: the report's lines, what to do next, then clean
//     or not clean. The next repair takes what is after accept: as its body, and
//     what is after again: as &again=.
package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

// The shape that Setup(2) makes: a client asks the directory only once a shard
// says that a key has moved.
var (
	users = kv.NewMap("kv", "users", wasmkeep.Actors).Route(shard.Shape(2))
	admin = shard.NewAdmin("kv", "users", wasmkeep.Caller)
	// Checks and repairs the map after a restore: map-operator.wasm of a release.
	operator = shard.NewOperator("kv", "users", wasmkeep.Caller)
)

func init() { wasmkeep.Serve(wasmkeep.Actor{Fetch: fetch}) }
func main() {}

func fetch(req *wasmkeep.Request) wasmkeep.Response {
	path, query, _ := strings.Cut(req.Path, "?")
	var body string
	var err error
	switch {
	case strings.HasPrefix(path, "/kv/"):
		return keys(req, strings.TrimPrefix(path, "/kv/"))
	case path == "/kv":
		var listed []string
		listed, err = users.List(strings.TrimPrefix(query, "prefix="), 1000)
		for _, key := range listed {
			body += key + "\n"
		}
	case strings.HasPrefix(path, "/admin/"):
		body, err = administer(strings.TrimPrefix(path, "/admin/"), query, string(req.Body()))
	default:
		return wasmkeep.Text(404, "see main.go for the routes\n")
	}
	if err != nil {
		return failed(err)
	}
	return wasmkeep.Text(200, body)
}

func keys(req *wasmkeep.Request, key string) wasmkeep.Response {
	switch req.Method {
	case "PUT":
		version, err := users.Put(key, req.Body())
		if err != nil {
			return failed(err)
		}
		return wasmkeep.Text(200, fmt.Sprintln(version))
	case "GET":
		entry, err := users.Get(key)
		if err != nil {
			return failed(err)
		}
		if entry == nil {
			return wasmkeep.Text(404, "no such key\n")
		}
		return wasmkeep.Text(200, string(entry.Value))
	case "DELETE":
		there, err := users.Delete(key)
		if err != nil {
			return failed(err)
		}
		if there {
			return wasmkeep.Text(200, "1\n")
		}
		return wasmkeep.Text(200, "0\n")
	}
	return wasmkeep.Text(405, "use GET, PUT or DELETE\n")
}

// errNotClean: the report's lines are the answer's body, with 409.
type errNotClean string

func (e errNotClean) Error() string { return string(e) }

var errRoute = errors.New("see main.go for the routes, and give each number they name")

func failed(err error) wasmkeep.Response {
	var report errNotClean
	switch {
	case errors.As(err, &report):
		return wasmkeep.Text(409, string(report))
	case errors.Is(err, errRoute):
		return wasmkeep.Text(400, err.Error()+"\n")
	case errors.Is(err, kv.ErrConflict):
		return wasmkeep.Text(409, err.Error()+"\n")
	case errors.Is(err, kv.ErrClosed):
		// The key's range was moving for the whole retry time; it was not written.
		return wasmkeep.Text(503, err.Error()+"\n")
	}
	return wasmkeep.Text(502, err.Error()+"\n")
}

func param(query, name string) (uint64, bool) {
	for _, pair := range strings.Split(query, "&") {
		if value, ok := strings.CutPrefix(pair, name+"="); ok {
			n, err := strconv.ParseUint(value, 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func administer(op, query, body string) (string, error) {
	lo, hasLo := param(query, "lo")
	at, hasAt := param(query, "at")
	highest, hasHighest := param(query, "highest")
	switch op {
	case "setup":
		n, _ := param(query, "n")
		shards, err := admin.Setup(max(n, 1))
		return fmt.Sprintln(shards), err
	case "split":
		if !hasLo || !hasAt {
			return "", errRoute
		}
		number, err := admin.Split(lo, at)
		return fmt.Sprintln(number), err
	case "merge":
		right := strings.Contains(query, "keep=right")
		if !hasLo || !right && !strings.Contains(query, "keep=left") {
			return "", errRoute
		}
		number, err := admin.Merge(lo, right)
		return fmt.Sprintln(number), err
	case "cancel":
		number, _ := param(query, "op")
		cancelled, err := admin.Cancel(number)
		return fmt.Sprintln(cancelled), err
	case "auto":
		_, err := admin.Auto(shard.DefaultPolicy())
		return "on\n", err
	case "status":
		s, err := admin.Status()
		if err != nil {
			return "", err
		}
		out := fmt.Sprintln("idle", len(s.Shards))
		if s.Keeper.Current != nil {
			out = fmt.Sprintln("busy", s.Keeper.Current.Op)
		}
		for _, one := range s.Shards {
			rows := "-"
			if one.Rows != nil {
				rows = strconv.FormatUint(*one.Rows, 10)
			}
			out += one.Shard + " " + rows + "\n"
		}
		return out, nil
	case "check":
		if !hasHighest {
			return reported(operator.Check(nil))
		}
		return reported(operator.Check(&highest))
	case "repair":
		if !hasHighest {
			return "", errRoute
		}
		_, again, _ := strings.Cut(query, "again=")
		accept, err := hex.DecodeString(strings.TrimSpace(body))
		goOn, bad := hex.DecodeString(again)
		if err != nil || bad != nil {
			return "", errRoute
		}
		return reported(operator.Repair(highest, accept, goOn))
	}
	return "", errRoute
}

func reported(a shard.Answer, err error) (string, error) {
	if err != nil {
		return "", err
	}
	out := ""
	for _, line := range a.Lines {
		out += line.Text + "\n"
	}
	// Rows that the map would leave behind: export and compare them first.
	for _, text := range append(a.Newer, a.Advice...) {
		out += text + "\n"
	}
	if len(a.Accept) > 0 {
		out += "accept: " + hex.EncodeToString(a.Accept) + "\n"
	}
	if len(a.Again) > 0 {
		out += a.Waits + "\nagain: " + hex.EncodeToString(a.Again) + "\n"
	}
	if !a.Clean {
		return "", errNotClean(out + "not clean\n")
	}
	return out + "clean\n", nil
}

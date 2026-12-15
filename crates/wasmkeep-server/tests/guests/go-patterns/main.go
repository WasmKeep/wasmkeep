// A test guest for crates/wasmkeep-server/tests/patterns_langs.rs: a front
// in Go over the Go SDK's pattern callers, against the Rust node classes
// (`kv` and `directory` of examples/sharded-kv, `leaf` and `sum` of an
// aggregation tree). Deployed as class `app`; each name is its own actor,
// so writes to `app/w0`, `app/w1`, ... run side by side.
//
// The sharded map `users` (route Shape(2), then the map as the shards
// say):
//
//   - `PUT /kv/<key>`: stores the body; answers the version.
//   - `GET /kv/<key>`: the value; 404 if absent.
//   - `DELETE /kv/<key>`: `1` if it was there, else `0`.
//   - `GET /kv?prefix=P`: the keys, one per line.
//   - `POST /admin/setup?n=N`, `POST /admin/split?lo=L&at=A`,
//     `POST /admin/merge?lo=L&keep=left|right`,
//     `POST /admin/move?lo=L&at=A`, `POST /admin/cancel`.
//   - `GET /admin/status`: `idle <entries>` or `busy <op>`, then a line per
//     shard: `<shard> <rows>`.
//   - `POST /admin/check?highest=H`, `POST /admin/repair?highest=H`: the
//     report's lines (after the repair), then `clean` or
//     `not clean`.
//
// The aggregation tree `views` (route Directory):
//
//   - `POST /hit/<page>`: adds 1 to `total` and `page:<page>`.
//   - `POST /tree/setup?n=N`: grows the tree to N leaves.
//   - `GET /tree/read`: `<count of total> <count of page:a>`.
package main

import (
	"errors"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/aggregate"
	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

var (
	users = kv.NewMapped("kv", "users", wasmkeep.Caller).Route(shard.Shape(2))
	admin = shard.NewAdmin("kv", "users", wasmkeep.Caller)
	views = aggregate.New("views", wasmkeep.HeaderCaller).Route(aggregate.Directory())
)

func init() {
	wasmkeep.Serve(wasmkeep.Actor{Fetch: route})
}

func text(status uint16, body string) wasmkeep.Response { return wasmkeep.Text(status, body) }

func fail(err error) wasmkeep.Response {
	switch {
	case errors.Is(err, kv.ErrConflict):
		return text(409, "conflict\n")
	case errors.Is(err, kv.ErrClosed):
		return text(503, "closed\n")
	}
	return text(502, err.Error()+"\n")
}

func param(query, name string) (uint64, bool) {
	for _, pair := range strings.Split(query, "&") {
		k, v, _ := strings.Cut(pair, "=")
		if k == name {
			n, err := strconv.ParseUint(v, 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func u(n uint64) string { return strconv.FormatUint(n, 10) }

func route(req *wasmkeep.Request) wasmkeep.Response {
	path, query, _ := strings.Cut(req.Path, "?")
	switch {
	case strings.HasPrefix(path, "/kv/"):
		return kvRoute(req.Method, strings.TrimPrefix(path, "/kv/"), req.Body())
	case path == "/kv" && req.Method == "GET":
		prefix := strings.TrimPrefix(query, "prefix=")
		keys, err := users.List(prefix, 1000)
		if err != nil {
			return fail(err)
		}
		var b strings.Builder
		for _, k := range keys {
			b.WriteString(k + "\n")
		}
		return text(200, b.String())
	case strings.HasPrefix(path, "/admin/"):
		return adminRoute(strings.TrimPrefix(path, "/admin/"), query)
	case strings.HasPrefix(path, "/hit/") && req.Method == "POST":
		page := strings.TrimPrefix(path, "/hit/")
		if err := views.Add(req.Header("x-key"), []aggregate.Amount{{Series: "total", Amount: 1}, {Series: "page:" + page, Amount: 1}}); err != nil {
			return text(502, err.Error()+"\n")
		}
		return text(200, "ok\n")
	case path == "/tree/setup" && req.Method == "POST":
		n, _ := param(query, "n")
		if err := views.Setup(int(n)); err != nil {
			return text(502, err.Error()+"\n")
		}
		return text(200, "ok\n")
	case path == "/tree/read":
		ts, err := views.Read([]string{"total", "page:a"})
		if err != nil {
			return text(502, err.Error()+"\n")
		}
		out := []string{"0", "0"}
		for i, t := range ts {
			if t != nil {
				out[i] = u(t.Count)
			}
		}
		return text(200, strings.Join(out, " ")+"\n")
	}
	return text(404, "not found\n")
}

func kvRoute(method, key string, body []byte) wasmkeep.Response {
	switch method {
	case "PUT":
		v, err := users.Put(key, body)
		if err != nil {
			return fail(err)
		}
		return text(200, u(v)+"\n")
	case "GET":
		e, err := users.Get(key)
		if err != nil {
			return fail(err)
		}
		if e == nil {
			return text(404, "no such key\n")
		}
		return text(200, string(e.Value))
	case "DELETE":
		removed, err := users.Delete(key)
		if err != nil {
			return fail(err)
		}
		if removed {
			return text(200, "1\n")
		}
		return text(200, "0\n")
	}
	return text(405, "use GET, PUT or DELETE\n")
}

func adminRoute(op, query string) wasmkeep.Response {
	lo, _ := param(query, "lo")
	at, _ := param(query, "at")
	var err error
	switch op {
	case "setup":
		n, _ := param(query, "n")
		var have uint64
		if have, err = admin.Setup(n); err == nil {
			return text(200, u(have)+"\n")
		}
	case "split":
		var o uint64
		if o, err = admin.Split(lo, at); err == nil {
			return text(200, u(o)+"\n")
		}
	case "merge":
		var o uint64
		if o, err = admin.Merge(lo, strings.Contains(query, "keep=right")); err == nil {
			return text(200, u(o)+"\n")
		}
	case "move":
		if err = admin.MoveBoundary(lo, at); err == nil {
			return text(200, "ok\n")
		}
	case "cancel":
		var any bool
		if any, err = admin.Cancel(); err == nil {
			return text(200, strconv.FormatBool(any)+"\n")
		}
	case "status":
		var s shard.Status
		if s, err = admin.Status(); err == nil {
			var b strings.Builder
			if s.Keeper.Current != nil {
				b.WriteString("busy " + u(s.Keeper.Current.Op) + "\n")
			} else {
				b.WriteString("idle " + strconv.Itoa(len(s.Shards)) + "\n")
			}
			for _, sh := range s.Shards {
				rows := "-"
				if sh.Rows != nil {
					rows = u(*sh.Rows)
				}
				b.WriteString(sh.Shard + " " + rows + "\n")
			}
			return text(200, b.String())
		}
	case "check", "repair":
		var highest *uint64
		if h, ok := param(query, "highest"); ok {
			highest = &h
		}
		var r shard.Report
		if op == "repair" && highest != nil {
			r, err = admin.Repair(*highest)
		} else {
			r, err = admin.Check(highest)
		}
		if err == nil {
			var b strings.Builder
			for _, l := range r.Lines {
				b.WriteString(l.String() + "\n")
			}
			if r.Clean() {
				b.WriteString("clean\n")
				return text(200, b.String())
			}
			b.WriteString("not clean\n")
			return text(409, b.String())
		}
	default:
		return text(404, "not found\n")
	}
	return text(502, err.Error()+"\n")
}

func main() {}

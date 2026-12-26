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
//     `POST /admin/move?lo=L&at=A`, `POST /admin/cancel?op=N`.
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
//
// The memory the host writes into the guest (`POST /heap?n=N&kb=K`): reads
// the body (every byte `i*7+3`), then N times reads a K KiB blob and a
// K/64 KiB text back from SQLite and makes a query fail; the values lifted
// by the previous call are kept and checked again after a collection.
// Answers `<calls this instance served> <heap in use>`; a value that does
// not read back answers 500.
package main

import (
	"bytes"
	"errors"
	"hash/crc32"
	"runtime"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/aggregate"
	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

var (
	users = kv.NewMap("kv", "users", wasmkeep.Actors).Route(shard.Shape(2))
	admin = shard.NewAdmin("kv", "users", wasmkeep.Caller)
	medic = shard.NewOperator("kv", "users", wasmkeep.Caller)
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
	case path == "/heap" && req.Method == "POST":
		return heap(req, query)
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
		o, _ := param(query, "op")
		if any, err = admin.Cancel(o); err == nil {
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
		var r shard.Answer
		if op == "repair" && highest != nil {
			r, err = medic.Repair(*highest, nil, nil)
		} else {
			r, err = medic.Check(highest)
		}
		if err == nil {
			var b strings.Builder
			for _, l := range r.Lines {
				b.WriteString(l.Text + "\n")
			}
			if r.Clean {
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

// What /heap lifted on its previous call, and its checksums.
var (
	heapCalls int
	kept      *wasmkeep.Rows
	keptBlob  []byte
	keptSub   []byte
	keptText  string
	keptSums  [3]uint32
)

func heap(req *wasmkeep.Request, query string) wasmkeep.Response {
	heapCalls++
	if msg := checkKept(); msg != "" {
		return text(500, msg)
	}
	for i, c := range req.Body() {
		if c != byte(i*7+3) {
			return text(500, "body differs at "+strconv.Itoa(i)+"\n")
		}
	}
	n, _ := param(query, "n")
	kb, _ := param(query, "kb")
	for it := 0; it < int(n); it++ {
		blob := make([]byte, kb*1024)
		for i := range blob {
			blob[i] = byte(i*31 + it + heapCalls)
		}
		txt := strings.Repeat(string(rune('a'+(it+heapCalls)%26)), int(kb)*16)
		rows, err := wasmkeep.Query("SELECT ?1 AS b, ?2 AS t", blob, txt)
		if err != nil {
			return text(502, err.Error()+"\n")
		}
		if !bytes.Equal(rows.Bytes(0, 0), blob) || rows.String(0, 1) != txt || rows.Columns[1] != "t" {
			return text(500, "a lifted value differs\n")
		}
		if _, err := wasmkeep.Query("SELECT * FROM missing_" + strings.Repeat("x", 1000)); err == nil ||
			!strings.Contains(err.Error(), "missing_xxx") {
			return text(500, "the failing query did not fail\n")
		}
		b := rows.Bytes(0, 0)
		kept, keptBlob, keptSub, keptText = rows, b, b[len(b)/3:len(b)/2], rows.String(0, 1)[7:]
		keptSums = [3]uint32{crc32.ChecksumIEEE(keptBlob), crc32.ChecksumIEEE(keptSub), crc32.ChecksumIEEE([]byte(keptText))}
	}
	runtime.GC()
	if msg := checkKept(); msg != "" {
		return text(500, msg)
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return text(200, strconv.Itoa(heapCalls)+" "+u(m.HeapInuse)+"\n")
}

// checkKept: the values lifted earlier still read back after the calls and
// collections since.
func checkKept() string {
	if kept == nil {
		return ""
	}
	runtime.GC()
	if crc32.ChecksumIEEE(keptBlob) != keptSums[0] || crc32.ChecksumIEEE(keptSub) != keptSums[1] ||
		crc32.ChecksumIEEE([]byte(keptText)) != keptSums[2] || crc32.ChecksumIEEE(kept.Bytes(0, 0)) != keptSums[0] {
		return "a value lifted earlier changed\n"
	}
	return ""
}

func main() {}

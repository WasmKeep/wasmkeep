// A front written with the Go SDK, for the script that every SDK's front must
// answer alike: crates/wasmkeep-server/tests/front_langs.rs says what each route is
// asked, and holds the answers. Rust has the same routes (../sdk-front).
package main

import (
	"errors"
	"fmt"
	"math/rand"
	"net/url"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/db"
	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/queue"
	"github.com/wasmkeep/wasmkeep/sdks/go/room"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
	"github.com/wasmkeep/wasmkeep/sdks/go/workflow"
)

func param(query, name, without string) string {
	for _, p := range strings.Split(query, "&") {
		if v, ok := strings.CutPrefix(p, name+"="); ok {
			return v
		}
	}
	return without
}

func decoded(s string) string {
	d, err := url.PathUnescape(s)
	if err != nil {
		return s
	}
	return d
}

func said(r wasmkeep.Response, err error) string {
	var e *call.Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return fmt.Sprintf("%d:%s", r.Status, strings.TrimRight(string(r.Body), "\n"))
}

func orError(s string, err error) string {
	if err != nil {
		return err.Error()
	}
	return s
}

// A key-value store: a version, what was put, a condition that does not hold, the keys.
func stores() (string, error) {
	store := kv.New("kv", 2, wasmkeep.Caller)
	version, err := store.Put("a", []byte("one"))
	if err != nil {
		return "", err
	}
	got, err := store.Get("a")
	if err != nil {
		return "", err
	}
	_, stale := store.CompareAndSet("a", kv.Version(version+7), []byte("two"))
	keys, err := store.List("", 10)
	return fmt.Sprintf("%d %s | %v | %d", version, got.Value, stale, len(keys)), err
}

// A database whose schema the client brings: an integer that a float does not hold, a
// blob, and a statement that fails.
func database() (string, error) {
	main := db.New("db/main", wasmkeep.Caller).
		Migrations("CREATE TABLE front (n INTEGER UNIQUE, r REAL, b BLOB)")
	const add = "INSERT INTO front VALUES (?, ?, ?)"
	n, err := main.Exec(add, int64(9007199254740993), 0.5, []byte("ab"))
	if err != nil {
		return "", err
	}
	_, again := main.Exec(add, int64(9007199254740993), 0.5, nil)
	rows, err := main.Query("SELECT CAST(n AS TEXT), r * 2, length(b) FROM front")
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d %s %g %d | %v", n, rows.String(0, 0), rows.Float(0, 1), rows.Int(0, 2), again), nil
}

// What a map's directory and its keeper say of a map that is not there.
func noMap() string {
	_, d := directory.New("directory/none", wasmkeep.Caller).Entries()
	_, a := shard.NewAdmin("kv", "none", wasmkeep.Caller).Summary()
	return fmt.Sprintf("%v | %v", d, a)
}

func queues() (string, error) {
	inbox := queue.New("queue/inbox", wasmkeep.Caller)
	id, err := inbox.Send([]byte("hello"))
	if err != nil {
		return "", err
	}
	leased, err := inbox.Lease(10, 5000)
	if err != nil {
		return "", err
	}
	first, err := inbox.Ack(leased[0])
	if err != nil {
		return "", err
	}
	again, err := inbox.Ack(leased[0])
	return fmt.Sprintf("%d %s %t %t", id, leased[0].Body, first, again), err
}

func workflows() (string, error) {
	orders := workflow.New("orders", wasmkeep.Caller)
	_, none := orders.Status("nobody")
	started, err := orders.Start("o-1", []byte("item=tea"))
	if err != nil {
		return "", err
	}
	ended, err := orders.Cancel("o-1")
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%v | %t | %s", none, started.State.IsFinished(), ended.State), nil
}

func fetched(url string) string {
	r, err := wasmkeep.Fetch(url, wasmkeep.FetchOptions{})
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("%d:%s %s", r.Status, r.Body, r.Header("x-twice"))
}

func join(query string) wasmkeep.Response {
	name := param(query, "room", "r")
	var after *room.Position
	if e, n := param(query, "e", ""), param(query, "n", ""); e != "" && n != "" {
		after = new(room.Position)
		fmt.Sscan(e+" "+n, &after.E, &after.N)
	}
	client := room.New("room/"+name, wasmkeep.Caller).WithActors(wasmkeep.Actors)
	edge, err := client.Join(param(query, "directory", "directory/bg:"+name), param(query, "c", ""), after)
	if err != nil {
		return wasmkeep.Text(503, err.Error())
	}
	return wasmkeep.HandOff(edge.Class, edge.Name, edge.Path)
}

func fetch(req *wasmkeep.Request) wasmkeep.Response {
	path, query, _ := strings.Cut(req.Path, "?")
	text := func(s string) wasmkeep.Response { return wasmkeep.Text(200, s) }
	if page, ok := room.Serve(req, room.Rooms{
		Path: "/rooms/", Origins: []string{"https://app.example"},
		// Who asks for a room of a page: `?name=`.
		Who: func(of string, _ *wasmkeep.Request) room.Access {
			switch name := param(query, "name", "-"); {
			case name == "fails":
				panic("sdk-test-secret")
			case name == "nothing":
				return room.Access{}
			case name == "-":
				return room.Access{Status: 401}
			case of == "new" && (name == "reader" || name == "ann"):
				return room.Access{Name: name, Write: name == "ann"}
			}
			return room.Access{Status: 403}
		},
		Message: func(text, name, of string) (string, bool) { return name + "@" + of + ": " + text, text != "no" },
	}); ok {
		return page
	}
	if name, ok := strings.CutPrefix(path, "/ws/"); ok {
		if !req.IsWebSocket() {
			return wasmkeep.Text(404, "no websocket")
		}
		return wasmkeep.HandOff(param(query, "class", "r"), decoded(name), param(query, "to", "/ws?from=front"))
	}
	if name, ok := strings.CutPrefix(path, "/sub/"); ok {
		if !req.IsChannel() {
			return wasmkeep.Text(404, "no channel")
		}
		if req.Header("cookie") != "session=1" {
			return wasmkeep.Text(401, "who are you")
		}
		return wasmkeep.HandOff("r", name, "/ws?from=channel")
	}
	switch path {
	case "/who":
		from, _ := req.Caller()
		who := map[wasmkeep.Origin]string{wasmkeep.FromOutside: "outside", wasmkeep.FromFront: "front", wasmkeep.FromActor: "actor"}
		return text(who[from] + " " + req.Host() + " " + req.Scheme())
	case "/self":
		a := wasmkeep.SelfAddress()
		return text(a.Tenant + "/" + a.Class + "/" + a.Name)
	case "/random":
		return text(fmt.Sprint(rand.Int63()))
	case "/env":
		of := func(name string) string {
			if v, ok := wasmkeep.Env(name); ok {
				return v
			}
			return "none"
		}
		return text(of("GREETING") + " " + of("NOT_SET"))
	case "/call":
		return text(said(wasmkeep.Call(decoded(param(query, "to", "")), wasmkeep.CallRequest{Path: param(query, "path", "/")})))
	case "/calls":
		var asked []wasmkeep.ActorCall
		for _, a := range []string{"t/one", "nowhere/x", "_front/main", "t/two"} {
			asked = append(asked, wasmkeep.ActorCall{Address: a, CallRequest: wasmkeep.CallRequest{Path: "/opened"}})
		}
		var all []string
		for _, r := range wasmkeep.CallMany(asked) {
			all = append(all, said(r.Response, r.Err))
		}
		return text(strings.Join(all, " | "))
	case "/unavailable":
		if _, err := wasmkeep.Call("nowhere/x", wasmkeep.CallRequest{Path: "/"}); err != nil {
			return wasmkeep.Unavailable(err)
		}
		return text("ran")
	case "/fetch":
		return text(fetched(param(query, "url", "")))
	case "/kv":
		return text(orError(stores()))
	case "/kv-map":
		_, err := kv.NewMap("kv", "nowhere", wasmkeep.Actors).Get("a")
		return text(fmt.Sprint(err))
	case "/db":
		return text(orError(database()))
	case "/no-map":
		return text(noMap())
	case "/queue":
		return text(orError(queues()))
	case "/workflow":
		return text(orError(workflows()))
	case "/twice":
		return text(req.Header("x-twice"))
	case "/headers":
		return wasmkeep.Bytes(200, "a/b", []byte("ok")).
			WithHeader("x-good", "1").WithHeader("bad name", "2").WithHeader("x-after", "3")
	case "/echo":
		return wasmkeep.Bytes(201, req.Header("content-type"), req.Body())
	case "/fails":
		panic("sdk-test-secret")
	// Without a look at what the request is: the node says no.
	case "/hand-off-anything":
		return wasmkeep.HandOff("r", "x", "/ws")
	case "/channels":
		return wasmkeep.AcceptChannels(req, []string{"/sub/*", "/rooms/*"}, []string{"cookie"})
	case "/disconnect":
		done, err := room.Disconnect("new", param(query, "name", ""))
		return text(orError(fmt.Sprintf("%d,%d", done.Closed, done.Moved), err))
	case "/join":
		return join(query)
	}
	return wasmkeep.Text(404, "not found")
}

func init() { wasmkeep.ServeFront(wasmkeep.Front{Fetch: fetch}) }

func main() {}

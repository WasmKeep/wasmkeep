package main

// The behaviour script's routes (/sdk/...): what every SDK must answer
// alike. crates/wasmkeep-server/tests/languages.rs holds the answers; the
// guests of the other languages have the same routes.

import (
	crypto "crypto/rand"
	"errors"
	"fmt"
	"math/rand"
	randv2 "math/rand/v2"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

// must ends the event on an error.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func run(sql string, params ...any) { must(wasmkeep.Exec(sql, params...)) }

// kind is a statement's error kind, or "ran".
func kind(_ uint64, err error) string {
	var failed *wasmkeep.SQLError
	if errors.As(err, &failed) {
		return failed.Kind
	}
	return "ran"
}

// said is "ran", or the error as "kind: message".
func said(err error) string {
	var failed *wasmkeep.SQLError
	if errors.As(err, &failed) {
		return failed.Kind + ": " + failed.Message
	}
	return "ran"
}

func keep() { run("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')") }

// flush is a flush after a write, one inside a transaction, then a write
// that no flush covers.
func flush() string {
	keep()
	flushed := said(wasmkeep.Flush())
	run("BEGIN")
	inside := said(wasmkeep.Flush())
	run("ROLLBACK")
	keep()
	return flushed + " | " + inside
}

// deleteDurable is a durable delete inside a transaction, one outside, then
// a statement.
func deleteDurable() string {
	run("BEGIN")
	inside := said(wasmkeep.DeleteSelfDurable())
	run("ROLLBACK")
	deleted := said(wasmkeep.DeleteSelfDurable())
	_, err := wasmkeep.Query("SELECT 1")
	return inside + " | " + deleted + " | " + said(err)
}

func why(err error) string {
	var failed *wasmkeep.SendError
	switch {
	case err == nil:
		return "sent"
	case errors.As(err, &failed) && failed.Kind == "unknown-connection":
		return "gone"
	}
	return failed.Kind
}

// fill sends to a client that does not read, until a send fails: /sdk/why
// says why it did.
func fill(conn uint64, _ []byte, _ bool) {
	frame := make([]byte, 65536)
	for range 4096 {
		if err := wasmkeep.SendBinary(conn, frame); err != nil {
			run("INSERT OR REPLACE INTO t VALUES ('why', ?)", why(err))
			return
		}
	}
}

func values() string {
	text := "déjà vu, plus long que vingt-trois octets"
	r := must(wasmkeep.Query("SELECT ?, ?, ?, ?, ?", nil, int64(-9007199254740993), 1.5, text, []byte{0, 255, 7}))
	blob := r.Bytes(0, 4)
	return fmt.Sprintf("%d %d %t %d %g %s %d:%d", r.Len(), len(r.Columns), r.IsNull(0, 0), r.Int(0, 1), r.Float(0, 2),
		r.String(0, 3), len(blob), blob[1])
}

func tx() string {
	count := "SELECT count(*) FROM t WHERE k = 'tx'"
	run("BEGIN")
	run("INSERT INTO t VALUES ('tx', 1)")
	run("ROLLBACK")
	rolledBack := must(wasmkeep.QueryInt(count))
	run("BEGIN")
	run("INSERT INTO t VALUES ('tx', 1)")
	inside := kind(wasmkeep.ExecDurable("INSERT INTO t VALUES ('tx2', 1)"))
	must(wasmkeep.ExecDurable("COMMIT"))
	return fmt.Sprintf("%d %s %d", rolledBack, inside, must(wasmkeep.QueryInt(count)))
}

func intText(sql string) string {
	n, err := wasmkeep.QueryInt(sql)
	if err != nil {
		return "error"
	}
	return strconv.FormatInt(n, 10)
}

func manyCalls() string {
	var calls []wasmkeep.ActorCall
	for _, a := range []string{"counter/other", "nowhere/x", "counter/a"} {
		calls = append(calls, wasmkeep.ActorCall{Address: a, CallRequest: wasmkeep.CallRequest{Path: "/sdk/twice"}})
	}
	var said []string
	for _, r := range wasmkeep.CallMany(calls) {
		var failed *call.Error
		if errors.As(r.Err, &failed) {
			said = append(said, failed.Kind)
		} else {
			said = append(said, strconv.Itoa(int(r.Response.Status)))
		}
	}
	return strings.Join(said, " ")
}

func ttl() string {
	store := kv.New("kv", 1, wasmkeep.Caller)
	value := func(key string) string {
		if e := must(store.Get(key)); e != nil {
			return string(e.Value)
		}
		return "none"
	}
	must(store.PutWith("at-once", []byte("v"), kv.PutOptions{TTLMs: kv.TTL(0)}))
	must(store.Put("kept", []byte("v")))
	return value("at-once") + " " + value("kept")
}

func texts() string {
	store := kv.New("kv", 1, wasmkeep.Caller)
	must(store.Put("taken", []byte("v")))
	_, taken := store.CompareAndSet("taken", kv.Absent(), []byte("w"))
	_, long := store.Get(strings.Repeat("k", 1025))
	_, nowhere := kv.New("nowhere", 1, wasmkeep.Caller).Get("k")
	return taken.Error() + " | " + long.Error() + " | " + nowhere.Error()
}

// first is the header x-twice of this request, of an actor's answer and of
// a server's: each has it twice.
func first(req *wasmkeep.Request, url string) string {
	called := must(wasmkeep.Call("counter/other", wasmkeep.CallRequest{Path: "/sdk/twice"}))
	got := must(wasmkeep.Fetch(url, wasmkeep.FetchOptions{}))
	answer := wasmkeep.Request{Headers: called.Headers}
	return req.Header("x-twice") + " " + answer.Header("x-twice") + " " + got.Header("x-twice")
}

func zero(url string) string {
	got, err := wasmkeep.Fetch(url, wasmkeep.FetchOptions{Timeout: 0, Limit: 0})
	if err != nil {
		return "error: " + err.Error()
	}
	return fmt.Sprintf("%d:%s", got.Status, got.Body)
}

func many() string {
	kilobyte := make([]byte, 1000)
	sum := int64(0)
	for range 2000 {
		sum += must(wasmkeep.QueryInt("SELECT length(?)", kilobyte))
	}
	return strconv.FormatInt(sum, 10)
}

// script answers route (the path after /sdk/); url is the query's.
func script(req *wasmkeep.Request, route, url string) wasmkeep.Response {
	ok := func(body string) wasmkeep.Response { return wasmkeep.Text(200, body) }
	count := func(sql string) string { return strconv.FormatInt(must(wasmkeep.QueryInt(sql)), 10) }
	switch route {
	case "values":
		return ok(values())
	case "syntax":
		return ok(kind(wasmkeep.Exec("NOT SQL")))
	case "durable":
		n := must(wasmkeep.ExecDurable("INSERT INTO t VALUES ('durable', ?)", 1))
		if _, err := wasmkeep.ExecDurable("BEGIN"); err != nil {
			return ok(fmt.Sprint(n, " refused"))
		}
		return ok(fmt.Sprint(n, " began"))
	case "tx":
		return ok(tx())
	case "int":
		return ok(intText("SELECT 7") + " " + intText("NOT SQL") + " " + intText("SELECT 1 WHERE 0"))
	case "keep":
		keep()
		return ok(count("SELECT count(*) FROM t WHERE v = 'kept'"))
	case "delete":
		wasmkeep.DeleteSelf()
		return ok("deleted")
	case "flush":
		return ok(flush())
	case "delete-durable":
		return ok(deleteDurable())
	case "who":
		a := wasmkeep.SelfAddress()
		return ok(a.Tenant + "/" + a.Class + "/" + a.Name)
	// What the language draws from, one a word: another instance draws others.
	case "random":
		return ok(fmt.Sprint(rand.Int63(), " ", randv2.Uint64(), " ", crypto.Text()))
	case "env":
		if v, set := wasmkeep.Env("NOT_SET"); set {
			return ok(v)
		}
		return ok("none")
	case "many":
		return ok(many())
	case "alarm":
		wasmkeep.SetAlarm(wasmkeep.NowMs() + 50)
		_, set := wasmkeep.GetAlarm()
		return ok(strconv.FormatBool(set))
	case "fired":
		return ok(count("SELECT count(*) FROM t WHERE k = 'fired'"))
	case "fails":
		run("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)")
	case "many-calls":
		return ok(manyCalls())
	case "ttl":
		return ok(ttl())
	case "texts":
		return ok(texts())
	case "gone":
		return ok(why(wasmkeep.Send(999999, "x")))
	case "why":
		r := must(wasmkeep.Query("SELECT v FROM t WHERE k = 'why'"))
		if r.Len() == 0 {
			return ok("nothing")
		}
		return ok(r.String(0, 0))
	case "caller":
		from, a := req.Caller()
		who := map[wasmkeep.Origin]string{wasmkeep.FromOutside: "outside", wasmkeep.FromFront: "front"}[from]
		if from == wasmkeep.FromActor {
			who = "actor " + a.Tenant + "/" + a.Class + "/" + a.Name
		}
		return ok(who + " " + req.Host() + " " + req.Scheme())
	case "called":
		// What another actor reads of this one, which gives itself out as the front.
		forged := [][2]string{{"x-wasmkeep-caller", "default/_front/main"}}
		r := must(wasmkeep.Call("counter/other", wasmkeep.CallRequest{Path: "/sdk/caller", Headers: forged}))
		return ok(string(r.Body))
	case "unavailable":
		_, err := wasmkeep.Call("nowhere/x", wasmkeep.CallRequest{})
		return wasmkeep.Unavailable(err)
	case "zero":
		return ok(zero(url))
	case "first":
		return ok(first(req, url))
	case "twice":
		return ok("ok").WithHeader("x-twice", "one").WithHeader("x-twice", "two")
	case "type":
		return ok("ok").WithHeader("content-type", "a/b")
	case "bad-header":
		return ok("ok").WithHeader("x-good", "1").WithHeader("bad name", "2").
			WithHeader("x-bad", "a\nb").WithHeader("x-after", "3")
	case "echo":
		return wasmkeep.Bytes(201, req.Header("content-type"), req.Body()).WithHeader("x-method", req.Method)
	}
	return wasmkeep.Text(404, "no such route\n")
}

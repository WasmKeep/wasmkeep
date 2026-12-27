// A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the Go
// SDK's Fetch behind the same route as the Rust test-actor's.
//
// GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout
// and a 4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0.
// It answers `STATUS:BODY`, or `error: ...`.
//
// GET /fetch-all?u=I&u=... (each I percent-encoded `N URL`) sends those
// requests, GETs or POSTs of N bytes, with FetchAll, and answers one line
// each, as /fetch words it; with seq=1, one Fetch after the other instead.
//
// /sdk/... is the behaviour script of every SDK (script.go).
//
// GET /alarm-set?in=MS sets the alarm MS milliseconds from now,
// GET /alarm-clear clears it, and GET /alarm-state answers
// `fired=N pending=yes|no`: N counts the Alarm hook's runs, which it
// records in SQLite.
package main

import (
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

func init() {
	wasmkeep.Serve(wasmkeep.Actor{
		Init: func() error {
			run("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)")
			_, err := wasmkeep.Exec("CREATE TABLE IF NOT EXISTS fired (at INTEGER NOT NULL)")
			return err
		},
		Fetch: fetch,
		Alarm: func() error {
			run("INSERT OR REPLACE INTO t VALUES ('fired', 1)")
			_, err := wasmkeep.Exec("INSERT INTO fired (at) VALUES (?)", wasmkeep.NowMs())
			return err
		},
		Message: fill,
	})
}

func stream(url string) string {
	r, err := wasmkeep.Open(url, wasmkeep.FetchOptions{Timeout: 350 * time.Millisecond, Limit: 4096})
	if err == nil {
		defer r.Close()
		if strings.HasSuffix(url, "/events") {
			text := fmt.Sprintf("%d:", r.Status)
			for _, h := range r.Headers {
				if h[0] == "x-test" {
					text += h[1] + ":"
				}
			}
			for {
				batch, e := r.Events()
				if e == io.EOF {
					return text
				}
				if e != nil {
					err = e
					break
				}
				for _, event := range batch {
					text += fmt.Sprintf("%s|%s|%s|%d;", event.Event, event.Data, event.ID, *event.Retry)
				}
			}
		} else {
			n := 0
			for {
				b, e := r.Read()
				if e == io.EOF {
					return strconv.Itoa(n)
				}
				if e != nil {
					err = e
					break
				}
				n += len(b)
			}
		}
	}
	f := err.(*wasmkeep.StreamError)
	return fmt.Sprintf("%s %s %d", f.Kind, f.Sent, f.BytesRead)
}

func fetch(req *wasmkeep.Request) wasmkeep.Response {
	path, query, _ := strings.Cut(req.Path, "?")
	if path == "/stream" {
		q, _ := url.ParseQuery(query)
		return wasmkeep.Text(200, stream(q.Get("url")))
	}
	if route, ok := strings.CutPrefix(path, "/sdk/"); ok {
		return script(req, route, strings.TrimPrefix(query, "url="))
	}
	if route, ok := strings.CutPrefix(path, "/db/"); ok {
		return dbAnswer(req.Method, route, req.Text())
	}
	if question, ok := strings.CutPrefix(path, "/pg/"); ok {
		return wasmkeep.Text(200, pgAnswer(question, query))
	}
	if question, ok := strings.CutPrefix(path, "/mysql/"); ok {
		return wasmkeep.Text(200, mysqlAnswer(question, query))
	}
	if question, ok := strings.CutPrefix(path, "/redis/"); ok {
		return wasmkeep.Text(200, redisAnswer(question, query))
	}
	if question, ok := strings.CutPrefix(path, "/s3/"); ok {
		return wasmkeep.Text(200, bucketAnswer(question))
	}
	if question, ok := strings.CutPrefix(path, "/nats/"); ok {
		return wasmkeep.Text(200, natsAnswer(question, query))
	}
	if question, ok := strings.CutPrefix(path, "/room/"); ok {
		return wasmkeep.Text(200, roomAnswer(question, query))
	}
	if r, ok := files(req, path, query); ok {
		return r
	}
	if req.Method == "GET" && path == "/fetch-all" {
		return fetchAll(query)
	}
	if req.Method == "GET" && strings.HasPrefix(path, "/alarm-") {
		return alarm(path, query)
	}
	if req.Method != "GET" || path != "/fetch" {
		return wasmkeep.Text(404, "GET /fetch?url=...\n")
	}
	q, err := url.ParseQuery(query)
	if err != nil {
		return wasmkeep.Text(400, err.Error()+"\n")
	}
	send, _ := strconv.Atoi(q.Get("send"))
	opts := wasmkeep.FetchOptions{Timeout: 5 * time.Second, Limit: 4096}
	if send > 0 {
		opts.Method = "POST"
		opts.Body = []byte(strings.Repeat("x", send))
	}
	r, err := wasmkeep.Fetch(q.Get("url"), opts)
	if q.Has("outcome") {
		if err != nil {
			e := err.(*wasmkeep.FetchError)
			return wasmkeep.Text(200, e.Kind+" "+e.Sent)
		}
		if r.Truncated {
			return wasmkeep.Text(200, "cut")
		}
		return wasmkeep.Text(200, "whole")
	}
	if err != nil {
		return wasmkeep.Text(200, "error: "+err.Error())
	}
	return wasmkeep.Text(200, strconv.Itoa(int(r.Status))+":"+string(r.Body))
}

func fetchAll(query string) wasmkeep.Response {
	q, err := url.ParseQuery(query)
	if err != nil {
		return wasmkeep.Text(400, err.Error()+"\n")
	}
	var batch []wasmkeep.FetchRequest
	for _, item := range q["u"] {
		n, u, _ := strings.Cut(item, " ")
		send, _ := strconv.Atoi(n)
		r := wasmkeep.FetchRequest{URL: u, Options: wasmkeep.FetchOptions{Timeout: 5 * time.Second, Limit: 4096}}
		if send > 0 {
			r.Options.Method = "POST"
			r.Options.Body = []byte(strings.Repeat("x", send))
		}
		batch = append(batch, r)
	}
	var results []wasmkeep.FetchResult
	switch {
	case q.Get("seq") != "":
		for _, r := range batch {
			f, err := wasmkeep.Fetch(r.URL, r.Options)
			results = append(results, wasmkeep.FetchResult{Fetched: f, Err: err})
		}
	default:
		results = wasmkeep.FetchAll(batch)
	}
	var out strings.Builder
	for _, r := range results {
		if r.Err != nil {
			out.WriteString("error: " + r.Err.Error() + "\n")
		} else {
			out.WriteString(strconv.Itoa(int(r.Fetched.Status)) + ":" + string(r.Fetched.Body) + "\n")
		}
	}
	return wasmkeep.Text(200, out.String())
}

func alarm(path, query string) wasmkeep.Response {
	switch path {
	case "/alarm-set":
		q, _ := url.ParseQuery(query)
		in, _ := strconv.ParseInt(q.Get("in"), 10, 64)
		wasmkeep.SetAlarm(wasmkeep.NowMs() + in)
		return wasmkeep.Text(200, "set")
	case "/alarm-clear":
		wasmkeep.ClearAlarm()
		return wasmkeep.Text(200, "cleared")
	case "/alarm-state":
		n, err := wasmkeep.QueryInt("SELECT count(*) FROM fired")
		if err != nil {
			return wasmkeep.Text(500, err.Error())
		}
		pending := "no"
		if _, ok := wasmkeep.GetAlarm(); ok {
			pending = "yes"
		}
		return wasmkeep.Text(200, "fired="+strconv.FormatInt(n, 10)+" pending="+pending)
	}
	return wasmkeep.Text(404, "no such alarm route\n")
}

func main() {}

// Package testkit tests an app whose node dies, at the moment of a write that no request
// from outside can choose. It is for `go test` on this machine, not for a component.
//
//	func TestAnOrderSentAgainIsKeptOnce(t *testing.T) {
//		app := testkit.Start(t, "wasmkeep.toml")
//		order := testkit.Request{Method: "POST", Path: "/actor/orders/main", Body: "tea",
//			Header: map[string]string{"idempotency-key": "k1"}}
//		app.NodeDies(testkit.AfterSave, "orders/main") // at its next durable write, once
//		if _, err := app.Send(order); err == nil {     // no answer: it may have happened
//			t.Fatal("an answer")
//		}
//		app.SendUntilAnswered(order) // on a new node, with an empty disk
//		all := app.SendUntilAnswered(testkit.Request{Path: "/actor/orders/main"}).Text()
//		if all != "tea\n" {
//			t.Fatal(all)
//		}
//	}
//
//	func TestAnOrderIsKeptOnceWhereverTheNodeDies(t *testing.T) {
//		testkit.EveryDeath(t, "wasmkeep.toml", func(t testing.TB, app *testkit.App) {
//			app.SendUntilAnswered(order)
//			all := app.SendUntilAnswered(testkit.Request{Path: "/actor/orders/main"}).Text()
//			if all != "tea\n" {
//				t.Fatal(all)
//			}
//		})
//	}
//
// It builds the project and runs it on a real node, with a bucket in memory, and needs the
// `wasmkeep` command of this version: on PATH, or named by WASMKEEP_BIN. The app's language
// does not matter. What it does not promise: docs/build/testing.md.
package testkit

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// form is that of the lines which `wasmkeep test-kit` speaks.
const form = 1

const misfit = "this SDK and the wasmkeep command do not fit each other: use the same version"

// Moment is when the node dies, at a durable write of an actor.
type Moment string

const (
	// BeforeSave: the write is not in the bucket yet, and nothing of it is left.
	BeforeSave Moment = "before-save"
	// AfterSave: the write is in the bucket, and nobody hears of it.
	AfterSave Moment = "after-save"
)

// Option is what a test gives its project.
type Option func(*options)

type options struct{ values, serve []string }

// Value is read by the front and every class with wasmkeep.Env: over `.env.local`, which
// reaches them as with `wasmkeep dev`. What the project `requires` needs one.
func Value(name, value string) Option {
	return func(o *options) { o.values = append(o.values, "--value="+name+"="+value) }
}

// Serve has flags of `wasmkeep serve` for the node, such as "--allow-outbound", "127.0.0.1"
// for a server of the test's own.
func Serve(flags ...string) Option {
	return func(o *options) { o.serve = append(o.serve, flags...) }
}

// App is an app of a wasmkeep.toml on a node of its own.
type App struct {
	// URL is where the app answers, the same through every death. A request that comes
	// while a node is dead waits for the next one.
	URL string

	t      testing.TB
	kit    *exec.Cmd
	in     io.WriteCloser
	out    *bufio.Reader
	asking sync.Mutex
	client http.Client
}

type said struct {
	Ready *struct {
		URL  string `json:"url"`
		Form int    `json:"form"`
	} `json:"ready"`
	OK struct {
		Case   *struct{ Number int } `json:"case"`
		Deaths json.RawMessage       `json:"deaths"`
		Armed  *struct{ Actor string }
		Failed string `json:"failed"`
		Says   string `json:"says"`
	} `json:"ok"`
	Error *string `json:"error"`
}

// Start builds the project (a wasmkeep.toml, or its directory) and starts it. It ends with
// the test, which fails if a death that it asked for has not come: it would have tested
// nothing.
func Start(t testing.TB, project string, given ...Option) *App {
	t.Helper()
	a := start(t, project, given)
	t.Cleanup(func() {
		status, err := a.ask(map[string]any{"do": "status"})
		a.end()
		switch {
		case t.Failed():
		case err != nil:
			t.Error(err)
		case status.OK.Armed != nil:
			t.Errorf("the node was to die at a write of %s, and that actor saved nothing since", status.OK.Armed.Actor)
		}
	})
	return a
}

func start(t testing.TB, project string, given []Option) *App {
	t.Helper()
	var o options
	for _, option := range given {
		option(&o)
	}
	program := os.Getenv("WASMKEEP_BIN")
	if program == "" {
		program = "wasmkeep"
	}
	args := append([]string{"test-kit", "--project", project}, o.values...)
	kit := exec.Command(program, append(append(args, "--"), o.serve...)...)
	kit.Stderr = os.Stderr
	in, err := kit.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := kit.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := kit.Start(); err != nil {
		t.Fatalf("the test kit needs the wasmkeep command, on PATH or named by WASMKEEP_BIN (here %s): %v", program, err)
	}
	a := &App{t: t, kit: kit, in: in, out: bufio.NewReader(out)}
	a.client = http.Client{Timeout: time.Minute, Transport: &http.Transport{DisableKeepAlives: true}}
	first, err := a.line()
	if err != nil {
		a.end()
		t.Fatal(err)
	}
	if first.Ready == nil || first.Ready.Form != form {
		a.end()
		t.Fatal(misfit)
	}
	a.URL = first.Ready.URL
	return a
}

func (a *App) line() (said, error) {
	var s said
	line, err := a.out.ReadBytes('\n')
	if err != nil {
		return s, fmt.Errorf("the test kit ended: its log is above")
	}
	if err := json.Unmarshal(line, &s); err != nil {
		return s, err
	}
	if s.Error != nil {
		return s, fmt.Errorf("%s", *s.Error)
	}
	return s, nil
}

func (a *App) ask(asked map[string]any) (said, error) {
	a.asking.Lock()
	defer a.asking.Unlock()
	line, err := json.Marshal(asked)
	if err != nil {
		return said{}, err
	}
	// One that ended says so in its next line.
	_, _ = a.in.Write(append(line, '\n'))
	return a.line()
}

func (a *App) told(asked map[string]any) said {
	a.t.Helper()
	s, err := a.ask(asked)
	if err != nil {
		a.t.Fatal(err)
	}
	return s
}

// end closes the kit's input: that ends it, and its node.
func (a *App) end() {
	_ = a.in.Close()
	_ = a.kit.Wait()
}

// NodeDies kills the node at the next durable write of actor ("orders/main"), once. The next
// one starts by itself, with an empty disk: what it has is what the bucket has.
func (a *App) NodeDies(at Moment, actor string) {
	a.t.Helper()
	a.told(map[string]any{"do": "die", "at": at, "actor": actor})
}

// NodeDiesNow kills the node, and returns when the next one is there.
func (a *App) NodeDiesNow() {
	a.t.Helper()
	a.told(map[string]any{"do": "die", "at": "now"})
}

// Deaths is how many nodes have died.
func (a *App) Deaths() int {
	a.t.Helper()
	var all []json.RawMessage
	if err := json.Unmarshal(a.told(map[string]any{"do": "status"}).OK.Deaths, &all); err != nil {
		a.t.Fatal(err)
	}
	return len(all)
}

// Request is one to the app: its front, or `/actor/CLASS/NAME`. Without a Method it is a GET.
type Request struct {
	Method, Path string
	Header       map[string]string
	Body         string
}

// Response is the app's answer.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// Text is the body as text.
func (r Response) Text() string { return string(r.Body) }

// Send sends it once. An error is no answer: the node died, or a minute went by, and what
// was asked for may have happened.
func (a *App) Send(r Request) (Response, error) {
	a.t.Helper()
	request, err := http.NewRequest(r.Method, a.URL+r.Path, strings.NewReader(r.Body))
	if err != nil {
		a.t.Fatal(err)
	}
	for name, value := range r.Header {
		request.Header.Set(name, value)
	}
	answer, err := a.client.Do(request)
	if err != nil {
		return Response{}, err
	}
	defer answer.Body.Close()
	body, err := io.ReadAll(answer.Body)
	if err != nil {
		return Response{}, err
	}
	return Response{answer.StatusCode, answer.Header, body}, nil
}

// SendUntilAnswered sends it until an answer comes, a minute at most: as a client does that
// may send the same again.
func (a *App) SendUntilAnswered(r Request) Response {
	a.t.Helper()
	end := time.Now().Add(time.Minute)
	for {
		answer, err := a.Send(r)
		if err == nil {
			return answer
		}
		if time.Now().After(end) {
			a.t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Get is Send of a GET: once.
func (a *App) Get(path string) (Response, error) {
	a.t.Helper()
	return a.Send(Request{Path: path})
}

// run is the t of one run of EveryDeath: its failure is told once it is known what it means.
type run struct {
	testing.TB
	mu     sync.Mutex
	failed bool
	said   []string
}

func (r *run) say(text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.said = append(r.said, strings.TrimSuffix(text, "\n"))
}

func (r *run) Fail()                     { r.mu.Lock(); r.failed = true; r.mu.Unlock() }
func (r *run) Failed() bool              { r.mu.Lock(); defer r.mu.Unlock(); return r.failed }
func (r *run) FailNow()                  { r.Fail(); runtime.Goexit() }
func (r *run) Log(args ...any)           { r.say(fmt.Sprintln(args...)) }
func (r *run) Logf(f string, a ...any)   { r.say(fmt.Sprintf(f, a...)) }
func (r *run) Error(args ...any)         { r.Log(args...); r.Fail() }
func (r *run) Errorf(f string, a ...any) { r.Logf(f, a...); r.Fail() }
func (r *run) Fatal(args ...any)         { r.Log(args...); r.FailNow() }
func (r *run) Fatalf(f string, a ...any) { r.Logf(f, a...); r.FailNow() }

// EveryDeath runs test twice without a death, and then once for each death that can come:
// before each write that the app saved in the first run, and after it. Each run has the app
// as it was deployed. Allow some 3 s for each.
//
// Write the test as its clients behave: one that has no answer sends the same again. Have it
// save the same each time: no random number of requests, no alarm that may come or not. And
// use the t that it is given.
//
// It fails with what test said and where the node died; and if the app does not save the same
// in each run, or nothing. If the machine stood still, or was too busy, meanwhile, the run is
// made again; the third time it says so, and nothing of the app.
func EveryDeath(t testing.TB, project string, test func(t testing.TB, app *App), given ...Option) {
	t.Helper()
	a := start(t, project, given)
	defer a.end()
	s := a.told(map[string]any{"do": "case"})
	for s.OK.Case != nil {
		one := &run{TB: t}
		a.t = one
		done := make(chan any)
		go func() {
			defer func() { done <- recover() }()
			test(one, a)
		}()
		if panicked := <-done; panicked != nil {
			one.Errorf("panic: %v", panicked)
		}
		a.t = t
		s = a.told(map[string]any{"do": "case", "failed": one.Failed()})
		if s.OK.Says != "" {
			t.Fatal(s.OK.Says)
		}
		if one.Failed() && s.OK.Failed != "" {
			t.Fatalf("test kit: %s\n%s", s.OK.Failed, strings.Join(one.said, "\n"))
		}
		// It is made again, or the kit has no word for it.
		if one.Failed() && s.OK.Case == nil {
			t.Fatal(misfit)
		}
	}
	var deaths *int
	if err := json.Unmarshal(s.OK.Deaths, &deaths); err != nil || deaths == nil {
		t.Fatal(misfit)
	}
	if *deaths == 0 {
		t.Fatal("the app saved nothing in this test, so no node died")
	}
}

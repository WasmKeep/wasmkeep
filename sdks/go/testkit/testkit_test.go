package testkit

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// What every SDK's kit is asked on examples/orders, with one list of what comes of it
// (sdks/test-kit-story.txt).

const (
	project = "../../../examples/orders"
	orders  = "/actor/orders/main"
)

var (
	tea   = Request{Method: "POST", Path: orders, Body: "tea", Header: map[string]string{"idempotency-key": "k1"}}
	noKey = Request{Method: "POST", Path: orders, Body: "tea"}
)

func real(t *testing.T) {
	if os.Getenv("WASMKEEP_BIN") == "" {
		t.Skip("WASMKEEP_BIN names no wasmkeep")
	}
}

// told is what came, line by line.
type told []string

// note takes one line; the same again is noted once.
func (l *told) note(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	if n := len(*l); n == 0 || (*l)[n-1] != line {
		*l = append(*l, line)
	}
}

func (l *told) is(t *testing.T, name string) {
	t.Helper()
	file, err := os.ReadFile("../../test-kit-story.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, part, found := strings.Cut(string(file), "\n["+name+"]\n")
	part, _, _ = strings.Cut(part, "\n\n")
	if came := strings.Join(*l, "\n"); !found || came != strings.TrimSpace(part) {
		t.Errorf("%s: it came to\n%s\nnot to\n%s", name, came, part)
	}
	*l = nil
}

// failing is the t of a test that has to fail: what it says, and its cleanups by hand.
type failing struct {
	run
	cleanups []func()
}

func (f *failing) Helper()           {}
func (f *failing) Cleanup(do func()) { f.cleanups = append(f.cleanups, do) }

// fails is what test said as it failed.
func fails(t *testing.T, test func(t testing.TB)) string {
	t.Helper()
	f := &failing{run: run{TB: t}}
	done := make(chan bool)
	go func() {
		defer func() { done <- true }()
		defer func() {
			for _, do := range f.cleanups {
				do()
			}
		}()
		test(f)
	}()
	<-done
	if !f.failed {
		t.Error("it did not fail")
	}
	return strings.Join(f.said, "\n")
}

func before(text, end string) string {
	text, _, _ = strings.Cut(text, end)
	return text
}

func listed(app *App) string {
	return strings.ReplaceAll(strings.TrimSpace(app.SendUntilAnswered(Request{Path: orders}).Text()), "\n", ",")
}

func answered(app *App, r Request) string {
	if _, err := app.Send(r); err != nil {
		return "no answer"
	}
	return "an answer"
}

func TestWithoutTheCommand(t *testing.T) {
	t.Setenv("WASMKEEP_BIN", "/nowhere/wasmkeep")
	var l told
	l.note("fails: %s", before(fails(t, func(t testing.TB) { Start(t, project) }), " (here"))
	l.is(t, "without the command")
}

func TestAnOrderSentAgain(t *testing.T) {
	real(t)
	var l told
	app := Start(t, project)
	app.NodeDies(AfterSave, "orders/main")
	l.note("after-save: %s", answered(app, tea))
	l.note("orders: %s", listed(app))
	again, err := app.Send(tea)
	if err != nil {
		t.Fatal(err)
	}
	l.note("sent again: %d", again.Status)
	l.note("orders: %s", listed(app))
	app.NodeDies(BeforeSave, "orders/main")
	l.note("before-save: %s", answered(app, Request{Method: "POST", Path: orders, Body: "milk"}))
	l.note("orders: %s", listed(app))
	app.NodeDiesNow()
	l.note("deaths: %d", app.Deaths())
	l.is(t, "an order sent again")
}

func TestADeathThatDoesNotCome(t *testing.T) {
	real(t)
	var l told
	refused := fails(t, func(t testing.TB) { Start(t, project).NodeDies(AfterSave, "x/y") })
	l.note("refused: %s", before(refused, " in "))
	l.note("fails: %s", fails(t, func(t testing.TB) {
		app := Start(t, project, Value("A", "x=y"), Serve("--no-alarms"))
		app.NodeDies(AfterSave, "orders/other")
		l.note("sent: %d", app.SendUntilAnswered(noKey).Status)
	}))
	l.is(t, "a death that does not come")
}

// oneOrder is a test of every death that notes what each run came to.
func oneOrder(l *told, order Request) func(testing.TB, *App) {
	died := 0
	return func(t testing.TB, app *App) {
		app.SendUntilAnswered(order)
		all, now, death := listed(app), app.Deaths(), "no"
		if now > died {
			death = "a"
		}
		died = now
		l.note("%s death: %s", death, all)
		if all != "tea" {
			t.Fatal("not one tea")
		}
	}
}

func TestEveryDeath(t *testing.T) {
	real(t)
	var l told
	EveryDeath(t, project, oneOrder(&l, tea))
	l.note("passes")
	l.is(t, "every death, with a key")

	said := fails(t, func(t testing.TB) { EveryDeath(t, project, oneOrder(&l, noKey)) })
	l.note("fails")
	l.is(t, "every death, without a key")
	where, own, _ := strings.Cut(said, "\n")
	l.note("%s", strings.TrimPrefix(where, "test kit: "))
	l.is(t, "where it was")
	if own != "not one tea" {
		t.Errorf("%q", own)
	}
	said = fails(t, func(t testing.TB) {
		EveryDeath(t, project, func(testing.TB, *App) { panic("oh") })
	})
	if !strings.Contains(said, "panic: oh") {
		t.Errorf("%q", said)
	}
}

func TestEveryDeathOfATestThatProvesNothing(t *testing.T) {
	real(t)
	var l told
	l.note("fails: %s", fails(t, func(t testing.TB) { EveryDeath(t, project, func(testing.TB, *App) {}) }))
	l.is(t, "every death, nothing saved")
	runs := 0
	l.note("fails: %s", fails(t, func(t testing.TB) {
		EveryDeath(t, project, func(t testing.TB, app *App) {
			runs++
			for range runs {
				app.SendUntilAnswered(noKey)
			}
		})
	}))
	l.is(t, "every death, otherwise each time")
}

func fake(t *testing.T) {
	path, err := filepath.Abs("../../test-kit-fake.py")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WASMKEEP_BIN", path)
}

func TestAnAnswerThatDoesNotComeWhole(t *testing.T) {
	fake(t)
	var l told
	app := Start(t, "plain", Value("A", "x=y"))
	for _, path := range []string{"refused", "cut"} {
		once := "no answer"
		if r, err := app.Get("/" + path); err == nil {
			once = r.Text()
		}
		l.note("%s, once: %s", path, once)
		l.note("%s, until answered: %s", path, strings.TrimSpace(app.SendUntilAnswered(Request{Path: "/" + path}).Text()))
	}
	echo, err := app.Send(Request{Method: "POST", Path: "/echo", Body: "\x00\xffA"})
	if err != nil {
		t.Fatal(err)
	}
	l.note("echo: %x", echo.Body)
	l.note("deaths: %d", app.Deaths())
	l.is(t, "an answer that does not come whole (plain)")
}

func TestATestThatWouldPass(t *testing.T) {
	fake(t)
	var l told
	l.note("fails: %s", fails(t, func(t testing.TB) { Start(t, "plain").NodeDies(AfterSave, "orders/main") }))
	l.is(t, "a forgotten last step (plain)")
	l.note("fails: %s", fails(t, func(t testing.TB) { Start(t, "gone") }))
	l.is(t, "a kit that cannot be asked (gone)")
	l.note("fails: %s", fails(t, func(t testing.TB) { EveryDeath(t, "no-count", func(testing.TB, *App) {}) }))
	l.is(t, "every death, without a count (no-count)")
	l.note("fails: %s", fails(t, func(t testing.TB) {
		EveryDeath(t, "plain", func(t testing.TB, _ *App) { t.Fatal("the test") })
	}))
	l.is(t, "every death, no word on a failure (plain)")
}

package testkit

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// The story that every SDK's kit is asked, on examples/orders: the Rust one is its tests.

const project = "../../../examples/orders"

var (
	order  = Request{Method: "POST", Path: "/actor/orders/main", Body: "tea", Header: map[string]string{"idempotency-key": "k1"}}
	noKey  = Request{Method: "POST", Path: "/actor/orders/main", Body: "tea"}
	orders = "/actor/orders/main"
)

func real(t *testing.T) {
	if os.Getenv("WASMKEEP_BIN") == "" {
		t.Skip("WASMKEEP_BIN names no wasmkeep")
	}
}

// failing is the t of a test that has to fail: what it says, and its cleanups by hand.
type failing struct {
	run
	cleanups []func()
}

func (f *failing) Helper()           {}
func (f *failing) Cleanup(do func()) { f.cleanups = append(f.cleanups, do) }

func fails(t *testing.T, want string, test func(t testing.TB)) {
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
	if said := strings.Join(f.said, "\n"); !f.failed || !strings.Contains(said, want) {
		t.Errorf("failed: %t, said %q, not %q", f.failed, said, want)
	}
}

func kept(t testing.TB, app *App) {
	if all := app.Get(orders).Text(); all != "tea\n" {
		t.Fatalf("%q", all)
	}
}

func TestWithoutTheCommand(t *testing.T) {
	t.Setenv("WASMKEEP_BIN", "/nowhere/wasmkeep")
	fails(t, "needs the wasmkeep command", func(t testing.TB) { Start(t, project) })
}

func TestAnOrderSentAgainIsKeptOnce(t *testing.T) {
	real(t)
	app := Start(t, project)
	app.NodeDies(AfterSave, "orders/main")
	if r, err := app.Send(order); err == nil {
		t.Fatal(r)
	}
	kept(t, app)
	if r := app.SendUntilAnswered(order); r.Status != 200 {
		t.Fatal(r)
	}
	kept(t, app)
	app.NodeDies(BeforeSave, "orders/main")
	if r, err := app.Send(Request{Method: "POST", Path: orders, Body: "milk"}); err == nil {
		t.Fatal(r)
	}
	kept(t, app)
	app.NodeDiesNow()
	if n := app.Deaths(); n != 3 {
		t.Fatal(n)
	}
}

func TestADeathThatDoesNotComeFailsTheTest(t *testing.T) {
	real(t)
	fails(t, "no class x", func(t testing.TB) { Start(t, project).NodeDies(AfterSave, "x/y") })
	fails(t, "was to die at a write of orders/other", func(t testing.TB) {
		app := Start(t, project, Value("A", "x=y"), Serve("--no-alarms"))
		app.NodeDies(AfterSave, "orders/other")
		app.SendUntilAnswered(noKey)
	})
}

func TestAnOrderIsKeptOnceWhereverTheNodeDies(t *testing.T) {
	real(t)
	EveryDeath(t, project, func(t testing.TB, app *App) {
		app.SendUntilAnswered(order)
		kept(t, app)
	})
	// Without its key, one of the deaths leaves two.
	fails(t, "the node died after save 1 of 1 was in the bucket, one of orders/main\n\"tea\\ntea\\n\"", func(t testing.TB) {
		EveryDeath(t, project, func(t testing.TB, app *App) {
			app.SendUntilAnswered(noKey)
			kept(t, app)
		})
	})
	fails(t, "panic: oh", func(t testing.TB) {
		EveryDeath(t, project, func(testing.TB, *App) { panic("oh") })
	})
}

func TestOneThatSavesNothingOrOtherwiseEachTimeFails(t *testing.T) {
	real(t)
	fails(t, "saved nothing", func(t testing.TB) { EveryDeath(t, project, func(testing.TB, *App) {}) })
	runs := 0
	fails(t, "does not save the same each time", func(t testing.TB) {
		EveryDeath(t, project, func(t testing.TB, app *App) {
			runs++
			for i := range runs {
				app.SendUntilAnswered(Request{Method: "POST", Path: orders, Body: fmt.Sprint(i)})
			}
		})
	})
}

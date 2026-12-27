// A handler for workflow.wasm. A retry uses the same payment key.
package main

import (
	"time"

	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
	"github.com/wasmkeep/wasmkeep/sdks/go/workflow"
)

func charge(step workflow.Step) *workflow.Move {
	if step.Signal != workflow.Event {
		return workflow.Fail("approval timed out")
	}
	url, ok := wasmkeep.Env("PROVIDER_URL")
	if !ok || url == "" {
		return workflow.Retry("set PROVIDER_URL", nil)
	}
	r, err := wasmkeep.Fetch(url, wasmkeep.FetchOptions{
		Method: "POST", Headers: [][2]string{{"Idempotency-Key", step.Key}},
		Body: step.Input, Timeout: 5 * time.Second, Limit: 4096,
	})
	if err != nil || r.Status != 200 || r.Truncated {
		return workflow.Retry("payment unavailable", nil)
	}
	if _, err = wasmkeep.Exec("INSERT INTO receipts VALUES (?, ?)", step.Key, r.Body); err != nil {
		return workflow.Retry(err.Error(), nil)
	}
	return workflow.Next(r.Body, workflow.Target{Name: "ship", Input: r.Body})
}

func order(step workflow.Step) *workflow.Move {
	if step.Definition != "v1" {
		return nil
	}
	switch step.Name {
	case "reserve":
		return workflow.Sleep([]byte("reserved"), workflow.Target{Name: "approval", Input: step.Input}, 100)
	case "approval":
		return workflow.Wait(nil, workflow.Target{Name: "charge", Input: step.Input}, "approved", 60000)
	case "charge":
		return charge(step)
	case "ship":
		return workflow.Done(append([]byte("shipped "), step.Input...))
	}
	return nil
}

func init() {
	wasmkeep.Serve(wasmkeep.Actor{
		Init: func() error {
			if err := workflow.InitHandler(); err != nil {
				return err
			}
			_, err := wasmkeep.Exec("CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, receipt BLOB NOT NULL)")
			return err
		},
		Fetch: func(req *wasmkeep.Request) wasmkeep.Response { return workflow.Handle("orders", req, order) },
	})
}

func main() {}

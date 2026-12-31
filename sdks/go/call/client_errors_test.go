package call_test

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/aggregate"
	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/db"
	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/queue"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
	"github.com/wasmkeep/wasmkeep/sdks/go/workflow"
)

// answer calls nobody and answers as a vector says.
func answer(a string) call.HeaderCaller {
	return func(address, _, _ string, _ [][2]string, _ []byte) (call.Answer, error) {
		if c, ok := strings.CutPrefix(a, "call:"); ok {
			kind, detail, _ := strings.Cut(c, ":")
			return call.Answer{}, call.Failure(address, kind, detail)
		}
		status, body, _ := strings.Cut(a, " ")
		got := call.Answer{Body: []byte(body)}
		if s, unknown := strings.CutSuffix(status, "?"); unknown {
			status, got.Headers = s, [][2]string{{"X-WasmKeep-Outcome", "unknown"}}
		}
		n, err := strconv.Atoi(status)
		got.Status = uint16(n)
		return got, err
	}
}

var kvKinds = map[kv.Kind]string{kv.Conflict: "conflict", kv.KeyTooLong: "key-too-long", kv.Storage: "storage",
	kv.Call: "call", kv.Refused: "refused", kv.Closed: "closed"}
var queueKinds = map[queue.Kind]string{queue.Storage: "storage", queue.Call: "call", queue.Refused: "refused"}
var workflowKinds = map[workflow.Kind]string{workflow.Unknown: "unknown", workflow.Finished: "finished",
	workflow.Call: "call", workflow.Refused: "refused"}
var aggregateKinds = map[aggregate.Kind]string{aggregate.Invalid: "invalid", aggregate.Forbidden: "forbidden",
	aggregate.Conflict: "conflict", aggregate.Full: "full", aggregate.Call: "call"}

func kindOf(err error) string {
	var k *kv.Error
	var q *queue.Error
	var w *workflow.Error
	var a *aggregate.Error
	var d *directory.Error
	var s *shard.Error
	var b *db.Error
	switch {
	case errors.As(err, &k):
		return kvKinds[k.Kind]
	case errors.As(err, &q):
		return queueKinds[q.Kind]
	case errors.As(err, &w):
		return workflowKinds[w.Kind]
	case errors.As(err, &a):
		return aggregateKinds[a.Kind]
	case errors.As(err, &s):
		return s.Kind.String()
	case errors.As(err, &b):
		return string(b.Kind)
	case errors.As(err, &d):
		return strconv.Itoa(int(d.Status))
	}
	return "call"
}

// What the clients say of an answer (client-error-vectors.txt): each error's
// kind and text, the same in every SDK.
func TestEveryClientErrorHasItsKindAndItsText(t *testing.T) {
	text, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/client-error-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for line := range strings.Lines(string(text)) {
		line = strings.TrimSuffix(line, "\n")
		if line == "" || line[0] == '#' {
			continue
		}
		seen++
		f := strings.SplitN(line, "|", 4)
		c := answer(f[1])
		var err error
		switch f[0] {
		case "kv":
			switch {
			case f[1] != "kind":
				_, err = kv.New("kv", 1, call.Plain(c)).Put("k", []byte("v"))
			case f[2] == "closed":
				err = kv.ErrClosed
			default:
				err = kv.ErrKeyTooLong
			}
		case "queue":
			_, err = queue.New("queue/jobs", call.Plain(c)).Send([]byte("m"))
		case "workflow":
			_, err = workflow.New("orders", call.Plain(c)).Status("o1")
		case "workflow-start":
			_, err = workflow.New("orders", call.Plain(c)).Start("o1", nil)
		case "workflow-cancel":
			_, err = workflow.New("orders", call.Plain(c)).Cancel("o1")
		case "aggregate":
			_, err = aggregate.New("t", c).Read([]string{"s"})
		case "db":
			_, err = db.New("db/main", call.Plain(c)).Query("SELECT 1")
		case "shard":
			_, err = shard.NewAdmin("kv", "m", call.Plain(c)).Summary()
		case "directory":
			_, err = directory.New("directory/d", call.Plain(c)).Entries()
		}
		if err == nil || kindOf(err) != f[2] || err.Error() != f[3] {
			t.Errorf("%s: got %s, %v", line, kindOf(err), err)
		}
	}
	if seen < 25 {
		t.Fatal(seen)
	}
}

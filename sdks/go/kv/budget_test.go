package kv

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
)

// The budget lines of shard/client-vectors.txt: a request is never sent
// again once its retry time is spent, whatever the refusal, and is then
// closed. Shape(2) over the two-shard map of fakeIo; the clock moves by the
// client's sleeps and by what an attempt takes.
func TestClientVectorsRetryBudget(t *testing.T) {
	seen := 0
	for _, line := range shardVectors(t, "client") {
		f := strings.Split(line, "|")
		if f[0] != "budget" {
			continue
		}
		seen++
		retry, _ := strconv.ParseUint(f[1], 10, 64)
		var replies []string
		if f[2] != "" {
			replies = strings.Split(f[2], ";")
		}
		fio := &fakeIo{m: twoShards()}
		attempts := 0
		c := NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
			attempts++
			if len(replies) == 0 {
				return 200, new(wire.Writer).U64(1).Finish(), nil
			}
			reply, took, _ := strings.Cut(replies[0], "+")
			replies = replies[1:]
			if took != "" {
				ms, _ := strconv.ParseUint(took, 10, 64)
				fio.now += ms
			}
			p := strings.Split(reply, ":")
			n, _ := strconv.ParseUint(p[1], 10, 64)
			if p[0] == "closed" {
				return 503, new(wire.Writer).Bytes([]byte("closed")).U64(n).Finish(), nil
			}
			w := new(wire.Writer).Bytes([]byte("moved")).U64(n)
			if len(p) > 2 {
				w.Bytes([]byte(p[2]))
			}
			return 409, w.Finish(), nil
		}).Route(shard.Shape(2)).RetryFor(retry).WithIo(fio.io())
		// Which shard the key goes to first does not change the outcome.
		_, err := c.Put("k", []byte("v"))
		outcome := "served"
		if errors.Is(err, ErrClosed) {
			outcome = "closed"
		} else if err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		if got := strconv.Itoa(attempts) + "|" + outcome; got != f[3]+"|"+f[4] {
			t.Errorf("%s: got %s", line, got)
		}
	}
	if seen < 6 {
		t.Fatalf("%d budget lines", seen)
	}
}

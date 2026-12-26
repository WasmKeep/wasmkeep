package wasmkeep

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
)

// What every SDK reads of a request, and answers for a failed call.
func TestRequestVectors(t *testing.T) {
	text, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/request-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	read := 0
	for _, line := range strings.Split(string(text), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		f := strings.Split(line, "|")
		var headers [][2]string
		for _, h := range strings.Split(f[1], " ;; ") {
			if name, value, ok := strings.Cut(h, ": "); ok {
				headers = append(headers, [2]string{name, value})
			}
		}
		req := NewRequest("GET", "/", headers, nil)
		var got string
		switch f[0] {
		case "caller":
			from, a := req.Caller()
			got = map[Origin]string{FromOutside: "outside", FromFront: "front"}[from]
			if from == FromActor {
				got = fmt.Sprintf("actor %s %s %x", a.Tenant, a.Class, a.Name)
			} else if a != (Address{}) {
				t.Errorf("%s: an address: %v", line, a)
			}
		case "scheme":
			got = req.Scheme()
		case "unavailable":
			r := Unavailable(fmt.Errorf("wrapped: %w", call.Failure("kv/a", f[1], "why")))
			retry := "-"
			for _, h := range r.Headers {
				if h[0] == "retry-after" {
					retry = h[1]
				}
			}
			got = fmt.Sprintf("%d %s %s", r.Status, retry, strings.TrimSuffix(string(r.Body), "\n"))
		}
		if got != f[2] {
			t.Errorf("%s: %q", line, got)
		}
		read++
	}
	if read < 50 {
		t.Errorf("%d vectors", read)
	}
	if r := Unavailable(errors.New("another")); r.Status != 500 {
		t.Errorf("another error: %d", r.Status)
	}
}

package workflow

import (
	"bytes"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestStepFrames(t *testing.T) {
	raw, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/workflow/steps/wire-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	to := Target{"loop", []byte{0, 255}}
	replies := map[string]*Move{
		"next": Next(nil, to), "sleep-500": Sleep(nil, to, 500), "wait-500": Wait(nil, to, "ok", 500),
		"done-empty": Done(nil), "done-ff": Done([]byte{255}), "fail-stop": Fail("stop"),
		"retry-busy": Retry("busy", nil), "retry-busy-loop": Retry("busy", &to),
	}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.HasPrefix(line, "#") || strings.HasPrefix(line, "deadline|") {
			continue
		}
		fields := strings.Split(line, "|")
		if fields[0] == "header" {
			if fields[1] != stepHeader || fields[2] != stepLimits {
				t.Fatal(line)
			}
			continue
		}
		name := fields[1]
		b, err := hex.DecodeString(fields[2])
		if err != nil {
			t.Fatal(err)
		}
		valid := !strings.HasPrefix(name, "bad-")
		if fields[0] == "request" {
			s := decodeStep(b)
			if (s != nil) != valid {
				t.Fatal(line)
			}
			if valid {
				pos, key := uint64(2), "0123456789abcdef0123456789abcdef-2"
				if name == "later" {
					pos, key = ^uint64(0), "shop-42-18446744073709551615"
				}
				if s.Definition != "v1" || s.Name != "loop" || s.Position != pos || s.Key != key || !bytes.Equal(s.Input, to.Input) {
					t.Fatal(s)
				}
				signals := map[string]Signal{"later": None, "none": None, "timeout": Timeout, "event-empty": Event, "event-ff": Event}
				if s.Signal != signals[name] || !bytes.Equal(s.Payload, map[string][]byte{"event-ff": {255}}[name]) {
					t.Fatal(s)
				}
				for i := range b {
					if decodeStep(b[:i]) != nil {
						t.Fatal(name, i)
					}
				}
			}
		} else {
			if validMove(b, false) != valid || validMove(b, true) != (valid && !strings.HasPrefix(name, "retry")) {
				t.Fatal(line)
			}
			if valid {
				if !bytes.Equal(replies[name].encode(), b) {
					t.Fatal(name)
				}
				for i := range b {
					if validMove(b[:i], false) {
						t.Fatal(name, i)
					}
				}
			}
		}
	}
}

func TestStepLimitsAndPanic(t *testing.T) {
	for _, m := range []*Move{Done(make([]byte, 65537)), Fail(strings.Repeat("x", 1025)), Next(nil, Target{"x\x00", nil}), Sleep(nil, Target{"x", nil}, 31536000001)} {
		if validMove(m.encode(), false) {
			t.Fatal(m.tag)
		}
	}
	for _, msg := range []string{"provider busy", "", strings.Repeat("é", 600)} {
		m := invoke(func(Step) *Move { panic(msg) }, Step{})
		if m.tag != "retry" || !validMove(m.encode(), false) || !utf8.ValidString(m.reason) || msg == "provider busy" && m.reason != msg {
			t.Fatal(m)
		}
	}
}

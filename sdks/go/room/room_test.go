package room

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// The room's bytes, shared with every SDK: a publish and its answer, a history
// request and its answer, the browser's page and its answer.
func vectors(t *testing.T) [][]byte {
	t.Helper()
	b, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/broadcast/unicode-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	for _, l := range strings.Fields(string(b)) {
		v, err := hex.DecodeString(l)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	return out
}

type seen struct {
	to   string
	body []byte
}

// room answers each call with the next of answers (nil: a failed call), and
// keeps what it got.
func fake(calls *[]seen, answers ...[]byte) call.Caller {
	return func(address, _, path string, _ [][2]string, body []byte) (uint16, []byte, error) {
		*calls = append(*calls, seen{address + path, body})
		a := answers[min(len(*calls), len(answers))-1]
		if a == nil {
			return 0, nil, call.Failure(address, "timeout", "")
		}
		return 200, a, nil
	}
}

func TestTheRoomsBytes(t *testing.T) {
	v := vectors(t)
	var calls []seen
	c := New("room/lobby", fake(&calls, v[1], []byte{}, v[3], v[5]))
	at, err := c.Publish(Publish{Body: "plain", ID: "x"}, Publish{Body: "\ufeffbody", ID: "\ufeffx"})
	if err != nil || !reflect.DeepEqual(at, []Position{{1, 1}, {1, 2}}) {
		t.Fatalf("%v %v", at, err)
	}
	h, err := c.History(HistoryOptions{After: &Position{1, 0}})
	want := History{Head: Position{1, 2}, Messages: []Message{
		{Position: Position{1, 1}, ID: "x", Body: "plain"}, {Position: Position{1, 2}, ID: "\ufeffx", Body: "\ufeffbody"},
	}}
	if err != nil || !reflect.DeepEqual(h, want) {
		t.Fatalf("%+v %v", h, err)
	}
	page, err := c.HistoryJSON(&Position{1, 0}, 256)
	if err != nil || string(page) != string(v[5]) {
		t.Fatalf("%s %v", page, err)
	}
	one := new(wire.Writer).U64(1).Finish()
	if want := []seen{
		{"room/lobby/wasmkeep-room/v1/publish", v[0]}, {"pusher/lobby/wasmkeep-pusher/v1/poke", one},
		{"room/lobby/wasmkeep-room/v1/history", v[2]}, {"room/lobby/wasmkeep-room/v1/history-json", v[4]},
	}; !reflect.DeepEqual(calls, want) {
		t.Fatalf("%q", calls)
	}
}

func TestTheBytesOfDisconnect(t *testing.T) {
	b, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/broadcast/disconnect-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		n++
		f := strings.Split(line, "|")
		status, _ := strconv.Atoi(f[2])
		answer, _ := hex.DecodeString(f[3])
		var to, body string
		c := New("room/lobby", func(address, _, path string, _ [][2]string, b []byte) (uint16, []byte, error) {
			to, body = address+path, hex.EncodeToString(b)
			return uint16(status), answer, nil
		})
		done, err := c.Disconnect(f[0])
		got := fmt.Sprintf("%d %d", done.Closed, done.Moved)
		var refused *Error
		if errors.As(err, &refused) {
			got = fmt.Sprintf("!%d %s", refused.Status, refused)
		}
		if got != f[4] || to != "pusher/lobby/wasmkeep-pusher/v1/disconnect" || body != f[1] {
			t.Errorf("%s: %s %s %s", line, got, to, body)
		}
	}
	if _, err := New("room/lobby", nil).Disconnect(""); n != 11 || err == nil {
		t.Fatal(n, err)
	}
}

func TestAPokeIsTriedThreeTimesAndNeverFailsThePublish(t *testing.T) {
	v := vectors(t)
	var calls []seen
	at, err := New("room/lobby", fake(&calls, v[1], nil)).WithPusher("push/me").Publish(Publish{Body: "a"})
	if err != nil || len(at) != 2 || len(calls) != 4 || calls[3].to != "push/me/wasmkeep-pusher/v1/poke" {
		t.Fatalf("%v %v %q", at, err, calls)
	}
}

func TestErrors(t *testing.T) {
	v := vectors(t)
	var calls []seen
	for _, bad := range [][]byte{v[3][:40], append(append([]byte{}, v[3]...), 0), {}} {
		_, err := New("room/a", fake(&calls, bad)).History(HistoryOptions{})
		if e := new(Error); !errors.As(err, &e) || e.Status != 0 || err.Error() != "invalid room protocol" {
			t.Errorf("%x: %v", bad, err)
		}
	}
	refuse := func(string, string, string, [][2]string, []byte) (uint16, []byte, error) {
		return 400, []byte("x"), nil
	}
	if _, err := New("room/a", refuse).Publish(); err == nil || err.Error() != "room answered 400" {
		t.Errorf("%v", err)
	}
	if _, err := New("room/a", fake(&calls, nil)).HistoryJSON(nil, 1); err == nil || err.Error() != "call to room/a timed out" {
		t.Errorf("%v", err)
	}
	if PusherOf("lobby") != "pusher/lobby" || PusherOf("room/a/b") != "pusher/a/b" {
		t.Error("another pusher")
	}
}

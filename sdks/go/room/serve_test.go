package room

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

// What no Access can say: these lines are for the languages that can.
var noAccess = map[string]bool{"pending": true, "name:7": true, "write:ann:yes": true}

func accessOf(who string) Access {
	may, name, _ := strings.Cut(who, ":")
	switch may {
	case "nothing":
		return Access{}
	case "read", "write":
		return Access{Name: name, Write: may == "write"}
	case "other":
		may = name
	}
	status, _ := strconv.Atoi(may)
	return Access{Status: uint16(status)}
}

// decided is a line of the vectors, in their words, by the handler's own decision.
func decided(t *testing.T, request, who string) string {
	w := strings.Split(request, " ")
	given := func(s string) string { return strings.TrimPrefix(strings.TrimPrefix(s, "-"), "(empty)") }
	f := facts{method: w[0], target: w[1], upgrade: given(w[2]), host: given(w[4]), content: "application/json"}
	if w[3] != "-" {
		origin := given(w[3])
		f.origin = &origin
	}
	for _, more := range w[5:] {
		if v, ok := strings.CutPrefix(more, "type="); ok {
			f.content = given(v)
		}
		f.https = f.https || more == "proto=https"
	}
	d := decide("/rooms/", []string{"https://app.example"}, f, func(string) Access {
		if who == "-" {
			t.Errorf("the app is asked: %s", request)
		}
		return accessOf(who)
	})
	var said string
	switch a := d.ask; d.do {
	case doElse:
		said = "none"
	case doStatus:
		said = strconv.Itoa(int(d.status))
	case doPreflight:
		said = "preflight " + d.method
	case doAsk:
		after := ""
		if a.after != nil {
			after = fmt.Sprintf(" %d.%d", a.after.E, a.after.N)
		}
		switch a.op {
		case "join":
			said = "join " + a.room + " " + a.name + after
		case "history":
			said = fmt.Sprintf("history %s %d%s", a.room, a.limit, after)
		case "publish":
			said = "publish " + a.room + " " + a.name
		}
	}
	if d.shared {
		said += " shared"
	}
	return said
}

func TestServeVectors(t *testing.T) {
	file, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/broadcast/serve-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	asks, bodies, skipped := 0, 0, 0
	for _, line := range strings.Split(string(file), "\n") {
		if sent, ok := strings.CutPrefix(line, "body|"); ok {
			bodies++
			last := strings.LastIndex(sent, "|")
			got := "400"
			if id, text, ok := message([]byte(sent[:last])); ok {
				got = id + " " + text
			}
			if got != sent[last+1:] {
				t.Errorf("%s\n  got %s", line, got)
			}
		} else if rest, ok := strings.CutPrefix(line, "ask|"); ok {
			w := strings.Split(rest, "|")
			if noAccess[w[1]] {
				skipped++
				continue
			}
			asks++
			if got := decided(t, w[0], w[1]); got != w[2] {
				t.Errorf("%s\n  got %s", line, got)
			}
		}
	}
	if asks != 157 || bodies != 39 || skipped != 7 {
		t.Errorf("%d asks, %d bodies, %d skipped", asks, bodies, skipped)
	}
}

func TestWhatIsNoText(t *testing.T) {
	bytes := strings.Repeat("é", maxText/2)
	for body, ok := range map[string]bool{
		`{"id":"k","body":"` + bytes + `"}`:  true,
		`{"id":"k","body":"` + bytes + `x"}`: false,
		"{\"id\":\"k\",\"body\":\"\xff\"}":   false,
		"{\"id\":\"k\",\"body\":\"a\nb\"}":   false,
		"{\"id\":\"k\",\"body\":\"a\x00\"}":  false,
		`{"id":"k","body":"a`:                false,
		`{"id":"k","body":"a","n":-0.5e+3}`:  true,
		`{"id":"k","body":"a","n":01}`:       false,
		`{"id":"k","body":"a","n":1.}`:       false,
		`{"id":"k","body":"a","n":+1}`:       false,
		`{"id":"k","body":"a","n":}`:         false,
		`{"id":"k","body":"a","n":[1,]}`:     false,
		`{"id":"k","body":"\u12"}`:           false,
		`{"id":"k","body":"\x"}`:             false,
	} {
		if _, _, got := message([]byte(body)); got != ok {
			t.Errorf("%.60q: %t", body, got)
		}
	}
}

// What a room answers, and what the page is told of it.
func TestServeAsksTheRoom(t *testing.T) {
	rooms := Rooms{Path: "/rooms/", Who: func(string, *wasmkeep.Request) Access { return Access{Name: "ann", Write: true} }}
	var calls []seen
	ask := func(method, path, body string, caller call.Caller) wasmkeep.Response {
		headers := [][2]string{{"content-type", "application/json"}}
		r, ok := serve(wasmkeep.NewRequest(method, path, headers, []byte(body)), rooms, caller, call.OneByOne(caller))
		if !ok {
			t.Fatal(path)
		}
		return r
	}
	refuses := func(status uint16) call.Caller {
		return func(string, string, string, [][2]string, []byte) (uint16, []byte, error) { return status, nil, nil }
	}
	sent := `{"id":"k","body":"a"}`
	for _, c := range []struct {
		caller call.Caller
		status uint16
		retry  bool
	}{{refuses(400), 400, false}, {refuses(503), 503, true}, {fake(&calls, nil), 503, true}} {
		for _, r := range []wasmkeep.Response{ask("POST", "/rooms/a/publish", sent, c.caller), ask("GET", "/rooms/a/history", "", c.caller)} {
			retry := false
			for _, h := range r.Headers {
				retry = retry || h[0] == "retry-after"
			}
			if r.Status != c.status || retry != c.retry {
				t.Errorf("%d %v, not %d", r.Status, r.Headers, c.status)
			}
		}
	}
	// A page that is there is given as the room wrote it.
	if r := ask("GET", "/rooms/a/history?after=1.0", "", fake(&calls, []byte("{}"))); string(r.Body) != "{}" || calls[len(calls)-1].to != "room/a/wasmkeep-room/v1/history-json" {
		t.Errorf("%s %v", r.Body, calls)
	}
	if _, ok := serve(wasmkeep.NewRequest("GET", "/x", nil, nil), rooms, nil, nil); ok {
		t.Error("/x is not a room's")
	}
}

package wasmkeep

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/room"
)

func withHeaders(list string) *Request {
	var headers [][2]string
	for _, h := range strings.Split(list, " ;; ") {
		if name, value, ok := strings.Cut(h, ": "); ok {
			headers = append(headers, [2]string{name, value})
		}
	}
	return NewRequest("GET", "/", headers, nil)
}

// said is an answer as front-vectors.txt writes it.
func said(r Response) string {
	var ours []string
	for _, h := range r.Headers {
		if strings.HasPrefix(h[0], "x-wasmkeep-") {
			ours = append(ours, h[0]+": "+h[1])
		}
	}
	return fmt.Sprintf("%d|%s|%s", r.Status, strings.Join(ours, " ;; "), strings.TrimSuffix(string(r.Body), "\n"))
}

func orError(f func() string) (got string) {
	defer func() {
		if recover() != nil {
			got = "an error"
		}
	}()
	return f()
}

// What every SDK that writes fronts asks of an upgrade, and answers.
func TestFrontVectors(t *testing.T) {
	text, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/front-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	read := 0
	for _, line := range strings.Split(string(text), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		f := strings.Split(line, "|")
		var got string
		want := strings.Join(f[2:], "|")
		switch f[0] {
		case "upgrade":
			req := withHeaders(f[1])
			got = "-"
			for name, is := range map[string]bool{
				"websocket": req.IsWebSocket(), "channels": req.IsChannelHandshake(), "channel": req.IsChannel(),
			} {
				if is {
					got = name
				}
			}
		case "hand-off":
			got, want = said(HandOff(f[1], f[2], f[3])), strings.Join(f[4:], "|")
		case "accept":
			want = strings.Join(f[4:], "|")
			got = orError(func() string {
				return said(AcceptChannels(withHeaders(f[1]), strings.Fields(f[2]), strings.Fields(f[3])))
			})
		case "join":
			var after *room.Position
			if f[3] != "-" {
				after = new(room.Position)
				if _, err := fmt.Sscan(f[3], &after.E, &after.N); err != nil {
					t.Fatal(line, err)
				}
			}
			want, got = f[4], "an error"
			if edge, err := room.EdgeOf(f[1], f[2], after); err == nil {
				got = ""
				for _, h := range HandOff(edge.Class, edge.Name, edge.Path).Headers {
					got += " " + h[1]
				}
				got = got[1:]
			}
		default:
			t.Fatal(line)
		}
		if got != want {
			t.Errorf("%s\n  got %s", line, got)
		}
		read++
	}
	if read < 30 {
		t.Errorf("%d vectors", read)
	}
}

// partly gives a body in pieces, and keeps how much was asked of it.
type partly struct {
	body  []byte
	asked []int
}

func (p *partly) release() {}
func (p *partly) read(limit int) ([]byte, error) {
	p.asked = append(p.asked, limit)
	if limit >= 0 && len(p.body) > limit {
		return nil, ErrBodyTooLarge
	}
	return p.body, nil
}

func TestABodyUpToALimit(t *testing.T) {
	src := &partly{body: []byte("hello")}
	req := &Request{src: src}
	if b, err := req.ReadBodyUpTo(5); string(b) != "hello" || err != nil {
		t.Fatal(b, err)
	}
	// It is there now, for a smaller limit too.
	if b, err := req.ReadBodyUpTo(4); b != nil || !errors.Is(err, ErrBodyTooLarge) {
		t.Fatal(b, err)
	}
	if string(req.Body()) != "hello" || !slices.Equal(src.asked, []int{5}) {
		t.Fatal(src.asked)
	}
	// Too long, it is gone: it stays so, whoever asks.
	src = &partly{body: []byte("hello")}
	req = &Request{src: src}
	for range 2 {
		if b, err := req.ReadBodyUpTo(4); b != nil || !errors.Is(err, ErrBodyTooLarge) {
			t.Fatal(b, err)
		}
	}
	if _, err := req.ReadBody(); !errors.Is(err, ErrBodyTooLarge) || len(src.asked) != 1 {
		t.Fatal(err, src.asked)
	}
}

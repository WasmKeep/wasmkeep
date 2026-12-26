package wasmkeep

import (
	"errors"
	"slices"
	"testing"
)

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

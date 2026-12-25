package shard

import (
	"strconv"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// The admin calls' bodies on the `v1` wire. A decoder reads the fields it
// knows, in order, and ignores every byte after them (a later version's
// optional fields); a body that ends inside a field is invalid.

type reader struct {
	r   *wire.Reader
	bad bool
}

func newReader(b []byte) *reader { return &reader{r: wire.NewReader(b)} }

func (r *reader) num() uint64 {
	v, ok := r.r.U64()
	if !ok {
		r.bad = true
	}
	return v
}

func (r *reader) bytes() []byte {
	v, ok := r.r.Bytes()
	if !ok {
		r.bad = true
	}
	return v
}

func (r *reader) text() string {
	v := r.bytes()
	if !utf8.Valid(v) {
		r.bad = true
	}
	return string(v)
}

func u(n uint64) string { return strconv.FormatUint(n, 10) }

// opt reads an optional number written as n + 1 (0: none).
func (r *reader) opt() *uint64 {
	n := r.num()
	if n == 0 {
		return nil
	}
	n--
	return &n
}

// hi reads a range's end after its lo: (1, hi) with hi > lo, or (0, 0)
// for 2^64.
func (r *reader) hi(lo uint64) (uint64, bool) {
	has, hi := r.num(), r.num()
	switch {
	case has == 0 && hi == 0:
		return 0, true
	case has == 1 && hi > lo:
		return hi, false
	}
	r.bad = true
	return 0, false
}

func putHi(w *wire.Writer, hi uint64, unbounded bool) *wire.Writer {
	if unbounded {
		return w.U64(0).U64(0)
	}
	return w.U64(1).U64(hi)
}

// Span is a range `[Lo, Hi)`, or `[Lo, 2^64)` when Unbounded.
type Span struct {
	Lo, Hi    uint64
	Unbounded bool
}

// Contains reports whether p falls in the span.
func (s Span) Contains(p uint64) bool { return s.Lo <= p && (s.Unbounded || p < s.Hi) }

// String is "lo-hi" in hex, "max" for 2^64.
func (s Span) String() string {
	hi := "max"
	if !s.Unbounded {
		hi = strconv.FormatUint(s.Hi, 16)
	}
	return strconv.FormatUint(s.Lo, 16) + "-" + hi
}

// Ask is a change a source shard is asked to start: split its entry
// [Span] at At, or give it to its left neighbour (KeepRight: to
// its right one).
type Ask struct {
	Span
	Merge     bool
	At        uint64
	KeepRight bool
}

// EncodeAsk is start's body.
func EncodeAsk(a Ask) []byte {
	w := putHi(new(wire.Writer).U64(a.Lo), a.Hi, a.Unbounded)
	if !a.Merge {
		return w.U64(0).U64(a.At).Finish()
	}
	keep := uint64(0)
	if a.KeepRight {
		keep = 1
	}
	return w.U64(1).U64(keep).Finish()
}

// Granted is a change the keeper granted.
type Granted struct {
	Op             uint64
	Source, Target string
	State          string
	Begun          uint64
	Ended          *uint64
}

// KeeperStatus is the keeper's view: the change in progress, the last op
// it ended, and the last 64 changes.
type KeeperStatus struct {
	Current   *Granted
	LastEnded uint64
	Changes   []Granted
	// Unconfirmed: a keeper of 0.19 was put back, or its directory was, and
	// begins no change until a repair confirms it (ADR 0058).
	Unconfirmed bool
}

func (r *reader) granted() Granted {
	return Granted{Op: r.num(), Source: r.text(), Target: r.text(), State: r.text(), Begun: r.num(), Ended: r.opt()}
}

// DecodeKeeperStatus reads the keeper's status answer.
func DecodeKeeperStatus(body []byte) (KeeperStatus, error) {
	r := newReader(body)
	var s KeeperStatus
	if r.num() != 0 {
		g := r.granted()
		s.Current = &g
	}
	s.LastEnded = r.num()
	n := r.num()
	// At most the 64 a keeper lists are read; any after them are trailing bytes.
	for i := uint64(0); i < n && i < 64 && !r.bad; i++ {
		s.Changes = append(s.Changes, r.granted())
	}
	if r.bad {
		return KeeperStatus{}, invalid()
	}
	// A keeper before 0.19 ends here.
	s.Unconfirmed = r.num() == 1 && !r.bad
	return s, nil
}

// ChangeStatus is a shard's change in progress, as status shows it.
type ChangeStatus struct {
	Source     bool
	Op         *uint64
	Request    []byte
	Step       string
	Round      uint64
	Span       Span
	Peer       string
	Delta      uint64
	Stalled    bool
	ClosedMs   uint64
	Reopenings uint64
	Pages      uint64
}

// Outcome is how a request a shard was asked ended.
type Outcome struct {
	Request []byte
	Op      *uint64
	Result  string
}

// ShardStatus is a shard's status answer: its change, and the outcomes of
// its last 16 requests.
type ShardStatus struct {
	Change   *ChangeStatus
	Outcomes []Outcome
}

// DecodeShardStatus reads a shard's status answer.
func DecodeShardStatus(body []byte) (ShardStatus, error) {
	r := newReader(body)
	var s ShardStatus
	switch r.num() {
	case 0:
	case 1:
		c := ChangeStatus{Source: r.num() == 1, Op: r.opt(), Request: r.bytes(), Step: r.text(), Round: r.num()}
		c.Span.Lo = r.num()
		c.Span.Hi, c.Span.Unbounded = r.hi(c.Span.Lo)
		c.Peer, c.Delta, c.Stalled = r.text(), r.num(), r.num() == 1
		c.ClosedMs, c.Reopenings, c.Pages = r.num(), r.num(), r.num()
		s.Change = &c
	default:
		r.bad = true
	}
	n := r.num()
	// At most the 16 a shard lists are read; any after them are trailing bytes.
	for i := uint64(0); i < n && i < 16 && !r.bad; i++ {
		s.Outcomes = append(s.Outcomes, Outcome{Request: r.bytes(), Op: r.opt(), Result: r.text()})
	}
	if r.bad {
		return ShardStatus{}, invalid()
	}
	return s, nil
}

// RangeView is one of a shard's ranges, as inspect shows it.
type RangeView struct {
	Span
	// State is serving, closed, incoming or aside.
	State string
	// Held: a reopened or cancelled range, serving once the bucket holds it.
	Held    bool
	Version uint64
	// Rows and Bytes are the store's rows in the range and their bytes,
	// nil when the store does not count them.
	Rows, Bytes *uint64
}

// ChangeView is a shard's change row, as inspect shows it.
type ChangeView struct {
	// Source: the source's row (false: the target's).
	Source bool
	Op     *uint64
	Step   string
	// Kind is split, merge, move or empty (a target's row).
	Kind string
	Span Span
	// Peer is the other shard, or empty before the grant.
	Peer   string
	Round  uint64
	Sealed uint64
}

// ShardView is what a shard shows of itself to inspect: whether the hold
// names its map, its map version, the highest op it has seen and ended,
// its ranges and its change.
type ShardView struct {
	Held        bool
	Version     uint64
	Seen, Ended uint64
	Ranges      []RangeView
	Change      *ChangeView
}

// DecodeShardView reads inspect's answer.
func DecodeShardView(body []byte) (ShardView, error) {
	r := newReader(body)
	v := ShardView{Held: r.num() == 1, Version: r.num(), Seen: r.num(), Ended: r.num()}
	n := r.num()
	for i := uint64(0); i < n && i < 4096 && !r.bad; i++ {
		var g RangeView
		g.Lo = r.num()
		g.Hi, g.Unbounded = r.hi(g.Lo)
		g.State = r.text()
		switch g.State {
		case "serving", "closed", "incoming", "aside":
		default:
			r.bad = true
		}
		g.Held, g.Version, g.Rows, g.Bytes = r.num() == 1, r.num(), r.opt(), r.opt()
		v.Ranges = append(v.Ranges, g)
	}
	switch r.num() {
	case 0:
	case 1:
		c := ChangeView{Source: r.num() == 1, Op: r.opt(), Step: r.text(), Kind: r.text()}
		c.Span.Lo = r.num()
		c.Span.Hi, c.Span.Unbounded = r.hi(c.Span.Lo)
		c.Peer, c.Round, c.Sealed = r.text(), r.num(), r.num()
		v.Change = &c
	default:
		r.bad = true
	}
	if r.bad {
		return ShardView{}, invalid()
	}
	return v, nil
}

// Size is the store's rows and bytes over every range; false if the store
// does not count them.
func (v ShardView) Size() (rows, size uint64, ok bool) {
	for _, g := range v.Ranges {
		if g.Rows == nil || g.Bytes == nil {
			return 0, 0, false
		}
		rows, size = sat(rows, *g.Rows), sat(size, *g.Bytes)
	}
	return rows, size, true
}

func sat(a, b uint64) uint64 {
	if a+b < a {
		return ^uint64(0)
	}
	return a + b
}

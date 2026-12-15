// Package aggregate is the client of an aggregation tree (ADR 0047): adds
// spread over leaf actors that pass their sums up to a root.
//
// The node classes (leaf, sum, directory) are Rust or TypeScript
// ([languages]); this client speaks their `wasmkeep-aggregate/v1/` wire,
// which every SDK writes the same, through the app's [call.HeaderCaller]:
//
//	views := aggregate.New("views", wasmkeep.HeaderCaller).Route(aggregate.Leaves(8))
//	err := views.Add(clientIP, []aggregate.Amount{{"total", 1}, {"page:" + page, 1}})
//	totals, err := views.Read([]string{"total"})
//
// An add that the leaf provably never ran (its queue was full, or it
// refused the add before writing it) goes to the next leaf, once: any leaf
// is the right leaf. An add that may have run (a timeout, a failed call, an
// answer the host marks as of unknown outcome) is never sent again, since
// it would count twice.
//
// [languages]: https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md
package aggregate

import (
	"math/bits"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const (
	prefix = "/wasmkeep-aggregate/v1/"
	// MaxLeaves is the most leaves a tree has.
	MaxLeaves = 4096
	// MaxAmounts is the most amounts one add carries.
	MaxAmounts = 64
	// MaxRead is the most series one read asks for.
	MaxRead = 1024
	// outcomeHeader is the host's mark on an answer for a request that
	// may have run although the answer is not the actor's (`unknown`).
	outcomeHeader = "x-wasmkeep-outcome"
)

// Kind is why a call to the tree failed.
type Kind uint8

const (
	// Invalid: the request or the reply is not valid (a bad name, series
	// or count; a reply that does not decode).
	Invalid Kind = iota + 1
	// Forbidden: the node refused the caller.
	Forbidden
	// Conflict: a setup to fewer leaves than the tree has.
	Conflict
	// Full: the leaf's series are full (and the next leaf's, for an add).
	Full
	// Call: the call failed, or the node answered another status. The
	// outcome of an add is then not known: it may have been counted.
	Call
)

// Error is a failed call to the tree. Match a kind with errors.Is and the
// sentinels ([ErrInvalid], ...), or read it with errors.As.
type Error struct {
	Kind Kind
	// Detail is the call's error or the node's answer, for Call.
	Detail string
}

// The sentinels, one per kind.
var (
	ErrInvalid   = &Error{Kind: Invalid}
	ErrForbidden = &Error{Kind: Forbidden}
	ErrConflict  = &Error{Kind: Conflict}
	ErrFull      = &Error{Kind: Full}
	ErrCall      = &Error{Kind: Call}
)

func (e *Error) Error() string {
	switch e.Kind {
	case Invalid:
		return "invalid aggregation request or reply"
	case Forbidden:
		return "forbidden"
	case Conflict:
		return "conflict"
	case Full:
		return "full"
	}
	return e.Detail
}

// Is matches any error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

func invalid() error { return &Error{Kind: Invalid} }

// Amount is one series' signed amount in an add.
type Amount struct {
	Series string
	Amount int64
}

// Total is a series' add count and signed sum, each saturating.
type Total struct {
	Count uint64
	Sum   int64
}

// Route decides which leaf takes an add: only how evenly the leaves are
// loaded, never what is counted. Build one with [Leaves], [Snapshot] or
// [Directory].
type Route struct {
	leaves    int
	snapshot  *directory.Map
	directory bool
}

// Leaves(n) picks leaf `(point * n) >> 64` of n leaves, with no call. A
// power of two spreads best; n must be the count setup gave, or fewer.
func Leaves(n int) Route { return Route{leaves: n} }

// Snapshot picks the leaf a copy of the tree's map names, with no call.
func Snapshot(m directory.Map) Route {
	c := m
	c.Entries = append([]directory.Entry(nil), m.Entries...)
	return Route{snapshot: &c}
}

// Directory asks the tree's directory for each add's leaf: one more call
// per add.
func Directory() Route { return Route{directory: true} }

// Config names the node classes. Every participant must agree.
type Config struct {
	LeafClass, SumClass, DirectoryClass string
}

// DefaultConfig is the classes `leaf`, `sum` and `directory`.
func DefaultConfig() Config {
	return Config{LeafClass: "leaf", SumClass: "sum", DirectoryClass: "directory"}
}

// Client reaches one tree. Not safe for concurrent use (an actor runs one
// event at a time).
type Client struct {
	tree   string
	config Config
	route  Route
	call   call.HeaderCaller
}

// New reaches the tree named tree (`a-z`, `0-9`, `_`, `-`, at most 48)
// through c, with the default classes and the route Leaves(1).
func New(tree string, c call.HeaderCaller) *Client {
	return &Client{tree: tree, config: DefaultConfig(), route: Leaves(1), call: c}
}

// With sets the node classes. Returns the client.
func (c *Client) With(config Config) *Client { c.config = config; return c }

// Route sets how adds pick a leaf. Returns the client.
func (c *Client) Route(r Route) *Client { c.route = r; return c }

// Tree is the tree's name.
func (c *Client) Tree() string { return c.tree }

func nameOK(s string) bool {
	if len(s) == 0 || len(s) > 48 {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_' || b == '-') {
			return false
		}
	}
	return true
}

func textOK(s string, max int) bool {
	if len(s) > max || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

func seriesOK(s string) bool { return s != "" && textOK(s, 128) }

func (c *Client) validate() error {
	k := c.config
	if !nameOK(c.tree) || !nameOK(k.LeafClass) || !nameOK(k.SumClass) || !nameOK(k.DirectoryClass) ||
		k.LeafClass == k.SumClass || k.LeafClass == k.DirectoryClass || k.SumClass == k.DirectoryClass {
		return invalid()
	}
	return nil
}

// LeafFor is the leaf Leaves(n) picks for a point: `(point * n) >> 64`.
func LeafFor(point uint64, n int) (int, error) {
	if n < 1 || n > MaxLeaves {
		return 0, invalid()
	}
	hi, _ := bits.Mul64(point, uint64(n))
	return int(hi), nil
}

func (c *Client) leafAddress(n int) string {
	return c.config.LeafClass + "/" + c.tree + "." + strconv.Itoa(n)
}

func (c *Client) root() string { return c.config.SumClass + "/" + c.tree }

func (c *Client) directoryAddress() string {
	return c.config.DirectoryClass + "/agg:" + c.tree
}

// parseIndex reads a canonical decimal index in [0, MaxLeaves).
func parseIndex(s string) bool {
	if s == "" || len(s) > 6 || (len(s) > 1 && s[0] == '0') {
		return false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
		n = n*10 + int(s[i]-'0')
	}
	return n < MaxLeaves
}

// leafAt is the leaf p routes to, and where the next leaf's range starts
// in the map the route reads (0 after the last entry).
func (c *Client) leafAt(p uint64) (string, uint64, error) {
	r := c.route
	var e directory.Entry
	switch {
	case r.snapshot != nil:
		var ok bool
		if e, ok = r.snapshot.Lookup(p); !ok {
			return "", 0, invalid()
		}
	case r.directory:
		var err error
		// Any failure of the directory's lookup is a failed call.
		if e, _, err = directory.New(c.directoryAddress(), call.Plain(c.call)).Lookup(p); err != nil {
			return "", 0, &Error{Kind: Call, Detail: err.Error()}
		}
	default:
		n, err := LeafFor(p, r.leaves)
		if err != nil {
			return "", 0, err
		}
		return c.leafAddress(n), 0, nil
	}
	// A map must still name a leaf of this tree and these classes.
	pre := c.config.LeafClass + "/" + c.tree + "."
	if len(e.Target) <= len(pre) || e.Target[:len(pre)] != pre || !parseIndex(e.Target[len(pre):]) {
		return "", 0, invalid()
	}
	next := e.Hi
	if e.Unbounded {
		next = 0
	}
	return e.Target, next, nil
}

// nextLeaf is the leaf an add tries once after first did not run it: the
// next leaf in the order of points, wrapping after the last; "" when the
// tree has one leaf, or when the next leaf cannot be found.
func (c *Client) nextLeaf(p uint64, first string, nextPoint uint64) string {
	var next string
	if c.route.snapshot == nil && !c.route.directory {
		n, err := LeafFor(p, c.route.leaves)
		if err != nil {
			return ""
		}
		next = c.leafAddress((n + 1) % c.route.leaves)
	} else {
		var err error
		if next, _, err = c.leafAt(nextPoint); err != nil {
			return ""
		}
	}
	if next == first {
		return ""
	}
	return next
}

// outcome is a call's answer or failure as the client reports it, and
// whether an add tries the next leaf after it: only when the leaf never
// ran the add. Its queue was full (the host's `callee overloaded` on this
// node, or 429 from another node) or it refused the add before writing it
// (503: the leaf's series are full, or the host refused before the event
// ran). An answer the host marks `x-wasmkeep-outcome: unknown`, a call that
// failed otherwise or timed out may have been applied: never retried.
func outcome(address string, a call.Answer, err error) ([]byte, error, bool) {
	if err != nil {
		// The host's words for a full queue on this node (`actors.call`).
		msg := err.Error()
		return nil, &Error{Kind: Call, Detail: msg}, msg == "call to "+address+" failed: callee overloaded"
	}
	// Every such header is read: one of them `unknown` is enough.
	unknown := false
	for _, h := range a.Headers {
		if strings.EqualFold(h[0], outcomeHeader) && h[1] == "unknown" {
			unknown = true
		}
	}
	switch a.Status {
	case 200, 204:
		return a.Body, nil, false
	case 503:
		if unknown {
			return nil, &Error{Kind: Call, Detail: "aggregate answered 503 of unknown outcome: " + wire.Lossy(a.Body)}, false
		}
		return nil, &Error{Kind: Full}, true
	case 400:
		return nil, invalid(), false
	case 403:
		return nil, &Error{Kind: Forbidden}, false
	case 409:
		return nil, &Error{Kind: Conflict}, false
	}
	// 429: the queue of a leaf on another node was full; never when the
	// host says the outcome is unknown.
	return nil, &Error{Kind: Call, Detail: "aggregate answered " + strconv.Itoa(int(a.Status)) + ": " + wire.Lossy(a.Body)}, a.Status == 429 && !unknown
}

func (c *Client) attempt(address, op string, body []byte) ([]byte, error, bool) {
	a, err := c.call(address, "POST", prefix+op, [][2]string{}, body)
	return outcome(address, a, err)
}

func (c *Client) do(address, op string, body []byte) ([]byte, error) {
	reply, err, _ := c.attempt(address, op, body)
	return reply, err
}

// EncodeAdd is an add's body: the amounts' count, then each series and
// its amount's two's-complement bits.
func EncodeAdd(amounts []Amount) []byte {
	w := new(wire.Writer).U64(uint64(len(amounts)))
	for _, a := range amounts {
		w.Bytes([]byte(a.Series)).U64(uint64(a.Amount))
	}
	return w.Finish()
}

func (c *Client) add(key string, amounts []Amount, durable bool) error {
	if err := c.validate(); err != nil {
		return err
	}
	if len(amounts) == 0 || len(amounts) > MaxAmounts {
		return invalid()
	}
	for _, a := range amounts {
		if !seriesOK(a.Series) {
			return invalid()
		}
	}
	p := directory.Point(key)
	address, nextPoint, err := c.leafAt(p)
	if err != nil {
		return err
	}
	op := "add"
	if durable {
		op = "add-durable"
	}
	body := EncodeAdd(amounts)
	_, first, next := c.attempt(address, op, body)
	if first == nil {
		return nil
	}
	if next {
		// The leaf never ran the add: the next one gets it, once, and its
		// answer is the add's. A failure to find that leaf leaves the
		// first answer.
		if to := c.nextLeaf(p, address, nextPoint); to != "" {
			_, err := c.do(to, op, body)
			return err
		}
	}
	return first
}

// Add adds each amount once to the leaf key routes to (1 to 64 amounts).
func (c *Client) Add(key string, amounts []Amount) error { return c.add(key, amounts, false) }

// AddDurable is [Client.Add], answered once the bucket holds the add (and
// every earlier add of that leaf).
func (c *Client) AddDurable(key string, amounts []Amount) error { return c.add(key, amounts, true) }

// Setup grows the tree to leaves leaves (once, or to grow it); a smaller
// count than the tree has is a [Conflict].
func (c *Client) Setup(leaves int) error {
	if err := c.validate(); err != nil {
		return err
	}
	if _, err := LeafFor(0, leaves); err != nil {
		return err
	}
	_, err := c.do(c.root(), "setup", new(wire.Writer).U64(uint64(leaves)).Finish())
	return err
}

// Read is the root's totals of each series asked (at most 1,024), late by
// a flush or two; nil for a series never seen.
func (c *Client) Read(series []string) ([]*Total, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	if len(series) > MaxRead {
		return nil, invalid()
	}
	w := new(wire.Writer).U64(uint64(len(series)))
	for _, s := range series {
		if !seriesOK(s) {
			return nil, invalid()
		}
		w.Bytes([]byte(s))
	}
	body, err := c.do(c.root(), "read", w.Finish())
	if err != nil {
		return nil, err
	}
	return DecodeReadReply(body, len(series))
}

// Page is a page of series and their totals, in byte order.
type Page struct {
	Series []string
	Totals []Total
	// More: another page follows; ask again after the last series.
	More bool
}

// List is the series starting with prefix, in byte order, after after
// ("" from the start), at most limit (1 to 1,024).
func (c *Client) List(prefix, after string, limit int) (Page, error) {
	if err := c.validate(); err != nil {
		return Page{}, err
	}
	if !textOK(prefix, 128) || (after != "" && !seriesOK(after)) || limit < 1 || limit > 1024 {
		return Page{}, invalid()
	}
	w := new(wire.Writer).Bytes([]byte(prefix)).Bytes([]byte(after)).U64(uint64(limit))
	body, err := c.do(c.root(), "list", w.Finish())
	if err != nil {
		return Page{}, err
	}
	return DecodeListReply(body, limit)
}

// Stats are a node's own counters (the root's, from [Client.Stats]).
type Stats struct {
	Children, BatchesApplied, RepeatsSkipped, Gaps, BatchesMissed,
	Saturations, Unconfirmed, Series, Wanted, Reached uint64
}

// Stats is the root's own counters, not collected from descendants.
func (c *Client) Stats() (Stats, error) {
	if err := c.validate(); err != nil {
		return Stats{}, err
	}
	body, err := c.do(c.root(), "stats", []byte{})
	if err != nil {
		return Stats{}, err
	}
	return DecodeStats(body)
}

// A v1 decoder reads the fields it knows, in order, and ignores every byte
// after them (a later version's optional fields); a body that ends inside
// a field is invalid.

// DecodeReadReply reads read's answer for asked series: each present (1,
// then its total) or absent (0).
func DecodeReadReply(body []byte, asked int) ([]*Total, error) {
	r := wire.NewReader(body)
	out := make([]*Total, 0, min(asked, MaxRead))
	for i := 0; i < asked; i++ {
		present, ok := r.U64()
		if !ok || present > 1 {
			return nil, invalid()
		}
		if present == 0 {
			out = append(out, nil)
			continue
		}
		t, ok := readTotal(r)
		if !ok {
			return nil, invalid()
		}
		out = append(out, &t)
	}
	return out, nil
}

func readTotal(r *wire.Reader) (Total, bool) {
	count, ok1 := r.U64()
	sum, ok2 := r.U64()
	return Total{Count: count, Sum: int64(sum)}, ok1 && ok2
}

// DecodeListReply reads list's answer for a limit: whether more follow,
// then at most limit series.
func DecodeListReply(body []byte, limit int) (Page, error) {
	r := wire.NewReader(body)
	more, ok1 := r.U64()
	n, ok2 := r.U64()
	if !ok1 || !ok2 || more > 1 || n > uint64(limit) {
		return Page{}, invalid()
	}
	p := Page{More: more == 1}
	for i := uint64(0); i < n; i++ {
		s, ok := r.Bytes()
		if !ok || !utf8.Valid(s) {
			return Page{}, invalid()
		}
		t, ok := readTotal(r)
		if !ok {
			return Page{}, invalid()
		}
		p.Series = append(p.Series, string(s))
		p.Totals = append(p.Totals, t)
	}
	return p, nil
}

// DecodeStats reads stats' answer: its ten counters in order.
func DecodeStats(body []byte) (Stats, error) {
	r := wire.NewReader(body)
	var s Stats
	for _, f := range []*uint64{&s.Children, &s.BatchesApplied, &s.RepeatsSkipped, &s.Gaps, &s.BatchesMissed,
		&s.Saturations, &s.Unconfirmed, &s.Series, &s.Wanted, &s.Reached} {
		v, ok := r.U64()
		if !ok {
			return Stats{}, invalid()
		}
		*f = v
	}
	return s, nil
}

// Package shard is the caller's side of a sharded map (ADR 0049): the
// names of a map's actors, the refusals its shards send, the routes, and
// [Admin], the operator's calls that set a map up, split and merge it,
// move a boundary, report its status and check it after a restore.
//
// The shard, keeper and directory classes are Rust or TypeScript
// ([languages]); the key-value API on a map is [kv.NewMap], which routes
// with this package. Both speak the `wasmkeep-shard/v1/` wire through the
// app's [call.Caller].
//
//	admin := shard.NewAdmin("kv", "users", wasmkeep.Caller)
//	count, err := admin.Setup(4)
//
// [languages]: https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md
// [kv.NewMap]: https://pkg.go.dev/github.com/wasmkeep/wasmkeep/sdks/go/kv#NewMap
package shard

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const (
	// Prefix is the path prefix of the map's wire.
	Prefix = "/wasmkeep-shard/v1/"
	// HintHeader is the request header with which a caller asks a shard to
	// name, in a `409 moved`, the shard the range went to. Without it a
	// shard never writes the hint (a caller of an SDK before 0.16 reads any
	// byte after the version as a malformed refusal).
	HintHeader = "x-wasmkeep-shard-hint"
	// VersionHeader is the header of an answer about a key: the map version
	// of the range that served it.
	VersionHeader = "wasmkeep-shard-version"
	// MaxShape is the most entries a map has.
	MaxShape = directory.MaxEntries
	// RetryForMs is how long a key request waits out refusals by default
	// before it reports closed.
	RetryForMs = 10_000
)

// Kind is why a call to a map failed.
type Kind uint8

const (
	// Closed: the key's range stayed closed (moving) for the whole retry
	// time.
	Closed Kind = iota + 1
	// NotBuilt: setup or a boundary move did not finish in its time; run
	// it again.
	NotBuilt
	// Busy: a change is in progress.
	Busy
	// Refused: the map or the shard refused the request (not set up, a
	// stale request, no entry at that lo, a change's refusal).
	Refused
	// Forbidden: the actor refused the caller.
	Forbidden
	// Conflict: the request was made before with other arguments.
	Conflict
	// Invalid: the request or the reply is not valid.
	Invalid
	// Storage: the actor's database failed.
	Storage
	// Call: the call failed, or the actor answered another status.
	Call
)

var kindNames = [...]string{"", "closed", "not-built", "busy", "refused", "forbidden", "conflict", "invalid", "storage", "call"}

// String is the kind's name, as the shared vectors write it.
func (k Kind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return "unknown"
}

// Error is a failed call to a map. Match a kind with errors.Is and the
// sentinels ([ErrClosed], ...), or read it with errors.As.
type Error struct {
	Kind    Kind
	Message string
}

// The sentinels, one per kind.
var (
	ErrClosed    = &Error{Kind: Closed}
	ErrNotBuilt  = &Error{Kind: NotBuilt}
	ErrBusy      = &Error{Kind: Busy}
	ErrRefused   = &Error{Kind: Refused}
	ErrForbidden = &Error{Kind: Forbidden}
	ErrConflict  = &Error{Kind: Conflict}
	ErrInvalid   = &Error{Kind: Invalid}
	ErrStorage   = &Error{Kind: Storage}
	ErrCall      = &Error{Kind: Call}
)

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Kind.String()
	}
	return e.Message
}

// Is matches any error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

func errorOf(kind Kind, message string) error { return &Error{Kind: kind, Message: message} }

func invalid() error { return errorOf(Invalid, "invalid shard request or reply") }

// AnswerError is the error of an admin call's answer other than 200.
func AnswerError(status uint16, body []byte) error {
	text := wire.Lossy(body)
	switch status {
	case 400:
		return errorOf(Invalid, text)
	case 403:
		return errorOf(Forbidden, text)
	case 409:
		switch {
		case strings.HasPrefix(text, "busy"):
			return errorOf(Busy, text)
		case strings.HasPrefix(text, "conflict"):
			return errorOf(Conflict, text)
		}
		return errorOf(Refused, text)
	}
	return errorOf(Call, "answered "+strconv.Itoa(int(status))+": "+text)
}

// ---------------------------------------------------------------- names

// Names are a map's actors: the keeper `<class>/<map>`, the shards
// `<class>/<map>.<n>`, and its directory `<directory class>/shard:<map>`.
type Names struct {
	Class, Map, DirectoryClass string
}

// NewNames are the names of map with shard class class and the directory
// class `directory`.
func NewNames(class, m string) Names {
	return Names{Class: class, Map: m, DirectoryClass: "directory"}
}

func mapOK(s string) bool {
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

func classOK(s string) bool {
	if s == "" || len(s) > 256 || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r == '/' || r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

// Validate checks the names: a map of `a-z`, `0-9`, `_`, `-` (at most 48)
// and classes without `/` or control characters.
func (n Names) Validate() error {
	if !mapOK(n.Map) || !classOK(n.Class) || !classOK(n.DirectoryClass) {
		return invalid()
	}
	return nil
}

// Shard is shard number i's address.
func (n Names) Shard(i uint64) string {
	return n.Class + "/" + n.Map + "." + strconv.FormatUint(i, 10)
}

// Keeper is the map's keeper's address.
func (n Names) Keeper() string { return n.Class + "/" + n.Map }

// Directory is the map's directory's address.
func (n Names) Directory() string { return n.DirectoryClass + "/shard:" + n.Map }

// Operator is the address of the one actor that checks and repairs the map.
func (n Names) Operator() string { return "operator/" + n.Map }

// ShardNumber is the number of the shard of this map at address; false if
// address is not one (a number in canonical decimal, at most 2^63 - 1).
func (n Names) ShardNumber(address string) (uint64, bool) {
	s, ok := strings.CutPrefix(address, n.Keeper()+".")
	if !ok || s == "" || len(s) > 19 || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	var v uint64
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		v = v*10 + uint64(s[i]-'0')
	}
	if v > 1<<63-1 {
		return 0, false
	}
	return v, true
}

// ------------------------------------------------------------- refusals

// Refusal is a shard's refusal of a key: Moved (the key is not its; read
// the map) or, when not Moved, closed (its range is moving; wait DelayMs).
type Refusal struct {
	Moved bool
	// Version is the shard's map version, for Moved.
	Version uint64
	// Hint is the shard the range went to, when a Moved names it (advice).
	Hint string
	// DelayMs is how long to wait, for a closed range.
	DelayMs uint64
}

// ParseRefusal reads a refusal from a shard's answer, with the hint of a
// `409 moved` when it carries one. A 409 or 503 without the shard's tag (a
// key-value conflict, the host's own 503) is not one: it is the request's
// answer. Bytes after the fields this version knows are ignored, and a hint
// that is empty, cut off or not text is no hint.
func ParseRefusal(status uint16, body []byte) (Refusal, bool) {
	r := wire.NewReader(body)
	tag, ok1 := r.Bytes()
	n, ok2 := r.U64()
	if !ok1 || !ok2 {
		return Refusal{}, false
	}
	if status == 409 && string(tag) == "moved" {
		a := Refusal{Moved: true, Version: n}
		if h, ok := r.Bytes(); ok && len(h) > 0 && utf8.Valid(h) {
			a.Hint = string(h)
		}
		return a, true
	}
	if status == 503 && string(tag) == "closed" {
		return Refusal{DelayMs: n}, true
	}
	return Refusal{}, false
}

// FollowsHint reports whether a caller goes to the shard a `409 moved`
// from refusedBy names: another shard of the same map. The hint is advice;
// the shard it names checks its own rows as for any request.
func FollowsHint(names Names, refusedBy, hint string) bool {
	_, ok := names.ShardNumber(hint)
	return hint != refusedBy && ok
}

// ---------------------------------------------------------------- shape

// CheckShape checks a shard count: 1 to [MaxShape].
func CheckShape(n uint64) error {
	if n < 1 || n > MaxShape {
		return invalid()
	}
	return nil
}

// ShapeShard is the shard the route Shape(n) picks for a point: the shard
// setup(n) gives the point to (shard-vectors.txt).
func ShapeShard(n uint64, p uint64) (uint64, error) {
	if err := CheckShape(n); err != nil {
		return 0, err
	}
	owner := uint64(0)
	for j := uint(0); j < 63; j++ {
		i := uint64(0)
		if j > 0 {
			i = p >> (64 - j)
		}
		cut := (uint64(1) << j) + i
		if cut >= n {
			break
		}
		if (p>>(63-j))&1 == 1 {
			owner = cut
		}
	}
	return owner, nil
}

func width(e directory.Entry) (hi, lo uint64) {
	// The width of [Lo, Hi) as a 65-bit number: (carry, low 64 bits).
	if e.Unbounded {
		if e.Lo == 0 {
			return 1, 0
		}
		return 0, -e.Lo
	}
	return 0, e.Hi - e.Lo
}

// WidestCut is the split setup makes next: the widest entry of at least
// two points (the lowest of equals), cut in its middle. False when no
// entry can be cut.
func WidestCut(m directory.Map) (lo, at uint64, ok bool) {
	var best directory.Entry
	var bh, bl uint64
	for _, e := range m.Entries {
		h, l := width(e)
		if h == 0 && l < 2 {
			continue
		}
		if !ok || h > bh || (h == bh && l > bl) {
			best, bh, bl, ok = e, h, l, true
		}
	}
	if !ok {
		return 0, 0, false
	}
	// (lo + hi) / 2 without overflow: lo + width / 2.
	half := bl>>1 | bh<<63
	return best.Lo, best.Lo + half, true
}

// --------------------------------------------------------------- routes

// Route decides where a key request goes first. Build one with [Shape],
// [Snapshot] or [Directory]. Whatever the route, a shard checks its own
// rows; a wrong guess costs a refusal and a read of the map.
type Route struct {
	kind     routeKind
	shape    uint64
	snapshot *directory.Map
}

type routeKind uint8

const (
	routeDirectory routeKind = iota
	routeShape
	routeSnapshot
)

// Shape(n) guesses the shard setup(n) gave the key, with no call: right
// until the map is split or merged.
func Shape(n uint64) Route { return Route{kind: routeShape, shape: n} }

// Snapshot routes by a copy of the map, refreshed from the directory when
// a shard says the map moved past it.
func Snapshot(m directory.Map) Route {
	c := m
	c.Entries = append([]directory.Entry(nil), m.Entries...)
	return Route{kind: routeSnapshot, snapshot: &c}
}

// Directory asks the directory for each key's shard: one more call per
// request (the default).
func Directory() Route { return Route{} }

// Io is what the refusal loop reads and waits with: the clock, a sleep,
// randomness for the jitter, and the directory.
type Io struct {
	NowMs   func() uint64
	SleepMs func(uint64)
	Random  func() uint64
	Lookup  func(p uint64) (directory.Entry, uint64, error)
	Entries func() (directory.Map, error)
}

// LiveIo is the clock, sleep and randomness of the runtime, and the
// map's directory reached through dir.
func LiveIo(dir *directory.Client) Io {
	return Io{
		NowMs:   func() uint64 { return uint64(time.Now().UnixMilli()) },
		SleepMs: func(ms uint64) { time.Sleep(time.Duration(ms) * time.Millisecond) },
		Random:  rand.Uint64,
		Lookup: func(p uint64) (directory.Entry, uint64, error) {
			e, v, err := dir.Lookup(p)
			if err != nil {
				return e, v, errorOf(Call, "directory: "+err.Error())
			}
			return e, v, nil
		},
		Entries: func() (directory.Map, error) {
			m, err := dir.Entries()
			if err != nil {
				return m, errorOf(Call, "directory: "+err.Error())
			}
			return m, nil
		},
	}
}

// TargetOf checks that the map names a shard of this map.
func TargetOf(names Names, target string) (string, error) {
	if _, ok := names.ShardNumber(target); !ok {
		return "", errorOf(Invalid, "the map names "+target+", not a shard of it")
	}
	return target, nil
}

// Attempt is one send of a key request to a shard: the request's answer
// (served true), or the shard's refusal. An error ends the request: a
// failed call is never sent again.
type Attempt func(target string) (served bool, refusal Refusal, err error)

// Routed sends a key request at point p by route, and follows the map
// through the shards' refusals for at most retryForMs: only a refusal (the
// shard proves it did not run the request) is retried. A `moved` naming
// another shard of the map is followed once per request (advice). A moved
// past the map version this route knows reads the map again at once;
// otherwise the loop waits (a closed range's delay, capped, with jitter
// and a backoff to 800 ms), reads the map and tries again, until the time
// is up: then [Closed]. snapshot is the route's map, updated in place when
// the loop reads it.
func Routed(names Names, route *Route, p uint64, retryForMs uint64, io Io, attempt Attempt) error {
	if err := names.Validate(); err != nil {
		return err
	}
	deadline := SatAdd(io.NowMs(), retryForMs)
	read := func() (string, *uint64, error) {
		if route.kind == routeSnapshot {
			m, err := io.Entries()
			if err != nil {
				return "", nil, err
			}
			route.snapshot = &m
			e, ok := m.Lookup(p)
			if !ok {
				return "", nil, invalid()
			}
			t, err := TargetOf(names, e.Target)
			v := m.Version
			return t, &v, err
		}
		e, v, err := io.Lookup(p)
		if err != nil {
			return "", nil, err
		}
		t, err := TargetOf(names, e.Target)
		return t, &v, err
	}
	var target string
	var known *uint64
	var err error
	switch {
	case route.kind == routeShape:
		n, err := ShapeShard(route.shape, p)
		if err != nil {
			return err
		}
		target = names.Shard(n)
	case route.kind == routeSnapshot && route.snapshot != nil:
		e, ok := route.snapshot.Lookup(p)
		if !ok {
			return invalid()
		}
		if target, err = TargetOf(names, e.Target); err != nil {
			return err
		}
		v := route.snapshot.Version
		known = &v
	default:
		if target, known, err = read(); err != nil {
			return err
		}
	}
	wait, justRead, hinted, first := uint64(50), false, false, true
	for {
		// The retry time bounds every attempt after the first, whatever led
		// to it (a hint, a read of the map, a wait).
		if !first && io.NowMs() >= deadline {
			return errorOf(Closed, "closed")
		}
		first = false
		served, a, err := attempt(target)
		if err != nil || served {
			return err
		}
		// The hint, once per request: the shard it names checks its own rows.
		if a.Moved && a.Hint != "" && !hinted && FollowsHint(names, target, a.Hint) {
			hinted = true
			target = a.Hint
			continue
		}
		if a.Moved && !justRead && route.kind != routeDirectory && (known == nil || *known < a.Version) {
			if target, known, err = read(); err != nil {
				return err
			}
			justRead = true
			continue
		}
		now := io.NowMs()
		if now >= deadline {
			return errorOf(Closed, "closed")
		}
		jitter := io.Random() % (wait/2 + 1)
		delay := uint64(0)
		if !a.Moved {
			delay = min(a.DelayMs, 800)
		}
		io.SleepMs(min(max(wait/2+jitter, delay), deadline-now))
		wait = min(wait*2, 800)
		if target, known, err = read(); err != nil {
			return err
		}
		justRead = false
	}
}

// SatAdd is a + b, or the largest uint64 when it would wrap (a deadline
// from a very long retry time).
func SatAdd(a, b uint64) uint64 {
	if a+b < a {
		return ^uint64(0)
	}
	return a + b
}

package shard

import (
	"bytes"
	"errors"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const (
	// MaxChecked is the most shards [Admin.Check] visits.
	MaxChecked = 65535
	// setupForMs is how long one Setup or MoveBoundary call works before
	// it answers NotBuilt.
	setupForMs = 20_000
)

// Admin is the operator's and the app's calls on a map. Expose them only
// behind the application's access rule. Not safe for concurrent use.
type Admin struct {
	names Names
	call  call.Caller
	io    Io
}

// NewAdmin is the admin of map (`a-z`, `0-9`, `_`, `-`, at most 48) of the
// shard class class, with the directory class `directory`, through c.
func NewAdmin(class, m string, c call.Caller) *Admin {
	a := &Admin{names: NewNames(class, m), call: c}
	a.io = LiveIo(directory.New(a.names.Directory(), c))
	return a
}

// WithDirectoryClass sets the directory class. Returns the admin.
func (a *Admin) WithDirectoryClass(class string) *Admin {
	a.names.DirectoryClass = class
	io := LiveIo(directory.New(a.names.Directory(), a.call))
	io.NowMs, io.SleepMs, io.Random = a.io.NowMs, a.io.SleepMs, a.io.Random
	a.io = io
	return a
}

// WithIo replaces the clock, the sleep, the randomness and the directory
// (for tests). Returns the admin.
func (a *Admin) WithIo(io Io) *Admin { a.io = io; return a }

// Names are the map's actors.
func (a *Admin) Names() Names { return a.names }

func (a *Admin) do(address, op string, body []byte) ([]byte, error) {
	if body == nil {
		body = []byte{}
	}
	status, reply, err := a.call(address, "POST", Prefix+op, [][2]string{}, body)
	if err != nil {
		return nil, errorOf(Call, err.Error())
	}
	if status != 200 {
		return nil, AnswerError(status, reply)
	}
	return reply, nil
}

// Entries is the map, from its directory.
func (a *Admin) Entries() (directory.Map, error) {
	if err := a.names.Validate(); err != nil {
		return directory.Map{}, err
	}
	return a.io.Entries()
}

func (a *Admin) keeperStatus() (KeeperStatus, error) {
	// The body asks a keeper of 0.19 for all that it says; one before it reads none.
	b, err := a.do(a.names.Keeper(), "status", new(wire.Writer).U64(19).Finish())
	if err != nil {
		return KeeperStatus{}, err
	}
	return DecodeKeeperStatus(b)
}

func (a *Admin) shardStatus(address string) (ShardStatus, error) {
	b, err := a.do(address, "status", nil)
	if err != nil {
		return ShardStatus{}, err
	}
	return DecodeShardStatus(b)
}

func (a *Admin) inspect(address string) (ShardView, error) {
	b, err := a.do(address, "inspect", nil)
	if err != nil {
		return ShardView{}, err
	}
	return DecodeShardView(b)
}

// ShardSize is a shard's rows and their bytes, as status reports it (nil:
// the shard did not answer, or its store does not count).
type ShardSize struct {
	Shard       string
	Rows, Bytes *uint64
}

// Status is the keeper's view (the change in progress, the last 64
// changes), the source's, and the size of each shard the map names.
type Status struct {
	Keeper KeeperStatus
	Source *ShardStatus
	Shards []ShardSize
}

// Summary is what the keeper and the directory hold: the change in
// progress, the last 64 changes, and the published map.
type Summary struct {
	Keeper KeeperStatus
	Map    directory.Map
	// Auto is the keeper's policy: off, on with what its last reading
	// found, or stopped with the reason. A keeper before 0.17 reads as off.
	Auto AutoStatus
}

// SourceSummary is Summary and the source's view of the change in
// progress.
type SourceSummary struct {
	Keeper KeeperStatus
	Map    directory.Map
	Source *ShardStatus
}

// Summary reads the keeper and the directory: two calls, neither to a
// shard, so it stays cheap to poll while the shards are loaded or one of
// them is copying a range. The two are read one after the other, so around
// a commit they can each be on either side of it. Source adds the source's
// view, Status that and every shard's size.
func (a *Admin) Summary() (Summary, error) {
	if err := a.names.Validate(); err != nil {
		return Summary{}, err
	}
	k, err := a.keeperStatus()
	if err != nil {
		return Summary{}, err
	}
	m, err := a.Entries()
	if err != nil {
		return Summary{}, err
	}
	auto, err := a.sendAuto("policy", nil)
	if err != nil {
		return Summary{}, err
	}
	return Summary{Keeper: k, Map: m, Auto: auto}, nil
}

// Source reads Summary and the source's view of the change in progress:
// one call more, to the source, which answers between two events of the
// change (so it can wait for one page). No size is counted.
func (a *Admin) Source() (SourceSummary, error) {
	if err := a.names.Validate(); err != nil {
		return SourceSummary{}, err
	}
	k, err := a.keeperStatus()
	if err != nil {
		return SourceSummary{}, err
	}
	s := SourceSummary{Keeper: k}
	if k.Current != nil {
		src, err := a.shardStatus(k.Current.Source)
		if err != nil {
			return SourceSummary{}, err
		}
		s.Source = &src
	}
	if s.Map, err = a.Entries(); err != nil {
		return SourceSummary{}, err
	}
	return s, nil
}

// Sizes reads the rows and bytes of each shard the map names (in the map's
// order): one call per shard, each of which counts its rows (a scan of its
// store). For an operator, not for a poller under load.
func (a *Admin) Sizes() ([]ShardSize, error) {
	if err := a.names.Validate(); err != nil {
		return nil, err
	}
	m, err := a.Entries()
	if err != nil {
		return nil, err
	}
	return a.sizesOf(m)
}

func (a *Admin) sizesOf(m directory.Map) ([]ShardSize, error) {
	var shards []ShardSize
	seen := map[string]bool{}
	for _, e := range m.Entries {
		if seen[e.Target] {
			continue
		}
		seen[e.Target] = true
		size := ShardSize{Shard: e.Target}
		// A shard of an SDK before 0.16 has no inspect: no size.
		if v, err := a.inspect(e.Target); err == nil {
			if rows, b, ok := v.Size(); ok {
				size.Rows, size.Bytes = &rows, &b
			}
		} else if !isShardError(err) {
			return nil, err
		}
		shards = append(shards, size)
	}
	return shards, nil
}

// Status reads the keeper, the source of the change in progress, and each
// shard the map names (in the map's order): Source and Sizes. Every shard
// is asked, so a poller under load should call Summary or Source.
func (a *Admin) Status() (Status, error) {
	src, err := a.Source()
	if err != nil {
		return Status{}, err
	}
	shards, err := a.sizesOf(src.Map)
	if err != nil {
		return Status{}, err
	}
	return Status{Keeper: src.Keeper, Source: src.Source, Shards: shards}, nil
}

func isShardError(err error) bool {
	_, ok := err.(*Error)
	return ok
}

// Cancel asks the source of the change in progress to cancel it; false if
// none is in progress. After an error it is not known whether the change is
// cancelled: read Status before you call it again. The second call is for the
// change that is in progress then, which can be another.
func (a *Admin) Cancel() (bool, error) {
	k, err := a.keeperStatus()
	if err != nil || k.Current == nil {
		return false, err
	}
	_, err = a.do(k.Current.Source, "cancel", new(wire.Writer).U64(k.Current.Op).Bytes(nil).Finish())
	return err == nil, err
}

func (a *Admin) entryAt(lo uint64) (directory.Entry, error) {
	m, err := a.Entries()
	if err != nil {
		return directory.Entry{}, err
	}
	for _, e := range m.Entries {
		if e.Lo == lo {
			return e, nil
		}
	}
	return directory.Entry{}, errorOf(Refused, "the map has no entry at that lo")
}

// Split starts splitting the entry at lo at at (lo < at < its end), and
// returns the change's op once the keeper granted it.
func (a *Admin) Split(lo, at uint64) (uint64, error) {
	e, err := a.entryAt(lo)
	if err != nil {
		return 0, err
	}
	if at <= lo || (!e.Unbounded && at >= e.Hi) {
		return 0, invalid()
	}
	return a.start(e, Ask{Span: Span{Lo: lo, Hi: e.Hi, Unbounded: e.Unbounded}, At: at})
}

// Merge starts merging the entry at lo into its left neighbour (keepRight:
// the merged entry is this entry's shard's), and returns the change's op
// once the keeper granted it.
func (a *Admin) Merge(lo uint64, keepRight bool) (uint64, error) {
	e, err := a.entryAt(lo)
	if err != nil {
		return 0, err
	}
	return a.start(e, Ask{Span: Span{Lo: lo, Hi: e.Hi, Unbounded: e.Unbounded}, Merge: true, KeepRight: keepRight})
}

func (a *Admin) start(e directory.Entry, ask Ask) (uint64, error) {
	if _, err := TargetOf(a.names, e.Target); err != nil {
		return 0, err
	}
	b, err := a.do(e.Target, "start", EncodeAsk(ask))
	if err != nil {
		return 0, err
	}
	r := newReader(b)
	request := r.bytes()
	if r.bad {
		return 0, invalid()
	}
	deadline := a.io.NowMs() + RetryForMs
	for {
		s, err := a.shardStatus(e.Target)
		if err != nil {
			return 0, err
		}
		if c := s.Change; c != nil && bytes.Equal(c.Request, request) && c.Op != nil {
			return *c.Op, nil
		}
		for _, o := range s.Outcomes {
			if !bytes.Equal(o.Request, request) {
				continue
			}
			if o.Op != nil && o.Result == "done" {
				return *o.Op, nil
			}
			if strings.HasPrefix(o.Result, "refused: busy") {
				return 0, errorOf(Busy, o.Result)
			}
			return 0, errorOf(Refused, o.Result)
		}
		if a.io.NowMs() >= deadline {
			return 0, errorOf(Call, "the change was not granted in time")
		}
		a.io.SleepMs(20)
	}
}

// waitWhile waits while the keeper's change in progress is op, until
// deadline.
func (a *Admin) waitWhile(op uint64, deadline uint64) error {
	for {
		k, err := a.keeperStatus()
		if err != nil {
			return err
		}
		if k.Current == nil || k.Current.Op != op || a.io.NowMs() >= deadline {
			return nil
		}
		a.io.SleepMs(20)
	}
}

// askFirstShard begins the answer of a keeper of 0.19 that has no map yet, over
// one that looks new (ADR 0058, section 4): nothing is stored.
const askFirstShard = "ask the first shard whether the map has lived"

// setUp has the keeper set the map up, and is its answer. The keeper may want to
// know first whether the map has lived, which the first shard says. It is asked
// from here: the keeper and that shard would wait for each other.
func (a *Admin) setUp(n uint64) ([]byte, error) {
	body := func() *wire.Writer {
		return new(wire.Writer).U64(n).Bytes([]byte(a.names.DirectoryClass))
	}
	b, err := a.do(a.names.Keeper(), "setup", body().Finish())
	var e *Error
	if !errors.As(err, &e) || e.Kind != Refused || !strings.HasPrefix(e.Message, askFirstShard) {
		return b, err
	}
	status, reply, err := a.call(a.names.Shard(0), "POST", Prefix+"lived", [][2]string{}, []byte{})
	if err != nil {
		return nil, errorOf(Call, err.Error())
	}
	// One of code from before the question: not known, so it has.
	lived := uint64(1)
	switch status {
	case 200:
		r := newReader(reply)
		if r.num() == 0 {
			lived = 0
		}
		if r.bad {
			return nil, invalid()
		}
	case 404:
	default:
		return nil, AnswerError(status, reply)
	}
	return a.do(a.names.Keeper(), "setup", body().U64(lived).Finish())
}

// Setup sets the map up with n shards (1 to [MaxShape]): the keeper
// writes the first entry, then setup splits the widest entry until the map
// has n. Waits for each split; [NotBuilt] if it did not finish in this
// call's time (run it again, it goes on). Returns the entry count.
func (a *Admin) Setup(n uint64) (uint64, error) {
	if err := a.names.Validate(); err != nil {
		return 0, err
	}
	if err := CheckShape(n); err != nil {
		return 0, err
	}
	b, err := a.setUp(n)
	if err != nil {
		return 0, err
	}
	r := newReader(b)
	have := r.num()
	if r.bad {
		return 0, invalid()
	}
	deadline := a.io.NowMs() + setupForMs
	for have < n {
		k, err := a.keeperStatus()
		if err != nil {
			return 0, err
		}
		var op uint64
		if k.Current != nil {
			op = k.Current.Op
		} else {
			m, err := a.Entries()
			if err != nil {
				return 0, err
			}
			lo, at, ok := WidestCut(m)
			if !ok {
				return 0, invalid()
			}
			if op, err = a.Split(lo, at); err != nil {
				return 0, err
			}
		}
		if err := a.waitWhile(op, deadline); err != nil {
			return 0, err
		}
		m, err := a.Entries()
		if err != nil {
			return 0, err
		}
		have = uint64(len(m.Entries))
		if a.io.NowMs() >= deadline && have < n {
			break
		}
	}
	if have < n {
		return 0, errorOf(NotBuilt, "the map has "+strconv.FormatUint(have, 10)+" of "+strconv.FormatUint(n, 10)+" entries; run setup again")
	}
	return have, nil
}

// BoundaryStep is the next step of a boundary move: done, a split of the
// entry at Lo at At, or a merge of the entry at Lo into its left
// neighbour.
type BoundaryStep struct {
	Done      bool
	Merge     bool
	Lo, At    uint64
	KeepRight bool
}

// NextBoundaryStep is the next step of moving the boundary at the end of
// the entry at lo to at, from the map and the keeper's last change (last:
// its source and target, nil if none). Moving it left is a split of the
// entry at lo at at, then a merge of the new entry into its right
// neighbour; moving it right is a split of the next entry at at, then a
// merge of its lower part into the entry at lo. After the first half of a
// left move the map looks like a plain split; it is told apart by the
// keeper's last change (the entry at lo's shard gave the entry at at its
// range) and by a right neighbour of the entry at at.
func NextBoundaryStep(m directory.Map, last *[2]string, lo, at uint64) (BoundaryStep, error) {
	i := -1
	for j, e := range m.Entries {
		if e.Lo == lo {
			i = j
			break
		}
	}
	if i < 0 {
		return BoundaryStep{}, errorOf(Refused, "the map has no entry at that lo")
	}
	e := m.Entries[i]
	if e.Unbounded {
		return BoundaryStep{}, errorOf(Invalid, "the last entry has no boundary after it")
	}
	if i+1 >= len(m.Entries) {
		return BoundaryStep{}, invalid()
	}
	b, next := e.Hi, m.Entries[i+1]
	if at <= lo || (!next.Unbounded && at > next.Hi) {
		return BoundaryStep{}, errorOf(Invalid, "at must lie above lo and at most at the next entry's end")
	}
	if at == b {
		pending := last != nil && last[0] == e.Target && last[1] == next.Target && i+2 < len(m.Entries)
		if pending {
			return BoundaryStep{Merge: true, Lo: at, KeepRight: true}, nil
		}
		return BoundaryStep{Done: true}, nil
	}
	if at < b {
		return BoundaryStep{Lo: lo, At: at}, nil
	}
	if !next.Unbounded && next.Hi == at {
		return BoundaryStep{Merge: true, Lo: b}, nil
	}
	return BoundaryStep{Lo: b, At: at}, nil
}

// MoveBoundary moves the boundary at the end of the entry at lo to at: a
// split and a merge, one after the other (lo < at, and at at most the next
// entry's end). Waits for each; returns once the entry at lo ends at at
// and the entry after it starts there. Run again, it reads the map and the
// keeper's last change and goes on; [NotBuilt] if it did not finish in this
// call's time.
func (a *Admin) MoveBoundary(lo, at uint64) error {
	if err := a.names.Validate(); err != nil {
		return err
	}
	deadline := a.io.NowMs() + setupForMs
	for {
		k, err := a.keeperStatus()
		if err != nil {
			return err
		}
		if k.Current != nil {
			if err := a.waitWhile(k.Current.Op, deadline); err != nil {
				return err
			}
		} else {
			m, err := a.Entries()
			if err != nil {
				return err
			}
			var last *Granted
			for i := range k.Changes {
				if last == nil || k.Changes[i].Op > last.Op {
					last = &k.Changes[i]
				}
			}
			var pair *[2]string
			if last != nil {
				pair = &[2]string{last.Source, last.Target}
			}
			step, err := NextBoundaryStep(m, pair, lo, at)
			if err != nil || step.Done {
				return err
			}
			var op uint64
			if step.Merge {
				op, err = a.Merge(step.Lo, step.KeepRight)
			} else {
				op, err = a.Split(step.Lo, step.At)
			}
			if err != nil {
				return err
			}
			if err := a.waitWhile(op, deadline); err != nil {
				return err
			}
		}
		if a.io.NowMs() >= deadline {
			return errorOf(NotBuilt, "the boundary is still moving; run MoveBoundary again")
		}
	}
}

// Report is what [Admin.Check] found (ADR 0049, section 9).
type Report struct {
	// Highest is the highest shard number given (nil: none).
	Highest *uint64
	Lines   []Line
	// Shards is each shard of 0 to the highest, as read (nil: silent).
	Shards []*ShardView
	// Keeper and Map are what was read (nil: silent).
	Keeper *KeeperStatus
	Map    *directory.Map
}

// Clean reports whether the report is clean: only when the highest shard
// number was given and no line makes it unclean; a silent shard, keeper or
// directory is such a line.
func (r Report) Clean() bool { return ReportClean(r.Highest, r.Lines) }

// ReportClean is whether lines make a clean report for highest.
func ReportClean(highest *uint64, lines []Line) bool {
	if highest == nil {
		return false
	}
	for _, l := range lines {
		if l.Blocks() {
			return false
		}
	}
	return true
}

// Check reads, after a restore (ADR 0049, section 9), shards 0 to highest
// (the highest shard number the bucket holds, from a listing of the shard
// class's actors: `wasmkeep actor list`; nil: the shards the map names),
// the keeper and the directory, and reports each range served by two
// shards, by none, held incoming, or held by a shard the directory does
// not name. The report is never clean without highest, or with a shard,
// the keeper or the directory silent. Reads only; a shard number above the
// real highest is created as an empty actor.
func (a *Admin) Check(highest *uint64) (Report, error) {
	if err := a.names.Validate(); err != nil {
		return Report{}, err
	}
	if highest != nil && *highest > MaxChecked {
		return Report{}, errorOf(Invalid, "check visits at most 65535 shards")
	}
	var rep Report
	rep.Highest = highest
	if k, err := a.keeperStatus(); err == nil {
		rep.Keeper = &k
	} else if !isShardError(err) {
		return Report{}, err
	}
	if m, err := a.Entries(); err == nil {
		rep.Map = &m
	} else if !isShardError(err) {
		return Report{}, err
	}
	// Without the number, the shards the map names are read, and the
	// report says the inventory is unknown.
	visit, has := uint64(0), false
	if highest != nil {
		visit, has = *highest, true
	} else if rep.Map != nil {
		for _, e := range rep.Map.Entries {
			if n, ok := a.names.ShardNumber(e.Target); ok && (!has || n > visit) {
				visit, has = n, true
			}
		}
		has = has && visit <= MaxChecked
	}
	if has {
		for n := uint64(0); n <= visit; n++ {
			if v, err := a.inspect(a.names.Shard(n)); err == nil {
				rep.Shards = append(rep.Shards, &v)
			} else if isShardError(err) {
				rep.Shards = append(rep.Shards, nil)
			} else {
				return Report{}, err
			}
		}
	}
	rep.Lines = Analyze(a.names, highest, rep.Shards, rep.Keeper, rep.Map)
	return rep, nil
}

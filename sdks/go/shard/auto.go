package shard

import (
	"strconv"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// A map that reshards itself, by size (ADR 0049, amendment of 2026-12-18).
// The keeper that runs the policy is the Rust SDK's; these are the
// operator's calls on it.

const (
	// MinIntervalMs and MaxIntervalMs bound the interval Admin.Auto accepts.
	MinIntervalMs = 60_000
	MaxIntervalMs = 3_600_000
	// MinSplitAbove is the least SplitAbove Admin.Auto accepts.
	MinSplitAbove = 1 << 20
	maxEntries    = 64
)

// Policy is when the keeper splits or merges a shard. MinShards and
// MaxNumbers 0 ask for the keeper's defaults: the map's entry count, and
// four times MaxShards.
type Policy struct {
	IntervalMs  uint64
	SplitAbove  uint64
	MergeBelow  uint64
	MergeAfter  uint64
	GapMs       uint64
	MaxShards   uint64
	MinShards   uint64
	ReopenLimit uint64
	MaxNumbers  uint64
}

// DefaultPolicy is the ADR's default policy.
func DefaultPolicy() Policy {
	return Policy{IntervalMs: 300_000, SplitAbove: 64 << 20, MergeBelow: 16 << 20, MergeAfter: 6, GapMs: 600_000, MaxShards: 64, ReopenLimit: 3}
}

func (p Policy) fields() []uint64 {
	return []uint64{p.IntervalMs, p.SplitAbove, p.MergeBelow, p.MergeAfter, p.GapMs, p.MaxShards, p.MinShards, p.ReopenLimit, p.MaxNumbers}
}

func readPolicy(r *reader) Policy {
	return Policy{IntervalMs: r.num(), SplitAbove: r.num(), MergeBelow: r.num(), MergeAfter: r.num(), GapMs: r.num(), MaxShards: r.num(), MinShards: r.num(), ReopenLimit: r.num(), MaxNumbers: r.num()}
}

// Shape is why the policy could flap or is out of shape, or "": none
// flaps when MergeBelow is at most half of SplitAbove.
func (p Policy) Shape() string {
	switch {
	case p.SplitAbove == 0 || p.MergeBelow > p.SplitAbove/2:
		return "merge_below must be at most half of split_above"
	case p.MergeAfter == 0 || p.ReopenLimit == 0 || p.IntervalMs == 0:
		return "merge_after, reopen_limit and interval must be above 0"
	case p.GapMs < p.IntervalMs:
		return "gap must be at least one interval"
	case p.MaxShards == 0 || p.MaxShards > maxEntries:
		return "max_shards must be 1 to " + strconv.Itoa(maxEntries)
	case p.MinShards > p.MaxShards:
		return "min_shards must be at most max_shards"
	case p.MaxNumbers != 0 && p.MaxNumbers < p.MaxShards:
		return "max_numbers must be at least max_shards"
	}
	return ""
}

// Check is Shape and the floors Admin.Auto asks for.
func (p Policy) Check() string {
	if s := p.Shape(); s != "" {
		return s
	}
	if p.IntervalMs < MinIntervalMs || p.IntervalMs > MaxIntervalMs {
		return "interval must be 1 min to 1 h"
	}
	if p.SplitAbove < MinSplitAbove {
		return "split_above must be at least 1 MiB"
	}
	return ""
}

// EncodeAuto is auto's request: a policy, or off (nil).
func EncodeAuto(p *Policy) []byte {
	w := new(wire.Writer)
	if p == nil {
		return w.U64(0).Finish()
	}
	w.U64(1)
	for _, f := range p.fields() {
		w.U64(f)
	}
	return w.Finish()
}

// AutoStatus is the keeper's policy: State "off", "on" or "stopped" (with
// the Reason, the check Line that stopped it, and when), the policy, when
// the last reading ran (0: never) and what it found.
type AutoStatus struct {
	State     string
	Reason    string
	Line      string
	StoppedAt uint64
	Policy    *Policy
	LastAt    uint64
	Found     string
}

// DecodeAutoStatus reads the keeper's policy answer.
func DecodeAutoStatus(body []byte) (AutoStatus, error) {
	r := newReader(body)
	var s AutoStatus
	state := r.num()
	s.Reason, s.Line, s.StoppedAt = r.text(), r.text(), r.num()
	switch state {
	case 0:
		s.State = "off"
	case 1:
		s.State = "on"
	case 2:
		s.State = "stopped"
	default:
		return AutoStatus{}, invalid()
	}
	switch r.num() {
	case 0:
	case 1:
		p := readPolicy(r)
		s.Policy = &p
	default:
		return AutoStatus{}, invalid()
	}
	s.LastAt, s.Found = r.num(), r.text()
	if r.bad {
		return AutoStatus{}, invalid()
	}
	return s, nil
}

// Policy reads the keeper's policy: one call, to the keeper. A keeper
// before 0.17 has no policy route and is read as off.
func (a *Admin) Policy() (AutoStatus, error) {
	if err := a.names.Validate(); err != nil {
		return AutoStatus{}, err
	}
	return a.sendAuto("policy", nil)
}

// Auto gives the map a policy: its keeper then reads every shard's size at
// each interval and splits a shard above SplitAbove, or merges two small
// neighbours, one change at a time, as an operator would. It stops, and
// Summary says why, rather than insist; only this call starts it again.
// [Invalid] out of its bounds; [Refused] when a shard reports no size or
// the keeper has no policy (a class on an SDK without one).
func (a *Admin) Auto(p Policy) (AutoStatus, error) {
	if err := a.names.Validate(); err != nil {
		return AutoStatus{}, err
	}
	if why := p.Check(); why != "" {
		return AutoStatus{}, errorOf(Invalid, why)
	}
	m, err := a.Entries()
	if err != nil {
		return AutoStatus{}, err
	}
	if len(m.Entries) > 0 {
		first := m.Entries[0].Target
		v, err := a.inspect(first)
		if err != nil {
			return AutoStatus{}, err
		}
		if _, _, ok := v.Size(); !ok {
			return AutoStatus{}, errorOf(Refused, first+" reports no size: a map whose store counts no bytes cannot have a policy")
		}
		// And names where to cut: a shard before 0.17 has no middle route.
		e := m.Entries[0]
		w := new(wire.Writer).U64(e.Lo)
		if e.Unbounded {
			w.U64(0).U64(0)
		} else {
			w.U64(1).U64(e.Hi)
		}
		status, _, err := a.call(first, "POST", Prefix+"middle", [][2]string{}, w.Finish())
		if err != nil {
			return AutoStatus{}, errorOf(Call, err.Error())
		}
		if status == 404 || status == 501 {
			return AutoStatus{}, errorOf(Refused, first+" names no middle: its class runs an SDK before 0.17, or its store cannot split")
		}
	}
	return a.sendAuto("auto", EncodeAuto(&p))
}

// AutoOff turns the policy off. A change it started finishes, unless
// cancelled.
func (a *Admin) AutoOff() (AutoStatus, error) {
	if err := a.names.Validate(); err != nil {
		return AutoStatus{}, err
	}
	return a.sendAuto("auto", EncodeAuto(nil))
}

func (a *Admin) sendAuto(op string, body []byte) (AutoStatus, error) {
	if body == nil {
		body = []byte{}
	}
	status, reply, err := a.call(a.names.Keeper(), "POST", Prefix+op, [][2]string{}, body)
	if err != nil {
		return AutoStatus{}, errorOf(Call, err.Error())
	}
	if status == 404 {
		if op == "policy" {
			return AutoStatus{State: "off"}, nil
		}
		return AutoStatus{}, errorOf(Refused, "the keeper has no policy: its class runs an SDK without one")
	}
	if status != 200 {
		return AutoStatus{}, AnswerError(status, reply)
	}
	return DecodeAutoStatus(reply)
}

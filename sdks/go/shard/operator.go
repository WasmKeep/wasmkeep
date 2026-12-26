package shard

import (
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

const operatorPrefix = "/wasmkeep-map-operator/v1/"

// Finding is a line of a report. Its first word says of which kind it is.
type Finding struct {
	Text string
	// Blocks: the map is not clean because of it.
	Blocks bool
}

// Answer is what the operator answers.
type Answer struct {
	// Clean: nothing is left to do, but to lift the hold. Never with rows in
	// Newer.
	Clean bool
	Lines []Finding
	// Advice is what to do next, in words. The calls that it names are
	// Rust's (`Admin::repair(5)` is operator.Repair(5, nil, nil)).
	Advice []string
	// Newer: Repair stopped, and did nothing more: rows that the map leaves
	// behind, one text for a range. Export and compare them, then call it
	// with Accept.
	Newer []string
	// Accept is exactly those rows, as Repair takes them.
	Accept []byte
	// Again is not empty if Repair has more to do than one call has time
	// for; Waits says what for.
	Again []byte
	Waits string
}

// Clear is how a range that was set aside is cleared: served again by its
// shard, or (Drop) its rows deleted, at most Rows, as they were read from its
// incarnation Of.
type Clear struct {
	Drop bool
	Rows uint64
	Of   string
}

// Operator calls the operator of a map (`map-operator.wasm` of a release),
// which checks and repairs it after a restore. Expose it only behind the
// application's access rule. Not safe for concurrent use.
type Operator struct {
	names Names
	call  call.Caller
}

// NewOperator is the operator of map of the shard class class, in the class
// `operator`, through c.
func NewOperator(class, m string, c call.Caller) *Operator {
	return &Operator{names: NewNames(class, m), call: c}
}

// WithDirectoryClass sets the class of the map's directory. Returns the
// operator.
func (o *Operator) WithDirectoryClass(class string) *Operator {
	o.names.DirectoryClass = class
	return o
}

// Check reads every part of the map, and says what is wrong and what to do
// about it: after a restore, with the map held. highest is the highest shard
// number that `wasmkeep actor list --map` prints; without it (nil) the answer is
// never clean. Changes nothing.
func (o *Operator) Check(highest *uint64) (Answer, error) {
	return o.send("check", encodeCheck(o.names, highest))
}

// Repair repairs a held map, until it is clean or what is left is yours.
//
// If it stops with rows in [Answer.Newer], it has changed nothing more: export
// those shards, compare, and call it with [Answer.Accept]. It goes on only if
// they are still exactly those rows. A call takes up to 20 s: if [Answer.Again]
// is not empty, call it with that, and with the same accept, in another event.
// After an error, keep the map held and call it again.
func (o *Operator) Repair(highest uint64, accept, again []byte) (Answer, error) {
	return o.send("repair", encodeRepair(o.names, highest, accept, again))
}

// ClearAside clears a range that a repair set aside, as the advice writes it
// out. Answers what a check says then.
func (o *Operator) ClearAside(highest, shard, lo uint64, how Clear) (Answer, error) {
	return o.send("clear-aside", encodeClear(o.names, highest, shard, lo, how))
}

func (o *Operator) send(op string, body []byte) (Answer, error) {
	if err := o.names.Validate(); err != nil {
		return Answer{}, err
	}
	status, reply, err := o.call(o.names.Operator(), "POST", operatorPrefix+op, [][2]string{}, body)
	if err != nil {
		if strings.HasPrefix(err.Error(), "invalid address") {
			return Answer{}, errorOf(Refused, noOperator(o.names))
		}
		return Answer{}, errorOf(Call, err.Error())
	}
	switch status {
	case 200:
		return DecodeAnswer(reply)
	case 503:
		return Answer{}, errorOf(NotBuilt, strings.TrimSpace(strings.ToValidUTF8(string(reply), "�")))
	}
	return Answer{}, AnswerError(status, reply)
}

// noOperator is what a call to an operator that is not there says.
func noOperator(n Names) string {
	return "the map " + n.Map + " has no operator, which checks and repairs it after a restore: deploy map-operator.wasm of the release as class operator"
}

func ask(n Names) *wire.Writer {
	w := &wire.Writer{}
	for _, name := range []string{n.Class, n.Map, n.DirectoryClass} {
		w.Bytes([]byte(name))
	}
	return w
}

func encodeCheck(n Names, highest *uint64) []byte {
	w := ask(n)
	if highest == nil {
		w.U64(0)
	} else {
		w.U64(sat(*highest, 1))
	}
	return w.Finish()
}

func encodeRepair(n Names, highest uint64, accept, again []byte) []byte {
	return ask(n).U64(highest).Bytes(accept).Bytes(again).Finish()
}

func encodeClear(n Names, highest, shard, lo uint64, how Clear) []byte {
	w := ask(n).U64(highest).U64(shard).U64(lo)
	if how.Drop {
		w.U64(1).U64(how.Rows).Bytes([]byte(how.Of))
	} else {
		w.U64(0)
	}
	return w.Finish()
}

// DecodeAnswer reads the operator's answer.
func DecodeAnswer(body []byte) (Answer, error) {
	r := newReader(body)
	var a Answer
	a.Clean = r.num() == 1
	for n := r.num(); n > 0 && !r.bad; n-- {
		blocks := r.num() == 1
		a.Lines = append(a.Lines, Finding{Text: r.text(), Blocks: blocks})
	}
	texts := func() (all []string) {
		for n := r.num(); n > 0 && !r.bad; n-- {
			all = append(all, r.text())
		}
		return all
	}
	a.Advice, a.Newer = texts(), texts()
	a.Accept, a.Again, a.Waits = r.bytes(), r.bytes(), r.text()
	if r.bad {
		return Answer{}, invalid()
	}
	return a, nil
}

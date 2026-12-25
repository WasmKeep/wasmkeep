package call

import (
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// Answer is a callee's answer with its headers.
type Answer struct {
	Status uint16
	// Headers in the order they arrived, the host's `x-wasmkeep-outcome`
	// among them.
	Headers [][2]string
	Body    []byte
}

// Header is the first value of name (in any case), and whether the answer
// has it.
func (a Answer) Header(name string) (string, bool) {
	for _, h := range a.Headers {
		if strings.EqualFold(h[0], name) {
			return h[1], true
		}
	}
	return "", false
}

// HeaderCaller is [Caller] with the answer's headers: the aggregation
// client reads the host's `x-wasmkeep-outcome: unknown` from them to know
// whether an add may have run. In an actor that is wasmkeep.HeaderCaller.
// It returns an error only when the call itself failed, built with
// [Failure].
type HeaderCaller func(address, method, path string, headers [][2]string, body []byte) (Answer, error)

// OutcomeUnknown reports whether the host marked the answer as one of
// unknown outcome: any `x-wasmkeep-outcome` header (in any case) whose value
// is `unknown`. The host made such an answer itself, for a request that may
// have run; it takes the header from an actor's.
func (a Answer) OutcomeUnknown() bool {
	for _, h := range a.Headers {
		if strings.EqualFold(h[0], "x-wasmkeep-outcome") && h[1] == "unknown" {
			return true
		}
	}
	return false
}

// Plain is c without the answer's headers, for the clients that take a
// [Caller]. An answer of unknown outcome is a failed call to them, not the
// callee's refusal: an [Error] of kind "unknown-outcome".
func Plain(c HeaderCaller) Caller {
	return func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		a, err := Known(address)(c(address, method, path, headers, body))
		return a.Status, a.Body, err
	}
}

// Known turns an answer of unknown outcome from the actor at address into
// what it is to a client: a failed call ([Plain]). Any other answer, and an
// error, it returns as they are.
func Known(address string) func(Answer, error) (Answer, error) {
	return func(a Answer, err error) (Answer, error) {
		if err == nil && a.Status != 200 && a.OutcomeUnknown() {
			detail := strconv.FormatUint(uint64(a.Status), 10) + " of unknown outcome: " + wire.Lossy(a.Body)
			return Answer{}, Failure(address, "unknown-outcome", detail)
		}
		return a, err
	}
}

// Request is one request to an actor.
type Request struct {
	// Address is the callee (`class/name`).
	Address, Method, Path string
	Headers               [][2]string
	Body                  []byte
}

// Result is what one request of a batch gave.
type Result struct {
	Answer Answer
	Err    error
}

// MaxMany is the most requests of one [Actors] batch.
const MaxMany = 16

// Actors calls actors, one or several at once: what a map's client needs. In
// an actor that is wasmkeep.Actors.
type Actors interface {
	Call(r Request) (Answer, error)
	// CallMany sends at most [MaxMany] requests at once and returns one
	// result for each, in order.
	CallMany(requests []Request) []Result
}

// CallerOf is the [Caller] of actors.
func CallerOf(actors Actors) Caller {
	return Plain(func(address, method, path string, headers [][2]string, body []byte) (Answer, error) {
		return actors.Call(Request{address, method, path, headers, body})
	})
}

// OneByOne is c as [Actors]: a batch is one request after the other, and an
// answer has no headers.
func OneByOne(c Caller) Actors { return oneByOne{c} }

type oneByOne struct{ call Caller }

func (o oneByOne) Call(r Request) (Answer, error) {
	status, body, err := o.call(r.Address, r.Method, r.Path, r.Headers, r.Body)
	return Answer{Status: status, Body: body}, err
}

func (o oneByOne) CallMany(requests []Request) []Result {
	results := make([]Result, len(requests))
	for i, r := range requests {
		results[i].Answer, results[i].Err = o.Call(r)
	}
	return results
}

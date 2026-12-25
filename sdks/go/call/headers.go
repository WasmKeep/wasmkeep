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
		a, err := c(address, method, path, headers, body)
		if err == nil && a.Status != 200 && a.OutcomeUnknown() {
			detail := strconv.FormatUint(uint64(a.Status), 10) + " of unknown outcome: " + wire.Lossy(a.Body)
			return 0, nil, Failure(address, "unknown-outcome", detail)
		}
		return a.Status, a.Body, err
	}
}

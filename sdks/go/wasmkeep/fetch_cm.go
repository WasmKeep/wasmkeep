//go:build !wasip1 || tinygo

package wasmkeep

// Outbound HTTP on the bindings wit-bindgen-go generates (internal/gen).

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"go.bytecodealliance.org/cm"

	monotonicclock "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/clocks/monotonic-clock"
	outgoinghandler "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/http/outgoing-handler"
	httptypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/http/types"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/io/poll"
)

// wait blocks until one of the open requests can move on, or, when one is
// to be retried, until retryWait passed (then something is always waited
// for: polling nothing traps). ok is false when there was nothing to wait
// for; clock is whether retryWait passed.
func wait(items []*batchItem, retrying bool) (ok, clock bool) {
	var pollables []poll.Pollable
	for _, it := range items {
		if p, ok := it.pollable(); ok {
			pollables = append(pollables, p)
		}
	}
	if len(pollables) == 0 && !retrying {
		return false, false
	}
	at := -1
	if retrying {
		pollables = append(pollables, monotonicclock.SubscribeDuration(monotonicclock.Duration(retryWait)))
		at = len(pollables) - 1
	}
	ready := poll.Poll(cm.ToList(pollables))
	for _, r := range ready.Slice() {
		clock = clock || int(r) == at
	}
	// Pollables are their resources' children: dropped before any of
	// those changes.
	for _, p := range pollables {
		p.ResourceDrop()
	}
	return true, clock
}

// batchItem is one request of a batch, and the resources it holds: they
// are dropped each before the one it came from (see end).
type batchItem struct {
	url   string
	opts  FetchOptions
	phase phase
	// How many times the host refused it for having too many open.
	tries int

	outgoing httptypes.OutgoingBody
	future   httptypes.FutureIncomingResponse
	// Writing the request body failed.
	sendFailed bool
	response   httptypes.IncomingResponse
	fetched    *Fetched
	body       httptypes.IncomingBody
	stream     httptypes.InputStream
	trailers   httptypes.FutureTrailers
	limit      int

	result FetchResult
}

// end drops what the request still holds, in order, and records result.
func (it *batchItem) end(fetched *Fetched, err error) {
	if it.phase == phaseBody {
		it.stream.ResourceDrop()
		it.body.ResourceDrop()
	}
	if it.phase == phaseTrailers {
		it.trailers.ResourceDrop()
	}
	if it.phase == phaseBody || it.phase == phaseTrailers {
		it.response.ResourceDrop()
	}
	if it.phase != phaseQueued {
		it.future.ResourceDrop()
	}
	it.phase = phaseDone
	it.result = FetchResult{Fetched: fetched, Err: err}
}

// start builds the request and hands it to the host; false (and done) if
// it could not.
func (it *batchItem) start() bool {
	url, opts := it.url, it.opts
	fail := func(err error) bool {
		it.phase = phaseDone
		it.result = FetchResult{Err: err}
		return false
	}
	target, err := parseURL(url)
	if err != nil {
		return fail(err)
	}
	timeout, limit := opts.Timeout, opts.Limit
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	if limit <= 0 {
		limit = 16 << 20
	}
	it.limit = limit

	fields := httptypes.NewFields()
	sized := false
	for _, h := range opts.Headers {
		if !appendField(fields, h[0], h[1]) {
			fields.ResourceDrop()
			return fail(errors.New("header " + h[0] + ": not allowed or invalid"))
		}
		sized = sized || equalFold(h[0], "content-length")
	}
	// A known length rather than a chunked body: some servers refuse
	// requests without one.
	if len(opts.Body) > 0 && !sized {
		appendField(fields, "content-length", strconv.Itoa(len(opts.Body)))
	}
	request := httptypes.NewOutgoingRequest(fields)
	scheme := httptypes.SchemeHTTP()
	if target.https {
		scheme = httptypes.SchemeHTTPS()
	}
	r1 := request.SetMethod(outgoingMethod(opts.Method))
	r2 := request.SetScheme(cm.Some(scheme))
	r3 := request.SetAuthority(cm.Some(target.authority))
	r4 := request.SetPathWithQuery(cm.Some(target.path))
	if r1|r2|r3|r4 != cm.ResultOK {
		request.ResourceDrop()
		return fail(errors.New(url + ": invalid request"))
	}
	bodyResult := request.Body()
	outgoing := bodyResult.OK()
	if outgoing == nil {
		request.ResourceDrop()
		return fail(errors.New("request body unavailable"))
	}

	options := httptypes.NewRequestOptions()
	nanos := httptypes.Duration(timeout.Nanoseconds())
	options.SetConnectTimeout(cm.Some(nanos))
	options.SetFirstByteTimeout(cm.Some(nanos))
	options.SetBetweenBytesTimeout(cm.Some(nanos))

	handled := outgoinghandler.Handle(request, cm.Some(options))
	if e := handled.Err(); e != nil {
		outgoing.ResourceDrop()
		return fail(errors.New(e.String()))
	}
	it.outgoing = *outgoing
	it.future = *handled.OK()
	it.phase = phaseHead
	return true
}

// sendBody writes the request body and finishes it.
func (it *batchItem) sendBody() {
	if len(it.opts.Body) == 0 || writeAll(it.outgoing, it.opts.Body) {
		if r := httptypes.OutgoingBodyFinish(it.outgoing, cm.None[httptypes.Trailers]()); r.IsErr() {
			it.end(nil, errors.New(r.Err().String()))
		}
		return
	}
	// The body's stream closes when the request ends before the guest is
	// done with it: either it failed, and the response says why, or the
	// server already answered and closed, and that answer is the result.
	it.outgoing.ResourceDrop()
	it.sendFailed = true
}

// fail ends the request with err, prefixed as Fetch words it.
func (it *batchItem) fail(err string) {
	if it.sendFailed {
		err = "sending the body: " + err
	}
	it.end(nil, errors.New(err))
}

// advance moves the request on as far as it goes without waiting.
func (it *batchItem) advance() {
	for {
		switch it.phase {
		case phaseHead:
			got := it.future.Get()
			if got.None() {
				return
			}
			outer := got.Value()
			inner := outer.OK()
			if inner == nil {
				it.fail("response already taken")
				continue
			}
			if e := inner.Err(); e != nil {
				if e.ConnectionLimitReached() && it.tries < retries {
					it.future.ResourceDrop()
					it.phase = phaseQueued
					it.tries++
					return
				}
				it.fail(e.String())
				continue
			}
			it.response = *inner.OK()
			out := &Fetched{Status: uint16(it.response.Status())}
			headers := it.response.Headers()
			for _, e := range headers.Entries().Slice() {
				out.Headers = append(out.Headers, [2]string{string(e.F0), string(e.F1.Slice())})
			}
			headers.ResourceDrop()
			consumed := it.response.Consume()
			body := consumed.OK()
			if body == nil {
				it.response.ResourceDrop()
				it.fail(it.url + ": response body already taken")
				continue
			}
			streamResult := body.Stream()
			stream := streamResult.OK()
			if stream == nil {
				body.ResourceDrop()
				it.response.ResourceDrop()
				it.fail(it.url + ": incomplete body: its stream was already taken")
				continue
			}
			out.Body = []byte{}
			it.fetched, it.body, it.stream = out, *body, *stream
			it.phase = phaseBody
		case phaseBody:
			out := it.fetched
			ended := false
			for len(out.Body) < it.limit {
				want := min(it.limit-len(out.Body), 65536)
				chunk := it.stream.Read(uint64(want))
				if e := chunk.Err(); e != nil {
					if e.Closed() {
						ended = true
						break
					}
					why := "stream error"
					if f := e.LastOperationFailed(); f != nil {
						if code := httptypes.HTTPErrorCode(*f); !code.None() {
							why = code.Value().String()
						} else {
							why = f.ToDebugString()
						}
						f.ResourceDrop()
					}
					it.end(nil, errors.New(it.url+": incomplete body: "+why))
					return
				}
				data := chunk.OK().Slice()
				if len(data) == 0 {
					return // nothing yet
				}
				out.Body = append(out.Body, data...)
			}
			if !ended {
				// At the limit: the rest is dropped unread.
				it.end(out, nil)
				return
			}
			// Closed: the body's own end, unless the trailers say otherwise.
			it.stream.ResourceDrop()
			it.trailers = httptypes.IncomingBodyFinish(it.body)
			it.phase = phaseTrailers
		case phaseTrailers:
			got := it.trailers.Get()
			if got.None() {
				return
			}
			outer := got.Value()
			inner := outer.OK()
			switch {
			case inner == nil:
				it.end(nil, errors.New(it.url+": incomplete body: its trailers were already taken"))
			case inner.Err() != nil:
				it.end(nil, errors.New(it.url+": incomplete body: "+inner.Err().String()))
			default:
				// Trailers received are the future's child: dropped first.
				if t := inner.OK(); !t.None() {
					t.Value().ResourceDrop()
				}
				it.end(it.fetched, nil)
			}
			return
		default:
			return
		}
	}
}

// pollable is what the request waits for, if anything.
func (it *batchItem) pollable() (poll.Pollable, bool) {
	switch it.phase {
	case phaseHead:
		return it.future.Subscribe(), true
	case phaseBody:
		return it.stream.Subscribe(), true
	case phaseTrailers:
		return it.trailers.Subscribe(), true
	}
	return 0, false
}

func outgoingMethod(m string) httptypes.Method {
	switch strings.ToUpper(m) {
	case "", "GET":
		return httptypes.MethodGet()
	case "HEAD":
		return httptypes.MethodHead()
	case "POST":
		return httptypes.MethodPost()
	case "PUT":
		return httptypes.MethodPut()
	case "DELETE":
		return httptypes.MethodDelete()
	case "PATCH":
		return httptypes.MethodPatch()
	case "OPTIONS":
		return httptypes.MethodOptions()
	}
	return httptypes.MethodOther(strings.ToUpper(m))
}

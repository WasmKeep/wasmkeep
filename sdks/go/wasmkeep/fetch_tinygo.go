//go:build !wasip1 || tinygo

package wasmkeep

// Outbound HTTP on the TinyGo bindings
// (internal/gen; `go test` on the host builds them too).

import (
	"errors"
	"strconv"
	"strings"
	"time"

	monotonicclock "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_clocks_monotonic_clock"
	outgoinghandler "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_http_outgoing_handler"
	http "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_http_types"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_io_poll"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_io_streams"
	witTypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

// wait blocks until one of the open requests can move on, or, when one is
// to be retried, until retryWait passed (then something is always waited
// for: polling nothing traps). ok is false when there was nothing to wait
// for; clock is whether retryWait passed.
func wait(items []*batchItem, retrying bool) (ok, clock bool) {
	var pollables []*wasi_io_poll.Pollable
	for _, it := range items {
		if p := it.pollable(); p != nil {
			pollables = append(pollables, p)
		}
	}
	if len(pollables) == 0 && !retrying {
		return false, false
	}
	at := -1
	if retrying {
		pollables = append(pollables, monotonicclock.SubscribeDuration(uint64(retryWait)))
		at = len(pollables) - 1
	}
	for _, r := range wasi_io_poll.Poll(pollables) {
		clock = clock || int(r) == at
	}
	// Pollables are their resources' children: dropped before any of
	// those changes.
	for _, p := range pollables {
		p.Drop()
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

	outgoing *http.OutgoingBody
	future   *http.FutureIncomingResponse
	// Writing the request body failed.
	sendFailed bool
	response   *http.IncomingResponse
	fetched    *Fetched
	body       *http.IncomingBody
	stream     *wasi_io_streams.InputStream
	trailers   *http.FutureTrailers
	limit      int

	result FetchResult
}

// end drops what the request still holds, in order, and records result.
func (it *batchItem) end(fetched *Fetched, err error) {
	if it.phase == phaseBody {
		it.stream.Drop()
		it.body.Drop()
	}
	if it.phase == phaseTrailers {
		it.trailers.Drop()
	}
	if it.phase == phaseBody || it.phase == phaseTrailers {
		it.response.Drop()
	}
	if it.phase != phaseQueued {
		it.future.Drop()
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

	fields := http.MakeFields()
	sized := false
	for _, h := range opts.Headers {
		if !appendField(fields, h[0], h[1]) {
			fields.Drop()
			return fail(errors.New("header " + h[0] + ": not allowed or invalid"))
		}
		sized = sized || equalFold(h[0], "content-length")
	}
	// A known length rather than a chunked body: some servers refuse
	// requests without one.
	if len(opts.Body) > 0 && !sized {
		appendField(fields, "content-length", strconv.Itoa(len(opts.Body)))
	}
	request := http.MakeOutgoingRequest(fields)
	scheme := http.MakeSchemeHttp()
	if target.https {
		scheme = http.MakeSchemeHttps()
	}
	r1 := request.SetMethod(outgoingMethod(opts.Method))
	r2 := request.SetScheme(witTypes.Some(scheme))
	r3 := request.SetAuthority(witTypes.Some(target.authority))
	r4 := request.SetPathWithQuery(witTypes.Some(target.path))
	if r1.IsErr() || r2.IsErr() || r3.IsErr() || r4.IsErr() {
		request.Drop()
		return fail(errors.New(url + ": invalid request"))
	}
	bodyResult := request.Body()
	if bodyResult.IsErr() {
		request.Drop()
		return fail(errors.New("request body unavailable"))
	}
	outgoing := bodyResult.Ok()

	options := http.MakeRequestOptions()
	nanos := uint64(timeout.Nanoseconds())
	options.SetConnectTimeout(witTypes.Some(nanos))
	options.SetFirstByteTimeout(witTypes.Some(nanos))
	options.SetBetweenBytesTimeout(witTypes.Some(nanos))

	handled := outgoinghandler.Handle(request, witTypes.Some(options))
	if handled.IsErr() {
		outgoing.Drop()
		return fail(errors.New(errorCodeName(handled.Err())))
	}
	it.outgoing = outgoing
	it.future = handled.Ok()
	it.phase = phaseHead
	return true
}

// sendBody writes the request body and finishes it.
func (it *batchItem) sendBody() {
	if len(it.opts.Body) == 0 || writeAll(it.outgoing, it.opts.Body) {
		if r := http.OutgoingBodyFinish(it.outgoing, witTypes.None[*http.Fields]()); r.IsErr() {
			it.end(nil, errors.New(errorCodeName(r.Err())))
		}
		return
	}
	// The body's stream closes when the request ends before the guest is
	// done with it: either it failed, and the response says why, or the
	// server already answered and closed, and that answer is the result.
	it.outgoing.Drop()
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
			if got.IsNone() {
				return
			}
			outer := got.Some()
			if outer.IsErr() {
				it.fail("response already taken")
				continue
			}
			inner := outer.Ok()
			if inner.IsErr() {
				e := inner.Err()
				if e.Tag() == http.ErrorCode_ConnectionLimitReached && it.tries < retries {
					it.future.Drop()
					it.phase = phaseQueued
					it.tries++
					return
				}
				it.fail(errorCodeName(e))
				continue
			}
			it.response = inner.Ok()
			out := &Fetched{Status: it.response.Status()}
			headers := it.response.Headers()
			for _, e := range headers.Entries() {
				out.Headers = append(out.Headers, [2]string{e.F0, string(e.F1)})
			}
			headers.Drop()
			consumed := it.response.Consume()
			if consumed.IsErr() {
				it.response.Drop()
				it.fail(it.url + ": response body already taken")
				continue
			}
			body := consumed.Ok()
			streamResult := body.Stream()
			if streamResult.IsErr() {
				body.Drop()
				it.response.Drop()
				it.fail(it.url + ": incomplete body: its stream was already taken")
				continue
			}
			out.Body = []byte{}
			it.fetched, it.body, it.stream = out, body, streamResult.Ok()
			it.phase = phaseBody
		case phaseBody:
			out := it.fetched
			ended := false
			for len(out.Body) < it.limit {
				want := min(it.limit-len(out.Body), 65536)
				chunk := it.stream.Read(uint64(want))
				if chunk.IsErr() {
					e := chunk.Err()
					if e.Tag() == wasi_io_streams.StreamError_Closed {
						ended = true
						break
					}
					why := "stream error"
					f := e.LastOperationFailed()
					if code := http.HttpErrorCode(f); code.IsSome() {
						why = errorCodeName(code.Some())
					} else {
						why = f.ToDebugString()
					}
					f.Drop()
					it.end(nil, errors.New(it.url+": incomplete body: "+why))
					return
				}
				data := chunk.Ok()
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
			it.stream.Drop()
			it.trailers = http.IncomingBodyFinish(it.body)
			it.phase = phaseTrailers
		case phaseTrailers:
			got := it.trailers.Get()
			if got.IsNone() {
				return
			}
			outer := got.Some()
			switch {
			case outer.IsErr():
				it.end(nil, errors.New(it.url+": incomplete body: its trailers were already taken"))
			case outer.Ok().IsErr():
				it.end(nil, errors.New(it.url+": incomplete body: "+errorCodeName(outer.Ok().Err())))
			default:
				// Trailers received are the future's child: dropped first.
				if t := outer.Ok().Ok(); t.IsSome() {
					t.Some().Drop()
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
func (it *batchItem) pollable() *wasi_io_poll.Pollable {
	switch it.phase {
	case phaseHead:
		return it.future.Subscribe()
	case phaseBody:
		return it.stream.Subscribe()
	case phaseTrailers:
		return it.trailers.Subscribe()
	}
	return nil
}

func outgoingMethod(m string) http.Method {
	switch strings.ToUpper(m) {
	case "", "GET":
		return http.MakeMethodGet()
	case "HEAD":
		return http.MakeMethodHead()
	case "POST":
		return http.MakeMethodPost()
	case "PUT":
		return http.MakeMethodPut()
	case "DELETE":
		return http.MakeMethodDelete()
	case "PATCH":
		return http.MakeMethodPatch()
	case "OPTIONS":
		return http.MakeMethodOptions()
	}
	return http.MakeMethodOther(strings.ToUpper(m))
}

// errorCodeNames is wasi:http's error-code cases, in the WIT's order, as
// the TinyGo bindings name them.
var errorCodeNames = [...]string{
	"DNS-timeout", "DNS-error", "destination-not-found", "destination-unavailable",
	"destination-IP-prohibited", "destination-IP-unroutable", "connection-refused",
	"connection-terminated", "connection-timeout", "connection-read-timeout",
	"connection-write-timeout", "connection-limit-reached", "TLS-protocol-error",
	"TLS-certificate-error", "TLS-alert-received", "HTTP-request-denied",
	"HTTP-request-length-required", "HTTP-request-body-size", "HTTP-request-method-invalid",
	"HTTP-request-URI-invalid", "HTTP-request-URI-too-long", "HTTP-request-header-section-size",
	"HTTP-request-header-size", "HTTP-request-trailer-section-size", "HTTP-request-trailer-size",
	"HTTP-response-incomplete", "HTTP-response-header-section-size", "HTTP-response-header-size",
	"HTTP-response-body-size", "HTTP-response-trailer-section-size", "HTTP-response-trailer-size",
	"HTTP-response-transfer-coding", "HTTP-response-content-coding", "HTTP-response-timeout",
	"HTTP-upgrade-failed", "HTTP-protocol-error", "loop-detected", "configuration-error",
	"internal-error",
}

func errorCodeName(e http.ErrorCode) string {
	if int(e.Tag()) < len(errorCodeNames) {
		return errorCodeNames[e.Tag()]
	}
	return "internal-error"
}

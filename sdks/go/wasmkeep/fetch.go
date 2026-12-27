package wasmkeep

import (
	"errors"
	"strings"
	"time"
)

// FetchOptions is what [Fetch] sends. Every field is optional.
type FetchOptions struct {
	// Method is GET unless given.
	Method  string
	Headers [][2]string
	Body    []byte
	// Timeout bounds connecting, the first byte of the response and each
	// gap between bytes; 10 s unless given.
	Timeout time.Duration
	// Limit is how many bytes of the response body are kept (the rest is
	// dropped unread, and the response still succeeds); 16 MiB unless
	// given.
	Limit int
}

// Fetched is a response to [Fetch].
type Fetched struct {
	Status uint16
	// Headers in the order they arrived, names in lower case.
	Headers [][2]string
	// Body is the whole body, or its first Limit bytes.
	Body []byte
	// Truncated means reading stopped at the limit before confirming the end.
	Truncated bool
}

// Header is the first value of the header name (any case), or "".
func (f *Fetched) Header(name string) string {
	for _, h := range f.Headers {
		if equalFold(h[0], name) {
			return h[1]
		}
	}
	return ""
}

// Fetch sends an outbound HTTP request to url (`http://` or `https://`)
// and waits for the response, as the Rust SDK's `http::fetch` does.
// Use errors.As with *FetchError for the kind and sent fields. A
// body that breaks before its end and before the limit (the connection
// closes short of its Content-Length or inside a chunk, a reset, a timeout
// between bytes) is an error starting `<url>: incomplete body:`, not the
// status with the bytes that came.
//
// The actor's event waits meanwhile (other events to it queue); waiting
// does not count against its CPU budget, but does against the event's
// wall-clock limit (30 s by default). The host's egress rules apply. For
// several requests at once, see [FetchAll]: goroutines do not help, since
// a goroutine waiting for its response blocks the whole component.
func Fetch(url string, opts FetchOptions) (*Fetched, error) {
	r := FetchAll([]FetchRequest{{URL: url, Options: opts}})[0]
	return r.Fetched, r.Err
}

// FetchRequest is one request of a [FetchAll] batch.
type FetchRequest struct {
	URL     string
	Options FetchOptions
}

// FetchResult is what one request of a [FetchAll] batch gave: a response,
// or an error, as [Fetch] returns them.
type FetchResult struct {
	Fetched *Fetched
	Err     error
}

// maxOpen is how many requests a batch keeps open at once: the host's
// limit per actor (PER_ACTOR_REQUESTS in the server's egress rules).
const maxOpen = 16

// A request the host refused for having too many open is tried again up
// to retries times, retryWait apart: the host frees a finished request's
// place a moment after its body ends.
const (
	retries   = 100
	retryWait = time.Millisecond
)

// FetchAll sends every request at once and waits for all of them: one
// result per request, in the same order, each as [Fetch] gives it. One
// failing does not fail the others.
//
// The requests are open together, their responses and bodies read as they
// come, so the batch takes about as long as its slowest request rather
// than the sum. Request bodies are written one after the other, once every
// request that fits has started. The host lets an actor have 16
// requests open at once: past 16, the rest start as earlier ones finish.
// The host's egress rules apply to each.
func FetchAll(requests []FetchRequest) []FetchResult {
	items := make([]*batchItem, len(requests))
	for i, r := range requests {
		items[i] = &batchItem{url: r.URL, opts: r.Options}
	}
	waited := false // a retry wait has just passed
	for {
		// Start what fits: every `handle` first, then the bodies.
		open := 0
		for _, it := range items {
			if it.isOpen() {
				open++
			}
		}
		var started []*batchItem
		for _, it := range items {
			if open >= maxOpen {
				break
			}
			if it.phase != phaseQueued || (it.tries > 0 && !waited) {
				continue
			}
			if it.start() {
				open++
				started = append(started, it)
			}
		}
		for _, it := range started {
			it.sendBody()
		}

		// Advance each as far as it goes without waiting.
		retrying := false
		for _, it := range items {
			it.advance()
			if it.phase == phaseQueued && it.tries > 0 {
				retrying = true
			}
		}
		pending := false
		for _, it := range items {
			pending = pending || it.phase != phaseDone
		}
		if !pending {
			break
		}
		// Places freed and a request waiting that may start now: start it
		// before waiting, or it waits behind the slowest open one. (One the
		// host just refused waits for its retry instead.)
		stillOpen, startable := 0, false
		for _, it := range items {
			if it.isOpen() {
				stillOpen++
			}
			startable = startable || (it.phase == phaseQueued && it.tries == 0)
		}
		if stillOpen < maxOpen && startable {
			waited = false
			continue
		}
		// Wait for any of them, and for a moment when one is to be retried.
		ok, clock := wait(items, retrying)
		if !ok {
			// Every request that was open is done, and others are still
			// to start: there is nothing to wait for, so start them.
			waited = false
			continue
		}
		waited = clock
	}
	out := make([]FetchResult, len(items))
	for i, it := range items {
		out[i] = it.result
	}
	return out
}

type phase int

const (
	phaseQueued   phase = iota
	phaseHead           // waiting for the response head
	phaseBody           // reading the body
	phaseTrailers       // the body ended: waiting for the trailers
	phaseDone
)

// A batch's requests are batchItems, one type per set of bindings, with
// the methods FetchAll drives: start, sendBody, advance, and wait for the
// batch.

func (it *batchItem) isOpen() bool {
	return it.phase == phaseHead || it.phase == phaseBody || it.phase == phaseTrailers
}

type target struct {
	https     bool
	authority string
	path      string
}

// parseURL splits url into its scheme, authority and path with query, as
// the Rust SDK does.
func parseURL(url string) (target, error) {
	scheme, rest, ok := strings.Cut(url, "://")
	if !ok {
		return target{}, errors.New(url + ": no scheme")
	}
	var t target
	switch scheme {
	case "http":
	case "https":
		t.https = true
	default:
		return target{}, errors.New(url + ": unsupported scheme " + scheme)
	}
	if i := strings.IndexAny(rest, "/?"); i >= 0 {
		t.authority, t.path = rest[:i], rest[i:]
	} else {
		t.authority, t.path = rest, "/"
	}
	if !strings.HasPrefix(t.path, "/") {
		t.path = "/" + t.path
	}
	if t.authority == "" {
		return target{}, errors.New(url + ": no host")
	}
	return t, nil
}

// FetchError describes one failed attempt. Sent is "no" only when no
// request byte left the host. For "maybe", reuse the key or check first.
type FetchError struct {
	Kind    string
	Sent    string
	Message string
}

func (e *FetchError) Error() string { return e.Message }

// Only the response future can prove a request was never sent.
func fetchOutcome(code string) (kind, sent string) {
	switch code {
	case "DNS-timeout", "connection-timeout":
		return "timeout", "no"
	case "DNS-error", "destination-not-found", "destination-unavailable", "destination-IP-unroutable",
		"connection-refused", "connection-terminated", "connection-limit-reached", "TLS-protocol-error",
		"TLS-certificate-error", "TLS-alert-received":
		return "unavailable", "no"
	case "destination-IP-prohibited", "HTTP-request-denied":
		return "not-allowed", "no"
	case "connection-read-timeout", "connection-write-timeout", "HTTP-response-timeout":
		return "timeout", "maybe"
	case "HTTP-request-length-required", "HTTP-request-method-invalid", "HTTP-request-URI-invalid",
		"HTTP-request-URI-too-long":
		return "invalid-request", "no"
	case "HTTP-request-body-size", "HTTP-request-header-section-size", "HTTP-request-header-size",
		"HTTP-request-trailer-section-size", "HTTP-request-trailer-size",
		"HTTP-response-header-section-size", "HTTP-response-header-size", "HTTP-response-body-size",
		"HTTP-response-trailer-section-size", "HTTP-response-trailer-size":
		return "too-large", "maybe"
	}
	return "unknown-outcome", "maybe"
}

func incomplete(url, why string) *FetchError {
	kind, _ := fetchOutcome(why)
	if why == "connection read timeout" || why == "HTTP response timeout" {
		kind = "timeout"
	} else if kind != "timeout" && kind != "too-large" {
		kind = "unknown-outcome"
	}
	return &FetchError{kind, "maybe", url + ": incomplete body: " + why}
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

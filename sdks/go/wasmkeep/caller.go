package wasmkeep

import (
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
)

// Origin is who sent a request.
type Origin int

const (
	// FromOutside: a client, or anything that the node does not vouch for.
	FromOutside Origin = iota
	// FromFront: the app's front.
	FromFront
	// FromActor: another actor of the app.
	FromActor
)

const callerHeader = "x-wasmkeep-caller"

// Caller is who sent the request, as the node says in `x-wasmkeep-caller`, and
// for FromActor its address:
//
//	if from, _ := req.Caller(); from != wasmkeep.FromFront {
//		return wasmkeep.Text(403, "forbidden\n")
//	}
//
// Only the node sets that header: it takes away any that a client sends, and any
// that an actor sets on [Call]. A class that is `internal` is not reached from
// outside at all.
func (r *Request) Caller() (Origin, Address) { return parseCaller(r.Header(callerHeader)) }

// parseCaller reads the header's value ("": it is absent). What the node never
// sends is FromOutside, so that nothing passes for the front or for an actor.
func parseCaller(value string) (Origin, Address) {
	tenant, rest, _ := strings.Cut(value, "/")
	class, name, _ := strings.Cut(rest, "/")
	if tenant == "" || class == "" || name == "" {
		return FromOutside, Address{}
	}
	if class == "_front" {
		if name == "main" {
			return FromFront, Address{}
		}
		return FromOutside, Address{}
	}
	decoded, ok := decodeName(name)
	if !ok || (class != "_jobs" && (class[0] < 'a' || class[0] > 'z')) {
		return FromOutside, Address{}
	}
	return FromActor, Address{Tenant: tenant, Class: class, Name: decoded}
}

func hexDigit(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// decodeName decodes `%XX`; false for a broken escape, bytes that are not UTF-8,
// or a NUL.
func decodeName(s string) (string, bool) {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '%' {
			if i+2 >= len(s) {
				return "", false
			}
			high, ok1 := hexDigit(s[i+1])
			low, ok2 := hexDigit(s[i+2])
			if !ok1 || !ok2 {
				return "", false
			}
			c = high<<4 | low
			i += 2
		}
		if c == 0 {
			return "", false
		}
		out = append(out, c)
	}
	return string(out), utf8.Valid(out)
}

// Host is the request's authority: the client's `Host`, or "". Behind a proxy,
// the client's only if the proxy passes it. The client chooses it and the node
// does not check it: escape it where it goes, and hold it against the names you
// serve before you trust it.
func (r *Request) Host() string { return r.authority }

// Scheme is "https" when the first `X-Forwarded-Proto` value is `https`, else
// "http". A client can send that header too: the answer is as good as the proxy
// in front of the node, which must replace it. Use it to build links and
// redirects, never to decide what a request may do.
func (r *Request) Scheme() string {
	first, _, _ := strings.Cut(r.Header("x-forwarded-proto"), ",")
	if equalFold(strings.Trim(first, " \t"), "https") {
		return "https"
	}
	return "http"
}

// Unavailable is the answer for a call that failed: 503 with `Retry-After: 1` for
// a [*call.Error] of kind "failed" or "timeout" (busy, overloaded or unreachable,
// or out of time: trying again may work), 500 for anything else. The body says
// nothing of the cause: that is for your log, not for the client.
func Unavailable(err error) Response {
	var e *call.Error
	if errors.As(err, &e) && (e.Kind == "failed" || e.Kind == "timeout") {
		return Text(503, "unavailable, retry\n").WithHeader("retry-after", "1")
	}
	return Text(500, "internal error\n")
}

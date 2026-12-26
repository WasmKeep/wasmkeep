package wasmkeep

import (
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// Front is an app's front (ADR 0023): its stateless component, which gets every
// request outside `/actor/` and `/_wasmkeep/`, and calls the app's actors as an
// inside caller, so that their classes can be `internal`:
//
//	func init() {
//		wasmkeep.ServeFront(wasmkeep.Front{
//			Fetch: func(req *wasmkeep.Request) wasmkeep.Response {
//				r, err := wasmkeep.Call("todos/alice", wasmkeep.CallRequest{Path: "/"})
//				if err != nil {
//					return wasmkeep.Unavailable(err)
//				}
//				return wasmkeep.Text(200, string(r.Body))
//			},
//		})
//	}
//
// It is built for the front's world: `front-tinygo` with TinyGo,
// `wasmkeep:actor/front@0.2.0` with componentize-go. Each request gets a new
// instance, so a front has no database, alarm or WebSockets of its own, and one
// that calls [Exec], [SetAlarm] or [Send] does not build: keep state in an actor,
// and call it.
type Front struct {
	// Fetch handles a request. A panic is a 500 that says nothing of it, and is
	// in the log.
	Fetch func(req *Request) Response
}

// ServeFront makes f the front this component is. Call it from an init function,
// once, in the place of [Serve].
func ServeFront(f Front) {
	current = Actor{Fetch: f.Fetch}
}

const upgradeHeader = "x-wasmkeep-upgrade"

// IsWebSocket is whether the request, received by the front, is a client's
// WebSocket upgrade, which the front may [HandOff] to an actor (ADR 0027). The
// node says so; a client cannot send that header.
func (r *Request) IsWebSocket() bool { return r.Header(upgradeHeader) == "websocket" }

// IsChannel is whether the request, received by the front, is a channel's `sub`
// (ADR 0050): a request that the node made for one channel of a channel socket,
// which the front decides on its own and may [HandOff] to an actor. IsWebSocket is
// false for it: hand a `sub` off only where you mean to.
func (r *Request) IsChannel() bool { return r.Header(upgradeHeader) == "channel" }

// IsChannelHandshake is whether the request is a client's handshake for a channel
// socket (ADR 0050), which the front may accept with [AcceptChannels].
func (r *Request) IsChannelHandshake() bool { return r.Header(upgradeHeader) == "channels" }

// AcceptChannels is the answer that accepts a channel socket (ADR 0050): its
// `sub`s may name paths (one to eight: exact, or a prefix ending in `/*`), and
// each `sub` shows the front again the handshake's headers named in keep (at most
// eight). Accepting authorizes no actor: each `sub` comes to the front, which
// decides it. Check the session and the `Origin` here, as for any socket that a
// browser opens with cookies; a kept cookie must be checked again at each `sub`. A
// request that is no channel handshake is refused (400). It panics without a path,
// or with more than eight paths or headers.
func AcceptChannels(req *Request, paths, keep []string) Response {
	if !req.IsChannelHandshake() {
		return Text(400, "not a channel handshake\n")
	}
	if len(paths) < 1 || len(paths) > 8 || len(keep) > 8 {
		panic("wasmkeep: one to eight paths and at most eight kept headers")
	}
	r := Response{Status: 200}.WithHeader("x-wasmkeep-channels", "v1")
	for _, path := range paths {
		r = r.WithHeader("x-wasmkeep-channels-path", path)
	}
	if len(keep) > 0 {
		r = r.WithHeader("x-wasmkeep-channels-keep", strings.Join(keep, ", "))
	}
	return r
}

// HandOff is the answer that hands the client's WebSocket to the actor class/name
// (ADR 0027): the node opens the socket on that actor of the app as an inside
// caller, so the class can be `internal`, and its Open gets path (starting with
// `/`, query included). Return it only when [Request.IsWebSocket]: to any other
// request the node passes it on as a plain 426. Check what you must (a token, the
// name) first: the actor trusts the path when its class is `internal`. If the actor
// refuses, the client gets a 403 with the actor's error.
func HandOff(class, name, path string) Response {
	return Text(426, "websocket upgrade required\n").
		WithHeader("x-wasmkeep-handoff-class", class).
		WithHeader("x-wasmkeep-handoff-name", wire.EncodeName(name)).
		WithHeader("x-wasmkeep-handoff-path", path)
}

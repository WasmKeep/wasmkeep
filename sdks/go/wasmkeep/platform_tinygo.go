//go:build !wasip1 || tinygo

package wasmkeep

// The clock, alarms, configuration, calls and WebSockets on the TinyGo
// bindings (internal/gen; `go test` on the host builds them too).

import (
	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	wallclock "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_clocks_wall_clock"
	actors "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_actors"
	alarms "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_alarms"
	calls "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_calls"
	env "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_env"
	websockets "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_websockets"
	witTypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

// NowMs is milliseconds since the Unix epoch, from the host's wall clock:
// the unit [SetAlarm] takes.
func NowMs() int64 {
	now := wallclock.Now()
	return int64(now.Seconds)*1000 + int64(now.Nanoseconds/1_000_000)
}

// ------------------------------------------------------------------ alarms

// SetAlarm schedules the Alarm hook at at (milliseconds since the Unix
// epoch), replacing any pending alarm. A time in the past fires as soon as
// possible. Alarms survive restarts and fire at least once.
func SetAlarm(at int64) {
	if at < 0 {
		at = 0
	}
	alarms.SetAlarm(uint64(at))
}

// GetAlarm is the pending alarm time, and whether there is one.
func GetAlarm() (int64, bool) {
	at := alarms.GetAlarm()
	if at.IsNone() {
		return 0, false
	}
	return int64(at.Some()), true
}

// ClearAlarm cancels the pending alarm, if any.
func ClearAlarm() { alarms.ClearAlarm() }

// --------------------------------------------------------------------- env

// Env is the class's configuration value or secret name (`deploy
// --config`, `secrets set`, `serve --env`; last wins), and whether it is
// set. Values change only between events.
func Env(name string) (string, bool) {
	v := env.Get(name)
	if v.IsNone() {
		return "", false
	}
	return v.Some(), true
}

// ---------------------------------------------------------------- actors

// SelfAddress is this actor's own address: requests arrive with
// `/actor/<class>/<name>` removed, and alarms carry nothing, so this is
// how an actor learns who it is.
func SelfAddress() Address {
	a := actors.SelfAddress()
	return Address{Tenant: a.Tenant, Class: a.Class, Name: a.Name}
}

// Self is SelfAddress.
//
// Deprecated: it is [SelfAddress], as in every SDK; this name goes in 0.21.
func Self() Address { return SelfAddress() }

// Call sends req to the actor at address (`class/name`, same tenant) and
// waits for its response; other events to this actor wait meanwhile. The
// callee sees `x-wasmkeep-caller: <tenant>/<class>/<name>`, or
// `<tenant>/_front/main` for a call from the app's front. A failed call
// (no answer) is a [*call.Error]; an answer, whatever its status, is not
// an error.
func Call(address string, req CallRequest) (Response, error) {
	r := actors.Call(address, toRequest(req))
	if r.IsErr() {
		return Response{}, callError(address, r.Err())
	}
	return fromResponse(r.Ok()), nil
}

// CallMany calls several actors at once: every call starts together, and it
// returns once all have answered or the event's deadline for calls passed,
// one result per call in order, each what [Call] gives. One failing does not
// fail the others. At most 16 calls: a longer batch starts none, and every
// result is an error. The bodies together, and the answers together, hold at
// most 16 MB; no order between the calls is promised.
func CallMany(list []ActorCall) []CallResult {
	entries := make([]witTypes.Tuple2[string, actors.Request], len(list))
	for i, c := range list {
		entries[i] = witTypes.Tuple2[string, actors.Request]{F0: c.Address, F1: toRequest(c.CallRequest)}
	}
	results := make([]CallResult, len(list))
	for i, r := range calls.CallMany(entries) {
		if i == len(results) {
			break
		}
		if r.IsErr() {
			results[i].Err = callError(list[i].Address, r.Err())
		} else {
			results[i].Response = fromResponse(r.Ok())
		}
	}
	return results
}

func toRequest(req CallRequest) actors.Request {
	method, path := req.methodAndPath()
	headers := make([]witTypes.Tuple2[string, string], len(req.Headers))
	for i, h := range req.Headers {
		headers[i] = witTypes.Tuple2[string, string]{F0: h[0], F1: h[1]}
	}
	body := req.Body
	if body == nil {
		body = []byte{}
	}
	return actors.Request{Method: method, Path: path, Headers: headers, Body: body}
}

func fromResponse(ok actors.Response) Response {
	resp := Response{Status: ok.Status, Body: append([]byte(nil), ok.Body...)}
	for _, h := range ok.Headers {
		resp.Headers = append(resp.Headers, [2]string{h.F0, h.F1})
	}
	return resp
}

// callErrors is the host's call-error cases, in the WIT's order.
var callErrors = [...]string{"invalid-address", "reentrant", "too-large", "timeout", "failed"}

func callError(address string, e actors.CallError) error {
	kind, detail := "failed", ""
	if int(e.Tag()) < len(callErrors) {
		kind = callErrors[e.Tag()]
	}
	switch e.Tag() {
	case actors.CallError_InvalidAddress:
		detail = e.InvalidAddress()
	case actors.CallError_Failed:
		detail = e.Failed()
	}
	return call.Failure(address, kind, detail)
}

// ------------------------------------------------------------- websockets

// Send queues a text message on the connection.
func Send(conn uint64, text string) error {
	return send(conn, websockets.MakeMessageText(text))
}

// SendBinary queues a binary message on the connection.
func SendBinary(conn uint64, data []byte) error {
	return send(conn, websockets.MakeMessageBinary(data))
}

// sendErrors is the host's send-error cases, in the WIT's order.
var sendErrors = [...]string{"unknown-connection", "backpressure"}

func send(conn uint64, msg websockets.Message) error {
	r := websockets.Send(conn, msg)
	if r.IsErr() {
		kind := "unknown-connection"
		if t := r.Err().Tag(); int(t) < len(sendErrors) {
			kind = sendErrors[t]
		}
		return &SendError{Kind: kind}
	}
	return nil
}

// Broadcast sends text to every open connection of this actor except
// those in except; a connection that cannot take it is skipped.
func Broadcast(text string, except ...uint64) {
	msg := websockets.MakeMessageText(text)
	for _, conn := range Connections() {
		if !contains(except, conn) {
			websockets.Send(conn, msg)
		}
	}
}

// BroadcastBinary is [Broadcast] with a binary message.
func BroadcastBinary(data []byte, except ...uint64) {
	msg := websockets.MakeMessageBinary(data)
	for _, conn := range Connections() {
		if !contains(except, conn) {
			websockets.Send(conn, msg)
		}
	}
}

// Close closes the connection with a close code (1000 is normal) and a
// reason.
func Close(conn uint64, code uint16, reason string) {
	websockets.Close(conn, code, reason)
}

// Connections is this actor's open connections, oldest first.
func Connections() []uint64 {
	return append([]uint64(nil), websockets.Connections()...)
}

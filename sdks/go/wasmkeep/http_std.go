//go:build wasip1 && !tinygo

package wasmkeep

// The component's exports, requests and responses on the bindings
// componentize-go generates (internal/stdgen): standard Go, built with
// `componentize-go build` for wasip1.

import (
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/exports/export_wasi_http_incoming_handler"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/exports/export_wit_world"
	_ "github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/exports/wit_exports" // the exports themselves
	http "github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/imports/wasi_http_types"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/imports/wasi_io_streams"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/imports/wasmkeep_actor_websockets"
	witTypes "go.bytecodealliance.org/pkg/wit/types"
)

func hook(err error) export_wit_world.Hook {
	if err != nil {
		return witTypes.Err[witTypes.Unit](hookMessage(err))
	}
	return witTypes.Ok[witTypes.Unit, string](witTypes.Unit{})
}

func init() {
	export_wit_world.Exports.OnInit = func() export_wit_world.Hook { return hook(onInit()) }
	export_wit_world.Exports.OnAlarm = func() export_wit_world.Hook { return hook(onAlarm()) }
	export_wit_world.Exports.OnWebsocketOpen = func(conn uint64, path string) export_wit_world.Hook {
		return hook(onOpen(conn, path))
	}
	export_wit_world.Exports.OnWebsocketMessage = func(conn uint64, msg wasmkeep_actor_websockets.Message) {
		switch msg.Tag() {
		case wasmkeep_actor_websockets.Message_Text:
			onMessage(conn, []byte(msg.Text()), false)
		case wasmkeep_actor_websockets.Message_Binary:
			onMessage(conn, msg.Binary(), true)
		}
	}
	export_wit_world.Exports.OnWebsocketClose = onClose
	export_wasi_http_incoming_handler.Exports.Handle = func(req *http.IncomingRequest, out *http.ResponseOutparam) {
		respond(out, serve(incoming(req)))
	}
}

// incomingRequest is a live request's body.
type incomingRequest struct{ handle *http.IncomingRequest }

func (s incomingRequest) release() { s.handle.Drop() }

// read reads the request's whole body: nil and errIncomplete if it broke
// off, whether its stream failed or its trailers report an error; ErrBodyTooLarge
// if it is longer than limit (negative: no limit), read no further.
func (s incomingRequest) read(limit int) ([]byte, error) {
	consumed := s.handle.Consume()
	if consumed.IsErr() {
		return nil, errIncomplete
	}
	body := consumed.Ok()
	streamResult := body.Stream()
	if streamResult.IsErr() {
		body.Drop()
		return nil, errIncomplete
	}
	stream := streamResult.Ok()
	out := []byte{}
	var err error
	for {
		if limit >= 0 && len(out) > limit {
			err = ErrBodyTooLarge
			break
		}
		most := uint64(65536)
		if limit >= 0 {
			most = min(most, uint64(limit+1-len(out)))
		}
		chunk := stream.BlockingRead(most)
		if chunk.IsErr() {
			// closed is the stream's end; a failure's handle is released,
			// or the host keeps it.
			if e := chunk.Err(); e.Tag() == wasi_io_streams.StreamError_LastOperationFailed {
				err = errIncomplete
				e.LastOperationFailed().Drop()
			}
			break
		}
		out = append(out, chunk.Ok()...)
	}
	stream.Drop()
	if err != nil {
		body.Drop()
		return nil, err
	}
	// The stream ended: the body is complete only if its trailers say so.
	trailers := http.IncomingBodyFinish(body)
	got := trailers.Get()
	if got.IsNone() {
		ready := trailers.Subscribe()
		ready.Block()
		ready.Drop()
		got = trailers.Get()
	}
	received, err := bodyCompletion(got)
	// Trailers received are the future's child: dropped first.
	if received != nil {
		received.Drop()
	}
	trailers.Drop()
	if err != nil {
		return nil, err
	}
	return out, nil
}

// bodyTrailers is what a request body's `future-trailers` gets.
type bodyTrailers = witTypes.Option[witTypes.Result[witTypes.Result[witTypes.Option[*http.Fields], http.ErrorCode], witTypes.Unit]]

// bodyCompletion is whether a request body whose stream ended is complete:
// nil only if its trailers came with no error. Trailers received are
// returned, for the caller to release before the future.
func bodyCompletion(got bodyTrailers) (*http.Fields, error) {
	if got.IsNone() {
		return nil, errIncomplete // never came
	}
	outer := got.Some()
	if outer.IsErr() || outer.Ok().IsErr() {
		return nil, errIncomplete // already taken, or the body failed
	}
	if t := outer.Ok().Ok(); t.IsSome() {
		return t.Some(), nil
	}
	return nil, nil
}

func incoming(req *http.IncomingRequest) *Request {
	r := &Request{src: incomingRequest{req}, Method: methodName(req.Method()), Path: "/"}
	if p := req.PathWithQuery(); p.IsSome() {
		r.Path = p.Some()
	}
	if a := req.Authority(); a.IsSome() {
		r.authority = a.Some()
	}
	headers := req.Headers()
	for _, e := range headers.Entries() {
		r.Headers = append(r.Headers, [2]string{e.F0, string(e.F1)})
	}
	headers.Drop()
	return r
}

func methodName(m http.Method) string {
	if m.Tag() == http.Method_Other {
		return m.Other()
	}
	if int(m.Tag()) < len(methodNames) {
		return methodNames[m.Tag()]
	}
	return "GET"
}

// respond sends r, as [Response.withDefaults] completed it.
func respond(out *http.ResponseOutparam, r Response) {
	headers := http.MakeFields()
	for _, h := range r.Headers {
		if !appendField(headers, h[0], h[1]) {
			logLeftOut(h[0])
		}
	}
	resp := http.MakeOutgoingResponse(headers)
	resp.SetStatusCode(r.Status)
	bodyResult := resp.Body()
	http.ResponseOutparamSet(out, witTypes.Ok[*http.OutgoingResponse, http.ErrorCode](resp))
	if bodyResult.IsErr() {
		return
	}
	body := bodyResult.Ok()
	writeAll(body, r.Body)
	http.OutgoingBodyFinish(body, witTypes.None[*http.Fields]())
}

// writeAll writes data to the body's stream; false if the stream broke.
func writeAll(body *http.OutgoingBody, data []byte) bool {
	streamResult := body.Write()
	if streamResult.IsErr() {
		return false
	}
	stream := streamResult.Ok()
	defer stream.Drop()
	// blocking-write-and-flush takes at most 4096 bytes at a time.
	for at := 0; at < len(data); at += 4096 {
		end := min(at+4096, len(data))
		if r := stream.BlockingWriteAndFlush(data[at:end]); r.IsErr() {
			if e := r.Err(); e.Tag() == wasi_io_streams.StreamError_LastOperationFailed {
				e.LastOperationFailed().Drop()
			}
			return false
		}
	}
	return true
}

func appendField(f *http.Fields, name, value string) bool {
	return !f.Append(name, []byte(value)).IsErr()
}

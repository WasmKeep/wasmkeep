//go:build !wasip1 || tinygo

package wasmkeep

// Requests and responses on the bindings wit-bindgen-go generates
// (internal/gen): TinyGo's wasip2 target, and `go test` on the host.

import (
	"go.bytecodealliance.org/cm"

	httptypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasi/http/types"
)

// readIncoming reads a request's whole body (set when built for Wasm).
var readIncoming func(httptypes.IncomingRequest) ([]byte, error)

// incomingRequest is a live request's body.
type incomingRequest struct{ handle httptypes.IncomingRequest }

func (s incomingRequest) read() ([]byte, error) {
	if readIncoming == nil {
		return nil, nil
	}
	return readIncoming(s.handle)
}

func (s incomingRequest) release() { s.handle.ResourceDrop() }

// bodyTrailers is what a request body's `future-trailers` gets.
type bodyTrailers = cm.Option[cm.Result[cm.Result[httptypes.ErrorCodeShape, cm.Option[httptypes.Trailers], httptypes.ErrorCode], cm.Result[httptypes.ErrorCodeShape, cm.Option[httptypes.Trailers], httptypes.ErrorCode], struct{}]]

// bodyCompletion is whether a request body whose stream ended is complete:
// nil only if its trailers came with no error. Trailers received are
// returned, for the caller to release before the future.
func bodyCompletion(got bodyTrailers) (*httptypes.Trailers, error) {
	if got.None() {
		return nil, errIncomplete // never came
	}
	outer := got.Value()
	inner := outer.OK()
	if inner == nil || inner.Err() != nil {
		return nil, errIncomplete // already taken, or the body failed
	}
	if t := inner.OK(); !t.None() {
		v := t.Value()
		return &v, nil
	}
	return nil, nil
}

func incoming(req httptypes.IncomingRequest) *Request {
	r := &Request{src: incomingRequest{req}, Method: methodName(req.Method()), Path: "/"}
	if p := req.PathWithQuery(); !p.None() {
		r.Path = p.Value()
	}
	headers := req.Headers()
	for _, e := range headers.Entries().Slice() {
		r.Headers = append(r.Headers, [2]string{string(e.F0), string(e.F1.Slice())})
	}
	headers.ResourceDrop()
	return r
}

func methodName(m httptypes.Method) string {
	if o := m.Other(); o != nil {
		return *o
	}
	if int(m.Tag()) < len(methodNames) {
		return methodNames[m.Tag()]
	}
	return "GET"
}

// respond sends r, as [Response.withDefaults] completed it.
func respond(out httptypes.ResponseOutparam, r Response) {
	headers := httptypes.NewFields()
	for _, h := range r.Headers {
		appendField(headers, h[0], h[1])
	}
	resp := httptypes.NewOutgoingResponse(headers)
	resp.SetStatusCode(httptypes.StatusCode(r.Status))
	bodyResult := resp.Body()
	body := bodyResult.OK()
	httptypes.ResponseOutparamSet(out, cm.OK[cm.Result[httptypes.ErrorCodeShape, httptypes.OutgoingResponse, httptypes.ErrorCode]](resp))
	if body == nil {
		return
	}
	writeAll(*body, r.Body)
	httptypes.OutgoingBodyFinish(*body, cm.None[httptypes.Trailers]())
}

// writeAll writes data to the body's stream; false if the stream broke.
func writeAll(body httptypes.OutgoingBody, data []byte) bool {
	streamResult := body.Write()
	stream := streamResult.OK()
	if stream == nil {
		return false
	}
	defer stream.ResourceDrop()
	// blocking-write-and-flush takes at most 4096 bytes at a time.
	for at := 0; at < len(data); at += 4096 {
		end := min(at+4096, len(data))
		if r := stream.BlockingWriteAndFlush(cm.ToList(data[at:end])); r.IsErr() {
			return false
		}
	}
	return true
}

func appendField(f httptypes.Fields, name, value string) bool {
	r := f.Append(httptypes.FieldName(name), httptypes.FieldValue(cm.ToList([]byte(value))))
	return !r.IsErr()
}

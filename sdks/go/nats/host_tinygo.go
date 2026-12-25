//go:build !wasip1 || tinygo

package nats

// NATS on the TinyGo bindings (internal/gen; `go test` on the host builds
// them too). host_std.go is this file with other imports.

import (
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_nats"
	connect "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_types"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

func hostError(e host.Error, request bool) error {
	switch e.Tag() {
	case host.Error_Server:
		return &Error{Kind: Server, Detail: e.Server()}
	case host.Error_NoResponders:
		return &Error{Kind: NoResponders}
	case host.Error_Jetstream:
		j := e.Jetstream()
		return &Error{Kind: JetStream, Detail: j.Description, Code: j.Code, ErrCode: j.ErrCode}
	}
	switch ce := e.Connect(); ce.Tag() {
	case connect.ConnectError_NotAllowed:
		return connectError(NotAllowed, ce.NotAllowed(), request)
	case connect.ConnectError_Unavailable:
		return connectError(Unavailable, ce.Unavailable(), request)
	case connect.ConnectError_Timeout:
		return connectError(Timeout, "", request)
	case connect.ConnectError_TooLarge:
		return connectError(TooLarge, "", request)
	default:
		return connectError(UnknownOutcome, ce.UnknownOutcome(), request)
	}
}

func hostTimeout(ms uint32) wit.Option[uint32] {
	if ms == 0 {
		return wit.None[uint32]()
	}
	return wit.Some[uint32](ms)
}

func hostHeaders(headers []Header) []host.Header {
	out := make([]host.Header, 0, len(headers))
	for _, h := range headers {
		out = append(out, host.Header{Name: h[0], Value: h[1]})
	}
	return out
}

// hostPublish: the acknowledgement is nil without `stream`.
func hostPublish(ms uint32, stream bool, binding, subject string, payload []byte, headers []Header) (*Ack, error) {
	options := host.PublishOptions{TimeoutMs: hostTimeout(ms), Jetstream: stream}
	r := host.Publish(binding, subject, hostHeaders(headers), payload, options)
	if r.IsErr() {
		return nil, hostError(r.Err(), false)
	}
	if r.Ok().IsNone() {
		return nil, nil
	}
	a := r.Ok().Some()
	return &Ack{Stream: a.Stream, Sequence: a.Sequence, Duplicate: a.Duplicate}, nil
}

func hostRequest(ms uint32, binding, subject string, payload []byte, headers []Header) (*Reply, error) {
	options := host.RequestOptions{TimeoutMs: hostTimeout(ms)}
	r := host.Request(binding, subject, hostHeaders(headers), payload, options)
	if r.IsErr() {
		return nil, hostError(r.Err(), true)
	}
	reply := r.Ok()
	out := &Reply{Payload: append([]byte{}, reply.Payload...)}
	for _, h := range reply.Headers {
		out.Headers = append(out.Headers, Header{h.Name, h.Value})
	}
	return out, nil
}

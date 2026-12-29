// Package nats is NATS through a binding the app declares (ADR 0032): [Publish]
// a message, into a JetStream stream with [PublishToStream], or send a [Request]
// and wait for its first reply, on a connection the node keeps in a pool. The
// app names the binding (`[connections.events]` with `kind = "nats"` in
// `wasmkeep.toml`); the node holds the URL and its credentials, and never hands
// them over. There is no subscribe: an actor cannot be woken by a message.
//
//	// Core NATS: returns once the server has the message.
//	err := nats.Publish("events", "orders.created", body)
//
//	// Into a stream, keyed by the caller's request: sent again after an
//	// unknown outcome, the stream keeps it once.
//	ack, err := nats.PublishToStream("events", "orders.created", body, nats.Header{"Nats-Msg-Id", key})
//
//	// A service's answer.
//	reply, err := nats.Request("events", "pricing.quote", []byte("sku-1"))
//
// SafeToRetry covers Unavailable and NoResponders. For NoResponders, retry
// only if your services never send a bare 503. UnknownOutcome means the message may have been
// delivered or kept (Timeout, UnknownOutcome, and TooLarge on a reply). The host
// never sends a message twice: a retry is the caller's, and a publish into a
// stream retried after an unknown outcome carries a `Nats-Msg-Id` header, so
// that the stream keeps it once (within its duplicate window).
//
// A component that does not use this package imports no `wasmkeep:connect/nats`.
// One that does is deployed only once every node of the app carries the NATS
// connector.
package nats

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// Kind is why a call failed.
type Kind string

const (
	// Server: the server's permissions refused the message (the node's text).
	Server Kind = "server"
	// NoResponders is the bare 503 status. A service can send it after
	// acting on a request.
	NoResponders Kind = "no-responders"
	// JetStream: the stream refused the message and did not keep it
	// ([Error.Code], [Error.ErrCode]).
	JetStream Kind = "jetstream"
	// NotAllowed: the binding does not exist, this class is not listed, it has
	// no URL, or the subject or a header was refused before anything was sent
	// (`$SYS.`, `_INBOX.`, a wildcard).
	NotAllowed Kind = "not-allowed"
	// Unavailable: nothing was sent: safe to retry.
	Unavailable Kind = "unavailable"
	// Timeout: no answer in time after the message was sent: an unknown
	// outcome.
	Timeout Kind = "timeout"
	// UnknownOutcome: the connection broke once the message may have left.
	UnknownOutcome Kind = "unknown-outcome"
	// TooLarge: the message passed the server's largest payload or the request
	// cap (nothing sent), or a request's reply passed the binding's caps (the
	// request went).
	TooLarge Kind = "too-large"
)

// Error is a failed call. Match a kind with errors.Is and the sentinels
// ([ErrTimeout], ...), or read the fields with errors.As.
type Error struct {
	Kind Kind
	// Detail is the host's text.
	Detail string
	// Code and ErrCode are the status code and JetStream's own code, for
	// JetStream: 10071 for a wrong last sequence.
	Code    uint16
	ErrCode uint16
	// UnknownOutcome: the message may have been delivered or kept. Send it
	// again only if it is keyed.
	UnknownOutcome bool
}

// The sentinels, one per kind: errors.Is(err, nats.ErrNoResponders) holds for
// any *Error of that kind.
var (
	ErrServer         = &Error{Kind: Server}
	ErrNoResponders   = &Error{Kind: NoResponders}
	ErrJetStream      = &Error{Kind: JetStream}
	ErrNotAllowed     = &Error{Kind: NotAllowed}
	ErrUnavailable    = &Error{Kind: Unavailable}
	ErrTimeout        = &Error{Kind: Timeout}
	ErrUnknownOutcome = &Error{Kind: UnknownOutcome}
	ErrTooLarge       = &Error{Kind: TooLarge}
)

// SafeToRetry reports Unavailable or NoResponders. For NoResponders,
// retry only if your services never send a bare 503 themselves.
func (e *Error) SafeToRetry() bool { return e.Kind == Unavailable || e.Kind == NoResponders }

// Is matches any *Error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

func (e *Error) Error() string {
	switch e.Kind {
	case NoResponders:
		return "no responders: retry only if your services never send a bare 503"
	case JetStream:
		return "jetstream " + strconv.Itoa(int(e.Code)) + " (" + strconv.Itoa(int(e.ErrCode)) + "): " + e.Detail
	case NotAllowed:
		return "not allowed: " + e.Detail
	case Timeout:
		return "timeout: the message may have been delivered"
	case UnknownOutcome:
		return "unknown outcome: " + e.Detail
	case TooLarge:
		if e.UnknownOutcome {
			return "too large: the request may have been delivered"
		}
		return "too large: nothing was sent"
	}
	return string(e.Kind) + ": " + e.Detail
}

// connectError: a request that is too large may have gone, its reply being the
// one over the cap.
func connectError(kind Kind, detail string, request bool) *Error {
	unknown := kind == Timeout || kind == UnknownOutcome || kind == TooLarge && request
	return &Error{Kind: kind, Detail: detail, UnknownOutcome: unknown}
}

// Header is a message header, its name and its value. A name may come more than
// once.
type Header [2]string

// Ack is a JetStream stream's acknowledgement of a published message.
type Ack struct {
	Stream   string
	Sequence uint64
	// Duplicate: the stream already held a message with this `Nats-Msg-Id`
	// within its duplicate window, and kept the earlier one.
	Duplicate bool
}

// Reply is a request's reply: its headers, in order, and its body.
type Reply struct {
	Headers []Header
	Payload []byte
}

// Header is the first value of the header name (compared without case), or "".
func (r *Reply) Header(name string) string {
	for _, h := range r.Headers {
		if strings.EqualFold(h[0], name) {
			return h[1]
		}
	}
	return ""
}

// Options bounds a call.
type Options struct {
	// Timeout is 2 s by default (0), never past the event's deadline.
	Timeout time.Duration
}

func (o Options) ms() uint32 {
	ms := (o.Timeout + time.Millisecond - 1) / time.Millisecond
	return uint32(min(max(ms, 0), math.MaxUint32))
}

// Publish publishes payload on subject: it returns once the server has the
// message, which says nothing of a JetStream stream (see [PublishToStream]). The
// error is an [*Error].
func Publish(binding, subject string, payload []byte, headers ...Header) error {
	return PublishWith(Options{}, binding, subject, payload, headers...)
}

// PublishWith is [Publish] with options.
func PublishWith(o Options, binding, subject string, payload []byte, headers ...Header) error {
	_, err := hostPublish(o.ms(), false, binding, subject, payload, headers)
	return err
}

// PublishToStream publishes into the JetStream stream that holds subject, and
// returns its acknowledgement. No stream for the subject is NoResponders. The
// error is an [*Error].
func PublishToStream(binding, subject string, payload []byte, headers ...Header) (Ack, error) {
	return PublishToStreamWith(Options{}, binding, subject, payload, headers...)
}

// PublishToStreamWith is [PublishToStream] with options.
func PublishToStreamWith(o Options, binding, subject string, payload []byte, headers ...Header) (Ack, error) {
	ack, err := hostPublish(o.ms(), true, binding, subject, payload, headers)
	if err != nil {
		return Ack{}, err
	}
	if ack == nil {
		return Ack{}, connectError(UnknownOutcome, "the stream's acknowledgement is missing", false)
	}
	return *ack, nil
}

// Request sends payload on subject with a reply subject the node owns, and
// returns the first reply. Nobody listening is NoResponders; no reply in time is
// Timeout. The error is an [*Error].
func Request(binding, subject string, payload []byte, headers ...Header) (*Reply, error) {
	return RequestWith(Options{}, binding, subject, payload, headers...)
}

// RequestWith is [Request] with options.
func RequestWith(o Options, binding, subject string, payload []byte, headers ...Header) (*Reply, error) {
	return hostRequest(o.ms(), binding, subject, payload, headers)
}

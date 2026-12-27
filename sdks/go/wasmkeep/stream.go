package wasmkeep

import (
	"io"
	"time"
)

// StreamError counts body bytes consumed, including an incomplete event.
type StreamError struct {
	Kind, Sent string
	BytesRead  uint32
}

func (e *StreamError) Error() string { return e.Kind }

func streamError(f streamFailure) error {
	kinds := [...]string{"not-allowed", "unavailable", "timeout", "unknown-outcome", "invalid-request", "too-large"}
	sent := [...]string{"no", "maybe"}
	return &StreamError{kinds[f.Kind], sent[f.Sent], f.BytesRead}
}

// ServerEvent is a complete event. Retry is in milliseconds.
type ServerEvent struct {
	Event, Data, ID string
	Retry           *uint32
}

// Answer holds a response head and an event-scoped reader.
type Answer struct {
	Status  uint16
	Headers [][2]string
	handle  uint64
	done    bool
}

// Open waits for the head. Exceeding Limit fails a read. Defer Close.
func Open(url string, opts FetchOptions) (*Answer, error) {
	if opts.Method == "" {
		opts.Method = "GET"
	}
	if opts.Timeout < 0 || opts.Limit < 0 {
		return nil, &StreamError{Kind: "invalid-request", Sent: "no"}
	}
	headers := make([]streamHeader, len(opts.Headers))
	for i, h := range opts.Headers {
		headers[i] = streamHeader{F0: h[0], F1: h[1]}
	}
	ms := min(opts.Timeout, 60*time.Second).Milliseconds()
	if opts.Timeout > 0 && ms == 0 {
		ms = 1
	}
	r := openStream(opts.Method, url, headers, opts.Body, uint32(ms), uint32(min(opts.Limit, 16<<20)))
	if r.IsErr() {
		return nil, streamError(r.Err())
	}
	head := r.Ok()
	a := &Answer{Status: head.Status, handle: head.Handle}
	for _, h := range head.Headers {
		a.Headers = append(a.Headers, [2]string{h.F0, h.F1})
	}
	return a, nil
}

// Read returns a group of bytes. Empty means idle. io.EOF marks the end.
func (a *Answer) Read() ([]byte, error) {
	if a.done {
		return nil, io.EOF
	}
	r := readStream(a.handle)
	a.done = true
	if r.IsErr() {
		return nil, streamError(r.Err())
	}
	if !r.Ok().IsSome() {
		return nil, io.EOF
	}
	a.done = false
	return r.Ok().Some(), nil
}

// Events reads one group of complete events instead of bytes.
func (a *Answer) Events() ([]ServerEvent, error) {
	if a.done {
		return nil, io.EOF
	}
	r := streamEvents(a.handle)
	a.done = true
	if r.IsErr() {
		return nil, streamError(r.Err())
	}
	if !r.Ok().IsSome() {
		return nil, io.EOF
	}
	a.done = false
	batch := r.Ok().Some()
	out := make([]ServerEvent, len(batch))
	for i, e := range batch {
		out[i] = ServerEvent{Event: e.Event, Data: e.Data, ID: e.Id}
		if e.Retry.IsSome() {
			ms := e.Retry.Some()
			out[i].Retry = &ms
		}
	}
	return out, nil
}

// Close discards the unread body.
func (a *Answer) Close() {
	if !a.done {
		closeStream(a.handle)
		a.done = true
	}
}

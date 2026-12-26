package wasmkeep

import (
	"errors"
	"os"
	"strconv"
)

// Request is an incoming HTTP request, or a call from another actor. Path
// is relative to the actor (`/actor/<class>/<name>` removed) and includes
// the query.
type Request struct {
	Method string
	Path   string
	// Headers in the order they arrived, names in lower case.
	Headers [][2]string

	// src is a live request's body, read on first use; nil once the
	// handler returned, and in [NewRequest]'s requests.
	src       bodySource
	authority string
	body      []byte
	bodyErr   error
	bodyRead  bool
}

// Header is the first value of the header name (any case), or "".
func (r *Request) Header(name string) string {
	v, _ := r.LookupHeader(name)
	return v
}

// LookupHeader is the first value of the header name (any case), and
// whether the request has it.
func (r *Request) LookupHeader(name string) (string, bool) {
	for _, h := range r.Headers {
		if equalFold(h[0], name) {
			return h[1], true
		}
	}
	return "", false
}

// Body is the whole request body, read on first use. It panics if the
// body broke off before its end (the instance then fails the request
// rather than act on part of a body): use [Request.ReadBody] to answer
// that case yourself.
func (r *Request) Body() []byte {
	b, err := r.ReadBody()
	if err != nil {
		panic("wasmkeep: " + err.Error())
	}
	return b
}

// ReadBody is the whole request body, read on first use, or nil and an
// error if the body broke off before its end (the client went away, or
// the host reported the body's completion as failed). Never a part of
// the body; a failed read stays failed.
func (r *Request) ReadBody() ([]byte, error) { return r.readBody(-1) }

// ErrBodyTooLarge is a request body that is longer than the limit given to
// [Request.ReadBodyUpTo].
var ErrBodyTooLarge = errors.New("the request body is too large")

// ReadBodyUpTo is the request body, or nil and [ErrBodyTooLarge] when it is longer
// than limit bytes: at most limit+1 are read, whatever Content-Length says or
// however the client chunks it, so check a size this way rather than after reading
// it all. A body that was found too large is gone: any later read says so too.
func (r *Request) ReadBodyUpTo(limit int) ([]byte, error) { return r.readBody(max(limit, 0)) }

// readBody reads up to limit bytes; all of them if it is negative.
func (r *Request) readBody(limit int) ([]byte, error) {
	if !r.bodyRead {
		r.bodyRead = true
		if r.src != nil {
			r.body, r.bodyErr = r.src.read(limit)
		}
	}
	if r.bodyErr != nil {
		return nil, r.bodyErr
	}
	if limit >= 0 && len(r.body) > limit {
		return nil, ErrBodyTooLarge
	}
	return r.body, nil
}

// Text is the body as a string; it panics like [Request.Body].
func (r *Request) Text() string { return string(r.Body()) }

// NewRequest makes a request for a test of a Fetch handler, with body as
// its body.
func NewRequest(method, path string, headers [][2]string, body []byte) *Request {
	return &Request{Method: method, Path: path, Headers: headers, body: body, bodyRead: true}
}

// Response is what Fetch answers.
type Response struct {
	Status uint16
	// Headers sent in this order. Without a content-type, the response is
	// `text/plain; charset=utf-8`. One the host refuses (its name or its
	// value is not a header's) is left out, and logged.
	Headers [][2]string
	Body    []byte
}

// Text is a response with a text body.
func Text(status uint16, body string) Response {
	return Response{Status: status, Body: []byte(body)}
}

// Bytes is a response with body and its content type.
func Bytes(status uint16, contentType string, body []byte) Response {
	return Response{Status: status, Headers: [][2]string{{"content-type", contentType}}, Body: body}
}

// JSON is a response whose body is already JSON text.
func JSON(status uint16, json string) Response {
	return Bytes(status, "application/json", []byte(json))
}

// WithHeader adds a header to the response.
func (r Response) WithHeader(name, value string) Response {
	r.Headers = append(r.Headers, [2]string{name, value})
	return r
}

// bodySource is where a live request's body comes from: the host's
// incoming request, in the bindings the package is built with.
type bodySource interface {
	// read reads the whole body: nil and errIncomplete if it broke off, or
	// ErrBodyTooLarge once it is longer than limit (negative: none).
	read(limit int) ([]byte, error)
	// release drops the request.
	release()
}

// errIncomplete is a request body that broke off.
var errIncomplete = errors.New("the request body broke off before its end")

// release drops a live request once its handler returned.
func (r *Request) release() {
	if r.src != nil {
		r.src.release()
		r.src = nil
	}
}

// serve runs the actor's Fetch on a live request and releases it: what the
// host's incoming handler answers.
func serve(r *Request) Response {
	var resp Response
	if current.Fetch == nil {
		resp = Text(404, "no fetch handler\n")
	} else {
		resp = current.Fetch(r)
	}
	r.release()
	return resp.withDefaults()
}

// withDefaults is r as it is sent: status 200 unless given, a text
// content type and the body's length unless given.
func (r Response) withDefaults() Response {
	typed, sized := false, false
	for _, h := range r.Headers {
		typed = typed || equalFold(h[0], "content-type")
		sized = sized || equalFold(h[0], "content-length")
	}
	headers := make([][2]string, 0, len(r.Headers)+2)
	if !typed {
		headers = append(headers, [2]string{"content-type", "text/plain; charset=utf-8"})
	}
	headers = append(headers, r.Headers...)
	if !sized {
		headers = append(headers, [2]string{"content-length", strconv.Itoa(len(r.Body))})
	}
	r.Headers = headers
	if r.Status == 0 {
		r.Status = 200
	}
	return r
}

// logLeftOut logs a response header the host refused, without its value.
func logLeftOut(name string) {
	os.Stderr.WriteString("response header " + strconv.Quote(name) + " left out: not a header's name or value\n")
}

var methodNames = [...]string{"GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH"}

// equalFold compares ASCII header names regardless of case.
func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

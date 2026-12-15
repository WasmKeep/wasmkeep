package wasmkeep

import "github.com/wasmkeep/wasmkeep/sdks/go/call"

// ---------------------------------------------------------------- actors

// Address is an actor's address. Within a tenant, Class + "/" + Name is
// what [Call] takes.
type Address struct {
	Tenant string
	Class  string
	Name   string
}

// CallRequest is a request to another actor. An empty Method is GET, an
// empty Path "/".
type CallRequest struct {
	Method  string
	Path    string
	Headers [][2]string
	Body    []byte
}

// methodAndPath is the request's method and path, GET and "/" unless
// given.
func (req CallRequest) methodAndPath() (string, string) {
	method, path := req.Method, req.Path
	if method == "" {
		method = "GET"
	}
	if path == "" {
		path = "/"
	}
	return method, path
}

// Caller is the [call.Caller] the kv, queue and workflow clients send
// through: kv.New("kv", 8, wasmkeep.Caller).
func Caller(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
	resp, err := Call(address, CallRequest{Method: method, Path: path, Headers: headers, Body: body})
	if err != nil {
		return 0, nil, err
	}
	return resp.Status, resp.Body, nil
}

var _ call.Caller = Caller

// HeaderCaller is the [call.HeaderCaller] the aggregation client sends
// through: aggregate.New("views", wasmkeep.HeaderCaller). It is [Caller]
// with the answer's headers.
func HeaderCaller(address, method, path string, headers [][2]string, body []byte) (call.Answer, error) {
	resp, err := Call(address, CallRequest{Method: method, Path: path, Headers: headers, Body: body})
	if err != nil {
		return call.Answer{}, err
	}
	return call.Answer{Status: resp.Status, Headers: resp.Headers, Body: resp.Body}, nil
}

var _ call.HeaderCaller = HeaderCaller

// ------------------------------------------------------------- websockets

// SendError is why a message was not queued: "unknown-connection" (closed,
// or another actor's) or "backpressure" (the client is not reading fast
// enough; the message was dropped).
type SendError struct{ Kind string }

func (e *SendError) Error() string { return "websocket send: " + e.Kind }

func contains(list []uint64, v uint64) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

//go:build wasip1 && !tinygo

// Package export_wasi_http_incoming_handler is the actor's request
// handler, at the path the generated wit_exports calls it: it calls the
// function the wasmkeep package put in [Exports] when it was initialized.
// Written by hand (scripts/generate.sh keeps it).
package export_wasi_http_incoming_handler

import "github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen/imports/wasi_http_types"

// Exports is the handler's implementation.
var Exports struct {
	Handle func(req *wasi_http_types.IncomingRequest, out *wasi_http_types.ResponseOutparam)
}

func Handle(req *wasi_http_types.IncomingRequest, out *wasi_http_types.ResponseOutparam) {
	Exports.Handle(req, out)
}

//go:build tinygo.wasm

package wasmkeep

// The component's exports on the bindings `wit-bindgen go` generates
// (internal/gen), registered only when TinyGo builds for Wasm: on the
// host, `go test` links without them.

import (
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/exports/export_wasi_http_incoming_handler"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/exports/export_wit_world"
	_ "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/exports/wit_exports" // the exports themselves
	http "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_http_types"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_websockets"
	witTypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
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

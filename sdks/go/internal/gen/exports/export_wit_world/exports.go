//go:build !wasip1 || tinygo

// Package export_wit_world is the actor world's five hooks, at the path
// the generated wit_exports calls them: each calls the function the
// wasmkeep package put in [Exports] when it was initialized. Written by
// hand (scripts/generate.sh keeps it).
package export_wit_world

import (
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_websockets"
	witTypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

// Hook is what a hook that can fail returns.
type Hook = witTypes.Result[witTypes.Unit, string]

// Exports is the hooks' implementations.
var Exports struct {
	OnInit             func() Hook
	OnAlarm            func() Hook
	OnWebsocketOpen    func(conn uint64, path string) Hook
	OnWebsocketMessage func(conn uint64, msg wasmkeep_actor_websockets.Message)
	OnWebsocketClose   func(conn uint64, code uint16, reason string)
}

func OnInit() Hook  { return Exports.OnInit() }
func OnAlarm() Hook { return Exports.OnAlarm() }

func OnWebsocketOpen(conn uint64, path string) Hook {
	return Exports.OnWebsocketOpen(conn, path)
}

func OnWebsocketMessage(conn uint64, msg wasmkeep_actor_websockets.Message) {
	Exports.OnWebsocketMessage(conn, msg)
}

func OnWebsocketClose(conn uint64, code uint16, reason string) {
	Exports.OnWebsocketClose(conn, code, reason)
}

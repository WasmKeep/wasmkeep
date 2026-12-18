//go:build wasip1 && !tinygo

package stdpin

import witRuntime "go.bytecodealliance.org/pkg/wit/runtime"

func init() {
	unpin = witRuntime.Unpin
}

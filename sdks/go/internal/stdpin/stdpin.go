//go:build wasip1 && !tinygo

// Package stdpin releases what the host writes into a standard-Go guest
// once it has been lifted (the TinyGo bindings free it instead: see
// ../wit/runtime/lift.go).
//
// Upstream's cabi_realloc (go.bytecodealliance.org/pkg/wit/runtime) pins
// every allocation the host makes, for an import's results as for an
// export's parameters, in one pinner, so that the collector cannot reclaim
// it while the guest knows it only as an integer the host wrote. Only an
// export that lifts parameters unpins it, through runtime.Unpin, so the
// results of every import made from any other export (an HTTP request,
// init, an alarm) stayed pinned for the life of the instance.
//
// scripts/generate.sh runs each import whose results come back through
// memory, and each export that lifts parameters, between Enter and Leave
// (Leave in place of the export's runtime.Unpin). Leave unpins once no
// import or export is left between the two, so once every value lifted so
// far holds its memory through Go pointers, which keep what it uses
// alive; the rest is collected. Goroutines can switch inside a lift (an
// allocation may wait for the collector), which is why it counts rather
// than unpinning as each lift ends.
package stdpin

import (
	"sync/atomic"

	witRuntime "go.bytecodealliance.org/pkg/wit/runtime"
)

var lifting atomic.Int32

// Enter: what the host writes from now on must stay pinned until Leave.
func Enter() {
	lifting.Add(1)
}

// Leave: everything the host wrote since Enter has been lifted.
func Leave() {
	if lifting.Add(-1) == 0 {
		witRuntime.Unpin()
	}
}

//go:build !tinygo.wasm

package runtime

import "unsafe"

// The bindings in internal/gen also build on the host (`go vet`,
// `go test`), where no host writes into Go memory: free only reports the
// pointer to the package's tests.
var freeHook func(pointer unsafe.Pointer)

func free(pointer unsafe.Pointer) {
	if freeHook != nil {
		freeHook(pointer)
	}
}

//go:build tinygo.wasm

package runtime

import "unsafe"

// libcFree is the free TinyGo's runtime exports with its malloc and
// cabi_realloc (runtime/arch_tinygowasm_malloc.go): it releases one of
// their allocations at once, and stops the program on a pointer they did
// not return, so a double free fails loudly instead of corrupting the heap.
//
//export free
func libcFree(pointer unsafe.Pointer)

func free(pointer unsafe.Pointer) {
	libcFree(pointer)
}

// Package runtime is go.bytecodealliance.org/pkg/wit/runtime v0.4.1, the
// runtime support of the bindings `wit-bindgen go` generates, patched to
// build with TinyGo (see ../README.md). Only the TinyGo bindings in
// internal/gen use it; standard Go keeps the upstream package.
package runtime

import (
	"runtime"
	"unsafe"
)

type Handle struct {
	value int32
}

func (h *Handle) Use() int32 {
	if h.value == 0 {
		panic("nil handle")
	}
	return h.value
}

func (h *Handle) Take() int32 {
	if h.value == 0 {
		panic("nil handle")
	}
	value := h.value
	h.value = 0
	return value
}

func (h *Handle) Set(value int32) {
	if value == 0 {
		panic("nil handle")
	}
	if h.value != 0 {
		panic("handle already set")
	}
	h.value = value
}

func (h *Handle) TakeOrNil() int32 {
	value := h.value
	h.value = 0
	return value
}

func MakeHandle(value int32) *Handle {
	if value == 0 {
		panic("nil handle")
	}
	return &Handle{value}
}

// Allocate returns size bytes of zeroed Go memory aligned to align, pinned
// by pinner: the generated code's return areas and lowered lists. TinyGo's
// collector does not move objects; the pin keeps the memory reachable
// until the pinner is unpinned, after the host call that reads it.
func Allocate(pinner *runtime.Pinner, size, align uintptr) unsafe.Pointer {
	pointer := allocateRaw(size, align)
	pinner.Pin(pointer)
	return pointer
}

func allocateRaw(size, align uintptr) unsafe.Pointer {
	if size == 0 {
		return nil
	}

	if size%align != 0 {
		panic("size is not compatible with alignment")
	}

	switch align {
	case 1:
		return unsafe.Pointer(unsafe.SliceData(make([]uint8, size)))
	case 2:
		return unsafe.Pointer(unsafe.SliceData(make([]uint16, size/align)))
	case 4:
		return unsafe.Pointer(unsafe.SliceData(make([]uint32, size/align)))
	case 8:
		return unsafe.Pointer(unsafe.SliceData(make([]uint64, size/align)))
	default:
		panic("unsupported alignment")
	}
}

// Unpin is called by the generated exports once they have read their
// parameters. Upstream it unpins what its own cabi_realloc allocated for
// them; here TinyGo's runtime provides cabi_realloc (see ../README.md), so
// there is nothing to unpin.
func Unpin() {}

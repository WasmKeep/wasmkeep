package runtime

import "unsafe"

// The host writes an import's results (and an export's parameters) into
// memory it allocates with the guest's cabi_realloc: one allocation per
// string, and one per list, whose elements may hold further strings and
// lists. TinyGo's cabi_realloc keeps each allocation until free is called
// on it. The generated lifting code, as wit-bindgen writes it, aliases
// that memory (unsafe.String, unsafe.Slice) and frees nothing, so every
// value the host returned stayed allocated for the life of the instance.
// scripts/generate.sh rewrites the lifting in internal/gen to call these
// helpers instead (see ../README.md): each copies what it lifts into memory
// the Go collector owns, then frees the host's allocation.
//
// Each host allocation is freed exactly once, after the last read of it:
// a string's or a primitive list's right after its copy, a list of
// records' (or of strings, lists, variants) after the loop that lifts its
// elements, so after every allocation those elements point to. Nothing
// lifted points into freed memory.

// primitive is what LiftSlice copies: element types without pointers.
type primitive interface {
	~bool | ~int8 | ~uint8 | ~int16 | ~uint16 | ~int32 | ~uint32 |
		~int64 | ~uint64 | ~float32 | ~float64
}

// LiftString returns a copy of the length bytes at pointer and frees them.
// An empty string has no allocation (cabi_realloc returns nil for size
// zero) and frees nothing.
func LiftString(pointer *uint8, length uint32) string {
	if length == 0 {
		return ""
	}
	value := string(unsafe.Slice(pointer, length))
	free(unsafe.Pointer(pointer))
	return value
}

// LiftSlice returns a copy of the length elements at pointer and frees
// them. An empty list has no allocation and frees nothing; it lifts as nil,
// as unsafe.Slice of the nil pointer the host passes for it did.
func LiftSlice[T primitive](pointer *T, length uint32) []T {
	if length == 0 {
		return nil
	}
	value := make([]T, length)
	copy(value, unsafe.Slice(pointer, length))
	free(unsafe.Pointer(pointer))
	return value
}

// FreeList frees a list's elements once the loop lifting them has read
// them all. An empty list has no allocation and frees nothing.
func FreeList(pointer unsafe.Pointer, length uint32) {
	if length != 0 {
		free(pointer)
	}
}

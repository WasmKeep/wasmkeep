package runtime

import (
	"testing"
	"unsafe"
)

// recordFrees records what free is called with for the test's duration.
func recordFrees(t *testing.T) *[]unsafe.Pointer {
	t.Helper()
	var freed []unsafe.Pointer
	freeHook = func(p unsafe.Pointer) { freed = append(freed, p) }
	t.Cleanup(func() { freeHook = nil })
	return &freed
}

func TestLiftStringCopiesThenFreesOnce(t *testing.T) {
	freed := recordFrees(t)
	host := []byte("hello, host")
	s := LiftString(&host[0], uint32(len(host)))
	if len(*freed) != 1 || (*freed)[0] != unsafe.Pointer(&host[0]) {
		t.Fatalf("freed %v, want the host's pointer once", *freed)
	}
	for i := range host { // the allocator reuses the freed memory
		host[i] = 'x'
	}
	if s != "hello, host" {
		t.Fatalf("lifted %q points into the freed buffer", s)
	}
}

func TestLiftSliceCopiesThenFreesOnce(t *testing.T) {
	freed := recordFrees(t)
	host := []uint64{1, 2, 3}
	v := LiftSlice(&host[0], 3)
	if len(*freed) != 1 || (*freed)[0] != unsafe.Pointer(&host[0]) {
		t.Fatalf("freed %v, want the host's pointer once", *freed)
	}
	host[0], host[1], host[2] = 0, 0, 0
	sub := v[1:]
	if v[0] != 1 || sub[0] != 2 || sub[1] != 3 {
		t.Fatalf("lifted %v points into the freed buffer", v)
	}

	bytes := []uint8{9, 8}
	b := LiftSlice(&bytes[0], 2)
	bytes[0] = 0
	if b[0] != 9 || len(*freed) != 2 {
		t.Fatalf("lifted %v, freed %d", b, len(*freed))
	}
}

func TestEmptyValuesFreeNothing(t *testing.T) {
	freed := recordFrees(t)
	if s := LiftString(nil, 0); s != "" {
		t.Fatalf("lifted %q", s)
	}
	// The host may pass any pointer with a zero length: it was not
	// allocated, so freeing it would stop the program.
	var x uint8
	if s := LiftString(&x, 0); s != "" {
		t.Fatalf("lifted %q", s)
	}
	if v := LiftSlice[uint8](nil, 0); v != nil {
		t.Fatalf("lifted %v, want nil", v)
	}
	if v := LiftSlice(&x, 0); v != nil {
		t.Fatalf("lifted %v, want nil", v)
	}
	FreeList(nil, 0)
	FreeList(unsafe.Pointer(&x), 0)
	if len(*freed) != 0 {
		t.Fatalf("freed %v, want nothing", *freed)
	}
	FreeList(unsafe.Pointer(&x), 1)
	if len(*freed) != 1 || (*freed)[0] != unsafe.Pointer(&x) {
		t.Fatalf("freed %v, want the list once", *freed)
	}
}

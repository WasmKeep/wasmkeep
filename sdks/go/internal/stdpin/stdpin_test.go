package stdpin

import (
	"sync"
	"testing"
)

// countUnpins replaces unpin for the test's duration and returns how many
// times it ran.
func countUnpins(t *testing.T) *int {
	t.Helper()
	if lifting.Load() != 0 {
		t.Fatalf("a lift is still counted: %d", lifting.Load())
	}
	unpins := 0
	saved := unpin
	unpin = func() { unpins++ }
	t.Cleanup(func() { unpin = saved; lifting.Store(0) })
	return &unpins
}

func TestNestedLiftsUnpinOnceTheOuterLeaves(t *testing.T) {
	unpins := countUnpins(t)
	Enter() // an export lifting its parameters ...
	Enter() // ... calls an import
	Enter() // ... which another import nests in
	Leave()
	Leave()
	if *unpins != 0 {
		t.Fatalf("unpinned %d times while the outer lift was running", *unpins)
	}
	Leave()
	if *unpins != 1 {
		t.Fatalf("unpinned %d times, want once when the last lift left", *unpins)
	}
	Enter()
	Leave()
	if *unpins != 2 {
		t.Fatalf("unpinned %d times, want once more after a later lift", *unpins)
	}
}

func TestLeaveWithoutEnterPanicsAndKeepsTheCount(t *testing.T) {
	unpins := countUnpins(t)
	leave := func() (panicked bool) {
		defer func() { panicked = recover() != nil }()
		Leave()
		return false
	}
	if !leave() {
		t.Fatal("a Leave without Enter did not panic")
	}
	if lifting.Load() != 0 || *unpins != 0 {
		t.Fatalf("count %d, unpins %d after the stray Leave; want 0 and 0", lifting.Load(), *unpins)
	}
	// The count still works after it.
	Enter()
	Leave()
	Enter()
	Leave()
	if *unpins != 2 {
		t.Fatalf("unpinned %d times, want 2", *unpins)
	}
}

// Two lifts overlap on two goroutines (a goroutine can be parked inside a
// lift, waiting for the collector, while another runs): the one that ends
// first must not unpin what the other has not lifted yet.
func TestOverlappingLiftsUnpinOnlyWhenBothEnded(t *testing.T) {
	unpins := countUnpins(t)
	var mu sync.Mutex // unpins is read across goroutines
	unpin = func() { mu.Lock(); *unpins++; mu.Unlock() }
	read := func() int { mu.Lock(); defer mu.Unlock(); return *unpins }

	parked, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { // A: its host call returned; it parks before lifting
		Enter()
		close(parked)
		<-resume
		Leave()
		close(done)
	}()
	<-parked
	for range 3 { // B: whole lifts while A is parked
		Enter()
		Leave()
	}
	if n := read(); n != 0 {
		t.Fatalf("B unpinned %d times while A had not lifted", n)
	}
	close(resume)
	<-done
	if n := read(); n != 1 {
		t.Fatalf("unpinned %d times, want once when A left", n)
	}
}

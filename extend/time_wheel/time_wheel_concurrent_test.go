package cherryTimeWheel

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Interleaving Stop and Remove must not deadlock
func TestConcurrentStopAndRemove(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)

	ids := make([]uint64, 0, 1000)
	for i := range 1000 {
		id := uint64(i + 1)
		ids = append(ids, id)
		tw.AddInterval(id, time.Hour, func() {})
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tw.Stop()
	}()
	for _, id := range ids {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			tw.Remove(id)
		}(id)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock between Stop and Remove")
	}
}

// Add before Start must not panic and must fire correctly after Start
func TestAddBeforeStart(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)

	var fired atomic.Int32
	if !tw.AddOnce(1, 50*time.Millisecond, func() { fired.Store(1) }) {
		t.Fatal("AddOnce before Start returned false")
	}

	tw.Start()
	defer tw.Stop()

	time.Sleep(200 * time.Millisecond)
	if fired.Load() != 1 {
		t.Fatal("timer added before Start did not fire")
	}
}

// Remove frees nodes; ActiveCount drops to zero
func TestCancelFreesNode(t *testing.T) {
	tw := NewTimeWheelWithHint(10*time.Millisecond, 1024)
	tw.Start()
	defer tw.Stop()

	const n = 1000
	for i := range n {
		tw.AddOnce(uint64(i+1), time.Hour, func() {})
	}

	// wait until all addCmds are consumed (submission is asynchronous)
	deadline := time.Now().Add(2 * time.Second)
	for tw.ActiveCount() != int64(n) {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveCount = %d, want %d", tw.ActiveCount(), n)
		}
		time.Sleep(time.Millisecond)
	}
	for i := range n {
		tw.Remove(uint64(i + 1))
	}
	// The removeCmd reclaim is asynchronous; wait until the driver drains all removeCmds.
	deadline = time.Now().Add(2 * time.Second)
	for tw.ActiveCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveCount = %d after Remove, want 0", tw.ActiveCount())
		}
		time.Sleep(time.Millisecond)
	}
}

// Million-scale benchmark: add throughput with pre-allocated nodeMap
func BenchmarkAddOnceHint(b *testing.B) {
	tw := NewTimeWheelWithHint(10*time.Millisecond, 1<<20)
	tw.Start()
	defer tw.Stop()

	b.ResetTimer()
	var id atomic.Uint64
	for b.Loop() {
		tw.AddOnce(id.Add(1), time.Hour, func() {})
	}
}

// Million-scale benchmark: add then remove cost
func BenchmarkCancelHint(b *testing.B) {
	tw := NewTimeWheelWithHint(10*time.Millisecond, 1<<20)
	tw.Start()
	defer tw.Stop()

	b.ResetTimer()
	var id atomic.Uint64
	for b.Loop() {
		n := id.Add(1)
		tw.AddOnce(n, time.Hour, func() {})
		tw.Remove(n)
	}
}

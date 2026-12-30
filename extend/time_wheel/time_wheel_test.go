package cherryTimeWheel

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestWheel(tick time.Duration) *TimeWheel {
	tw := NewTimeWheel(tick)
	tw.Start()
	return tw
}

func TestAddOnce_Fires(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var fired atomic.Int32
	tw.AddOnce(1, 50*time.Millisecond, func() {
		fired.Store(1)
	})

	time.Sleep(200 * time.Millisecond)
	if fired.Load() != 1 {
		t.Fatal("AddOnce did not fire")
	}
}

// A panicking dispatch callback must not kill the driver goroutine, and the
// remaining timers must keep firing.
func TestDispatchPanicDoesNotKillWheel(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var fired atomic.Int32
	tw.AddOnce(1, 20*time.Millisecond, func() { panic("boom") })
	tw.AddOnce(2, 60*time.Millisecond, func() { fired.Store(1) })

	time.Sleep(200 * time.Millisecond)
	if fired.Load() != 1 {
		t.Fatal("wheel died after dispatch panic")
	}
	if got := tw.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount = %d after dispatch, want 0", got)
	}
}

func TestAddOnce_FiresOnce(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var count atomic.Int32
	tw.AddOnce(1, 50*time.Millisecond, func() {
		count.Add(1)
	})

	time.Sleep(300 * time.Millisecond)
	if c := count.Load(); c != 1 {
		t.Fatalf("AddOnce fired %d times, expected 1", c)
	}
}

func TestAddInterval_Repeats(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var count atomic.Int32
	tw.AddInterval(1, 30*time.Millisecond, func() {
		count.Add(1)
	})

	time.Sleep(250 * time.Millisecond)
	c := count.Load()
	if c < 5 || c > 10 {
		t.Fatalf("AddInterval fired %d times, expected 5~10", c)
	}
}

func TestAddInterval_SubTickInterval(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var count atomic.Int32
	tw.AddInterval(1, 3*time.Millisecond, func() {
		count.Add(1)
	})

	time.Sleep(100 * time.Millisecond)
	if c := count.Load(); c < 3 {
		t.Fatalf("sub-tick interval fired %d times, expected >=3", c)
	}
}

func TestRemove_PreventsFire(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var fired atomic.Int32
	tw.AddOnce(1, 200*time.Millisecond, func() {
		fired.Store(1)
	})
	tw.Remove(1)

	time.Sleep(400 * time.Millisecond)
	if fired.Load() == 1 {
		t.Fatal("timer fired after Remove")
	}
	if got := tw.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount = %d after Remove, want 0", got)
	}
}

func TestRemoveAndReAdd(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var count atomic.Int32
	tw.AddInterval(1, 30*time.Millisecond, func() {
		count.Add(1)
	})

	time.Sleep(120 * time.Millisecond)
	tw.Remove(1)

	// The removeCmd reclaim is asynchronous: wait until the driver drains it
	// before asserting, so the node is fully detached.
	deadline := time.Now().Add(time.Second)
	for tw.ActiveCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveCount = %d after Remove, want 0", tw.ActiveCount())
		}
		time.Sleep(time.Millisecond)
	}

	before := count.Load()
	time.Sleep(200 * time.Millisecond)
	if count.Load() != before {
		t.Fatal("timer fired after Remove")
	}

	tw.AddInterval(1, 30*time.Millisecond, func() {
		count.Add(1)
	})
	time.Sleep(150 * time.Millisecond)
	if count.Load() <= before {
		t.Fatal("timer did not fire after re-add")
	}
}

func TestReAddSameID_ReplacesOld(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var first, second atomic.Int32
	tw.AddInterval(1, 20*time.Millisecond, func() { first.Add(1) })
	time.Sleep(60 * time.Millisecond)

	// Re-adding with the same id must replace the old node: only one active node
	// remains and only the new callback fires.
	tw.AddOnce(1, 50*time.Millisecond, func() { second.Add(1) })

	deadline := time.Now().Add(time.Second)
	for second.Load() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("new callback fired %d times, want 1", second.Load())
		}
		time.Sleep(time.Millisecond)
	}

	beforeFirst := first.Load()
	time.Sleep(150 * time.Millisecond)
	if first.Load() != beforeFirst {
		t.Fatal("old callback still firing after same-id re-add")
	}
	if got := tw.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount = %d after one-shot fired, want 0", got)
	}
}

func TestRemove_AfterFired(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var fired atomic.Int32
	tw.AddOnce(1, 20*time.Millisecond, func() {
		fired.Store(1)
	})

	time.Sleep(150 * time.Millisecond)
	if fired.Load() != 1 {
		t.Fatal("timer did not fire in time")
	}

	tw.Remove(1) // must not panic; the node is already gone from the wheel
}

func TestCascade_NearWrap(t *testing.T) {
	tw := newTestWheel(time.Millisecond)
	defer tw.Stop()

	var fired atomic.Int32
	tw.AddOnce(1, 300*time.Millisecond, func() {
		fired.Store(1)
	})

	time.Sleep(600 * time.Millisecond)
	if fired.Load() != 1 {
		t.Fatal("long timer did not fire (cascade failed)")
	}
}

func TestEnqueue_Levels(t *testing.T) {
	tw := NewTimeWheel(time.Millisecond)
	tw.current = 0

	node := &timerNode{id: 1}
	node.expire = 100 // near
	tw.enqueue(node)
	if node.level != -1 || node.index != 100 {
		t.Fatalf("near node level=%d index=%d, want -1/100", node.level, node.index)
	}

	node = &timerNode{id: 2}
	node.expire = 1 << 10 // t[0]
	tw.enqueue(node)
	if node.level != 0 || node.index != int32((1<<10>>8)&LEVEL_MASK) {
		t.Fatalf("t[0] node level=%d index=%d", node.level, node.index)
	}

	node = &timerNode{id: 3}
	node.expire = 1 << 16 // t[1]
	tw.enqueue(node)
	if node.level != 1 || node.index != int32((1<<16>>14)&LEVEL_MASK) {
		t.Fatalf("t[1] node level=%d index=%d", node.level, node.index)
	}

	node = &timerNode{id: 4}
	node.expire = 1 << 22 // t[2]
	tw.enqueue(node)
	if node.level != 2 || node.index != int32((1<<22>>20)&LEVEL_MASK) {
		t.Fatalf("t[2] node level=%d index=%d", node.level, node.index)
	}

	node = &timerNode{id: 5}
	node.expire = 1 << 28 // t[3]
	tw.enqueue(node)
	if node.level != 3 || node.index != int32((1<<28>>26)&LEVEL_MASK) {
		t.Fatalf("t[3] node level=%d index=%d", node.level, node.index)
	}
}

// TestReset_ClearsLinks verifies reset clears the linked-list pointers so a
// finished node cannot keep sibling nodes reachable via its residual next/prev.
func TestReset_ClearsLinks(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)

	a := &timerNode{id: 1, cb: func() {}}
	b := &timerNode{id: 2}
	a.next = b
	b.prev = a

	tw.reset(a)

	if a.next != nil || a.prev != nil || a.cb != nil {
		t.Fatal("reset should clear linked-list pointers and callback")
	}
}

func TestConcurrentAddRemove(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	var wg sync.WaitGroup
	n := 100

	for i := range n {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			tw.AddOnce(id, 100*time.Millisecond, func() {})
			tw.Remove(id)
		}(uint64(i + 1))
	}

	wg.Wait()
	time.Sleep(50 * time.Millisecond)
}

func TestAfterStop_NoMoreFires(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)
	tw.Start()

	var count atomic.Int32
	tw.AddInterval(1, 30*time.Millisecond, func() {
		count.Add(1)
	})

	time.Sleep(100 * time.Millisecond)
	tw.Stop()

	before := count.Load()
	time.Sleep(200 * time.Millisecond)
	after := count.Load()

	if after != before {
		t.Fatalf("timer fired after Stop: before=%d, after=%d", before, after)
	}
}

// ---- Start/Stop idempotency ----

func TestStart_Idempotent(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)
	tw.Start()
	tw.Start() // must not panic
	tw.Stop()
}

func TestStop_Idempotent(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)
	tw.Start()
	tw.Stop()
	tw.Stop() // must not panic
}

func TestStop_Closed_NoRestart(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)

	tw.Start()
	tw.Stop()

	// Stop is terminal: a second Start must not revive a closed wheel.
	tw.Start()

	var fired atomic.Int32
	if tw.AddOnce(1, 50*time.Millisecond, func() { fired.Store(1) }) {
		t.Fatal("AddOnce returned true on closed wheel")
	}
	if tw.AddInterval(2, 50*time.Millisecond, func() { fired.Store(1) }) {
		t.Fatal("AddInterval returned true on closed wheel")
	}

	time.Sleep(200 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatal("timer fired after a closed wheel was restarted")
	}
	if got := tw.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount = %d after closed wheel, want 0", got)
	}
}

func TestNewTimeWheel_TickFallback(t *testing.T) {
	// tick < 1ms falls back to DefaultTick (10ms) without failing.
	tw := NewTimeWheel(500 * time.Microsecond)
	tw.Start()
	defer tw.Stop()

	var fired atomic.Int32
	tw.AddOnce(1, 50*time.Millisecond, func() {
		fired.Store(1)
	})

	time.Sleep(200 * time.Millisecond)
	if fired.Load() != 1 {
		t.Fatal("timer did not fire after tick fallback")
	}
}

func TestAdd_InvalidParams(t *testing.T) {
	tw := newTestWheel(10 * time.Millisecond)
	defer tw.Stop()

	if tw.AddOnce(1, 20*time.Millisecond, nil) {
		t.Fatal("AddOnce accepted nil callback")
	}
	if tw.AddInterval(1, 20*time.Millisecond, nil) {
		t.Fatal("AddInterval accepted nil callback")
	}
	if tw.AddInterval(1, 0, func() {}) {
		t.Fatal("AddInterval accepted non-positive interval")
	}
}

// ---- submit after Stop ----

func TestRemove_AfterStop(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)

	tw.AddOnce(1, time.Hour, func() {})
	tw.Stop()

	tw.Remove(1) // must not panic or block after TimeWheel is stopped
}

// ---- concurrent Stop + add/remove ----

func TestConcurrentStopAndAdd(t *testing.T) {
	tw := NewTimeWheelWithHint(10*time.Millisecond, 1<<10)
	tw.Start()
	defer tw.Stop()

	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func(base uint64) {
			defer wg.Done()
			for i := range 1000 {
				id := base*1000 + uint64(i) + 1
				tw.AddInterval(id, time.Millisecond, func() {})
				tw.Remove(id)
			}
		}(uint64(w))
	}
	wg.Wait()

	// The removeCmd reclaim is asynchronous: wait until the driver drains all removeCmds.
	deadline := time.Now().Add(2 * time.Second)
	for tw.ActiveCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveCount = %d after concurrent Add/Remove, want 0", tw.ActiveCount())
		}
		time.Sleep(time.Millisecond)
	}
}

// TestMillionTimers creates one million one-shot timers with scattered delays
// and verifies they all fire correctly. Skipped in -short mode.
func TestMillionTimers(t *testing.T) {
	if testing.Short() {
		t.Skip("skip million-timer test in short mode")
	}

	tw := NewTimeWheelWithHint(10*time.Millisecond, 1<<20)
	tw.Start()
	defer tw.Stop()

	const n = 1000000
	var fired atomic.Int64

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	start := time.Now()
	for i := range n {
		// scatter delays over 2s ~ 5s so all timers stay active while injecting
		d := 2*time.Second + time.Duration(i%3000)*time.Millisecond
		tw.AddOnce(uint64(i+1), d, func() { fired.Add(1) })
	}
	t.Logf("inject %d timers in %v", n, time.Since(start))

	// wait until all addCmds are consumed by the driver
	deadline := time.Now().Add(15 * time.Second)
	for tw.ActiveCount() != int64(n) {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveCount = %d, want %d", tw.ActiveCount(), n)
		}
		time.Sleep(10 * time.Millisecond)
	}

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	t.Logf("HeapAlloc delta ~%dMB", (memAfter.HeapAlloc-memBefore.HeapAlloc)>>20)

	// wait until all timers fire (max delay 5s + slack)
	deadline = time.Now().Add(15 * time.Second)
	for fired.Load() != int64(n) {
		if time.Now().After(deadline) {
			t.Fatalf("fired %d/%d", fired.Load(), n)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := tw.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount = %d after all fired, want 0", got)
	}
}

// Starting timers after Stop must not block and must not arm the timer.
func TestStartAfterStop(t *testing.T) {
	tw := NewTimeWheel(10 * time.Millisecond)
	tw.Start()
	tw.Stop()

	var fired atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)

		if tw.AddOnce(1, 20*time.Millisecond, func() { fired.Add(1) }) {
			t.Errorf("AddOnce after Stop returned true")
		}
		if tw.AddInterval(2, 20*time.Millisecond, func() { fired.Add(1) }) {
			t.Errorf("AddInterval after Stop returned true")
		}
		tw.Remove(1)
		tw.Remove(0)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("submission after Stop blocked")
	}

	time.Sleep(100 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatalf("callback fired %d times after Stop", fired.Load())
	}
}

// Concurrent submits racing with Stop must return without blocking or panicking.
func TestConcurrentSubmitAndStop(t *testing.T) {
	tw := NewTimeWheel(5 * time.Millisecond)
	tw.Start()

	var wg sync.WaitGroup
	stopDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		tw.Stop()
		close(stopDone)
	}()

	const workers = 16
	const iters = 300
	var seq atomic.Uint64
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iters {
				id := seq.Add(1)
				tw.AddInterval(id, time.Hour, func() {})
				if id%2 == 0 {
					tw.Remove(id)
				}
				tw.AddOnce(seq.Add(1), 50*time.Millisecond, func() {})
			}
		}()
	}

	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent submit and Stop blocked")
	}

	// Wheel must be terminal after Stop.
	select {
	case <-stopDone:
	default:
		t.Fatal("Stop did not complete")
	}
	if tw.AddOnce(999999, time.Millisecond, func() {}) {
		t.Fatal("AddOnce succeeded after Stop")
	}
}

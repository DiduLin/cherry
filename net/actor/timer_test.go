package cherryActor

import (
	"sync/atomic"
	"testing"
	"time"

	cschedule "github.com/cherry-game/cherry/extend/schedule"
)

type nilSchedule struct{}

func (s *nilSchedule) Next(prev time.Time) time.Time {
	return time.Time{}
}

func TestAddSchedule_NilNext(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		handle := h.Timer().AddSchedule(&nilSchedule{}, func() {})
		result <- handle == nil && len(h.Actor.timer.timers) == 0
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("AddSchedule with nil next should return nil and register nothing")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AddSchedule_NilNext did not report")
	}
}

func TestAddFixedMinute_Registers(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		handle := h.Timer().AddFixedMinute(0, 0, func() {})
		if handle == nil {
			result <- false
			return
		}
		h.Timer().Remove(handle.ID())
		result <- len(h.Actor.timer.timers) == 0
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("AddFixedMinute did not register/remove cleanly")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AddFixedMinute did not report")
	}
}

func TestTimerNew_NotStartedThenStart(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var fired atomic.Int32
		tm := h.Timer().NewOnce(30*time.Millisecond, func() {
			fired.Add(1)
		})
		if tm.IsRunning() || len(h.Actor.timer.timers) != 0 {
			result <- false
			return
		}
		tm.Start()
		if !tm.IsRunning() {
			result <- false
			return
		}
		// Control timer verifies the one-shot fired once and released its map entry.
		h.Timer().AddOnce(120*time.Millisecond, func() {
			result <- fired.Load() == 1 && !tm.IsRunning() && len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("NewOnce not-started/start lifecycle failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("NewOnce lifecycle did not report")
	}
}

func TestTimerStart_RemovesThenReRegisters(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		handle := h.Timer().Add(20*time.Millisecond, func() {})
		// Start while already running: Stop removes the old registration and
		// Start registers a fresh one, leaving exactly one active timer.
		handle.Start()
		h.Timer().AddOnce(80*time.Millisecond, func() {
			_, ok := h.Actor.timer.timers[handle.ID()]
			result <- ok && len(h.Actor.timer.timers) == 1
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("Start while running did not leave exactly one timer")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start while running probe did not report")
	}
}

func TestTimerOnceAndRecurringStartStop(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var onceCount atomic.Int32
		once := h.Timer().AddOnce(30*time.Millisecond, func() {
			onceCount.Add(1)
		})

		var recCount atomic.Int32
		rec := h.Timer().Add(20*time.Millisecond, func() {
			recCount.Add(1)
		})

		// Stop the recurring timer before it fires, then control-check map state.
		rec.Stop()
		if rec.IsRunning() {
			result <- false
			return
		}

		h.Timer().AddOnce(150*time.Millisecond, func() {
			ok := onceCount.Load() == 1 && recCount.Load() == 0 &&
				!once.IsRunning() && len(h.Actor.timer.timers) == 0
			result <- ok
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("once/recurring Start/Stop lifecycle failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start/Stop lifecycle did not report")
	}
}

func TestTimerStopInCallbackStopsRecurring(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		var handle ITimerHandle
		handle = h.Timer().Add(20*time.Millisecond, func() {
			count.Add(1)
			handle.Stop()
		})
		// After the stop, a later control timer confirms no further fires.
		h.Timer().AddOnce(120*time.Millisecond, func() {
			result <- count.Load() == 1 && len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("Stop in callback did not stop recurring timer (count=%d)", count.Load())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop in callback test did not report")
	}
}

func TestSetNext_Once_UsesNextFuncDelay(t *testing.T) {
	fired := make(chan struct{}, 1)
	done := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var count atomic.Int32
		tm := h.Timer().NewOnce(100*time.Millisecond, func() {
			count.Add(1)
			fired <- struct{}{}
		})
		tm.SetNext(func() time.Duration { return 20 * time.Millisecond })
		tm.Start()

		h.Timer().AddOnce(70*time.Millisecond, func() {
			done <- count.Load() == 1 && !tm.IsRunning()
		})
	})

	select {
	case <-fired:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("once + SetNext did not fire using nextFunc delay")
	}

	select {
	case ok := <-done:
		if !ok {
			t.Fatal("once + SetNext fired wrong count or still running")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("once + SetNext probe did not run")
	}
}

func TestSetNext_Once_RunningNoRecompute(t *testing.T) {
	var count atomic.Int32
	early := make(chan int32, 1)
	errCh := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().AddOnce(150*time.Millisecond, func() {
			count.Add(1)
		})
		// Running one-shot: SetNext must not recompute the current fire.
		h.Timer().AddOnce(50*time.Millisecond, func() {
			tm.SetNext(func() time.Duration { return 10 * time.Millisecond })
		})
		h.Timer().AddOnce(100*time.Millisecond, func() {
			early <- count.Load()
		})
		h.Timer().AddOnce(250*time.Millisecond, func() {
			errCh <- count.Load() == 1 && !tm.IsRunning()
		})
	})

	select {
	case c := <-early:
		if c != 0 {
			t.Fatalf("one-shot fired early after SetNext (%d times)", c)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("early probe did not run")
	}

	select {
	case ok := <-errCh:
		if !ok {
			t.Fatal("one-shot did not fire exactly once at original delay")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("final probe did not run")
	}
}

func TestSetNext_Once_StartAfterSetNext(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var count atomic.Int32
		var tm ITimerHandle
		tm = h.Timer().NewOnce(40*time.Millisecond, func() {
			n := count.Add(1)
			if n == 1 {
				// Restart from the callback (actor goroutine) with a new SetNext delay.
				tm.SetNext(func() time.Duration { return 20 * time.Millisecond })
				tm.Start()
			}
		})
		tm.Start()

		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 2 && !tm.IsRunning()
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("once SetNext restart scenario failed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("once SetNext restart scenario did not report")
	}
}

func TestSetNext_StopsOnNonPositive(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		var tm ITimerHandle
		tm = h.Timer().Add(20*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration { return 0 })
		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 1 && !tm.IsRunning()
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("SetNext(0) should stop after first fire (count=%d)", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SetNext non-positive probe did not run")
	}
}

func TestSetNext_DynamicSequence(t *testing.T) {
	result := make(chan bool, 1)
	delays := []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 0}
	var idx, count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().Add(20*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration {
			i := idx.Add(1)
			if int(i-1) >= len(delays) {
				return 0
			}
			return delays[i-1]
		})
		h.Timer().AddOnce(400*time.Millisecond, func() {
			result <- count.Load() == 3 && !tm.IsRunning()
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("dynamic sequence fired %d times, want 3", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("dynamic sequence probe did not run")
	}
}

func TestSetNext_NewThenSetNextThenStart(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var count atomic.Int32
		tm := h.Timer().New(30*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration { return 30 * time.Millisecond })
		tm.Start()
		h.Timer().AddOnce(250*time.Millisecond, func() {
			result <- count.Load() >= 4
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("New + SetNext + Start did not fire enough times")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("New + SetNext + Start probe did not run")
	}
}

func TestSetNext_NilClearsOnce(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().NewOnce(20*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration { return 20 * time.Millisecond })
		tm.SetNext(nil)
		tm.Start()
		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 1
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("SetNext(nil) one-shot should fire exactly once")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SetNext(nil) probe did not run")
	}
}

func TestSetNext_NilClearsRecurringToFixedInterval(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().New(20*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration { return 20 * time.Millisecond })
		tm.Start()

		// Switch the dynamic chain back to the fixed interval from the actor.
		h.Timer().AddOnce(70*time.Millisecond, func() {
			tm.SetNext(nil)
		})
		h.Timer().AddOnce(250*time.Millisecond, func() {
			result <- count.Load() >= 5 && tm.IsRunning()
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("SetNext(nil) recurring did not continue at fixed interval (count=%d)", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SetNext(nil) recurring probe did not run")
	}
}

func TestSetNext_StopStartKeepsDynamic(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().Add(30*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration { return 30 * time.Millisecond })
		tm.Stop()
		tm.Start() // nextFunc must persist across restart
		h.Timer().AddOnce(180*time.Millisecond, func() {
			result <- count.Load() >= 3
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("dynamic mode did not persist across Stop/Start")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("dynamic persistence probe did not run")
	}
}

func TestSetNext_RejectedOnSchedule(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().AddSchedule(&cschedule.EverySchedule{Interval: 30 * time.Millisecond}, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration { return time.Hour })
		tm.SetNext(nil)

		if t0, ok := h.Actor.timer.timers[tm.ID()]; ok && t0.nextFunc != nil {
			result <- false
			return
		}

		h.Timer().AddOnce(250*time.Millisecond, func() {
			result <- count.Load() >= 4
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("SetNext was accepted on a schedule-driven timer or timer stopped firing")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("schedule SetNext probe did not run")
	}
}

// TestCallbacksAndSchedulerRunOnActorGoroutine exercises plain (non-atomic)
// actor-owned fields from a business callback, nextFunc and Scheduler.Next.
// With -race this verifies none of them execute on the wheel driver goroutine.
func TestCallbacksAndSchedulerRunOnActorGoroutine(t *testing.T) {
	result := make(chan bool, 1)

	type statefulSchedule struct {
		state int
	}

	runTimerTest(t, func(h *timerTestHandler) {
		state := 0
		sch := &statefulSchedule{}

		var nextCalls atomic.Int32
		tm := h.Timer().Add(20*time.Millisecond, func() {
			state++
		})
		tm.SetNext(func() time.Duration {
			state++
			nextCalls.Add(1)
			return 20 * time.Millisecond
		})

		// custom scheduler (not the built-in stateless ones)
		schAdapter := scheduleFunc(func(prev time.Time) time.Time {
			sch.state++
			return prev.Add(20 * time.Millisecond)
		})
		h.Timer().AddSchedule(schAdapter, func() {
			sch.state++
		})

		h.Timer().AddOnce(220*time.Millisecond, func() {
			result <- state > 0 && nextCalls.Load() > 0 && sch.state > 0
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("callbacks/scheduler did not run")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("actor goroutine callbacks probe did not run")
	}
}

type scheduleFunc func(time.Time) time.Time

func (f scheduleFunc) Next(prev time.Time) time.Time { return f(prev) }

func TestSchedule_StopsWhenNextZero(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32
	var calls atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		sch := scheduleFunc(func(prev time.Time) time.Time {
			if calls.Add(1) == 1 {
				return prev.Add(20 * time.Millisecond)
			}
			return time.Time{}
		})
		h.Timer().AddSchedule(sch, func() {
			count.Add(1)
		})
		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 1 && len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("schedule Next zero should fire once then stop (count=%d)", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("schedule stop probe did not run")
	}
}

// A busy actor mailbox must not stretch a schedule's cadence: Scheduler.Next
// receives the wheel's fire time, not the time the actor got around to handling it.
func TestSchedule_UsesWheelFireTimeUnderActorLag(t *testing.T) {
	result := make(chan bool, 1)
	var prevs []time.Time
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		sch := scheduleFunc(func(prev time.Time) time.Time {
			prevs = append(prevs, prev)
			return prev.Add(30 * time.Millisecond)
		})
		h.Timer().AddSchedule(sch, func() {
			if count.Add(1) == 1 {
				time.Sleep(90 * time.Millisecond) // block the actor goroutine
			}
		})
		h.Timer().AddOnce(300*time.Millisecond, func() {
			// prevs[0] = Start time, prevs[1] = first fire, prevs[2] = second fire.
			result <- len(prevs) >= 3 && prevs[2].Sub(prevs[1]) < 70*time.Millisecond
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("schedule cadence stretched under actor lag (prevs=%v)", prevs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("schedule lag probe did not run")
	}
}

// When the wheel rejects a re-arm (e.g. it was stopped during shutdown), the
// timer must clean itself up instead of staying active=true forever.
func TestSchedule_ReArmFailureStopsTimer(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var count atomic.Int32
		var handle ITimerHandle
		handle = h.Timer().AddSchedule(&cschedule.EverySchedule{Interval: 30 * time.Millisecond}, func() {
			count.Add(1)
			result <- !handle.IsRunning() && len(h.Actor.timer.timers) == 0
		})
		// Block the actor past the first scheduled fire, then stop the wheel
		// before the queued fire event is handled.
		h.Timer().AddOnce(10*time.Millisecond, func() {
			time.Sleep(60 * time.Millisecond)
			h.Actor.system.timeWheel.Stop()
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatal("timer stayed registered after failed re-arm")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failed re-arm probe did not run")
	}
}

func TestSchedule_PanicStopsAndStillInvokes(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32
	var calls atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		sch := scheduleFunc(func(prev time.Time) time.Time {
			if calls.Add(1) == 1 {
				return prev.Add(20 * time.Millisecond)
			}
			panic("schedule panic")
		})
		h.Timer().AddSchedule(sch, func() {
			count.Add(1)
		})
		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 1 && len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("schedule panic should stop timer and invoke once (count=%d)", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("schedule panic probe did not run")
	}
}

func TestNextFunc_PanicStopsAndStillInvokes(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().Add(20*time.Millisecond, func() {
			count.Add(1)
		})
		tm.SetNext(func() time.Duration {
			panic("nextFunc panic")
		})
		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 1 && !tm.IsRunning()
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("nextFunc panic should stop timer and invoke once (count=%d)", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nextFunc panic probe did not run")
	}
}

func TestStaleEventAfterStopDiscarded(t *testing.T) {
	result := make(chan bool, 1)
	var count atomic.Int32

	runTimerTest(t, func(h *timerTestHandler) {
		tm := h.Timer().Add(30*time.Millisecond, func() {
			count.Add(1)
		})
		// Stop before the first fire; any in-flight/stale wheel event must not invoke.
		tm.Stop()
		h.Timer().AddOnce(150*time.Millisecond, func() {
			result <- count.Load() == 0 && len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case ok := <-result:
		if !ok {
			t.Fatalf("stopped timer still invoked callback (count=%d)", count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stale event probe did not run")
	}
}

package cherryActor

import (
	"testing"
	"time"

	ccode "github.com/cherry-game/cherry/code"
	cschedule "github.com/cherry-game/cherry/extend/schedule"
)

type timerTestHandler struct {
	Base
	alias  string
	onInit func(h *timerTestHandler)
}

func (p *timerTestHandler) AliasID() string { return p.alias }

func (p *timerTestHandler) OnInit() { p.onInit(p) }

func runTimerTest(t *testing.T, onInit func(h *timerTestHandler)) *System {
	t.Helper()

	s := NewSystem()
	s.Start(&callWaitTestApp{})
	t.Cleanup(s.Stop)

	h := &timerTestHandler{alias: "timer_test", onInit: onInit}
	if _, errCode := s.CreateActor(h.alias, h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}
	return s
}

func TestTimerOneShotAutoCleanup(t *testing.T) {
	result := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		var handle ITimerHandle
		handle = h.Timer().AddOnce(20*time.Millisecond, func() {
			_, found := h.Actor.timer.timers[handle.ID()]
			result <- !found && len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case cleaned := <-result:
		if !cleaned {
			t.Fatal("one-shot timer entry remained in actorTimer.timers after firing")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("one-shot timer did not fire")
	}
}

func TestTimerOneShotPanicAutoCleanup(t *testing.T) {
	fired := make(chan struct{})
	cleaned := make(chan bool, 1)

	runTimerTest(t, func(h *timerTestHandler) {
		h.Timer().AddOnce(20*time.Millisecond, func() {
			close(fired)
			panic("one-shot timer panic")
		})
		h.Timer().AddOnce(80*time.Millisecond, func() {
			cleaned <- len(h.Actor.timer.timers) == 0
		})
	})

	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("panicking one-shot timer did not fire")
	}

	select {
	case ok := <-cleaned:
		if !ok {
			t.Fatal("one-shot timer entry remained in actorTimer.timers after panic")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup probe did not run")
	}
}

type recurringResult struct {
	retained bool
	removed  bool
}

func TestTimerRecurringRetainedUntilRemove(t *testing.T) {
	result := make(chan recurringResult, 1)
	var fires int

	runTimerTest(t, func(h *timerTestHandler) {
		var id uint64
		handle := h.Timer().Add(20*time.Millisecond, func() {
			fires++
			if fires < 2 {
				return
			}
			_, retained := h.Actor.timer.timers[id]
			h.Timer().Remove(id)
			_, stillExists := h.Actor.timer.timers[id]
			result <- recurringResult{retained: retained, removed: !stillExists}
		})
		id = handle.ID()
	})

	select {
	case res := <-result:
		if !res.retained {
			t.Fatal("recurring timer entry missing from timers before Remove")
		}
		if !res.removed {
			t.Fatal("recurring timer entry remained in timers after Remove")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("recurring timer did not fire twice")
	}
}

func TestAddScheduleFires(t *testing.T) {
	fired := make(chan struct{}, 1)
	nilHandle := make(chan struct{})

	runTimerTest(t, func(h *timerTestHandler) {
		handle := h.Timer().AddSchedule(&cschedule.EverySchedule{Interval: 10 * time.Millisecond}, func() {
			select {
			case fired <- struct{}{}:
			default:
			}
		})
		if handle == nil {
			close(nilHandle)
		}
	})

	select {
	case <-fired:
	case <-nilHandle:
		t.Fatal("AddSchedule returned nil")
	case <-time.After(2 * time.Second):
		t.Fatal("scheduled timer did not fire")
	}
}

package cherryActor

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ccode "github.com/cherry-game/cherry/code"
	ctimeWheel "github.com/cherry-game/cherry/extend/time_wheel"
)

type onceCleanupHandler struct {
	Base
	id     uint64
	result chan bool
}

func (*onceCleanupHandler) AliasID() string { return "once_cleanup" }

func (p *onceCleanupHandler) OnInit() {
	var id uint64
	h := p.Timer().AddOnce(20*time.Millisecond, func() {
		_, found := p.Actor.timer.timerInvokeMap[id]
		p.result <- !found && len(p.Actor.timer.timerInvokeMap) == 0
	})
	id = h.ID()
	p.id = id
}

// A one-shot timer entry must be removed from timerInvokeMap after it fires.
func TestTimerOneShotAutoCleanup(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &onceCleanupHandler{result: make(chan bool, 1)}
	if _, errCode := s.CreateActor("once_cleanup", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case cleaned := <-h.result:
		if !cleaned {
			t.Fatal("one-shot timer entry remained in timerInvokeMap after firing")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("one-shot timer did not fire")
	}

	actor, found := s.GetActor("once_cleanup")
	if !found {
		t.Fatal("actor not found")
	}
	if _, found := actor.timer.timerInvokeMap[h.id]; found {
		t.Fatal("one-shot timer entry remained in timerInvokeMap")
	}
}

type oncePanicHandler struct {
	Base
	id    uint64
	fired chan struct{}
}

func (*oncePanicHandler) AliasID() string { return "once_panic" }

func (p *oncePanicHandler) OnInit() {
	var id uint64
	h := p.Timer().AddOnce(20*time.Millisecond, func() {
		p.id = id
		close(p.fired)
		panic("one-shot timer panic")
	})
	id = h.ID()
}

// A panicking one-shot callback must still have its entry removed by invoke.
func TestTimerOneShotPanicAutoCleanup(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &oncePanicHandler{fired: make(chan struct{})}
	if _, errCode := s.CreateActor("once_panic", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.fired:
	case <-time.After(5 * time.Second):
		t.Fatal("panicking one-shot timer did not fire")
	}

	actor, found := s.GetActor("once_panic")
	if !found {
		t.Fatal("actor not found")
	}
	if _, found := actor.timer.timerInvokeMap[h.id]; found {
		t.Fatal("one-shot timer entry remained in timerInvokeMap after panic")
	}
}

type recurringResult struct {
	retained bool
	removed  bool
}

type recurringRetainHandler struct {
	Base
	id     uint64
	fires  int
	result chan recurringResult
}

func (*recurringRetainHandler) AliasID() string { return "recurring_retain" }

func (p *recurringRetainHandler) OnInit() {
	var id uint64
	h := p.Timer().Add(20*time.Millisecond, func() {
		p.fires++
		if p.fires < 2 {
			return
		}

		_, retained := p.Actor.timer.timerInvokeMap[id]
		p.Timer().Remove(id)
		_, stillExists := p.Actor.timer.timerInvokeMap[id]
		p.result <- recurringResult{retained: retained, removed: !stillExists}
	})
	id = h.ID()
	p.id = id
}

// A recurring timer entry must stay in timerInvokeMap after firing and be
// removed only by Remove.
func TestTimerRecurringRetainedUntilRemove(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &recurringRetainHandler{result: make(chan recurringResult, 1)}
	if _, errCode := s.CreateActor("recurring_retain", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case res := <-h.result:
		if !res.retained {
			t.Fatal("recurring timer entry missing from timerInvokeMap before Remove")
		}
		if !res.removed {
			t.Fatal("recurring timer entry remained in timerInvokeMap after Remove")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("recurring timer did not fire twice")
	}

	actor, found := s.GetActor("recurring_retain")
	if !found {
		t.Fatal("actor not found")
	}
	if _, found := actor.timer.timerInvokeMap[h.id]; found {
		t.Fatal("recurring timer entry remained in timerInvokeMap")
	}
}

type scheduleTestHandler struct {
	Base
	fired     chan struct{}
	nilHandle chan struct{}
}

func (*scheduleTestHandler) AliasID() string { return "schedule_test" }

func (p *scheduleTestHandler) OnInit() {
	h := p.Timer().AddSchedule(&ctimeWheel.EverySchedule{Interval: 10 * time.Millisecond}, func() {
		select {
		case p.fired <- struct{}{}:
		default:
		}
	})
	if h == nil {
		close(p.nilHandle)
	}
}

// AddSchedule must assign the handle before the wheel driver can invoke the
// callback, and the scheduled timer must fire through the actor queue.
func TestAddScheduleFires(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &scheduleTestHandler{
		fired:     make(chan struct{}, 1),
		nilHandle: make(chan struct{}),
	}

	if _, errCode := s.CreateActor("schedule_test", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.fired:
	case <-h.nilHandle:
		t.Fatal("AddSchedule returned nil")
	case <-time.After(2 * time.Second):
		t.Fatal("scheduled timer did not fire")
	}
}

type setNextStateHandler struct {
	Base
	state  int
	sum    int
	fires  atomic.Int32
	result chan int32
}

func (*setNextStateHandler) AliasID() string { return "setnext_state" }

func (p *setNextStateHandler) OnInit() {
	h := p.Timer().Add(10*time.Millisecond, func() {
		for i := 0; i < 1000; i++ {
			p.state++
			p.sum += p.state
			runtime.Gosched()
		}
		if p.fires.Add(1) >= 3 {
			select {
			case p.result <- p.fires.Load():
			default:
			}
		}
	})
	h.SetNext(func() time.Duration {
		for i := 0; i < 1000; i++ {
			p.state++
			p.sum += p.state
			runtime.Gosched()
		}
		return 10 * time.Millisecond
	})
}

// The SetNext callback must run on the actor goroutine so accessing actor
// fields from it does not race with the business callback.
func TestTimerSetNextRunsOnActorGoroutine(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &setNextStateHandler{result: make(chan int32, 1)}
	if _, errCode := s.CreateActor("setnext_state", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case fires := <-h.result:
		if fires < 3 {
			t.Fatalf("fires = %d, want >= 3", fires)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("dynamic timer did not fire")
	}
}

type setNextSequenceHandler struct {
	Base
	step int
	seen []int
	h    ITimerHandle
	done chan struct{}
}

func (*setNextSequenceHandler) AliasID() string { return "setnext_seq" }

func (p *setNextSequenceHandler) OnInit() {
	p.h = p.Timer().New(20*time.Millisecond, func() {
		p.seen = append(p.seen, p.step)
	})
	p.h.SetNext(func() time.Duration {
		p.step++
		if p.step >= 3 {
			close(p.done)
			return 0
		}
		return 25 * time.Millisecond
	})
	p.h.Start()
}

// nextFn must be evaluated on the actor goroutine after each callback, and a
// non-positive result stops the recurring timer.
func TestTimerSetNextDynamicSequence(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &setNextSequenceHandler{
		done: make(chan struct{}),
	}
	if _, errCode := s.CreateActor("setnext_seq", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.done:
	case <-time.After(2 * time.Second):
		t.Fatal("dynamic sequence did not stop")
	}

	// Wait for the invoke tail to finish stopping the timer before reading seen.
	time.Sleep(20 * time.Millisecond)
	actor, found := s.GetActor("setnext_seq")
	if !found {
		t.Fatal("actor not found")
	}
	if _, found := actor.timer.timerInvokeMap[h.h.ID()]; !found {
		t.Fatal("recurring timer entry must remain in map until Remove")
	}
	if len(h.seen) != 3 {
		t.Fatalf("fired %d times, want 3 (seen=%v)", len(h.seen), h.seen)
	}
}

type setNextInCallbackHandler struct {
	Base
	fires  atomic.Int32
	first  time.Time
	h      ITimerHandle
	result chan time.Duration
}

func (*setNextInCallbackHandler) AliasID() string { return "setnext_in_cb" }

func (p *setNextInCallbackHandler) OnInit() {
	p.h = p.Timer().New(30*time.Millisecond, func() {
		n := p.fires.Add(1)
		now := time.Now()
		switch n {
		case 1:
			p.first = now
			p.h.SetNext(func() time.Duration { return 120 * time.Millisecond })
		case 2:
			p.result <- now.Sub(p.first)
			p.h.Stop()
		}
	})
	p.h.Start()
}

// Calling SetNext inside the callback must affect the very next fire.
func TestTimerSetNextInCallback(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &setNextInCallbackHandler{result: make(chan time.Duration, 1)}
	if _, errCode := s.CreateActor("setnext_in_cb", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case delta := <-h.result:
		if delta < 80*time.Millisecond {
			t.Fatalf("second fire delta = %v, want >= 80ms (dynamic delay applied)", delta)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timer did not fire twice")
	}
}

type setNextNilHandler struct {
	Base
	fires  atomic.Int32
	first  time.Time
	h      ITimerHandle
	result chan time.Duration
}

func (*setNextNilHandler) AliasID() string { return "setnext_nil" }

func (p *setNextNilHandler) OnInit() {
	p.h = p.Timer().New(30*time.Millisecond, func() {
		n := p.fires.Add(1)
		now := time.Now()
		switch n {
		case 1:
			p.first = now
			p.h.SetNext(nil)
		case 2:
			p.result <- now.Sub(p.first)
			p.h.Stop()
		}
	})
	p.h.SetNext(func() time.Duration { return 120 * time.Millisecond })
	p.h.Start()
}

// SetNext(nil) must revert a dynamic timer to its original fixed interval.
func TestTimerSetNextNilRestoresFixed(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &setNextNilHandler{result: make(chan time.Duration, 1)}
	if _, errCode := s.CreateActor("setnext_nil", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case delta := <-h.result:
		if delta > 80*time.Millisecond {
			t.Fatalf("second fire delta = %v, want <= 80ms (fixed interval restored)", delta)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timer did not fire twice")
	}
}

type onceSetNextHandler struct {
	Base
	fires atomic.Int32
	fired chan struct{}
}

func (*onceSetNextHandler) AliasID() string { return "once_setnext" }

func (p *onceSetNextHandler) OnInit() {
	h := p.Timer().NewOnce(500*time.Millisecond, func() {
		p.fires.Add(1)
		select {
		case p.fired <- struct{}{}:
		default:
		}
	})
	h.SetNext(func() time.Duration { return 20 * time.Millisecond })
	h.Start()
}

// A one-shot timer evaluates SetNext once at Start on the actor goroutine.
func TestTimerSetNextOnce(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &onceSetNextHandler{fired: make(chan struct{}, 1)}
	if _, errCode := s.CreateActor("once_setnext", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.fired:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("one-shot SetNext timer did not fire with the nextFn delay")
	}

	time.Sleep(100 * time.Millisecond)
	if fires := h.fires.Load(); fires != 1 {
		t.Fatalf("one-shot fired %d times, want 1", fires)
	}
}

type nextFnPanicHandler struct {
	Base
	fires      atomic.Int32
	nextCalled chan struct{}
}

func (*nextFnPanicHandler) AliasID() string { return "next_fn_panic" }

func (p *nextFnPanicHandler) OnInit() {
	h := p.Timer().New(20*time.Millisecond, func() {
		p.fires.Add(1)
	})
	h.SetNext(func() time.Duration {
		select {
		case p.nextCalled <- struct{}{}:
		default:
		}
		panic("nextFn panic")
	})
	h.Start()
}

// A panicking nextFn is recovered and stops the timer.
func TestTimerSetNextPanicStops(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &nextFnPanicHandler{nextCalled: make(chan struct{}, 1)}
	if _, errCode := s.CreateActor("next_fn_panic", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.nextCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("nextFn was not called")
	}

	time.Sleep(120 * time.Millisecond)
	if fires := h.fires.Load(); fires != 1 {
		t.Fatalf("timer fired %d times after nextFn panic, want 1", fires)
	}
}

type scheduleSetNextHandler struct {
	Base
	fires atomic.Int32
	done  chan struct{}
}

func (*scheduleSetNextHandler) AliasID() string { return "schedule_setnext" }

func (p *scheduleSetNextHandler) OnInit() {
	h := p.Timer().AddSchedule(&ctimeWheel.EverySchedule{Interval: 15 * time.Millisecond}, func() {
		if p.fires.Add(1) >= 3 {
			select {
			case p.done <- struct{}{}:
			default:
			}
		}
	})
	h.SetNext(func() time.Duration { return time.Hour })
}

// SetNext on a schedule-driven timer is rejected and does not alter firing.
func TestTimerSetNextIgnoredOnSchedule(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &scheduleSetNextHandler{done: make(chan struct{}, 1)}
	if _, errCode := s.CreateActor("schedule_setnext", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.done:
	case <-time.After(2 * time.Second):
		t.Fatal("schedule timer stopped after SetNext")
	}
}

type stopInCallbackHandler struct {
	Base
	fires  atomic.Int32
	h      ITimerHandle
	result chan int32
}

func (*stopInCallbackHandler) AliasID() string { return "stop_in_cb" }

func (p *stopInCallbackHandler) OnInit() {
	p.h = p.Timer().Add(20*time.Millisecond, func() {
		n := p.fires.Add(1)
		p.h.Stop()
		p.result <- n
	})
}

// Stopping a recurring timer inside its callback must prevent further fires.
func TestTimerStopInCallback(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &stopInCallbackHandler{result: make(chan int32, 1)}
	if _, errCode := s.CreateActor("stop_in_cb", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.result:
	case <-time.After(2 * time.Second):
		t.Fatal("timer did not fire")
	}

	time.Sleep(100 * time.Millisecond)
	if fires := h.fires.Load(); fires != 1 {
		t.Fatalf("timer fired %d times after Stop in callback, want 1", fires)
	}
}

type fixedLikeSchedule struct {
	mu    sync.Mutex
	first time.Time
	step  time.Duration
	prevs []time.Time
	nexts []time.Time
}

// Next mimics FixedDateSchedule: before first it always returns first, so an
// early fire must still advance from the scheduled target or it fires twice.
func (p *fixedLikeSchedule) Next(prev time.Time) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.prevs = append(p.prevs, prev)
	var next time.Time
	switch {
	case len(p.nexts) == 0:
		next = p.first
	case prev.Before(p.first):
		next = p.first
	default:
		next = prev.Add(p.step)
	}
	p.nexts = append(p.nexts, next)
	return next
}

type scheduleTargetHandler struct {
	Base
	schedule *fixedLikeSchedule
	fires    int
	times    []time.Time
	h        ITimerHandle
	done     chan struct{}
}

func (*scheduleTargetHandler) AliasID() string { return "schedule_target" }

func (p *scheduleTargetHandler) OnInit() {
	p.schedule = &fixedLikeSchedule{
		first: time.Now().Add(30 * time.Millisecond),
		step:  120 * time.Millisecond,
	}
	p.h = p.Timer().AddSchedule(p.schedule, func() {
		p.times = append(p.times, time.Now())
		p.fires++
		time.Sleep(50 * time.Millisecond)
		if p.fires == 2 {
			close(p.done)
		}
	})
}

// Schedule rescheduling must advance from the scheduled target (preventing a
// duplicate fire after an early tick) and measure the delay after the callback
// (so callback cost does not extend the period).
func TestTimerScheduleTargetBasedReschedule(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &scheduleTargetHandler{done: make(chan struct{})}
	if _, errCode := s.CreateActor("schedule_target", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case <-h.done:
	case <-time.After(3 * time.Second):
		t.Fatal("schedule timer did not fire twice")
	}

	h.schedule.mu.Lock()
	prevs := append([]time.Time(nil), h.schedule.prevs...)
	first := h.schedule.first
	h.schedule.mu.Unlock()

	if len(prevs) < 2 {
		t.Fatalf("schedule.Next calls = %d, want >= 2", len(prevs))
	}
	if !prevs[1].Equal(first) {
		t.Fatalf("schedule.Next prev = %v, want previous target %v", prevs[1], first)
	}

	delta := h.times[1].Sub(h.times[0])
	if delta < 90*time.Millisecond || delta > 145*time.Millisecond {
		t.Fatalf("fire delta = %v, want ~120ms (callback cost must not extend the period)", delta)
	}
}

type unstartedTimerHandler struct {
	Base
	result chan bool
}

func (*unstartedTimerHandler) AliasID() string { return "unstarted_timer" }

func (p *unstartedTimerHandler) OnInit() {
	h := p.Timer().New(20*time.Millisecond, func() {})
	_, found := p.Actor.timer.timerInvokeMap[h.ID()]
	p.result <- found
}

// A timer created with New/NewOnce must not be registered in timerInvokeMap
// until Start is called.
func TestTimerNotRegisteredBeforeStart(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &unstartedTimerHandler{result: make(chan bool, 1)}
	if _, errCode := s.CreateActor("unstarted_timer", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case found := <-h.result:
		if found {
			t.Fatal("unstarted timer was registered in timerInvokeMap")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnInit did not report")
	}
}

type failedStartTimerHandler struct {
	Base
	result chan bool
}

func (*failedStartTimerHandler) AliasID() string { return "failed_start_timer" }

func (p *failedStartTimerHandler) OnInit() {
	h := p.Timer().NewOnce(20*time.Millisecond, func() {})
	h.SetNext(func() time.Duration { return 0 })
	h.Start()
	_, found := p.Actor.timer.timerInvokeMap[h.ID()]
	p.result <- found
}

// A failed Start must not leave a stopped entry behind in timerInvokeMap.
func TestTimerFailedStartNotRegistered(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &failedStartTimerHandler{result: make(chan bool, 1)}
	if _, errCode := s.CreateActor("failed_start_timer", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case found := <-h.result:
		if found {
			t.Fatal("failed Start left entry in timerInvokeMap")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnInit did not report")
	}
}

type stoppedWheelTimerHandler struct {
	Base
	result chan bool
}

func (*stoppedWheelTimerHandler) AliasID() string { return "stopped_wheel_timer" }

func (p *stoppedWheelTimerHandler) OnInit() {
	p.Actor.system.timeWheel.Stop()
	h := p.Timer().Add(20*time.Millisecond, func() {})
	p.result <- h != nil && !h.IsRunning()
}

// When the wheel rejects the timer (wheel already stopped), the handle must
// report not running instead of claiming an active schedule that never fires.
func TestTimerAddWhenWheelStopped(t *testing.T) {
	s := NewSystem()
	s.Start(&callWaitTestApp{})
	defer s.Stop()

	h := &stoppedWheelTimerHandler{result: make(chan bool, 1)}
	if _, errCode := s.CreateActor("stopped_wheel_timer", h); ccode.IsFail(errCode) {
		t.Fatalf("create actor: errCode = %d", errCode)
	}

	select {
	case ok := <-h.result:
		if !ok {
			t.Fatal("timer added to a stopped wheel must not report running")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnInit did not report")
	}
}

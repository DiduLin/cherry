package cherryActor

import (
	"time"

	cschedule "github.com/cherry-game/cherry/extend/schedule"
	ctimeWheel "github.com/cherry-game/cherry/extend/time_wheel"
	cutils "github.com/cherry-game/cherry/extend/utils"
	clog "github.com/cherry-game/cherry/logger"
)

type (
	actorTimer struct {
		queue
		thisActor *Actor            // this actor
		timers    map[uint64]*timer // key:timerID, value:registered timer
	}
)

func newActorTimer(thisActor *Actor) actorTimer {
	return actorTimer{
		queue:     newQueue(),
		thisActor: thisActor,
		timers:    make(map[uint64]*timer),
	}
}

func (p *actorTimer) onStop() {
	p.RemoveAll()
	p.thisActor = nil
}

func (p *actorTimer) Push(ev timerEvent) {
	p.queue.Push(ev)
}

func (p *actorTimer) Pop() (timerEvent, bool) {
	v := p.queue.Pop()
	if v == nil {
		return timerEvent{}, false
	}

	ev, ok := v.(timerEvent)
	if !ok {
		clog.Warnf("Convert to timer event fail. v = %+v", v)
		return timerEvent{}, false
	}

	return ev, true
}

func (p *actorTimer) New(delay time.Duration, fn func()) ITimerHandle {
	if h := p.newTimerHandle(delay, fn, false); h != nil {
		return h
	}
	return nil
}

func (p *actorTimer) NewOnce(delay time.Duration, fn func()) ITimerHandle {
	if h := p.newTimerHandle(delay, fn, true); h != nil {
		return h
	}
	return nil
}

func (p *actorTimer) Add(delay time.Duration, fn func()) ITimerHandle {
	if h := p.newTimerHandle(delay, fn, false); h != nil {
		h.Start()
		return h
	}
	return nil
}

func (p *actorTimer) AddOnce(delay time.Duration, fn func()) ITimerHandle {
	if h := p.newTimerHandle(delay, fn, true); h != nil {
		h.Start()
		return h
	}
	return nil
}

func (p *actorTimer) AddFixedHour(hour, minute, second int, fn func()) ITimerHandle {
	schedule := &cschedule.FixedDateSchedule{
		Hour:   hour,
		Minute: minute,
		Second: second,
	}

	return p.AddSchedule(schedule, fn)
}

func (p *actorTimer) AddFixedMinute(minute, second int, fn func()) ITimerHandle {
	return p.AddFixedHour(-1, minute, second, fn)
}

func (p *actorTimer) AddSchedule(s cschedule.Scheduler, fn func()) ITimerHandle {
	if s == nil || fn == nil {
		return nil
	}

	t := &timer{
		id:       ctimeWheel.NextID(),
		f:        fn,
		schedule: s,
		owner:    p,
	}
	t.Start()

	if !t.scheduled() {
		clog.Warnf("Add schedule fail. Schedule = %+v, fn = %+v", s, fn)
		return nil
	}

	return t
}

func (p *actorTimer) Remove(id uint64) {
	if t, ok := p.timers[id]; ok {
		t.Stop()
	}
}

func (p *actorTimer) RemoveAll() {
	for _, t := range p.timers {
		t.Stop()
	}
}

// newTimerHandle validates the parameters and builds a timer bound to the
// actor without starting it: Start registers it in the actorTimer map and the
// time wheel, Stop removes both.
func (p *actorTimer) newTimerHandle(delay time.Duration, fn func(), once bool) *timer {
	if delay < ctimeWheel.DefaultTick || fn == nil {
		clog.Warnf("Parameter error. delay = %+v", delay)
		return nil
	}

	return &timer{
		id:    ctimeWheel.NextID(),
		d:     delay,
		f:     fn,
		once:  once,
		owner: p,
	}
}

// invoke processes one timer event on the actor goroutine. Events that are
// stale (timer removed, stopped or re-armed with a newer gen) are discarded.
func (p *actorTimer) invoke(ev timerEvent) {
	t, ok := p.timers[ev.id]
	if !ok || !t.active || ev.gen != t.gen {
		return
	}

	cutils.Try(func() {
		t.handleFire(ev)
	}, func(errString string) {
		clog.Warnf("[time_wheel] timer policy panic. id=%d, err=%s", ev.id, errString)
		t.stopInternal()
	})

	p.invokeTimer(t)
}

func (p *actorTimer) invokeTimer(t *timer) {
	defer func() {
		if rev := recover(); rev != nil {
			clog.Errorf("Timer invoke panic. [path = %s, timerID = %d, panic = %v]",
				p.thisActor.Path(),
				t.id,
				rev,
			)
		}
	}()

	t.f()
}

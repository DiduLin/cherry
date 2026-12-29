package cherryActor

import (
	"sync/atomic"
	"time"

	ctimeWheel "github.com/cherry-game/cherry/extend/time_wheel"
	clog "github.com/cherry-game/cherry/logger"
)

type (
	// timerEvent is queued to the actor when a wheel timer fires. seq identifies
	// the scheduling generation, so events left behind by Stop/Start/reschedule are dropped.
	timerEvent struct {
		id  uint64
		seq uint64
	}

	// timerEntry holds the state of one actor timer. Every field is owned by the
	// actor goroutine; only wheel callbacks (plain queue pushes) cross goroutines.
	timerEntry struct {
		id            uint64
		fn            func()
		once          bool
		interval      time.Duration
		schedule      ctimeWheel.Scheduler
		target        time.Time // scheduled fire time of an active schedule-driven timer
		nextFn        func() time.Duration
		wheel         *ctimeWheel.Timer
		running       bool
		wheelPeriodic bool // true: wheel timer is periodic and reschedules itself
		seq           uint64
	}

	actorTimer struct {
		queue
		thisActor      *Actor
		timerInvokeMap map[uint64]*timerEntry
	}

	actorTimerHandle struct {
		owner *actorTimer
		entry *timerEntry
	}
)

var actorTimerIDGen atomic.Uint64

func nextActorTimerID() uint64 {
	return actorTimerIDGen.Add(1)
}

func newTimer(thisActor *Actor) actorTimer {
	return actorTimer{
		queue:          newQueue(),
		thisActor:      thisActor,
		timerInvokeMap: make(map[uint64]*timerEntry),
	}
}

func (p *actorTimer) onStop() {
	p.RemoveAll()
	p.thisActor = nil
}

func (p *actorTimer) Push(data timerEvent) {
	p.queue.Push(data)
}

func (p *actorTimer) Pop() (timerEvent, bool) {
	v := p.queue.Pop()
	if v == nil {
		return timerEvent{}, false
	}

	ev, ok := v.(timerEvent)
	if !ok {
		clog.Warnf("Convert to Timer event fail. v = %+v", v)
		return timerEvent{}, false
	}

	return ev, true
}

func (p *actorTimer) New(delay time.Duration, fn func()) ITimerHandle {
	h := p.newTimerHandle(delay, fn, false)
	if h == nil {
		return nil
	}
	return h
}

func (p *actorTimer) NewOnce(delay time.Duration, fn func()) ITimerHandle {
	h := p.newTimerHandle(delay, fn, true)
	if h == nil {
		return nil
	}
	return h
}

func (p *actorTimer) Add(delay time.Duration, fn func()) ITimerHandle {
	h := p.newTimerHandle(delay, fn, false)
	if h == nil {
		return nil
	}
	p.startTimer(h.entry)
	return h
}

func (p *actorTimer) AddOnce(delay time.Duration, fn func()) ITimerHandle {
	h := p.newTimerHandle(delay, fn, true)
	if h == nil {
		return nil
	}
	p.startTimer(h.entry)
	return h
}

func (p *actorTimer) AddFixedHour(hour, minute, second int, fn func()) ITimerHandle {
	schedule := &ctimeWheel.FixedDateSchedule{
		Hour:   hour,
		Minute: minute,
		Second: second,
	}

	return p.AddSchedule(schedule, fn)
}

func (p *actorTimer) AddFixedMinute(minute, second int, fn func()) ITimerHandle {
	return p.AddFixedHour(-1, minute, second, fn)
}

func (p *actorTimer) AddSchedule(s ITimerSchedule, fn func()) ITimerHandle {
	if s == nil || fn == nil {
		return nil
	}

	entry := &timerEntry{
		id:       nextActorTimerID(),
		fn:       fn,
		once:     false,
		schedule: s,
	}

	h := &actorTimerHandle{owner: p, entry: entry}
	if !p.startTimer(entry) {
		clog.Warnf("Add schedule fail. ITimerSchedule = %+v, fn = %+v", s, fn)
		return nil
	}

	return h
}

func (p *actorTimer) Remove(id uint64) {
	e, found := p.timerInvokeMap[id]
	if !found {
		return
	}

	p.stopTimer(e)
	delete(p.timerInvokeMap, id)
}

func (p *actorTimer) RemoveAll() {
	for id, e := range p.timerInvokeMap {
		p.stopTimer(e)
		delete(p.timerInvokeMap, id)
	}
}

func (p *actorTimer) newTimerHandle(delay time.Duration, fn func(), once bool) *actorTimerHandle {
	if delay < ctimeWheel.DefaultTick || fn == nil {
		clog.Warnf("Parameter error. delay = %+v", delay)
		return nil
	}

	entry := &timerEntry{
		id:       nextActorTimerID(),
		fn:       fn,
		once:     once,
		interval: delay,
	}

	return &actorTimerHandle{owner: p, entry: entry}
}

func (p *actorTimer) wheel() *ctimeWheel.TimeWheel {
	if p.thisActor == nil || p.thisActor.system == nil {
		return nil
	}
	return p.thisActor.system.timeWheel
}

func (p *actorTimer) cancelSchedule(e *timerEntry) {
	if e.wheel != nil {
		e.wheel.Stop()
		e.wheel = nil
	}
}

// scheduleOnce submits a one-shot wheel timer for the entry. The wheel callback only
// enqueues an event; all owner state is handled on the actor goroutine.
func (p *actorTimer) scheduleOnce(e *timerEntry, delay time.Duration) bool {
	tw := p.wheel()
	if tw == nil {
		return false
	}
	if delay < ctimeWheel.DefaultTick {
		delay = ctimeWheel.DefaultTick
	}

	p.cancelSchedule(e)
	e.seq++
	seq := e.seq
	id := e.id

	wh := tw.NewTimer(delay, func() {
		p.Push(timerEvent{id: id, seq: seq})
	}, true)
	wh.Start()
	if !wh.IsRunning() {
		e.wheel = nil
		e.wheelPeriodic = false
		e.running = false
		return false
	}

	e.wheel = wh
	e.wheelPeriodic = false
	e.running = true
	return true
}

// schedulePeriodic submits a fixed-interval wheel timer that the wheel reschedules
// by itself on every fire.
func (p *actorTimer) schedulePeriodic(e *timerEntry, delay time.Duration) bool {
	tw := p.wheel()
	if tw == nil {
		return false
	}
	if delay < ctimeWheel.DefaultTick {
		delay = ctimeWheel.DefaultTick
	}

	p.cancelSchedule(e)
	e.seq++
	seq := e.seq
	id := e.id

	wh := tw.NewTimer(delay, func() {
		p.Push(timerEvent{id: id, seq: seq})
	}, false)
	wh.Start()
	if !wh.IsRunning() {
		e.wheel = nil
		e.wheelPeriodic = false
		e.running = false
		return false
	}

	e.wheel = wh
	e.wheelPeriodic = true
	e.running = true
	return true
}

func (p *actorTimer) startTimer(e *timerEntry) bool {
	if e == nil || e.fn == nil || p.thisActor == nil || p.wheel() == nil {
		return false
	}

	p.stopTimer(e)
	if !p.scheduleEntry(e) {
		delete(p.timerInvokeMap, e.id)
		return false
	}

	// A handle kept by business code can restart after one-shot completion or Remove.
	p.timerInvokeMap[e.id] = e
	return true
}

func (p *actorTimer) scheduleEntry(e *timerEntry) bool {
	switch {
	case e.schedule != nil:
		now := time.Now()
		next, ok := p.scheduleNext(e, now)
		if !ok || next.IsZero() {
			return false
		}
		e.target = next
		return p.scheduleOnce(e, next.Sub(now))

	case e.once:
		if e.nextFn != nil {
			delay := p.callNextFn(e)
			if delay <= 0 {
				return false
			}
			return p.scheduleOnce(e, delay)
		}
		return p.scheduleOnce(e, e.interval)

	case e.nextFn != nil:
		// First fire always uses the original interval; nextFn applies afterwards.
		return p.scheduleOnce(e, e.interval)

	default:
		return p.schedulePeriodic(e, e.interval)
	}
}

func (p *actorTimer) stopTimer(e *timerEntry) {
	if e == nil {
		return
	}
	e.running = false
	e.seq++
	p.cancelSchedule(e)
}

// invoke runs the business callback for a fired timer on the actor goroutine and
// reschedules it when the next delay must be computed on the actor side.
func (p *actorTimer) invoke(ev timerEvent) {
	e, found := p.timerInvokeMap[ev.id]
	if !found || !e.running || e.seq != ev.seq {
		return
	}

	if e.once {
		delete(p.timerInvokeMap, ev.id)
		e.running = false
		p.safeCall(e.id, e.fn)
		return
	}

	p.safeCall(e.id, e.fn)

	// The callback may have stopped, removed or restarted the timer.
	cur, found := p.timerInvokeMap[ev.id]
	if !found || cur != e || !e.running || e.seq != ev.seq {
		return
	}

	switch {
	case e.schedule != nil:
		// Advance from the scheduled target, not the actual fire time: an early
		// tick must not make Next report the same target again, and the delay is
		// measured after the callback so its cost is not added to the period.
		next, ok := p.scheduleNext(e, e.target)
		if !ok || next.IsZero() {
			p.stopTimer(e)
			return
		}
		e.target = next
		p.scheduleOnce(e, next.Sub(time.Now()))

	case e.nextFn != nil:
		delay := p.callNextFn(e)
		if delay <= 0 {
			p.stopTimer(e)
			return
		}
		p.scheduleOnce(e, delay)

	case !e.wheelPeriodic:
		// SetNext(nil) cleared dynamic mode; revert to the fixed interval.
		p.schedulePeriodic(e, e.interval)

	default:
		// Fixed interval: the wheel already scheduled the next fire.
	}
}

func (p *actorTimer) setNext(e *timerEntry, fn func() time.Duration) {
	if e == nil {
		return
	}
	if e.schedule != nil {
		clog.Warnf("[Timer] SetNext ignored: schedule-driven timer. id=%d", e.id)
		return
	}
	e.nextFn = fn
}

func (p *actorTimer) safeCall(id uint64, fn func()) {
	defer func() {
		if rev := recover(); rev != nil {
			clog.Errorf("Timer invoke panic. [path = %s, timerID = %d, panic = %v]",
				p.actorPath(),
				id,
				rev,
			)
		}
	}()

	fn()
}

func (p *actorTimer) callNextFn(e *timerEntry) (delay time.Duration) {
	if e.nextFn == nil {
		return 0
	}

	defer func() {
		if rev := recover(); rev != nil {
			clog.Warnf("[Timer] nextFunc panic. [path = %s, timerID = %d, panic = %v]",
				p.actorPath(),
				e.id,
				rev,
			)
			delay = 0
		}
	}()

	return e.nextFn()
}

func (p *actorTimer) scheduleNext(e *timerEntry, now time.Time) (next time.Time, ok bool) {
	if e.schedule == nil {
		return time.Time{}, false
	}

	defer func() {
		if rev := recover(); rev != nil {
			clog.Warnf("[Timer] schedule Next panic. [path = %s, timerID = %d, panic = %v]",
				p.actorPath(),
				e.id,
				rev,
			)
			next, ok = time.Time{}, false
		}
	}()

	return e.schedule.Next(now), true
}

func (p *actorTimer) actorPath() string {
	if p.thisActor == nil {
		return ""
	}
	path := p.thisActor.Path()
	if path == nil {
		return ""
	}
	return path.String()
}

func (p *actorTimerHandle) ID() uint64 {
	return p.entry.id
}

func (p *actorTimerHandle) Start() {
	p.owner.startTimer(p.entry)
}

func (p *actorTimerHandle) Stop() {
	p.owner.stopTimer(p.entry)
}

func (p *actorTimerHandle) IsOnce() bool {
	return p.entry.once
}

func (p *actorTimerHandle) IsRunning() bool {
	return p.entry.running
}

func (p *actorTimerHandle) SetNext(fn func() time.Duration) {
	p.owner.setNext(p.entry, fn)
}

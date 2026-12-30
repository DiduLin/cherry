package cherryActor

import (
	"time"

	cschedule "github.com/cherry-game/cherry/extend/schedule"
	ctimeWheel "github.com/cherry-game/cherry/extend/time_wheel"
	cutils "github.com/cherry-game/cherry/extend/utils"
	clog "github.com/cherry-game/cherry/logger"
)

type (
	// timerEvent is pushed by the time wheel driver goroutine and consumed by the
	// actor goroutine. gen identifies the registration that produced the event;
	// stale events (after Stop/restart/re-arm) are discarded by comparing gen.
	// at is the wheel's dispatch time (when the timer actually fired), so
	// scheduling policies keep their cadence even if the actor handles the
	// event late.
	timerEvent struct {
		id  uint64
		gen uint64
		at  time.Time
	}

	// timer implements ITimerHandle. All fields except the immutable values set
	// at construction are owned by the actor goroutine that owns owner; every
	// ITimerHandle method must run on that goroutine (never from other actors,
	// network goroutines or timer callbacks of a different actor).
	timer struct {
		id       uint64               // unique ID (ctimeWheel.NextID)
		d        time.Duration        // bound interval / one-shot delay
		f        func()               // business callback
		once     bool                 // one-shot vs recurring
		schedule cschedule.Scheduler  // Scheduler-driven; nil for interval/one-shot timers
		nextFunc func() time.Duration // dynamic next-delay (SetNext); nil = disabled
		owner    *actorTimer          // owning actor timer manager

		// actor goroutine only
		active     bool   // started and not stopped/finished
		gen        uint64 // bumped on every arm/stop; captured by wheel callbacks
		nativeLoop bool   // true while registered via wheel AddInterval
	}
)

var _ ITimerHandle = (*timer)(nil)

func (p *timer) ID() uint64 {
	return p.id
}

func (p *timer) IsOnce() bool {
	return p.once
}

func (p *timer) IsRunning() bool {
	return p.active
}

// scheduled reports whether Start registered a first expiry. Only meaningful
// for schedule-driven timers.
func (p *timer) scheduled() bool {
	return p.active
}

// wheel returns the owning actor's time wheel and whether it is available.
// ok is false once the owner actor has stopped (actorTimer.onStop clears
// thisActor) or its system has no wheel, so retained handles cannot
// dereference a torn-down actor.
func (p *timer) wheel() (tw *ctimeWheel.TimeWheel, ok bool) {
	if p.owner == nil || p.owner.thisActor == nil || p.owner.thisActor.system == nil {
		return nil, false
	}
	tw = p.owner.thisActor.system.timeWheel
	if tw == nil {
		return nil, false
	}
	return tw, true
}

// Start submits the timer to the wheel and registers it in the actorTimer map.
// A one-shot timer stays one-shot, a recurring timer stays recurring. A
// schedule-driven timer recomputes its first expiry from the scheduler; if the
// scheduler reports no next expiry, nothing is registered.
func (p *timer) Start() {
	if p.f == nil {
		return
	}
	if _, ok := p.wheel(); !ok {
		return
	}
	if p.active {
		p.Stop()
	}

	switch {
	case p.schedule != nil:
		now := time.Now()
		first, ok := p.safeScheduleNext(now)
		if !ok || first.IsZero() {
			return
		}
		p.register()
		if !p.armOnce(first.Sub(now)) {
			p.stopInternal()
		}

	case p.once:
		delay := p.d
		if p.nextFunc != nil {
			next, ok := p.safeNextFunc()
			if !ok || next <= 0 {
				return
			}
			delay = next
		}
		p.register()
		if !p.armOnce(delay) {
			p.stopInternal()
		}

	case p.nextFunc != nil:
		// Dynamic recurring timer: first fire always uses the original delay d.
		p.register()
		if !p.armOnce(p.d) {
			p.stopInternal()
		}

	default:
		p.register()
		p.nativeLoop = true
		if !p.armInterval(p.d) {
			p.stopInternal()
		}
	}
}

// Stop cancels the timer immediately: the timer is removed from the actorTimer
// map and the wheel registration is withdrawn. No new business callback starts
// after Stop returns (already queued wheel events are discarded by gen/active).
func (p *timer) Stop() {
	if !p.active {
		return
	}
	p.stopInternal()
}

// SetNext sets or replaces the dynamic next-delay callback.
//
// For a recurring timer, fn is invoked by the actor goroutine after every fire
// to compute the delay until the next fire; a non-positive return stops the
// timer. The first fire always uses the timer's original delay d. For a
// one-shot timer, fn computes the single-fire delay on the next Start. nil
// clears dynamic mode, reverting to the timer's original behavior (fixed
// interval or one-shot). A schedule-driven timer rejects any SetNext call
// with a warning.
func (p *timer) SetNext(fn func() time.Duration) {
	if p.schedule != nil {
		clog.Warnf("[Timer] SetNext ignored: schedule-driven timer. id=%d", p.id)
		return
	}

	p.nextFunc = fn
}

func (p *timer) register() {
	p.active = true
	p.owner.timers[p.id] = p
}

func (p *timer) stopInternal() {
	p.active = false
	p.gen++
	p.nativeLoop = false
	delete(p.owner.timers, p.id)
	if tw, ok := p.wheel(); ok {
		tw.Remove(p.id)
	}
}

func (p *timer) armOnce(delay time.Duration) bool {
	tw, ok := p.wheel()
	if !ok {
		return false
	}
	p.gen++
	gen := p.gen
	id := p.id
	owner := p.owner
	return tw.AddOnce(id, delay, func() {
		owner.Push(timerEvent{id: id, gen: gen, at: time.Now()})
	})
}

func (p *timer) armInterval(interval time.Duration) bool {
	tw, ok := p.wheel()
	if !ok {
		return false
	}
	p.gen++
	gen := p.gen
	id := p.id
	owner := p.owner
	p.nativeLoop = true
	return tw.AddInterval(id, interval, func() {
		owner.Push(timerEvent{id: id, gen: gen, at: time.Now()})
	})
}

// handleFire processes one firing of the timer on the actor goroutine. It computes and
// re-arms the next occurrence before the business callback runs, preserving the
// old semantics where the wheel re-armed before the callback executed.
func (p *timer) handleFire(ev timerEvent) (finished bool) {
	if !p.active || ev.gen != p.gen {
		return false
	}

	switch {
	case p.schedule != nil:
		// Use the wheel's fire time rather than time.Now() so a busy actor
		// mailbox does not stretch the schedule's cadence.
		now := ev.at
		if now.IsZero() {
			now = time.Now()
		}
		next, ok := p.safeScheduleNext(now)
		if !ok || next.IsZero() {
			p.stopInternal()
			return true
		}
		// Schedule relative to the wheel's fire time (ev.at) but arm from now,
		// so the next fire still lands on the schedule target even if the actor
		// handled this event late. The wheel clamps non-positive delays to one tick.
		if !p.armOnce(time.Until(next)) {
			p.stopInternal()
			return true
		}
		return false

	case p.once:
		p.stopInternal()
		return true

	case p.nextFunc != nil:
		delay, ok := p.safeNextFunc()
		if !ok || delay <= 0 {
			p.stopInternal()
			return true
		}
		// Anchor the next delay to the fire time so actor mailbox lag does not
		// stretch the dynamic interval; non-positive results clamp to one tick.
		if !ev.at.IsZero() {
			delay -= time.Since(ev.at)
		}
		if p.nativeLoop {
			// interval → chain lazy switch: detach the interval node that the
			// wheel already rescheduled, then arm a one-shot chain node.
			if tw, ok := p.wheel(); ok {
				tw.Remove(p.id)
			}
			p.nativeLoop = false
		}
		if !p.armOnce(delay) {
			p.stopInternal()
			return true
		}
		return false

	default: // fixed-interval recurring
		if !p.nativeLoop {
			// chain → interval lazy switch (e.g. SetNext(nil) cleared dynamic mode)
			if !p.armInterval(p.d) {
				p.stopInternal()
				return true
			}
		}
		return false
	}
}

func (p *timer) safeNextFunc() (delay time.Duration, ok bool) {
	ok = true
	cutils.Try(func() {
		delay = p.nextFunc()
	}, func(errString string) {
		clog.Warnf("[time_wheel] nextFunc panic. id=%d, err=%s", p.id, errString)
		ok = false
	})
	return
}

func (p *timer) safeScheduleNext(now time.Time) (next time.Time, ok bool) {
	ok = true
	cutils.Try(func() {
		next = p.schedule.Next(now)
	}, func(errString string) {
		clog.Warnf("[time_wheel] schedule.Next panic. id=%d, err=%s", p.id, errString)
		ok = false
	})
	return
}

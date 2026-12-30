package cherryActor

import (
	"time"

	creflect "github.com/cherry-game/cherry/extend/reflect"
	cschedule "github.com/cherry-game/cherry/extend/schedule"
	cfacade "github.com/cherry-game/cherry/facade"
)

type (
	IActorLoader interface {
		load(actor *Actor)
	}
)

type (
	IEvent interface {
		Register(name string, fn IEventFunc, uniqueID ...int64)     // register event
		Registers(names []string, fn IEventFunc, uniqueID ...int64) // register multiple events
		Unregister(name string)                                     // unregister event
	}

	IEventFunc func(cfacade.IEventData) // event handler
)

type (
	IMailBox interface {
		Register(funcName string, fn interface{})               // register handler function
		Unregister(funcName string)                             // unregister handler function
		GetFuncInfo(funcName string) (*creflect.FuncInfo, bool) // get func info
	}
)

type (
	ITimer interface {
		// All methods must be called on the owning Actor's goroutine (e.g. OnInit,
		// timer callbacks, message/event handlers); the actorTimer map is not
		// synchronized for cross-goroutine access.
		New(d time.Duration, fn func()) ITimerHandle                   // create a recurring timer without starting it; call Start() to start it
		NewOnce(d time.Duration, fn func()) ITimerHandle               // create a one-shot timer without starting it; call Start() to start it
		Add(d time.Duration, fn func()) ITimerHandle                   // add a recurring timer and start it
		AddOnce(d time.Duration, fn func()) ITimerHandle               // add a one-shot timer and start it
		AddFixedHour(hour, minute, second int, fn func()) ITimerHandle // add daily timer at fixed hour:minute:second
		AddFixedMinute(minute, second int, fn func()) ITimerHandle     // add hourly timer at fixed minute:second
		AddSchedule(s cschedule.Scheduler, f func()) ITimerHandle      // add timer with custom schedule
		Remove(id uint64)                                              // remove timer
		RemoveAll()                                                    // remove all timers
	}

	// ITimerHandle represents a timer owned by the Actor that created it.
	//
	// Thread-safety: a handle is NOT goroutine-safe. Start/Stop/IsRunning/SetNext
	// read and mutate actor-owned state (active flag, generation, actorTimer.timers
	// map), so they MUST be called on the owning Actor's goroutine (OnInit, timer
	// callbacks, message/event handlers). To control a timer from another actor or
	// goroutine, send a message to the owning actor and call the handle there.
	ITimerHandle interface {
		ID() uint64                      // unique timer id
		Start()                          // start or restart the timer (registers it in actorTimer); owner actor goroutine only
		Stop()                           // stop the timer (removes it from actorTimer; no new callback starts after it returns); owner actor goroutine only
		IsOnce() bool                    // one-shot vs recurring
		IsRunning() bool                 // whether the timer is currently active; owner actor goroutine only
		SetNext(fn func() time.Duration) // set/replace the next-delay callback (recurring: per fire, one-shot: single fire); returns <=0 stops; owner actor goroutine only
	}
)

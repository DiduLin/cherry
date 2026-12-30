// Package cherryTimeWheel implements a 5-level hierarchical timer wheel.
//
// The wheel is a pure timing primitive: it knows nothing about timers,
// schedulers or business logic. Callers register one-shot or fixed-interval
// callbacks under a caller-supplied id and cancel them by id.
//
// Architecture:
//   - 512 slots (256 near + 4×64 levels)
//   - Single driver goroutine, lock-free
//   - MPSC submission via timerCmd interface
//   - timerNode is owned exclusively by the driver goroutine
//   - Dispatch runs synchronously in the driver goroutine and only fires the
//     registered callback; callbacks must be lightweight (business logic is
//     pushed to actor queues by the upper layer, not executed inside the wheel)
//
// Concurrency:
//   - Start/Stop are lifecycle methods and MUST be called serially from a single
//     goroutine (the caller serializes them); they are not synchronized internally.
//   - AddOnce/AddInterval/Remove are safe to call from any number of goroutines concurrently.
//   - timerNode / nodeMap / wheel slots are owned by the driver goroutine and are
//     only touched there.
//   - Remove is asynchronous: the removal is queued to the driver, so a callback
//     already dispatching may still fire once.
//
// Cascade (bitwise, branch-free):
//
//	near (256t):  current & 0xFF == 0       → cascade(0)
//	t[0] (16Kt):  current & 0x3FFF == 0     → cascade(1)
//	t[1] (1Mt):   current & 0xFFFFF == 0    → cascade(2)
//	t[2] (67Mt):  current & 0x3FFFFFF == 0  → cascade(3)
//
// Limitations:
//   - Fixed 5 levels cap the maximum expressible delay at 2^32 ticks
//     (~497 days at the 10ms default tick, ~49 days at 1ms). Longer delays wrap
//     to a wrong slot and fire early, so keep delays within this ceiling.
//   - The wheel advances on a fixed ticker instead of sleeping until the next
//     expiry, so it burns a little CPU even when idle (negligible at 10ms).
//   - AddOnce/AddInterval/Remove use a bounded MPSC buffer and block under
//     backpressure, which only happens if the driver goroutine stalls. Once
//     Stop is called, pending and subsequent submits return without blocking.
//   - Stop is terminal: once stopped, the wheel is closed and cannot be restarted
//     (Start becomes a no-op); create a new wheel instead.
package cherryTimeWheel

import (
	"sync"
	"sync/atomic"
	"time"

	cutils "github.com/cherry-game/cherry/extend/utils"
	clog "github.com/cherry-game/cherry/logger"
)

// 5-level timer wheel geometry
const (
	NEAR_SHIFT  = 8                     // 2^8 = 256 slots
	NEAR_SIZE   = 1 << NEAR_SHIFT       // 256
	LEVEL_SHIFT = 6                     // 2^6 = 64 slots per level
	LEVEL_SIZE  = 1 << LEVEL_SHIFT      // 64
	NEAR_MASK   = NEAR_SIZE - 1         // 0xFF
	LEVEL_MASK  = LEVEL_SIZE - 1        // 0x3F
	SUBMIT_CAP  = 4096                  // MPSC submit channel buffer
	DefaultTick = 10 * time.Millisecond // minimum tick
)

// TimeWheel is a 5-level hierarchical timer wheel.
// Wheel advance is serialized in a single driver goroutine; command submission
// (AddOnce/AddInterval/Remove) is concurrent from many goroutines.
type TimeWheel struct {
	near      [NEAR_SIZE]*timerNode     // level 0: 256 slots, 1-tick precision
	t         [4][LEVEL_SIZE]*timerNode // levels 1~4: 64 slots each
	current   int64                     // monotonic tick counter
	startTime atomic.Pointer[time.Time] // monotonic clock base, written by Start only
	submitCh  chan timerCmd             // MPSC submit channel (single channel keeps FIFO-ordered)
	exitCh    chan struct{}             // exit channel
	done      chan struct{}             // closed once on Stop; unblocks pending submits
	nodeMap   map[uint64]*timerNode     // id → *timerNode (driver goroutine only)
	activeNum atomic.Int64              // active timer count
	tickDur   time.Duration             // tick interval as Duration
	wg        sync.WaitGroup            // wait group
	stopped   atomic.Bool               // true = stopped (terminal); submit drops commands when set
}

// NewTimeWheel creates a timer wheel instance.
func NewTimeWheel(tick time.Duration) *TimeWheel {
	return NewTimeWheelWithHint(tick, 0)
}

// NewTimeWheelWithHint creates a timer wheel instance with a pre-allocated
// nodeMap capacity hint (recommended for million-scale workloads).
func NewTimeWheelWithHint(tick time.Duration, hint int) *TimeWheel {
	if tick < time.Millisecond {
		clog.Warnf("[NewTimeWheel] tick=%v < 1ms, fallback to %v", tick, DefaultTick)
		tick = DefaultTick
	}
	tw := &TimeWheel{
		submitCh: make(chan timerCmd, SUBMIT_CAP),
		done:     make(chan struct{}),
		nodeMap:  make(map[uint64]*timerNode, hint),
		tickDur:  tick,
	}
	return tw
}

// Start begins the driver goroutine. Idempotent. Must not be called concurrently
// with Stop (lifecycle is serialized by the caller).
func (tw *TimeWheel) Start() {
	if tw.stopped.Load() || tw.exitCh != nil {
		return
	}
	tw.exitCh = make(chan struct{})
	st := time.Now()
	tw.startTime.Store(&st)

	tw.wg.Add(1)
	go func() {
		defer tw.wg.Done()
		ticker := time.NewTicker(tw.tickDur)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				tw.tick()
			case cmd := <-tw.submitCh:
				cmd.exec(tw)
				tw.drainCmds()
			case <-tw.exitCh:
				return
			}
		}
	}()
}

// Stop shuts down the driver goroutine. Idempotent and terminal: once stopped the
// wheel is closed and cannot be restarted. Must not be called concurrently with
// Start (lifecycle is serialized by the caller).
func (tw *TimeWheel) Stop() {
	if tw.stopped.Load() || tw.exitCh == nil {
		return
	}
	tw.stopped.Store(true)
	close(tw.done)
	close(tw.exitCh)
	tw.wg.Wait()
	tw.exitCh = nil
}

// ActiveCount returns the number of active timers.
func (tw *TimeWheel) ActiveCount() int64 {
	return tw.activeNum.Load()
}

// ---- MPSC ----

// submitAdd enqueues a node to be inserted by the driver goroutine. Thread-safe.
// Returns false if the command was dropped because the wheel is stopped.
func (tw *TimeWheel) submitAdd(node *timerNode) bool {
	if tw.stopped.Load() {
		return false
	}
	select {
	case tw.submitCh <- &addCmd{node: node}:
		return true
	case <-tw.done:
		return false
	}
}

// submitRemove enqueues a timer id to be removed by the driver goroutine. Thread-safe.
func (tw *TimeWheel) submitRemove(id uint64) {
	if tw.stopped.Load() {
		return
	}
	select {
	case tw.submitCh <- &removeCmd{id: id}:
	case <-tw.done:
	}
}

// drainCmds processes any backlogged commands (driver goroutine only).
func (tw *TimeWheel) drainCmds() {
	for {
		select {
		case cmd := <-tw.submitCh:
			cmd.exec(tw)
		default:
			return
		}
	}
}

// ---- Internal (driver goroutine only) ----

// reset removes node from nodeMap (if it is still the current entry) and clears
// its callback, interval and list links. Caller owns the activeNum adjustment.
func (tw *TimeWheel) reset(node *timerNode) {
	if n, ok := tw.nodeMap[node.id]; ok && n == node {
		delete(tw.nodeMap, node.id)
	}
	node.cb = nil
	node.interval = 0
	node.next = nil
	node.prev = nil
}

func (tw *TimeWheel) handleAddNode(node *timerNode) {
	// Defensive: replace a stale node with the same id if one is still present
	// (e.g. a re-add of the same id before the old one expired).
	if old, ok := tw.nodeMap[node.id]; ok {
		tw.detachNode(old)
		tw.reset(old)
		tw.activeNum.Add(-1)
	}
	node.next = nil
	node.prev = nil
	tw.enqueue(node)
	tw.nodeMap[node.id] = node
	tw.activeNum.Add(1)
}

// detachNode removes a node from its linked list in O(1).
func (tw *TimeWheel) detachNode(node *timerNode) {
	var head **timerNode
	if node.level < 0 {
		head = &tw.near[node.index]
	} else {
		head = &tw.t[node.level][node.index]
	}
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		*head = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	node.next = nil
	node.prev = nil
}

// ---- Wheel advance & cascade ----

func (tw *TimeWheel) tick() {
	target := tw.elapsedTicks()
	for {
		cur := tw.current
		if cur > target {
			break
		}
		idx := cur & NEAR_MASK
		if idx == 0 {
			tw.cascade(0, cur)
		}
		tw.dispatchList(detachList(&tw.near[int(idx)]))
		tw.current++
	}
}

// cascade moves timers from an upper level to lower levels.
func (tw *TimeWheel) cascade(level int, current int64) {
	if level >= 4 {
		return
	}
	shift := NEAR_SHIFT + level*LEVEL_SHIFT
	idx := int((current >> shift) & LEVEL_MASK)
	head := detachList(&tw.t[level][idx])
	for node := head; node != nil; {
		next := node.next
		tw.enqueue(node)
		node = next
	}
	if idx == 0 {
		tw.cascade(level+1, current)
	}
}

// enqueue inserts a node into the correct slot. Pure bitwise, no modulo.
func (tw *TimeWheel) enqueue(node *timerNode) {
	if node.expire <= tw.current {
		node.expire = tw.current + 1
	}
	delta := node.expire - tw.current
	switch {
	case delta < NEAR_SIZE:
		node.level = -1
		node.index = int32(node.expire & NEAR_MASK)
		listInsert(&tw.near[node.index], node)
	case delta < (1 << (NEAR_SHIFT + LEVEL_SHIFT)):
		node.level = 0
		node.index = int32((node.expire >> NEAR_SHIFT) & LEVEL_MASK)
		listInsert(&tw.t[0][node.index], node)
	case delta < (1 << (NEAR_SHIFT + 2*LEVEL_SHIFT)):
		node.level = 1
		node.index = int32((node.expire >> (NEAR_SHIFT + LEVEL_SHIFT)) & LEVEL_MASK)
		listInsert(&tw.t[1][node.index], node)
	case delta < (1 << (NEAR_SHIFT + 3*LEVEL_SHIFT)):
		node.level = 2
		node.index = int32((node.expire >> (NEAR_SHIFT + 2*LEVEL_SHIFT)) & LEVEL_MASK)
		listInsert(&tw.t[2][node.index], node)
	default:
		node.level = 3
		node.index = int32((node.expire >> (NEAR_SHIFT + 3*LEVEL_SHIFT)) & LEVEL_MASK)
		listInsert(&tw.t[3][node.index], node)
	}
}

// ---- Expiry & dispatch ----

// dispatchList processes expired timers: runs the callback, then either
// reschedules (fixed interval) or finishes (one-shot).
func (tw *TimeWheel) dispatchList(head *timerNode) {
	for node := head; node != nil; {
		next := node.next
		if n, ok := tw.nodeMap[node.id]; ok && n == node {
			delete(tw.nodeMap, node.id)
		}

		cutils.Try(func() {
			node.cb()
		}, func(errString string) {
			clog.Warnf("[time_wheel] dispatch panic. id=%d, err=%s", node.id, errString)
		})

		if node.interval > 0 {
			ticks := max(tw.durationToTicks(node.interval), 1)
			node.expire = tw.nowTicks() + ticks
			tw.handleAddNode(node)
		} else {
			tw.stopNode(node)
		}

		tw.activeNum.Add(-1)
		node = next
	}
}

// ---- Public API ----

// AddOnce schedules cb to fire once after delay under the given id.
// Returns false if the wheel is stopped or cb is nil.
func (tw *TimeWheel) AddOnce(id uint64, delay time.Duration, cb func()) bool {
	if cb == nil {
		return false
	}
	return tw.submitAdd(tw.newNode(id, delay, 0, cb))
}

// AddInterval schedules cb to fire repeatedly at interval under the given id.
// Returns false if the wheel is stopped, interval is non-positive or cb is nil.
func (tw *TimeWheel) AddInterval(id uint64, interval time.Duration, cb func()) bool {
	if cb == nil || interval <= 0 {
		return false
	}
	return tw.submitAdd(tw.newNode(id, interval, interval, cb))
}

// Remove cancels the timer with the given id. Asynchronous: the removal is
// queued to the driver, so a callback already dispatching may still fire once.
func (tw *TimeWheel) Remove(id uint64) {
	tw.submitRemove(id)
}

// newNode builds a node that fires after delay. interval > 0 marks a recurring node.
func (tw *TimeWheel) newNode(id uint64, delay, interval time.Duration, cb func()) *timerNode {
	node := &timerNode{
		id:       id,
		cb:       cb,
		interval: interval,
	}
	node.expire = tw.nowTicks() + max(tw.durationToTicks(delay), 1)
	return node
}

// stopNode releases a node from the wheel. Driver goroutine only. Callers
// handle detach (if the node is still in a slot) and activeNum accounting.
func (tw *TimeWheel) stopNode(node *timerNode) {
	tw.reset(node)
}

// ---- Time conversion ----

// elapsedTicks returns the monotonic tick count since start, immune to wall-clock jumps.
func (tw *TimeWheel) elapsedTicks() int64 {
	st := tw.startTime.Load()
	if st == nil {
		return 0
	}
	return int64(time.Since(*st) / tw.tickDur)
}

// nowTicks returns the current tick count (monotonic clock).
func (tw *TimeWheel) nowTicks() int64 {
	return tw.elapsedTicks()
}

// durationToTicks converts a duration to a tick count.
func (tw *TimeWheel) durationToTicks(d time.Duration) int64 {
	return int64(d / tw.tickDur)
}

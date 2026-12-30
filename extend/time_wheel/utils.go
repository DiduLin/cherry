package cherryTimeWheel

import "sync/atomic"

var _nextID atomic.Uint64

// NextID returns a globally unique, monotonically increasing ID.
func NextID() uint64 {
	return _nextID.Add(1)
}

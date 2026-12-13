package server

import (
	"net/http"
	"sync/atomic"
	"time"
)

// acquireWork waits for a work slot until the request ends or the deadline
// passes. The wait is bounded because every waiter holds an admission slot.
func (s *Server) acquireWork(r *http.Request, deadline time.Time) bool {
	if acquire(s.workSlots) {
		return true
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case s.workSlots <- struct{}{}:
		return true
	case <-r.Context().Done():
		return false
	case <-timer.C:
		return false
	}
}

func acquire(slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// groupAdmission counts a group's admitted pushes. A counter survives reloads
// that keep the group, so in-flight pushes still count against a new cap.
type groupAdmission struct {
	inflight atomic.Int64
}

func (a *groupAdmission) acquire(limit int) bool {
	if limit <= 0 {
		a.inflight.Add(1)
		return true
	}
	if a.inflight.Add(1) > int64(limit) {
		a.inflight.Add(-1)
		return false
	}
	return true
}

func (a *groupAdmission) release() {
	a.inflight.Add(-1)
}

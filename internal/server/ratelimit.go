package server

import (
	"sync"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
)

type requestLimiter struct {
	mu        sync.Mutex
	rate      config.Rate
	available float64
	last      time.Time
}

func (l *requestLimiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.available = min(float64(l.rate.Burst), l.available+now.Sub(l.last).Seconds()*float64(l.rate.PerSecond))
	l.last = now
	if l.available < 1 {
		return false
	}
	l.available--
	return true
}

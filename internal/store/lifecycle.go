package store

import (
	"fmt"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func (g *group) checkRequest(req Request, now time.Time) (bool, error) {
	if req.Key == "" {
		return false, nil
	}
	if previous, ok := g.received[req.Key]; ok && now.Before(previous.expires) {
		if previous.digest != req.Digest {
			return false, ErrKeyConflict
		}
		return true, nil
	}
	return false, nil
}

func (s *Store) CheckRequest(name string, req Request) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.groups[name]
	if !ok {
		return false, ErrUnknownGroup
	}
	return g.checkRequest(req, time.Now())
}

func (s *Store) expireKeys(now time.Time) {
	for _, g := range s.groups {
		for key, req := range g.received {
			if !now.Before(req.expires) {
				delete(g.received, key)
				s.keyCount--
			}
		}
	}
}

// Expire reclaims inactive records and their quotas. Snapshots already hide
// expired records before the next sweep.
func (s *Store) Expire(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	var expired int
	for _, g := range s.groups {
		for name, f := range g.families {
			if f.ttl == 0 {
				continue
			}
			var removed usage
			for key, series := range f.series {
				if series.expired(now) {
					removed.add(seriesUsage(series.Series))
					delete(f.series, key)
				}
			}
			if len(f.series) == 0 {
				delete(g.families, name)
				for _, wire := range (metrics.Family{Name: name, Kind: f.kind}).WireNames() {
					delete(g.names, wire)
				}
				removed.bytes += familyNameBytes(name, f.kind) + int64(len(f.help))
			}
			expired += removed.series
			g.used.series -= removed.series
			g.used.bytes -= removed.bytes
			s.used.series -= removed.series
			s.used.bytes -= removed.bytes
		}
	}
	s.expireKeys(now)
	return expired
}

func (s *Store) Reset(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.groups[name]
	if !ok {
		return ErrUnknownGroup
	}
	s.used.series -= g.used.series
	s.used.bytes -= g.used.bytes
	s.keyCount -= len(g.received)
	s.groups[name] = newGroup(g.limits)
	return nil
}

// Reconfigure validates new limits and group membership before changing either.
// A caller can disallow semantic changes for individual groups with live data.
func (s *Store) Reconfigure(global Limits, groups map[string]Limits, keyCapacity int, compatible func(string, string, metrics.Kind) bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.used.allows(global, usage{}) {
		return fmt.Errorf("global limits are below current usage: %w", ErrQuota)
	}
	if keyCapacity < s.keyCount {
		return fmt.Errorf("key capacity is below active idempotency records: %w", ErrQuota)
	}

	for name, g := range s.groups {
		limit, retained := groups[name]
		if !retained && (g.used.series > 0 || len(g.received) > 0) {
			return fmt.Errorf("group %q still has state or retry keys: %w", name, ErrConflict)
		}
		if retained && !g.used.allows(limit, usage{}) {
			return fmt.Errorf("group %q limits are below current usage: %w", name, ErrQuota)
		}
		for metric, f := range g.families {
			if !compatible(name, metric, f.kind) {
				return fmt.Errorf("group %q metric %q would be reinterpreted: %w", name, metric, ErrConflict)
			}
		}
	}
	for name := range s.groups {
		if _, kept := groups[name]; !kept {
			delete(s.groups, name)
		}
	}
	for name, limit := range groups {
		if g := s.groups[name]; g != nil {
			g.limits = limit
		} else {
			s.groups[name] = newGroup(limit)
		}
	}
	s.limits = global
	return nil
}

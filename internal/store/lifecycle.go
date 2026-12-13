package store

import (
	"fmt"
	"maps"
	"slices"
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

// CheckRequest reports whether req repeats a live retry key with the same
// payload, or returns ErrKeyConflict for a different payload.
func (s *Store) CheckRequest(name string, req Request) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.groups[name]
	if !ok {
		return false, ErrUnknownGroup
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.checkRequest(req, time.Now())
}

// expireKeys removes the group's expired retry keys. The caller holds g.mu.
func (s *Store) expireKeys(g *group, now time.Time) {
	var removed int
	for key, req := range g.received {
		if !now.Before(req.expires) {
			delete(g.received, key)
			removed++
		}
	}
	if removed > 0 {
		s.release(usage{}, removed, 0)
	}
}

// Expire reclaims inactive records, retry keys and their quotas. Snapshots
// already hide expired records before the next sweep. Groups are swept one at
// a time, and only once something in them can have expired. The result also
// includes records that pushes or reconfiguration reclaimed early since the
// previous call.
func (s *Store) Expire(now time.Time) int {
	s.mu.RLock()
	for _, g := range s.groups {
		g.mu.Lock()
		if !g.nextExpiry.IsZero() && !now.Before(g.nextExpiry) {
			s.sweep(g, now)
		}
		g.mu.Unlock()
	}
	s.mu.RUnlock()

	s.quota.Lock()
	defer s.quota.Unlock()
	expired := s.expired
	s.expired = 0
	return expired
}

// sweep expires everything due in the group and reschedules its next sweep.
// The caller holds g.mu or the store's write lock.
func (s *Store) sweep(g *group, now time.Time) {
	for name, f := range g.families {
		s.expireFamily(g, name, f, now)
	}
	s.expireKeys(g, now)
	g.nextExpiry, g.nextRecordExpiry = time.Time{}, time.Time{}
	for _, f := range g.families {
		if f.ttl == 0 {
			continue
		}
		for _, rec := range f.series {
			g.scheduleRecordExpiry(rec.expires)
			for _, state := range rec.sources {
				g.scheduleRecordExpiry(state.expires)
			}
		}
	}
	for _, req := range g.received {
		g.scheduleExpiry(req.expires)
	}
}

// expireFamily removes the family's expired records and sources, and the
// family itself once it is empty, so invisible state no longer constrains new
// pushes. The caller holds g.mu or the store's write lock.
func (s *Store) expireFamily(g *group, name string, f *family, now time.Time) {
	if f.ttl == 0 {
		return
	}
	var removed usage
	var expired int
	for key, rec := range f.series {
		if rec.expired(now) {
			u := recordUsage(rec)
			removed.add(u)
			expired += u.series
			f.used -= u.series
			f.bytes -= u.bytes
			f.sources -= len(rec.sources)
			delete(f.series, key)
			continue
		}
		// Forget cumulative sources that stopped pushing; their past
		// increases stay in the exported total.
		for sourceKey, state := range rec.sources {
			if state.expired(now) {
				u := sourceUsage(sourceKey, state)
				removed.add(u)
				f.bytes -= u.bytes
				f.sources--
				delete(rec.sources, sourceKey)
			}
		}
	}
	if len(f.series) == 0 {
		s.dropFamily(g, name, f)
		removed.bytes += familyBytes(name, f)
	}
	if removed != (usage{}) {
		g.used.sub(removed)
		s.release(removed, 0, expired)
	}
}

// dropFamily forgets an empty family and frees its wire names.
func (s *Store) dropFamily(g *group, name string, f *family) {
	delete(g.families, name)
	for _, wire := range (metrics.Family{Name: name, Kind: f.kind}).WireNames() {
		delete(g.names, wire)
	}
}

// pruneFamily returns a copy of the family without its expired records and
// sources, or nil once nothing would remain, with the usage removed. The live
// family is not changed. changed is false when nothing has expired.
func pruneFamily(name string, f *family, now time.Time) (pruned *family, removed usage, changed bool) {
	if f.ttl == 0 {
		return f, usage{}, false
	}
	out := *f
	out.series = make(map[string]record, len(f.series))
	for key, rec := range f.series {
		if rec.expired(now) {
			u := recordUsage(rec)
			removed.add(u)
			out.used -= u.series
			out.bytes -= u.bytes
			out.sources -= len(rec.sources)
			changed = true
			continue
		}
		var live map[string]source
		for sourceKey, state := range rec.sources {
			if !state.expired(now) {
				continue
			}
			if live == nil {
				live = maps.Clone(rec.sources)
			}
			delete(live, sourceKey)
			u := sourceUsage(sourceKey, state)
			removed.add(u)
			out.bytes -= u.bytes
			out.sources--
			changed = true
		}
		if live != nil {
			rec.sources = live
		}
		out.series[key] = rec
	}
	if !changed {
		return f, usage{}, false
	}
	if len(out.series) == 0 {
		removed.bytes += familyBytes(name, f)
		return nil, removed, true
	}
	return &out, removed, true
}

// Reset clears one group's metrics and retry keys without blocking others.
func (s *Store) Reset(name string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.groups[name]
	if !ok {
		return ErrUnknownGroup
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	s.release(g.used, len(g.received), 0)
	g.used = usage{}
	g.families = make(map[string]*family)
	g.names = make(map[string]string)
	g.received = nil
	g.nextExpiry, g.nextRecordExpiry = time.Time{}, time.Time{}
	g.restartJobs(time.Now())
	return nil
}

// MetricCheck decides whether a family with live data may keep its state
// under a new configuration. series is the family's exported series after
// expired state is reclaimed.
type MetricCheck func(group, metric string, kind metrics.Kind, series int) error

// Reconfigure validates new limits and group membership before changing either.
// check can reject a family with live data, such as when its new policy would
// reinterpret it or cap it below its current series. It holds the store's
// write lock, which excludes every other operation.
func (s *Store) Reconfigure(global Limits, groups map[string]Limits, keyCapacity int, check MetricCheck) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Expired records are invisible; they must not block a compatible change.
	// Only groups with something due are swept, so a reload that the watcher
	// retries at each poll does not rescan every series.
	now := time.Now()
	for _, g := range s.groups {
		if !g.nextExpiry.IsZero() && !now.Before(g.nextExpiry) {
			s.sweep(g, now)
		}
	}
	s.quota.Lock()
	used, keyCount := s.used, s.keyCount
	s.quota.Unlock()
	if err := used.check(global, usage{}, false, ""); err != nil {
		return fmt.Errorf("global limits are below current usage: %w", err)
	}
	if keyCapacity < keyCount {
		return fmt.Errorf("key capacity is below active idempotency records: %w",
			&QuotaError{Code: KeysLimit, Limit: int64(keyCapacity), Projected: int64(keyCount)})
	}

	for _, name := range slices.Sorted(maps.Keys(s.groups)) {
		g := s.groups[name]
		limit, retained := groups[name]
		if !retained && (g.used.series > 0 || len(g.received) > 0) {
			return fmt.Errorf("group %q still has state or retry keys: %w", name, ErrConflict)
		}
		if !retained {
			continue
		}
		if err := g.used.check(limit, usage{}, true, name); err != nil {
			return fmt.Errorf("group %q limits are below current usage: %w", name, err)
		}
		for _, metric := range slices.Sorted(maps.Keys(g.families)) {
			f := g.families[metric]
			if err := check(name, metric, f.kind, f.used); err != nil {
				return err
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

// Delete removes the group's series whose labels include every matcher, and
// forgets cumulative sources whose labels match without changing the totals
// they already contributed. It returns the number of series removed.
func (s *Store) Delete(name string, matchers []metrics.Label) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.groups[name]
	if !ok {
		return 0, ErrUnknownGroup
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	var removed usage
	var deleted int
	for familyName, f := range g.families {
		for key, rec := range f.series {
			if metrics.Matches(rec.Labels, matchers) {
				u := recordUsage(rec)
				removed.add(u)
				f.used -= u.series
				f.bytes -= u.bytes
				f.sources -= len(rec.sources)
				delete(f.series, key)
				deleted++
				continue
			}
			for sourceKey, state := range rec.sources {
				if metrics.Matches(metrics.DecodeLabelKey(sourceKey), matchers) {
					u := sourceUsage(sourceKey, state)
					removed.add(u)
					f.bytes -= u.bytes
					f.sources--
					delete(rec.sources, sourceKey)
				}
			}
		}
		if len(f.series) == 0 {
			s.dropFamily(g, familyName, f)
			removed.bytes += familyBytes(familyName, f)
		}
	}
	if removed != (usage{}) {
		g.used.sub(removed)
		s.release(removed, 0, 0)
	}
	return deleted, nil
}

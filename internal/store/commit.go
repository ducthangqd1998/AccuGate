package store

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// view is the group state a batch is staged against. A dry run replaces
// families that hold expired state with pruned copies instead of changing
// the live group.
type view struct {
	g         *group
	pruned    map[string]*family // replacement families; a nil value hides one
	reclaimed usage              // usage the pruned copies no longer hold
}

func (v *view) family(name string) *family {
	if f, ok := v.pruned[name]; ok {
		return f
	}
	return v.g.families[name]
}

func (v *view) owned(wire string) bool {
	owner, ok := v.g.names[wire]
	if !ok {
		return false
	}
	if f, replaced := v.pruned[owner]; replaced && f == nil {
		return false
	}
	return true
}

// batchPlan is a batch staged against one group. Nothing in the group changes
// before apply.
type batchPlan struct {
	updates  []familyUpdate
	newNames map[string]string
	added    usage // net change in series and bytes, possibly negative
}

func (p batchPlan) apply(g *group) {
	for _, update := range p.updates {
		update.apply(g)
	}
	maps.Copy(g.names, p.newNames)
	g.used.add(p.added)
}

// stageBatch stages every family of the batch. Metadata conflicts and each
// metric's own series cap are checked here. Group and global quotas apply to
// the batch's net change, so the order of families cannot change the outcome.
func stageBatch(v *view, groupName string, batch []metrics.Family, now time.Time) (batchPlan, error) {
	plan := batchPlan{updates: make([]familyUpdate, 0, len(batch))}
	staged := make(map[string]struct{}, len(batch))
	for _, incoming := range batch {
		if _, duplicate := staged[incoming.Name]; duplicate {
			return batchPlan{}, fmt.Errorf("metric %q: %w", incoming.Name, ErrConflict)
		}
		staged[incoming.Name] = struct{}{}
		current := v.family(incoming.Name)
		if current == nil {
			if plan.newNames == nil {
				plan.newNames = make(map[string]string)
			}
			for _, wire := range incoming.WireNames() {
				if _, exists := plan.newNames[wire]; exists || v.owned(wire) {
					return batchPlan{}, fmt.Errorf("metric %q: %w", wire, ErrConflict)
				}
				plan.newNames[wire] = incoming.Name
			}
		}
		update, err := stageFamily(groupName, current, incoming, now)
		if QuotaCodeOf(err) != "" {
			return batchPlan{}, err // already names the group and metric
		} else if err != nil {
			return batchPlan{}, fmt.Errorf("metric %q: %w", incoming.Name, err)
		}
		plan.added.add(update.delta)
		plan.updates = append(plan.updates, update)
	}
	return plan, nil
}

// touched returns the families that own a wire name of the batch, or share
// a family's name with it, once each. The second case covers a kind change,
// such as a histogram pushed where an expired counter of the same name waits
// for the sweep: the histogram's wire names differ, but the counter blocks it.
func touched(g *group, batch []metrics.Family) map[string]*family {
	out := make(map[string]*family, len(batch))
	for _, incoming := range batch {
		if f := g.families[incoming.Name]; f != nil {
			out[incoming.Name] = f
		}
		for _, wire := range incoming.WireNames() {
			if owner, exists := g.names[wire]; exists {
				if f := g.families[owner]; f != nil {
					out[owner] = f
				}
			}
		}
	}
	return out
}

// testHookScan, set only by tests, observes each family a push scans for
// expired state.
var testHookScan func(family string)

// Push commits both the batch and its optional idempotency record atomically.
// It holds only the target group's lock while staging; global quota and key
// capacity are reserved together just before the batch is applied.
func (s *Store) Push(ctx context.Context, groupName string, batch []metrics.Family, req Request) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := ctx.Err(); err != nil {
		return false, err
	}
	g, err := s.lookup(groupName)
	if err != nil {
		return false, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if replay, err := g.checkRequest(req, now); replay || err != nil {
		return replay, err
	}

	// Reclaim expired records of the families the batch touches before
	// staging, so an invisible family cannot pin its old type, help or bucket
	// schema, or hold quota. This only removes state that scrapes already
	// hide, even if the batch fails. Before anything is due there is nothing
	// to reclaim, so the families are not scanned.
	if g.recordsDue(now) {
		for owner, f := range touched(g, batch) {
			if testHookScan != nil {
				testHookScan(owner)
			}
			s.expireFamily(g, owner, f, now)
		}
	}

	plan, err := stageBatch(&view{g: g}, groupName, batch, now)
	if err != nil {
		return false, err
	}
	if err := g.used.check(g.limits, plan.added, true, groupName); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	_, keyExists := g.received[req.Key]
	newKey := req.Key != "" && !keyExists
	err = s.reserve(plan.added, newKey, req.MaxKeys)
	if QuotaCodeOf(err) == KeysLimit {
		// Reclaim this group's expired keys and retry. Other groups' expired
		// keys are reclaimed by the periodic sweep.
		s.expireKeys(g, now)
		err = s.reserve(plan.added, newKey, req.MaxKeys)
	}
	if err != nil {
		return false, err
	}

	plan.apply(g)
	g.lastPush = now
	g.markJob(req.Job, now)
	if req.Key != "" {
		if g.received == nil {
			g.received = make(map[string]received)
		}
		expires := now.Add(req.TTL)
		g.received[req.Key] = received{digest: req.Digest, expires: expires}
		g.scheduleExpiry(expires)
	}
	return false, nil
}

// Forecast describes what a validated batch would change if it were pushed
// now. It reserves nothing; a later push is checked again.
type Forecast struct {
	// NewSeries and UpdatedSeries count exported series, as quotas do, of
	// the records the batch would create and change.
	NewSeries     int
	UpdatedSeries int
	// SeriesDelta and BytesDelta are the signed change in the group's usage,
	// after reclaiming expired state the batch touches.
	SeriesDelta int
	BytesDelta  int64
	// Group usage and limits the push would leave.
	Series    int
	MaxSeries int
	Bytes     int64
	MaxBytes  int64
}

// Validate stages a batch exactly as Push would and reports the outcome
// without changing any state, including expired records Push would reclaim.
func (s *Store) Validate(ctx context.Context, groupName string, batch []metrics.Family) (Forecast, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return Forecast{}, err
	}
	g, err := s.lookup(groupName)
	if err != nil {
		return Forecast{}, err
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	now := time.Now()
	v := &view{g: g}
	if g.recordsDue(now) {
		v.pruned = make(map[string]*family)
		for owner, f := range touched(g, batch) {
			if copied, removed, changed := pruneFamily(owner, f, now); changed {
				v.pruned[owner] = copied
				v.reclaimed.add(removed)
			}
		}
	}
	plan, err := stageBatch(v, groupName, batch, now)
	if err != nil {
		return Forecast{}, err
	}
	used := g.used
	used.sub(v.reclaimed)
	if err := used.check(g.limits, plan.added, true, groupName); err != nil {
		return Forecast{}, err
	}
	global := s.globalUsage()
	global.sub(v.reclaimed)
	if err := global.check(s.limits, plan.added, false, ""); err != nil {
		return Forecast{}, err
	}
	used.add(plan.added)
	forecast := Forecast{
		SeriesDelta: plan.added.series - v.reclaimed.series, BytesDelta: plan.added.bytes - v.reclaimed.bytes,
		Series: used.series, MaxSeries: g.limits.MaxSeries, Bytes: used.bytes, MaxBytes: g.limits.MaxBytes,
	}
	for _, update := range plan.updates {
		forecast.NewSeries += update.newSeries
		forecast.UpdatedSeries += update.updatedSeries
	}
	return forecast, nil
}

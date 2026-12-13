package store

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// CheckpointVersion is the snapshot format written by this release. A
// snapshot of another version is refused rather than partly read.
const CheckpointVersion = 1

// Checkpoint is restorable store state: aggregates, cumulative sources,
// absolute expiry times, retry keys and job push history. It holds no
// credentials, TLS material or configuration, only a policy fingerprint per
// family to detect a configuration that would reinterpret the data.
type Checkpoint struct {
	Version int
	Created time.Time
	Groups  []GroupState
}

// GroupState is one group's restorable state.
type GroupState struct {
	Name     string
	LastPush time.Time
	Families []FamilyState
	Keys     []KeyState
	Jobs     []JobRecord
}

// FamilyState is one metric family and the policy it was aggregated under.
type FamilyState struct {
	Name    string
	Help    string
	Kind    metrics.Kind
	Mode    metrics.Mode
	TTL     time.Duration
	Policy  string // fingerprint of the policy, compared on restore
	Records []RecordState
}

// RecordState is one exported series and its cumulative sources.
type RecordState struct {
	Series  metrics.Series
	Expires time.Time
	Sources []SourceState
}

// SourceState is the last running total of a cumulative producer.
type SourceState struct {
	Key     string
	Value   float64
	Hist    *metrics.Distribution
	Expires time.Time
}

// KeyState is a live idempotency key.
type KeyState struct {
	Key     string
	Digest  [32]byte
	Expires time.Time
}

// JobRecord is a tracked job's push history.
type JobRecord struct {
	Job   string
	Since time.Time
	Last  time.Time
}

// Fingerprint names the policy a family is aggregated under. Restoring a
// family requires the same fingerprint, so data is never reinterpreted.
type Fingerprint func(group, metric string, kind metrics.Kind) string

// Checkpoint copies the restorable state of every group. It holds every
// group's read lock at once, so the copy is one consistent point in time,
// and releases them before the caller encodes or writes anything.
func (s *Store) Checkpoint(fingerprint Fingerprint, now time.Time) *Checkpoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	names := slices.Sorted(maps.Keys(s.groups))
	// Locks are taken in name order; other operations hold one group lock
	// at a time, so this cannot deadlock.
	for _, name := range names {
		s.groups[name].mu.RLock()
	}
	cp := &Checkpoint{Version: CheckpointVersion, Created: now, Groups: make([]GroupState, 0, len(names))}
	for _, name := range names {
		cp.Groups = append(cp.Groups, s.groups[name].checkpoint(name, fingerprint))
	}
	for _, name := range names {
		s.groups[name].mu.RUnlock()
	}
	return cp
}

// checkpoint deep-copies the group. The caller holds g.mu.
func (g *group) checkpoint(name string, fingerprint Fingerprint) GroupState {
	out := GroupState{Name: name, LastPush: g.lastPush}
	for familyName, f := range g.families {
		fs := FamilyState{
			Name: familyName, Help: f.help, Kind: f.kind, Mode: f.mode, TTL: f.ttl,
			Policy: fingerprint(name, familyName, f.kind), Records: make([]RecordState, 0, len(f.series)),
		}
		for _, rec := range f.series {
			series := rec.Series
			series.Labels = slices.Clone(series.Labels)
			series.Hist = series.Hist.Clone()
			series.Summary = series.Summary.Clone()
			rs := RecordState{Series: series, Expires: rec.expires}
			for key, src := range rec.sources {
				rs.Sources = append(rs.Sources, SourceState{Key: key, Value: src.value, Hist: src.hist.Clone(), Expires: src.expires})
			}
			fs.Records = append(fs.Records, rs)
		}
		out.Families = append(out.Families, fs)
	}
	for key, req := range g.received {
		out.Keys = append(out.Keys, KeyState{Key: key, Digest: req.digest, Expires: req.expires})
	}
	for job, state := range g.jobs {
		out.Jobs = append(out.Jobs, JobRecord{Job: job, Since: state.since, Last: state.last})
	}
	return out
}

// ErrCheckpoint reports a snapshot that cannot be restored.
var ErrCheckpoint = errors.New("snapshot cannot be restored")

// Restore replaces the store's state with a checkpoint. State that expired
// while the process was stopped is dropped. The whole checkpoint is rebuilt
// and checked against the current groups, limits and policies first; on any
// error the store is left unchanged. keyCapacity bounds retry keys, as in
// Reconfigure, and check, when not nil, vets each restored metric. It
// returns the number of exported series restored.
func (s *Store) Restore(cp *Checkpoint, now time.Time, keyCapacity int, fingerprint Fingerprint, check MetricCheck) (int, error) {
	if cp.Version != CheckpointVersion {
		return 0, fmt.Errorf("version %d, want %d: %w", cp.Version, CheckpointVersion, ErrCheckpoint)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	built := make(map[string]*group, len(s.groups))
	for name, g := range s.groups {
		g.mu.RLock()
		next := newGroup(g.limits)
		next.jobs = make(map[string]*jobState, len(g.jobs))
		for job, state := range g.jobs {
			copied := *state
			next.jobs[job] = &copied
		}
		if len(next.jobs) == 0 {
			next.jobs = nil
		}
		g.mu.RUnlock()
		built[name] = next
	}
	var global usage
	keys := 0
	seen := make(map[string]bool, len(cp.Groups))
	for _, gs := range cp.Groups {
		if seen[gs.Name] {
			return 0, fmt.Errorf("group %q appears twice: %w", gs.Name, ErrCheckpoint)
		}
		seen[gs.Name] = true
		g := built[gs.Name]
		if g == nil {
			if len(gs.Families) > 0 || len(gs.Keys) > 0 {
				return 0, fmt.Errorf("group %q holds state but is not configured: %w", gs.Name, ErrCheckpoint)
			}
			continue
		}
		if err := g.restore(gs, now, fingerprint, check); err != nil {
			return 0, err
		}
		if err := g.used.check(g.limits, usage{}, true, gs.Name); err != nil {
			return 0, fmt.Errorf("restored state exceeds the group's limits: %w", err)
		}
		global.add(g.used)
		keys += len(g.received)
	}
	if err := global.check(s.limits, usage{}, false, ""); err != nil {
		return 0, fmt.Errorf("restored state exceeds the global limits: %w", err)
	}
	if keys > keyCapacity {
		return 0, fmt.Errorf("restored retry keys exceed the key capacity: %w",
			&QuotaError{Code: KeysLimit, Limit: int64(keyCapacity), Projected: int64(keys)})
	}
	s.groups = built
	s.quota.Lock()
	s.used, s.keyCount, s.expired = global, keys, 0
	s.quota.Unlock()
	return global.series, nil
}

// restore rebuilds one group's state into an empty group.
func (g *group) restore(gs GroupState, now time.Time, fingerprint Fingerprint, check MetricCheck) error {
	g.lastPush = gs.LastPush
	for _, fs := range gs.Families {
		if _, exists := g.families[fs.Name]; exists {
			return fmt.Errorf("group %q metric %q appears twice: %w", gs.Name, fs.Name, ErrCheckpoint)
		}
		if want := fingerprint(gs.Name, fs.Name, fs.Kind); fs.Policy != want {
			return fmt.Errorf("group %q metric %q was aggregated under %q, the configuration now selects %q: %w",
				gs.Name, fs.Name, fs.Policy, want, ErrConflict)
		}
		f := &family{kind: fs.Kind, help: fs.Help, mode: fs.Mode, ttl: fs.TTL, series: make(map[string]record, len(fs.Records))}
		var layout *metrics.Distribution
		for _, rs := range fs.Records {
			rec := record{Series: rs.Series, expires: rs.Expires}
			if rec.expired(now) {
				continue
			}
			if metrics.NewSeries(rec.Labels).Key != rec.Key {
				return fmt.Errorf("group %q metric %q has a series whose key does not match its labels: %w", gs.Name, fs.Name, ErrCheckpoint)
			}
			if _, duplicate := f.series[rec.Key]; duplicate {
				return fmt.Errorf("group %q metric %q has a duplicate series: %w", gs.Name, fs.Name, ErrCheckpoint)
			}
			if (fs.Kind == metrics.Histogram) != (rec.Hist != nil) || (fs.Kind == metrics.Summary) != (rec.Summary != nil) {
				return fmt.Errorf("group %q metric %q has a value of the wrong type: %w", gs.Name, fs.Name, ErrCheckpoint)
			}
			if rec.Hist != nil && fs.Mode != metrics.Latest {
				if layout != nil && !metrics.Mergeable(layout, rec.Hist) {
					return fmt.Errorf("group %q metric %q mixes bucket layouts: %w", gs.Name, fs.Name, ErrCheckpoint)
				}
				layout = rec.Hist
			}
			if len(rs.Sources) > 0 && fs.Mode != metrics.Cumulative {
				return fmt.Errorf("group %q metric %q has sources but is not cumulative: %w", gs.Name, fs.Name, ErrCheckpoint)
			}
			for _, ss := range rs.Sources {
				if (fs.Kind == metrics.Histogram) != (ss.Hist != nil) || (ss.Hist != nil && !metrics.Mergeable(rec.Hist, ss.Hist)) {
					return fmt.Errorf("group %q metric %q has a source of the wrong type: %w", gs.Name, fs.Name, ErrCheckpoint)
				}
				src := source{value: ss.Value, hist: ss.Hist, expires: ss.Expires}
				if src.expired(now) {
					continue
				}
				if rec.sources == nil {
					rec.sources = make(map[string]source)
				}
				rec.sources[ss.Key] = src
			}
			u := recordUsage(rec)
			f.used += u.series
			f.bytes += u.bytes
			f.sources += len(rec.sources)
			f.series[rec.Key] = rec
			g.scheduleRecordExpiry(rec.expires)
			for _, src := range rec.sources {
				g.scheduleRecordExpiry(src.expires)
			}
		}
		if len(f.series) == 0 {
			continue
		}
		if check != nil {
			if err := check(gs.Name, fs.Name, fs.Kind, f.used); err != nil {
				return err
			}
		}
		for _, wire := range (metrics.Family{Name: fs.Name, Kind: fs.Kind}).WireNames() {
			if owner, taken := g.names[wire]; taken {
				return fmt.Errorf("group %q metrics %q and %q share the name %q: %w", gs.Name, owner, fs.Name, wire, ErrCheckpoint)
			}
			g.names[wire] = fs.Name
		}
		f.bytes += familyBytes(fs.Name, f)
		g.families[fs.Name] = f
		g.used.add(usage{series: f.used, bytes: f.bytes})
	}
	for _, ks := range gs.Keys {
		if !now.Before(ks.Expires) {
			continue
		}
		if g.received == nil {
			g.received = make(map[string]received)
		}
		g.received[ks.Key] = received{digest: ks.Digest, expires: ks.Expires}
		g.scheduleExpiry(ks.Expires)
	}
	// Only jobs the configuration still tracks keep their history; the rest
	// start waiting from the restore, as if just configured.
	for _, state := range g.jobs {
		state.since, state.last = now, time.Time{}
	}
	for _, jr := range gs.Jobs {
		if state := g.jobs[jr.Job]; state != nil {
			state.since, state.last = jr.Since, jr.Last
		}
	}
	return nil
}

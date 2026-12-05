package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

var (
	ErrUnknownGroup = errors.New("unknown metric group")
	ErrQuota        = errors.New("metric group or global quota exceeded")
	ErrConflict     = errors.New("metric family metadata conflict")
	ErrOverflow     = errors.New("aggregated value exceeds the supported range")
	ErrKeyConflict  = errors.New("idempotency key already has a different payload")
)

type Limits struct {
	MaxSeries int
	MaxBytes  int64
}

type usage struct {
	series int
	bytes  int64
}

func (u usage) allows(limits Limits, added usage) bool {
	return added.series <= limits.MaxSeries-u.series && added.bytes <= limits.MaxBytes-u.bytes
}

func (u *usage) add(added usage) {
	u.series += added.series
	u.bytes += added.bytes
}

func (u *usage) sub(removed usage) {
	u.series -= removed.series
	u.bytes -= removed.bytes
}

type family struct {
	kind   metrics.Kind
	help   string
	gauge  metrics.GaugeMode
	ttl    time.Duration
	series map[string]record
}

type record struct {
	metrics.Series
	expires time.Time
}

type Request struct {
	Key     string
	Digest  [sha256.Size]byte
	TTL     time.Duration
	MaxKeys int
}

type received struct {
	digest  [sha256.Size]byte
	expires time.Time
}

// group state is guarded by its own lock, so pushes, scrapes and sweeps of
// different groups do not block each other. limits changes only while the
// store's write lock is held.
type group struct {
	mu         sync.RWMutex
	limits     Limits
	used       usage
	families   map[string]*family
	names      map[string]string
	received   map[string]received
	nextExpiry time.Time // no record or key expires before this; zero when none can
	lastPush   time.Time // last committed push; kept across resets
}

// Store locks are taken in the order mu, group.mu, quota.
//   - mu guards group membership and limits. Its write lock (Reconfigure)
//     excludes every other operation, which all hold its read lock.
//   - group.mu guards one group's records, keys and usage.
//   - quota guards the global counters, held only for short updates.
type Store struct {
	mu     sync.RWMutex
	limits Limits
	groups map[string]*group

	quota    sync.Mutex
	used     usage
	keyCount int
	expired  int // records reclaimed outside Expire, reported by its next call
}

func New(limits Limits, groups map[string]Limits) *Store {
	s := &Store{limits: limits, groups: make(map[string]*group, len(groups))}
	for name, limit := range groups {
		s.groups[name] = newGroup(limit)
	}
	return s
}

func newGroup(limits Limits) *group {
	return &group{limits: limits, families: make(map[string]*family), names: make(map[string]string)}
}

type familyUpdate struct {
	name   string
	help   string
	target *family
	series []record
	fresh  bool
}

// Push commits both the batch and its optional idempotency record atomically.
// It holds only the target group's lock while staging; global quota and key
// capacity are reserved together just before the batch is applied.
func (s *Store) Push(ctx context.Context, groupName string, batch []metrics.Family, req Request) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := ctx.Err(); err != nil {
		return false, err
	}
	g, ok := s.groups[groupName]
	if !ok {
		return false, ErrUnknownGroup
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if replay, err := g.checkRequest(req, now); replay || err != nil {
		return replay, err
	}

	// Reclaim expired records that the batch touches before staging, so an
	// invisible family cannot pin its old type, help or bucket schema. This
	// only removes state that scrapes already hide, even if the batch fails.
	for _, incoming := range batch {
		for _, wire := range incoming.WireNames() {
			if owner, exists := g.names[wire]; exists {
				if f := g.families[owner]; f != nil {
					s.expireFamily(g, owner, f, now)
				}
			}
		}
	}

	var added usage
	updates := make([]familyUpdate, 0, len(batch))
	var newNames map[string]string
	for _, incoming := range batch {
		current := g.families[incoming.Name]
		if current == nil {
			if newNames == nil {
				newNames = make(map[string]string)
			}
			for _, wire := range incoming.WireNames() {
				if _, exists := g.names[wire]; exists {
					return false, fmt.Errorf("metric %q: %w", wire, ErrConflict)
				}
				if _, exists := newNames[wire]; exists {
					return false, fmt.Errorf("metric %q: %w", wire, ErrConflict)
				}
				newNames[wire] = incoming.Name
			}
		}
		update, err := stageFamily(current, incoming, now, &added)
		if err != nil {
			return false, fmt.Errorf("metric %q: %w", incoming.Name, err)
		}
		if !g.used.allows(g.limits, added) {
			return false, ErrQuota
		}
		updates = append(updates, update)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	_, keyExists := g.received[req.Key]
	newKey := req.Key != "" && !keyExists
	err := s.reserve(added, newKey, req.MaxKeys)
	if errors.Is(err, errKeysFull) {
		// Reclaim this group's expired keys and retry. Other groups' expired
		// keys are reclaimed by the periodic sweep.
		s.expireKeys(g, now)
		err = s.reserve(added, newKey, req.MaxKeys)
	}
	if err != nil {
		return false, ErrQuota
	}

	for _, update := range updates {
		if update.fresh {
			g.families[update.name] = update.target
		}
		update.target.help = update.help
		for _, series := range update.series {
			update.target.series[series.Key] = series
			g.scheduleExpiry(series.expires)
		}
	}
	for wire, name := range newNames {
		g.names[wire] = name
	}
	g.used.add(added)
	g.lastPush = now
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

var errKeysFull = errors.New("idempotency key capacity is full")

// reserve atomically checks and adds global usage and, for a new key, one
// unit of key capacity.
func (s *Store) reserve(added usage, newKey bool, maxKeys int) error {
	s.quota.Lock()
	defer s.quota.Unlock()
	if !s.used.allows(s.limits, added) {
		return ErrQuota
	}
	if newKey && s.keyCount >= maxKeys {
		return errKeysFull
	}
	s.used.add(added)
	if newKey {
		s.keyCount++
	}
	return nil
}

// release returns global usage and key capacity freed by a group.
func (s *Store) release(removed usage, keys, expired int) {
	s.quota.Lock()
	defer s.quota.Unlock()
	s.used.sub(removed)
	s.keyCount -= keys
	s.expired += expired
}

func (g *group) scheduleExpiry(expires time.Time) {
	if !expires.IsZero() && (g.nextExpiry.IsZero() || expires.Before(g.nextExpiry)) {
		g.nextExpiry = expires
	}
}

func stageFamily(current *family, incoming metrics.Family, now time.Time, added *usage) (familyUpdate, error) {
	update := familyUpdate{
		name: incoming.Name, help: incoming.Help, target: current,
		series: make([]record, 0, len(incoming.Series)), fresh: current == nil,
	}
	if current == nil {
		added.bytes += familyNameBytes(incoming.Name, incoming.Kind)
		current = &family{
			kind: incoming.Kind, gauge: incoming.Gauge, ttl: incoming.TTL,
			series: make(map[string]record, len(incoming.Series)),
		}
		update.target = current
	}
	if current.kind != incoming.Kind || current.gauge != incoming.Gauge || current.ttl != incoming.TTL ||
		(current.help != "" && incoming.Help != "" && current.help != incoming.Help) {
		return familyUpdate{}, ErrConflict
	}
	if current.help == "" {
		added.bytes += int64(len(incoming.Help))
	} else {
		update.help = current.help
	}

	var bounds []metrics.Bucket
	if incoming.Kind == metrics.Histogram {
		bounds = incoming.Series[0].Hist.Buckets
		for _, existing := range current.series {
			bounds = existing.Hist.Buckets
			break
		}
	}
	var expires time.Time
	if current.ttl > 0 {
		expires = now.Add(current.ttl)
	}
	for _, series := range incoming.Series {
		if series.Hist != nil && !sameBounds(bounds, series.Hist.Buckets) {
			return familyUpdate{}, ErrConflict
		}
		if existing, ok := current.series[series.Key]; ok {
			if !existing.expired(now) {
				if err := combine(&series, existing.Series, incoming.Kind, current.gauge); err != nil {
					return familyUpdate{}, err
				}
			} else {
				series.Hist = cloneDistribution(series.Hist)
			}
			series.Key = existing.Key
			series.Labels = existing.Labels
		} else {
			added.add(seriesUsage(series))
			series.Labels = slices.Clone(series.Labels)
			series.Hist = cloneDistribution(series.Hist)
		}
		update.series = append(update.series, record{Series: series, expires: expires})
	}
	return update, nil
}

func combine(series *metrics.Series, old metrics.Series, kind metrics.Kind, gauge metrics.GaugeMode) error {
	switch {
	case kind == metrics.Histogram:
		merged := cloneDistribution(series.Hist)
		merged.Sum += old.Hist.Sum
		merged.Count += old.Hist.Count
		if math.IsInf(merged.Sum, 0) || merged.Count > metrics.MaxHistogramCount {
			return ErrOverflow
		}
		for i := range merged.Buckets {
			merged.Buckets[i].Count += old.Hist.Buckets[i].Count
		}
		series.Hist = merged
	case kind == metrics.Counter || gauge == metrics.Sum:
		series.Value += old.Value
		if math.IsInf(series.Value, 0) {
			return ErrOverflow
		}
	case gauge == metrics.Min:
		series.Value = min(series.Value, old.Value)
	case gauge == metrics.Max:
		series.Value = max(series.Value, old.Value)
	}
	return nil
}

func sameBounds(a, b []metrics.Bucket) bool {
	return slices.EqualFunc(a, b, func(a, b metrics.Bucket) bool { return a.Upper == b.Upper })
}

func cloneDistribution(hist *metrics.Distribution) *metrics.Distribution {
	if hist == nil {
		return nil
	}
	copy := *hist
	copy.Buckets = slices.Clone(hist.Buckets)
	return &copy
}

func seriesUsage(series metrics.Series) usage {
	result := usage{series: 1, bytes: int64(len(series.Key))}
	for _, label := range series.Labels {
		result.bytes += int64(len(label.Name)) + int64(len(label.Value))
	}
	if series.Hist != nil {
		result.series = len(series.Hist.Buckets) + 2
		result.bytes += int64(result.series) * 16
	}
	return result
}

func familyNameBytes(name string, kind metrics.Kind) int64 {
	if kind == metrics.Histogram {
		return int64(4*len(name) + len("_bucket_count_sum"))
	}
	return int64(len(name))
}

func (r record) expired(now time.Time) bool {
	return !r.expires.IsZero() && !now.Before(r.expires)
}

// Snapshot copies the requested group's state so callers can encode it
// without holding the store lock.
func (s *Store) Snapshot(groupName string) ([]metrics.Family, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	g, ok := s.groups[groupName]
	if !ok {
		return nil, ErrUnknownGroup
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	now := time.Now()
	out := make([]metrics.Family, 0, len(g.families))
	for name, f := range g.families {
		snapshot := metrics.Family{Name: name, Help: f.help, Kind: f.kind, Series: make([]metrics.Series, 0, len(f.series))}
		for _, series := range f.series {
			if series.expired(now) {
				continue
			}
			series.Labels = slices.Clone(series.Labels)
			series.Hist = cloneDistribution(series.Hist)
			snapshot.Series = append(snapshot.Series, series.Series)
		}
		if len(snapshot.Series) > 0 {
			out = append(out, snapshot)
		}
	}
	return out, nil
}

func (s *Store) ActiveSeries() int {
	s.quota.Lock()
	defer s.quota.Unlock()
	return s.used.series
}

// GroupUsage reports one group's retained state and its limits.
type GroupUsage struct {
	Group     string
	Series    int
	MaxSeries int
	Bytes     int64
	MaxBytes  int64
	LastPush  time.Time // zero until the first committed push
}

// Usage returns per-group usage sorted by group name.
func (s *Store) Usage() []GroupUsage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]GroupUsage, 0, len(s.groups))
	for name, g := range s.groups {
		g.mu.RLock()
		out = append(out, GroupUsage{
			Group: name, Series: g.used.series, MaxSeries: g.limits.MaxSeries,
			Bytes: g.used.bytes, MaxBytes: g.limits.MaxBytes, LastPush: g.lastPush,
		})
		g.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b GroupUsage) int { return strings.Compare(a.Group, b.Group) })
	return out
}

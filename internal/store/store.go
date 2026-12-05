// Package store holds aggregated metric state per group in memory, enforces
// quotas and commits each push atomically.
package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// Errors returned by store operations.
var (
	ErrUnknownGroup = errors.New("unknown metric group")
	ErrQuota        = errors.New("metric group or global quota exceeded")
	ErrConflict     = errors.New("metric family metadata conflict")
	ErrOverflow     = errors.New("aggregated value exceeds the supported range")
	ErrKeyConflict  = errors.New("idempotency key already has a different payload")
)

// Limits bound a group's or the whole store's series and bytes.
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

// Request identifies a push for idempotent retries. An empty Key disables
// retry detection.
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

// New returns an empty store with the global and per-group limits.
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
		update.apply(g)
	}
	maps.Copy(g.names, newNames)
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

func familyNameBytes(name string, kind metrics.Kind) int64 {
	if kind == metrics.Histogram {
		return int64(4*len(name) + len("_bucket_count_sum"))
	}
	return int64(len(name))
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
			series.Hist = series.Hist.Clone()
			series.Summary = series.Summary.Clone()
			snapshot.Series = append(snapshot.Series, series.Series)
		}
		if len(snapshot.Series) > 0 {
			out = append(out, snapshot)
		}
	}
	return out, nil
}

// ActiveSeries returns the number of exported series across groups.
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

// FamilyUsage is one metric's share of its group's series quota.
type FamilyUsage struct {
	Name   string
	Kind   metrics.Kind
	Mode   metrics.Mode
	Series int // exported series, as counted toward max_series
}

// Status returns one group's usage and its metrics sorted by name. Expired
// series count until the sweep reclaims them, as they do for quotas.
func (s *Store) Status(name string) (GroupUsage, []FamilyUsage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.groups[name]
	if !ok {
		return GroupUsage{}, nil, ErrUnknownGroup
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	usage := GroupUsage{
		Group: name, Series: g.used.series, MaxSeries: g.limits.MaxSeries,
		Bytes: g.used.bytes, MaxBytes: g.limits.MaxBytes, LastPush: g.lastPush,
	}
	families := make([]FamilyUsage, 0, len(g.families))
	for familyName, f := range g.families {
		families = append(families, FamilyUsage{Name: familyName, Kind: f.kind, Mode: f.mode, Series: f.used})
	}
	slices.SortFunc(families, func(a, b FamilyUsage) int { return strings.Compare(a.Name, b.Name) })
	return usage, families, nil
}

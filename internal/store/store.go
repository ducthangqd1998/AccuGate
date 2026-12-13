// Package store holds aggregated metric state per group in memory, enforces
// quotas and commits each push atomically.
package store

import (
	"crypto/sha256"
	"errors"
	"sync"
	"time"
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

// Request identifies a push for idempotent retries. An empty Key disables
// retry detection. A non-empty Job records a commit for a tracked job.
type Request struct {
	Key     string
	Digest  [sha256.Size]byte
	TTL     time.Duration
	MaxKeys int
	Job     string
}

type received struct {
	digest  [sha256.Size]byte
	expires time.Time
}

// group state is guarded by its own lock, so pushes, scrapes and sweeps of
// different groups do not block each other. limits changes only while the
// store's write lock is held.
type group struct {
	mu       sync.RWMutex
	limits   Limits
	used     usage
	families map[string]*family
	names    map[string]string // wire name to owning family
	received map[string]received
	jobs     map[string]*jobState
	// nextExpiry bounds every record, source and key expiry; nextRecordExpiry
	// bounds records and sources only. Both are zero when nothing can expire,
	// and may lie before the real next expiry, never after it.
	nextExpiry       time.Time
	nextRecordExpiry time.Time
	lastPush         time.Time // last committed push; kept across resets
}

// Store locks are taken in the order mu, group.mu, quota.
//   - mu guards group membership and limits. Its write lock (Reconfigure,
//     Restore and Checkpoint) excludes every other operation, which all
//     hold its read lock.
//   - group.mu guards one group's records, keys, jobs and usage.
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

// scheduleExpiry lowers the group's next sweep time to expires.
func (g *group) scheduleExpiry(expires time.Time) {
	if !expires.IsZero() && (g.nextExpiry.IsZero() || expires.Before(g.nextExpiry)) {
		g.nextExpiry = expires
	}
}

// scheduleRecordExpiry lowers both sweep times for a record or source.
func (g *group) scheduleRecordExpiry(expires time.Time) {
	g.scheduleExpiry(expires)
	if !expires.IsZero() && (g.nextRecordExpiry.IsZero() || expires.Before(g.nextRecordExpiry)) {
		g.nextRecordExpiry = expires
	}
}

// recordsDue reports whether a record or source of the group can have expired.
func (g *group) recordsDue(now time.Time) bool {
	return !g.nextRecordExpiry.IsZero() && !now.Before(g.nextRecordExpiry)
}

// lookup returns the group under the caller's read lock on s.mu.
func (s *Store) lookup(name string) (*group, error) {
	g, ok := s.groups[name]
	if !ok {
		return nil, ErrUnknownGroup
	}
	return g, nil
}

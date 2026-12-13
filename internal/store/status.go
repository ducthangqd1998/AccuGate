package store

import (
	"slices"
	"strings"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// ActiveSeries returns the number of exported series across groups.
func (s *Store) ActiveSeries() int {
	return s.globalUsage().series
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

// usageOf reads a group's usage. The caller holds g.mu.
func (g *group) usageOf(name string) GroupUsage {
	return GroupUsage{
		Group: name, Series: g.used.series, MaxSeries: g.limits.MaxSeries,
		Bytes: g.used.bytes, MaxBytes: g.limits.MaxBytes, LastPush: g.lastPush,
	}
}

// Usage returns per-group usage sorted by group name.
func (s *Store) Usage() []GroupUsage {
	s.mu.RLock()
	out := make([]GroupUsage, 0, len(s.groups))
	for name, g := range s.groups {
		g.mu.RLock()
		out = append(out, g.usageOf(name))
		g.mu.RUnlock()
	}
	s.mu.RUnlock()
	slices.SortFunc(out, func(a, b GroupUsage) int { return strings.Compare(a.Group, b.Group) })
	return out
}

// FamilyUsage is one metric's share of its group's quotas.
type FamilyUsage struct {
	Name    string
	Kind    metrics.Kind
	Mode    metrics.Mode
	TTL     time.Duration
	Series  int   // exported series, as counted toward max_series
	Bytes   int64 // logical bytes, as counted toward max_state_bytes
	Sources int   // remembered cumulative sources
}

// Status returns one group's usage and its metrics sorted by name. Expired
// series count until a sweep or push reclaims them, as they do for quotas.
func (s *Store) Status(name string) (GroupUsage, []FamilyUsage, error) {
	s.mu.RLock()
	g, err := s.lookup(name)
	if err != nil {
		s.mu.RUnlock()
		return GroupUsage{}, nil, err
	}
	g.mu.RLock()
	usage := g.usageOf(name)
	families := make([]FamilyUsage, 0, len(g.families))
	for familyName, f := range g.families {
		families = append(families, FamilyUsage{
			Name: familyName, Kind: f.kind, Mode: f.mode, TTL: f.ttl,
			Series: f.used, Bytes: f.bytes, Sources: f.sources,
		})
	}
	g.mu.RUnlock()
	s.mu.RUnlock()
	slices.SortFunc(families, func(a, b FamilyUsage) int { return strings.Compare(a.Name, b.Name) })
	return usage, families, nil
}

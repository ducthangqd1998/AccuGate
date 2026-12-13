package store

import (
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// Snapshot copies the requested group's state so callers can encode it
// without holding the store lock.
func (s *Store) Snapshot(groupName string) ([]metrics.Family, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	g, err := s.lookup(groupName)
	if err != nil {
		return nil, err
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

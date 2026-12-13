package server

import (
	"context"
	"fmt"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

// validation is the dry-run response.
type validation struct {
	Valid bool `json:"valid"`
	// Samples counts input samples, including histogram and summary
	// components, which can differ from the exported series.
	Samples       int `json:"samples"`
	NewSeries     int `json:"new_series"`
	UpdatedSeries int `json:"updated_series"`
	// SeriesDelta and EstimatedAddedBytes are signed changes in the group's
	// usage, negative when the batch would shrink it.
	SeriesDelta         int      `json:"series_delta"`
	EstimatedAddedBytes int64    `json:"estimated_added_bytes"`
	Warnings            []string `json:"warnings"`
}

// warnUtilization is the share of a group limit above which a dry run warns.
const warnUtilization = 0.9

func forecastOf(f store.Forecast, samples int) validation {
	out := validation{
		Valid: true, Samples: samples, NewSeries: f.NewSeries, UpdatedSeries: f.UpdatedSeries,
		SeriesDelta: f.SeriesDelta, EstimatedAddedBytes: f.BytesDelta, Warnings: []string{},
	}
	if f.MaxSeries > 0 && float64(f.Series) >= warnUtilization*float64(f.MaxSeries) {
		out.Warnings = append(out.Warnings, fmt.Sprintf("group would hold %d of its %d max_series", f.Series, f.MaxSeries))
	}
	if f.MaxBytes > 0 && float64(f.Bytes) >= warnUtilization*float64(f.MaxBytes) {
		out.Warnings = append(out.Warnings, fmt.Sprintf("group would hold %d of its %d max_state_bytes", f.Bytes, f.MaxBytes))
	}
	return out
}

// dryRun stages a batch against the current configuration's store state.
func (s *Server) dryRun(ctx context.Context, cfg *runtimeConfig, name string, batch []metrics.Family) (store.Forecast, error) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load() != cfg {
		return store.Forecast{}, errConfigChanged
	}
	return s.store.Validate(ctx, name, batch)
}

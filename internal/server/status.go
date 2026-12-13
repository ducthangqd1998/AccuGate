package server

import (
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/store"
)

// groupStatus is a group's quota usage in the status API.
type groupStatus struct {
	Group       string          `json:"group"`
	Series      int             `json:"series"`
	MaxSeries   int             `json:"max_series"`
	Utilization float64         `json:"utilization"` // series / max_series
	Bytes       int64           `json:"bytes"`
	MaxBytes    int64           `json:"max_bytes"`
	LastPush    time.Time       `json:"last_push,omitzero"`
	Metrics     []metricsStatus `json:"metrics,omitzero"`
}

type metricsStatus struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	Mode   string `json:"mode"`
	Series int    `json:"series"`
	// MaxSeries is the metric rule's cap; absent when only the group's applies.
	MaxSeries int    `json:"max_series,omitempty"`
	Bytes     int64  `json:"bytes"`
	Sources   int    `json:"sources"`
	TTL       string `json:"ttl,omitempty"`
}

func statusOf(u store.GroupUsage) groupStatus {
	out := groupStatus{
		Group: u.Group, Series: u.Series, MaxSeries: u.MaxSeries,
		Bytes: u.Bytes, MaxBytes: u.MaxBytes, LastPush: u.LastPush.UTC(),
	}
	if u.MaxSeries > 0 {
		out.Utilization = float64(u.Series) / float64(u.MaxSeries)
	}
	return out
}

// listGroups reports every group's usage to server scrape and admin tokens.
func (s *Server) listGroups(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	if !authorize(w, r, slices.Concat(cfg.Server.ScrapeTokens, cfg.Server.AdminTokens)...) {
		return
	}
	usage := s.store.Usage()
	out := make([]groupStatus, 0, len(usage))
	for _, u := range usage {
		out = append(out, statusOf(u))
	}
	s.writeJSON(w, out)
}

// metricOrder sorts status metrics by a usage field, largest first, then by name.
var metricOrder = map[string]func(a, b metricsStatus) int{
	"name": func(a, b metricsStatus) int { return strings.Compare(a.Name, b.Name) },
	"series": func(a, b metricsStatus) int {
		return cmp.Or(cmp.Compare(b.Series, a.Series), strings.Compare(a.Name, b.Name))
	},
	"bytes": func(a, b metricsStatus) int {
		return cmp.Or(cmp.Compare(b.Bytes, a.Bytes), strings.Compare(a.Name, b.Name))
	},
	"sources": func(a, b metricsStatus) int {
		return cmp.Or(cmp.Compare(b.Sources, a.Sources), strings.Compare(a.Name, b.Name))
	},
}

// groupStatus reports one group's usage and metrics. The group's own scrape
// tokens may read it; as for scrapes, an unknown group is reported only to
// server-wide tokens. ?sort=series|bytes|sources orders metrics by that
// usage, largest first, and ?limit=N keeps the first N; group totals still
// cover every metric.
func (s *Server) groupStatus(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	name := r.PathValue("group")
	group, ok := cfg.Groups[name]
	if !authorize(w, r, slices.Concat(scrapeTokens(cfg, group), cfg.Server.AdminTokens)...) {
		return
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	order, limit, err := statusQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// Read usage and the policies that applied to it under one configuration.
	s.generation.RLock()
	current := s.cfg.Load()
	usage, families, err := s.store.Status(name)
	s.generation.RUnlock()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	policies := current.Groups[name].Policies
	out := statusOf(usage)
	out.Metrics = make([]metricsStatus, 0, len(families))
	for _, f := range families {
		m := metricsStatus{
			Name: f.Name, Type: f.Kind.String(), Mode: string(f.Mode), Series: f.Series,
			MaxSeries: policies.For(f.Name).MaxSeries, Bytes: f.Bytes, Sources: f.Sources,
		}
		if f.TTL > 0 {
			m.TTL = f.TTL.String()
		}
		out.Metrics = append(out.Metrics, m)
	}
	slices.SortFunc(out.Metrics, order)
	if limit > 0 && limit < len(out.Metrics) {
		out.Metrics = out.Metrics[:limit]
	}
	s.writeJSON(w, out)
}

func statusQuery(r *http.Request) (func(a, b metricsStatus) int, int, error) {
	query := r.URL.Query()
	order := metricOrder["name"]
	if values, ok := query["sort"]; ok {
		if len(values) != 1 || metricOrder[values[0]] == nil {
			return nil, 0, errors.New("sort must be one of name, series, bytes or sources")
		}
		order = metricOrder[values[0]]
	}
	limit := 0
	if values, ok := query["limit"]; ok {
		n, err := strconv.Atoi(values[0])
		if len(values) != 1 || err != nil || n <= 0 {
			return nil, 0, errors.New("limit must be a positive integer")
		}
		limit = n
	}
	return order, limit, nil
}

func (s *Server) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		s.logger.Debug("JSON response could not be written", "error", err)
	}
}

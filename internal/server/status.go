package server

import (
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/store"
)

// groupStatus is a group's quota usage in the status API.
type groupStatus struct {
	Group     string          `json:"group"`
	Series    int             `json:"series"`
	MaxSeries int             `json:"max_series"`
	Bytes     int64           `json:"bytes"`
	MaxBytes  int64           `json:"max_bytes"`
	LastPush  time.Time       `json:"last_push,omitzero"`
	Metrics   []metricsStatus `json:"metrics,omitzero"`
}

type metricsStatus struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	Mode   string `json:"mode"`
	Series int    `json:"series"`
}

func statusOf(u store.GroupUsage) groupStatus {
	return groupStatus{
		Group: u.Group, Series: u.Series, MaxSeries: u.MaxSeries,
		Bytes: u.Bytes, MaxBytes: u.MaxBytes, LastPush: u.LastPush.UTC(),
	}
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

// groupStatus reports one group's usage and metrics. The group's own scrape
// tokens may read it; as for scrapes, an unknown group is reported only to
// server-wide tokens.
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
	usage, families, err := s.store.Status(name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	out := statusOf(usage)
	out.Metrics = make([]metricsStatus, 0, len(families))
	for _, f := range families {
		out.Metrics = append(out.Metrics, metricsStatus{Name: f.Name, Type: f.Kind.String(), Mode: string(f.Mode), Series: f.Series})
	}
	s.writeJSON(w, out)
}

func (s *Server) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		s.logger.Debug("JSON response could not be written", "error", err)
	}
}

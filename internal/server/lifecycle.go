package server

import (
	"encoding/json"
	"net/http"
	"slices"
	"time"
)

// Expire reclaims expired series and retry keys and counts them.
func (s *Server) Expire(now time.Time) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load().hasExpiry {
		s.telemetry.SeriesExpired.Add(float64(s.store.Expire(now)))
	}
}

func (s *Server) reset(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	if len(cfg.Server.AdminTokens) == 0 {
		http.NotFound(w, r)
		return
	}
	if !authorize(w, r, cfg.Server.AdminTokens...) {
		return
	}
	s.generation.RLock()
	if s.cfg.Load() != cfg || !s.ready.Load() {
		s.generation.RUnlock()
		http.Error(w, "reset unavailable", http.StatusServiceUnavailable)
		return
	}
	name := r.PathValue("group")
	err := s.store.Reset(name)
	s.generation.RUnlock()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	s.logger.Info("group reset", "group", name)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) discovery(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	if cfg.Server.DiscoveryAddress == "" {
		http.NotFound(w, r)
		return
	}
	if !authorize(w, r, cfg.Server.ScrapeTokens...) {
		return
	}
	type target struct {
		Targets []string          `json:"targets"`
		Labels  map[string]string `json:"labels"`
	}
	names := make([]string, 0, len(cfg.Groups))
	for name := range cfg.Groups {
		names = append(names, name)
	}
	slices.Sort(names)
	list := make([]target, 0, len(names))
	for _, name := range names {
		list = append(list, target{[]string{cfg.Server.DiscoveryAddress}, map[string]string{
			"accugate_group": name, "__metrics_path__": "/metrics/" + name,
		}})
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(list); err != nil {
		s.logger.Debug("service discovery response could not be written")
	}
}

// ObserveReload records the outcome of a configuration reload attempt,
// including one that failed before the configuration could be loaded.
func (s *Server) ObserveReload(err error) {
	s.telemetry.ObserveReload(err)
}

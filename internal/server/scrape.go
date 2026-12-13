package server

import (
	"net/http"
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func (s *Server) scrape(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	name := r.PathValue("group")
	group, ok := cfg.Groups[name]
	// A group's own scrape tokens read only that group. The group is looked
	// up first, but an unknown group is reported only to a server scrape
	// token, so group tokens cannot probe for other groups.
	if !authorize(w, r, scrapeTokens(cfg, group)...) {
		return
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	if !acquire(s.scrapeSlots) {
		http.Error(w, "scrape admission is full", http.StatusServiceUnavailable)
		return
	}
	start := time.Now()
	defer func() {
		s.telemetry.ScrapeDuration.Observe(time.Since(start).Seconds())
		<-s.scrapeSlots
	}()
	s.generation.RLock()
	// A reload may have finished after the checks above. Re-check the group
	// against the current configuration instead of failing the scrape.
	if current := s.cfg.Load(); current != cfg {
		if _, ok := current.Groups[name]; !ok {
			s.generation.RUnlock()
			http.NotFound(w, r)
			return
		}
	}
	snapshot, err := s.store.Snapshot(name)
	s.generation.RUnlock()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	encoding := metrics.NegotiateScrape(r.Header)
	w.Header().Set("Content-Type", encoding.ContentType)
	if err := metrics.Encode(w, snapshot, encoding); err != nil {
		s.logger.Debug("group scrape could not be written", "group", name)
	}
}

// scrapeTokens returns the credentials allowed to scrape a group.
func scrapeTokens(cfg *runtimeConfig, group config.Group) config.Tokens {
	if len(group.ScrapeTokens) == 0 {
		return cfg.Server.ScrapeTokens
	}
	return append(slices.Clone(cfg.Server.ScrapeTokens), group.ScrapeTokens...)
}

func (s *Server) selfMetrics(w http.ResponseWriter, r *http.Request) {
	if authorize(w, r, s.cfg.Load().Server.ScrapeTokens...) {
		s.telemetry.Handler.ServeHTTP(w, r)
	}
}

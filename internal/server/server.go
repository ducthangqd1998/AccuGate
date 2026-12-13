// Package server implements AccuGate's HTTP API: pushes, scrapes,
// Pushgateway routes, administration and configuration reloads.
package server

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	"github.com/ducthangqd1998/AccuGate/internal/telemetry"
)

// Server is the HTTP handler. It owns the store and the active configuration.
type Server struct {
	cfg         atomic.Pointer[runtimeConfig]
	generation  sync.RWMutex
	store       *store.Store
	telemetry   *telemetry.Telemetry
	logger      *slog.Logger
	mux         *http.ServeMux
	ready       atomic.Bool
	pushSlots   chan struct{} // admitted pushes, held while the body is read
	workSlots   chan struct{} // pushes parsing and committing
	scrapeSlots chan struct{}
	snapshotMu  sync.Mutex // serializes snapshot writes
}

// New returns a ready server for cfg with an empty store.
func New(cfg config.Config, logger *slog.Logger) *Server {
	st := store.New(cfg.GlobalLimits, groupLimits(cfg))
	s := &Server{
		store: st, telemetry: telemetry.New(st), logger: logger, mux: http.NewServeMux(),
		pushSlots:   make(chan struct{}, cfg.Server.MaxInflightPushes),
		workSlots:   make(chan struct{}, cfg.Server.MaxConcurrentPushes),
		scrapeSlots: make(chan struct{}, cfg.Server.MaxConcurrentScrapes),
	}
	s.cfg.Store(makeRuntime(cfg, nil))
	st.ConfigureJobs(jobSpecs(cfg), time.Now())
	s.mux.HandleFunc("POST /api/v1/groups/{group}/push", s.push)
	s.mux.HandleFunc("POST /api/v1/groups/{group}/validate", s.validate)
	s.mux.HandleFunc("POST /otlp/{group}/v1/metrics", s.otlpPush)
	s.mux.HandleFunc("DELETE /api/v1/groups/{group}/series", s.deleteMatching)
	s.mux.HandleFunc("GET /api/v1/groups", s.listGroups)
	s.mux.HandleFunc("GET /api/v1/groups/{group}", s.groupStatus)
	s.mux.HandleFunc("PUT /pushgateway/{group}/metrics/{grouping...}", s.pushgatewayPush)
	s.mux.HandleFunc("POST /pushgateway/{group}/metrics/{grouping...}", s.pushgatewayPush)
	s.mux.HandleFunc("DELETE /pushgateway/{group}/metrics/{grouping...}", s.pushgatewayDelete)
	s.mux.HandleFunc("GET /metrics/{group}", s.scrape)
	s.mux.HandleFunc("GET /metrics", s.selfMetrics)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	s.mux.HandleFunc("GET /readyz", s.readiness)
	s.mux.HandleFunc("GET /service-discovery", s.discovery)
	s.mux.HandleFunc("POST /api/v1/admin/groups/{group}/reset", s.reset)
	s.ready.Store(true)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.Load().Server.AccessLog || r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
		s.mux.ServeHTTP(w, r)
		return
	}
	start := time.Now()
	rec := &statusRecorder{ResponseWriter: w}
	s.mux.ServeHTTP(rec, r)
	if rec.status == 0 {
		rec.status = http.StatusOK
	}
	// The mux sets r.Pattern on routed requests; it names the route without
	// the path's values. The path is logged too, for the group and grouping key.
	s.logger.LogAttrs(r.Context(), slog.LevelInfo, "request",
		slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.String("route", r.Pattern),
		slog.Int("status", rec.status), slog.Int64("bytes", rec.bytes),
		slog.Duration("duration", time.Since(start)), slog.String("remote", r.RemoteAddr))
}

// BeginShutdown fails readiness and new pushes so traffic drains before exit.
func (s *Server) BeginShutdown() {
	s.ready.Store(false)
}

// DrainPushes waits until no push is in flight and keeps every push slot, so
// no push can commit afterwards. Call it after BeginShutdown, before the
// final snapshot. It returns ctx's error if pushes are still running when ctx
// ends; the slots taken so far are kept.
func (s *Server) DrainPushes(ctx context.Context) error {
	for range cap(s.pushSlots) {
		select {
		case s.pushSlots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (s *Server) readiness(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		http.Error(w, "service is shutting down", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

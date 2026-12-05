// Package server implements AccuGate's HTTP API: pushes, scrapes,
// Pushgateway routes, administration and configuration reloads.
package server

import (
	"compress/gzip"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	"github.com/ducthangqd1998/AccuGate/internal/telemetry"
	"github.com/prometheus/common/expfmt"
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
	s.mux.HandleFunc("POST /api/v1/groups/{group}/push", s.push)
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

// statusRecorder captures the status and size of a response for the access log.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// BeginShutdown fails readiness and new pushes so traffic drains before exit.
func (s *Server) BeginShutdown() {
	s.ready.Store(false)
}

func (s *Server) readiness(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		http.Error(w, "service is shutting down", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) push(w http.ResponseWriter, r *http.Request) {
	s.handlePush(w, r, r.PathValue("group"), "", http.StatusNoContent)
}

// handlePush admits, parses and commits one push. A non-empty groupingPath is
// a Pushgateway grouping key, whose labels are set on every sample and whose
// push time is recorded. success is the status sent for an accepted push.
func (s *Server) handlePush(w http.ResponseWriter, r *http.Request, name, groupingPath string, success int) {
	start := time.Now()
	result, groupLabel := "invalid", ""
	defer func() {
		s.telemetry.PushRequests.WithLabelValues(groupLabel, result).Inc()
		s.telemetry.PushDuration.Observe(time.Since(start).Seconds())
	}()

	cfg := s.cfg.Load()
	group, ok := cfg.Groups[name]
	if ok {
		// Only configured names become label values.
		groupLabel = name
	} else {
		// Answer like a credential mismatch so callers cannot probe group names.
		result = "unknown_group"
		unauthorized(w)
		return
	}
	if !authorize(w, r, group.PushTokens...) {
		result = "unauthorized"
		return
	}
	var grouping []metrics.Label
	if groupingPath != "" {
		var err error
		if grouping, err = groupingKey(groupingPath, cfg.ParserLimits); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	// Reject malformed requests before they take an admission slot or a rate token.
	format, gzipped, ok := inputFormat(r.Header)
	if !ok {
		result = "unsupported_media"
		http.Error(w, "use Prometheus text (0.0.4 or 1.0.0) or delimited protobuf, with identity or gzip encoding", http.StatusUnsupportedMediaType)
		return
	}
	if r.ContentLength > cfg.Server.MaxRequestBytes {
		result = "body_limit"
		http.Error(w, "push body exceeds the byte limit", http.StatusRequestEntityTooLarge)
		return
	}
	// Admission happens in two stages. A push first takes a server slot and
	// one of its group's slots while its body is read, so a slow producer can
	// exhaust only its own group's share. It takes a work slot for parsing and
	// committing only once the body is in memory.
	if !s.ready.Load() || !acquire(s.pushSlots) {
		result = "overloaded"
		http.Error(w, "push unavailable", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.pushSlots }()
	admission := cfg.admission[name]
	if !admission.acquire(group.MaxInflightPushes) {
		result = "group_overloaded"
		http.Error(w, "group push admission is full", http.StatusServiceUnavailable)
		return
	}
	defer admission.release()
	s.telemetry.InflightPushes.Inc()
	defer s.telemetry.InflightPushes.Dec()
	if limiter := cfg.rates[name]; limiter != nil && !limiter.allow() {
		result = "rate_limit"
		http.Error(w, "group push rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	data, err := readBody(w, r, cfg.Server.MaxRequestBytes, gzipped)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			result = "body_limit"
			http.Error(w, "push body exceeds the byte limit", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "could not read push body", http.StatusBadRequest)
		return
	}

	req, err := requestKey(r.Header, cfg.Server, groupingPath, data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Key != "" {
		replayed, err := s.checkReplay(cfg, name, req)
		if err != nil {
			result = rejectPush(w, err)
			return
		}
		if replayed {
			result = "replayed"
			w.WriteHeader(success)
			return
		}
	}
	if !s.acquireWork(r, start.Add(cfg.Server.RequestTimeout)) {
		result = "overloaded"
		http.Error(w, "push processing is busy", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.workSlots }()
	batch, count, err := metrics.Parse(data, format, cfg.ParserLimits, group.Policies, grouping)
	if err == nil && grouping != nil {
		batch, err = withPushTime(batch, group, grouping, start)
	}
	s.telemetry.SamplesReceived.Add(float64(count))
	if err != nil {
		s.rejectSamples("invalid", count)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	replayed, err := s.commit(r.Context(), cfg, name, batch, req)
	if err != nil {
		result = rejectPush(w, err)
		s.rejectSamples(result, count)
		return
	}
	result = "accepted"
	if replayed {
		result = "replayed"
	}
	w.WriteHeader(success)
}

func (s *Server) rejectSamples(reason string, count int) {
	if count > 0 {
		s.telemetry.SamplesRejected.WithLabelValues(reason).Add(float64(count))
	}
}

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

// inputFormat accepts the Prometheus text format (versions 0.0.4 and 1.0.0,
// UTF-8) and length-delimited protobuf, optionally gzip-compressed.
func inputFormat(h http.Header) (format metrics.Format, gzipped, ok bool) {
	if len(h.Values("Content-Type")) != 1 || len(h.Values("Content-Encoding")) > 1 {
		return 0, false, false
	}
	switch encoding := h.Get("Content-Encoding"); {
	case encoding == "" || strings.EqualFold(encoding, "identity"):
	case strings.EqualFold(encoding, "gzip"):
		gzipped = true
	default:
		return 0, false, false
	}
	media, params, err := mime.ParseMediaType(h.Get("Content-Type"))
	if err != nil {
		return 0, false, false
	}
	for key, value := range params {
		switch {
		case key == "escaping" && validEscaping(value):
		case media == "text/plain" && key == "version" && (value == "0.0.4" || value == "1.0.0"):
		case media == "text/plain" && key == "charset" && strings.EqualFold(value, "utf-8"):
		case media == expfmt.ProtoType && key == "proto" && value == expfmt.ProtoProtocol:
		case media == expfmt.ProtoType && key == "encoding" && value == "delimited":
		default:
			return 0, false, false
		}
	}
	switch {
	case media == "text/plain":
		return metrics.Text, gzipped, true
	case media == expfmt.ProtoType && params["proto"] == expfmt.ProtoProtocol && params["encoding"] == "delimited":
		return metrics.Protobuf, gzipped, true
	}
	return 0, false, false
}

// validEscaping accepts the name escaping schemes clients announce. Names are
// validated against the legacy character set regardless.
func validEscaping(value string) bool {
	switch value {
	case "underscores", "dots", "values", "allow-utf-8":
		return true
	}
	return false
}

var errBodyTooLarge = errors.New("push body exceeds the byte limit")

// readBody reads at most limit bytes. A gzip body is limited both before and
// after decompression, so a small compressed body cannot expand without bound.
func readBody(w http.ResponseWriter, r *http.Request, limit int64, gzipped bool) ([]byte, error) {
	var body io.Reader = http.MaxBytesReader(w, r.Body, limit)
	if gzipped {
		zr, err := gzip.NewReader(body)
		if err != nil {
			return nil, tooLarge(err)
		}
		defer zr.Close()
		body = io.LimitReader(zr, limit+1)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, tooLarge(err)
	}
	if int64(len(data)) > limit {
		return nil, errBodyTooLarge
	}
	return data, nil
}

func tooLarge(err error) error {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return errBodyTooLarge
	}
	return err
}

// authorize accepts a bearer token, or a basic-auth password for clients
// such as Pushgateway libraries that only send basic auth, matching any of
// the expected digests. The basic-auth user name is ignored.
func authorize(w http.ResponseWriter, r *http.Request, expected ...[sha256.Size]byte) bool {
	if token, ok := credential(r); ok {
		digest := sha256.Sum256([]byte(token))
		match := 0
		for _, want := range expected {
			match |= subtle.ConstantTimeCompare(digest[:], want[:])
		}
		if match == 1 {
			return true
		}
	}
	unauthorized(w)
	return false
}

func credential(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found {
		return "", false
	}
	switch {
	case strings.EqualFold(scheme, "Bearer"):
		token = strings.TrimLeft(token, " ")
		return token, token != ""
	case strings.EqualFold(scheme, "Basic"):
		_, password, ok := r.BasicAuth()
		return password, ok && password != ""
	}
	return "", false
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Add("WWW-Authenticate", "Bearer")
	w.Header().Add("WWW-Authenticate", `Basic realm="accugate", charset="UTF-8"`)
	http.Error(w, "valid credentials required", http.StatusUnauthorized)
}

// acquireWork waits for a work slot until the request ends or the deadline
// passes. The wait is bounded because every waiter holds an admission slot.
func (s *Server) acquireWork(r *http.Request, deadline time.Time) bool {
	if acquire(s.workSlots) {
		return true
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case s.workSlots <- struct{}{}:
		return true
	case <-r.Context().Done():
		return false
	case <-timer.C:
		return false
	}
}

func acquire(slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		return false
	}
}

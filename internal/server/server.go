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
	s.mux.ServeHTTP(w, r)
}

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
	start := time.Now()
	result, groupLabel := "invalid", ""
	defer func() {
		s.telemetry.PushRequests.WithLabelValues(groupLabel, result).Inc()
		s.telemetry.PushDuration.Observe(time.Since(start).Seconds())
	}()

	cfg := s.cfg.Load()
	name := r.PathValue("group")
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
	if !authorize(w, r, group.PushToken) {
		result = "unauthorized"
		return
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

	req, err := requestKey(r.Header, cfg.Server, data)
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
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	if !s.acquireWork(r, start.Add(cfg.Server.RequestTimeout)) {
		result = "overloaded"
		http.Error(w, "push processing is busy", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.workSlots }()
	batch, count, err := metrics.Parse(data, format, cfg.ParserLimits, group.Policies)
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
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) rejectSamples(reason string, count int) {
	if count > 0 {
		s.telemetry.SamplesRejected.WithLabelValues(reason).Add(float64(count))
	}
}

func (s *Server) scrape(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	if !authorize(w, r, cfg.Server.ScrapeToken) {
		return
	}
	name := r.PathValue("group")
	if _, ok := cfg.Groups[name]; !ok {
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
	format, contentType := metrics.Text, metrics.ContentType
	if metrics.NegotiateScrape(r.Header) == metrics.Protobuf {
		format, contentType = metrics.Protobuf, metrics.ProtobufContentType
	}
	w.Header().Set("Content-Type", contentType)
	if err := metrics.Write(w, snapshot, format); err != nil {
		s.logger.Debug("group scrape could not be written", "group", name)
	}
}

func (s *Server) selfMetrics(w http.ResponseWriter, r *http.Request) {
	if authorize(w, r, s.cfg.Load().Server.ScrapeToken) {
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
	var maxBytes *http.MaxBytesError
	if errors.As(err, &maxBytes) {
		return errBodyTooLarge
	}
	return err
}

func authorize(w http.ResponseWriter, r *http.Request, expected [sha256.Size]byte) bool {
	values := r.Header.Values("Authorization")
	if len(values) == 1 {
		scheme, token, found := strings.Cut(values[0], " ")
		if found && strings.EqualFold(scheme, "Bearer") {
			digest := sha256.Sum256([]byte(strings.TrimLeft(token, " ")))
			if subtle.ConstantTimeCompare(digest[:], expected[:]) == 1 {
				return true
			}
		}
	}
	unauthorized(w)
	return false
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "valid bearer token required", http.StatusUnauthorized)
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

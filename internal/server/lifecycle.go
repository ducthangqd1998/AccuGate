package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

var errConfigChanged = errors.New("configuration changed, retry with current settings")

type runtimeConfig struct {
	config.Config
	tls       *tls.Config // nil serves plain HTTP
	rates     map[string]*requestLimiter
	admission map[string]*groupAdmission
	hasExpiry bool
}

// groupAdmission counts a group's admitted pushes. A counter survives reloads
// that keep the group, so in-flight pushes still count against a new cap.
type groupAdmission struct {
	inflight atomic.Int64
}

func (a *groupAdmission) acquire(limit int) bool {
	if limit <= 0 {
		a.inflight.Add(1)
		return true
	}
	if a.inflight.Add(1) > int64(limit) {
		a.inflight.Add(-1)
		return false
	}
	return true
}

func (a *groupAdmission) release() {
	a.inflight.Add(-1)
}

func makeRuntime(cfg config.Config, previous *runtimeConfig) *runtimeConfig {
	result := &runtimeConfig{
		Config: cfg, rates: make(map[string]*requestLimiter),
		admission: make(map[string]*groupAdmission, len(cfg.Groups)),
		hasExpiry: cfg.Server.IdempotencyTTL > 0,
	}
	if material := cfg.Server.TLS; material != nil {
		result.tls = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{material.Certificate},
			ClientCAs:    material.ClientCAs, ClientAuth: material.ClientAuth,
			NextProtos: []string{"h2", "http/1.1"},
		}
	}
	for name, group := range cfg.Groups {
		if previous != nil && previous.admission[name] != nil {
			result.admission[name] = previous.admission[name]
		} else {
			result.admission[name] = &groupAdmission{}
		}
		result.hasExpiry = result.hasExpiry || group.Policies.Default.TTL > 0
		for _, policy := range group.Policies.Rules {
			result.hasExpiry = result.hasExpiry || policy.TTL > 0
		}
		if group.Rate.PerSecond == 0 {
			continue
		}
		if previous != nil && previous.Groups[name].Rate == group.Rate {
			result.rates[name] = previous.rates[name]
			continue
		}
		result.rates[name] = &requestLimiter{
			rate: group.Rate, available: float64(group.Rate.Burst), last: time.Now(),
		}
	}
	return result
}

func groupLimits(cfg config.Config) map[string]store.Limits {
	limits := make(map[string]store.Limits, len(cfg.Groups))
	for name, group := range cfg.Groups {
		limits[name] = group.Limits
	}
	return limits
}

// Reload applies next if it keeps startup settings and does not reinterpret
// live data. On error the current configuration stays active.
func (s *Server) Reload(next config.Config) error {
	s.generation.Lock()
	defer s.generation.Unlock()
	old := s.cfg.Load()
	if next.Server.Listen != old.Server.Listen || next.Server.RequestTimeout != old.Server.RequestTimeout ||
		next.Server.MaxInflightPushes != old.Server.MaxInflightPushes ||
		next.Server.MaxConcurrentPushes != old.Server.MaxConcurrentPushes ||
		next.Server.MaxConcurrentScrapes != old.Server.MaxConcurrentScrapes ||
		(next.Server.TLS == nil) != (old.Server.TLS == nil) {
		return errors.New("listener, TLS enablement, timeout and concurrency changes require a restart")
	}
	capacity := 0
	if next.Server.IdempotencyTTL > 0 {
		capacity = next.Server.MaxIdempotencyKeys
	}
	compatible := func(group, metric string, kind metrics.Kind) bool {
		before := old.Groups[group].Policies.For(metric)
		after := next.Groups[group].Policies.For(metric)
		if before.TTL != after.TTL || !slices.Equal(before.DropLabels, after.DropLabels) {
			return false
		}
		return before.ModeFor(kind) == after.ModeFor(kind)
	}
	if err := s.store.Reconfigure(next.GlobalLimits, groupLimits(next), capacity, compatible); err != nil {
		return err
	}
	s.cfg.Store(makeRuntime(next, old))
	for name := range old.Groups {
		if _, kept := next.Groups[name]; !kept {
			s.telemetry.ForgetGroup(name)
		}
	}
	return nil
}

// TLSConfig returns the listener's TLS configuration, or nil when TLS is
// disabled. Each handshake uses the current configuration, so a reload
// rotates the certificate and client CAs without a restart.
func (s *Server) TLSConfig() *tls.Config {
	if s.cfg.Load().tls == nil {
		return nil
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return s.cfg.Load().tls, nil
		},
	}
}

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

// requestKey reads the Idempotency-Key header. The digest covers the body and
// scope, a Pushgateway grouping key, so a retry must target the same key.
func requestKey(header http.Header, cfg config.Server, scope string, body []byte) (store.Request, error) {
	values := header.Values("Idempotency-Key")
	if len(values) == 0 {
		return store.Request{}, nil
	}
	if cfg.IdempotencyTTL == 0 {
		return store.Request{}, errors.New("idempotency is disabled")
	}
	if len(values) != 1 || len(values[0]) == 0 || len(values[0]) > 128 {
		return store.Request{}, errors.New("provide one idempotency key of 1 to 128 visible ASCII characters")
	}
	key := values[0]
	for i := range len(key) {
		if key[i] < '!' || key[i] > '~' || key[i] == ',' {
			return store.Request{}, errors.New("idempotency key contains unsupported characters")
		}
	}
	digest := sha256.New()
	digest.Write([]byte(scope))
	digest.Write([]byte{0})
	digest.Write(body)
	return store.Request{Key: key, Digest: [sha256.Size]byte(digest.Sum(nil)), TTL: cfg.IdempotencyTTL, MaxKeys: cfg.MaxIdempotencyKeys}, nil
}

func (s *Server) checkReplay(cfg *runtimeConfig, name string, req store.Request) (bool, error) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load() != cfg {
		return false, errConfigChanged
	}
	return s.store.CheckRequest(name, req)
}

func (s *Server) commit(ctx context.Context, cfg *runtimeConfig, name string, batch []metrics.Family, req store.Request) (bool, error) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load() != cfg {
		return false, errConfigChanged
	}
	return s.store.Push(ctx, name, batch, req)
}

func rejectPush(w http.ResponseWriter, err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		// The client is usually gone; still answer explicitly instead of an implicit 200.
		http.Error(w, "request canceled before commit", http.StatusServiceUnavailable)
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, errConfigChanged):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return "overloaded"
	case errors.Is(err, store.ErrQuota):
		http.Error(w, err.Error(), http.StatusTooManyRequests)
		return "quota"
	case errors.Is(err, store.ErrKeyConflict):
		http.Error(w, err.Error(), http.StatusConflict)
		return "key_conflict"
	default:
		http.Error(w, err.Error(), http.StatusBadRequest)
		return "invalid"
	}
}

type requestLimiter struct {
	mu        sync.Mutex
	rate      config.Rate
	available float64
	last      time.Time
}

func (l *requestLimiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.available = min(float64(l.rate.Burst), l.available+now.Sub(l.last).Seconds()*float64(l.rate.PerSecond))
	l.last = now
	if l.available < 1 {
		return false
	}
	l.available--
	return true
}

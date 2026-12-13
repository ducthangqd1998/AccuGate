package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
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

// ErrRestartRequired rejects a reload that changes a startup setting. Unlike
// a reload rejected because of live data, retrying it cannot succeed until
// the configuration changes.
var ErrRestartRequired = errors.New("listener, TLS enablement, timeout, concurrency and storage changes require a restart")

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
		(next.Server.TLS == nil) != (old.Server.TLS == nil) || next.Storage != old.Storage {
		return ErrRestartRequired
	}
	capacity := 0
	if next.Server.IdempotencyTTL > 0 {
		capacity = next.Server.MaxIdempotencyKeys
	}
	if err := s.store.Reconfigure(next.GlobalLimits, groupLimits(next), capacity, metricCheck(old.Config, next)); err != nil {
		return err
	}
	s.cfg.Store(makeRuntime(next, old))
	s.store.ConfigureJobs(jobSpecs(next), time.Now())
	for name := range old.Groups {
		if _, kept := next.Groups[name]; !kept {
			s.telemetry.ForgetGroup(name)
		}
	}
	return nil
}

// metricCheck rejects a configuration that would reinterpret a family's live
// data, or cap it below the series it already holds.
func metricCheck(old, next config.Config) store.MetricCheck {
	return func(group, metric string, kind metrics.Kind, series int) error {
		if !metrics.RelabelEqual(old.Groups[group].Policies.Relabel, next.Groups[group].Policies.Relabel) {
			return fmt.Errorf("group %q relabel rules changed while metric %q holds data: %w", group, metric, store.ErrConflict)
		}
		before := old.Groups[group].Policies.For(metric)
		after := next.Groups[group].Policies.For(metric)
		if before.TTL != after.TTL || !slices.Equal(before.DropLabels, after.DropLabels) ||
			before.ModeFor(kind) != after.ModeFor(kind) {
			return fmt.Errorf("group %q metric %q would be reinterpreted by a changed mode, ttl or drop_labels: %w",
				group, metric, store.ErrConflict)
		}
		if after.MaxSeries > 0 && series > after.MaxSeries {
			return &store.QuotaError{
				Code: store.MetricSeriesLimit, Group: group, Metric: metric,
				Limit: int64(after.MaxSeries), Projected: int64(series),
			}
		}
		return nil
	}
}

// jobSpecs returns the jobs each group tracks for freshness.
func jobSpecs(cfg config.Config) map[string]map[string]store.JobSpec {
	specs := make(map[string]map[string]store.JobSpec, len(cfg.Groups))
	for name, group := range cfg.Groups {
		if len(group.Freshness) == 0 {
			continue
		}
		jobs := make(map[string]store.JobSpec, len(group.Freshness))
		for job, f := range group.Freshness {
			jobs[job] = store.JobSpec{Interval: f.ExpectedInterval, Grace: f.GracePeriod}
		}
		specs[name] = jobs
	}
	return specs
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

package config

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

const validConfig = `server:
  scrape_token_env: SCRAPE_TOKEN
  request_timeout: 3s
limits:
  max_series: 50
defaults:
  max_series: 25
  counter_mode: delta
groups:
  batch:
    token_env: BATCH_TOKEN
    max_series: 12
  ci:
    token_env: CI_TOKEN
    counter_mode: reject
`

func testEnv(name string) (string, bool) {
	values := map[string]string{"SCRAPE_TOKEN": "scrape-read-token", "BATCH_TOKEN": "batch-push-token", "CI_TOKEN": "ci-push-token-01", "SHORT_TOKEN": "short-token"}
	value, ok := values[name]
	return value, ok
}

func TestP1PolicyInheritance(t *testing.T) {
	t.Parallel()
	yamlText := `server:
  scrape_token_env: SCRAPE_TOKEN
  admin_token_env: ADMIN_TOKEN
  discovery_address: 'accugate.local:9091'
  idempotency_ttl: 2m
defaults:
  ttl: 3m
  drop_labels: [run_id]
groups:
  batch:
    token_env: BATCH_TOKEN
    histogram_mode: delta
    gauge_mode: min
    rate_limit:
      requests_per_second: 5
      burst: 10
    rules:
      queue_depth:
        gauge_mode: latest
        ttl: 0s
        drop_labels: []
`
	cfg, err := parse([]byte(yamlText), func(name string) (string, bool) {
		if name == "ADMIN_TOKEN" {
			return "admin-reset-secret", true
		}
		return testEnv(name)
	})
	if err != nil {
		t.Fatal(err)
	}
	g := cfg.Groups["batch"]
	base, rule := g.Policies.For("other"), g.Policies.For("queue_depth")
	if base.Gauge != metrics.Min || base.TTL != 3*time.Minute || len(base.DropLabels) != 1 || base.Histogram != metrics.Delta {
		t.Fatalf("default policy = %+v", base)
	}
	if rule.ModeFor(metrics.Gauge) != metrics.Latest || rule.TTL != 0 || len(rule.DropLabels) != 0 || rule.Histogram != metrics.Delta {
		t.Fatalf("exact rule = %+v", rule)
	}
	if !cfg.Server.AdminEnabled || cfg.Server.DiscoveryAddress != "accugate.local:9091" ||
		cfg.Server.IdempotencyTTL != 2*time.Minute || g.Rate.Burst != 10 {
		t.Fatal("P1 settings were not loaded")
	}
}

func TestConfigInheritance(t *testing.T) {
	t.Parallel()
	cfg, err := parse([]byte(validConfig), testEnv)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Listen != "127.0.0.1:9091" || cfg.Server.RequestTimeout != 3*time.Second {
		t.Fatalf("unexpected server settings: address %q, timeout %v", cfg.Server.Listen, cfg.Server.RequestTimeout)
	}
	if cfg.GlobalLimits.MaxSeries != 50 || cfg.Groups["batch"].Limits.MaxSeries != 12 || cfg.Groups["ci"].Limits.MaxSeries != 25 {
		t.Fatal("limits were not inherited or overridden")
	}
	if cfg.Server.MaxInflightPushes != 32 || cfg.Groups["batch"].MaxInflightPushes != 4 {
		t.Fatalf("inflight defaults: server %d, group %d", cfg.Server.MaxInflightPushes, cfg.Groups["batch"].MaxInflightPushes)
	}
	if cfg.Groups["batch"].Policies.Default.Counter != metrics.Delta || cfg.Groups["ci"].Policies.Default.ModeFor(metrics.Counter) != metrics.Reject {
		t.Fatal("counter mode was not inherited or overridden")
	}
	if cfg.Groups["batch"].PushToken != sha256.Sum256([]byte("batch-push-token")) {
		t.Fatal("wrong push credential digest")
	}
}

func TestInvalidConfig(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, from, to, want string }{
		{"unknown field", "request_timeout:", "request_timeot:", "request_timeot"},
		{"unknown group field", "token_env: CI_TOKEN", "token_env: CI_TOKEN\n    typo: true", "typo"},
		{"duplicate key", "max_series: 50", "max_series: 50\n  max_series: 51", "max_series"},
		{"empty credential", "token_env: CI_TOKEN", "token_env: UNKNOWN_TOKEN", "UNKNOWN_TOKEN"},
		{"short credential", "token_env: CI_TOKEN", "token_env: SHORT_TOKEN", "at least 16 characters"},
		{"credential reuse", "token_env: CI_TOKEN", "token_env: SCRAPE_TOKEN", "reuses a token"},
		{"zero group override", "max_series: 12", "max_series: 0", "limits must be positive"},
		{"above global", "max_series: 12", "max_series: 51", "within the global limits"},
		{"group inflight above server", "max_series: 12", "max_series: 12\n    max_inflight_pushes: 33", "max_inflight_pushes"},
		{"zero server inflight", "request_timeout: 3s", "request_timeout: 3s\n  max_inflight_pushes: 0", "positive request limits"},
		{"invalid group", "  ci:", "  a.b:", "invalid group name"},
		{"invalid counter mode", "counter_mode: reject", "counter_mode: total", "counter_mode must be one of"},
		{"negative timeout", "request_timeout: 3s", "request_timeout: -3s", "positive request limits"},
		{"listen without port", "request_timeout: 3s", "listen: localhost", "server.listen"},
		{"listen port out of range", "request_timeout: 3s", "listen: 'localhost:65536'", "server.listen"},
		{"multiple documents", "counter_mode: reject", "counter_mode: reject\n---\nserver: {}", "document"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := parse([]byte(strings.Replace(validConfig, tt.from, tt.to, 1)), testEnv)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

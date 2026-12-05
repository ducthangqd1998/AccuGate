package config

import (
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/testcert"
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

// envOnly resolves credentials from lookup and refuses token files.
func envOnly(lookup func(string) (string, bool)) secretSource {
	return secretSource{lookupEnv: lookup, readFile: func(string) ([]byte, error) { return nil, os.ErrNotExist }}
}

func TestP1PolicyInheritance(t *testing.T) {
	t.Parallel()
	yamlText := `server:
  scrape_token_env: SCRAPE_TOKEN
  admin_token_env: ADMIN_TOKEN
  discovery_address: 'accugate.local:9091'
  idempotency_ttl: 2m
  access_log: true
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
        max_series: 3
`
	cfg, err := parse([]byte(yamlText), envOnly(func(name string) (string, bool) {
		if name == "ADMIN_TOKEN" {
			return "admin-reset-secret", true
		}
		return testEnv(name)
	}))
	if err != nil {
		t.Fatal(err)
	}
	g := cfg.Groups["batch"]
	base, rule := g.Policies.For("other"), g.Policies.For("queue_depth")
	if base.Gauge != metrics.Min || base.TTL != 3*time.Minute || len(base.DropLabels) != 1 || base.Histogram != metrics.Delta {
		t.Fatalf("default policy = %+v", base)
	}
	if rule.ModeFor(metrics.Gauge) != metrics.Latest || rule.TTL != 0 || len(rule.DropLabels) != 0 || rule.Histogram != metrics.Delta ||
		rule.MaxSeries != 3 || base.MaxSeries != 0 {
		t.Fatalf("exact rule = %+v", rule)
	}
	if len(cfg.Server.AdminTokens) != 1 || cfg.Server.DiscoveryAddress != "accugate.local:9091" ||
		cfg.Server.IdempotencyTTL != 2*time.Minute || g.Rate.Burst != 10 || !cfg.Server.AccessLog {
		t.Fatal("P1 settings were not loaded")
	}
}

func TestConfigInheritance(t *testing.T) {
	t.Parallel()
	cfg, err := parse([]byte(validConfig), envOnly(testEnv))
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
	if want := (Tokens{sha256.Sum256([]byte("batch-push-token"))}); !slices.Equal(cfg.Groups["batch"].PushTokens, want) {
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
		{"unknown name validation", "max_series: 50", "max_series: 50\n  name_validation: ascii", "name_validation"},
		{"UTF-8 rule under legacy names", "counter_mode: reject", "counter_mode: reject\n    rules:\n      http.requests: {gauge_mode: sum}", "invalid exact metric rule"},
		{"rule series above group", "counter_mode: reject", "counter_mode: reject\n    rules:\n      jobs_total: {max_series: 26}", "within the group's max_series"},
		{"zero rule series", "counter_mode: reject", "counter_mode: reject\n    rules:\n      jobs_total: {max_series: 0}", "must be positive"},
		{"multiple documents", "counter_mode: reject", "counter_mode: reject\n---\nserver: {}", "document"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := parse([]byte(strings.Replace(validConfig, tt.from, tt.to, 1)), envOnly(testEnv))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestTokenSetsAndFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("batch.token", "batch-token-current\nbatch-token-previous\n")
	write("admin.token", "admin-token-0123456")
	text := `server:
  scrape_token_env: SCRAPE_TOKENS
  admin_token_file: ` + filepath.Join(dir, "admin.token") + `
groups:
  batch:
    token_file: batch.token
`
	path := filepath.Join(dir, "accugate.yaml")
	write("accugate.yaml", text)
	t.Setenv("SCRAPE_TOKENS", "scrape-token-current, scrape-token-previous")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := func(token string) [sha256.Size]byte { return sha256.Sum256([]byte(token)) }
	if !slices.Equal(cfg.Server.ScrapeTokens, Tokens{digest("scrape-token-current"), digest("scrape-token-previous")}) ||
		!slices.Equal(cfg.Server.AdminTokens, Tokens{digest("admin-token-0123456")}) ||
		!slices.Equal(cfg.Groups["batch"].PushTokens, Tokens{digest("batch-token-current"), digest("batch-token-previous")}) {
		t.Fatalf("token sets = %+v", cfg)
	}
	write("batch.token", "batch-token-rotated")
	rotated, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if rotated.Digest == cfg.Digest || !slices.Equal(rotated.Groups["batch"].PushTokens, Tokens{digest("batch-token-rotated")}) {
		t.Fatal("rotating a token file must change the tokens and the digest")
	}

	for _, tt := range []struct{ name, content, want string }{
		{"both sources", "    token_file: batch.token\n    token_env: SCRAPE_TOKENS\n", "only one of token_env and token_file"},
		{"no source", "    max_series: 1\n", "set token_env or token_file"},
		{"missing file", "    token_file: missing.token\n", "missing.token"},
		{"shared with scrape", "    token_env: SCRAPE_TOKENS\n", "reuses a token from scrape credential"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := strings.Replace(text, "    token_file: batch.token\n", tt.content, 1)
			_, err := parse([]byte(config), secretSource{lookupEnv: os.LookupEnv, readFile: readSecretFile, dir: dir})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
	write("repeat.token", "batch-token-current batch-token-current")
	write("many.token", strings.Repeat("batch-token-many-0 ", MaxTokens+1))
	for name, want := range map[string]string{"repeat.token": "repeats a token", "many.token": "1 to 16 tokens"} {
		config := strings.Replace(text, "batch.token", name, 1)
		if _, err := parse([]byte(config), secretSource{lookupEnv: os.LookupEnv, readFile: readSecretFile, dir: dir}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error = %v, want %q", name, err, want)
		}
	}
	if _, err := parse([]byte(text), secretSource{lookupEnv: os.LookupEnv, readFile: func(string) ([]byte, error) {
		return nil, errors.New("permission denied")
	}, dir: dir}); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("unreadable file error = %v", err)
	}
}

func TestTLSConfig(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ca := testcert.NewAuthority(t, "clients")
	certPEM, keyPEM := ca.Issue(t, "server")
	testcert.Write(t, dir, "tls.crt", certPEM)
	testcert.Write(t, dir, "tls.key", keyPEM)
	testcert.Write(t, dir, "ca.crt", ca.PEM)
	testcert.Write(t, dir, "empty.crt", []byte("no certificates"))
	source := secretSource{lookupEnv: testEnv, readFile: readSecretFile, dir: dir}
	load := func(tlsYAML string) (Config, error) {
		return parse([]byte(strings.Replace(validConfig, "  request_timeout: 3s\n", "  request_timeout: 3s\n  tls:\n"+tlsYAML, 1)), source)
	}
	cfg, err := load("    cert_file: tls.crt\n    key_file: tls.key\n")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.TLS == nil || cfg.Server.TLS.ClientAuth != tls.NoClientCert || cfg.Server.TLS.ClientCAs != nil {
		t.Fatalf("server TLS = %+v", cfg.Server.TLS)
	}
	cfg, err = load("    cert_file: tls.crt\n    key_file: tls.key\n    client_ca_file: ca.crt\n")
	if err != nil || cfg.Server.TLS.ClientAuth != tls.RequireAndVerifyClientCert || cfg.Server.TLS.ClientCAs == nil {
		t.Fatalf("mutual TLS = %+v, %v", cfg.Server.TLS, err)
	}
	plain, err := parse([]byte(validConfig), source)
	if err != nil || plain.Server.TLS != nil || plain.Digest == cfg.Digest {
		t.Fatalf("plain configuration = %+v, %v", plain.Server.TLS, err)
	}

	for name, tt := range map[string]struct{ yaml, want string }{
		"missing key":         {"    cert_file: tls.crt\n", "cert_file and key_file"},
		"mismatched key":      {"    cert_file: tls.crt\n    key_file: ca.crt\n", "certificate and key"},
		"unknown client auth": {"    cert_file: tls.crt\n    key_file: tls.key\n    client_auth: always\n", "client_auth must be"},
		"CA without auth":     {"    cert_file: tls.crt\n    key_file: tls.key\n    client_ca_file: ca.crt\n    client_auth: none\n", "client_ca_file requires"},
		"auth without CA":     {"    cert_file: tls.crt\n    key_file: tls.key\n    client_auth: require\n", "requires client_ca_file"},
		"empty CA":            {"    cert_file: tls.crt\n    key_file: tls.key\n    client_ca_file: empty.crt\n", "no PEM certificates"},
		"missing file":        {"    cert_file: missing.crt\n    key_file: tls.key\n", "missing.crt"},
	} {
		if _, err := load(tt.yaml); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: error = %v, want %q", name, err, tt.want)
		}
	}
}

func TestUTF8NameValidation(t *testing.T) {
	t.Parallel()
	text := strings.Replace(validConfig, "max_series: 50", "max_series: 50\n  name_validation: utf8", 1)
	text = strings.Replace(text, "counter_mode: reject", "counter_mode: reject\n    drop_labels: [k8s.pod.name]\n    rules:\n      http.requests: {gauge_mode: sum}", 1)
	cfg, err := parse([]byte(text), envOnly(testEnv))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.ParserLimits.UTF8Names || cfg.Groups["ci"].Policies.For("http.requests").Gauge != metrics.Sum {
		t.Fatalf("UTF-8 configuration = %+v", cfg.ParserLimits)
	}
}

func TestGroupScrapeTokens(t *testing.T) {
	t.Parallel()
	env := func(name string) (string, bool) {
		if name == "BATCH_READ" {
			return "batch-read-token-1", true
		}
		return testEnv(name)
	}
	text := strings.Replace(validConfig, "    token_env: BATCH_TOKEN\n", "    token_env: BATCH_TOKEN\n    scrape_token_env: BATCH_READ\n", 1)
	cfg, err := parse([]byte(text), envOnly(env))
	if err != nil {
		t.Fatal(err)
	}
	if want := (Tokens{sha256.Sum256([]byte("batch-read-token-1"))}); !slices.Equal(cfg.Groups["batch"].ScrapeTokens, want) ||
		len(cfg.Groups["ci"].ScrapeTokens) != 0 {
		t.Fatalf("group scrape tokens = %v, %v", cfg.Groups["batch"].ScrapeTokens, cfg.Groups["ci"].ScrapeTokens)
	}
	reused := strings.Replace(validConfig, "    token_env: BATCH_TOKEN\n", "    token_env: BATCH_TOKEN\n    scrape_token_env: BATCH_TOKEN\n", 1)
	if _, err := parse([]byte(reused), envOnly(env)); err == nil || !strings.Contains(err.Error(), "reuses a token") {
		t.Fatalf("push token reused for reading: %v", err)
	}
}

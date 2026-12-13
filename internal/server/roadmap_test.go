package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

func wideConfig() config.Config {
	cfg := pushgatewayConfig()
	b := cfg.Groups["b"]
	b.Limits = store.Limits{MaxSeries: 8, MaxBytes: 1 << 14}
	cfg.Groups["b"] = b
	return cfg
}

func withRule(cfg config.Config, group, metric string, policy metrics.Policy) config.Config {
	g := cfg.Groups[group]
	rules := make(map[string]metrics.Policy, len(g.Policies.Rules)+1)
	maps.Copy(rules, g.Policies.Rules)
	rules[metric] = policy
	g.Policies.Rules = rules
	cfg.Groups[group] = g
	return cfg
}

func TestBatchQuotaOrderOverHTTP(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	a := cfg.Groups["a"]
	a.Limits = store.Limits{MaxSeries: 3, MaxBytes: 1024}
	a.Policies.Default.Summary = metrics.Latest
	cfg.Groups["a"] = a
	cfg.GlobalLimits = store.Limits{MaxSeries: 10, MaxBytes: 4096}
	cfg.ParserLimits.MaxBuckets = 4
	// The parser walks families in map order, so repeat to cover both orders.
	for range 20 {
		s := New(cfg, slog.New(slog.DiscardHandler))
		base := "# TYPE lat summary\nlat{quantile=\"0.5\"} 1\nlat_count 1\nlat_sum 1\n"
		if w := serve(s, request(http.MethodPost, pushA, "token-a", base)); w.Code != http.StatusNoContent {
			t.Fatalf("base = %d %s", w.Code, w.Body)
		}
		update := "# TYPE depth gauge\ndepth 2\n# TYPE lat summary\nlat_count 2\nlat_sum 2\n"
		if w := serve(s, request(http.MethodPost, pushA, "token-a", update)); w.Code != http.StatusNoContent {
			t.Fatalf("update = %d %s", w.Code, w.Body)
		}
	}
}

func TestReloadRejectsMetricCapBelowUsage(t *testing.T) {
	t.Parallel()
	cfg := wideConfig()
	s := New(cfg, slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", "# TYPE depth gauge\ndepth{k=\"1\"} 1\ndepth{k=\"2\"} 1\n")); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d %s", w.Code, w.Body)
	}
	err := s.Reload(withRule(wideConfig(), "a", "depth", metrics.Policy{MaxSeries: 1}))
	if store.QuotaCodeOf(err) != store.MetricSeriesLimit || !strings.Contains(err.Error(), `group "a" metric "depth" would hold 2 series, above its max_series of 1`) {
		t.Fatalf("reload = %v", err)
	}
	if errors.Is(err, ErrRestartRequired) {
		t.Fatal("a quota rejection is reported as needing a restart")
	}
	// The old configuration still accepts a third series.
	if w := serve(s, request(http.MethodPost, pushA, "token-a", "# TYPE depth gauge\ndepth{k=\"3\"} 1\n")); w.Code != http.StatusNoContent {
		t.Fatalf("push after rejected reload = %d", w.Code)
	}
	if err := s.Reload(withRule(wideConfig(), "a", "depth", metrics.Policy{MaxSeries: 3})); err != nil {
		t.Fatalf("cap at usage = %v", err)
	}
	other := wideConfig()
	other.Server.RequestTimeout = time.Hour
	if err := s.Reload(other); !errors.Is(err, ErrRestartRequired) {
		t.Fatalf("startup setting change = %v", err)
	}
	other = wideConfig()
	other.Storage = config.Storage{SnapshotPath: "/data/state", SnapshotInterval: time.Minute}
	if err := s.Reload(other); !errors.Is(err, ErrRestartRequired) {
		t.Fatalf("storage change = %v", err)
	}
}

func TestPushTimeSeriesCap(t *testing.T) {
	t.Parallel()
	cfg := withRule(wideConfig(), "a", pushTimeMetric, metrics.Policy{MaxSeries: 1, DropLabels: []string{"instance"}})
	s := New(cfg, slog.New(slog.DiscardHandler))
	pg := func(method, path, body string) *http.Request {
		r := request(http.MethodPost, path, "token-a", body)
		r.Method = method
		return r
	}
	body := "# TYPE jobs_total counter\njobs_total 1\n"
	for _, method := range []string{http.MethodPut, http.MethodPost} {
		if w := serve(s, pg(method, "/pushgateway/a/metrics/job/A", body)); w.Code != http.StatusOK {
			t.Fatalf("%s job A = %d %s", method, w.Code, w.Body)
		}
	}
	// instance is dropped from push_time_seconds, so this is still A's series.
	if w := serve(s, pg(http.MethodPut, "/pushgateway/a/metrics/job/A/instance/i2", body)); w.Code != http.StatusOK {
		t.Fatalf("job A on another instance = %d %s", w.Code, w.Body)
	}
	w := serve(s, pg(http.MethodPut, "/pushgateway/a/metrics/job/B", body))
	if w.Code != http.StatusTooManyRequests || w.Header().Get(errorCodeHeader) != string(store.MetricSeriesLimit) {
		t.Fatalf("job B = %d %q %s", w.Code, w.Header().Get(errorCodeHeader), w.Body)
	}
	scrape := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String()
	if strings.Contains(scrape, `job="B"`) {
		t.Fatalf("rejected job left metrics:\n%s", scrape)
	}
	del := request(http.MethodDelete, "/pushgateway/a/metrics/job/A", "token-a", "")
	if w := serve(s, del); w.Code != http.StatusAccepted {
		t.Fatalf("delete A = %d", w.Code)
	}
	if w := serve(s, pg(http.MethodPut, "/pushgateway/a/metrics/job/B", body)); w.Code != http.StatusOK {
		t.Fatalf("job B after deleting A = %d %s", w.Code, w.Body)
	}
}

func TestErrorCodesAndQuotaRejections(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.IdempotencyTTL = time.Minute
	cfg.Server.MaxIdempotencyKeys = 1
	b := cfg.Groups["b"]
	b.Rate = config.Rate{PerSecond: 1, Burst: 1}
	b.Policies.Default.Counter = metrics.Delta
	cfg.Groups["b"] = b
	s := New(cfg, slog.New(slog.DiscardHandler))
	keyed := func(path, token, key, body string) *http.Request {
		r := request(http.MethodPost, path, token, body)
		r.Header.Set("Idempotency-Key", key)
		return r
	}
	for _, tt := range []struct {
		name   string
		r      *http.Request
		status int
		code   string
	}{
		{"accepted", keyed(pushA, "token-a", "k1", gauge), http.StatusNoContent, ""},
		{"group series", request(http.MethodPost, pushA, "token-a", "# TYPE other gauge\nother 1\n"), http.StatusTooManyRequests, "group_series_limit"},
		{"invalid", request(http.MethodPost, pushA, "token-a", "nonsense"), http.StatusBadRequest, ""},
		{"unauthorized", request(http.MethodPost, pushA, "token-b", gauge), http.StatusUnauthorized, ""},
		{"key conflict", keyed(pushA, "token-a", "k1", "# TYPE depth gauge\ndepth 3\n"), http.StatusConflict, ""},
		{"keys full", keyed(pushB, "token-b", "k2", gauge), http.StatusTooManyRequests, "idempotency_keys_limit"},
		{"rate limit", request(http.MethodPost, pushB, "token-b", gauge), http.StatusTooManyRequests, "rate_limit"},
	} {
		w := serve(s, tt.r)
		if w.Code != tt.status || w.Header().Get(errorCodeHeader) != tt.code {
			t.Errorf("%s = %d %q %q", tt.name, w.Code, w.Header().Get(errorCodeHeader), w.Body)
		}
		if tt.name == "keys full" && strings.Contains(w.Body.String(), "4096") {
			t.Errorf("global quota message shows usage: %q", w.Body)
		}
	}
	body := serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
	for _, want := range []string{
		`accugate_quota_rejections_total{group="a",reason="group_series_limit"} 1`,
		`accugate_quota_rejections_total{group="b",reason="idempotency_keys_limit"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(body, `reason="rate_limit"`) {
		t.Error("a rate limit counted as a quota rejection")
	}
}

func TestStatusUsageAndSorting(t *testing.T) {
	t.Parallel()
	cfg := withRule(wideConfig(), "a", "big", metrics.Policy{MaxSeries: 5, TTL: time.Hour})
	s := New(cfg, slog.New(slog.DiscardHandler))
	body := "# TYPE big gauge\nbig{k=\"1\"} 1\nbig{k=\"2\"} 1\nbig{k=\"3\"} 1\n# TYPE small gauge\nsmall 1\n# TYPE mid gauge\nmid{k=\"1\"} 1\nmid{k=\"2\"} 1\n"
	if w := serve(s, request(http.MethodPost, pushA, "token-a", body)); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d %s", w.Code, w.Body)
	}
	get := func(query string) (groupStatus, int) {
		w := serve(s, request(http.MethodGet, "/api/v1/groups/a"+query, "read-token", ""))
		var out groupStatus
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return out, w.Code
	}
	all, _ := get("")
	if len(all.Metrics) != 3 || all.Metrics[0].Name != "big" || all.Metrics[0].MaxSeries != 5 || all.Metrics[0].TTL != "1h0m0s" ||
		all.Metrics[2].MaxSeries != 0 || all.Utilization != float64(6)/16 {
		t.Fatalf("status = %+v", all)
	}
	var bytes int64
	for _, m := range all.Metrics {
		bytes += m.Bytes
	}
	if bytes != all.Bytes {
		t.Fatalf("metric bytes %d, group bytes %d", bytes, all.Bytes)
	}
	top, _ := get("?sort=series&limit=2")
	if len(top.Metrics) != 2 || top.Metrics[0].Name != "big" || top.Metrics[1].Name != "mid" || top.Series != all.Series {
		t.Fatalf("top = %+v", top)
	}
	if over, _ := get("?sort=bytes&limit=10"); len(over.Metrics) != 3 {
		t.Fatalf("limit above count = %+v", over)
	}
	for _, q := range []string{"?limit=0", "?limit=-1", "?limit=x", "?sort=size", "?sort=series&sort=bytes"} {
		if _, code := get(q); code != http.StatusBadRequest {
			t.Errorf("%s = %d", q, code)
		}
	}
}

func TestValidateEndpoint(t *testing.T) {
	t.Parallel()
	cfg := wideConfig()
	b := cfg.Groups["b"]
	b.Limits.MaxSeries = 4
	cfg.Groups["b"] = b
	s := New(cfg, slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
		t.Fatal(w.Code)
	}
	before := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String()
	statusBefore := serve(s, request(http.MethodGet, "/api/v1/groups/a", "read-token", "")).Body.String()
	body := "# TYPE depth gauge\ndepth 5\n# TYPE jobs_total counter\njobs_total{k=\"1\"} 1\njobs_total{k=\"2\"} 1\n"
	w := serve(s, request(http.MethodPost, "/api/v1/groups/a/validate", "token-a", body))
	var got validation
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != http.StatusOK {
		t.Fatalf("validate = %d %s", w.Code, w.Body)
	}
	if !got.Valid || got.Samples != 3 || got.NewSeries != 2 || got.UpdatedSeries != 1 || got.SeriesDelta != 2 || got.EstimatedAddedBytes <= 0 || got.Warnings == nil {
		t.Fatalf("forecast = %+v", got)
	}
	if after := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String(); after != before {
		t.Fatalf("validation changed the scrape: %q", after)
	}
	if after := serve(s, request(http.MethodGet, "/api/v1/groups/a", "read-token", "")).Body.String(); after != statusBefore {
		t.Fatalf("validation changed the status: %s", after)
	}
	// The real push agrees.
	statusOf := func() groupStatus {
		var out groupStatus
		_ = json.Unmarshal(serve(s, request(http.MethodGet, "/api/v1/groups/a", "read-token", "")).Body.Bytes(), &out)
		return out
	}
	old := statusOf()
	if w := serve(s, request(http.MethodPost, pushA, "token-a", body)); w.Code != http.StatusNoContent {
		t.Fatal(w.Code)
	}
	if now := statusOf(); now.Series-old.Series != got.SeriesDelta || now.Bytes-old.Bytes != got.EstimatedAddedBytes {
		t.Fatalf("push changed %d series and %d bytes, forecast %+v", now.Series-old.Series, now.Bytes-old.Bytes, got)
	}

	keyed := request(http.MethodPost, "/api/v1/groups/a/validate", "token-a", body)
	keyed.Header.Set("Idempotency-Key", "k")
	for _, tt := range []struct {
		r      *http.Request
		status int
		code   string
	}{
		{keyed, http.StatusBadRequest, ""},
		{request(http.MethodPost, "/api/v1/groups/a/validate", "token-b", body), http.StatusUnauthorized, ""},
		{request(http.MethodPost, "/api/v1/groups/a/validate", "token-a", "# TYPE depth counter\ndepth 1\n"), http.StatusBadRequest, ""},
		{request(http.MethodPost, "/api/v1/groups/b/validate", "token-b", "# TYPE h gauge\nh{a=\"1\"} 1\nh{a=\"2\"} 1\nh{a=\"3\"} 1\nh{a=\"4\"} 1\nh{a=\"5\"} 1\n"), http.StatusTooManyRequests, "group_series_limit"},
	} {
		if w := serve(s, tt.r); w.Code != tt.status || w.Header().Get(errorCodeHeader) != tt.code {
			t.Errorf("%s = %d %q %s", tt.r.URL.Path, w.Code, w.Header().Get(errorCodeHeader), w.Body)
		}
	}
	metricsBody := serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
	for _, want := range []string{
		`accugate_validate_requests_total{group="a",result="valid"} 1`,
		`accugate_push_requests_total{group="a",result="accepted"} 2`,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(metricsBody, "accugate_quota_rejections_total{") {
		t.Error("a dry run counted a quota rejection")
	}
}

func TestJobFreshnessMetrics(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := wideConfig()
		a := cfg.Groups["a"]
		a.Freshness = map[string]config.Freshness{
			"daily": {ExpectedInterval: time.Hour, GracePeriod: time.Minute},
			"sync":  {ExpectedInterval: time.Hour},
		}
		cfg.Groups["a"] = a
		s := New(cfg, slog.New(slog.DiscardHandler))
		pg := func(job string) int {
			r := request(http.MethodPost, "/pushgateway/a/metrics/job/"+job+"/shard/1", "token-a", "# TYPE jobs_total counter\njobs_total 1\n")
			return serve(s, r).Code
		}
		if pg("sync") != http.StatusOK || pg("unlisted") != http.StatusOK {
			t.Fatal("push failed")
		}
		time.Sleep(time.Hour + time.Second)
		if pg("sync") != http.StatusOK {
			t.Fatal("push failed")
		}
		body := serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
		for _, want := range []string{
			`accugate_job_stale{group="a",job_name="daily"} 0`, // within grace
			`accugate_job_stale{group="a",job_name="sync"} 0`,
			`accugate_job_expected_interval_seconds{group="a",job_name="daily"} 3600`,
			`accugate_job_last_push_timestamp_seconds{group="a",job_name="sync"}`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("missing %q", want)
			}
		}
		if strings.Contains(body, `job_name="unlisted"`) || strings.Contains(body, `accugate_job_last_push_timestamp_seconds{group="a",job_name="daily"}`) {
			t.Error("unlisted or never-pushed job has a timestamp")
		}
		time.Sleep(2 * time.Minute)
		body = serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
		if !strings.Contains(body, `accugate_job_stale{group="a",job_name="daily"} 1`) {
			t.Error("daily is not stale after its grace period")
		}
		// Removing the job from the configuration removes its metrics.
		next := wideConfig()
		a = next.Groups["a"]
		a.Freshness = map[string]config.Freshness{"sync": {ExpectedInterval: time.Hour}}
		next.Groups["a"] = a
		if err := s.Reload(next); err != nil {
			t.Fatal(err)
		}
		body = serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
		if strings.Contains(body, `job_name="daily"`) || !strings.Contains(body, `job_name="sync"`) {
			t.Error("reload did not drop daily or kept sync")
		}
	})
}

func TestReloadTelemetry(t *testing.T) {
	t.Parallel()
	s := testServer()
	s.ObserveReload(errors.New("broken"))
	body := serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
	for _, want := range []string{
		"accugate_config_last_reload_successful 0", `accugate_config_reloads_total{result="failed"} 1`,
		`accugate_config_reloads_total{result="success"} 0`, "accugate_config_last_reload_success_timestamp_seconds ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	s.ObserveReload(nil)
	body = serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
	if !strings.Contains(body, "accugate_config_last_reload_successful 1") {
		t.Error("recovery did not set the gauge")
	}
}

func TestRelabelReloadConflict(t *testing.T) {
	t.Parallel()
	rule, err := metrics.CompileRelabel(metrics.RelabelRule{Action: metrics.RelabelLabelDrop, Regex: "pod"}, testConfig().ParserLimits)
	if err != nil {
		t.Fatal(err)
	}
	withRelabel := func(rules ...metrics.RelabelRule) config.Config {
		cfg := wideConfig()
		a := cfg.Groups["a"]
		a.Policies.Relabel = rules
		cfg.Groups["a"] = a
		return cfg
	}
	s := New(withRelabel(rule), slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", "# TYPE depth gauge\ndepth{pod=\"x\"} 1\n")); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d %s", w.Code, w.Body)
	}
	if body := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String(); body != "# TYPE depth gauge\ndepth 1\n" {
		t.Fatalf("scrape = %q", body)
	}
	if err := s.Reload(withRelabel()); !errors.Is(err, store.ErrConflict) || !strings.Contains(err.Error(), "relabel") {
		t.Fatalf("removing relabel rules with live data = %v", err)
	}
	if err := s.Reload(withRelabel(rule)); err != nil {
		t.Fatalf("unchanged rules = %v", err)
	}
}

func TestOTLPRoute(t *testing.T) {
	t.Parallel()
	cfg := wideConfig()
	a := cfg.Groups["a"]
	a.Policies.Default.Counter = metrics.Cumulative
	cfg.Groups["a"] = a
	body := otlpGauge(t)
	otlp := func(s *Server, contentType string) *httptest.ResponseRecorder {
		r := request(http.MethodPost, "/otlp/a/v1/metrics", "token-a", string(body))
		r.Header.Set("Content-Type", contentType)
		return serve(s, r)
	}
	if w := otlp(New(cfg, slog.New(slog.DiscardHandler)), otlpContentType); w.Code != http.StatusNotFound {
		t.Fatalf("disabled route = %d", w.Code)
	}
	cfg.Server.OTLPEnabled = true
	s := New(cfg, slog.New(slog.DiscardHandler))
	if w := otlp(s, "application/json"); w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("JSON = %d", w.Code)
	}
	w := otlp(s, otlpContentType)
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != otlpContentType || w.Body.Len() != 0 {
		t.Fatalf("export = %d %q %q", w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	if scrape := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String(); !strings.Contains(scrape, `queue_depth{job="api"} 4`) {
		t.Fatalf("scrape = %q", scrape)
	}
	if w := serve(s, request(http.MethodPost, "/otlp/a/v1/metrics", "token-b", "")); w.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token = %d", w.Code)
	}
}

func TestSnapshotHoldsNoCredentials(t *testing.T) {
	t.Parallel()
	s := New(testConfig(), slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", "# TYPE depth gauge\ndepth 2\n")); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d %s", w.Code, w.Body)
	}
	path := filepath.Join(t.TempDir(), "state.snapshot")
	if err := s.SaveSnapshot(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"token-a", "token-b", "read-token"} {
		sum := sha256.Sum256([]byte(secret))
		if bytes.Contains(data, []byte(secret)) || bytes.Contains(data, sum[:]) {
			t.Fatalf("the snapshot holds %q", secret)
		}
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, %v", info.Mode(), err)
	}

	restored := New(testConfig(), slog.New(slog.DiscardHandler))
	if n, err := restored.RestoreSnapshot(path); err != nil || n != 1 {
		t.Fatalf("restore = %d, %v", n, err)
	}
	if n, err := restored.RestoreSnapshot(filepath.Join(t.TempDir(), "missing")); err != nil || n != 0 {
		t.Fatalf("missing file = %d, %v", n, err)
	}
	// A policy that reads stored data differently refuses the snapshot.
	cfg := testConfig()
	a := cfg.Groups["a"]
	a.Policies.Default.DropLabels = []string{"pod"}
	cfg.Groups["a"] = a
	if _, err := New(cfg, slog.New(slog.DiscardHandler)).RestoreSnapshot(path); err == nil {
		t.Fatal("a snapshot taken under other drop_labels was restored")
	}
}

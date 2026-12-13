//go:build integration

package server

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

// TestPrometheusAfterRestore pushes through the native and OTLP routes with
// a retry key, a quota rejection and relabeling, restores the state into a
// new server from a snapshot, and reads it back through Prometheus.
func TestPrometheusAfterRestore(t *testing.T) {
	cfg := wideConfig()
	cfg.Server.IdempotencyTTL = 5 * time.Minute
	cfg.Server.MaxIdempotencyKeys = 16
	cfg.Server.OTLPEnabled = true
	rule, err := metrics.CompileRelabel(metrics.RelabelRule{Action: metrics.RelabelLabelDrop, Regex: "pod"}, cfg.ParserLimits)
	if err != nil {
		t.Fatal(err)
	}
	b := cfg.Groups["b"]
	b.Limits = store.Limits{MaxSeries: 4, MaxBytes: 1 << 14}
	b.Policies.Default.Counter = metrics.Delta
	b.Policies.Relabel = []metrics.RelabelRule{rule}
	cfg.Groups["b"] = b
	first := New(cfg, slog.New(slog.DiscardHandler))

	const pushB = "/api/v1/groups/b/push"
	jobs := "# TYPE jobs_total counter\njobs_total{pod=\"x\"} 5\n"
	for range 2 {
		r := request(http.MethodPost, pushB, "token-b", jobs)
		r.Header.Set("Idempotency-Key", "run-1")
		if w := serve(first, r); w.Code != http.StatusNoContent {
			t.Fatalf("keyed push = %d %s", w.Code, w.Body)
		}
	}
	wide := "# TYPE wide gauge\nwide{k=\"1\"} 1\nwide{k=\"2\"} 1\nwide{k=\"3\"} 1\nwide{k=\"4\"} 1\n"
	if w := serve(first, request(http.MethodPost, pushB, "token-b", wide)); w.Code != http.StatusTooManyRequests ||
		w.Header().Get(errorCodeHeader) != string(store.GroupSeriesLimit) {
		t.Fatalf("over-quota push = %d %q", w.Code, w.Header().Get(errorCodeHeader))
	}
	otlp := request(http.MethodPost, "/otlp/b/v1/metrics", "token-b", string(otlpGauge(t)))
	otlp.Header.Set("Content-Type", otlpContentType)
	if w := serve(first, otlp); w.Code != http.StatusOK {
		t.Fatalf("OTLP push = %d %s", w.Code, w.Body)
	}

	path := filepath.Join(t.TempDir(), "state.snapshot")
	if err := first.SaveSnapshot(path); err != nil {
		t.Fatal(err)
	}
	second := New(cfg, slog.New(slog.DiscardHandler))
	if n, err := second.RestoreSnapshot(path); err != nil || n != 2 {
		t.Fatalf("restore = %d, %v", n, err)
	}
	// The retry key survived: a replay adds nothing, another body conflicts.
	replay := request(http.MethodPost, pushB, "token-b", jobs)
	replay.Header.Set("Idempotency-Key", "run-1")
	if w := serve(second, replay); w.Code != http.StatusNoContent {
		t.Fatalf("replay after restore = %d %s", w.Code, w.Body)
	}
	conflict := request(http.MethodPost, pushB, "token-b", "# TYPE jobs_total counter\njobs_total 1\n")
	conflict.Header.Set("Idempotency-Key", "run-1")
	if w := serve(second, conflict); w.Code != http.StatusConflict {
		t.Fatalf("changed body after restore = %d", w.Code)
	}
	var status struct {
		Series    int `json:"series"`
		MaxSeries int `json:"max_series"`
	}
	if w := serve(second, request(http.MethodGet, "/api/v1/groups/b", "read-token", "")); json.Unmarshal(w.Body.Bytes(), &status) != nil ||
		status.Series != 2 || status.MaxSeries != 4 {
		t.Fatalf("status = %s", w.Body)
	}

	fixture := httptest.NewServer(second)
	t.Cleanup(fixture.Close)
	ctx, client, endpoint := startPrometheus(t, fmt.Sprintf(`global:
  scrape_interval: 1s
  scrape_timeout: 1s
scrape_configs:
  - job_name: b
    metrics_path: /metrics/b
    authorization:
      credentials: read-token
    static_configs:
      - targets: [%q]
        labels:
          accugate_group: b
`, fixture.Listener.Addr().String()))
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		total, totalErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`jobs_total{job="b"}`))
		depth, depthErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`queue_depth{exported_job="api"}`))
		series, seriesErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`count by (accugate_group) ({job="b", __name__!~"up|scrape_.*"})`))
		rejected, rejectedErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`wide`))
		if totalErr == nil && depthErr == nil && seriesErr == nil && rejectedErr == nil &&
			total["b"] == "5" && depth["b"] == "4" && series["b"] == "2" && len(rejected) == 0 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("Prometheus did not read the restored total once, the OTLP gauge and no rejected series")
}

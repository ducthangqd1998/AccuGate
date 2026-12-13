//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protodelim"
)

func TestPrometheusScrape(t *testing.T) {
	fixture := httptest.NewUnstartedServer(nil)
	cfg := testConfig()
	cfg.Server.DiscoveryAddress = fixture.Listener.Addr().String()
	cfg.Server.MaxRequestBytes = 4096
	cfg.GlobalLimits = store.Limits{MaxSeries: 20, MaxBytes: 8192}
	cfg.ParserLimits.MaxBuckets = 3
	cfg.ParserLimits.UTF8Names = true
	groupA := cfg.Groups["a"]
	groupA.Limits = cfg.GlobalLimits
	groupA.Policies.Rules = map[string]metrics.Policy{"h": {Histogram: metrics.Delta}, "nh": {Histogram: metrics.Delta}}
	cfg.Groups["a"] = groupA
	s := New(cfg, slog.New(slog.DiscardHandler))
	fixture.Config.Handler = s
	fixture.Start()
	t.Cleanup(fixture.Close)
	for _, push := range []struct{ path, token, value string }{
		{pushA, "token-a", "5"},
		{pushB, "token-b", "10"},
	} {
		w := serve(s, request(http.MethodPost, push.path, push.token, "# TYPE depth gauge\ndepth "+push.value+"\n"))
		if w.Code != http.StatusNoContent {
			t.Fatalf("push = %d %q", w.Code, w.Body.String())
		}
	}
	for range 2 {
		body := "# TYPE h histogram\nh_bucket{le=\"1\"} 1\nh_bucket{le=\"+Inf\"} 2\nh_sum 3\nh_count 2\n"
		if w := serve(s, request(http.MethodPost, pushA, "token-a", body)); w.Code != http.StatusNoContent {
			t.Fatalf("histogram push = %d %q", w.Code, w.Body.String())
		}
	}

	// A native histogram pushed twice as protobuf, and a gauge pushed through
	// the Pushgateway route with a grouping key.
	for range 2 {
		r := request(http.MethodPost, pushA, "token-a", "")
		r.Body = io.NopCloser(bytes.NewReader(nativeHistogramBody(t)))
		r.Header.Set("Content-Type", "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited")
		if w := serve(s, r); w.Code != http.StatusNoContent {
			t.Fatalf("native histogram push = %d %q", w.Code, w.Body.String())
		}
	}
	dotted := request(http.MethodPost, pushA, "token-a", "# TYPE \"app.queue.depth\" gauge\n{\"app.queue.depth\"} 9\n")
	if w := serve(s, dotted); w.Code != http.StatusNoContent {
		t.Fatalf("UTF-8 name push = %d %q", w.Code, w.Body.String())
	}
	pg := request(http.MethodPut, "/pushgateway/a/metrics/job/nightly", "token-a", "# TYPE pg_depth gauge\npg_depth 7\n")
	pg.Header.Set("Content-Type", metrics.ContentType)
	if w := serve(s, pg); w.Code != http.StatusOK {
		t.Fatalf("pushgateway push = %d %q", w.Code, w.Body.String())
	}

	promConfig := fmt.Sprintf(`global:
  scrape_interval: 1s
  scrape_timeout: 1s
scrape_configs:
  - job_name: a
    metrics_path: /metrics/a
    honor_labels: false
    authorization:
      credentials: read-token
    static_configs:
      - targets: [%q]
        labels:
          accugate_group: a
  - job_name: b
    metrics_path: /metrics/b
    honor_labels: false
    authorization:
      credentials: read-token
    static_configs:
      - targets: [%q]
        labels:
          accugate_group: b
  - job_name: native
    metrics_path: /metrics/a
    honor_labels: true
    scrape_native_histograms: true
    authorization:
      credentials: read-token
    static_configs:
      - targets: [%q]
        labels:
          accugate_group: a
  - job_name: discover
    honor_labels: false
    authorization:
      credentials: read-token
    http_sd_configs:
      - url: %q
        refresh_interval: 1s
        authorization:
          credentials: read-token
`, fixture.Listener.Addr().String(), fixture.Listener.Addr().String(), fixture.Listener.Addr().String(), fixture.URL+"/service-discovery")
	ctx, client, endpoint := startPrometheus(t, promConfig)
	deadline := time.Now().Add(12 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		static, staticErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`depth{job=~"a|b"}`))
		discovered, sdErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`depth{job="discover"}`))
		hist, histErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`h_count{job="discover"}`))
		// The native histogram is ingested as one native series: its count
		// is only available through histogram_count.
		native, nativeErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`histogram_count(nh{job="native"})`))
		grouped, groupedErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`pg_depth{job="nightly"}`))
		// Prometheus 3 asks for UTF-8 names, so the dotted name arrives intact.
		dottedValues, dottedErr := queryMetric(ctx, client, endpoint+url.QueryEscape(`{"app.queue.depth", job="a"}`))
		if staticErr == nil && sdErr == nil && histErr == nil && nativeErr == nil && groupedErr == nil && dottedErr == nil &&
			len(static) == 2 && static["a"] == "5" && static["b"] == "10" &&
			len(discovered) == 2 && discovered["a"] == "5" && discovered["b"] == "10" &&
			len(hist) == 1 && hist["a"] == "4" && native["a"] == "6" && grouped["a"] == "7" && dottedValues["a"] == "9" {
			return
		}
		last = fmt.Sprint(static, discovered, hist, native, grouped, dottedValues,
			errors.Join(staticErr, sdErr, histErr, nativeErr, groupedErr, dottedErr))
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("Prometheus did not return the static targets, discovered targets, merged histograms and grouped gauge; last results %s", last)
}

// startPrometheus runs Prometheus with promConfig until the test ends and
// returns a client and the URL prefix of its instant query API.
func startPrometheus(t *testing.T, promConfig string) (context.Context, *http.Client, string) {
	t.Helper()
	binary := os.Getenv("PROMETHEUS_BIN")
	if binary == "" {
		binary = "prometheus"
	}
	resolved, err := exec.LookPath(binary)
	if err != nil {
		t.Fatalf("set PROMETHEUS_BIN to a Prometheus binary: %v", err)
	}
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "prometheus.yaml")
	if err := os.WriteFile(cfgPath, []byte(promConfig), 0600); err != nil {
		t.Fatal(err)
	}
	promAddr := localAddress(t)
	logPath := filepath.Join(dir, "prometheus.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	})

	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, resolved, "--config.file="+cfgPath, "--storage.tsdb.path="+filepath.Join(dir, "data"),
		"--web.listen-address="+promAddr)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 3 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		// The expected result of stopping the fixture is cancellation.
		_ = cmd.Wait()
		if t.Failed() {
			body, err := os.ReadFile(logPath)
			if err == nil {
				t.Log(string(body))
			}
		}
	})

	client := &http.Client{Timeout: time.Second}
	t.Cleanup(client.CloseIdleConnections)
	endpoint := "http://" + promAddr + "/api/v1/query?query="
	return ctx, client, endpoint
}

// nativeHistogramBody encodes a native histogram with three observations.
func nativeHistogramBody(t *testing.T) []byte {
	t.Helper()
	name, kind := "nh", dto.MetricType_HISTOGRAM
	count, sum := uint64(3), 4.5
	schema, threshold, zero := int32(0), 1e-128, uint64(0)
	offset, length := int32(0), uint32(2)
	family := &dto.MetricFamily{Name: &name, Type: &kind, Metric: []*dto.Metric{{Histogram: &dto.Histogram{
		SampleCount: &count, SampleSum: &sum, Schema: &schema, ZeroThreshold: &threshold, ZeroCount: &zero,
		PositiveSpan: []*dto.BucketSpan{{Offset: &offset, Length: &length}}, PositiveDelta: []int64{1, 1},
	}}}}
	var buf bytes.Buffer
	if _, err := protodelim.MarshalTo(&buf, family); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func localAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func queryMetric(ctx context.Context, client *http.Client, endpoint string) (map[string]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.Join(fmt.Errorf("query returned %d", resp.StatusCode), resp.Body.Close())
	}
	var data struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Value  []json.RawMessage
			}
		}
	}
	decodeErr := json.NewDecoder(resp.Body).Decode(&data)
	if err := errors.Join(decodeErr, resp.Body.Close()); err != nil {
		return nil, err
	}
	values := make(map[string]string, len(data.Data.Result))
	for _, sample := range data.Data.Result {
		if len(sample.Value) != 2 {
			return nil, fmt.Errorf("unexpected Prometheus sample: %v", sample.Value)
		}
		var value string
		if err := json.Unmarshal(sample.Value[1], &value); err != nil {
			return nil, err
		}
		values[sample.Metric["accugate_group"]] = value
	}
	return values, nil
}

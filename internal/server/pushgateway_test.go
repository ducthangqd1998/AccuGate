package server

import (
	"crypto/sha256"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/push"
)

func pushgatewayConfig() config.Config {
	cfg := testConfig()
	cfg.Server.MaxRequestBytes = 4096
	cfg.Server.IdempotencyTTL = time.Minute
	cfg.Server.MaxIdempotencyKeys = 4
	cfg.Server.AdminEnabled = true
	cfg.Server.AdminToken = sha256.Sum256([]byte("admin-token"))
	cfg.GlobalLimits = store.Limits{MaxSeries: 32, MaxBytes: 1 << 16}
	a := cfg.Groups["a"]
	a.Limits = store.Limits{MaxSeries: 16, MaxBytes: 1 << 15}
	cfg.Groups["a"] = a
	return cfg
}

func TestPushgatewayGoClient(t *testing.T) {
	t.Parallel()
	s := New(pushgatewayConfig(), slog.New(slog.DiscardHandler))
	srv := httptest.NewServer(s)
	defer srv.Close()

	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "jobs_total", Help: "Jobs."})
	counter.Add(3)
	// The job contains "/" and the instance is empty, so the client encodes
	// both in base64.
	pusher := push.New(srv.URL+"/pushgateway/a", "batch/nightly").
		Grouping("instance", "").Grouping("shard", "1").
		BasicAuth("ignored", "token-a").Collector(counter)
	if err := pusher.Push(); err != nil {
		t.Fatalf("push: %v", err)
	}
	if err := pusher.Add(); err != nil {
		t.Fatalf("add: %v", err)
	}
	body := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String()
	for _, want := range []string{
		`jobs_total{job="batch/nightly",shard="1"} 6`,
		`push_time_seconds{job="batch/nightly",shard="1"} `,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("scrape lacks %q:\n%s", want, body)
		}
	}
	if err := push.New(srv.URL+"/pushgateway/a", "batch/nightly").BasicAuth("", "token-b").Collector(counter).Push(); err == nil {
		t.Fatal("push with another group's token succeeded")
	}
	if err := pusher.Delete(); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if body := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String(); body != "" {
		t.Fatalf("delete retained series:\n%s", body)
	}
}

func TestPushgatewayGroupingKey(t *testing.T) {
	t.Parallel()
	s := New(pushgatewayConfig(), slog.New(slog.DiscardHandler))
	put := func(path, token, body string) *httptest.ResponseRecorder {
		r := request(http.MethodPut, path, token, body)
		r.Header.Set("Content-Type", metrics.ContentType)
		return serve(s, r)
	}
	counter := "# TYPE jobs_total counter\njobs_total{job=\"pushed\",kind=\"x\"} 1\n"
	if w := put("/pushgateway/a/metrics/job/x%2Fy/zone/eu", "token-a", counter); w.Code != http.StatusOK {
		t.Fatalf("push = %d %q", w.Code, w.Body.String())
	}
	if w := put("/pushgateway/a/metrics/job/other", "token-a", counter); w.Code != http.StatusOK {
		t.Fatalf("push = %d %q", w.Code, w.Body.String())
	}
	body := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String()
	if !strings.Contains(body, `jobs_total{job="x/y",kind="x",zone="eu"} 1`) || strings.Contains(body, `job="pushed"`) {
		t.Fatalf("grouping labels must replace pushed labels:\n%s", body)
	}

	for name, path := range map[string]string{
		"missing job":    "/pushgateway/a/metrics/instance/x",
		"odd segments":   "/pushgateway/a/metrics/job/x/zone",
		"empty job":      "/pushgateway/a/metrics/job@base64/=",
		"bad base64":     "/pushgateway/a/metrics/job@base64/!!",
		"bad label name": "/pushgateway/a/metrics/job/x/9zone/eu",
		"duplicate":      "/pushgateway/a/metrics/job/x/job/y",
	} {
		if w := put(path, "token-a", counter); w.Code != http.StatusBadRequest {
			t.Errorf("%s: push = %d", name, w.Code)
		}
	}
	reserved := "# TYPE push_time_seconds gauge\npush_time_seconds 1\n"
	if w := put("/pushgateway/a/metrics/job/x", "token-a", reserved); w.Code != http.StatusBadRequest {
		t.Fatalf("reserved metric push = %d", w.Code)
	}

	// A retry key covers the grouping key, not only the body.
	keyed := func(path string) int {
		r := request(http.MethodPut, path, "token-a", counter)
		r.Header.Set("Content-Type", metrics.ContentType)
		r.Header.Set("Idempotency-Key", "run-1")
		return serve(s, r).Code
	}
	if code := keyed("/pushgateway/a/metrics/job/k1"); code != http.StatusOK {
		t.Fatalf("keyed push = %d", code)
	}
	if code := keyed("/pushgateway/a/metrics/job/k1"); code != http.StatusOK {
		t.Fatalf("replay = %d", code)
	}
	if code := keyed("/pushgateway/a/metrics/job/k2"); code != http.StatusConflict {
		t.Fatalf("same key for another grouping key = %d", code)
	}

	del := func(path, token string) int {
		return serve(s, request(http.MethodDelete, path, token, "")).Code
	}
	if code := del("/pushgateway/a/metrics/job/other", "token-b"); code != http.StatusUnauthorized {
		t.Fatalf("delete with another group's token = %d", code)
	}
	if code := del("/pushgateway/a/metrics/job/other", "admin-token"); code != http.StatusAccepted {
		t.Fatalf("admin delete = %d", code)
	}
	if code := del("/pushgateway/missing/metrics/job/other", "admin-token"); code != http.StatusUnauthorized {
		t.Fatalf("unknown group delete = %d", code)
	}
	body = serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String()
	if strings.Contains(body, `job="other"`) || !strings.Contains(body, `job="x/y"`) {
		t.Fatalf("delete must remove only the grouping key:\n%s", body)
	}
}

func TestDeleteMatchingSeries(t *testing.T) {
	t.Parallel()
	s := New(pushgatewayConfig(), slog.New(slog.DiscardHandler))
	body := "# TYPE depth gauge\ndepth{job=\"x\",shard=\"1\"} 1\ndepth{job=\"x\",shard=\"2\"} 2\ndepth{job=\"y\"} 3\n"
	if w := serve(s, request(http.MethodPost, pushA, "token-a", body)); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d %q", w.Code, w.Body.String())
	}
	for query, want := range map[string]int{
		"":                 http.StatusBadRequest,
		"?job=x&job=y":     http.StatusBadRequest,
		"?9job=x":          http.StatusBadRequest,
		"?job=x&shard=%ZZ": http.StatusBadRequest,
	} {
		if w := serve(s, request(http.MethodDelete, "/api/v1/groups/a/series"+query, "token-a", "")); w.Code != want {
			t.Errorf("delete %q = %d, want %d", query, w.Code, want)
		}
	}
	if w := serve(s, request(http.MethodDelete, "/api/v1/groups/a/series?job=x", "token-b", "")); w.Code != http.StatusUnauthorized {
		t.Fatalf("delete with another group's token = %d", w.Code)
	}
	w := serve(s, request(http.MethodDelete, "/api/v1/groups/a/series?job=x&shard=1", "token-a", ""))
	if w.Code != http.StatusOK || w.Body.String() != "{\"deleted\":1}\n" {
		t.Fatalf("delete = %d %q", w.Code, w.Body.String())
	}
	w = serve(s, request(http.MethodDelete, "/api/v1/groups/a/series?shard=", "admin-token", ""))
	if w.Code != http.StatusOK || w.Body.String() != "{\"deleted\":1}\n" {
		t.Fatalf("delete series without shard = %d %q", w.Code, w.Body.String())
	}
	scrape := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String()
	if !strings.Contains(scrape, `depth{job="x",shard="2"} 2`) || strings.Contains(scrape, `job="y"`) {
		t.Fatalf("remaining series:\n%s", scrape)
	}
}

package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func TestP1IdempotencyAndReset(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.IdempotencyTTL = time.Minute
	cfg.Server.MaxIdempotencyKeys = 2
	cfg.Server.AdminTokens = config.Tokens{sha256.Sum256([]byte("reset-token"))}
	s := New(cfg, slog.New(slog.DiscardHandler))
	body := "# TYPE jobs_total counter\njobs_total 5\n"
	push := func(text string) int {
		r := request(http.MethodPost, pushA, "token-a", text)
		r.Header.Set("Idempotency-Key", "execution-1")
		return serve(s, r).Code
	}
	for _, input := range []string{body, body} {
		if status := push(input); status != http.StatusNoContent {
			t.Fatalf("push or replay = %d", status)
		}
	}
	if status := push("invalid replacement payload"); status != http.StatusConflict {
		t.Fatalf("key conflict status = %d", status)
	}
	path := "/api/v1/admin/groups/a/reset"
	if w := serve(s, request(http.MethodPost, path, "read-token", "")); w.Code != http.StatusUnauthorized {
		t.Fatalf("scraper reset status = %d", w.Code)
	}
	if w := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")); !strings.Contains(w.Body.String(), "jobs_total 5\n") {
		t.Fatalf("replay changed value: %q", w.Body.String())
	}
	if w := serve(s, request(http.MethodPost, path, "reset-token", "")); w.Code != http.StatusNoContent {
		t.Fatalf("admin reset = %d %q", w.Code, w.Body.String())
	}
	if w := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")); w.Body.Len() != 0 {
		t.Fatalf("reset retained state: %q", w.Body.String())
	}
	if status := push(body); status != http.StatusNoContent || s.store.ActiveSeries() != 1 {
		t.Fatalf("push after reset = %d, active %d", status, s.store.ActiveSeries())
	}
}

func TestDiscoveryAndReload(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.DiscoveryAddress = "accugate.internal:9091"
	s := New(cfg, slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
		t.Fatalf("initial push = %d", w.Code)
	}
	next := testConfig()
	next.Server.DiscoveryAddress = cfg.Server.DiscoveryAddress
	group := next.Groups["a"]
	group.Policies.Rules = map[string]metrics.Policy{"other": {Gauge: metrics.Max}}
	group.PushTokens = config.Tokens{sha256.Sum256([]byte("new-a-token"))}
	next.Groups["a"] = group
	delete(next.Groups, "b")
	if w := serve(s, request(http.MethodPost, pushB, "token-b", gauge)); w.Code != http.StatusNoContent {
		t.Fatalf("group b push = %d", w.Code)
	}
	if err := s.store.Reset("b"); err != nil {
		t.Fatal(err)
	}
	if err := s.Reload(next); err != nil {
		t.Fatal(err)
	}
	metricsBody := serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
	if strings.Contains(metricsBody, `group="b"`) || !strings.Contains(metricsBody, `accugate_group_series{group="a"} 1`) {
		t.Fatalf("removed group still reported:\n%s", metricsBody)
	}
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusUnauthorized {
		t.Fatalf("old credential status = %d", w.Code)
	}
	if w := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")); w.Body.String() != gauge {
		t.Fatalf("compatible reload changed data: %q", w.Body.String())
	}
	w := serve(s, request(http.MethodGet, "/service-discovery", "read-token", ""))
	var targets []struct {
		Targets []string          `json:"targets"`
		Labels  map[string]string `json:"labels"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &targets); err != nil || w.Code != http.StatusOK || len(targets) != 1 {
		t.Fatalf("discovery = %d %s, error %v", w.Code, w.Body.String(), err)
	}
	if strings.Join(targets[0].Targets, ",") != cfg.Server.DiscoveryAddress ||
		targets[0].Labels["__metrics_path__"] != "/metrics/a" || targets[0].Labels["accugate_group"] != "a" {
		t.Fatalf("discovery targets = %+v", targets)
	}
	bad := testConfig()
	group = bad.Groups["a"]
	group.Policies.Default.Gauge = metrics.Sum
	bad.Groups["a"] = group
	if err := s.Reload(bad); err == nil {
		t.Fatal("reload reinterpreted a live gauge")
	}
	if w := serve(s, request(http.MethodPost, pushA, "new-a-token", gauge)); w.Code != http.StatusNoContent {
		t.Fatalf("failed reload changed active credentials: %d", w.Code)
	}
}

func TestReloadRejectsInFlightPushFromOldConfig(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testServer()
		r := request(http.MethodPost, pushA, "token-a", "")
		body, pipe := io.Pipe()
		r.Body, r.ContentLength = body, -1
		done := make(chan int, 1)
		go func() {
			done <- serve(s, r).Code
		}()
		synctest.Wait()
		next := testConfig()
		updated := next.Groups["a"]
		updated.PushTokens = config.Tokens{sha256.Sum256([]byte("rotated-token"))}
		next.Groups["a"] = updated
		if err := s.Reload(next); err != nil {
			_ = pipe.Close()
			t.Fatal(err)
		}
		if _, err := io.WriteString(pipe, gauge); err != nil {
			t.Error(err)
		}
		if err := pipe.Close(); err != nil {
			t.Error(err)
		}
		status := <-done
		if status != http.StatusServiceUnavailable || s.store.ActiveSeries() != 0 {
			t.Fatalf("old request = %d, active %d", status, s.store.ActiveSeries())
		}
	})
}

func TestGroupRateAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		group := cfg.Groups["a"]
		group.Rate = config.Rate{PerSecond: 1, Burst: 1}
		group.Policies.Default.TTL = time.Second
		cfg.Groups["a"] = group
		s := New(cfg, slog.New(slog.DiscardHandler))
		malformed := request(http.MethodPost, pushA, "token-a", gauge)
		malformed.Header.Set("Content-Type", "application/json")
		if w := serve(s, malformed); w.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("malformed push = %d", w.Code)
		}
		for _, want := range []int{http.StatusNoContent, http.StatusTooManyRequests} {
			if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != want {
				t.Fatalf("received %d, want %d", w.Code, want)
			}
		}
		if w := serve(s, request(http.MethodPost, pushB, "token-b", gauge)); w.Code != http.StatusNoContent {
			t.Fatalf("rate limit spilled across groups: %d", w.Code)
		}
		time.Sleep(time.Second)
		s.Expire(time.Now())
		if s.store.ActiveSeries() != 1 {
			t.Fatalf("expected only the nonexpiring group, got %d series", s.store.ActiveSeries())
		}
		if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
			t.Fatalf("rate limit did not refill: %d", w.Code)
		}
	})
}

func TestCanceledPushIsAnsweredExplicitly(t *testing.T) {
	t.Parallel()
	s := testServer()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := serve(s, request(http.MethodPost, pushA, "token-a", gauge).WithContext(ctx))
	if w.Code != http.StatusServiceUnavailable || s.store.ActiveSeries() != 0 {
		t.Fatalf("canceled push = %d, active %d", w.Code, s.store.ActiveSeries())
	}
}

func TestLastPushTimestamp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig()
		cfg.Server.IdempotencyTTL = time.Minute
		cfg.Server.MaxIdempotencyKeys = 4
		s := New(cfg, slog.New(slog.DiscardHandler))
		selfMetrics := func() string {
			return serve(s, request(http.MethodGet, "/metrics", "read-token", "")).Body.String()
		}
		if body := selfMetrics(); strings.Contains(body, "accugate_group_last_push_timestamp_seconds") {
			t.Fatal("timestamp reported before any push")
		}
		pushed := time.Now()
		push := func() int {
			r := request(http.MethodPost, pushA, "token-a", gauge)
			r.Header.Set("Idempotency-Key", "run-1")
			return serve(s, r).Code
		}
		if code := push(); code != http.StatusNoContent {
			t.Fatalf("push = %d", code)
		}
		want := fmt.Sprintf(`accugate_group_last_push_timestamp_seconds{group="a"} %g`, float64(pushed.UnixNano())/1e9)
		time.Sleep(time.Minute / 2)
		if code := push(); code != http.StatusNoContent {
			t.Fatalf("replay = %d", code)
		}
		if body := selfMetrics(); !strings.Contains(body, want) || strings.Contains(body, `last_push_timestamp_seconds{group="b"}`) {
			t.Fatalf("missing %q or replay updated the time:\n%s", want, body)
		}
	})
}

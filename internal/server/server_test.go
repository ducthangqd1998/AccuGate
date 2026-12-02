package server

import (
	"crypto/sha256"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

const (
	pushA = "/api/v1/groups/a/push"
	pushB = "/api/v1/groups/b/push"
	gauge = "# TYPE depth gauge\ndepth 2\n"
)

func testServer() *Server {
	return New(testConfig(), slog.New(slog.DiscardHandler))
}

func testConfig() config.Config {
	groupLimit := store.Limits{MaxSeries: 1, MaxBytes: 1024}
	return config.Config{
		Server: config.Server{
			ScrapeToken: sha256.Sum256([]byte("read-token")), MaxRequestBytes: 128,
			MaxConcurrentPushes: 1, MaxConcurrentScrapes: 1, RequestTimeout: time.Second,
		},
		GlobalLimits: store.Limits{MaxSeries: 2, MaxBytes: 2048},
		ParserLimits: metrics.Limits{MaxSamples: 8, MaxLabelsPerSeries: 4, MaxLabelValueBytes: 64, MaxNameBytes: 64, MaxHelpBytes: 64},
		Groups: map[string]config.Group{
			"a": {PushToken: sha256.Sum256([]byte("token-a")), Limits: groupLimit,
				Policies: metrics.Policies{Default: metrics.Policy{CounterDelta: true}}},
			"b": {PushToken: sha256.Sum256([]byte("token-b")), Limits: groupLimit},
		},
	}
}

func request(method, path, token, body string) *http.Request {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if method == http.MethodPost {
		r.Header.Set("Content-Type", metrics.ContentType)
	}
	return r
}

func serve(s *Server, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestPushScrapeAndRestart(t *testing.T) {
	t.Parallel()
	s := testServer()
	for _, body := range []string{"5", "10", "15"} {
		w := serve(s, request(http.MethodPost, pushA, "token-a", "# TYPE jobs_total counter\njobs_total "+body+"\n"))
		if w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Fatalf("push = %d %q", w.Code, w.Body.String())
		}
	}
	w := serve(s, request(http.MethodGet, "/metrics/a", "read-token", ""))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "jobs_total 30\n") || w.Header().Get("Content-Type") != metrics.ContentType {
		t.Fatalf("scrape = %d %q, headers %v", w.Code, w.Body.String(), w.Header())
	}
	w = serve(s, request(http.MethodGet, "/metrics", "read-token", ""))
	for _, line := range []string{`accugate_push_requests_total{result="accepted"} 3`, "accugate_active_series 1"} {
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), line) {
			t.Fatalf("missing self metric %q (status %d)", line, w.Code)
		}
	}
	restarted := testServer()
	w = serve(restarted, request(http.MethodGet, "/metrics/a", "read-token", ""))
	if w.Code != http.StatusOK || w.Body.Len() != 0 {
		t.Fatalf("restart scrape = %d %q", w.Code, w.Body.String())
	}
	restarted.BeginShutdown()
	if w := serve(restarted, request(http.MethodGet, "/readyz", "", "")); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("shutdown readiness = %d", w.Code)
	}
	if w := serve(restarted, request(http.MethodGet, "/healthz", "", "")); w.Code != http.StatusOK {
		t.Fatalf("shutdown liveness = %d", w.Code)
	}
}

func TestRejectionsLeaveStateUnchanged(t *testing.T) {
	t.Parallel()
	s := testServer()
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
		t.Fatalf("initial push = %d %q", w.Code, w.Body.String())
	}
	wrongMedia := request(http.MethodPost, pushA, "token-a", gauge)
	wrongMedia.Header.Set("Content-Type", "text/plain; version=1.0.0")
	gzip := request(http.MethodPost, pushA, "token-a", gauge)
	gzip.Header.Set("Content-Encoding", "gzip")
	unknownLength := request(http.MethodPost, pushA, "token-a", strings.Repeat("x", 129))
	unknownLength.ContentLength = -1

	for _, tt := range []struct {
		name string
		req  *http.Request
		code int
	}{
		{"group token mismatch", request(http.MethodPost, pushB, "token-a", gauge), http.StatusUnauthorized},
		{"read token cannot write", request(http.MethodPost, pushA, "read-token", gauge), http.StatusUnauthorized},
		{"push token cannot read", request(http.MethodGet, "/metrics/a", "token-a", ""), http.StatusUnauthorized},
		{"missing read token", request(http.MethodGet, "/metrics", "", ""), http.StatusUnauthorized},
		{"unknown group", request(http.MethodPost, "/api/v1/groups/nope/push", "token-a", gauge), http.StatusNotFound},
		{"unsupported content type", wrongMedia, http.StatusUnsupportedMediaType},
		{"unsupported encoding", gzip, http.StatusUnsupportedMediaType},
		{"known oversized body", request(http.MethodPost, pushA, "token-a", strings.Repeat("x", 129)), http.StatusRequestEntityTooLarge},
		{"streamed oversized body", unknownLength, http.StatusRequestEntityTooLarge},
		{"invalid counter mode", request(http.MethodPost, pushB, "token-b", "# TYPE clicks_total counter\nclicks_total 1\n"), http.StatusBadRequest},
		{"invalid trailing sample", request(http.MethodPost, pushA, "token-a", "# TYPE depth gauge\ndepth 5\nbroken\n"), http.StatusBadRequest},
		{"new series exceeds quota", request(http.MethodPost, pushA, "token-a", "# TYPE other gauge\nother 1\n"), http.StatusTooManyRequests},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := serve(s, tt.req)
			if w.Code != tt.code {
				t.Fatalf("got %d, want %d; body %q", w.Code, tt.code, w.Body.String())
			}
		})
	}
	if w := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")); w.Body.String() != gauge {
		t.Fatalf("rejected request changed group a to %q", w.Body.String())
	}
	if w := serve(s, request(http.MethodGet, "/metrics/b", "read-token", "")); w.Body.Len() != 0 {
		t.Fatalf("rejected request changed group b to %q", w.Body.String())
	}
}

type slowWriter struct {
	http.ResponseWriter
	started chan struct{}
	release chan struct{}
}

func (w slowWriter) Write(p []byte) (int, error) {
	close(w.started)
	<-w.release
	return w.ResponseWriter.Write(p)
}

func TestSharedScrapeAdmissionAndSlowScrape(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testServer()
		if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
			t.Fatalf("initial push = %d", w.Code)
		}
		recorder := httptest.NewRecorder()
		w := slowWriter{ResponseWriter: recorder, started: make(chan struct{}), release: make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.ServeHTTP(w, request(http.MethodGet, "/metrics/a", "read-token", ""))
		}()
		defer func() { close(w.release); <-done }()
		<-w.started
		if w := serve(s, request(http.MethodGet, "/metrics/b", "read-token", "")); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("second group scrape = %d", w.Code)
		}
		if w := serve(s, request(http.MethodPost, pushA, "token-a", "# TYPE depth gauge\ndepth 3\n")); w.Code != http.StatusNoContent {
			t.Fatalf("push while scraping = %d", w.Code)
		}
	})
}

func TestPushAdmissionPrecedesCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testServer()
		r := request(http.MethodPost, pushA, "token-a", "")
		pipe, writer := io.Pipe()
		r.Body, r.ContentLength = pipe, -1
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- serve(s, r) }()
		synctest.Wait()
		w := serve(s, request(http.MethodPost, pushB, "token-b", gauge))
		if w.Code != http.StatusServiceUnavailable || s.store.ActiveSeries() != 0 {
			t.Errorf("overload status = %d, active series = %d", w.Code, s.store.ActiveSeries())
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		if w := <-done; w.Code != http.StatusBadRequest {
			t.Fatalf("empty push = %d", w.Code)
		}
	})
}

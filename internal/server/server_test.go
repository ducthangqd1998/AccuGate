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
			ScrapeTokens: config.Tokens{sha256.Sum256([]byte("read-token"))}, MaxRequestBytes: 128,
			MaxInflightPushes: 3, MaxConcurrentPushes: 1, MaxConcurrentScrapes: 1, RequestTimeout: time.Second,
		},
		GlobalLimits: store.Limits{MaxSeries: 2, MaxBytes: 2048},
		ParserLimits: metrics.Limits{MaxSamples: 8, MaxLabelsPerSeries: 4, MaxLabelValueBytes: 64, MaxNameBytes: 64, MaxHelpBytes: 64},
		Groups: map[string]config.Group{
			"a": {PushTokens: config.Tokens{sha256.Sum256([]byte("token-a"))}, Limits: groupLimit, MaxInflightPushes: 1,
				Policies: metrics.Policies{Default: metrics.Policy{Counter: metrics.Delta}}},
			"b": {PushTokens: config.Tokens{sha256.Sum256([]byte("token-b"))}, Limits: groupLimit, MaxInflightPushes: 2},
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
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "jobs_total 30\n") || w.Header().Get("Content-Type") != metrics.ContentType+"; escaping=underscores" {
		t.Fatalf("scrape = %d %q, headers %v", w.Code, w.Body.String(), w.Header())
	}
	w = serve(s, request(http.MethodGet, "/metrics", "read-token", ""))
	for _, line := range []string{
		`accugate_push_requests_total{group="a",result="accepted"} 3`, "accugate_active_series 1",
		`accugate_group_series{group="a"} 1`, `accugate_group_series{group="b"} 0`,
		`accugate_group_series_limit{group="a"} 1`, `accugate_group_state_bytes_limit{group="b"} 1024`,
		`accugate_build_info{goversion="`,
	} {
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
	wrongMedia.Header.Set("Content-Type", "text/plain; version=2.0.0")
	brotli := request(http.MethodPost, pushA, "token-a", gauge)
	brotli.Header.Set("Content-Encoding", "br")
	notGzip := request(http.MethodPost, pushA, "token-a", gauge)
	notGzip.Header.Set("Content-Encoding", "gzip")
	textProtobuf := request(http.MethodPost, pushA, "token-a", gauge)
	textProtobuf.Header.Set("Content-Type", "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=text")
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
		{"unknown group looks unauthorized", request(http.MethodPost, "/api/v1/groups/nope/push", "token-a", gauge), http.StatusUnauthorized},
		{"unknown group without token", request(http.MethodPost, "/api/v1/groups/nope/push", "", gauge), http.StatusUnauthorized},
		{"unsupported content type", wrongMedia, http.StatusUnsupportedMediaType},
		{"unsupported encoding", brotli, http.StatusUnsupportedMediaType},
		{"unsupported protobuf encoding", textProtobuf, http.StatusUnsupportedMediaType},
		{"invalid gzip body", notGzip, http.StatusBadRequest},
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

// slowPush starts a push to group a whose body stays open until the returned
// writer is closed.
func slowPush(s *Server, path, token string) (*io.PipeWriter, <-chan *httptest.ResponseRecorder) {
	r := request(http.MethodPost, path, token, "")
	pipe, writer := io.Pipe()
	r.Body, r.ContentLength = pipe, -1
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- serve(s, r) }()
	return writer, done
}

func TestSlowBodyOnlyExhaustsItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testServer()
		writer, done := slowPush(s, pushA, "token-a")
		synctest.Wait()
		if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusServiceUnavailable {
			t.Errorf("second push to the busy group = %d", w.Code)
		}
		if w := serve(s, request(http.MethodPost, pushB, "token-b", gauge)); w.Code != http.StatusNoContent {
			t.Errorf("other group push while a body is slow = %d %q", w.Code, w.Body.String())
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		if w := <-done; w.Code != http.StatusBadRequest {
			t.Fatalf("empty push = %d", w.Code)
		}
		if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
			t.Fatalf("group slot was not released: %d", w.Code)
		}
	})
}

func TestServerAdmissionPrecedesCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testServer()
		var writers []*io.PipeWriter
		var results []<-chan *httptest.ResponseRecorder
		for _, push := range []struct{ path, token string }{{pushA, "token-a"}, {pushB, "token-b"}, {pushB, "token-b"}} {
			writer, done := slowPush(s, push.path, push.token)
			writers, results = append(writers, writer), append(results, done)
		}
		synctest.Wait()
		cfg := testConfig()
		cfg.Groups["c"] = config.Group{PushTokens: config.Tokens{sha256.Sum256([]byte("token-c"))}, Limits: cfg.Groups["b"].Limits}
		if err := s.Reload(cfg); err != nil {
			t.Fatal(err)
		}
		if w := serve(s, request(http.MethodPost, "/api/v1/groups/c/push", "token-c", gauge)); w.Code != http.StatusServiceUnavailable || s.store.ActiveSeries() != 0 {
			t.Errorf("full server admission = %d, active series %d", w.Code, s.store.ActiveSeries())
		}
		for i, writer := range writers {
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if w := <-results[i]; w.Code != http.StatusBadRequest {
				t.Fatalf("empty push %d = %d", i, w.Code)
			}
		}
	})
}

func TestPushWaitsForWorkSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testServer()
		s.workSlots <- struct{}{} // another push is parsing and committing
		done := make(chan int, 1)
		go func() { done <- serve(s, request(http.MethodPost, pushA, "token-a", gauge)).Code }()
		synctest.Wait()
		<-s.workSlots
		if code := <-done; code != http.StatusNoContent {
			t.Fatalf("push after waiting = %d", code)
		}

		s.workSlots <- struct{}{}
		start := time.Now()
		if w := serve(s, request(http.MethodPost, pushB, "token-b", gauge)); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("push past the request deadline = %d", w.Code)
		}
		if waited := time.Since(start); waited != time.Second {
			t.Fatalf("waited %v, want the request timeout", waited)
		}
	})
}

func TestTokenSetsAndBasicAuth(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	a := cfg.Groups["a"]
	a.PushTokens = config.Tokens{sha256.Sum256([]byte("token-a-new")), sha256.Sum256([]byte("token-a-old"))}
	cfg.Groups["a"] = a
	s := New(cfg, slog.New(slog.DiscardHandler))
	for _, token := range []string{"token-a-new", "token-a-old"} {
		if w := serve(s, request(http.MethodPost, pushA, token, gauge)); w.Code != http.StatusNoContent {
			t.Fatalf("push with %s = %d", token, w.Code)
		}
	}
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusUnauthorized {
		t.Fatalf("push with a removed token = %d", w.Code)
	}
	r := request(http.MethodGet, "/metrics/a", "", "")
	r.SetBasicAuth("prometheus", "read-token")
	if w := serve(s, r); w.Code != http.StatusOK {
		t.Fatalf("basic auth scrape = %d", w.Code)
	}
	r = request(http.MethodGet, "/metrics/a", "", "")
	r.SetBasicAuth("read-token", "")
	w := serve(s, r)
	if w.Code != http.StatusUnauthorized || len(w.Header().Values("WWW-Authenticate")) != 2 {
		t.Fatalf("token as user name = %d, challenges %v", w.Code, w.Header().Values("WWW-Authenticate"))
	}
}

func TestGroupScrapeTokens(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	a := cfg.Groups["a"]
	a.ScrapeTokens = config.Tokens{sha256.Sum256([]byte("read-a-token"))}
	cfg.Groups["a"] = a
	cfg.Server.DiscoveryAddress = "127.0.0.1:9091"
	s := New(cfg, slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d", w.Code)
	}
	for _, tt := range []struct {
		path, token string
		want        int
	}{
		{"/metrics/a", "read-a-token", http.StatusOK},
		{"/metrics/a", "read-token", http.StatusOK},
		{"/metrics/b", "read-token", http.StatusOK},
		{"/metrics/b", "read-a-token", http.StatusUnauthorized},
		{"/metrics/missing", "read-a-token", http.StatusUnauthorized},
		{"/metrics/missing", "read-token", http.StatusNotFound},
		{"/metrics", "read-a-token", http.StatusUnauthorized},
		{"/service-discovery", "read-a-token", http.StatusUnauthorized},
	} {
		if w := serve(s, request(http.MethodGet, tt.path, tt.token, "")); w.Code != tt.want {
			t.Errorf("GET %s with %s = %d, want %d", tt.path, tt.token, w.Code, tt.want)
		}
	}
}

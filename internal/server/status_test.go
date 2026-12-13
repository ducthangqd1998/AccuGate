package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/ducthangqd1998/AccuGate/internal/config"
)

func TestStatusAPI(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	a := cfg.Groups["a"]
	a.ScrapeTokens = config.Tokens{sha256.Sum256([]byte("read-a-token"))}
	cfg.Groups["a"] = a
	cfg.Server.AdminTokens = config.Tokens{sha256.Sum256([]byte("admin-token-01"))}
	s := New(cfg, slog.New(slog.DiscardHandler))
	if w := serve(s, request(http.MethodPost, pushA, "token-a", gauge)); w.Code != http.StatusNoContent {
		t.Fatalf("push = %d", w.Code)
	}

	for _, tt := range []struct {
		path, token string
		want        int
	}{
		{"/api/v1/groups", "read-token", http.StatusOK},
		{"/api/v1/groups", "admin-token-01", http.StatusOK},
		{"/api/v1/groups", "read-a-token", http.StatusUnauthorized},
		{"/api/v1/groups", "token-a", http.StatusUnauthorized},
		{"/api/v1/groups/a", "read-a-token", http.StatusOK},
		{"/api/v1/groups/a", "admin-token-01", http.StatusOK},
		{"/api/v1/groups/b", "read-a-token", http.StatusUnauthorized},
		{"/api/v1/groups/missing", "read-a-token", http.StatusUnauthorized},
		{"/api/v1/groups/missing", "read-token", http.StatusNotFound},
	} {
		if w := serve(s, request(http.MethodGet, tt.path, tt.token, "")); w.Code != tt.want {
			t.Errorf("GET %s with %s = %d, want %d", tt.path, tt.token, w.Code, tt.want)
		}
	}

	var list []groupStatus
	w := serve(s, request(http.MethodGet, "/api/v1/groups", "read-token", ""))
	if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Group != "a" || list[0].Series != 1 || list[0].MaxSeries != 1 ||
		list[0].LastPush.IsZero() || !list[1].LastPush.IsZero() || list[0].Metrics != nil {
		t.Fatalf("group list = %+v", list)
	}

	var detail groupStatus
	w = serve(s, request(http.MethodGet, "/api/v1/groups/a", "read-a-token", ""))
	if err := json.Unmarshal(w.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	want := metricsStatus{Name: "depth", Type: "gauge", Mode: "latest", Series: 1, Bytes: 5}
	if w.Header().Get("Content-Type") != "application/json" || len(detail.Metrics) != 1 || detail.Metrics[0] != want {
		t.Fatalf("group detail = %s", w.Body)
	}
	w = serve(s, request(http.MethodGet, "/api/v1/groups/b", "read-token", ""))
	if body := w.Body.String(); body != `{"group":"b","series":0,"max_series":1,"utilization":0,"bytes":0,"max_bytes":1024,"metrics":[]}`+"\n" {
		t.Fatalf("empty group = %s", body)
	}
}

func TestAccessLog(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	cfg := testConfig()
	s := New(cfg, slog.New(slog.NewJSONHandler(&logs, nil)))
	serve(s, request(http.MethodGet, "/metrics/a", "read-token", ""))
	if logs.Len() != 0 {
		t.Fatalf("access log while disabled: %s", logs.String())
	}

	cfg.Server.AccessLog = true
	if err := s.Reload(cfg); err != nil {
		t.Fatal(err)
	}
	serve(s, request(http.MethodGet, "/healthz", "", ""))
	serve(s, request(http.MethodPost, pushA, "token-a", gauge))
	serve(s, request(http.MethodGet, "/metrics/a", "wrong-token", ""))
	type accessEntry struct {
		Msg, Method, Path, Route string
		Status                   int
		Bytes                    int64
	}
	var entries []accessEntry
	for line := range strings.Lines(logs.String()) {
		var entry accessEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		entries = append(entries, entry)
	}
	if len(entries) != 2 {
		t.Fatalf("access log = %s", logs.String())
	}
	if e := entries[0]; e.Msg != "request" || e.Method != http.MethodPost || e.Path != pushA ||
		e.Route != "POST /api/v1/groups/{group}/push" || e.Status != http.StatusNoContent {
		t.Fatalf("push entry = %+v", e)
	}
	if e := entries[1]; e.Status != http.StatusUnauthorized || e.Bytes == 0 {
		t.Fatalf("rejected scrape entry = %+v", e)
	}
}

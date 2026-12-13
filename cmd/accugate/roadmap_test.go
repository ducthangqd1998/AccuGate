package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// instance runs the gateway until stop is called.
type instance struct {
	t      *testing.T
	logs   *syncBuffer
	cancel context.CancelFunc
	done   chan error
	url    string
}

var listenAddress = regexp.MustCompile(`address=(\S+)`)

func start(t *testing.T, path string, extra ...string) *instance {
	t.Helper()
	in := &instance{t: t, logs: &syncBuffer{}, done: make(chan error, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	in.cancel = cancel
	args := append([]string{"--config", path}, extra...)
	go func() { in.done <- run(ctx, args, slog.New(slog.NewTextHandler(in.logs, nil))) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		in.logs.mu.Lock()
		m := listenAddress.FindStringSubmatch(in.logs.buf.String())
		in.logs.mu.Unlock()
		if m != nil {
			in.url = "http://" + m[1]
			return in
		}
		select {
		case err := <-in.done:
			t.Fatalf("gateway stopped before listening: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("gateway did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (in *instance) stop() {
	in.t.Helper()
	in.cancel()
	if err := <-in.done; err != nil {
		in.t.Fatalf("run = %v", err)
	}
}

func (in *instance) waitFor(text string, want int) {
	in.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for in.logs.count(text) < want {
		if time.Now().After(deadline) {
			in.t.Fatalf("timed out waiting for %d x %q in\n%s", want, text, in.logs.buf.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (in *instance) push(body, key string) int {
	in.t.Helper()
	r, err := http.NewRequestWithContext(in.t.Context(), http.MethodPost, in.url+"/api/v1/groups/batch/push", strings.NewReader(body))
	if err != nil {
		in.t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer snapshot-push-token")
	r.Header.Set("Content-Type", "text/plain; version=0.0.4")
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		in.t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func (in *instance) scrape() string {
	in.t.Helper()
	r, _ := http.NewRequestWithContext(in.t.Context(), http.MethodGet, in.url+"/metrics/batch", nil)
	r.Header.Set("Authorization", "Bearer snapshot-read-token")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		in.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return string(data)
}

const snapshotConfig = `server:
  listen: '127.0.0.1:0'
  scrape_token_env: ACCUGATE_TEST_SCRAPE_TOKEN
  idempotency_ttl: 5m
storage:
  snapshot:
    path: state.snapshot
    interval: 1h
groups:
  batch:
    token_env: ACCUGATE_TEST_PUSH_TOKEN
    counter_mode: cumulative
    drop_labels: [pod]
    ttl: 1h
`

func TestSnapshotRestartKeepsTotalsAndRetryKeys(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "snapshot-read-token")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "snapshot-push-token")
	dir := t.TempDir()
	path := filepath.Join(dir, "accugate.yaml")
	if err := os.WriteFile(path, []byte(snapshotConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	a10 := "# TYPE jobs_total counter\njobs_total{pod=\"a\"} 10\n"
	first := start(t, path)
	if first.push(a10, "k1") != http.StatusNoContent || first.push("# TYPE jobs_total counter\njobs_total{pod=\"b\"} 20\n", "") != http.StatusNoContent {
		t.Fatal("push failed")
	}
	first.stop()
	if _, err := os.Stat(filepath.Join(dir, "state.snapshot")); err != nil {
		t.Fatalf("no shutdown snapshot: %v", err)
	}

	second := start(t, path)
	second.waitFor("snapshot restored", 1)
	if got := second.scrape(); !strings.Contains(got, "jobs_total 30\n") {
		t.Fatalf("restored scrape = %q", got)
	}
	if second.push("# TYPE jobs_total counter\njobs_total{pod=\"a\"} 13\n", "") != http.StatusNoContent {
		t.Fatal("push failed")
	}
	// A live retry key replays without adding; a different payload conflicts.
	if second.push(a10, "k1") != http.StatusNoContent || second.push("# TYPE jobs_total counter\njobs_total{pod=\"a\"} 99\n", "k1") != http.StatusConflict {
		t.Fatal("retry key was not restored")
	}
	if got := second.scrape(); !strings.Contains(got, "jobs_total 33\n") {
		t.Fatalf("total after restart = %q, want 33", got)
	}
	second.stop()

	// Without a shutdown snapshot, a push after the last write is lost: this
	// is the documented loss window.
	noFinal := strings.Replace(snapshotConfig, "interval: 1h", "interval: 1h\n    on_shutdown: false", 1)
	if err := os.WriteFile(path, []byte(noFinal), 0o600); err != nil {
		t.Fatal(err)
	}
	third := start(t, path)
	if third.push("# TYPE jobs_total counter\njobs_total{pod=\"c\"} 5\n", "") != http.StatusNoContent {
		t.Fatal("push failed")
	}
	third.stop()
	fourth := start(t, path)
	if got := fourth.scrape(); !strings.Contains(got, "jobs_total 33\n") {
		t.Fatalf("after a stop without a final snapshot = %q, want the last snapshot's 33", got)
	}
	fourth.stop()
}

func TestCorruptSnapshotStopsStartup(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "snapshot-read-token")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "snapshot-push-token")
	dir := t.TempDir()
	path := filepath.Join(dir, "accugate.yaml")
	if err := os.WriteFile(path, []byte(snapshotConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	corrupt := []byte("ACCUGATE-SNAPSHOT\ngarbage")
	if err := os.WriteFile(filepath.Join(dir, "state.snapshot"), corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	logs := &syncBuffer{}
	err := run(t.Context(), []string{"--config", path}, slog.New(slog.NewTextHandler(logs, nil)))
	if err == nil || !strings.Contains(err.Error(), "snapshot") || logs.count("listening") != 0 {
		t.Fatalf("run = %v, logs %q", err, logs.buf.String())
	}
	if kept, _ := os.ReadFile(filepath.Join(dir, "state.snapshot")); string(kept) != string(corrupt) {
		t.Fatal("the corrupt snapshot was changed")
	}
	// A missing directory also stops startup.
	missing := strings.Replace(snapshotConfig, "path: state.snapshot", "path: missing/state.snapshot", 1)
	if err := os.WriteFile(path, []byte(missing), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"--config", path}, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("a missing snapshot directory was accepted")
	}
	// --check-config does not create a snapshot.
	if err := os.WriteFile(path, []byte(snapshotConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	other := t.TempDir()
	otherPath := filepath.Join(other, "accugate.yaml")
	if err := os.WriteFile(otherPath, []byte(snapshotConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"--check-config", "--config", otherPath}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(other, "state.snapshot")); !os.IsNotExist(err) {
		t.Fatalf("check-config created a snapshot: %v", err)
	}
}

func TestReloadErrorsAreReportedAgainAfterRecovery(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "snapshot-read-token")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "snapshot-push-token")
	path := filepath.Join(t.TempDir(), "accugate.yaml")
	base := "server:\n  listen: '127.0.0.1:0'\n  scrape_token_env: ACCUGATE_TEST_SCRAPE_TOKEN\ngroups:\n  batch:\n    token_env: ACCUGATE_TEST_PUSH_TOKEN\n"
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(base)
	in := start(t, path, "--reload-interval", "10ms")
	write(base + "  broken: [\n")
	in.waitFor("configuration reload rejected", 1)
	time.Sleep(50 * time.Millisecond)
	write(base)
	in.waitFor("matches the running configuration again", 1)
	write(base + "  broken: [\n")
	in.waitFor("configuration reload rejected", 2)
	in.stop()
}

func TestRejectedReloadAppliesOnceDataExpires(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "snapshot-read-token")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "snapshot-push-token")
	path := filepath.Join(t.TempDir(), "accugate.yaml")
	base := "server:\n  listen: '127.0.0.1:0'\n  scrape_token_env: ACCUGATE_TEST_SCRAPE_TOKEN\ngroups:\n  batch:\n    token_env: ACCUGATE_TEST_PUSH_TOKEN\n    ttl: 2s\n"
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(base)
	in := start(t, path, "--reload-interval", "20ms")
	for _, k := range []string{"1", "2"} {
		if in.push("# TYPE depth gauge\ndepth{k=\""+k+"\"} 1\n", "") != http.StatusNoContent {
			t.Fatal("push failed")
		}
	}
	// k=2 stays live while k=1 expires.
	stop := make(chan struct{})
	refreshed := make(chan struct{})
	go func() {
		defer close(refreshed)
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				in.push("# TYPE depth gauge\ndepth{k=\"2\"} 1\n", "")
			}
		}
	}()
	capped := base + "    rules:\n      depth: {max_series: 1}\n"
	write(capped)
	in.waitFor("configuration reload rejected", 1)
	// A save that briefly breaks the file does not end the retries of the
	// rejected configuration once the file is back.
	write(base + "  broken: [\n")
	in.waitFor("configuration reload rejected", 2)
	write(capped)
	// Once k=1 expires, the same file applies without being edited. Each
	// distinct rejection is logged once, not at every poll: the capped file
	// may be rejected once more if k=1 has not expired when it returns.
	in.waitFor("configuration reloaded", 1)
	close(stop)
	<-refreshed
	if got := in.logs.count("configuration reload rejected"); got < 2 || got > 3 {
		t.Fatalf("rejection logged %d times", got)
	}
	in.stop()
}

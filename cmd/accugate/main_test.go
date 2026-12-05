package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestVersionFlag(t *testing.T) {
	var out bytes.Buffer
	flagsOutput = &out
	t.Cleanup(func() { flagsOutput = nil })
	if err := run(t.Context(), []string{"--version"}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); !strings.HasPrefix(got, "accugate dev (revision ") {
		t.Fatalf("version output = %q", got)
	}
}

func TestCheckConfig(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "check-read-token")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "check-push-token")
	path := filepath.Join(t.TempDir(), "accugate.yaml")
	data := []byte(`server:
  listen: '127.0.0.1:0'
  scrape_token_env: ACCUGATE_TEST_SCRAPE_TOKEN
groups:
  batch:
    token_env: ACCUGATE_TEST_PUSH_TOKEN
`)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	args := []string{"--check-config", "--config", path}
	if err := run(ctx, args, logger); err != nil {
		t.Fatalf("valid configuration was rejected: %v", err)
	}
	if got := logs.String(); !strings.Contains(got, "configuration is valid") || strings.Contains(got, "listening") {
		t.Fatalf("unexpected config check output: %q", got)
	}
	if logs.Len() == 0 || strings.Contains(logs.String(), "check-push-token") || strings.Contains(logs.String(), "check-read-token") {
		t.Fatal("config check did not preserve credential privacy")
	}

	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "")
	if err := run(ctx, args, logger); err == nil || !strings.Contains(err.Error(), "ACCUGATE_TEST_PUSH_TOKEN") {
		t.Fatalf("missing credential error = %v", err)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) count(s string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), s)
}

func TestReloadIntervalAppliesFileChanges(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "reload-read-token")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "reload-push-token")
	t.Setenv("ACCUGATE_TEST_CI_TOKEN", "reload-ci-push-token")
	path := filepath.Join(t.TempDir(), "accugate.yaml")
	base := "server:\n  listen: '127.0.0.1:0'\n  scrape_token_env: ACCUGATE_TEST_SCRAPE_TOKEN\ngroups:\n  batch:\n    token_env: ACCUGATE_TEST_PUSH_TOKEN\n"
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(base)

	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--config", path, "--reload-interval", "10ms"}, slog.New(slog.NewTextHandler(logs, nil)))
	}()
	waitFor := func(text string, want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for logs.count(text) < want {
			if time.Now().After(deadline) {
				cancel()
				t.Fatalf("timed out waiting for %d x %q", want, text)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitFor("listening", 1)

	write(base + "  ci:\n    token_env: ACCUGATE_TEST_CI_TOKEN\n")
	waitFor("configuration reloaded", 1)

	write(base + "  broken: [\n")
	waitFor("configuration reload rejected", 1)
	time.Sleep(50 * time.Millisecond)
	if got := logs.count("configuration reload rejected"); got != 1 {
		t.Fatalf("an unchanged rejected file was reported %d times", got)
	}

	write(base)
	waitFor("configuration reloaded", 2)

	// Rotating a token file reloads without a change to the configuration.
	tokenPath := filepath.Join(filepath.Dir(path), "ci.token")
	writeToken := func(token string) {
		t.Helper()
		if err := os.WriteFile(tokenPath, []byte(token+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeToken("reload-ci-token-file-1")
	write(base + "  ci:\n    token_file: ci.token\n")
	waitFor("configuration reloaded", 3)
	writeToken("reload-ci-token-file-2")
	waitFor("configuration reloaded", 4)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run = %v", err)
	}
}

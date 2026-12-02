package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCheckConfig(t *testing.T) {
	t.Setenv("ACCUGATE_TEST_SCRAPE_TOKEN", "check-read")
	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "check-push")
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
	if logs.Len() == 0 || strings.Contains(logs.String(), "check-push") || strings.Contains(logs.String(), "check-read") {
		t.Fatal("config check did not preserve credential privacy")
	}

	t.Setenv("ACCUGATE_TEST_PUSH_TOKEN", "")
	if err := run(ctx, args, logger); err == nil || !strings.Contains(err.Error(), "ACCUGATE_TEST_PUSH_TOKEN") {
		t.Fatalf("missing credential error = %v", err)
	}
}

package config

import (
	"strings"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func TestFreshnessAndRelabelConfig(t *testing.T) {
	t.Parallel()
	text := strings.Replace(validConfig, "    max_series: 12\n", `    max_series: 12
    freshness:
      daily-report: {expected_interval: 24h, grace_period: 30m}
      sync-orders: {expected_interval: 5m}
    relabel:
      - action: replace
        source_labels: [pod]
        regex: '(web)-.*'
        target_label: app
      - action: labeldrop
        regex: 'tmp_.*'
`, 1)
	text = strings.Replace(text, "    counter_mode: reject\n", "    counter_mode: reject\n    freshness:\n      daily-report: {expected_interval: 1h}\n", 1)
	cfg, err := parse([]byte(text), envOnly(testEnv))
	if err != nil {
		t.Fatal(err)
	}
	batch := cfg.Groups["batch"]
	if f := batch.Freshness["daily-report"]; f.ExpectedInterval != 24*time.Hour || f.GracePeriod != 30*time.Minute {
		t.Fatalf("freshness = %+v", batch.Freshness)
	}
	if len(cfg.Groups["ci"].Freshness) != 1 {
		t.Fatal("two groups cannot track jobs with the same name")
	}
	if len(batch.Policies.Relabel) != 2 || batch.Policies.Relabel[1].Action != metrics.RelabelLabelDrop ||
		batch.Policies.For("x").Relabel == nil || cfg.Groups["ci"].Policies.Relabel != nil {
		t.Fatalf("relabel = %+v", batch.Policies.Relabel)
	}
	// Configurations without the new blocks keep working.
	old, err := parse([]byte(validConfig), envOnly(testEnv))
	if err != nil || old.Groups["batch"].Freshness != nil || old.Groups["batch"].Policies.Relabel != nil {
		t.Fatalf("old config = %+v, %v", old.Groups["batch"], err)
	}
}

func TestInvalidFreshnessAndRelabel(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, block, want string }{
		{"empty job", "freshness:\n      '': {expected_interval: 1h}", "invalid job name"},
		{"zero interval", "freshness:\n      a: {expected_interval: 0s}", "expected_interval must be positive"},
		{"negative grace", "freshness:\n      a: {expected_interval: 1h, grace_period: -1s}", "grace_period non-negative"},
		{"bad unit", "freshness:\n      a: {expected_interval: 1y}", "decode"},
		{"duplicate job", "freshness:\n      a: {expected_interval: 1h}\n      a: {expected_interval: 2h}", "decode"},
		{"overflow", "freshness:\n      a: {expected_interval: 2562047h, grace_period: 2562047h}", "too long"},
		{"unknown key", "freshness:\n      a: {interval: 1h}", "interval"},
		{"bad action", "relabel:\n      - action: hashmod", "relabel[0]: action must be"},
		{"bad regex", "relabel:\n      - {action: drop, source_labels: [a], regex: '('}", "relabel[0]: regex"},
		{"reserved target", "relabel:\n      - {action: replace, source_labels: [a], target_label: le}", "reserved"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			text := strings.Replace(validConfig, "    max_series: 12\n", "    max_series: 12\n    "+tt.block+"\n", 1)
			_, err := parse([]byte(text), envOnly(testEnv))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
			if !strings.Contains(err.Error(), "batch") && tt.want != "decode" && !strings.Contains(err.Error(), "decode") {
				t.Fatalf("error does not name the group: %v", err)
			}
		})
	}
}

func TestStorageConfig(t *testing.T) {
	t.Parallel()
	source := envOnly(testEnv)
	source.dir = "/etc/accugate"
	withStorage := func(text string) string { return validConfig + "storage:\n  snapshot:\n" + text }
	cfg, err := parse([]byte(withStorage("    path: data/state.snapshot\n")), source)
	if err != nil {
		t.Fatal(err)
	}
	if want := (Storage{SnapshotPath: "/etc/accugate/data/state.snapshot", SnapshotInterval: time.Minute, SnapshotOnShutdown: true}); cfg.Storage != want {
		t.Fatalf("storage = %+v, want %+v", cfg.Storage, want)
	}
	cfg, err = parse([]byte(withStorage("    path: /var/lib/accugate/state\n    interval: 30s\n    on_shutdown: false\n")), source)
	if err != nil || cfg.Storage.SnapshotPath != "/var/lib/accugate/state" || cfg.Storage.SnapshotInterval != 30*time.Second || cfg.Storage.SnapshotOnShutdown {
		t.Fatalf("storage = %+v, %v", cfg.Storage, err)
	}
	if cfg, err := parse([]byte(validConfig), source); err != nil || cfg.Storage != (Storage{}) {
		t.Fatalf("default storage = %+v, %v", cfg.Storage, err)
	}
	for name, text := range map[string]string{
		"short interval":      "    path: s\n    interval: 500ms\n",
		"interval no path":    "    interval: 1m\n",
		"on_shutdown no path": "    on_shutdown: true\n",
		"unknown field":       "    path: s\n    type: file\n",
	} {
		if _, err := parse([]byte(withStorage(text)), source); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"path/filepath"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func validTarget(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || (net.ParseIP(host) == nil && !targetHost.MatchString(host)) {
		return false
	}
	number, err := strconv.Atoi(port)
	return err == nil && number > 0 && number <= 65535
}

// validateServer checks the server section's listener and request limits.
func validateServer(srv serverYAML) error {
	if srv.Listen == "" || srv.MaxRequestBytes <= 0 || srv.MaxSamplesPerPush <= 0 ||
		srv.MaxInflightPushes <= 0 || srv.MaxConcurrentPushes <= 0 || srv.MaxConcurrentScrapes <= 0 || srv.RequestTimeout <= 0 {
		return errors.New("server requires a listen address and positive request limits and timeout")
	}
	_, port, err := net.SplitHostPort(srv.Listen)
	if err != nil {
		return fmt.Errorf("server.listen: %w", err)
	}
	if _, err := net.LookupPort("tcp", port); err != nil {
		return fmt.Errorf("server.listen: %w", err)
	}
	if srv.IdempotencyTTL < 0 || srv.MaxIdempotencyKeys <= 0 {
		return errors.New("idempotency TTL must be non-negative and key capacity must be positive")
	}
	if srv.DiscoveryAddress != "" && !validTarget(srv.DiscoveryAddress) {
		return errors.New("discovery_address must be a host:port scrape target")
	}
	return nil
}

// validateLimits checks the global limits and the number of groups.
func validateLimits(lim limitsYAML, groups int) error {
	if lim.MaxSeries <= 0 || lim.MaxStateBytes <= 0 || lim.MaxGroups <= 0 ||
		lim.MaxLabelsPerSeries <= 0 || lim.MaxLabelValueBytes <= 0 || lim.MaxNameBytes <= 0 ||
		lim.MaxHelpBytes <= 0 || lim.MaxHistogramBuckets <= 0 {
		return errors.New("global limits must be positive")
	}
	if groups == 0 || groups > lim.MaxGroups {
		return fmt.Errorf("configure between 1 and %d groups", lim.MaxGroups)
	}
	return nil
}

// resolveFreshness validates the tracked jobs. Job names are label values of
// the grouping key's job label.
func resolveFreshness(raw map[string]Freshness, limits metrics.Limits) (map[string]Freshness, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > MaxTrackedJobs {
		return nil, fmt.Errorf("track at most %d jobs", MaxTrackedJobs)
	}
	out := make(map[string]Freshness, len(raw))
	for job, f := range raw {
		if job == "" || len(job) > limits.MaxLabelValueBytes || !utf8.ValidString(job) {
			return nil, fmt.Errorf("invalid job name %q", job)
		}
		if f.ExpectedInterval <= 0 || f.GracePeriod < 0 {
			return nil, fmt.Errorf("job %q: expected_interval must be positive and grace_period non-negative", job)
		}
		if f.ExpectedInterval > math.MaxInt64-f.GracePeriod {
			return nil, fmt.Errorf("job %q: expected_interval plus grace_period is too long", job)
		}
		out[job] = f
	}
	return out, nil
}

// resolveStorage validates the snapshot settings. A relative path is
// resolved against the configuration file's directory. The file itself is
// not touched, so a configuration check never creates or changes it.
func resolveStorage(raw snapshotYAML, dir string) (Storage, error) {
	if raw.Path == "" {
		if raw.Interval != 0 || raw.OnShutdown != nil {
			return Storage{}, errors.New("storage.snapshot: interval and on_shutdown require a path")
		}
		return Storage{}, nil
	}
	out := Storage{SnapshotPath: raw.Path, SnapshotInterval: raw.Interval, SnapshotOnShutdown: true}
	if !filepath.IsAbs(out.SnapshotPath) {
		out.SnapshotPath = filepath.Join(dir, out.SnapshotPath)
	}
	if out.SnapshotInterval == 0 {
		out.SnapshotInterval = time.Minute
	}
	if out.SnapshotInterval < time.Second {
		return Storage{}, errors.New("storage.snapshot.interval must be at least 1s")
	}
	if raw.OnShutdown != nil {
		out.SnapshotOnShutdown = *raw.OnShutdown
	}
	return out, nil
}

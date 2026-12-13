package server

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

// fingerprint names everything about a metric's policy that changes how its
// stored data reads: mode, TTL, dropped labels and the group's relabel rules.
// Credentials, TLS and limits are not part of it.
func fingerprint(cfg config.Config) store.Fingerprint {
	return func(group, metric string, kind metrics.Kind) string {
		policies := cfg.Groups[group].Policies
		policy := policies.For(metric)
		var b strings.Builder
		fmt.Fprintf(&b, "mode=%s ttl=%s drop=%q", policy.ModeFor(kind), policy.TTL, policy.DropLabels)
		for _, r := range policies.Relabel {
			fmt.Fprintf(&b, " relabel=%s/%q/%q/%q/%q/%q", r.Action, r.SourceLabels, r.Separator, r.Regex, r.TargetLabel, r.Replacement)
		}
		return b.String()
	}
}

// SnapshotByteLimit bounds the snapshot file read at startup. The encoding
// holds each label about twice, so it is several times the logical state
// limit, plus room for retry keys and overhead.
func SnapshotByteLimit(cfg config.Config) int64 {
	return 4*cfg.GlobalLimits.MaxBytes + int64(cfg.Server.MaxIdempotencyKeys)*512 + 1<<20
}

// CheckSnapshotDir verifies that the snapshot's directory exists and is
// writable, by creating and removing a probe file, so a missing or read-only
// volume fails at startup rather than at the first write.
func CheckSnapshotDir(path string) error {
	dir := filepath.Dir(path)
	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("snapshot directory: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("snapshot directory %s is not a directory", dir)
	}
	probe, err := os.CreateTemp(dir, ".accugate-probe-*")
	if err != nil {
		return fmt.Errorf("snapshot directory is not writable: %w", err)
	}
	name := probe.Name()
	return errors.Join(probe.Close(), os.Remove(name))
}

// SaveSnapshot captures the store and replaces the snapshot file. Writes are
// serialized, so an older capture never replaces a newer file. The store is
// locked only while it is copied, not while the file is written.
func (s *Server) SaveSnapshot(path string) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	start := time.Now()
	s.generation.RLock()
	cp := s.store.Checkpoint(fingerprint(s.cfg.Load().Config), start)
	s.generation.RUnlock()
	size, err := store.WriteCheckpointFile(path, cp)
	s.telemetry.SnapshotDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		s.telemetry.SnapshotWrites.WithLabelValues("failed").Inc()
		return err
	}
	s.telemetry.SnapshotWrites.WithLabelValues("success").Inc()
	s.telemetry.SnapshotLastSuccess.Set(float64(time.Now().UnixNano()) / 1e9)
	s.telemetry.SnapshotBytes.Set(float64(size))
	return nil
}

// RestoreSnapshot loads the snapshot file into the store before the server
// takes traffic. A missing file starts empty. A file that is corrupt, of
// another version, or that the configuration would reinterpret or not fit,
// is an error, and the store and the file are left unchanged.
func (s *Server) RestoreSnapshot(path string) (int, error) {
	cfg := s.cfg.Load()
	cp, err := store.ReadCheckpointFile(path, SnapshotByteLimit(cfg.Config))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read snapshot %s: %w", path, err)
	}
	capacity := 0
	if cfg.Server.IdempotencyTTL > 0 {
		capacity = cfg.Server.MaxIdempotencyKeys
	}
	s.generation.Lock()
	defer s.generation.Unlock()
	restored, err := s.store.Restore(cp, time.Now(), capacity, fingerprint(cfg.Config), metricCheck(cfg.Config, cfg.Config))
	if err != nil {
		return 0, fmt.Errorf("restore snapshot %s: %w", path, err)
	}
	s.telemetry.SnapshotRestoredRecs.Set(float64(restored))
	return restored, nil
}

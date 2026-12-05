package main

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"runtime/debug"
	"strconv"
	"strings"
)

// cgroupLimitFiles are the container memory limits, for cgroup v2 and v1,
// relative to the filesystem root.
var cgroupLimitFiles = []string{
	"sys/fs/cgroup/memory.max",
	"sys/fs/cgroup/memory/memory.limit_in_bytes",
}

// unlimited is the threshold above which cgroup v1 reports no limit; it uses
// the largest page-aligned int64 instead of a "max" keyword.
const unlimited = 1 << 62

// cgroupMemoryLimit returns the container's memory limit in bytes, or false
// when there is none or it cannot be read.
func cgroupMemoryLimit(root fs.FS) (int64, bool) {
	for _, name := range cgroupLimitFiles {
		data, err := fs.ReadFile(root, name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, false
		}
		value := strings.TrimSpace(string(data))
		if value == "max" {
			return 0, false
		}
		limit, err := strconv.ParseInt(value, 10, 64)
		if err != nil || limit <= 0 || limit >= unlimited {
			return 0, false
		}
		return limit, true
	}
	return 0, false
}

// applyMemoryLimit sets the Go soft memory limit to ratio times the
// container limit, so the garbage collector works harder before the kernel
// kills the process. An explicit GOMEMLIMIT, already applied by the runtime,
// takes precedence, and a ratio of 0 disables this.
func applyMemoryLimit(root fs.FS, ratio float64, goMemLimit string, logger *slog.Logger) error {
	if ratio < 0 || ratio > 1 || math.IsNaN(ratio) {
		return fmt.Errorf("memory-limit-ratio must be between 0 and 1, got %v", ratio)
	}
	if ratio == 0 || goMemLimit != "" {
		return nil
	}
	limit, ok := cgroupMemoryLimit(root)
	if !ok {
		return nil
	}
	soft := int64(float64(limit) * ratio)
	debug.SetMemoryLimit(soft)
	logger.Info("memory limit set from container limit", "container_bytes", limit, "soft_limit_bytes", soft)
	return nil
}

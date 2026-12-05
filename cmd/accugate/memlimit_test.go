package main

import (
	"log/slog"
	"runtime/debug"
	"testing"
	"testing/fstest"
)

func TestCgroupMemoryLimit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		files fstest.MapFS
		want  int64
		ok    bool
	}{
		{"v2 limit", fstest.MapFS{"sys/fs/cgroup/memory.max": {Data: []byte("536870912\n")}}, 536870912, true},
		{"v2 unlimited", fstest.MapFS{"sys/fs/cgroup/memory.max": {Data: []byte("max\n")}}, 0, false},
		{"v1 limit", fstest.MapFS{"sys/fs/cgroup/memory/memory.limit_in_bytes": {Data: []byte("1073741824")}}, 1 << 30, true},
		{"v1 unlimited", fstest.MapFS{"sys/fs/cgroup/memory/memory.limit_in_bytes": {Data: []byte("9223372036854771712")}}, 0, false},
		{"garbage", fstest.MapFS{"sys/fs/cgroup/memory.max": {Data: []byte("lots")}}, 0, false},
		{"no cgroup", fstest.MapFS{}, 0, false},
	} {
		got, ok := cgroupMemoryLimit(tt.files)
		if got != tt.want || ok != tt.ok {
			t.Errorf("%s: limit = %d, %v", tt.name, got, ok)
		}
	}
}

// Not parallel: it changes the process-wide memory limit.
func TestApplyMemoryLimit(t *testing.T) {
	previous := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })
	root := fstest.MapFS{"sys/fs/cgroup/memory.max": {Data: []byte("1000000000\n")}}
	logger := slog.New(slog.DiscardHandler)

	if err := applyMemoryLimit(root, 0.9, "", logger); err != nil {
		t.Fatal(err)
	}
	if got := debug.SetMemoryLimit(-1); got != 900000000 {
		t.Fatalf("memory limit = %d", got)
	}
	debug.SetMemoryLimit(previous)
	if err := applyMemoryLimit(root, 0.9, "300MiB", logger); err != nil || debug.SetMemoryLimit(-1) != previous {
		t.Fatal("an explicit GOMEMLIMIT must win")
	}
	if err := applyMemoryLimit(root, 0, "", logger); err != nil || debug.SetMemoryLimit(-1) != previous {
		t.Fatal("ratio 0 must disable the limit")
	}
	if err := applyMemoryLimit(root, 1.5, "", logger); err == nil {
		t.Fatal("ratio above 1 accepted")
	}
}

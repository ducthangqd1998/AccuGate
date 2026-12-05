package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

var parseLimits = metrics.Limits{
	MaxSamples: 32, MaxLabelsPerSeries: 4, MaxLabelValueBytes: 64, MaxNameBytes: 64, MaxHelpBytes: 128,
}

func parse(t *testing.T, text string) []metrics.Family {
	t.Helper()
	batch, _, err := metrics.Parse([]byte(text), metrics.Text, parseLimits, metrics.Policies{Default: metrics.Policy{Counter: metrics.Delta}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

// Apply commits a batch without an idempotency key.
func (s *Store) Apply(ctx context.Context, groupName string, batch []metrics.Family) error {
	_, err := s.Push(ctx, groupName, batch, Request{})
	return err
}

func apply(t *testing.T, st *Store, name string, text string) {
	t.Helper()
	if err := st.Apply(t.Context(), name, parse(t, text)); err != nil {
		t.Fatal(err)
	}
}

func snapshot(t *testing.T, st *Store, name string) []metrics.Family {
	t.Helper()
	got, err := st.Snapshot(name)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestAtomicStateAndSnapshots(t *testing.T) {
	t.Parallel()
	limit := Limits{MaxSeries: 2, MaxBytes: 512}
	st := New(limit, map[string]Limits{"batch": limit})
	for _, delta := range []int{5, 10, 15} {
		apply(t, st, "batch", fmt.Sprintf("# TYPE jobs_total counter\njobs_total{team=\"ops\"} %d\n", delta))
	}
	apply(t, st, "batch", "# TYPE depth gauge\ndepth -3\n")

	old := snapshot(t, st, "batch")
	for _, family := range old {
		if family.Name == "jobs_total" {
			if family.Series[0].Value != 30 {
				t.Fatalf("counter = %v", family.Series[0].Value)
			}
			family.Series[0].Labels[0].Value = "changed"
		}
	}

	conflict := append(parse(t, "# TYPE depth gauge\ndepth 100\n"), parse(t, "# TYPE jobs_total gauge\njobs_total 1\n")...)
	if err := st.Apply(t.Context(), "batch", conflict); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflict error = %v", err)
	}
	atQuota := append(parse(t, "# TYPE depth gauge\ndepth 99\n"), parse(t, "# TYPE extra gauge\nextra 1\n")...)
	if err := st.Apply(t.Context(), "batch", atQuota); !errors.Is(err, ErrQuota) {
		t.Fatalf("quota error = %v", err)
	}
	for _, family := range snapshot(t, st, "batch") {
		switch family.Name {
		case "depth":
			if family.Series[0].Value != -3 {
				t.Fatalf("rejected batch changed gauge to %v", family.Series[0].Value)
			}
		case "jobs_total":
			if family.Series[0].Labels[0].Value != "ops" {
				t.Fatal("snapshot changed stored labels")
			}
		default:
			t.Fatalf("unexpected family %q", family.Name)
		}
	}
	apply(t, st, "batch", "# TYPE depth gauge\ndepth 2\n")
	if st.ActiveSeries() != 2 {
		t.Fatalf("active series = %d", st.ActiveSeries())
	}
}

func TestByteQuotaAndCounterOverflow(t *testing.T) {
	t.Parallel()
	limit := Limits{MaxSeries: 10, MaxBytes: 12}
	st := New(limit, map[string]Limits{"batch": limit})
	apply(t, st, "batch", "# TYPE count_total counter\ncount_total 1e308\n")
	tooMuchHelp := parse(t, "# HELP count_total longer text\n# TYPE count_total counter\ncount_total 0\n")
	if err := st.Apply(t.Context(), "batch", tooMuchHelp); !errors.Is(err, ErrQuota) {
		t.Fatalf("byte quota error = %v", err)
	}
	overflow := parse(t, "# TYPE count_total counter\ncount_total 1e308\n")
	if err := st.Apply(t.Context(), "batch", overflow); !errors.Is(err, ErrOverflow) {
		t.Fatalf("overflow error = %v", err)
	}
	got := snapshot(t, st, "batch")[0]
	if got.Help != "" || got.Series[0].Value != 1e308 {
		t.Fatalf("state changed after rejection: %+v", got)
	}
}

func TestConcurrentQuotaAndCanceledPush(t *testing.T) {
	t.Parallel()
	groupLimit := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(Limits{MaxSeries: 5, MaxBytes: 8192}, map[string]Limits{"a": groupLimit, "b": groupLimit})
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := range 20 {
		name := "a"
		if i%2 != 0 {
			name = "b"
		}
		batch := parse(t, fmt.Sprintf("# TYPE m gauge\nm{slot=\"%d\"} 1\n", i))
		wg.Go(func() {
			err := st.Apply(t.Context(), name, batch)
			if err == nil {
				accepted.Add(1)
			} else if !errors.Is(err, ErrQuota) {
				t.Errorf("apply error: %v", err)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 5 || st.ActiveSeries() != 5 {
		t.Fatalf("accepted %d, active %d", accepted.Load(), st.ActiveSeries())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := st.Apply(ctx, "a", parse(t, "# TYPE m gauge\nm 1\n")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled apply error = %v", err)
	}
	if st.ActiveSeries() != 5 {
		t.Fatal("canceled push changed series count")
	}
}

func TestGroupsDoNotBlockEachOther(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim, "b": lim})
	// Simulate a long scrape copy or sweep of group a.
	st.groups["a"].mu.Lock()
	defer st.groups["a"].mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- st.Apply(t.Context(), "b", parse(t, "# TYPE m gauge\nm 1\n")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("push to group b waited for group a")
	}
	if _, err := st.Snapshot("b"); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentGroupsKeepGlobalAccounting(t *testing.T) {
	t.Parallel()
	groupLimit := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
	names := []string{"a", "b", "c", "d"}
	groups := make(map[string]Limits)
	for _, name := range names {
		groups[name] = groupLimit
	}
	st := New(Limits{MaxSeries: 100, MaxBytes: 1 << 18}, groups)
	policy := metrics.Policies{Default: metrics.Policy{TTL: time.Millisecond}}
	var wg sync.WaitGroup
	for worker := range 16 {
		name := names[worker%len(names)]
		wg.Go(func() {
			for i := range 200 {
				text := fmt.Sprintf("# TYPE m gauge\nm{slot=\"%d\"} 1\n", (worker*200+i)%80)
				batch, _, err := metrics.Parse([]byte(text), metrics.Text, parseLimits, policy, nil)
				if err != nil {
					t.Error(err)
					return
				}
				req := Request{Key: fmt.Sprintf("k%d-%d", worker, i), TTL: time.Millisecond, MaxKeys: 50}
				if _, err := st.Push(t.Context(), name, batch, req); err != nil && !errors.Is(err, ErrQuota) {
					t.Error(err)
				}
				switch i % 50 {
				case 10:
					_, _ = st.Snapshot(name)
				case 20:
					st.Expire(time.Now())
				case 30:
					_ = st.Usage()
				case 40:
					_ = st.Reset(name)
				}
			}
		})
	}
	wg.Wait()
	var series int
	var bytes int64
	var keys int
	for _, g := range st.groups {
		series += g.used.series
		bytes += g.used.bytes
		keys += len(g.received)
	}
	if st.used.series != series || st.used.bytes != bytes || st.keyCount != keys {
		t.Fatalf("global %+v keys %d, groups sum series %d bytes %d keys %d", st.used, st.keyCount, series, bytes, keys)
	}
	time.Sleep(2 * time.Millisecond)
	st.Expire(time.Now())
	if st.used != (usage{}) || st.keyCount != 0 {
		t.Fatalf("after expiry: global %+v keys %d", st.used, st.keyCount)
	}
}

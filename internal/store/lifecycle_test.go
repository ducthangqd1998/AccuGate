package store

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func TestHistogramsMergeAndReserveNames(t *testing.T) {
	t.Parallel()
	limits := parseLimits
	limits.MaxBuckets = 4
	policy := metrics.Policies{Default: metrics.Policy{Histogram: metrics.Delta}}
	metric := func(boundary string, n int) []metrics.Family {
		t.Helper()
		text := fmt.Sprintf("# TYPE h histogram\nh_bucket{le=%q} %d\nh_bucket{le=\"+Inf\"} %d\nh_sum -2\nh_count %d\n",
			boundary, n, n, n)
		batch, _, err := metrics.Parse([]byte(text), metrics.Text, limits, policy, nil)
		if err != nil {
			t.Fatal(err)
		}
		return batch
	}
	g := Limits{MaxSeries: 4, MaxBytes: 4096}
	st := New(g, map[string]Limits{"a": g})
	for _, n := range []int{2, 3} {
		if err := st.Apply(t.Context(), "a", metric("0.5", n)); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Apply(t.Context(), "a", metric("0.7", 1)); !errors.Is(err, ErrConflict) {
		t.Fatalf("schema conflict: %v", err)
	}
	suffix := parse(t, "# TYPE h_sum gauge\nh_sum 1\n")
	if err := st.Apply(t.Context(), "a", suffix); !errors.Is(err, ErrConflict) {
		t.Fatalf("suffix collision: %v", err)
	}
	h := snapshot(t, st, "a")[0].Series[0].Hist
	if h.Count != 5 || h.Buckets[0].Count != 5 || h.Sum != -4 || st.ActiveSeries() != 4 {
		t.Fatalf("histogram = %+v, active series %d", h, st.ActiveSeries())
	}
	h.Buckets[0].Count = 0
	if snapshot(t, st, "a")[0].Series[0].Hist.Buckets[0].Count != 5 {
		t.Fatal("histogram snapshot aliases live state")
	}
}

func TestGaugeModesAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 4, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		batch := func(value int) []metrics.Family {
			t.Helper()
			input := fmt.Sprintf("# TYPE total gauge\ntotal %d\n# TYPE low gauge\nlow %d\n# TYPE high gauge\nhigh %d\n", value, value, value)
			options := metrics.Policies{
				Default: metrics.Policy{TTL: time.Second},
				Rules: map[string]metrics.Policy{
					"total": {Gauge: metrics.Sum, TTL: time.Second}, "low": {Gauge: metrics.Min}, "high": {Gauge: metrics.Max},
				},
			}
			out, _, err := metrics.Parse([]byte(input), metrics.Text, parseLimits, options, nil)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		for _, value := range []int{-5, 2, -1} {
			if err := st.Apply(t.Context(), "a", batch(value)); err != nil {
				t.Fatal(err)
			}
		}
		want := map[string]float64{"total": -4, "low": -5, "high": 2}
		for _, f := range snapshot(t, st, "a") {
			if f.Series[0].Value != want[f.Name] {
				t.Fatalf("%s = %v", f.Name, f.Series[0].Value)
			}
		}
		time.Sleep(time.Second)
		if got := snapshot(t, st, "a"); len(got) != 2 {
			t.Fatalf("snapshot must hide expired data before sweep: %v", got)
		}
		if err := st.Apply(t.Context(), "a", batch(10)); err != nil {
			t.Fatal(err)
		}
		for _, f := range snapshot(t, st, "a") {
			if f.Name == "total" && f.Series[0].Value != 10 {
				t.Fatalf("expired value carried over: %v", f.Series[0].Value)
			}
		}
		time.Sleep(time.Second)
		// The push above reclaimed the first expired total early; the sweep
		// reports it together with the second expiry.
		if removed := st.Expire(time.Now()); removed != 2 || st.ActiveSeries() != 2 {
			t.Fatalf("removed %d, retained %d", removed, st.ActiveSeries())
		}
	})
}

func TestExpiredFamilyDoesNotPinSchemaBeforeSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 16, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		parseWith := func(text string, policy metrics.Policy) []metrics.Family {
			t.Helper()
			limits := parseLimits
			limits.MaxBuckets = 4
			out, _, err := metrics.Parse([]byte(text), metrics.Text, limits, metrics.Policies{Default: policy}, nil)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		hist := func(le string) string {
			return "# TYPE h histogram\nh_bucket{le=\"" + le + "\"} 1\nh_bucket{le=\"+Inf\"} 1\nh_sum 1\nh_count 1\n"
		}
		expiring := metrics.Policy{Histogram: metrics.Delta, TTL: time.Second}
		if err := st.Apply(t.Context(), "a", parseWith(hist("1"), expiring)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if err := st.Apply(t.Context(), "a", parseWith(hist("2"), expiring)); err != nil {
			t.Fatalf("new bucket schema after expiry: %v", err)
		}
		time.Sleep(time.Second)
		if err := st.Apply(t.Context(), "a", parseWith("# TYPE h_count gauge\nh_count 3\n", metrics.Policy{})); err != nil {
			t.Fatalf("expired histogram still reserves its component names: %v", err)
		}
		if got := st.ActiveSeries(); got != 1 {
			t.Fatalf("active series = %d, want only the gauge", got)
		}
		if removed := st.Expire(time.Now()); removed != 8 {
			t.Fatalf("expired = %d, want both histogram generations (2 x 4 series)", removed)
		}
	})
}

func TestSameKeyIsCommittedOnceAndResetClearsKeys(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 10, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim, "b": lim})
	data := "# TYPE c_total counter\nc_total 5\n"
	batch := parse(t, data)
	req := Request{Key: "run-1", Digest: sha256.Sum256([]byte(data)), TTL: time.Minute, MaxKeys: 1}
	var committed atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			replayed, err := st.Push(t.Context(), "a", batch, req)
			if err != nil {
				t.Errorf("push: %v", err)
			} else if !replayed {
				committed.Add(1)
			}
		})
	}
	wg.Wait()
	if committed.Load() != 1 || snapshot(t, st, "a")[0].Series[0].Value != 5 {
		t.Fatalf("got %d commits", committed.Load())
	}
	if _, err := st.Push(t.Context(), "b", batch, req); !errors.Is(err, ErrQuota) {
		t.Fatalf("global key cap error = %v", err)
	}
	if err := st.Reset("a"); err != nil {
		t.Fatal(err)
	}
	if replay, err := st.Push(t.Context(), "b", batch, req); err != nil || replay {
		t.Fatalf("key after reset = %v, %v", replay, err)
	}
	if len(snapshot(t, st, "a")) != 0 {
		t.Fatal("reset retained series")
	}
}

func TestKeyExpiryAndRejectedBatchDoesNotReserveKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 1, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		req := Request{Key: "run", TTL: time.Second, MaxKeys: 1}
		bad := parse(t, "# TYPE one gauge\none 1\n# TYPE two gauge\ntwo 2\n")
		if _, err := st.Push(t.Context(), "a", bad, req); !errors.Is(err, ErrQuota) {
			t.Fatalf("rejection = %v", err)
		}
		if replay, err := st.CheckRequest("a", req); err != nil || replay {
			t.Fatalf("rejected batch reserved the key: %v, %v", replay, err)
		}
		good := parse(t, "# TYPE c_total counter\nc_total 2\n")
		if _, err := st.Push(t.Context(), "a", good, req); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		req.Digest = sha256.Sum256([]byte("different"))
		if replay, err := st.Push(t.Context(), "a", good, req); err != nil || replay {
			t.Fatalf("key after expiry = %v, %v", replay, err)
		}
		if got := snapshot(t, st, "a")[0].Series[0].Value; got != 4 {
			t.Fatalf("push after expiry = %v", got)
		}
	})
}

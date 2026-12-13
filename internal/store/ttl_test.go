package store

import (
	"crypto/sha256"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// TestPushScansOnlyDueFamiliesOnce checks that a push before any expiry is
// due does not scan series, and once something is due scans each touched
// family once, even for a histogram reached through several wire names. The
// hook is package state, so this test does not run in parallel.
func TestPushScansOnlyDueFamiliesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		scans := map[string]int{}
		testHookScan = func(family string) {
			mu.Lock()
			scans[family]++
			mu.Unlock()
		}
		defer func() { testHookScan = nil }()
		lim := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
		st := New(lim, map[string]Limits{"a": lim})
		policy := metrics.Policy{Gauge: metrics.Latest, Histogram: metrics.Delta, TTL: time.Minute}
		hist := "# TYPE h histogram\nh_bucket{le=\"+Inf\"} 1\nh_sum 1\nh_count 1\n"
		push := func(text string) {
			t.Helper()
			if err := st.Apply(t.Context(), "a", parsePolicy(t, text, policy)); err != nil {
				t.Fatal(err)
			}
		}
		push(hist + "# TYPE g gauge\ng 1\n")
		time.Sleep(59 * time.Second)
		push(hist + "# TYPE g gauge\ng 2\n")
		if len(scans) != 0 {
			t.Fatalf("pushes before expiry scanned %v", scans)
		}
		time.Sleep(time.Minute) // the first push's state is due
		push(hist)
		if len(scans) != 1 || scans["h"] != 1 {
			t.Fatalf("due push scanned %v, want h once", scans)
		}
		checkInvariants(t, st)
	})
}

// TestRetryKeysDoNotForceScans checks that a due retry key alone does not
// make pushes scan families.
func TestRetryKeysDoNotForceScans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scanned := 0
		testHookScan = func(string) { scanned++ }
		defer func() { testHookScan = nil }()
		lim := Limits{MaxSeries: 8, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		req := Request{Key: "k", Digest: sha256.Sum256([]byte("k")), TTL: time.Second, MaxKeys: 4}
		if _, err := st.Push(t.Context(), "a", parse(t, "# TYPE g gauge\ng 1\n"), req); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		apply(t, st, "a", "# TYPE g gauge\ng 2\n")
		if scanned != 0 {
			t.Fatalf("a due key caused %d scans", scanned)
		}
		if st.Expire(time.Now()); st.keyCount != 0 {
			t.Fatalf("sweep left %d keys", st.keyCount)
		}
	})
}

func TestTTLBoundaries(t *testing.T) {
	t.Parallel()
	policy := metrics.Policy{Gauge: metrics.Latest, TTL: time.Minute}
	for _, tt := range []struct {
		name    string
		elapsed time.Duration
		visible bool
	}{
		{"one nanosecond before", time.Minute - time.Nanosecond, true},
		{"exactly at", time.Minute, false},
		{"after", time.Minute + time.Second, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				lim := Limits{MaxSeries: 4, MaxBytes: 4096}
				st := New(lim, map[string]Limits{"a": lim})
				if err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE g gauge\ng 1\n", policy)); err != nil {
					t.Fatal(err)
				}
				time.Sleep(tt.elapsed)
				if got := len(snapshot(t, st, "a")) == 1; got != tt.visible {
					t.Fatalf("visible = %v, want %v", got, tt.visible)
				}
				expired := st.Expire(time.Now())
				if (expired == 0) != tt.visible || (st.ActiveSeries() == 1) != tt.visible {
					t.Fatalf("sweep expired %d, active %d", expired, st.ActiveSeries())
				}
				// A second sweep releases nothing twice.
				if again := st.Expire(time.Now()); again != 0 {
					t.Fatalf("second sweep expired %d", again)
				}
				checkInvariants(t, st)
			})
		})
	}
}

func TestPushBeforeSweepRevivesSeries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 4, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		delta := metrics.Policy{Counter: metrics.Delta, TTL: time.Minute}
		push := func(v int) {
			t.Helper()
			text := fmt.Sprintf("# TYPE c_total counter\nc_total %d\n", v)
			if err := st.Apply(t.Context(), "a", parsePolicy(t, text, delta)); err != nil {
				t.Fatal(err)
			}
		}
		push(5)
		time.Sleep(2 * time.Minute)
		// The expired total is reclaimed by the push, not added to.
		push(3)
		if got := value(t, st, "a"); got != 3 {
			t.Fatalf("value after expiry = %v, want 3", got)
		}
		if expired := st.Expire(time.Now()); expired != 1 {
			t.Fatalf("Expire reported %d, want the series the push reclaimed", expired)
		}
		checkInvariants(t, st)
	})
}

func TestSourceExpiresWhileAggregateLives(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 4, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		cumulative := metrics.Policy{Counter: metrics.Cumulative, DropLabels: []string{"pod"}, TTL: time.Minute}
		push := func(pod string, total int) {
			t.Helper()
			text := fmt.Sprintf("# TYPE c_total counter\nc_total{pod=%q} %d\n", pod, total)
			if err := st.Apply(t.Context(), "a", parsePolicy(t, text, cumulative)); err != nil {
				t.Fatal(err)
			}
		}
		push("p1", 10)
		push("p2", 5)
		time.Sleep(45 * time.Second)
		push("p2", 7) // aggregate and p2 stay alive; p1 does not
		time.Sleep(30 * time.Second)
		// The push reclaims p1 before staging; a returning p1 counts in full.
		push("p1", 4)
		if got := value(t, st, "a"); got != 21 {
			t.Fatalf("total = %v, want 10+5+2+4", got)
		}
		_, families, err := st.Status("a")
		if err != nil || families[0].Sources != 2 {
			t.Fatalf("status = %+v, %v", families, err)
		}
		checkInvariants(t, st)
	})
}

func TestKeyExpiresBeforeSeriesAndSchemaAfterExpiry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 8, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		hist := metrics.Policy{Histogram: metrics.Delta, TTL: time.Hour}
		layout := func(boundary string) []metrics.Family {
			text := fmt.Sprintf("# TYPE h histogram\nh_bucket{le=%q} 1\nh_bucket{le=\"+Inf\"} 1\nh_sum 1\nh_count 1\n", boundary)
			return parsePolicy(t, text, hist)
		}
		req := Request{Key: "k", Digest: sha256.Sum256([]byte("k")), TTL: time.Minute, MaxKeys: 4}
		if _, err := st.Push(t.Context(), "a", layout("1"), req); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Minute)
		st.Expire(time.Now())
		if st.keyCount != 0 || st.ActiveSeries() != 4 {
			t.Fatalf("keys %d, series %d after the key expired", st.keyCount, st.ActiveSeries())
		}
		// The same key is new again, and now commits.
		if replay, err := st.Push(t.Context(), "a", layout("1"), req); replay || err != nil {
			t.Fatalf("reused key = %v, %v", replay, err)
		}
		if err := st.Apply(t.Context(), "a", layout("2")); err == nil {
			t.Fatal("a live family accepted a different bucket layout")
		}
		time.Sleep(2 * time.Hour)
		if err := st.Apply(t.Context(), "a", layout("2")); err != nil {
			t.Fatalf("new layout after expiry = %v", err)
		}
		checkInvariants(t, st)
		if _, err := st.Delete("a", nil); err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, st)
		if err := st.Reset("a"); err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, st)
	})
}

func TestConcurrentPushScrapeAndSweep(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 512, MaxBytes: 1 << 20}
	st := New(lim, map[string]Limits{"a": lim, "b": lim})
	policy := metrics.Policy{Counter: metrics.Cumulative, DropLabels: []string{"pod"}, TTL: time.Millisecond}
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 100 {
				group := []string{"a", "b"}[w%2]
				text := fmt.Sprintf("# TYPE c_total counter\nc_total{pod=\"%d\",k=\"%d\"} %d\n", w, i%7, i)
				_ = st.Apply(t.Context(), group, parsePolicy(t, text, policy))
				_, _ = st.Snapshot(group)
			}
		})
	}
	wg.Go(func() {
		for range 200 {
			st.Expire(time.Now())
			_, _, _ = st.Status("a")
		}
	})
	wg.Wait()
	checkInvariants(t, st)
}

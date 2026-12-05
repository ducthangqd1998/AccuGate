package store

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func parseMode(t *testing.T, text string, policy metrics.Policy) []metrics.Family {
	t.Helper()
	limits := parseLimits
	limits.MaxBuckets = 4
	out, _, err := metrics.ParsePush([]byte(text), limits, metrics.Policies{Default: policy})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func value(t *testing.T, st *Store, group string) float64 {
	t.Helper()
	got := snapshot(t, st, group)
	if len(got) != 1 || len(got[0].Series) != 1 {
		t.Fatalf("snapshot = %+v", got)
	}
	return got[0].Series[0].Value
}

func TestLatestCounterReplaces(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim})
	policy := metrics.Policy{Counter: metrics.Latest}
	for _, v := range []int{10, 4, 7} {
		if err := st.Apply(t.Context(), "a", parseMode(t, fmt.Sprintf("# TYPE c_total counter\nc_total %d\n", v), policy)); err != nil {
			t.Fatal(err)
		}
	}
	if got := value(t, st, "a"); got != 7 {
		t.Fatalf("latest counter = %v", got)
	}
}

func TestCumulativeCounterAddsIncreasesPerSource(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim})
	policy := metrics.Policy{Counter: metrics.Cumulative, DropLabels: []string{"pod"}}
	push := func(pod string, total int) {
		t.Helper()
		text := fmt.Sprintf("# TYPE c_total counter\nc_total{pod=%q,job=\"x\"} %d\n", pod, total)
		if err := st.Apply(t.Context(), "a", parseMode(t, text, policy)); err != nil {
			t.Fatal(err)
		}
	}
	push("p1", 10) // first total counts fully: 10
	push("p2", 5)  // new source: 15
	push("p1", 12) // +2: 17
	push("p1", 3)  // restart, counts 3: 20
	push("p2", 5)  // unchanged: 20
	if got := value(t, st, "a"); got != 20 {
		t.Fatalf("cumulative total = %v, want 20", got)
	}
	both := "# TYPE c_total counter\nc_total{pod=\"p1\",job=\"x\"} 4\nc_total{pod=\"p2\",job=\"x\"} 9\n"
	if err := st.Apply(t.Context(), "a", parseMode(t, both, policy)); err != nil {
		t.Fatalf("two sources of one series in a batch: %v", err)
	}
	if got := value(t, st, "a"); got != 25 {
		t.Fatalf("after a two-source batch = %v, want 25 (+1 +4)", got)
	}
}

func TestCumulativeHistogramDetectsReset(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 16, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim})
	policy := metrics.Policy{Histogram: metrics.Cumulative}
	hist := func(low, total int, sum float64) string {
		return fmt.Sprintf("# TYPE h histogram\nh_bucket{le=\"1\"} %d\nh_bucket{le=\"+Inf\"} %d\nh_sum %g\nh_count %d\n", low, total, sum, total)
	}
	for _, text := range []string{hist(1, 2, 3), hist(3, 5, 8), hist(1, 1, 0.5)} {
		if err := st.Apply(t.Context(), "a", parseMode(t, text, policy)); err != nil {
			t.Fatal(err)
		}
	}
	got := snapshot(t, st, "a")[0].Series[0].Hist
	// 2 + (5-2) + 1 after the reset; buckets 1 + 2 + 1.
	if got.Count != 6 || got.Buckets[0].Count != 4 || got.Sum != 8.5 {
		t.Fatalf("cumulative histogram = %+v", got)
	}
}

func TestCumulativeSourcesExpireAndCountTowardQuota(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 8, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		ttl := metrics.Policy{Counter: metrics.Cumulative, DropLabels: []string{"pod"}, TTL: time.Minute}
		push := func(pod string, total int) {
			t.Helper()
			text := fmt.Sprintf("# TYPE c_total counter\nc_total{pod=%q} %d\n", pod, total)
			if err := st.Apply(t.Context(), "a", parseMode(t, text, ttl)); err != nil {
				t.Fatal(err)
			}
		}
		push("p1", 10)
		before := st.Usage()[0].Bytes
		push("p2", 1)
		if after := st.Usage()[0].Bytes; after <= before {
			t.Fatalf("a new source did not add bytes: %d -> %d", before, after)
		}
		time.Sleep(40 * time.Second)
		push("p2", 2) // keeps the series and p2 alive; p1 goes quiet
		time.Sleep(30 * time.Second)
		st.Expire(time.Now())
		if got := st.Usage()[0].Bytes; got != before {
			t.Fatalf("expired source not released: %d bytes, want %d", got, before)
		}
		push("p1", 10) // forgotten source: counts its total again
		if got := value(t, st, "a"); got != 22 {
			t.Fatalf("total after source expiry = %v, want 22", got)
		}
	})
}

func TestModeChangeConflicts(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim})
	text := "# TYPE c_total counter\nc_total 1\n"
	if err := st.Apply(t.Context(), "a", parseMode(t, text, metrics.Policy{Counter: metrics.Delta})); err != nil {
		t.Fatal(err)
	}
	if err := st.Apply(t.Context(), "a", parseMode(t, text, metrics.Policy{Counter: metrics.Latest})); err == nil {
		t.Fatal("pushing a live family with another mode was accepted")
	}
}

func TestSummaryLatestAndUntypedSum(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 16, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim})
	policy := metrics.Policy{Summary: metrics.Latest, Untyped: metrics.Sum}
	summary := func(count int, p50 float64) string {
		return fmt.Sprintf("# TYPE s summary\ns{quantile=\"0.5\"} %g\ns_sum 1\ns_count %d\nu 2\n", p50, count)
	}
	for _, text := range []string{summary(3, 0.2), summary(5, 0.4)} {
		if err := st.Apply(t.Context(), "a", parseMode(t, text, policy)); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range snapshot(t, st, "a") {
		switch f.Name {
		case "s":
			if got := f.Series[0].Summary; got.Count != 5 || got.Quantiles[0].Value != 0.4 {
				t.Fatalf("summary = %+v", got)
			}
		case "u":
			if f.Series[0].Value != 4 {
				t.Fatalf("untyped sum = %v", f.Series[0].Value)
			}
		}
	}
	if got := st.ActiveSeries(); got != 4 {
		t.Fatalf("active series = %d, want 3 summary series and 1 untyped", got)
	}
	if err := st.Apply(t.Context(), "a", parseMode(t, "# TYPE s_count gauge\ns_count 1\n", metrics.Policy{})); err == nil {
		t.Fatal("a gauge reused a summary component name")
	}
}

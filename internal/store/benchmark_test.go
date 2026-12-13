package store

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

var benchLimits = metrics.Limits{
	MaxSamples: 1 << 20, MaxLabelsPerSeries: 8, MaxLabelValueBytes: 64, MaxNameBytes: 64, MaxHelpBytes: 128, MaxBuckets: 8,
}

func benchParse(b *testing.B, text string, policy metrics.Policy) []metrics.Family {
	b.Helper()
	batch, _, err := metrics.Parse([]byte(text), metrics.Text, benchLimits, metrics.Policies{Default: policy}, nil)
	if err != nil {
		b.Fatal(err)
	}
	return batch
}

// benchSeries renders n series of one family. Gauges and counters take one
// line each; a histogram takes a +Inf bucket, a sum and a count per series.
func benchSeries(kind string, n int, value int) string {
	var sb strings.Builder
	switch kind {
	case "gauge":
		sb.WriteString("# TYPE m gauge\n")
		for i := range n {
			fmt.Fprintf(&sb, "m{slot=\"%d\"} %d\n", i, value)
		}
	case "histogram":
		sb.WriteString("# TYPE m histogram\n")
		for i := range n {
			fmt.Fprintf(&sb, "m_bucket{slot=\"%d\",le=\"+Inf\"} %d\nm_sum{slot=\"%d\"} 1\nm_count{slot=\"%d\"} %d\n", i, value, i, i, value)
		}
	case "cumulative":
		// Two sources per exported series, merged by dropping pod.
		sb.WriteString("# TYPE m counter\n")
		for i := range n {
			fmt.Fprintf(&sb, "m{slot=\"%d\",pod=\"a\"} %d\nm{slot=\"%d\",pod=\"b\"} %d\n", i, value, i, value)
		}
	}
	return sb.String()
}

// BenchmarkSingleUpdateTTL measures one push that updates a single series of
// a large family, with TTL off and at one hour, when nothing has expired and
// when expired state is due for reclaiming.
func BenchmarkSingleUpdateTTL(b *testing.B) {
	for _, kind := range []string{"gauge", "histogram", "cumulative"} {
		for _, size := range []int{100, 10_000, 40_000} {
			for _, ttl := range []time.Duration{0, time.Hour} {
				name := fmt.Sprintf("%s/series=%d/ttl=%s", kind, size, ttl)
				b.Run(name, func(b *testing.B) { benchUpdate(b, kind, size, ttl, false) })
			}
			b.Run(fmt.Sprintf("%s/series=%d/ttl=due", kind, size), func(b *testing.B) { benchUpdate(b, kind, size, time.Hour, true) })
		}
	}
}

func benchUpdate(b *testing.B, kind string, size int, ttl time.Duration, due bool) {
	policy := metrics.Policy{
		Gauge: metrics.Latest, Histogram: metrics.Delta, Counter: metrics.Cumulative, TTL: ttl,
	}
	if kind == "cumulative" {
		policy.DropLabels = []string{"pod"}
	}
	limits := Limits{MaxSeries: 4 * size, MaxBytes: 1 << 30}
	st := New(limits, map[string]Limits{"a": limits})
	ctx := b.Context()
	if err := st.Apply(ctx, "a", benchParse(b, benchSeries(kind, size, 1), policy)); err != nil {
		b.Fatal(err)
	}
	if due {
		// Mark the group as due without expiring anything, which forces the
		// touched family to be scanned on every push, as when a series of the
		// family is about to expire.
		st.groups["a"].nextRecordExpiry = time.Now().Add(-time.Second)
	}
	var update string
	switch kind {
	case "gauge":
		update = "# TYPE m gauge\nm{slot=\"0\"} 2\n"
	case "histogram":
		update = "# TYPE m histogram\nm_bucket{slot=\"0\",le=\"+Inf\"} 1\nm_sum{slot=\"0\"} 1\nm_count{slot=\"0\"} 1\n"
	case "cumulative":
		update = "# TYPE m counter\nm{slot=\"0\",pod=\"a\"} 1\n"
	}
	batch := benchParse(b, update, policy)
	before := st.Usage()[0].Series
	b.ReportAllocs()
	for b.Loop() {
		if due {
			st.groups["a"].nextRecordExpiry = time.Now().Add(-time.Second)
		}
		if err := st.Apply(ctx, "a", batch); err != nil {
			b.Fatal(err)
		}
	}
	if after := st.Usage()[0].Series; after != before {
		b.Fatalf("series changed from %d to %d", before, after)
	}
}

// BenchmarkSnapshot measures capturing a group of 40,000 series and writing
// the snapshot file, and reading it back and restoring it, reporting the
// file size and how long the capture holds the group's lock.
func BenchmarkSnapshot(b *testing.B) {
	for _, kind := range []string{"gauge", "cumulative"} {
		policy := metrics.Policy{Gauge: metrics.Latest, Counter: metrics.Cumulative, TTL: time.Hour}
		if kind == "cumulative" {
			policy.DropLabels = []string{"pod"}
		}
		limits := Limits{MaxSeries: 1 << 20, MaxBytes: 1 << 30}
		st := New(limits, map[string]Limits{"a": limits})
		if err := st.Apply(b.Context(), "a", benchParse(b, benchSeries(kind, 40_000, 1), policy)); err != nil {
			b.Fatal(err)
		}
		path := b.TempDir() + "/state.snapshot"
		b.Run(kind+"/write", func(b *testing.B) {
			var size int64
			var locked time.Duration
			for b.Loop() {
				start := time.Now()
				cp := st.Checkpoint(samePolicy, start)
				locked += time.Since(start)
				var err error
				if size, err = WriteCheckpointFile(path, cp); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size), "file-bytes")
			b.ReportMetric(float64(locked.Nanoseconds())/float64(b.N), "capture-ns/op")
		})
		b.Run(kind+"/restore", func(b *testing.B) {
			for b.Loop() {
				cp, err := ReadCheckpointFile(path, 1<<30)
				if err != nil {
					b.Fatal(err)
				}
				fresh := New(limits, map[string]Limits{"a": limits})
				if n, err := fresh.Restore(cp, time.Now(), 0, samePolicy, nil); err != nil || n != 40_000 {
					b.Fatalf("restore = %d, %v", n, err)
				}
			}
		})
	}
}

package store

import (
	"bytes"
	"testing"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protodelim"
)

func nativePush(t *testing.T, policy metrics.Policy, schema int32, count uint64, offset int32, deltas ...int64) []metrics.Family {
	t.Helper()
	family := &dto.MetricFamily{
		Name: new("rpc_seconds"), Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{Histogram: &dto.Histogram{
			SampleCount: new(count), SampleSum: new(float64(count)), Schema: new(schema),
			PositiveSpan:  []*dto.BucketSpan{{Offset: new(offset), Length: new(uint32(len(deltas)))}},
			PositiveDelta: deltas,
		}}},
	}
	var buf bytes.Buffer
	if _, err := protodelim.MarshalTo(&buf, family); err != nil {
		t.Fatal(err)
	}
	limits := parseLimits
	limits.MaxBuckets = 8
	out, _, err := metrics.Parse(buf.Bytes(), metrics.Protobuf, limits, metrics.Policies{Default: policy}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestNativeHistogramModes(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"delta": lim, "cumulative": lim})
	delta := metrics.Policy{Histogram: metrics.Delta}
	if err := st.Apply(t.Context(), "delta", nativePush(t, delta, 2, 2, 0, 2)); err != nil {
		t.Fatal(err)
	}
	before := st.Usage()[1].Bytes
	if err := st.Apply(t.Context(), "delta", nativePush(t, delta, 2, 3, 1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	got := snapshot(t, st, "delta")[0].Series[0].Hist
	want := []metrics.NativeBucket{{Index: 0, Count: 2}, {Index: 1, Count: 1}, {Index: 2, Count: 2}}
	if got.Count != 5 || len(got.Native.Positive) != 3 || got.Native.Positive[2] != want[2] {
		t.Fatalf("merged native = %+v %+v", got, got.Native)
	}
	if after := st.Usage()[1].Bytes; after != before+24 || st.Usage()[1].Series != 1 {
		t.Fatalf("usage after two new buckets: %d -> %d bytes, %d series", before, after, st.Usage()[1].Series)
	}
	// A finer schema merges at the stored, coarser schema: bucket 0 at
	// schema 3 lies within bucket 0 at schema 2.
	if err := st.Apply(t.Context(), "delta", nativePush(t, delta, 3, 1, 0, 1)); err != nil {
		t.Fatalf("schema change: %v", err)
	}
	got = snapshot(t, st, "delta")[0].Series[0].Hist
	if got.Count != 6 || got.Native.Schema != 2 || got.Native.Positive[0] != (metrics.NativeBucket{Index: 0, Count: 3}) {
		t.Fatalf("merged across schemas = %+v %+v", got, got.Native)
	}

	cumulative := metrics.Policy{Histogram: metrics.Cumulative}
	for _, push := range []struct {
		count  uint64
		deltas []int64
	}{{2, []int64{2}}, {5, []int64{5}}, {1, []int64{1}}} {
		if err := st.Apply(t.Context(), "cumulative", nativePush(t, cumulative, 0, push.count, 0, push.deltas...)); err != nil {
			t.Fatal(err)
		}
	}
	// 2 + (5-2) + 1 after the restart.
	if got := snapshot(t, st, "cumulative")[0].Series[0].Hist; got.Count != 6 || got.Native.Positive[0].Count != 6 {
		t.Fatalf("cumulative native = %+v %+v", got, got.Native)
	}
}

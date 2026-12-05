package metrics

import (
	"bytes"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"google.golang.org/protobuf/proto"
)

var nativeLimits = func() Limits {
	limits := testLimits
	limits.MaxBuckets = 8
	limits.MaxSamples = 32
	return limits
}()

func nativeFamily(h *dto.Histogram) *dto.MetricFamily {
	return &dto.MetricFamily{
		Name: new("rpc_seconds"), Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{Histogram: h}},
	}
}

func sampleNative() *dto.Histogram {
	return &dto.Histogram{
		SampleCount: proto.Uint64(5), SampleSum: new(2.5),
		Schema: proto.Int32(3), ZeroThreshold: new(1e-128), ZeroCount: proto.Uint64(1),
		PositiveSpan:  []*dto.BucketSpan{{Offset: proto.Int32(0), Length: proto.Uint32(2)}, {Offset: proto.Int32(2), Length: proto.Uint32(1)}},
		PositiveDelta: []int64{1, 1, -1},
	}
}

func TestSpanRoundTrip(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		var buckets []NativeBucket
		index := int32(rng.IntN(20) - 10)
		for range rng.IntN(12) {
			index += int32(rng.IntN(4)) + 1
			buckets = append(buckets, NativeBucket{Index: index, Count: uint64(rng.IntN(9)) + 1})
		}
		spans, deltas := encodeSpans(buckets)
		got, err := decodeSpans(spans, deltas)
		if err != nil || !reflect.DeepEqual(got, buckets) {
			t.Fatalf("round trip of %v = %v, %v", buckets, got, err)
		}
	}
}

func TestParseNativeHistogram(t *testing.T) {
	t.Parallel()
	policies := Policies{Default: Policy{Histogram: Delta}}
	batch, count, err := Parse(encodeProtobuf(t, nativeFamily(sampleNative())), Protobuf, nativeLimits, policies, nil)
	if err != nil {
		t.Fatal(err)
	}
	hist := batch[0].Series[0].Hist
	want := &Native{Schema: 3, ZeroThreshold: 1e-128, ZeroCount: 1,
		Positive: []NativeBucket{{0, 1}, {1, 2}, {4, 1}}}
	if count != 6 || len(hist.Buckets) != 0 || !reflect.DeepEqual(hist.Native, want) {
		t.Fatalf("native histogram = %+v (count %d), want %+v", hist, count, want)
	}

	var buf bytes.Buffer
	if err := Write(&buf, batch, Protobuf); err != nil {
		t.Fatal(err)
	}
	decoded := &dto.MetricFamily{}
	if err := expfmt.NewDecoder(&buf, expfmt.FmtProtoDelim).Decode(decoded); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(decoded.Metric[0].Histogram, sampleNative()) {
		t.Fatalf("protobuf exposition = %v", decoded.Metric[0].Histogram)
	}

	buf.Reset()
	if err := Write(&buf, batch, Text); err != nil {
		t.Fatal(err)
	}
	if want := "# TYPE rpc_seconds histogram\nrpc_seconds_bucket{le=\"+Inf\"} 5\nrpc_seconds_sum 2.5\nrpc_seconds_count 5\n"; buf.String() != want {
		t.Fatalf("text exposition = %q, want %q", buf.String(), want)
	}
}

func TestEmptyNativeHistogramStaysNative(t *testing.T) {
	t.Parallel()
	empty := &dto.Histogram{SampleCount: proto.Uint64(0), SampleSum: proto.Float64(0), Schema: proto.Int32(0),
		PositiveSpan: []*dto.BucketSpan{{Offset: proto.Int32(0), Length: proto.Uint32(0)}}}
	batch, _, err := Parse(encodeProtobuf(t, nativeFamily(empty)), Protobuf, nativeLimits, Policies{Default: Policy{Histogram: Latest}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := Write(&buf, batch, Protobuf); err != nil {
		t.Fatal(err)
	}
	decoded := &dto.MetricFamily{}
	if err := expfmt.NewDecoder(&buf, expfmt.FmtProtoDelim).Decode(decoded); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if spans := decoded.Metric[0].Histogram.PositiveSpan; len(spans) != 1 {
		t.Fatalf("empty native histogram lost its marker span: %v", decoded.Metric[0].Histogram)
	}
}

func TestInvalidNativeHistograms(t *testing.T) {
	t.Parallel()
	policies := Policies{Default: Policy{Histogram: Delta}}
	for _, tt := range []struct {
		name   string
		mutate func(*dto.Histogram)
		reason string
	}{
		{"schema too high", func(h *dto.Histogram) { h.Schema = proto.Int32(9) }, "schema"},
		{"custom buckets", func(h *dto.Histogram) { h.Schema = proto.Int32(-53) }, "schema"},
		{"negative threshold", func(h *dto.Histogram) { h.ZeroThreshold = proto.Float64(-1) }, "zero threshold"},
		{"missing delta", func(h *dto.Histogram) { h.PositiveDelta = h.PositiveDelta[:2] }, "disagree"},
		{"extra delta", func(h *dto.Histogram) { h.PositiveDelta = append(h.PositiveDelta, 1) }, "disagree"},
		{"negative bucket", func(h *dto.Histogram) { h.PositiveDelta = []int64{1, -2, 1} }, "non-negative"},
		{"overlapping spans", func(h *dto.Histogram) { h.PositiveSpan[1].Offset = proto.Int32(-1) }, "overlap"},
		{"count below buckets", func(h *dto.Histogram) { h.SampleCount = proto.Uint64(4) }, "less than"},
		{"float buckets", func(h *dto.Histogram) { h.PositiveDelta, h.PositiveCount = nil, []float64{1, 2, 1} }, "float"},
		{"too many buckets", func(h *dto.Histogram) {
			h.PositiveSpan = []*dto.BucketSpan{{Offset: proto.Int32(0), Length: proto.Uint32(9)}}
			h.PositiveDelta = []int64{1, 0, 0, 0, 0, 0, 0, 0, 0}
			h.SampleCount = proto.Uint64(10)
		}, "bucket limit"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := sampleNative()
			tt.mutate(h)
			_, _, err := Parse(encodeProtobuf(t, nativeFamily(h)), Protobuf, nativeLimits, policies, nil)
			if err == nil || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("error = %v, want %q", err, tt.reason)
			}
		})
	}
}

func TestNativeAddAndIncrease(t *testing.T) {
	t.Parallel()
	dist := func(count uint64, zero uint64, buckets ...NativeBucket) *Distribution {
		return &Distribution{Count: count, Native: &Native{Schema: 1, ZeroCount: zero, Positive: buckets}}
	}
	a := dist(3, 1, NativeBucket{0, 1}, NativeBucket{2, 1})
	b := dist(4, 0, NativeBucket{1, 2}, NativeBucket{2, 2})
	sum, ok := a.Add(b)
	if !ok || !reflect.DeepEqual(sum, dist(7, 1, NativeBucket{0, 1}, NativeBucket{1, 2}, NativeBucket{2, 3})) {
		t.Fatalf("sum = %+v", sum.Native)
	}
	inc := Increase(sum, a)
	if !reflect.DeepEqual(inc, dist(4, 0, NativeBucket{1, 2}, NativeBucket{2, 2})) {
		t.Fatalf("increase = %+v %+v", inc, inc.Native)
	}
	lostBucket := dist(5, 1, NativeBucket{2, 4})
	if got := Increase(lostBucket, a); !reflect.DeepEqual(got, lostBucket) {
		t.Fatalf("a vanished bucket is a reset; increase = %+v", got.Native)
	}
	otherThreshold := dist(9, 1, NativeBucket{0, 8})
	otherThreshold.Native.ZeroThreshold = 0.5
	if Mergeable(a, otherThreshold) {
		t.Fatal("different zero thresholds reported mergeable")
	}
}

func TestNativeSchemaReconciliation(t *testing.T) {
	t.Parallel()
	native := func(schema int32, count uint64, buckets ...NativeBucket) *Distribution {
		return &Distribution{Count: count, Native: &Native{Schema: schema, Positive: buckets, Negative: buckets}}
	}
	// At schema 1 the base is sqrt(2): bucket 1 is (1, 1.41] and bucket 2 is
	// (1.41, 2], which together form bucket 1, (1, 2], at schema 0.
	fine := native(1, 21, NativeBucket{-1, 1}, NativeBucket{0, 2}, NativeBucket{1, 3}, NativeBucket{2, 4}, NativeBucket{3, 5}, NativeBucket{4, 6})
	want := []NativeBucket{{0, 3}, {1, 7}, {2, 11}}
	if got := fine.downscaled(0); !reflect.DeepEqual(got.Native.Positive, want) || !reflect.DeepEqual(got.Native.Negative, want) {
		t.Fatalf("downscaled = %+v", got.Native)
	}
	if fine.Native.Schema != 1 || len(fine.Native.Positive) != 6 {
		t.Fatal("downscaling changed its input")
	}
	extreme := downscaleBuckets([]NativeBucket{{math.MinInt32, 1}, {math.MaxInt32, 1}}, 8)
	if extreme[0].Index >= 0 || extreme[1].Index <= 0 {
		t.Fatalf("extreme indexes = %+v", extreme)
	}

	coarse := native(0, 4, NativeBucket{1, 4})
	if !Mergeable(fine, coarse) {
		t.Fatal("schemas 1 and 0 must be mergeable")
	}
	sum, ok := fine.Add(coarse)
	if !ok || sum.Native.Schema != 0 || sum.Count != 25 ||
		!reflect.DeepEqual(sum.Native.Positive, []NativeBucket{{0, 3}, {1, 11}, {2, 11}}) {
		t.Fatalf("sum = %+v %+v", sum, sum.Native)
	}
	// A producer that lowered its schema between two running totals.
	later := native(0, 30, NativeBucket{0, 4}, NativeBucket{1, 13}, NativeBucket{2, 13})
	inc := Increase(later, fine)
	if inc.Count != 9 || inc.Native.Schema != 0 ||
		!reflect.DeepEqual(inc.Native.Positive, []NativeBucket{{0, 1}, {1, 6}, {2, 2}}) {
		t.Fatalf("increase across a schema change = %+v %+v", inc, inc.Native)
	}
	// A bucket that shrank after reconciliation is a restart.
	restarted := native(0, 22, NativeBucket{1, 22})
	if got := Increase(restarted, fine); !reflect.DeepEqual(got, restarted) {
		t.Fatalf("restart across a schema change = %+v", got.Native)
	}
}

func FuzzParseProtobuf(f *testing.F) {
	name, help := "c_total", "Count."
	counter := dto.MetricType_COUNTER
	value := 2.5
	f.Add(encodeProtobuf(f, nativeFamily(sampleNative())))
	f.Add(encodeProtobuf(f, &dto.MetricFamily{Name: &name, Help: &help, Type: &counter,
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: &value}}}}))
	limits := testLimits
	limits.MaxBuckets = 16
	policies := Policies{Default: Policy{Counter: Delta, Histogram: Delta, Gauge: Latest, Summary: Latest, Untyped: Latest}}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		batch, _, err := Parse(data, Protobuf, limits, policies, nil)
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		if err := Write(&encoded, batch, Protobuf); err != nil {
			t.Fatal(err)
		}
		if _, _, err := Parse(encoded.Bytes(), Protobuf, limits, policies, nil); err != nil {
			t.Fatalf("failed to parse own exposition: %v", err)
		}
	})
}

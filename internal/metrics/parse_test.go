package metrics

import (
	"bytes"
	"io"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"
)

// ParseBatch parses scalar input with a single counter policy.
func ParseBatch(r io.Reader, limits Limits, allowDelta bool) ([]Family, int, error) {
	body, err := io.ReadAll(r)
	if err != nil {
		return nil, 0, err
	}
	policy := Policy{}
	if allowDelta {
		policy.Counter = Delta
	}
	return Parse(body, Text, limits, Policies{Default: policy}, nil)
}

var testLimits = Limits{MaxSamples: 8, MaxLabelsPerSeries: 3, MaxLabelValueBytes: 12, MaxNameBytes: 40, MaxHelpBytes: 64}

func TestParseAndExposeScalarBatch(t *testing.T) {
	t.Parallel()
	text := "# HELP requests_total Requests in this run.\n# TYPE requests_total counter\n" +
		"requests_total{z=\"2\",unused=\"\",a=\"1\"} 5\n" +
		"# TYPE queue_depth gauge\nqueue_depth -2\n"
	batch, count, err := ParseBatch(strings.NewReader(text), testLimits, true)
	if err != nil || count != 2 {
		t.Fatalf("parse count = %d, error = %v", count, err)
	}
	var output bytes.Buffer
	if err := Write(&output, batch, Text); err != nil {
		t.Fatal(err)
	}
	want := "# TYPE queue_depth gauge\nqueue_depth -2\n" +
		"# HELP requests_total Requests in this run.\n# TYPE requests_total counter\nrequests_total{a=\"1\",z=\"2\"} 5\n"
	if output.String() != want {
		t.Fatalf("exposition = %q, want %q", output.String(), want)
	}
}

func TestRejectedInput(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		input string
		delta bool
	}{
		{"empty", "# comment\n", true},
		{"missing type", "m 1\n", true},
		{"histogram", "# TYPE h histogram\nh_bucket{le=\"+Inf\"} 1\nh_count 1\nh_sum 0\n", true},
		{"timestamp", "# TYPE m gauge\nm 1 10\n", true},
		{"negative counter", "# TYPE m counter\nm -1\n", true},
		{"counter disabled", "# TYPE m counter\nm 1\n", false},
		{"NaN", "# TYPE m gauge\nm NaN\n", true},
		{"infinity", "# TYPE m gauge\nm +Inf\n", true},
		{"duplicate label", "# TYPE m gauge\nm{a=\"1\",a=\"2\"} 1\n", true},
		{"reserved label", "# TYPE m gauge\nm{__hidden=\"1\"} 2\n", true},
		{"reordered series", "# TYPE m gauge\nm{a=\"1\",b=\"2\"} 1\nm{b=\"2\",a=\"1\"} 2\n", true},
		{"empty equals absent", "# TYPE m gauge\nm{a=\"\"} 1\nm 2\n", true},
		{"label value limit", "# TYPE m gauge\nm{a=\"1234567890123\"} 1\n", true},
		{"label count limit", "# TYPE m gauge\nm{a=\"\",b=\"\",c=\"\",d=\"\"} 1\n", true},
		{"sample limit", "# TYPE m gauge\n" + strings.Repeat("m 1\n", testLimits.MaxSamples+1), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			batch, _, err := ParseBatch(strings.NewReader(tt.input), testLimits, tt.delta)
			if err == nil || batch != nil {
				t.Fatalf("got batch %v and error %v", batch, err)
			}
		})
	}
}

func FuzzParseScalarBatch(f *testing.F) {
	f.Add([]byte("# TYPE m counter\nm 5\n"))
	f.Add([]byte("# TYPE m gauge\nm{a=\"\",q=\"\\n\"} -2\n"))
	f.Add([]byte("# TYPE h histogram\nh_bucket{le=\"+Inf\"} 1\nh_count 1\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		batch, _, err := ParseBatch(bytes.NewReader(data), testLimits, true)
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		if err := Write(&encoded, batch, Text); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ParseBatch(&encoded, testLimits, true); err != nil {
			t.Fatalf("failed to parse own exposition: %v", err)
		}
	})
}

func encodeProtobuf(t testing.TB, families ...*dto.MetricFamily) []byte {
	t.Helper()
	var buf bytes.Buffer
	// Marshal directly: the expfmt encoder would escape invalid names.
	for _, family := range families {
		if _, err := protodelim.MarshalTo(&buf, family); err != nil {
			t.Fatal(err)
		}
	}
	return buf.Bytes()
}

func TestParseProtobuf(t *testing.T) {
	t.Parallel()
	limits := testLimits
	limits.MaxBuckets = 4
	label := func(name, value string) *dto.LabelPair { return &dto.LabelPair{Name: &name, Value: &value} }
	histogram := &dto.MetricFamily{
		Name: proto.String("latency_seconds"), Help: proto.String("Latency."), Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{label("route", "a")},
			Histogram: &dto.Histogram{SampleCount: proto.Uint64(3), SampleSum: proto.Float64(1.5),
				Bucket: []*dto.Bucket{{UpperBound: proto.Float64(0.5), CumulativeCount: proto.Uint64(2)}}},
		}},
	}
	gauge := &dto.MetricFamily{
		Name: proto.String("queue_depth"), Type: dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: proto.Float64(7)}}},
	}
	policies := Policies{Default: Policy{Histogram: Delta}}
	batch, count, err := Parse(encodeProtobuf(t, histogram, gauge), Protobuf, limits, policies, nil)
	if err != nil || count != 5 || len(batch) != 2 {
		t.Fatalf("parse = %d families, count %d, error %v", len(batch), count, err)
	}
	var output bytes.Buffer
	if err := Write(&output, batch, Text); err != nil {
		t.Fatal(err)
	}
	want := "# HELP latency_seconds Latency.\n# TYPE latency_seconds histogram\n" +
		"latency_seconds_bucket{route=\"a\",le=\"0.5\"} 2\nlatency_seconds_bucket{route=\"a\",le=\"+Inf\"} 3\n" +
		"latency_seconds_sum{route=\"a\"} 1.5\nlatency_seconds_count{route=\"a\"} 3\n" +
		"# TYPE queue_depth gauge\nqueue_depth 7\n"
	if output.String() != want {
		t.Fatalf("exposition = %q, want %q", output.String(), want)
	}

	for _, tt := range []struct {
		name   string
		body   []byte
		reason string
	}{
		{"duplicate family", encodeProtobuf(t, gauge, gauge), "duplicate metric family"},
		{"garbage", []byte{0x05, 0xff, 0xff}, "invalid Prometheus protobuf"},
		{"float histogram", encodeProtobuf(t, &dto.MetricFamily{
			Name: proto.String("h"), Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{Histogram: &dto.Histogram{SampleCountFloat: proto.Float64(1), SampleSum: proto.Float64(1)}}},
		}), "float histograms"},
		{"non-cumulative buckets", encodeProtobuf(t, &dto.MetricFamily{
			Name: proto.String("h"), Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{Histogram: &dto.Histogram{SampleCount: proto.Uint64(1), SampleSum: proto.Float64(1),
				Bucket: []*dto.Bucket{{UpperBound: proto.Float64(1), CumulativeCount: proto.Uint64(2)}}}}},
		}), "cumulative"},
		{"invalid name", encodeProtobuf(t, &dto.MetricFamily{
			Name: proto.String("bad-name"), Type: dto.MetricType_GAUGE.Enum(),
			Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: proto.Float64(1)}}},
		}), "invalid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, _, err := Parse(tt.body, Protobuf, limits, policies, nil); err == nil || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("error = %v, want %q", err, tt.reason)
			}
		})
	}
}

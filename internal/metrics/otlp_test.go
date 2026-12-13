package metrics

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

// The helpers below encode OTLP messages field by field, following
// opentelemetry/proto/metrics/v1/metrics.proto.

func msg(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func bytesField(num protowire.Number, v []byte) []byte {
	b := protowire.AppendTag(nil, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func varintField(num protowire.Number, v uint64) []byte {
	b := protowire.AppendTag(nil, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func fixedField(num protowire.Number, v uint64) []byte {
	b := protowire.AppendTag(nil, num, protowire.Fixed64Type)
	return protowire.AppendFixed64(b, v)
}

func attr(key string, value []byte) []byte {
	return bytesField(otlpPointAttributes, msg(bytesField(otlpKeyValueKey, []byte(key)), bytesField(otlpKeyValueValue, value)))
}

func stringValue(v string) []byte { return bytesField(otlpAnyString, []byte(v)) }

func doublePoint(v float64, attrs ...[]byte) []byte {
	return bytesField(otlpDataPoints, msg(append([][]byte{fixedField(3, 1), fixedField(otlpPointAsDouble, math.Float64bits(v))}, attrs...)...))
}

func intPoint(v int64, attrs ...[]byte) []byte {
	return bytesField(otlpDataPoints, msg(append([][]byte{fixedField(otlpPointAsInt, uint64(v))}, attrs...)...))
}

func gaugeMetric(name string, points ...[]byte) []byte {
	return bytesField(otlpScopeMetricsMetrics, msg(bytesField(otlpMetricName, []byte(name)), bytesField(otlpMetricGauge, msg(points...))))
}

func sumMetric(name string, temporality uint64, monotonic bool, points ...[]byte) []byte {
	mono := uint64(0)
	if monotonic {
		mono = 1
	}
	data := msg(append([][]byte{varintField(otlpSumTemporality, temporality), varintField(otlpSumMonotonic, mono)}, points...)...)
	return bytesField(otlpScopeMetricsMetrics, msg(bytesField(otlpMetricName, []byte(name)), bytesField(otlpMetricDescription, []byte("help")), bytesField(otlpMetricSum, data)))
}

// request wraps metrics in one resource with service.name and one scope.
func otlpRequest(service string, metrics ...[]byte) []byte {
	resource := bytesField(otlpResourceAttributes, msg(bytesField(otlpKeyValueKey, []byte(otlpResourceJob)), bytesField(otlpKeyValueValue, stringValue(service))))
	resource = append(resource, bytesField(otlpResourceAttributes, msg(bytesField(otlpKeyValueKey, []byte("host.name")), bytesField(otlpKeyValueValue, stringValue("ignored"))))...)
	scope := msg(metrics...)
	rm := msg(bytesField(otlpResourceMetricsScopes, scope), bytesField(otlpResourceMetricsResource, resource))
	return bytesField(otlpRequestResourceMetrics, rm)
}

var otlpLimits = Limits{MaxSamples: 16, MaxLabelsPerSeries: 4, MaxLabelValueBytes: 64, MaxNameBytes: 64, MaxHelpBytes: 64, MaxBuckets: 8}

func TestOTLPMatchesTextInput(t *testing.T) {
	t.Parallel()
	policies := Policies{Default: Policy{Counter: Cumulative, Gauge: Latest}}
	body := otlpRequest("api",
		sumMetric("http.requests", otlpTemporalityCumulat, true, intPoint(7, attr("route", stringValue("/a")))),
		gaugeMetric("queue.depth", doublePoint(2.5, attr("bool", varintField(otlpAnyBool, 0)))),
	)
	got, count, err := Parse(body, OTLP, otlpLimits, policies, nil)
	if err != nil || count != 2 {
		t.Fatalf("parse = %v, %d", err, count)
	}
	text := "# HELP http_requests_total help\n# TYPE http_requests_total counter\nhttp_requests_total{job=\"api\",route=\"/a\"} 7\n# TYPE queue_depth gauge\nqueue_depth{job=\"api\",bool=\"false\"} 2.5\n"
	want, _, err := Parse([]byte(text), Text, otlpLimits, policies, nil)
	if err != nil {
		t.Fatal(err)
	}
	if sortedFamilies(got) != sortedFamilies(want) {
		t.Fatalf("OTLP families\n%s\ntext families\n%s", sortedFamilies(got), sortedFamilies(want))
	}
}

func sortedFamilies(batch []Family) string {
	var lines []string
	for _, f := range batch {
		for _, s := range f.Series {
			lines = append(lines, f.Name+"|"+f.Help+"|"+f.Kind.String()+"|"+string(f.Mode)+"|"+s.Key+"|"+fmtFloat(s.Value))
		}
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func fmtFloat(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

func TestOTLPRejections(t *testing.T) {
	t.Parallel()
	cumulative := Policies{Default: Policy{Counter: Cumulative}}
	delta := Policies{Default: Policy{Counter: Delta}}
	histogram := bytesField(otlpScopeMetricsMetrics, msg(bytesField(otlpMetricName, []byte("h")), bytesField(otlpMetricHistogram, nil)))
	for _, tt := range []struct {
		name     string
		body     []byte
		policies Policies
		want     string
	}{
		{"histogram", otlpRequest("a", histogram), cumulative, "only gauges and sums"},
		{"delta needs delta mode", otlpRequest("a", sumMetric("c", otlpTemporalityDelta, true, intPoint(1))), cumulative, "requires counter_mode delta"},
		{"cumulative needs cumulative mode", otlpRequest("a", sumMetric("c", otlpTemporalityCumulat, true, intPoint(1))), delta, "requires counter_mode cumulative"},
		{"no temporality", otlpRequest("a", sumMetric("c", 0, true, intPoint(1))), delta, "no aggregation temporality"},
		{"non-monotonic delta", otlpRequest("a", sumMetric("c", otlpTemporalityDelta, false, intPoint(1))), delta, "non-monotonic delta"},
		{"inexact int", otlpRequest("a", gaugeMetric("g", intPoint(1<<53+1))), delta, "exact float64 range"},
		{"array attribute", otlpRequest("a", gaugeMetric("g", doublePoint(1, attr("x", bytesField(otlpAnyArray, nil))))), delta, "only string, bool"},
		{"duplicate after mapping", otlpRequest("a", gaugeMetric("g", doublePoint(1, attr("a.b", stringValue("1")), attr("a_b", stringValue("2"))))), delta, "set twice"},
		{"job collision", otlpRequest("a", gaugeMetric("g", doublePoint(1, attr("job", stringValue("x"))))), delta, "set twice"},
		{"NaN gauge", otlpRequest("a", gaugeMetric("g", doublePoint(math.NaN()))), delta, "finite"},
		{"malformed", []byte{0x0a, 0x05, 0x01}, delta, "invalid OTLP protobuf"},
		{"empty", nil, delta, "no samples"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := Parse(tt.body, OTLP, otlpLimits, tt.policies, nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestOTLPNoRecordedValueAndUTF8(t *testing.T) {
	t.Parallel()
	skipped := bytesField(otlpDataPoints, msg(fixedField(otlpPointAsDouble, math.Float64bits(1)), varintField(otlpPointFlags, otlpFlagNoRecordedVal)))
	body := otlpRequest("a", gaugeMetric("http.server.active", skipped, doublePoint(3)))
	limits := otlpLimits
	limits.UTF8Names = true
	got, count, err := Parse(body, OTLP, limits, Policies{}, nil)
	if err != nil || count != 2 || len(got) != 1 || got[0].Name != "http.server.active" || len(got[0].Series) != 1 {
		t.Fatalf("parse = %+v, %d, %v", got, count, err)
	}
}

func FuzzParseOTLP(f *testing.F) {
	f.Add(otlpRequest("a", gaugeMetric("g", doublePoint(1))))
	f.Add(otlpRequest("a", sumMetric("c", otlpTemporalityCumulat, true, intPoint(3, attr("k", stringValue("v"))))))
	policies := Policies{Default: Policy{Counter: Cumulative, Gauge: Latest}}
	f.Fuzz(func(t *testing.T, body []byte) {
		batch, _, err := Parse(body, OTLP, otlpLimits, policies, nil)
		if err != nil {
			return
		}
		for _, family := range batch {
			if !otlpLimits.MetricNameValid(family.Name) || len(family.Series) == 0 {
				t.Fatalf("invalid family %+v", family)
			}
		}
	})
}

// BenchmarkParseOTLP compares an OTLP export of 100 gauge points with eight
// attributes each against the same samples in the text format.
func BenchmarkParseOTLP(b *testing.B) {
	limits := Limits{MaxSamples: 1000, MaxLabelsPerSeries: 16, MaxLabelValueBytes: 64, MaxNameBytes: 64, MaxHelpBytes: 64}
	policies := Policies{Default: Policy{Gauge: Latest}}
	var points [][]byte
	var text strings.Builder
	text.WriteString("# TYPE queue_depth gauge\n")
	for i := range 100 {
		attrs := make([][]byte, 0, 8)
		labels := make([]string, 0, 9)
		for j := range 8 {
			key, value := "attr_"+strconv.Itoa(j), "value-"+strconv.Itoa(i*8+j)
			attrs = append(attrs, attr(key, stringValue(value)))
			labels = append(labels, key+"=\""+value+"\"")
		}
		points = append(points, doublePoint(float64(i), attrs...))
		labels = append(labels, `job="api"`)
		slices.Sort(labels)
		text.WriteString("queue_depth{" + strings.Join(labels, ",") + "} " + strconv.Itoa(i) + "\n")
	}
	formats := []struct {
		name   string
		format Format
		body   []byte
	}{
		{"otlp", OTLP, otlpRequest("api", gaugeMetric("queue_depth", points...))},
		{"text", Text, []byte(text.String())},
	}
	for _, f := range formats {
		b.Run(f.name, func(b *testing.B) {
			b.SetBytes(int64(len(f.body)))
			b.ReportAllocs()
			for b.Loop() {
				if _, count, err := Parse(f.body, f.format, limits, policies, nil); err != nil || count != 100 {
					b.Fatalf("parse = %d, %v", count, err)
				}
			}
		})
	}
}

package metrics

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protowire"
)

// OTLP field numbers, from opentelemetry/proto/collector/metrics/v1 and
// opentelemetry/proto/metrics/v1 (OTLP 1.x).
const (
	otlpRequestResourceMetrics = 1 // ExportMetricsServiceRequest.resource_metrics

	otlpResourceMetricsResource = 1 // ResourceMetrics.resource
	otlpResourceMetricsScopes   = 2 // ResourceMetrics.scope_metrics
	otlpResourceAttributes      = 1 // Resource.attributes
	otlpScopeMetricsMetrics     = 2 // ScopeMetrics.metrics

	otlpMetricName        = 1
	otlpMetricDescription = 2
	otlpMetricGauge       = 5
	otlpMetricSum         = 7
	otlpMetricHistogram   = 9
	otlpMetricExpHist     = 10
	otlpMetricSummary     = 11

	otlpDataPoints         = 1 // Gauge.data_points and Sum.data_points
	otlpSumTemporality     = 2
	otlpSumMonotonic       = 3
	otlpPointAsDouble      = 4
	otlpPointAsInt         = 6
	otlpPointAttributes    = 7
	otlpPointFlags         = 8
	otlpFlagNoRecordedVal  = 1
	otlpTemporalityDelta   = 1
	otlpTemporalityCumulat = 2

	otlpKeyValueKey    = 1
	otlpKeyValueValue  = 2
	otlpAnyString      = 1
	otlpAnyBool        = 2
	otlpAnyInt         = 3
	otlpAnyDouble      = 4
	otlpAnyArray       = 5
	otlpAnyKeyValues   = 6
	otlpAnyBytes       = 7
	maxExactOTLPInt    = 1 << 53
	otlpResourceJob    = "service.name"
	otlpResourceInstID = "service.instance.id"
)

// field is one decoded protobuf field. Bytes holds length-delimited values;
// Number holds varint and fixed-width values.
type field struct {
	Num    protowire.Number
	Type   protowire.Type
	Bytes  []byte
	Number uint64
}

// fields decodes one message's fields without allocating their contents.
// Unknown fields are skipped, as protobuf requires.
func fields(b []byte, fn func(field) error) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		f := field{Num: num, Type: typ}
		switch typ {
		case protowire.BytesType:
			f.Bytes, n = protowire.ConsumeBytes(b)
		case protowire.VarintType:
			f.Number, n = protowire.ConsumeVarint(b)
		case protowire.Fixed64Type:
			f.Number, n = protowire.ConsumeFixed64(b)
		case protowire.Fixed32Type:
			var v uint32
			v, n = protowire.ConsumeFixed32(b)
			f.Number = uint64(v)
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		if err := fn(f); err != nil {
			return err
		}
	}
	return nil
}

// expect reports a known field sent with the wrong wire type.
func (f field) expect(typ protowire.Type) error {
	if f.Type != typ {
		return fmt.Errorf("field %d has wire type %d, want %d", f.Num, f.Type, typ)
	}
	return nil
}

// otlpDecoder converts OTLP gauges and sums to Prometheus families.
type otlpDecoder struct {
	limits   Limits
	policies Policies
	families map[string]*dto.MetricFamily
	order    []*dto.MetricFamily
	count    int
}

// parseOTLP converts an OTLP/HTTP protobuf export request. Gauges become
// gauges; monotonic sums become counters named with a _total suffix, and
// non-monotonic cumulative sums become gauges. Histograms, exponential
// histograms and summaries are rejected, as is the whole batch with them.
// Timestamps are ignored, like every AccuGate sample, and of resource
// attributes only service.name and service.instance.id are kept, as job and
// instance.
func parseOTLP(body []byte, limits Limits, policies Policies) ([]Family, int, error) {
	d := &otlpDecoder{limits: limits, policies: policies, families: make(map[string]*dto.MetricFamily)}
	err := fields(body, func(f field) error {
		if f.Num != otlpRequestResourceMetrics {
			return nil
		}
		if err := f.expect(protowire.BytesType); err != nil {
			return err
		}
		return d.resourceMetrics(f.Bytes)
	})
	if err != nil {
		if pe, ok := errors.AsType[*otlpError](err); ok {
			return nil, d.count, pe.err
		}
		return nil, d.count, fmt.Errorf("invalid OTLP protobuf: %w", err)
	}
	return normalizeFamilies(d.order, d.count, limits, policies)
}

// otlpError is a semantic error, reported without the decoding prefix.
type otlpError struct{ err error }

func (e *otlpError) Error() string { return e.err.Error() }

func semantic(format string, args ...any) error {
	return &otlpError{fmt.Errorf(format, args...)}
}

func (d *otlpDecoder) resourceMetrics(b []byte) error {
	// The resource may follow its scopes on the wire, so read it first.
	var resource []*dto.LabelPair
	var scopes [][]byte
	err := fields(b, func(f field) error {
		switch f.Num {
		case otlpResourceMetricsResource:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			return fields(f.Bytes, func(f field) error {
				if f.Num != otlpResourceAttributes {
					return nil
				}
				if err := f.expect(protowire.BytesType); err != nil {
					return err
				}
				key, value, err := d.attribute(f.Bytes)
				if err != nil {
					return err
				}
				switch key {
				case otlpResourceJob:
					resource = append(resource, labelPair("job", value))
				case otlpResourceInstID:
					resource = append(resource, labelPair("instance", value))
				}
				return nil
			})
		case otlpResourceMetricsScopes:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			scopes = append(scopes, f.Bytes)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, scope := range scopes {
		err := fields(scope, func(f field) error {
			if f.Num != otlpScopeMetricsMetrics {
				return nil
			}
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			return d.metric(f.Bytes, resource)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func labelPair(name, value string) *dto.LabelPair {
	return &dto.LabelPair{Name: new(name), Value: new(value)}
}

func (d *otlpDecoder) metric(b []byte, resource []*dto.LabelPair) error {
	var name, help string
	var data []byte
	var dataField protowire.Number
	err := fields(b, func(f field) error {
		switch f.Num {
		case otlpMetricName, otlpMetricDescription:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			if f.Num == otlpMetricName {
				name = string(f.Bytes)
			} else {
				help = string(f.Bytes)
			}
		case otlpMetricGauge, otlpMetricSum, otlpMetricHistogram, otlpMetricExpHist, otlpMetricSummary:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			data, dataField = f.Bytes, f.Num
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !utf8.ValidString(name) || name == "" {
		return semantic("OTLP metric has an empty or invalid name")
	}
	var kind dto.MetricType
	var temporality uint64
	monotonic := false
	switch dataField {
	case otlpMetricGauge:
		kind = dto.MetricType_GAUGE
	case otlpMetricSum:
		err := fields(data, func(f field) error {
			switch f.Num {
			case otlpSumTemporality:
				temporality = f.Number
				return f.expect(protowire.VarintType)
			case otlpSumMonotonic:
				monotonic = f.Number != 0
				return f.expect(protowire.VarintType)
			}
			return nil
		})
		if err != nil {
			return err
		}
		kind = dto.MetricType_GAUGE
		if monotonic {
			kind = dto.MetricType_COUNTER
		}
	case 0:
		return semantic("OTLP metric %q has no data", name)
	default:
		return semantic("OTLP metric %q: only gauges and sums are supported", name)
	}
	name = d.metricName(name, monotonic)
	if err := d.checkTemporality(name, dataField, monotonic, temporality); err != nil {
		return err
	}
	family := d.families[name]
	if family == nil {
		family = &dto.MetricFamily{Name: new(name), Help: new(help), Type: kind.Enum()}
		d.families[name] = family
		d.order = append(d.order, family)
	} else if family.GetType() != kind {
		return semantic("OTLP metric %q is sent with two types", name)
	}
	return fields(data, func(f field) error {
		if f.Num != otlpDataPoints {
			return nil
		}
		if err := f.expect(protowire.BytesType); err != nil {
			return err
		}
		return d.point(f.Bytes, family, resource)
	})
}

// checkTemporality requires the counter mode that matches a sum's
// temporality: delta sums add, cumulative sums are running totals.
func (d *otlpDecoder) checkTemporality(name string, dataField protowire.Number, monotonic bool, temporality uint64) error {
	if dataField != otlpMetricSum {
		return nil
	}
	switch {
	case temporality != otlpTemporalityDelta && temporality != otlpTemporalityCumulat:
		return semantic("OTLP sum %q has no aggregation temporality", name)
	case !monotonic && temporality == otlpTemporalityDelta:
		return semantic("OTLP sum %q: non-monotonic delta sums are unsupported", name)
	case !monotonic:
		return nil
	}
	mode := d.policies.For(name).ModeFor(Counter)
	if temporality == otlpTemporalityDelta && mode != Delta {
		return semantic("OTLP delta sum %q requires counter_mode delta, not %s", name, mode)
	}
	if temporality == otlpTemporalityCumulat && mode != Cumulative && mode != Latest {
		return semantic("OTLP cumulative sum %q requires counter_mode cumulative or latest, not %s", name, mode)
	}
	return nil
}

// metricName maps an OTLP name to the configured name scheme. Under legacy
// validation each invalid character becomes "_". A monotonic sum gets the
// _total suffix of a Prometheus counter. Units are not appended.
func (d *otlpDecoder) metricName(name string, monotonic bool) string {
	if !d.limits.UTF8Names {
		name = sanitizeName(name, true)
	}
	if monotonic && !strings.HasSuffix(name, "_total") {
		name += "_total"
	}
	return name
}

// sanitizeName replaces characters outside the legacy set with "_".
func sanitizeName(name string, metric bool) string {
	var b strings.Builder
	for i, r := range name {
		valid := r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9') || (metric && r == ':')
		if !valid {
			if i == 0 && r >= '0' && r <= '9' {
				b.WriteByte('_')
				b.WriteRune(r)
				continue
			}
			r = '_'
		}
		b.WriteRune(r)
	}
	return b.String()
}

func (d *otlpDecoder) point(b []byte, family *dto.MetricFamily, resource []*dto.LabelPair) error {
	d.count++
	if d.count > d.limits.MaxSamples {
		return semantic("batch exceeds the sample limit")
	}
	var value float64
	var hasValue bool
	var flags uint64
	labels := make([]*dto.LabelPair, 0, len(resource)+4)
	labels = append(labels, resource...)
	err := fields(b, func(f field) error {
		switch f.Num {
		case otlpPointAsDouble:
			if err := f.expect(protowire.Fixed64Type); err != nil {
				return err
			}
			value, hasValue = math.Float64frombits(f.Number), true
		case otlpPointAsInt:
			if err := f.expect(protowire.Fixed64Type); err != nil {
				return err
			}
			v := int64(f.Number) //nolint:gosec // sfixed64 is a two's complement int64
			if v > maxExactOTLPInt || v < -maxExactOTLPInt {
				return semantic("OTLP metric %q: integer value %d exceeds the exact float64 range", family.GetName(), v)
			}
			value, hasValue = float64(v), true
		case otlpPointFlags:
			if err := f.expect(protowire.VarintType); err != nil {
				return err
			}
			flags = f.Number
		case otlpPointAttributes:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			if len(labels) > d.limits.MaxLabelsPerSeries+2 {
				return semantic("OTLP metric %q: sample exceeds the label limit", family.GetName())
			}
			key, v, err := d.attribute(f.Bytes)
			if err != nil {
				return err
			}
			labels = append(labels, labelPair(d.labelName(key), v))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if flags&otlpFlagNoRecordedVal != 0 {
		return nil
	}
	if !hasValue {
		return semantic("OTLP metric %q: data point has no value", family.GetName())
	}
	seen := make(map[string]struct{}, len(labels))
	for _, l := range labels {
		if _, dup := seen[l.GetName()]; dup {
			return semantic("OTLP metric %q: attribute %q is set twice", family.GetName(), l.GetName())
		}
		seen[l.GetName()] = struct{}{}
	}
	metric := &dto.Metric{Label: labels}
	if family.GetType() == dto.MetricType_COUNTER {
		metric.Counter = &dto.Counter{Value: new(value)}
	} else {
		metric.Gauge = &dto.Gauge{Value: new(value)}
	}
	family.Metric = append(family.Metric, metric)
	return nil
}

func (d *otlpDecoder) labelName(key string) string {
	if d.limits.UTF8Names {
		return key
	}
	return sanitizeName(key, false)
}

// attribute decodes a KeyValue with a scalar value as a label value.
func (d *otlpDecoder) attribute(b []byte) (string, string, error) {
	var key, value string
	var scalar bool
	err := fields(b, func(f field) error {
		switch f.Num {
		case otlpKeyValueKey:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			key = string(f.Bytes)
		case otlpKeyValueValue:
			if err := f.expect(protowire.BytesType); err != nil {
				return err
			}
			return fields(f.Bytes, func(f field) error {
				switch f.Num {
				case otlpAnyString:
					value, scalar = string(f.Bytes), true
					return f.expect(protowire.BytesType)
				case otlpAnyBool:
					value, scalar = strconv.FormatBool(f.Number != 0), true
					return f.expect(protowire.VarintType)
				case otlpAnyInt:
					value, scalar = strconv.FormatInt(int64(f.Number), 10), true //nolint:gosec // int64 on the wire
					return f.expect(protowire.VarintType)
				case otlpAnyDouble:
					value, scalar = strconv.FormatFloat(math.Float64frombits(f.Number), 'g', -1, 64), true
					return f.expect(protowire.Fixed64Type)
				case otlpAnyArray, otlpAnyKeyValues, otlpAnyBytes:
					return semantic("attribute %q: only string, bool, int and double values are supported", key)
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return "", "", err
	}
	if key == "" {
		return "", "", semantic("attribute has an empty key")
	}
	if !scalar {
		value = ""
	}
	return key, value, nil
}

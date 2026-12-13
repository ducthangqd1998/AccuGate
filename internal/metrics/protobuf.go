package metrics

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protodelim"
)

// parseProtobuf decodes length-delimited MetricFamily messages. Unlike the
// text format, each message carries complete metrics, so histograms need no
// second pass.
func parseProtobuf(body []byte, limits Limits, policies Policies, grouping []Label) ([]Family, int, error) {
	reader := bufio.NewReader(bytes.NewReader(body))
	// A message cannot be longer than the body. Without this bound a forged
	// length prefix makes the decoder allocate that many bytes up front.
	decoder := protodelim.UnmarshalOptions{MaxSize: int64(len(body))}
	var families []*dto.MetricFamily
	seen := make(map[string]struct{})
	var count int
	for {
		raw := &dto.MetricFamily{}
		if err := decoder.UnmarshalFrom(reader, raw); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, count, fmt.Errorf("invalid Prometheus protobuf: %w", err)
		}
		if len(raw.Metric) == 0 {
			continue
		}
		if _, duplicate := seen[raw.GetName()]; duplicate {
			return nil, count, fmt.Errorf("metric %q: duplicate metric family", raw.GetName())
		}
		seen[raw.GetName()] = struct{}{}
		setGrouping(raw, grouping)
		count += sampleCount(raw)
		if count > limits.MaxSamples {
			return nil, count, errors.New("batch exceeds the sample limit")
		}
		families = append(families, raw)
	}
	return normalizeFamilies(families, count, limits, policies)
}

// normalizeFamilies validates decoded protobuf families under the group's
// policies. count is the number of input samples, reported with any error.
func normalizeFamilies(families []*dto.MetricFamily, count int, limits Limits, policies Policies) ([]Family, int, error) {
	if count == 0 {
		return nil, 0, errors.New("batch contains no samples")
	}
	batch := make([]Family, 0, len(families))
	for _, raw := range families {
		var family Family
		var err error
		if raw.GetType() == dto.MetricType_HISTOGRAM {
			family, err = protobufHistogram(raw, limits, policies.For(raw.GetName()))
		} else {
			family, err = normalizeFamily(raw, limits, policies.For(raw.GetName()))
		}
		if err != nil {
			return nil, count, fmt.Errorf("metric %q: %w", raw.GetName(), err)
		}
		if len(family.Series) == 0 {
			continue // relabeling dropped every sample
		}
		batch = append(batch, family)
	}
	return batch, count, nil
}

// sampleCount counts input samples: one per scalar, and one per histogram
// bucket, summary quantile, count and sum.
func sampleCount(raw *dto.MetricFamily) int {
	var count int
	for _, metric := range raw.Metric {
		switch raw.GetType() {
		case dto.MetricType_HISTOGRAM:
			h := metric.GetHistogram()
			count += len(h.GetBucket()) + len(h.GetPositiveDelta()) + len(h.GetNegativeDelta()) + 3
		case dto.MetricType_SUMMARY:
			count += len(metric.GetSummary().GetQuantile()) + 2
		default:
			count++
		}
	}
	return count
}

func protobufHistogram(raw *dto.MetricFamily, limits Limits, policy Policy) (Family, error) {
	name := raw.GetName()
	mode, err := acceptMode(Histogram, policy)
	if err != nil {
		return Family{}, err
	}
	if err := validateMetadata(name+"_bucket", raw.GetHelp(), limits); err != nil {
		return Family{}, err
	}
	if err := validateMetadata(name, raw.GetHelp(), limits); err != nil {
		return Family{}, err
	}
	family := Family{Name: name, Help: raw.GetHelp(), Kind: Histogram, Mode: mode, TTL: policy.TTL, MaxSeries: policy.MaxSeries,
		Series: make([]Series, 0, len(raw.Metric))}
	seen := newSeriesSet(mode, len(raw.Metric))
	for _, metric := range raw.Metric {
		series, err := protobufHistogramSeries(metric, limits, labelRulesOf(name, policy))
		if errors.Is(err, errDropped) {
			continue
		}
		if err != nil {
			return Family{}, err
		}
		if err := seen.add(series); err != nil {
			return Family{}, err
		}
		family.Series = append(family.Series, series)
	}
	return family, nil
}

func protobufHistogramSeries(metric *dto.Metric, limits Limits, rules labelRules) (Series, error) {
	if metric.TimestampMs != nil {
		return Series{}, errors.New("sample timestamps are unsupported")
	}
	hist := metric.GetHistogram()
	if hist == nil {
		return Series{}, errors.New("histogram metric has no histogram value")
	}
	if hist.SampleCountFloat != nil {
		return Series{}, errors.New("float histograms are unsupported")
	}
	for _, label := range metric.Label {
		if label.GetName() == "le" {
			return Series{}, errors.New("histogram labels must not include le")
		}
	}
	series, err := normalizeLabels(metric.Label, limits, rules)
	if err != nil {
		return Series{}, err
	}
	sum := hist.GetSampleSum()
	if !finite(sum) {
		return Series{}, errors.New("histogram values must be finite")
	}
	dist := &Distribution{Count: hist.GetSampleCount(), Sum: sum}
	if dist.Count > MaxHistogramCount {
		return Series{}, errors.New("histogram counts must be non-negative integers in the exact float64 range")
	}
	for _, bucket := range hist.Bucket {
		if bucket.CumulativeCountFloat != nil {
			return Series{}, errors.New("float histograms are unsupported")
		}
		upper := bucket.GetUpperBound()
		if math.IsNaN(upper) || math.IsInf(upper, -1) {
			return Series{}, errors.New("invalid histogram boundary")
		}
		if bucket.GetCumulativeCount() > MaxHistogramCount {
			return Series{}, errors.New("histogram counts must be non-negative integers in the exact float64 range")
		}
		dist.Buckets = append(dist.Buckets, Bucket{Upper: upper, Count: bucket.GetCumulativeCount()})
	}
	if isNative(hist) {
		if dist.Native, err = parseNative(hist, limits); err != nil {
			return Series{}, err
		}
	}
	// Protobuf clients usually leave the +Inf bucket implicit in the count.
	// A native histogram without classic buckets stays native-only.
	if n := len(dist.Buckets); (n > 0 || dist.Native == nil) && (n == 0 || !math.IsInf(dist.Buckets[n-1].Upper, 1)) {
		dist.Buckets = append(dist.Buckets, Bucket{Upper: math.Inf(1), Count: dist.Count})
	}
	if len(dist.Buckets) > limits.MaxBuckets {
		return Series{}, errors.New("histogram exceeds the bucket limit")
	}
	series.Hist = dist
	entry := histogramSeries{series: series, hasCount: true, hasSum: true}
	if err := entry.validate(); err != nil {
		return Series{}, err
	}
	return entry.series, nil
}

package metrics

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// WriteText sorts and encodes a detached snapshot.
func WriteText(w io.Writer, snapshot []Family) error {
	writer := bufio.NewWriter(w)
	slices.SortFunc(snapshot, func(a, b Family) int { return strings.Compare(a.Name, b.Name) })
	for _, family := range snapshot {
		slices.SortFunc(family.Series, func(a, b Series) int { return strings.Compare(a.Key, b.Key) })
		if _, err := expfmt.MetricFamilyToText(writer, metricFamily(family)); err != nil {
			return fmt.Errorf("encode metric family: %w", err)
		}
	}
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("write scrape: %w", err)
	}
	return nil
}

func metricFamily(family Family) *dto.MetricFamily {
	kind := dto.MetricType_GAUGE
	switch family.Kind {
	case Counter:
		kind = dto.MetricType_COUNTER
	case Histogram:
		kind = dto.MetricType_HISTOGRAM
	}
	out := &dto.MetricFamily{
		Name:   &family.Name,
		Type:   &kind,
		Metric: make([]*dto.Metric, 0, len(family.Series)),
	}
	if family.Help != "" {
		out.Help = &family.Help
	}
	for _, series := range family.Series {
		sample := &dto.Metric{Label: make([]*dto.LabelPair, 0, len(series.Labels))}
		for _, label := range series.Labels {
			sample.Label = append(sample.Label, &dto.LabelPair{Name: &label.Name, Value: &label.Value})
		}
		switch family.Kind {
		case Counter:
			sample.Counter = &dto.Counter{Value: &series.Value}
		case Histogram:
			hist := series.Hist
			sample.Histogram = &dto.Histogram{SampleCount: &hist.Count, SampleSum: &hist.Sum}
			for _, bucket := range hist.Buckets {
				sample.Histogram.Bucket = append(sample.Histogram.Bucket, &dto.Bucket{
					UpperBound: &bucket.Upper, CumulativeCount: &bucket.Count,
				})
			}
		default:
			sample.Gauge = &dto.Gauge{Value: &series.Value}
		}
		out.Metric = append(out.Metric, sample)
	}
	return out
}

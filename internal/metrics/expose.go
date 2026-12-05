package metrics

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protodelim"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// ProtobufContentType is the delimited protobuf scrape format, which carries
// native histograms.
var ProtobufContentType = string(expfmt.FmtProtoDelim)

// NegotiateScrape picks protobuf when the scraper prefers it, as Prometheus
// does when it ingests native histograms, and the text format otherwise.
func NegotiateScrape(h http.Header) Format {
	if expfmt.NegotiateAccept(h, expfmt.FmtProtoDelim, expfmt.FmtText).FormatType() == expfmt.TypeProtoDelim {
		return Protobuf
	}
	return Text
}

// WriteText sorts and encodes a detached snapshot in the text format. Native
// histograms are reduced to their count, sum and classic buckets.
func WriteText(w io.Writer, snapshot []Family) error {
	return Write(w, snapshot, Text)
}

// Write sorts and encodes a detached snapshot.
func Write(w io.Writer, snapshot []Family, format Format) error {
	writer := bufio.NewWriter(w)
	slices.SortFunc(snapshot, func(a, b Family) int { return strings.Compare(a.Name, b.Name) })
	for _, family := range snapshot {
		slices.SortFunc(family.Series, func(a, b Series) int { return strings.Compare(a.Key, b.Key) })
		var err error
		if format == Protobuf {
			_, err = protodelim.MarshalTo(writer, metricFamily(family))
		} else {
			_, err = expfmt.MetricFamilyToText(writer, metricFamily(family))
		}
		if err != nil {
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
	case Summary:
		kind = dto.MetricType_SUMMARY
	case Untyped:
		kind = dto.MetricType_UNTYPED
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
			if hist.Native != nil {
				nativeDTO(sample.Histogram, hist.Native)
			}
		case Summary:
			summary := series.Summary
			sample.Summary = &dto.Summary{SampleCount: &summary.Count, SampleSum: &summary.Sum}
			for _, q := range summary.Quantiles {
				sample.Summary.Quantile = append(sample.Summary.Quantile, &dto.Quantile{Quantile: &q.Quantile, Value: &q.Value})
			}
		case Untyped:
			sample.Untyped = &dto.Untyped{Value: &series.Value}
		default:
			sample.Gauge = &dto.Gauge{Value: &series.Value}
		}
		out.Metric = append(out.Metric, sample)
	}
	return out
}

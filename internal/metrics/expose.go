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
	"github.com/prometheus/common/model"
)

// ProtobufContentType is the delimited protobuf scrape format, which carries
// native histograms.
var ProtobufContentType = string(expfmt.FmtProtoDelim)

// Encoding is a negotiated scrape response format.
type Encoding struct {
	Format Format
	// Escaping says how names outside the legacy character set are written.
	// model.NoEscaping writes them as UTF-8.
	Escaping    model.EscapingScheme
	ContentType string
}

// NegotiateScrape picks protobuf when the scraper prefers it, as Prometheus
// does when it ingests native histograms, and the text format otherwise.
// UTF-8 names are written as is only to scrapers that announce
// escaping=allow-utf-8; others receive them escaped with underscores.
func NegotiateScrape(h http.Header) Encoding {
	format := expfmt.NegotiateAccept(h, expfmt.FmtProtoDelim, expfmt.FmtText, expfmt.FmtText_1_0_0)
	encoding := Encoding{Format: Text, Escaping: format.ToEscapingScheme(), ContentType: string(format)}
	if format.FormatType() == expfmt.TypeProtoDelim {
		encoding.Format = Protobuf
	}
	return encoding
}

// Write sorts and encodes a detached snapshot with legacy names escaped by
// underscores. The text format reduces native histograms to their count, sum
// and classic buckets.
func Write(w io.Writer, snapshot []Family, format Format) error {
	return Encode(w, snapshot, Encoding{Format: format, Escaping: model.UnderscoreEscaping})
}

// Encode sorts and encodes a detached snapshot in a negotiated encoding.
func Encode(w io.Writer, snapshot []Family, encoding Encoding) error {
	writer := bufio.NewWriter(w)
	slices.SortFunc(snapshot, func(a, b Family) int { return strings.Compare(a.Name, b.Name) })
	for _, family := range snapshot {
		slices.SortFunc(family.Series, func(a, b Series) int { return strings.Compare(a.Key, b.Key) })
		mf := metricFamily(family)
		if encoding.Escaping != model.NoEscaping && !legacyNames(family) {
			mf = model.EscapeMetricFamily(mf, encoding.Escaping)
		}
		var err error
		if encoding.Format == Protobuf {
			_, err = protodelim.MarshalTo(writer, mf)
		} else {
			_, err = expfmt.MetricFamilyToText(writer, mf)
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

// legacyNames reports whether the family's name and label names all use the
// legacy character set, so escaping would not change them.
func legacyNames(family Family) bool {
	if !model.LegacyValidation.IsValidMetricName(family.Name) {
		return false
	}
	for _, series := range family.Series {
		for _, label := range series.Labels {
			if !model.LegacyValidation.IsValidLabelName(label.Name) {
				return false
			}
		}
	}
	return true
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

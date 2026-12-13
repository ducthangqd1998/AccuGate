package metrics

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// ContentType is the text exposition format AccuGate serves.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// Limits bound the size of one parsed push.
type Limits struct {
	MaxSamples         int
	MaxLabelsPerSeries int
	MaxLabelValueBytes int
	MaxNameBytes       int
	MaxHelpBytes       int
	MaxBuckets         int
	// UTF8Names accepts any UTF-8 metric and label names, as Prometheus 3
	// does, instead of the legacy character set.
	UTF8Names bool
}

// Format is a push body encoding.
type Format uint8

const (
	// Text is the Prometheus text format, versions 0.0.4 and 1.0.0.
	Text Format = iota
	// Protobuf is length-delimited io.prometheus.client.MetricFamily messages.
	Protobuf
	// OTLP is an OpenTelemetry ExportMetricsServiceRequest in protobuf.
	OTLP
)

// Parse returns normalized families and the number of parsed samples,
// including samples rejected during semantic validation. Grouping labels are
// set on every sample before drop_labels apply, replacing pushed labels of
// the same name, as the Pushgateway does with its grouping key.
func Parse(body []byte, format Format, limits Limits, policies Policies, grouping []Label) ([]Family, int, error) {
	switch format {
	case Protobuf:
		return parseProtobuf(body, limits, policies, grouping)
	case OTLP:
		return parseOTLP(body, limits, policies)
	}
	return parseText(body, limits, policies, grouping)
}

// parseText parses the text format. Histograms and summaries need a second
// flat pass because the DTO parser folds repeated count and sum lines together
// and truncates fractional counts.
func parseText(body []byte, limits Limits, policies Policies, grouping []Label) ([]Family, int, error) {
	parser := expfmt.NewTextParser(limits.scheme())
	parsed, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		return nil, 0, fmt.Errorf("invalid Prometheus text: %w", err)
	}
	for _, family := range parsed {
		setGrouping(family, grouping)
	}

	var count int
	histograms := make(map[string]*dto.MetricFamily)
	var summaries []string
	for _, family := range parsed {
		switch family.GetType() {
		case dto.MetricType_HISTOGRAM:
			histograms[family.GetName()] = family
		case dto.MetricType_SUMMARY:
			summaries = append(summaries, family.GetName())
			count += sampleCount(family)
		default:
			count += sampleCount(family)
		}
	}
	if len(summaries) > 0 {
		if err := checkSummaryText(body, summaries); err != nil {
			return nil, count, err
		}
	}
	batch := make([]Family, 0, len(parsed))
	if len(histograms) > 0 {
		histBatch, components, err := parseHistograms(body, limits, policies, histograms, grouping)
		count += components
		if err != nil {
			return nil, count, err
		}
		batch = append(batch, histBatch...)
	}
	if count == 0 {
		return nil, 0, errors.New("batch contains no samples")
	}
	if count > limits.MaxSamples {
		return nil, count, errors.New("batch exceeds the sample limit")
	}

	for _, raw := range parsed {
		if raw.GetType() == dto.MetricType_HISTOGRAM {
			continue
		}
		family, err := normalizeFamily(raw, limits, policies.For(raw.GetName()))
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

func normalizeFamily(raw *dto.MetricFamily, limits Limits, policy Policy) (Family, error) {
	name, help := raw.GetName(), raw.GetHelp()
	if err := validateMetadata(name, help, limits); err != nil {
		return Family{}, err
	}

	var kind Kind
	switch raw.GetType() {
	case dto.MetricType_COUNTER:
		kind = Counter
	case dto.MetricType_GAUGE:
		kind = Gauge
	case dto.MetricType_SUMMARY:
		kind = Summary
	case dto.MetricType_UNTYPED:
		kind = Untyped
	default:
		return Family{}, errors.New("unsupported metric type")
	}
	mode, err := acceptMode(kind, policy)
	if err != nil {
		return Family{}, err
	}

	family := Family{
		Name: name, Help: help, Kind: kind, Mode: mode, TTL: policy.TTL, MaxSeries: policy.MaxSeries,
		Series: make([]Series, 0, len(raw.Metric)),
	}
	seen := newSeriesSet(mode, len(raw.Metric))
	for _, sample := range raw.Metric {
		series, err := normalizeSeries(sample, kind, limits, labelRulesOf(name, policy))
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

// acceptMode returns the policy's mode for kind, or an error if the group
// rejects that metric type.
func acceptMode(kind Kind, policy Policy) (Mode, error) {
	mode := policy.ModeFor(kind)
	if mode == Reject {
		return "", fmt.Errorf("%s input is rejected; set %s_mode for this group or metric", kind, kind)
	}
	return mode, nil
}

// seriesSet rejects series that would collide within one batch. Cumulative
// mode tracks sources, so several sources may feed one exported series.
type seriesSet struct {
	byKey map[string]struct{}
	mode  Mode
}

func newSeriesSet(mode Mode, size int) seriesSet {
	return seriesSet{byKey: make(map[string]struct{}, size), mode: mode}
}

func (s seriesSet) add(series Series) error {
	key := series.Key
	if s.mode == Cumulative {
		key = series.SourceKey()
	}
	if _, exists := s.byKey[key]; exists {
		return errors.New("duplicate series in batch")
	}
	s.byKey[key] = struct{}{}
	return nil
}

func validateMetadata(name, help string, limits Limits) error {
	if len(name) > limits.MaxNameBytes {
		return errors.New("name exceeds the byte limit")
	}
	if !limits.MetricNameValid(name) {
		return errors.New("invalid metric name")
	}
	if len(help) > limits.MaxHelpBytes || !utf8.ValidString(help) {
		return errors.New("invalid or oversized HELP")
	}
	return nil
}

func normalizeSeries(sample *dto.Metric, kind Kind, limits Limits, rules labelRules) (Series, error) {
	if sample.TimestampMs != nil {
		return Series{}, errors.New("sample timestamps are unsupported")
	}
	series, err := normalizeLabels(sample.Label, limits, rules)
	if err != nil {
		return Series{}, err
	}
	var value float64
	switch kind {
	case Counter:
		value = sample.GetCounter().GetValue()
		if value < 0 {
			return Series{}, errors.New("counter value must be non-negative")
		}
	case Untyped:
		value = sample.GetUntyped().GetValue()
	case Summary:
		summary, err := normalizeSummary(sample.GetSummary(), limits)
		series.Summary = summary
		return series, err
	default:
		value = sample.GetGauge().GetValue()
	}
	if !finite(value) {
		return Series{}, errors.New("sample value must be finite")
	}
	series.Value = value
	return series, nil
}

// normalizeSummary validates a summary. Quantile values may be NaN, which
// clients report before the first observation.
func normalizeSummary(raw *dto.Summary, limits Limits) (*SummaryValue, error) {
	if raw == nil {
		return nil, errors.New("summary metric has no summary value")
	}
	if raw.GetSampleCount() > MaxHistogramCount {
		return nil, errors.New("summary count must be a non-negative integer in the exact float64 range")
	}
	if !finite(raw.GetSampleSum()) {
		return nil, errors.New("summary sum must be finite")
	}
	if len(raw.Quantile) > limits.MaxBuckets {
		return nil, errors.New("summary exceeds the quantile limit")
	}
	out := &SummaryValue{Count: raw.GetSampleCount(), Sum: raw.GetSampleSum(), Quantiles: make([]Quantile, 0, len(raw.Quantile))}
	for _, q := range raw.Quantile {
		rank, value := q.GetQuantile(), q.GetValue()
		if !(rank >= 0 && rank <= 1) || math.IsInf(value, 0) {
			return nil, errors.New("summary quantiles must be within [0, 1] with finite or NaN values")
		}
		out.Quantiles = append(out.Quantiles, Quantile{Quantile: rank, Value: value})
	}
	slices.SortFunc(out.Quantiles, func(a, b Quantile) int { return cmp.Compare(a.Quantile, b.Quantile) })
	for i := 1; i < len(out.Quantiles); i++ {
		if out.Quantiles[i-1].Quantile == out.Quantiles[i].Quantile {
			return nil, errors.New("duplicate summary quantile")
		}
	}
	return out, nil
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

// labelRules are the label transformations of one family's samples.
type labelRules struct {
	family  string
	relabel []RelabelRule
	drop    []string
}

func labelRulesOf(family string, policy Policy) labelRules {
	return labelRules{family: family, relabel: policy.Relabel, drop: policy.DropLabels}
}

// errDropped reports a sample a relabel rule removed; callers skip it.
var errDropped = errors.New("sample dropped by relabeling")

// normalizeLabels validates a sample's labels and derives its identities:
// relabel rules run first, then the source key is taken, then drop_labels
// remove labels from the exported series.
func normalizeLabels(rawLabels []*dto.LabelPair, limits Limits, rules labelRules) (Series, error) {
	if len(rawLabels) > limits.MaxLabelsPerSeries {
		return Series{}, errors.New("sample exceeds the label limit")
	}
	labels := make([]Label, 0, len(rawLabels))
	for _, raw := range rawLabels {
		name, value := raw.GetName(), raw.GetValue()
		if len(name) > limits.MaxNameBytes || !limits.LabelNameValid(name) {
			return Series{}, errors.New("invalid or oversized label name")
		}
		if len(value) > limits.MaxLabelValueBytes || !utf8.ValidString(value) {
			return Series{}, errors.New("invalid or oversized label value")
		}
		if value != "" {
			labels = append(labels, Label{Name: name, Value: value})
		}
	}
	if len(rules.relabel) > 0 {
		var keep bool
		if labels, keep = relabel(rules.relabel, rules.family, labels); !keep {
			return Series{}, errDropped
		}
		if len(labels) > limits.MaxLabelsPerSeries {
			return Series{}, errors.New("relabeled sample exceeds the label limit")
		}
		for _, label := range labels {
			if len(label.Value) > limits.MaxLabelValueBytes {
				return Series{}, errors.New("relabeled label value exceeds the byte limit")
			}
		}
	}
	slices.SortFunc(labels, func(a, b Label) int { return strings.Compare(a.Name, b.Name) })
	kept := make([]Label, 0, len(labels))
	for _, label := range labels {
		if !slices.Contains(rules.drop, label.Name) {
			kept = append(kept, label)
		}
	}
	series := Series{Key: labelKey(kept), Labels: kept}
	if len(kept) != len(labels) {
		series.Source = labelKey(labels)
	}
	return series, nil
}

// labelKey encodes sorted labels unambiguously.
func labelKey(labels []Label) string {
	var key []byte
	for _, label := range labels {
		key = binary.AppendUvarint(key, uint64(len(label.Name)))
		key = append(key, label.Name...)
		key = binary.AppendUvarint(key, uint64(len(label.Value)))
		key = append(key, label.Value...)
	}
	return string(key)
}

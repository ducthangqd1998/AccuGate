package metrics

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// MaxHistogramCount bounds histogram and summary counts. Classic text samples
// encode counts as float64, so inputs and totals stay within the range where
// every integer is exactly represented.
const MaxHistogramCount = 1<<53 - 1

// Bucket is a classic histogram bucket with its cumulative count.
type Bucket struct {
	Upper float64
	Count uint64
}

// Distribution is a histogram value: count, sum, classic buckets and an
// optional native part.
type Distribution struct {
	Count   uint64
	Sum     float64
	Buckets []Bucket // Classic buckets including +Inf; empty for a native-only histogram.
	Native  *Native  // Native buckets, from protobuf input only.
}

// WireNames lists the sample names a family exposes, which no other family
// in the group may use.
func (f Family) WireNames() []string {
	switch f.Kind {
	case Histogram:
		return []string{f.Name, f.Name + "_bucket", f.Name + "_count", f.Name + "_sum"}
	case Summary:
		return []string{f.Name, f.Name + "_count", f.Name + "_sum"}
	}
	return []string{f.Name}
}

type histogramSeries struct {
	series   Series
	hasCount bool
	hasSum   bool
}

func parseHistograms(body []byte, limits Limits, policies Policies, typed map[string]*dto.MetricFamily, grouping []Label) ([]Family, int, error) {
	for name, meta := range typed {
		if _, err := acceptMode(Histogram, policies.For(name)); err != nil {
			return nil, 0, fmt.Errorf("metric %q: %w", name, err)
		}
		// Validate generated names against the same bound as scalar names.
		if err := validateMetadata(name+"_bucket", meta.GetHelp(), limits); err != nil {
			return nil, 0, fmt.Errorf("metric %q: %w", name, err)
		}
	}

	raw, err := flatFamilies(body)
	if err != nil {
		return nil, 0, err
	}
	for _, family := range raw {
		setGrouping(family, grouping)
	}

	result := make([]Family, 0, len(typed))
	var count int
	for name, meta := range typed {
		if raw[name] != nil {
			return nil, count, fmt.Errorf("metric %q: histogram samples require component suffixes", name)
		}
		policy := policies.For(name)
		entries := make(map[string]*histogramSeries)
		for _, suffix := range []string{"_bucket", "_count", "_sum"} {
			for _, sample := range raw[name+suffix].GetMetric() {
				count++
				if count > limits.MaxSamples {
					return nil, count, errors.New("batch exceeds the sample limit")
				}
				if err := addHistogramPart(entries, suffix, sample, limits, labelRulesOf(name, policy)); err != nil {
					return nil, count, fmt.Errorf("metric %q: %w", name, err)
				}
			}
		}
		mode := policy.ModeFor(Histogram)
		family := Family{Name: name, Help: meta.GetHelp(), Kind: Histogram, Mode: mode, TTL: policy.TTL, MaxSeries: policy.MaxSeries}
		family.Series = make([]Series, 0, len(entries))
		seen := newSeriesSet(mode, len(entries))
		for _, entry := range entries {
			if err := entry.validate(); err != nil {
				return nil, count, fmt.Errorf("metric %q: %w", name, err)
			}
			if err := seen.add(entry.series); err != nil {
				return nil, count, fmt.Errorf("metric %q: %w", name, err)
			}
			family.Series = append(family.Series, entry.series)
		}
		if len(family.Series) == 0 {
			if len(policy.Relabel) > 0 {
				continue // every series was dropped by relabeling
			}
			return nil, count, fmt.Errorf("metric %q: missing histogram components", name)
		}
		result = append(result, family)
	}
	return result, count, nil
}

func addHistogramPart(entries map[string]*histogramSeries, suffix string, raw *dto.Metric, limits Limits, rules labelRules) error {
	if raw.TimestampMs != nil {
		return errors.New("sample timestamps are unsupported")
	}
	labels := make([]*dto.LabelPair, 0, len(raw.Label))
	var boundary *string
	for _, label := range raw.Label {
		if label.GetName() == "le" {
			boundary = label.Value
		} else {
			labels = append(labels, label)
		}
	}
	if (suffix == "_bucket") != (boundary != nil) {
		return errors.New("only histogram buckets must include an le label")
	}
	series, err := normalizeLabels(labels, limits, rules)
	if errors.Is(err, errDropped) {
		return nil
	}
	if err != nil {
		return err
	}
	// Group components by their source labels; distinct sources that
	// drop_labels merge are checked as duplicates afterwards.
	entry := entries[series.SourceKey()]
	if entry == nil {
		series.Hist = &Distribution{}
		entry = &histogramSeries{series: series}
		entries[series.SourceKey()] = entry
	}
	hist := entry.series.Hist
	value := raw.GetUntyped().GetValue()
	if !finite(value) {
		return errors.New("histogram values must be finite")
	}
	if suffix != "_sum" && (value < 0 || value > MaxHistogramCount || math.Trunc(value) != value) {
		return errors.New("histogram counts must be non-negative integers in the exact float64 range")
	}
	switch suffix {
	case "_count":
		if entry.hasCount {
			return errors.New("duplicate histogram count")
		}
		hist.Count, entry.hasCount = uint64(value), true
	case "_sum":
		if entry.hasSum {
			return errors.New("duplicate histogram sum")
		}
		hist.Sum, entry.hasSum = value, true
	case "_bucket":
		if len(hist.Buckets) == limits.MaxBuckets {
			return errors.New("histogram exceeds the bucket limit")
		}
		upper, err := strconv.ParseFloat(*boundary, 64)
		if err != nil || math.IsNaN(upper) || math.IsInf(upper, -1) {
			return errors.New("invalid histogram boundary")
		}
		hist.Buckets = append(hist.Buckets, Bucket{Upper: upper, Count: uint64(value)})
	}
	return nil
}

// flatFamilies parses already-validated text without TYPE directives. Every
// line then becomes an untyped sample, so repeated count, sum, bucket and
// quantile lines stay visible, and counts keep their fractional part.
func flatFamilies(body []byte) (map[string]*dto.MetricFamily, error) {
	var flat bytes.Buffer
	for line := range bytes.SplitAfterSeq(body, []byte("\n")) {
		comment := bytes.TrimLeft(line, " \t")
		if len(comment) > 0 && comment[0] == '#' {
			fields := bytes.Fields(comment[1:])
			if len(fields) > 0 && bytes.Equal(fields[0], []byte("TYPE")) {
				continue
			}
		}
		flat.Write(line)
	}
	// The typed parse already validated names under the configured scheme.
	parser := expfmt.NewTextParser(model.UTF8Validation)
	raw, err := parser.TextToMetricFamilies(&flat)
	if err != nil {
		return nil, fmt.Errorf("read metric components: %w", err)
	}
	return raw, nil
}

// checkSummaryText rejects text summaries whose lines the typed parser would
// silently fold: repeated lines for one series, and fractional counts.
func checkSummaryText(body []byte, names []string) error {
	raw, err := flatFamilies(body)
	if err != nil {
		return err
	}
	for _, name := range names {
		for _, component := range []string{name, name + "_sum", name + "_count"} {
			seen := make(map[string]struct{})
			for _, sample := range raw[component].GetMetric() {
				key := labelKey(dtoLabels(sample.Label))
				if _, duplicate := seen[key]; duplicate {
					return fmt.Errorf("metric %q: duplicate summary line", name)
				}
				seen[key] = struct{}{}
				if value := sample.GetUntyped().GetValue(); component == name+"_count" && math.Trunc(value) != value {
					return fmt.Errorf("metric %q: summary count must be an integer", name)
				}
			}
		}
	}
	return nil
}

func dtoLabels(raw []*dto.LabelPair) []Label {
	labels := make([]Label, 0, len(raw))
	for _, label := range raw {
		labels = append(labels, Label{Name: label.GetName(), Value: label.GetValue()})
	}
	slices.SortFunc(labels, func(a, b Label) int { return strings.Compare(a.Name, b.Name) })
	return labels
}

func (entry *histogramSeries) validate() error {
	hist := entry.series.Hist
	if !entry.hasCount || !entry.hasSum || (len(hist.Buckets) == 0 && hist.Native == nil) {
		return errors.New("histogram requires count, sum and buckets")
	}
	if len(hist.Buckets) == 0 {
		return nil
	}
	slices.SortFunc(hist.Buckets, func(a, b Bucket) int { return cmp.Compare(a.Upper, b.Upper) })
	terminal := hist.Buckets[len(hist.Buckets)-1]
	if !math.IsInf(terminal.Upper, 1) || terminal.Count != hist.Count {
		return errors.New("histogram +Inf bucket must equal its count")
	}
	for i := 1; i < len(hist.Buckets); i++ {
		if hist.Buckets[i-1].Upper == hist.Buckets[i].Upper || hist.Buckets[i-1].Count > hist.Buckets[i].Count {
			return errors.New("histogram boundaries must be unique and counts must be cumulative")
		}
	}
	return nil
}

// scheme returns the name validation scheme the limits select.
func (l Limits) scheme() model.ValidationScheme {
	if l.UTF8Names {
		return model.UTF8Validation
	}
	return model.LegacyValidation
}

// LabelNameValid reports whether name is a valid label name under the
// configured scheme and is not reserved for Prometheus internals.
func (l Limits) LabelNameValid(name string) bool {
	return l.scheme().IsValidLabelName(name) && !strings.HasPrefix(name, "__")
}

// MetricNameValid reports whether name is a valid metric name under the
// configured scheme.
func (l Limits) MetricNameValid(name string) bool {
	return l.scheme().IsValidMetricName(name)
}

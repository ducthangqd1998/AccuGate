package metrics

import (
	"encoding/binary"
	"slices"
	"strings"

	dto "github.com/prometheus/client_model/go"
)

// setGrouping sets grouping labels on every metric of a family, replacing
// any pushed label with the same name.
func setGrouping(family *dto.MetricFamily, grouping []Label) {
	if len(grouping) == 0 {
		return
	}
	for _, metric := range family.Metric {
		labels := make([]*dto.LabelPair, 0, len(metric.Label)+len(grouping))
		for _, label := range metric.Label {
			if !slices.ContainsFunc(grouping, func(g Label) bool { return g.Name == label.GetName() }) {
				labels = append(labels, label)
			}
		}
		for _, g := range grouping {
			labels = append(labels, &dto.LabelPair{Name: &g.Name, Value: &g.Value})
		}
		metric.Label = labels
	}
}

// NewSeries returns a series with sorted labels and its key. Empty label
// values are dropped, as in parsed input.
func NewSeries(labels []Label) Series {
	out := make([]Label, 0, len(labels))
	for _, label := range labels {
		if label.Value != "" {
			out = append(out, label)
		}
	}
	slices.SortFunc(out, func(a, b Label) int { return strings.Compare(a.Name, b.Name) })
	return Series{Key: labelKey(out), Labels: out}
}

// DecodeLabelKey reverses the series key encoding.
func DecodeLabelKey(key string) []Label {
	var labels []Label
	data := []byte(key)
	read := func() (string, bool) {
		n, size := binary.Uvarint(data)
		if size <= 0 {
			return "", false
		}
		data = data[size:]
		if n > uint64(len(data)) {
			return "", false
		}
		end := int(n) //nolint:gosec // n is at most len(data), checked above
		value := string(data[:end])
		data = data[end:]
		return value, true
	}
	for len(data) > 0 {
		name, ok := read()
		if !ok {
			return nil
		}
		value, ok := read()
		if !ok {
			return nil
		}
		labels = append(labels, Label{Name: name, Value: value})
	}
	return labels
}

// Matches reports whether labels contain every matcher label with its value.
// A matcher with an empty value requires the label to be absent, since
// stored series never carry empty label values.
func Matches(labels, matchers []Label) bool {
	for _, matcher := range matchers {
		if matcher.Value == "" {
			if slices.ContainsFunc(labels, func(l Label) bool { return l.Name == matcher.Name }) {
				return false
			}
			continue
		}
		if !slices.Contains(labels, matcher) {
			return false
		}
	}
	return true
}

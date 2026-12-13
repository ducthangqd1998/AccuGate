// Package metrics parses, normalizes and encodes Prometheus metric families
// in the text and protobuf formats.
package metrics

import (
	"slices"
	"time"
)

// Kind is a metric type.
type Kind uint8

// Metric kinds.
const (
	Counter Kind = iota + 1
	Gauge
	Histogram
	Summary
	Untyped
)

func (k Kind) String() string {
	switch k {
	case Counter:
		return "counter"
	case Gauge:
		return "gauge"
	case Histogram:
		return "histogram"
	case Summary:
		return "summary"
	case Untyped:
		return "untyped"
	}
	return "unknown"
}

// Mode is how pushes of a metric combine with the value already held.
type Mode string

const (
	// Reject refuses the metric type. It is the default for counters and histograms.
	Reject Mode = "reject"
	// Delta adds each pushed value, for producers that push per-run increments.
	Delta Mode = "delta"
	// Latest replaces the held value, like the Pushgateway.
	Latest Mode = "latest"
	// Cumulative treats pushed values as running totals per source series
	// (the label set before drop_labels) and adds each source's increase,
	// counting a decrease as a reset.
	Cumulative Mode = "cumulative"
	// Sum adds gauge values.
	Sum Mode = "sum"
	// Min keeps the smallest gauge value.
	Min Mode = "min"
	// Max keeps the largest gauge value.
	Max Mode = "max"
)

// Policy is the resolved behavior for one metric name. Zero modes mean
// Latest for gauges and Reject for every other type.
type Policy struct {
	Counter    Mode
	Histogram  Mode
	Gauge      Mode
	Summary    Mode
	Untyped    Mode
	TTL        time.Duration
	DropLabels []string
	// MaxSeries caps the exported series of one metric, counted like the
	// group's max_series. Zero means only the group limit applies.
	MaxSeries int
	// Relabel is the group's relabel rules, set by Policies.For.
	Relabel []RelabelRule
}

// ModeFor returns the effective mode for a metric type.
func (p Policy) ModeFor(kind Kind) Mode {
	var mode, fallback Mode
	switch kind {
	case Counter:
		mode, fallback = p.Counter, Reject
	case Histogram:
		mode, fallback = p.Histogram, Reject
	case Summary:
		mode, fallback = p.Summary, Reject
	case Untyped:
		mode, fallback = p.Untyped, Reject
	default:
		mode, fallback = p.Gauge, Latest
	}
	if mode == "" {
		return fallback
	}
	return mode
}

// Policies are a group's default aggregation policy and exact metric-name rules.
type Policies struct {
	Default Policy
	Rules   map[string]Policy
	// Relabel rules apply to every sample of the group.
	Relabel []RelabelRule
}

// For returns the policy that applies to the metric name.
func (p Policies) For(name string) Policy {
	policy, ok := p.Rules[name]
	if !ok {
		policy = p.Default
	}
	policy.Relabel = p.Relabel
	return policy
}

// Label is a label name and value.
type Label struct {
	Name  string
	Value string
}

// Series is one labeled sample of a family. Exactly one value field applies,
// depending on the family's kind.
type Series struct {
	Key    string
	Labels []Label
	// Source identifies the input series before drop_labels when it differs
	// from Key. Cumulative mode tracks running totals per source.
	Source  string
	Value   float64
	Hist    *Distribution
	Summary *SummaryValue
}

// SummaryValue is a summary's count, sum and precomputed quantiles.
type SummaryValue struct {
	Count     uint64
	Sum       float64
	Quantiles []Quantile
}

// Quantile is a summary quantile and its value.
type Quantile struct {
	Quantile float64
	Value    float64
}

// Clone returns a deep copy, or nil.
func (s *SummaryValue) Clone() *SummaryValue {
	if s == nil {
		return nil
	}
	out := *s
	out.Quantiles = slices.Clone(s.Quantiles)
	return &out
}

// SourceKey returns the identity cumulative mode tracks.
func (s Series) SourceKey() string {
	if s.Source != "" {
		return s.Source
	}
	return s.Key
}

// Family is a normalized metric family.
type Family struct {
	Name string
	Help string
	Kind Kind
	Mode Mode
	TTL  time.Duration
	// MaxSeries is the policy's per-metric series cap, or zero.
	MaxSeries int
	Series    []Series
}

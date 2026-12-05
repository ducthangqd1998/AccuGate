package metrics

import "time"

type Kind uint8

const (
	Counter Kind = iota + 1
	Gauge
	Histogram
)

func (k Kind) String() string {
	switch k {
	case Counter:
		return "counter"
	case Gauge:
		return "gauge"
	case Histogram:
		return "histogram"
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
	// Sum, Min and Max combine gauge values.
	Sum Mode = "sum"
	Min Mode = "min"
	Max Mode = "max"
)

// Policy is the resolved behavior for one metric name. Zero modes mean
// Reject for counters and histograms and Latest for gauges.
type Policy struct {
	Counter    Mode
	Histogram  Mode
	Gauge      Mode
	TTL        time.Duration
	DropLabels []string
}

// ModeFor returns the effective mode for a metric type.
func (p Policy) ModeFor(kind Kind) Mode {
	var mode, fallback Mode
	switch kind {
	case Counter:
		mode, fallback = p.Counter, Reject
	case Histogram:
		mode, fallback = p.Histogram, Reject
	default:
		mode, fallback = p.Gauge, Latest
	}
	if mode == "" {
		return fallback
	}
	return mode
}

type Policies struct {
	Default Policy
	Rules   map[string]Policy
}

func (p Policies) For(name string) Policy {
	if rule, ok := p.Rules[name]; ok {
		return rule
	}
	return p.Default
}

type Label struct {
	Name  string
	Value string
}

type Series struct {
	Key    string
	Labels []Label
	// Source identifies the input series before drop_labels when it differs
	// from Key. Cumulative mode tracks running totals per source.
	Source string
	Value  float64
	Hist   *Distribution
}

// SourceKey returns the identity cumulative mode tracks.
func (s Series) SourceKey() string {
	if s.Source != "" {
		return s.Source
	}
	return s.Key
}

type Family struct {
	Name   string
	Help   string
	Kind   Kind
	Mode   Mode
	TTL    time.Duration
	Series []Series
}

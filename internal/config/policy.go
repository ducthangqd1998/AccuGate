package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

func resolvePolicy(base Group, overrides policyYAML, global store.Limits, maxInflight int, names metrics.Limits) (Group, error) {
	if overrides.MaxInflightPushes != nil {
		base.MaxInflightPushes = *overrides.MaxInflightPushes
	}
	if base.MaxInflightPushes <= 0 || base.MaxInflightPushes > maxInflight {
		return Group{}, errors.New("max_inflight_pushes must be positive and within server.max_inflight_pushes")
	}
	if overrides.MaxSeries != nil {
		base.Limits.MaxSeries = *overrides.MaxSeries
	}
	if overrides.MaxStateBytes != nil {
		base.Limits.MaxBytes = *overrides.MaxStateBytes
	}
	if base.Limits.MaxSeries <= 0 || base.Limits.MaxSeries > global.MaxSeries ||
		base.Limits.MaxBytes <= 0 || base.Limits.MaxBytes > global.MaxBytes {
		return Group{}, errors.New("series and byte limits must be positive and within the global limits")
	}
	policy, err := resolveAggregation(base.Policies.Default, overrides.aggregationYAML, names)
	base.Policies.Default = policy
	return base, err
}

// resolveAggregation applies overrides to base. names validates drop_labels
// entries under the configured name scheme.
func resolveAggregation(base metrics.Policy, overrides aggregationYAML, names metrics.Limits) (metrics.Policy, error) {
	for _, field := range []struct {
		value   *string
		target  *metrics.Mode
		key     string
		allowed []metrics.Mode
	}{
		{overrides.CounterMode, &base.Counter, "counter_mode", accumulatingModes},
		{overrides.HistogramMode, &base.Histogram, "histogram_mode", accumulatingModes},
		{overrides.GaugeMode, &base.Gauge, "gauge_mode", gaugeModes},
		{overrides.SummaryMode, &base.Summary, "summary_mode", summaryModes},
		{overrides.UntypedMode, &base.Untyped, "untyped_mode", untypedModes},
	} {
		if field.value == nil {
			continue
		}
		mode := metrics.Mode(*field.value)
		if !slices.Contains(field.allowed, mode) {
			return metrics.Policy{}, fmt.Errorf("%s must be one of %s", field.key, joinModes(field.allowed))
		}
		*field.target = mode
	}
	if overrides.TTL != nil {
		if *overrides.TTL < 0 {
			return metrics.Policy{}, errors.New("ttl must be non-negative")
		}
		base.TTL = *overrides.TTL
	}
	if overrides.DropLabels != nil {
		base.DropLabels = slices.Clone(*overrides.DropLabels)
		slices.Sort(base.DropLabels)
		for i, label := range base.DropLabels {
			if !names.LabelNameValid(label) || label == "le" || (i > 0 && base.DropLabels[i-1] == label) {
				return metrics.Policy{}, fmt.Errorf("invalid or duplicate drop_labels entry %q", label)
			}
		}
	}
	return base, nil
}

func joinModes(modes []metrics.Mode) string {
	names := make([]string, len(modes))
	for i, mode := range modes {
		names[i] = string(mode)
	}
	return strings.Join(names, ", ")
}

var (
	accumulatingModes = []metrics.Mode{metrics.Reject, metrics.Delta, metrics.Latest, metrics.Cumulative}
	gaugeModes        = []metrics.Mode{metrics.Latest, metrics.Sum, metrics.Min, metrics.Max}
	summaryModes      = []metrics.Mode{metrics.Reject, metrics.Latest}
	untypedModes      = []metrics.Mode{metrics.Reject, metrics.Latest, metrics.Sum, metrics.Min, metrics.Max}
)

// resolveRelabel compiles a group's relabel rules once, at load and reload.
func resolveRelabel(raw []relabelYAML, limits metrics.Limits) ([]metrics.RelabelRule, error) {
	if len(raw) > MaxRelabelRules {
		return nil, fmt.Errorf("relabel: configure at most %d rules", MaxRelabelRules)
	}
	var rules []metrics.RelabelRule
	for i, r := range raw {
		rule, err := metrics.CompileRelabel(metrics.RelabelRule{
			Action: metrics.RelabelAction(r.Action), SourceLabels: r.SourceLabels, Separator: r.Separator,
			Regex: r.Regex, TargetLabel: r.TargetLabel, Replacement: r.Replacement,
		}, limits)
		if err != nil {
			return nil, fmt.Errorf("relabel[%d]: %w", i, err)
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

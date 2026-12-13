package metrics

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// RelabelAction is what a relabel rule does with a matching sample.
type RelabelAction string

// Relabel actions.
const (
	// RelabelKeep drops samples whose joined source labels do not match.
	RelabelKeep RelabelAction = "keep"
	// RelabelDrop drops samples whose joined source labels match.
	RelabelDrop RelabelAction = "drop"
	// RelabelReplace sets the target label to the expanded replacement when
	// the joined source labels match. An empty result removes the label.
	RelabelReplace RelabelAction = "replace"
	// RelabelLabelDrop removes every label whose name matches.
	RelabelLabelDrop RelabelAction = "labeldrop"
)

// RelabelRule rewrites the labels of each pushed sample, like a Prometheus
// metric_relabel_configs entry restricted to labels. Rules run in order
// after the grouping key is applied and before the source identity and
// drop_labels, so they change both what a series is and which producer
// cumulative mode tracks. __name__ can be read but not written.
type RelabelRule struct {
	Action       RelabelAction
	SourceLabels []string
	Separator    string
	Regex        string // anchored at both ends; empty means (.*)
	TargetLabel  string
	Replacement  string // empty means $1 for replace
	re           *regexp.Regexp
}

// Equal reports whether two rules are configured the same.
func (r RelabelRule) Equal(other RelabelRule) bool {
	return r.Action == other.Action && slices.Equal(r.SourceLabels, other.SourceLabels) && r.Separator == other.Separator &&
		r.Regex == other.Regex && r.TargetLabel == other.TargetLabel && r.Replacement == other.Replacement
}

// maxRelabelRegexBytes bounds a rule's expression. Go's regexp runs in
// linear time, so the length is the only cost to bound.
const maxRelabelRegexBytes = 1024

// CompileRelabel validates a rule and compiles its expression, applying
// defaults.
func CompileRelabel(r RelabelRule, limits Limits) (RelabelRule, error) {
	if r.Separator == "" {
		r.Separator = ";"
	}
	if r.Regex == "" {
		r.Regex = "(.*)"
	}
	if len(r.Regex) > maxRelabelRegexBytes {
		return RelabelRule{}, fmt.Errorf("regex exceeds %d bytes", maxRelabelRegexBytes)
	}
	re, err := regexp.Compile("^(?:" + r.Regex + ")$")
	if err != nil {
		return RelabelRule{}, fmt.Errorf("regex: %w", err)
	}
	r.re = re
	for _, name := range r.SourceLabels {
		if name != "__name__" && !limits.LabelNameValid(name) {
			return RelabelRule{}, fmt.Errorf("invalid source label %q", name)
		}
	}
	switch r.Action {
	case RelabelKeep, RelabelDrop:
		if len(r.SourceLabels) == 0 || r.TargetLabel != "" || r.Replacement != "" {
			return RelabelRule{}, fmt.Errorf("%s needs source_labels and no target_label or replacement", r.Action)
		}
	case RelabelReplace:
		if len(r.SourceLabels) == 0 {
			return RelabelRule{}, errors.New("replace needs source_labels")
		}
		if !limits.LabelNameValid(r.TargetLabel) || reservedLabel(r.TargetLabel) {
			return RelabelRule{}, fmt.Errorf("invalid or reserved target_label %q", r.TargetLabel)
		}
		if r.Replacement == "" {
			r.Replacement = "$1"
		}
	case RelabelLabelDrop:
		if len(r.SourceLabels) != 0 || r.TargetLabel != "" || r.Replacement != "" {
			return RelabelRule{}, errors.New("labeldrop takes only a regex")
		}
	default:
		return RelabelRule{}, fmt.Errorf("action must be keep, drop, replace or labeldrop, not %q", r.Action)
	}
	return r, nil
}

// reservedLabel names labels whose role is fixed by the exposition format.
func reservedLabel(name string) bool {
	return name == "le" || name == "quantile"
}

// relabel applies rules to sorted labels without empty values. It returns
// false when a rule drops the sample. family is the metric family's name,
// readable as __name__.
func relabel(rules []RelabelRule, family string, labels []Label) ([]Label, bool) {
	for _, rule := range rules {
		if rule.Action == RelabelLabelDrop {
			labels = slices.DeleteFunc(labels, func(l Label) bool { return rule.re.MatchString(l.Name) })
			continue
		}
		values := make([]string, len(rule.SourceLabels))
		for i, name := range rule.SourceLabels {
			if name == "__name__" {
				values[i] = family
				continue
			}
			if j := slices.IndexFunc(labels, func(l Label) bool { return l.Name == name }); j >= 0 {
				values[i] = labels[j].Value
			}
		}
		joined := strings.Join(values, rule.Separator)
		switch rule.Action {
		case RelabelKeep:
			if !rule.re.MatchString(joined) {
				return nil, false
			}
		case RelabelDrop:
			if rule.re.MatchString(joined) {
				return nil, false
			}
		case RelabelReplace:
			match := rule.re.FindStringSubmatchIndex(joined)
			if match == nil {
				continue
			}
			value := string(rule.re.ExpandString(nil, rule.Replacement, joined, match))
			labels = slices.DeleteFunc(labels, func(l Label) bool { return l.Name == rule.TargetLabel })
			if value != "" {
				labels = append(labels, Label{Name: rule.TargetLabel, Value: value})
			}
		}
	}
	return labels, true
}

// RelabelEqual reports whether two rule lists are configured the same.
func RelabelEqual(a, b []RelabelRule) bool {
	return slices.EqualFunc(a, b, RelabelRule.Equal)
}

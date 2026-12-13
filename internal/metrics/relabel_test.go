package metrics

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"
)

var relabelLimits = Limits{MaxSamples: 32, MaxLabelsPerSeries: 4, MaxLabelValueBytes: 32, MaxNameBytes: 64, MaxHelpBytes: 64, MaxBuckets: 8}

func compile(t *testing.T, rules ...RelabelRule) []RelabelRule {
	t.Helper()
	out := make([]RelabelRule, 0, len(rules))
	for _, r := range rules {
		c, err := CompileRelabel(r, relabelLimits)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

// toProtobuf re-encodes a text body as delimited protobuf, so both formats
// can be checked against the same rules.
func toProtobuf(t *testing.T, text string) []byte {
	t.Helper()
	parser := expfmt.NewTextParser(relabelLimits.scheme())
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	enc := expfmt.NewEncoder(&buf, expfmt.NewFormat(expfmt.TypeProtoDelim))
	for _, f := range families {
		if err := enc.Encode(f); err != nil {
			t.Fatal(err)
		}
	}
	return buf.Bytes()
}

func render(batch []Family) string {
	var lines []string
	for _, f := range batch {
		for _, s := range f.Series {
			line := f.Name
			for _, l := range s.Labels {
				line += " " + l.Name + "=" + l.Value
			}
			if s.Source != "" {
				line += " source:"
				for _, l := range DecodeLabelKey(s.Source) {
					line += " " + l.Name + "=" + l.Value
				}
			}
			if s.Hist != nil {
				line += " hist"
			}
			lines = append(lines, line)
		}
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func TestRelabelActionsAcrossFormats(t *testing.T) {
	t.Parallel()
	rules := compile(t,
		RelabelRule{Action: RelabelDrop, SourceLabels: []string{"__name__", "env"}, Regex: "jobs_total;dev"},
		RelabelRule{Action: RelabelReplace, SourceLabels: []string{"pod"}, Regex: "(web)-.*", TargetLabel: "app"},
		RelabelRule{Action: RelabelLabelDrop, Regex: "tmp_.*"},
		RelabelRule{Action: RelabelKeep, SourceLabels: []string{"team"}, Regex: "ops|dev"},
	)
	policies := Policies{
		Default: Policy{Counter: Cumulative, Gauge: Latest, Histogram: Delta, DropLabels: []string{"pod"}},
		Relabel: rules,
	}
	text := `# TYPE jobs_total counter
jobs_total{team="ops",env="prod",pod="web-1",tmp_id="x"} 1
jobs_total{team="ops",env="prod",pod="web-2"} 2
jobs_total{team="ops",env="dev",pod="web-3"} 3
jobs_total{team="qa",env="prod",pod="web-4"} 4
# TYPE depth gauge
depth{team="dev",pod="db-1"} 1
# TYPE lat histogram
lat_bucket{team="ops",pod="web-1",le="1"} 1
lat_bucket{team="ops",pod="web-1",le="+Inf"} 1
lat_sum{team="ops",pod="web-1"} 1
lat_count{team="ops",pod="web-1"} 1
lat_bucket{team="qa",le="+Inf"} 1
lat_sum{team="qa"} 1
lat_count{team="qa"} 1
`
	fromText, count, err := Parse([]byte(text), Text, relabelLimits, policies, nil)
	if err != nil || count != 12 {
		t.Fatalf("text = %v, %d", err, count)
	}
	fromProto, _, err := Parse(toProtobuf(t, text), Protobuf, relabelLimits, policies, nil)
	if err != nil {
		t.Fatalf("protobuf = %v", err)
	}
	want := strings.Join([]string{
		"depth team=dev source: pod=db-1 team=dev",
		"jobs_total app=web env=prod team=ops source: app=web env=prod pod=web-1 team=ops",
		"jobs_total app=web env=prod team=ops source: app=web env=prod pod=web-2 team=ops",
		"lat app=web team=ops source: app=web pod=web-1 team=ops hist",
	}, "\n")
	if got := render(fromText); got != want {
		t.Fatalf("text:\n%s\nwant:\n%s", got, want)
	}
	if got := render(fromProto); got != want {
		t.Fatalf("protobuf:\n%s\nwant:\n%s", got, want)
	}
}

func TestRelabelEdgeCases(t *testing.T) {
	t.Parallel()
	dropAll := Policies{Default: Policy{Gauge: Latest}, Relabel: compile(t, RelabelRule{Action: RelabelDrop, SourceLabels: []string{"__name__"}, Regex: ".*"})}
	batch, count, err := Parse([]byte("# TYPE g gauge\ng 1\n"), Text, relabelLimits, dropAll, nil)
	if err != nil || count != 1 || len(batch) != 0 {
		t.Fatalf("all dropped = %+v, %d, %v", batch, count, err)
	}
	// Two samples that become one series are a duplicate, as with drop_labels.
	merge := Policies{Default: Policy{Gauge: Latest}, Relabel: compile(t, RelabelRule{Action: RelabelLabelDrop, Regex: "pod"})}
	if _, _, err := Parse([]byte("# TYPE g gauge\ng{pod=\"a\"} 1\ng{pod=\"b\"} 1\n"), Text, relabelLimits, merge, nil); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("merged samples = %v", err)
	}
	// Relabeling before the source key means cumulative mode cannot tell the
	// merged producers apart either.
	cumulative := merge
	cumulative.Default.Counter = Cumulative
	if _, _, err := Parse([]byte("# TYPE c counter\nc{pod=\"a\"} 1\nc{pod=\"b\"} 1\n"), Text, relabelLimits, cumulative, nil); err == nil {
		t.Fatal("cumulative sources merged by relabeling were accepted")
	}
	// The grouping key is applied before relabeling.
	rename := Policies{Default: Policy{Gauge: Latest}, Relabel: compile(t, RelabelRule{Action: RelabelReplace, SourceLabels: []string{"job"}, TargetLabel: "origin"})}
	batch, _, err = Parse([]byte("# TYPE g gauge\ng 1\n"), Text, relabelLimits, rename, []Label{{Name: "job", Value: "nightly"}})
	if err != nil || render(batch) != "g job=nightly origin=nightly" {
		t.Fatalf("grouping = %s, %v", render(batch), err)
	}
	// A replacement that grows past the value limit is rejected.
	long := Policies{Default: Policy{Gauge: Latest}, Relabel: compile(t, RelabelRule{Action: RelabelReplace, SourceLabels: []string{"a"}, TargetLabel: "b", Replacement: "$1$1$1$1$1$1$1$1$1$1"})}
	if _, _, err := Parse([]byte("# TYPE g gauge\ng{a=\"abcd\"} 1\n"), Text, relabelLimits, long, nil); err == nil {
		t.Fatal("oversized relabeled value accepted")
	}
}

func TestCompileRelabelRejects(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		rule RelabelRule
		want string
	}{
		{RelabelRule{Action: "hashmod"}, "action must be"},
		{RelabelRule{Action: RelabelReplace, SourceLabels: []string{"a"}, TargetLabel: "le"}, "reserved"},
		{RelabelRule{Action: RelabelReplace, SourceLabels: []string{"a"}, TargetLabel: "__name__"}, "reserved"},
		{RelabelRule{Action: RelabelKeep}, "needs source_labels"},
		{RelabelRule{Action: RelabelLabelDrop, SourceLabels: []string{"a"}}, "only a regex"},
		{RelabelRule{Action: RelabelDrop, SourceLabels: []string{"a"}, Regex: "("}, "regex"},
		{RelabelRule{Action: RelabelDrop, SourceLabels: []string{"bad-name"}}, "source label"},
	} {
		if _, err := CompileRelabel(tt.rule, relabelLimits); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%+v = %v, want %q", tt.rule, err, tt.want)
		}
	}
}

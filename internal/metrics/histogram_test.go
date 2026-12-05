package metrics

import (
	"bytes"
	"strings"
	"testing"
)

const distributionText = "# HELP latency_seconds Duration.\n# TYPE latency_seconds histogram\n" +
	"latency_seconds_bucket{team=\"a\",le=\"0.5\"} 2\n" +
	"latency_seconds_bucket{le=\"+Inf\",team=\"a\"} 3\n" +
	"latency_seconds_sum{team=\"a\"} -0.25\n" +
	"latency_seconds_count{team=\"a\"} 3\n"

func TestClassicHistogram(t *testing.T) {
	t.Parallel()
	limits := testLimits
	limits.MaxBuckets = 2
	policy := Policies{Rules: map[string]Policy{"latency_seconds": {Histogram: Delta}}}
	batch, count, err := Parse([]byte(distributionText), Text, limits, policy, nil)
	if err != nil || len(batch) != 1 || count != 4 {
		t.Fatalf("parse count %d, batch %v, error %v", count, batch, err)
	}
	hist := batch[0].Series[0].Hist
	if hist.Count != 3 || hist.Sum != -0.25 || hist.Buckets[0].Count != 2 || len(hist.Buckets) != 2 {
		t.Fatalf("unexpected histogram: %+v", hist)
	}
	var text bytes.Buffer
	if err := Write(&text, batch, Text); err != nil {
		t.Fatal(err)
	}
	next, count, err := Parse(text.Bytes(), Text, limits, policy, nil)
	if err != nil || count != 4 || next[0].Series[0].Hist.Count != 3 {
		t.Fatalf("exposed histogram round-trip: %v %d %v, text %s", next, count, err, text.String())
	}
}

func TestInvalidClassicHistogram(t *testing.T) {
	t.Parallel()
	limits := testLimits
	limits.MaxBuckets = 3
	policy := Policies{Default: Policy{Histogram: Delta}}
	for _, tt := range []struct{ name, input string }{
		{"duplicate count", distributionText + "latency_seconds_count{team=\"a\"} 3\n"},
		{"duplicate sum", distributionText + "latency_seconds_sum{team=\"a\"} -0.25\n"},
		{"duplicate boundary", distributionText + "latency_seconds_bucket{team=\"a\",le=\"0.50\"} 2\n"},
		{"missing count", strings.ReplaceAll(distributionText, "latency_seconds_count{team=\"a\"} 3\n", "")},
		{"missing sum", strings.ReplaceAll(distributionText, "latency_seconds_sum{team=\"a\"} -0.25\n", "")},
		{"missing le", strings.ReplaceAll(distributionText, "le=\"+Inf\",", "")},
		{"noncumulative", strings.ReplaceAll(distributionText, "le=\"0.5\"} 2", "le=\"0.5\"} 5")},
		{"fractional count", strings.ReplaceAll(distributionText, "} 3", "} 3.5")},
		{"count exceeds precision", strings.ReplaceAll(distributionText, "} 3", "} 9007199254740992")},
		{"timestamp", strings.ReplaceAll(distributionText, "} 3\n", "} 3 10\n")},
		{"invalid sum", strings.ReplaceAll(distributionText, "} -0.25", "} NaN")},
		{"count mismatch", strings.ReplaceAll(distributionText, "latency_seconds_count{team=\"a\"} 3", "latency_seconds_count{team=\"a\"} 4")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if batch, _, err := Parse([]byte(tt.input), Text, limits, policy, nil); err == nil || batch != nil {
				t.Fatalf("accepted invalid histogram with result %+v", batch)
			}
		})
	}
}

func TestProjectionRejectsNewDuplicates(t *testing.T) {
	t.Parallel()
	policy := Policies{Default: Policy{DropLabels: []string{"run_id"}}}
	text := "# TYPE m gauge\nm{run_id=\"1\",env=\"dev\"} 1\nm{env=\"dev\",run_id=\"2\"} 2\n"
	if _, _, err := Parse([]byte(text), Text, testLimits, policy, nil); err == nil {
		t.Fatal("label projection collapsed a batch into duplicate series")
	}
}

func FuzzParseClassicBatch(f *testing.F) {
	f.Add([]byte(distributionText))
	f.Add([]byte(distributionText + "latency_seconds_count{team=\"a\"} 4\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		limits := testLimits
		limits.MaxBuckets = 5
		policy := Policies{Default: Policy{Counter: Delta, Histogram: Delta}}
		batch, _, err := Parse(data, Text, limits, policy, nil)
		if err != nil {
			return
		}
		var text bytes.Buffer
		if err := Write(&text, batch, Text); err != nil {
			t.Fatal(err)
		}
		if _, _, err := Parse(text.Bytes(), Text, limits, policy, nil); err != nil {
			t.Fatalf("could not parse exposed batch: %v", err)
		}
	})
}

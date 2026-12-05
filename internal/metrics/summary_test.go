package metrics

import (
	"bytes"
	"math"
	"strings"
	"testing"
)

const summaryText = "# HELP rpc_seconds RPC latency.\n# TYPE rpc_seconds summary\n" +
	"rpc_seconds{quantile=\"0.9\",svc=\"a\"} 0.8\nrpc_seconds{quantile=\"0.5\",svc=\"a\"} NaN\n" +
	"rpc_seconds_sum{svc=\"a\"} 4.5\nrpc_seconds_count{svc=\"a\"} 9\n"

func TestSummaryAndUntyped(t *testing.T) {
	t.Parallel()
	limits := testLimits
	limits.MaxBuckets = 4
	policies := Policies{Default: Policy{Summary: Latest, Untyped: Sum}}
	text := summaryText + "build_number 42\n"
	batch, count, err := Parse([]byte(text), Text, limits, policies, nil)
	if err != nil || count != 5 || len(batch) != 2 {
		t.Fatalf("parse = %d families, count %d, error %v", len(batch), count, err)
	}
	for _, family := range batch {
		switch family.Name {
		case "rpc_seconds":
			got := family.Series[0].Summary
			if family.Kind != Summary || family.Mode != Latest || got.Count != 9 || got.Quantiles[0].Quantile != 0.5 || !math.IsNaN(got.Quantiles[0].Value) {
				t.Fatalf("summary = %+v %+v", family, got)
			}
		case "build_number":
			if family.Kind != Untyped || family.Mode != Sum || family.Series[0].Value != 42 {
				t.Fatalf("untyped = %+v", family)
			}
		}
	}
	var output bytes.Buffer
	if err := Write(&output, batch, Text); err != nil {
		t.Fatal(err)
	}
	want := "# TYPE build_number untyped\nbuild_number 42\n" +
		"# HELP rpc_seconds RPC latency.\n# TYPE rpc_seconds summary\n" +
		"rpc_seconds{svc=\"a\",quantile=\"0.5\"} NaN\nrpc_seconds{svc=\"a\",quantile=\"0.9\"} 0.8\n" +
		"rpc_seconds_sum{svc=\"a\"} 4.5\nrpc_seconds_count{svc=\"a\"} 9\n"
	if output.String() != want {
		t.Fatalf("exposition = %q, want %q", output.String(), want)
	}
}

func TestSummaryAndUntypedRejections(t *testing.T) {
	t.Parallel()
	limits := testLimits
	limits.MaxBuckets = 2
	allow := Policies{Default: Policy{Summary: Latest, Untyped: Latest}}
	for _, tt := range []struct {
		name, input string
		policies    Policies
		reason      string
	}{
		{"summary rejected by default", summaryText, Policies{}, "summary_mode"},
		{"untyped rejected by default", "build_number 1\n", Policies{}, "untyped_mode"},
		{"quantile out of range", strings.ReplaceAll(summaryText, `quantile="0.9"`, `quantile="1.5"`), allow, "quantile"},
		{"too many quantiles", summaryText + "rpc_seconds{quantile=\"0.99\",svc=\"a\"} 1\n", allow, "quantile limit"},
		{"infinite quantile value", strings.ReplaceAll(summaryText, "} 0.8", "} +Inf"), allow, "quantile"},
		{"fractional count", strings.ReplaceAll(summaryText, "} 9", "} 9.5"), allow, "integer"},
		{"duplicate quantile line", summaryText + "rpc_seconds{quantile=\"0.9\",svc=\"a\"} 0.7\n", allow, "duplicate"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := Parse([]byte(tt.input), Text, limits, tt.policies, nil)
			if err == nil || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("error = %v, want %q", err, tt.reason)
			}
		})
	}
}

package store

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// capAt returns a MetricCheck that applies a series cap to one metric, like
// the server's check for a metric rule's max_series.
func capAt(metric string, limit int) MetricCheck {
	return func(group, name string, _ metrics.Kind, series int) error {
		if name == metric && limit > 0 && series > limit {
			return &QuotaError{Code: MetricSeriesLimit, Group: group, Metric: name, Limit: int64(limit), Projected: int64(series)}
		}
		return nil
	}
}

func TestReconfigureMetricSeriesCap(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 16, MaxBytes: 4096}
	groups := map[string]Limits{"a": lim}
	hist := "# TYPE h histogram\nh_bucket{le=\"1\"} 1\nh_bucket{le=\"+Inf\"} 1\nh_sum 1\nh_count 1\n"
	for _, tt := range []struct {
		name  string
		limit int
		ok    bool
	}{
		{"2 to 1", 1, false}, {"2 to 2", 2, true}, {"raised", 5, true}, {"removed", 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			st := New(lim, groups)
			policy := metrics.Policy{Gauge: metrics.Latest, Histogram: metrics.Delta}
			if err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE depth gauge\ndepth{k=\"1\"} 1\ndepth{k=\"2\"} 1\n"+hist, policy)); err != nil {
				t.Fatal(err)
			}
			err := st.Reconfigure(lim, groups, 0, capAt("depth", tt.limit))
			if (err == nil) != tt.ok {
				t.Fatalf("reconfigure = %v", err)
			}
			if !tt.ok {
				q, ok := errors.AsType[*QuotaError](err)
				if !ok || q.Code != MetricSeriesLimit || q.Metric != "depth" || q.Projected != 2 || q.Limit != 1 {
					t.Fatalf("error = %#v", err)
				}
			}
			// A histogram counts every exported series against its cap.
			if err := st.Reconfigure(lim, groups, 0, capAt("h", 3)); QuotaCodeOf(err) != MetricSeriesLimit {
				t.Fatalf("histogram with 4 series under a cap of 3 = %v", err)
			}
		})
	}
}

func TestReconfigureCapAfterExpiry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 16, MaxBytes: 4096}
		groups := map[string]Limits{"a": lim}
		st := New(lim, groups)
		policy := metrics.Policy{Gauge: metrics.Latest, TTL: time.Minute}
		if err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE depth gauge\ndepth{k=\"1\"} 1\n", policy)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Second)
		if err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE depth gauge\ndepth{k=\"2\"} 1\n", policy)); err != nil {
			t.Fatal(err)
		}
		if err := st.Reconfigure(lim, groups, 0, capAt("depth", 1)); QuotaCodeOf(err) != MetricSeriesLimit {
			t.Fatalf("cap below usage = %v", err)
		}
		time.Sleep(30 * time.Second) // k=1 expired, k=2 has not
		if err := st.Reconfigure(lim, groups, 0, capAt("depth", 1)); err != nil {
			t.Fatalf("cap after expiry = %v", err)
		}
		checkInvariants(t, st)
	})
}

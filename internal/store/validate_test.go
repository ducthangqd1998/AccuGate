package store

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// TestValidateMatchesPush stages the same batches on two identical stores:
// one validates, the other pushes. The forecast must match the push's
// outcome, and validation must change nothing.
func TestValidateMatchesPush(t *testing.T) {
	t.Parallel()
	policy := metrics.Policy{
		Counter: metrics.Cumulative, Gauge: metrics.Latest, Summary: metrics.Latest, Histogram: metrics.Delta,
		DropLabels: []string{"pod"}, TTL: time.Minute,
	}
	seed := []string{
		"# TYPE c_total counter\nc_total{pod=\"a\",k=\"1\"} 10\nc_total{pod=\"b\",k=\"1\"} 4\n",
		summaryBase,
		"# TYPE h histogram\nh_bucket{le=\"1\"} 1\nh_bucket{le=\"+Inf\"} 2\nh_sum 3\nh_count 2\n",
	}
	for _, tt := range []struct {
		name  string
		wait  time.Duration
		batch string
		err   error
	}{
		{"new and updated", 0, "# TYPE c_total counter\nc_total{pod=\"a\",k=\"1\"} 12\nc_total{pod=\"c\",k=\"2\"} 1\n", nil},
		{"shrinking", 0, "# TYPE lat summary\nlat_count 2\nlat_sum 2\n", nil},
		{"over the group quota", 0, "# TYPE g gauge\ng{k=\"1\"} 1\ng{k=\"2\"} 1\ng{k=\"3\"} 1\ng{k=\"4\"} 1\n", ErrQuota},
		{"conflict", 0, "# TYPE lat gauge\nlat 1\n", ErrConflict},
		{"after expiry", 2 * time.Minute, "# TYPE lat gauge\nlat 1\n", nil},
		{"partly expired", 45 * time.Second, "# TYPE c_total counter\nc_total{pod=\"a\",k=\"1\"} 11\n", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				lim := Limits{MaxSeries: 11, MaxBytes: 4096}
				validated := New(Limits{MaxSeries: 100, MaxBytes: 1 << 16}, map[string]Limits{"a": lim})
				pushed := New(Limits{MaxSeries: 100, MaxBytes: 1 << 16}, map[string]Limits{"a": lim})
				for _, text := range seed {
					for _, st := range []*Store{validated, pushed} {
						if err := st.Apply(t.Context(), "a", parsePolicy(t, text, policy)); err != nil {
							t.Fatal(err)
						}
					}
				}
				time.Sleep(tt.wait)
				if tt.wait == 45*time.Second {
					// Keep c_total alive but let source b expire at 60s.
					for _, st := range []*Store{validated, pushed} {
						if err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE c_total counter\nc_total{pod=\"a\",k=\"1\"} 10\n", policy)); err != nil {
							t.Fatal(err)
						}
					}
					time.Sleep(20 * time.Second)
				}
				batch := parsePolicy(t, tt.batch, policy)
				beforeState := dump(validated)
				before := pushed.Usage()[0]
				forecast, verr := validated.Validate(t.Context(), "a", batch)
				perr := pushed.Apply(t.Context(), "a", batch)
				if !errors.Is(verr, tt.err) || !errors.Is(perr, tt.err) || fmt.Sprint(verr) != fmt.Sprint(perr) {
					t.Fatalf("validate = %v, push = %v, want %v", verr, perr, tt.err)
				}
				if after := dump(validated); !reflect.DeepEqual(beforeState, after) {
					t.Fatal("validation changed the store")
				}
				if tt.err != nil {
					return
				}
				after := pushed.Usage()[0]
				if forecast.SeriesDelta != after.Series-before.Series || forecast.BytesDelta != after.Bytes-before.Bytes ||
					forecast.Series != after.Series || forecast.Bytes != after.Bytes {
					t.Fatalf("forecast %+v, push changed %+v to %+v", forecast, before, after)
				}
				checkInvariants(t, pushed)
			})
		})
	}
}

// dump captures everything validation must leave alone.
func dump(st *Store) string {
	st.mu.RLock()
	defer st.mu.RUnlock()
	g := st.groups["a"]
	g.mu.RLock()
	defer g.mu.RUnlock()
	lines := []string{fmt.Sprintf("used=%+v next=%s/%s last=%s keys=%d global=%+v", g.used, ts(g.nextExpiry), ts(g.nextRecordExpiry), ts(g.lastPush), len(g.received), st.used)}
	for name, f := range g.families {
		lines = append(lines, fmt.Sprintf("%s %d %d %d", name, f.used, f.bytes, f.sources))
		for key, rec := range f.series {
			line := fmt.Sprintf("%s %q %v %s %s %+v", name, key, rec.Value, ts(rec.expires), histString(rec.Hist), rec.Summary)
			for _, sk := range slices.Sorted(maps.Keys(rec.sources)) {
				src := rec.sources[sk]
				line += fmt.Sprintf(" [%q %v %s %s]", sk, src.value, histString(src.hist), ts(src.expires))
			}
			lines = append(lines, line)
		}
	}
	for key, req := range g.received {
		lines = append(lines, fmt.Sprintf("key %q %x %s", key, req.digest, ts(req.expires)))
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func TestFamilyBytesAndSources(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 8, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim})
	cumulative := metrics.Policy{Counter: metrics.Cumulative, DropLabels: []string{"pod"}}
	push := func(text string) {
		t.Helper()
		if err := st.Apply(t.Context(), "a", parsePolicy(t, text, cumulative)); err != nil {
			t.Fatal(err)
		}
	}
	push("# TYPE c_total counter\nc_total{pod=\"p1\"} 1\nc_total{pod=\"p2\"} 1\n")
	usage, families, _ := st.Status("a")
	if len(families) != 1 || families[0].Series != 1 || families[0].Sources != 2 || families[0].Bytes != usage.Bytes {
		t.Fatalf("status = %+v, group %+v", families, usage)
	}
	push("# TYPE c_total counter\nc_total{pod=\"p1\"} 5\n")
	if _, families, _ = st.Status("a"); families[0].Sources != 2 {
		t.Fatalf("updating a source changed the count: %+v", families)
	}
	checkInvariants(t, st)
}

func ts(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func histString(h *metrics.Distribution) string {
	if h == nil {
		return "nil"
	}
	out := fmt.Sprintf("{%d %v %v", h.Count, h.Sum, h.Buckets)
	if h.Native != nil {
		out += fmt.Sprintf(" %+v", *h.Native)
	}
	return out + "}"
}

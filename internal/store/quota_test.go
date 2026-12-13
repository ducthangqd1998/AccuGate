package store

import (
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// checkInvariants recomputes every counter the store keeps incrementally
// and compares it with the stored value.
func checkInvariants(t *testing.T, st *Store) {
	t.Helper()
	st.mu.RLock()
	defer st.mu.RUnlock()
	var global usage
	keys := 0
	for name, g := range st.groups {
		g.mu.RLock()
		var groupUsage usage
		for familyName, f := range g.families {
			var series, sources int
			bytes := familyBytes(familyName, f)
			for _, rec := range f.series {
				u := recordUsage(rec)
				series += u.series
				bytes += u.bytes
				sources += len(rec.sources)
			}
			if f.used != series || f.bytes != bytes || f.sources != sources {
				t.Errorf("group %q family %q: stored series %d bytes %d sources %d, recomputed %d %d %d",
					name, familyName, f.used, f.bytes, f.sources, series, bytes, sources)
			}
			for _, wire := range (metrics.Family{Name: familyName, Kind: f.kind}).WireNames() {
				if g.names[wire] != familyName {
					t.Errorf("group %q: wire name %q owned by %q, want %q", name, wire, g.names[wire], familyName)
				}
			}
			groupUsage.add(usage{series: series, bytes: bytes})
		}
		if len(g.names) != wireCount(g) {
			t.Errorf("group %q: %d wire names for its families", name, len(g.names))
		}
		if groupUsage != g.used {
			t.Errorf("group %q: stored usage %+v, recomputed %+v", name, g.used, groupUsage)
		}
		global.add(groupUsage)
		keys += len(g.received)
		g.mu.RUnlock()
	}
	st.quota.Lock()
	defer st.quota.Unlock()
	if global != st.used || keys != st.keyCount {
		t.Errorf("global usage %+v keys %d, recomputed %+v keys %d", st.used, st.keyCount, global, keys)
	}
}

func wireCount(g *group) int {
	n := 0
	for name, f := range g.families {
		n += len((metrics.Family{Name: name, Kind: f.kind}).WireNames())
	}
	return n
}

func parsePolicy(t *testing.T, text string, policy metrics.Policy) []metrics.Family {
	t.Helper()
	limits := parseLimits
	limits.MaxBuckets = 8
	batch, _, err := metrics.Parse([]byte(text), metrics.Text, limits, metrics.Policies{Default: policy}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

const (
	summaryBase   = "# TYPE lat summary\nlat{quantile=\"0.5\"} 1\nlat_count 1\nlat_sum 1\n"
	summaryUpdate = "# TYPE depth gauge\ndepth 2\n# TYPE lat summary\nlat_count 2\nlat_sum 2\n"
)

// TestBatchQuotaOrder checks that a batch is judged by its net change: a
// summary that shrinks from three series to two makes room for a new gauge
// in the same batch, in either order of families.
func TestBatchQuotaOrder(t *testing.T) {
	t.Parallel()
	policy := metrics.Policy{Summary: metrics.Latest}
	update := parsePolicy(t, summaryUpdate, policy)
	if len(update) != 2 {
		t.Fatalf("update has %d families", len(update))
	}
	var gaugeFirst, summaryFirst []metrics.Family
	for _, f := range update {
		if f.Kind == metrics.Gauge {
			gaugeFirst = append([]metrics.Family{f}, gaugeFirst...)
			summaryFirst = append(summaryFirst, f)
		} else {
			gaugeFirst = append(gaugeFirst, f)
			summaryFirst = append([]metrics.Family{f}, summaryFirst...)
		}
	}
	for name, batch := range map[string][]metrics.Family{"gauge first": gaugeFirst, "summary first": summaryFirst} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			lim := Limits{MaxSeries: 3, MaxBytes: 4096}
			st := New(Limits{MaxSeries: 10, MaxBytes: 1 << 16}, map[string]Limits{"a": lim})
			if err := st.Apply(t.Context(), "a", parsePolicy(t, summaryBase, policy)); err != nil {
				t.Fatal(err)
			}
			if err := st.Apply(t.Context(), "a", batch); err != nil {
				t.Fatalf("update = %v", err)
			}
			for _, f := range snapshot(t, st, "a") {
				switch f.Name {
				case "depth":
					if f.Series[0].Value != 2 {
						t.Fatalf("depth = %v", f.Series[0].Value)
					}
				case "lat":
					s := f.Series[0].Summary
					if s.Count != 2 || s.Sum != 2 || len(s.Quantiles) != 0 {
						t.Fatalf("lat = %+v", s)
					}
				}
			}
			if got := st.Usage()[0].Series; got != 3 {
				t.Fatalf("series = %d, want 3", got)
			}
			checkInvariants(t, st)
		})
	}
}

func TestBatchQuotaBoundaries(t *testing.T) {
	t.Parallel()
	gauge := metrics.Policy{Gauge: metrics.Latest, Summary: metrics.Latest}
	base := "# TYPE g gauge\ng{k=\"1\"} 1\n" + summaryBase
	baseStore := func(t *testing.T, group, global Limits) *Store {
		t.Helper()
		st := New(global, map[string]Limits{"a": group})
		if err := st.Apply(t.Context(), "a", parsePolicy(t, base, gauge)); err != nil {
			t.Fatal(err)
		}
		return st
	}
	big := Limits{MaxSeries: 100, MaxBytes: 1 << 20}
	st := baseStore(t, big, big)
	used := st.Usage()[0]
	cost := func(text string) usage {
		probe := New(big, map[string]Limits{"a": big})
		if err := probe.Apply(t.Context(), "a", parsePolicy(t, text, gauge)); err != nil {
			t.Fatal(err)
		}
		u := probe.Usage()[0]
		return usage{series: u.Series, bytes: u.Bytes}
	}
	extra := "# TYPE x gauge\nx 1\n"
	extraCost := cost(extra)

	for _, tt := range []struct {
		name          string
		group, global Limits
		batch         string
		code          QuotaCode
	}{
		{"exact bytes", Limits{MaxSeries: 100, MaxBytes: used.Bytes + extraCost.bytes}, big, extra, ""},
		{"one byte over", Limits{MaxSeries: 100, MaxBytes: used.Bytes + extraCost.bytes - 1}, big, extra, GroupBytesLimit},
		{"exact series", Limits{MaxSeries: used.Series + 1, MaxBytes: 1 << 20}, big, extra, ""},
		{"one series over", Limits{MaxSeries: used.Series, MaxBytes: 1 << 20}, big, extra, GroupSeriesLimit},
		// The summary loses its quantile, freeing more than x needs.
		{
			"shrinking family", Limits{MaxSeries: used.Series, MaxBytes: used.Bytes + extraCost.bytes - 1}, big,
			extra + "# TYPE lat summary\nlat_count 2\nlat_sum 2\n", "",
		},
		{"global series", big, Limits{MaxSeries: used.Series, MaxBytes: 1 << 20}, extra, GlobalSeriesLimit},
		{"global bytes", big, Limits{MaxSeries: 100, MaxBytes: used.Bytes}, extra, GlobalBytesLimit},
	} {
		t.Run(tt.name, func(t *testing.T) {
			st := baseStore(t, tt.group, tt.global)
			before := snapshot(t, st, "a")
			beforeUsage := st.Usage()[0]
			batch := parsePolicy(t, tt.batch, gauge)
			req := Request{Key: "k1", Digest: sha256.Sum256([]byte(tt.batch)), TTL: time.Minute, MaxKeys: 4}
			_, err := st.Push(t.Context(), "a", batch, req)
			if got := QuotaCodeOf(err); got != tt.code {
				t.Fatalf("push = %v, want code %q", err, tt.code)
			}
			checkInvariants(t, st)
			if tt.code == "" {
				return
			}
			if !errors.Is(err, ErrQuota) {
				t.Fatalf("%v is not ErrQuota", err)
			}
			if after := st.Usage()[0]; after != beforeUsage || len(snapshot(t, st, "a")) != len(before) {
				t.Fatalf("rejected batch changed state: %+v -> %+v", beforeUsage, after)
			}
			// The rejected batch did not keep its key: a valid payload may use it.
			small := parsePolicy(t, "# TYPE g gauge\ng{k=\"1\"} 5\n", gauge)
			if _, err := st.Push(t.Context(), "a", small, Request{Key: "k1", Digest: sha256.Sum256([]byte("other")), TTL: time.Minute, MaxKeys: 4}); err != nil {
				t.Fatalf("retry with the rejected key = %v", err)
			}
			checkInvariants(t, st)
		})
	}
}

func TestQuotaErrorCodes(t *testing.T) {
	t.Parallel()
	gauge := metrics.Policy{Gauge: metrics.Latest, MaxSeries: 1}
	lim := Limits{MaxSeries: 4, MaxBytes: 4096}
	st := New(lim, map[string]Limits{"a": lim, "b": lim})
	if err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE g gauge\ng{k=\"1\"} 1\n", gauge)); err != nil {
		t.Fatal(err)
	}
	// Over both the metric and the group cap: the metric's code wins.
	err := st.Apply(t.Context(), "a", parsePolicy(t, "# TYPE g gauge\ng{k=\"2\"} 1\ng{k=\"3\"} 1\ng{k=\"4\"} 1\ng{k=\"5\"} 1\n", gauge))
	q, ok := errors.AsType[*QuotaError](err)
	if !ok || q.Code != MetricSeriesLimit || q.Group != "a" || q.Metric != "g" || q.Limit != 1 || q.Projected != 5 || q.Global() {
		t.Fatalf("metric limit error = %#v", err)
	}
	if want := `group "a" metric "g" would hold 5 series, above its max_series of 1`; err.Error() != want {
		t.Fatalf("message = %q, want %q", err, want)
	}

	// Key capacity is checked after the group's expired keys are reclaimed.
	key := func(k string) Request {
		return Request{Key: k, Digest: sha256.Sum256([]byte(k)), TTL: time.Minute, MaxKeys: 1}
	}
	if _, err := st.Push(t.Context(), "b", parse(t, "# TYPE n gauge\nn 1\n"), key("k1")); err != nil {
		t.Fatal(err)
	}
	_, err = st.Push(t.Context(), "b", parse(t, "# TYPE n gauge\nn 2\n"), key("k2"))
	if QuotaCodeOf(err) != KeysLimit || !errors.Is(err, ErrQuota) {
		t.Fatalf("key capacity = %v", err)
	}
	checkInvariants(t, st)
}

package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

func samePolicy(string, string, metrics.Kind) string { return "p1" }

func noCheck(string, string, metrics.Kind, int) error { return nil }

// seeded returns a store with every kind of state a checkpoint keeps.
func seeded(t *testing.T) *Store {
	t.Helper()
	lim := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
	st := New(lim, map[string]Limits{"a": lim, "b": lim})
	st.ConfigureJobs(map[string]map[string]JobSpec{"a": {"nightly": {Interval: time.Hour}}}, time.Now())
	limits := parseLimits
	limits.MaxBuckets = 8
	limits.UTF8Names = true
	policy := metrics.Policies{Default: metrics.Policy{
		Counter: metrics.Cumulative, Histogram: metrics.Delta, Summary: metrics.Latest, Gauge: metrics.Latest,
		DropLabels: []string{"pod"}, TTL: time.Hour,
	}}
	text := `# TYPE c_total counter
c_total{pod="p1",team="ops"} 10
c_total{pod="p2",team="ops"} 20
# TYPE lat summary
lat{quantile="0.5"} NaN
lat_count 0
lat_sum 0
# TYPE h histogram
h_bucket{le="1"} 1
h_bucket{le="+Inf"} 2
h_sum 3
h_count 2
# TYPE "g.utf8" gauge
{"g.utf8", "label.x"="välue"} 1
`
	batch, _, err := metrics.Parse([]byte(text), metrics.Text, limits, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := Request{Key: "retry-1", Digest: sha256.Sum256([]byte("body")), TTL: time.Hour, MaxKeys: 8, Job: "nightly"}
	if _, err := st.Push(t.Context(), "a", batch, req); err != nil {
		t.Fatal(err)
	}
	native := &dto.MetricFamily{
		Name: new("n"), Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{Histogram: &dto.Histogram{
			SampleCount: proto.Uint64(3), SampleSum: proto.Float64(1), Schema: proto.Int32(0), ZeroThreshold: proto.Float64(0),
			PositiveSpan: []*dto.BucketSpan{{Offset: proto.Int32(0), Length: proto.Uint32(2)}}, PositiveDelta: []int64{1, 1},
		}}},
	}
	var body bytes.Buffer
	if _, err := writeDelimited(&body, native); err != nil {
		t.Fatal(err)
	}
	nb, _, err := metrics.Parse(body.Bytes(), metrics.Protobuf, limits, metrics.Policies{Default: metrics.Policy{Histogram: metrics.Delta}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Apply(t.Context(), "b", nb); err != nil {
		t.Fatal(err)
	}
	return st
}

func writeDelimited(w *bytes.Buffer, m proto.Message) (int, error) {
	data, err := proto.Marshal(m)
	if err != nil {
		return 0, err
	}
	n := len(data)
	var prefix []byte
	for v := uint64(n); ; v >>= 7 {
		if v < 0x80 {
			prefix = append(prefix, byte(v))
			break
		}
		prefix = append(prefix, byte(v)|0x80)
	}
	w.Write(prefix)
	return w.Write(data)
}

func render(st *Store) string {
	var b strings.Builder
	for _, name := range []string{"a", "b"} {
		usage, families, err := st.Status(name)
		if err != nil {
			continue
		}
		last := usage.LastPush
		usage.LastPush = time.Time{}
		fmt.Fprintf(&b, "%+v %s\n%+v\n%s\n", usage, ts(last), families, dump(subStore(st, name)))
	}
	return b.String()
}

// subStore exposes one group as group "a" for dump.
func subStore(st *Store, name string) *Store {
	st.mu.RLock()
	defer st.mu.RUnlock()
	return &Store{groups: map[string]*group{"a": st.groups[name]}}
}

func TestCheckpointRoundTrip(t *testing.T) {
	t.Parallel()
	st := seeded(t)
	var file bytes.Buffer
	if _, err := EncodeCheckpoint(&file, st.Checkpoint(samePolicy, time.Now())); err != nil {
		t.Fatal(err)
	}
	cp, err := DecodeCheckpoint(bytes.NewReader(file.Bytes()), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	lim := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
	restored := New(lim, map[string]Limits{"a": lim, "b": lim})
	restored.ConfigureJobs(map[string]map[string]JobSpec{"a": {"nightly": {Interval: time.Hour}}}, time.Now())
	n, err := restored.Restore(cp, time.Now(), 8, samePolicy, noCheck)
	if err != nil || n != st.ActiveSeries() {
		t.Fatalf("restore = %d, %v; want %d series", n, err, st.ActiveSeries())
	}
	if got, want := render(restored), render(st); got != want {
		t.Fatalf("restored state differs:\n%s\nwant:\n%s", got, want)
	}
	checkInvariants(t, restored)
	// The summary's NaN quantile survives.
	for _, f := range snapshot(t, restored, "a") {
		if f.Name == "lat" && !math.IsNaN(f.Series[0].Summary.Quantiles[0].Value) {
			t.Fatal("NaN quantile lost")
		}
	}
	// The retry key replays; the cumulative sources continue.
	replay, err := restored.Push(t.Context(), "a", nil, Request{Key: "retry-1", Digest: sha256.Sum256([]byte("body")), TTL: time.Hour, MaxKeys: 8})
	if !replay || err != nil {
		t.Fatalf("replay after restore = %v, %v", replay, err)
	}
	if jobs := restored.Jobs(time.Now()); len(jobs) != 1 || jobs[0].LastPush.IsZero() {
		t.Fatalf("job history = %+v", jobs)
	}
}

func TestRestoreDropsStateExpiredWhileStopped(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := seeded(t)
		cp := st.Checkpoint(samePolicy, time.Now())
		lim := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
		restored := New(lim, map[string]Limits{"a": lim, "b": lim})
		n, err := restored.Restore(cp, time.Now().Add(2*time.Hour), 8, samePolicy, noCheck)
		// Only the native histogram of group b, one series, has no TTL.
		if err != nil || n != 1 || restored.keyCount != 0 {
			t.Fatalf("restore = %d, %v, keys %d", n, err, restored.keyCount)
		}
		checkInvariants(t, restored)
	})
}

func TestRestoreRefusesWithoutChanges(t *testing.T) {
	t.Parallel()
	cp := seeded(t).Checkpoint(samePolicy, time.Now())
	var file bytes.Buffer
	if _, err := EncodeCheckpoint(&file, cp); err != nil {
		t.Fatal(err)
	}
	data := file.Bytes()
	flipped := bytes.Clone(data)
	flipped[len(flipped)-10] ^= 0xff
	version := bytes.Clone(data)
	version[len(checkpointMagic)+3] = 9
	for name, body := range map[string][]byte{
		"truncated": data[:len(data)-5], "flipped byte": flipped, "unknown version": version,
		"trailing bytes": append(bytes.Clone(data), 0), "not a snapshot": []byte("hello"), "empty": nil,
	} {
		if _, err := DecodeCheckpoint(bytes.NewReader(body), 1<<20); !errors.Is(err, ErrCheckpoint) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := DecodeCheckpoint(bytes.NewReader(data), 16); !errors.Is(err, ErrCheckpoint) {
		t.Errorf("over the size limit: %v", err)
	}

	small := Limits{MaxSeries: 2, MaxBytes: 1 << 16}
	big := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
	for _, tt := range []struct {
		name   string
		st     *Store
		policy Fingerprint
		check  MetricCheck
		keys   int
		want   error
	}{
		{"group quota", New(big, map[string]Limits{"a": small, "b": big}), samePolicy, noCheck, 8, ErrQuota},
		{"global quota", New(small, map[string]Limits{"a": big, "b": big}), samePolicy, noCheck, 8, ErrQuota},
		{"key capacity", New(big, map[string]Limits{"a": big, "b": big}), samePolicy, noCheck, 0, ErrQuota},
		{"missing group", New(big, map[string]Limits{"a": big}), samePolicy, noCheck, 8, ErrCheckpoint},
		{"changed policy", New(big, map[string]Limits{"a": big, "b": big}), func(string, string, metrics.Kind) string { return "p2" }, noCheck, 8, ErrConflict},
		{"metric cap", New(big, map[string]Limits{"a": big, "b": big}), samePolicy, capAt("h", 1), 8, ErrQuota},
	} {
		apply(t, tt.st, "a", "# TYPE before gauge\nbefore 1\n")
		before := render(tt.st)
		if _, err := tt.st.Restore(cp, time.Now(), tt.keys, tt.policy, tt.check); !errors.Is(err, tt.want) {
			t.Errorf("%s: %v, want %v", tt.name, err, tt.want)
		}
		if tt.name != "missing group" && render(tt.st) != before {
			t.Errorf("%s: a refused restore changed the store", tt.name)
		}
	}
}

func TestWriteCheckpointFile(t *testing.T) {
	t.Parallel()
	st := seeded(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "state.snapshot")
	size, err := WriteCheckpointFile(path, st.Checkpoint(samePolicy, time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() != size || info.Mode().Perm() != 0o600 {
		t.Fatalf("file = %v, %v", info, err)
	}
	good, _ := os.ReadFile(path)
	if bytes.Contains(good, []byte("body")) {
		t.Fatal("the snapshot holds request bodies")
	}
	// A write that cannot complete keeps the previous file and leaves no
	// temporary file: here the target is replaced by a directory.
	blocked := filepath.Join(dir, "blocked")
	if err := os.Mkdir(blocked, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(blocked, "x"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteCheckpointFile(blocked, st.Checkpoint(samePolicy, time.Now())); err == nil {
		t.Fatal("replacing a non-empty directory succeeded")
	}
	if _, err := WriteCheckpointFile(filepath.Join(dir, "missing", "x"), st.Checkpoint(samePolicy, time.Now())); err == nil {
		t.Fatal("writing into a missing directory succeeded")
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("temporary file left: %s", e.Name())
		}
	}
	if now, _ := os.ReadFile(path); !bytes.Equal(now, good) {
		t.Fatal("the good snapshot changed")
	}
	if _, err := ReadCheckpointFile(filepath.Join(dir, "absent"), 1<<20); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file = %v", err)
	}
}

func TestCheckpointWhilePushing(t *testing.T) {
	t.Parallel()
	lim := Limits{MaxSeries: 4096, MaxBytes: 1 << 22}
	st := New(lim, map[string]Limits{"a": lim, "b": lim})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 200 {
				apply(t, st, []string{"a", "b"}[w%2], fmt.Sprintf("# TYPE c_total counter\nc_total{w=\"%d\",i=\"%d\"} 1\n", w, i))
			}
		})
	}
	for range 50 {
		cp := st.Checkpoint(samePolicy, time.Now())
		restored := New(lim, map[string]Limits{"a": lim, "b": lim})
		if _, err := restored.Restore(cp, time.Now(), 0, samePolicy, noCheck); err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, restored)
	}
	wg.Wait()
}

func TestRestoreRefusesInconsistentSources(t *testing.T) {
	t.Parallel()
	hist := &metrics.Distribution{Count: 1, Buckets: []metrics.Bucket{{Upper: math.Inf(1), Count: 1}}}
	for name, tamper := range map[string]func(*FamilyState){
		"sources outside cumulative mode": func(fs *FamilyState) { fs.Mode = metrics.Delta },
		"histogram source on a counter":   func(fs *FamilyState) { fs.Records[0].Sources[0].Hist = hist },
	} {
		cp := seeded(t).Checkpoint(samePolicy, time.Now())
		found := false
		for i := range cp.Groups[0].Families {
			if fs := &cp.Groups[0].Families[i]; fs.Name == "c_total" {
				tamper(fs)
				found = true
			}
		}
		if !found {
			t.Fatal("fixture has no c_total")
		}
		lim := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
		st := New(lim, map[string]Limits{"a": lim, "b": lim})
		if _, err := st.Restore(cp, time.Now(), 8, samePolicy, nil); !errors.Is(err, ErrCheckpoint) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A push of a different kind under the name of an expired family reclaims it,
// though their wire names differ, instead of conflicting with it.
func TestKindChangeAfterExpiry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 64, MaxBytes: 1 << 16}
		st := New(lim, map[string]Limits{"a": lim})
		policy := metrics.Policies{Default: metrics.Policy{Counter: metrics.Delta, Histogram: metrics.Delta, TTL: time.Minute}}
		limits := parseLimits
		limits.MaxBuckets = 8
		push := func(text string) error {
			batch, _, err := metrics.Parse([]byte(text), metrics.Text, limits, policy, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = st.Push(t.Context(), "a", batch, Request{})
			return err
		}
		if err := push("# TYPE foo counter\nfoo 1\n"); err != nil {
			t.Fatal(err)
		}
		if err := push("# TYPE foo histogram\nfoo_bucket{le=\"+Inf\"} 1\nfoo_sum 1\nfoo_count 1\n"); !errors.Is(err, ErrConflict) {
			t.Fatalf("kind change of a live family = %v", err)
		}
		time.Sleep(time.Minute + time.Second)
		if err := push("# TYPE foo histogram\nfoo_bucket{le=\"+Inf\"} 1\nfoo_sum 1\nfoo_count 1\n"); err != nil {
			t.Fatalf("kind change after expiry = %v", err)
		}
		checkInvariants(t, st)
	})
}

package store

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestJobFreshness(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lim := Limits{MaxSeries: 8, MaxBytes: 4096}
		st := New(lim, map[string]Limits{"a": lim})
		spec := JobSpec{Interval: 5 * time.Minute, Grace: time.Minute}
		st.ConfigureJobs(map[string]map[string]JobSpec{"a": {"sync": spec, "report": spec}}, time.Now())
		push := func(job string) {
			t.Helper()
			if _, err := st.Push(t.Context(), "a", parse(t, "# TYPE g gauge\ng 1\n"), Request{Job: job}); err != nil {
				t.Fatal(err)
			}
		}
		stale := func() map[string]bool {
			out := map[string]bool{}
			for _, j := range st.Jobs(time.Now()) {
				out[j.Job] = j.Stale
			}
			return out
		}
		time.Sleep(6 * time.Minute) // exactly interval + grace: still fresh
		if s := stale(); s["sync"] || s["report"] {
			t.Fatalf("at the deadline = %v", s)
		}
		push("sync")
		push("unlisted") // not tracked: no state
		time.Sleep(time.Nanosecond)
		if s := stale(); s["sync"] || !s["report"] || len(s) != 2 {
			t.Fatalf("after the deadline = %v", s)
		}
		// A failed push does not count.
		if _, err := st.Push(t.Context(), "a", parse(t, "# TYPE g counter\ng 1\n"), Request{Job: "report"}); err == nil {
			t.Fatal("conflicting push succeeded")
		}
		if s := stale(); !s["report"] {
			t.Fatal("a failed push refreshed the job")
		}
		push("report")
		if s := stale(); s["report"] {
			t.Fatal("a pushed job stayed stale")
		}
		// A longer interval keeps the last push; a removed job is forgotten.
		time.Sleep(7 * time.Minute)
		st.ConfigureJobs(map[string]map[string]JobSpec{"a": {"report": {Interval: time.Hour}}}, time.Now())
		jobs := st.Jobs(time.Now())
		if len(jobs) != 1 || jobs[0].Job != "report" || jobs[0].Stale || jobs[0].LastPush.IsZero() {
			t.Fatalf("after reconfiguring = %+v", jobs)
		}
		// A reset restarts the wait but keeps the last push time.
		time.Sleep(59 * time.Minute)
		if err := st.Reset("a"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Minute)
		if jobs := st.Jobs(time.Now()); jobs[0].Stale || jobs[0].LastPush.IsZero() {
			t.Fatalf("after reset = %+v", jobs)
		}
	})
}

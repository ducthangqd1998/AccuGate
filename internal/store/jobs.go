package store

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

// JobSpec is how often a tracked job is expected to commit a push.
type JobSpec struct {
	Interval time.Duration
	Grace    time.Duration
}

type jobState struct {
	spec  JobSpec
	since time.Time // tracking started or the group was reset
	last  time.Time // last committed push; zero before the first
}

// JobStatus is a tracked job's freshness.
type JobStatus struct {
	Group    string
	Job      string
	Spec     JobSpec
	LastPush time.Time // zero until the job's first committed push
	Stale    bool
}

// due is when the job becomes stale without another push.
func (j *jobState) due() time.Time {
	base := j.since
	if j.last.After(base) {
		base = j.last
	}
	return base.Add(j.spec.Interval + j.spec.Grace)
}

// markJob records a committed push for a tracked job. The caller holds g.mu.
func (g *group) markJob(job string, now time.Time) {
	if state := g.jobs[job]; state != nil {
		state.last = now
	}
}

// restartJobs restarts every tracked job's wait, as after a reset. The
// caller holds g.mu.
func (g *group) restartJobs(now time.Time) {
	for _, state := range g.jobs {
		state.since = now
	}
}

// Tracks reports whether a group tracks a job.
func (s *Store) Tracks(groupName, job string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, err := s.lookup(groupName)
	if err != nil {
		return false
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.jobs[job] != nil
}

// ConfigureJobs sets the jobs each group tracks. A job that stays tracked
// keeps its last push; a newly tracked job waits from now, and a job no
// longer listed is forgotten.
func (s *Store) ConfigureJobs(specs map[string]map[string]JobSpec, now time.Time) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for name, g := range s.groups {
		g.mu.Lock()
		wanted := specs[name]
		next := make(map[string]*jobState, len(wanted))
		for job, spec := range wanted {
			state := g.jobs[job]
			if state == nil {
				state = &jobState{since: now}
			}
			state.spec = spec
			next[job] = state
		}
		if len(next) == 0 {
			next = nil
		}
		g.jobs = next
		g.mu.Unlock()
	}
}

// Jobs reports every tracked job, sorted by group and job. A job is stale
// once more than its interval and grace period have passed since its last
// push, or since tracking started if it has not pushed.
func (s *Store) Jobs(now time.Time) []JobStatus {
	s.mu.RLock()
	var out []JobStatus
	for name, g := range s.groups {
		g.mu.RLock()
		for job, state := range g.jobs {
			out = append(out, JobStatus{
				Group: name, Job: job, Spec: state.spec, LastPush: state.last, Stale: now.After(state.due()),
			})
		}
		g.mu.RUnlock()
	}
	s.mu.RUnlock()
	slices.SortFunc(out, func(a, b JobStatus) int {
		return cmp.Or(strings.Compare(a.Group, b.Group), strings.Compare(a.Job, b.Job))
	})
	return out
}

package store

import (
	"math"
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

type family struct {
	kind   metrics.Kind
	help   string
	mode   metrics.Mode
	ttl    time.Duration
	series map[string]record
}

type record struct {
	metrics.Series
	expires time.Time
	sources map[string]source // last running totals per source, cumulative mode only
}

// source is the last running total a cumulative producer pushed.
type source struct {
	value   float64
	hist    *metrics.Distribution
	expires time.Time
}

func (r record) expired(now time.Time) bool {
	return !r.expires.IsZero() && !now.Before(r.expires)
}

func (s source) expired(now time.Time) bool {
	return !s.expires.IsZero() && !now.Before(s.expires)
}

// familyUpdate holds a family's staged changes until the whole batch is
// known to fit; nothing in the live family changes before apply.
type familyUpdate struct {
	name    string
	help    string
	target  *family
	fresh   bool
	series  []record
	sources []sourceUpdate
}

type sourceUpdate struct {
	series string
	source string
	state  source
}

func (u familyUpdate) apply(g *group) {
	if u.fresh {
		g.families[u.name] = u.target
	}
	u.target.help = u.help
	for _, rec := range u.series {
		u.target.series[rec.Key] = rec
		g.scheduleExpiry(rec.expires)
	}
	for _, update := range u.sources {
		rec := u.target.series[update.series]
		if rec.sources == nil {
			rec.sources = make(map[string]source)
			u.target.series[update.series] = rec
		}
		rec.sources[update.source] = update.state
		g.scheduleExpiry(update.state.expires)
	}
}

func stageFamily(current *family, incoming metrics.Family, now time.Time, added *usage) (familyUpdate, error) {
	update := familyUpdate{
		name: incoming.Name, help: incoming.Help, target: current,
		series: make([]record, 0, len(incoming.Series)), fresh: current == nil,
	}
	if current == nil {
		added.bytes += familyNameBytes(incoming.Name, incoming.Kind)
		current = &family{
			kind: incoming.Kind, mode: incoming.Mode, ttl: incoming.TTL,
			series: make(map[string]record, len(incoming.Series)),
		}
		update.target = current
	}
	if current.kind != incoming.Kind || current.mode != incoming.Mode || current.ttl != incoming.TTL ||
		(current.help != "" && incoming.Help != "" && current.help != incoming.Help) {
		return familyUpdate{}, ErrConflict
	}
	if current.help == "" {
		added.bytes += int64(len(incoming.Help))
	} else {
		update.help = current.help
	}

	// Merging histograms requires one bucket layout per family.
	var bounds []metrics.Bucket
	if incoming.Kind == metrics.Histogram && current.mode != metrics.Latest {
		bounds = incoming.Series[0].Hist.Buckets
		for _, existing := range current.series {
			bounds = existing.Hist.Buckets
			break
		}
	}
	var expires time.Time
	if current.ttl > 0 {
		expires = now.Add(current.ttl)
	}
	staged := make(map[string]int, len(incoming.Series))
	for _, in := range incoming.Series {
		if bounds != nil && !sameBounds(bounds, in.Hist.Buckets) {
			return familyUpdate{}, ErrConflict
		}
		var base *record
		if i, ok := staged[in.Key]; ok {
			base = &update.series[i]
		} else if existing, ok := current.series[in.Key]; ok {
			base = &existing
		}
		next, state, err := aggregate(base, in, current.mode, expires)
		if err != nil {
			return familyUpdate{}, err
		}
		added.add(valueUsage(next.Series))
		if base != nil {
			added.sub(valueUsage(base.Series))
		}
		if state != nil {
			sourceKey := in.SourceKey()
			if last, ok := base.lastSource(sourceKey); ok {
				added.sub(sourceUsage(sourceKey, last))
			}
			added.add(sourceUsage(sourceKey, *state))
			update.sources = append(update.sources, sourceUpdate{series: next.Key, source: sourceKey, state: *state})
		}
		if i, ok := staged[in.Key]; ok {
			update.series[i] = next
		} else {
			staged[in.Key] = len(update.series)
			update.series = append(update.series, next)
		}
	}
	return update, nil
}

func (r *record) lastSource(key string) (source, bool) {
	if r == nil {
		return source{}, false
	}
	last, ok := r.sources[key]
	return last, ok
}

// aggregate combines one incoming series with the held record, if any. In
// cumulative mode it also returns the source state to remember.
func aggregate(base *record, in metrics.Series, mode metrics.Mode, expires time.Time) (record, *source, error) {
	var state *source
	if mode == metrics.Cumulative {
		state = &source{value: in.Value, hist: cloneDistribution(in.Hist), expires: expires}
		if last, ok := base.lastSource(in.SourceKey()); ok {
			in = increase(in, last)
		}
	}
	if base == nil {
		in.Labels = slices.Clone(in.Labels)
		in.Hist = cloneDistribution(in.Hist)
		in.Summary = in.Summary.Clone()
		in.Source = ""
		return record{Series: in, expires: expires}, state, nil
	}
	next := *base
	next.expires = expires
	switch {
	case mode == metrics.Latest:
		next.Value = in.Value
		next.Hist = cloneDistribution(in.Hist)
		next.Summary = in.Summary.Clone()
	case in.Hist != nil: // Delta or Cumulative increase
		merged := cloneDistribution(in.Hist)
		merged.Sum += base.Hist.Sum
		merged.Count += base.Hist.Count
		if math.IsInf(merged.Sum, 0) || merged.Count > metrics.MaxHistogramCount {
			return record{}, nil, ErrOverflow
		}
		for i := range merged.Buckets {
			merged.Buckets[i].Count += base.Hist.Buckets[i].Count
		}
		next.Hist = merged
	case mode == metrics.Delta || mode == metrics.Cumulative || mode == metrics.Sum:
		next.Value = base.Value + in.Value
		if math.IsInf(next.Value, 0) {
			return record{}, nil, ErrOverflow
		}
	case mode == metrics.Min:
		next.Value = min(base.Value, in.Value)
	case mode == metrics.Max:
		next.Value = max(base.Value, in.Value)
	}
	return next, state, nil
}

// increase returns how much a source's running total grew since its last
// push. A decrease, or a changed bucket layout, means the producer restarted,
// so the whole new total counts as the increase.
func increase(in metrics.Series, last source) metrics.Series {
	if in.Hist == nil {
		if in.Value >= last.value {
			in.Value -= last.value
		}
		return in
	}
	cur, prev := in.Hist, last.hist
	if prev == nil || cur.Count < prev.Count || !sameBounds(cur.Buckets, prev.Buckets) {
		return in
	}
	for i := range cur.Buckets {
		if cur.Buckets[i].Count < prev.Buckets[i].Count {
			return in
		}
	}
	inc := cloneDistribution(cur)
	inc.Count -= prev.Count
	inc.Sum -= prev.Sum
	for i := range inc.Buckets {
		inc.Buckets[i].Count -= prev.Buckets[i].Count
	}
	in.Hist = inc
	return in
}

func sameBounds(a, b []metrics.Bucket) bool {
	return slices.EqualFunc(a, b, func(a, b metrics.Bucket) bool { return a.Upper == b.Upper })
}

func cloneDistribution(hist *metrics.Distribution) *metrics.Distribution {
	if hist == nil {
		return nil
	}
	copy := *hist
	copy.Buckets = slices.Clone(hist.Buckets)
	return &copy
}

// valueUsage is the quota cost of an exported series.
func valueUsage(series metrics.Series) usage {
	result := usage{series: 1, bytes: int64(len(series.Key))}
	for _, label := range series.Labels {
		result.bytes += int64(len(label.Name)) + int64(len(label.Value))
	}
	switch {
	case series.Hist != nil:
		result.series = len(series.Hist.Buckets) + 2
		result.bytes += int64(result.series) * 16
	case series.Summary != nil:
		result.series = len(series.Summary.Quantiles) + 2
		result.bytes += int64(result.series) * 16
	}
	return result
}

// sourceUsage is the byte cost of remembering a cumulative source.
func sourceUsage(key string, state source) usage {
	result := usage{bytes: int64(len(key)) + 16}
	if state.hist != nil {
		result.bytes += int64(len(state.hist.Buckets)+2) * 16
	}
	return result
}

// recordUsage is everything a record holds, as released on expiry.
func recordUsage(rec record) usage {
	result := valueUsage(rec.Series)
	for key, state := range rec.sources {
		result.add(sourceUsage(key, state))
	}
	return result
}

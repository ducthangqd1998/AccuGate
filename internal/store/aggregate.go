package store

import (
	"math"
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

type family struct {
	kind    metrics.Kind
	help    string
	mode    metrics.Mode
	ttl     time.Duration
	used    int   // exported series, as counted by valueUsage
	bytes   int64 // logical bytes of the name, help, records and sources
	sources int   // remembered cumulative sources
	series  map[string]record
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
	delta   usage // change in the family's exported series and bytes
	sources int   // change in the family's remembered sources
	series  []record
	states  []sourceUpdate
	// newSeries and updatedSeries count the exported series of records the
	// update creates and changes.
	newSeries     int
	updatedSeries int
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
	u.target.used += u.delta.series
	u.target.bytes += u.delta.bytes
	u.target.sources += u.sources
	for _, rec := range u.series {
		u.target.series[rec.Key] = rec
		g.scheduleRecordExpiry(rec.expires)
	}
	for _, update := range u.states {
		rec := u.target.series[update.series]
		if rec.sources == nil {
			rec.sources = make(map[string]source)
			u.target.series[update.series] = rec
		}
		rec.sources[update.source] = update.state
		g.scheduleRecordExpiry(update.state.expires)
	}
}

// stageFamily stages one incoming family against the current family, or nil
// for a new one. It enforces the metric's own series cap; group and global
// quotas are checked once the whole batch is staged.
func stageFamily(groupName string, current *family, incoming metrics.Family, now time.Time) (familyUpdate, error) {
	update := familyUpdate{
		name: incoming.Name, help: incoming.Help, target: current,
		series: make([]record, 0, len(incoming.Series)), fresh: current == nil,
	}
	if current == nil {
		update.delta.bytes += familyNameBytes(incoming.Name, incoming.Kind)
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
		update.delta.bytes += int64(len(incoming.Help))
	} else {
		update.help = current.help
	}

	// Merging histograms requires one classic layout and zero threshold per
	// family; native schemas may differ.
	var layout *metrics.Distribution
	if incoming.Kind == metrics.Histogram && current.mode != metrics.Latest {
		layout = incoming.Series[0].Hist
		for _, existing := range current.series {
			layout = existing.Hist
			break
		}
	}
	var expires time.Time
	if current.ttl > 0 {
		expires = now.Add(current.ttl)
	}
	staged := make(map[string]int, len(incoming.Series))
	for _, in := range incoming.Series {
		if layout != nil && !metrics.Mergeable(layout, in.Hist) {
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
		update.delta.add(valueUsage(next.Series))
		if base != nil {
			update.delta.sub(valueUsage(base.Series))
		}
		if state != nil {
			sourceKey := in.SourceKey()
			if last, ok := base.lastSource(sourceKey); ok {
				update.delta.sub(sourceUsage(sourceKey, last))
			} else {
				update.sources++
			}
			update.delta.add(sourceUsage(sourceKey, *state))
			update.states = append(update.states, sourceUpdate{series: next.Key, source: sourceKey, state: *state})
		}
		if i, ok := staged[in.Key]; ok {
			update.series[i] = next
		} else {
			staged[in.Key] = len(update.series)
			update.series = append(update.series, next)
		}
	}
	for _, rec := range update.series {
		if _, existed := current.series[rec.Key]; existed {
			update.updatedSeries += valueUsage(rec.Series).series
		} else {
			update.newSeries += valueUsage(rec.Series).series
		}
	}
	if limit := incoming.MaxSeries; limit > 0 && update.delta.series > 0 && current.used+update.delta.series > limit {
		return familyUpdate{}, &QuotaError{
			Code: MetricSeriesLimit, Group: groupName, Metric: incoming.Name,
			Limit: int64(limit), Projected: int64(current.used + update.delta.series),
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
		state = &source{value: in.Value, hist: in.Hist.Clone(), expires: expires}
		if last, ok := base.lastSource(in.SourceKey()); ok {
			in = increase(in, last)
		}
	}
	if base == nil {
		in.Labels = slices.Clone(in.Labels)
		in.Hist = in.Hist.Clone()
		in.Summary = in.Summary.Clone()
		in.Source = ""
		return record{Series: in, expires: expires}, state, nil
	}
	next := *base
	next.expires = expires
	switch {
	case mode == metrics.Latest:
		next.Value = in.Value
		next.Hist = in.Hist.Clone()
		next.Summary = in.Summary.Clone()
	case in.Hist != nil: // Delta or Cumulative increase
		merged, ok := base.Hist.Add(in.Hist)
		if !ok {
			return record{}, nil, ErrOverflow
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
	in.Hist = metrics.Increase(in.Hist, last.hist)
	return in
}

// valueUsage is the quota cost of an exported series.
func valueUsage(series metrics.Series) usage {
	result := usage{series: 1, bytes: int64(len(series.Key))}
	for _, label := range series.Labels {
		result.bytes += int64(len(label.Name)) + int64(len(label.Value))
	}
	switch {
	case series.Hist != nil:
		result.series = series.Hist.Series()
		result.bytes += int64(result.series)*16 + int64(series.Hist.NativeBuckets())*12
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
		result.bytes += int64(state.hist.Series())*16 + int64(state.hist.NativeBuckets())*12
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

func familyNameBytes(name string, kind metrics.Kind) int64 {
	if kind == metrics.Histogram {
		return int64(4*len(name) + len("_bucket_count_sum"))
	}
	return int64(len(name))
}

// familyBytes is the cost of a family's name and help, released with the
// family itself.
func familyBytes(name string, f *family) int64 {
	return familyNameBytes(name, f.kind) + int64(len(f.help))
}

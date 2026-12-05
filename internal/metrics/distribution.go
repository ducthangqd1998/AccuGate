package metrics

import (
	"math"
	"slices"
)

// Native holds a native (exponential) histogram's buckets as absolute
// counts, sorted by index, without empty buckets.
type Native struct {
	Schema        int32
	ZeroThreshold float64
	ZeroCount     uint64
	Positive      []NativeBucket
	Negative      []NativeBucket
}

// NativeBucket is a populated native histogram bucket with its absolute count.
type NativeBucket struct {
	Index int32
	Count uint64
}

// Clone returns a deep copy, or nil.
func (d *Distribution) Clone() *Distribution {
	if d == nil {
		return nil
	}
	out := *d
	out.Buckets = cloneSlice(d.Buckets)
	if d.Native != nil {
		native := *d.Native
		native.Positive = cloneSlice(d.Native.Positive)
		native.Negative = cloneSlice(d.Native.Negative)
		out.Native = &native
	}
	return &out
}

// cloneSlice copies s, keeping empty slices nil.
func cloneSlice[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	return slices.Clone(s)
}

// Mergeable reports whether two distributions can be merged: identical
// classic boundaries and, for native buckets, the same zero threshold.
// Native schemas may differ: clients lower the schema when a histogram has
// too many buckets, and merging reduces both sides to the lower schema, which
// is exact.
func Mergeable(a, b *Distribution) bool {
	if !slices.EqualFunc(a.Buckets, b.Buckets, func(x, y Bucket) bool { return x.Upper == y.Upper }) {
		return false
	}
	if (a.Native == nil) != (b.Native == nil) {
		return false
	}
	return a.Native == nil || a.Native.ZeroThreshold == b.Native.ZeroThreshold
}

// reconcile returns a and b with their native buckets at a common schema.
// An argument already at that schema is returned as is.
func reconcile(a, b *Distribution) (*Distribution, *Distribution) {
	if a.Native == nil || b.Native == nil || a.Native.Schema == b.Native.Schema {
		return a, b
	}
	schema := min(a.Native.Schema, b.Native.Schema)
	return a.downscaled(schema), b.downscaled(schema)
}

// downscaled returns d with native buckets at the lower schema. Each bucket
// at schema s+k lies entirely within one bucket at schema s.
func (d *Distribution) downscaled(schema int32) *Distribution {
	if d.Native.Schema == schema {
		return d
	}
	out := d.Clone()
	shift := d.Native.Schema - schema
	out.Native.Schema = schema
	out.Native.Positive = downscaleBuckets(d.Native.Positive, shift)
	out.Native.Negative = downscaleBuckets(d.Native.Negative, shift)
	return out
}

// downscaleBuckets maps sorted bucket indexes to a schema shift lower and
// sums buckets that land on the same index. Index i covers (b^(i-1), b^i],
// so it maps to ((i-1) >> shift) + 1, the rule Prometheus uses.
func downscaleBuckets(buckets []NativeBucket, shift int32) []NativeBucket {
	if len(buckets) == 0 {
		return nil
	}
	out := make([]NativeBucket, 0, len(buckets))
	for _, bucket := range buckets {
		// Computed in int64 so that index math.MinInt32 does not overflow;
		// the result is closer to zero and fits in int32.
		index := int32((int64(bucket.Index)-1)>>shift + 1) //nolint:gosec // shrinks toward zero, see above
		if last := len(out) - 1; last >= 0 && out[last].Index == index {
			out[last].Count += bucket.Count
			continue
		}
		out = append(out, NativeBucket{Index: index, Count: bucket.Count})
	}
	return out
}

// Add returns the sum of two mergeable distributions, or false if a count
// would leave the exactly representable range or the sum overflows. Native
// buckets of different schemas are summed at the lower schema.
func (d *Distribution) Add(o *Distribution) (*Distribution, bool) {
	d, o = reconcile(d, o)
	out := d.Clone()
	out.Count += o.Count
	out.Sum += o.Sum
	if out.Count > MaxHistogramCount || math.IsInf(out.Sum, 0) {
		return nil, false
	}
	for i := range out.Buckets {
		out.Buckets[i].Count += o.Buckets[i].Count
	}
	if out.Native != nil {
		out.Native.ZeroCount += o.Native.ZeroCount
		out.Native.Positive = mergeNative(out.Native.Positive, o.Native.Positive)
		out.Native.Negative = mergeNative(out.Native.Negative, o.Native.Negative)
	}
	return out, true
}

// Increase returns how much a running total grew since prev. A decrease
// anywhere, or a changed classic layout or zero threshold, means the producer
// restarted, so the whole current distribution is the increase. A changed
// native schema is compared at the lower schema.
func Increase(cur, prev *Distribution) *Distribution {
	if prev == nil || cur.Count < prev.Count || !Mergeable(cur, prev) {
		return cur.Clone()
	}
	original := cur
	cur, prev = reconcile(cur, prev)
	inc := cur.Clone()
	inc.Count -= prev.Count
	inc.Sum -= prev.Sum
	for i := range inc.Buckets {
		if cur.Buckets[i].Count < prev.Buckets[i].Count {
			return original.Clone()
		}
		inc.Buckets[i].Count -= prev.Buckets[i].Count
	}
	if inc.Native != nil {
		var ok bool
		if cur.Native.ZeroCount < prev.Native.ZeroCount {
			return original.Clone()
		}
		inc.Native.ZeroCount -= prev.Native.ZeroCount
		if inc.Native.Positive, ok = subtractNative(cur.Native.Positive, prev.Native.Positive); !ok {
			return original.Clone()
		}
		if inc.Native.Negative, ok = subtractNative(cur.Native.Negative, prev.Native.Negative); !ok {
			return original.Clone()
		}
	}
	return inc
}

// Series returns how many exported series the distribution counts toward
// quotas: each classic bucket, the count and the sum, plus one series for a
// native histogram.
func (d *Distribution) Series() int {
	var n int
	if len(d.Buckets) > 0 {
		n = len(d.Buckets) + 2
	}
	if d.Native != nil {
		n++
	}
	return n
}

// NativeBuckets returns the number of populated native buckets.
func (d *Distribution) NativeBuckets() int {
	if d.Native == nil {
		return 0
	}
	return len(d.Native.Positive) + len(d.Native.Negative)
}

func mergeNative(a, b []NativeBucket) []NativeBucket {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make([]NativeBucket, 0, max(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case j == len(b) || (i < len(a) && a[i].Index < b[j].Index):
			out = append(out, a[i])
			i++
		case i == len(a) || b[j].Index < a[i].Index:
			out = append(out, b[j])
			j++
		default:
			out = append(out, NativeBucket{Index: a[i].Index, Count: a[i].Count + b[j].Count})
			i++
			j++
		}
	}
	return out
}

// subtractNative returns cur - prev per bucket, or false if any bucket of
// prev is larger than the same bucket of cur.
func subtractNative(cur, prev []NativeBucket) ([]NativeBucket, bool) {
	out := make([]NativeBucket, 0, len(cur))
	j := 0
	for _, bucket := range cur {
		for j < len(prev) && prev[j].Index < bucket.Index {
			return nil, false // prev has a bucket that cur lost
		}
		if j < len(prev) && prev[j].Index == bucket.Index {
			if bucket.Count < prev[j].Count {
				return nil, false
			}
			bucket.Count -= prev[j].Count
			j++
		}
		if bucket.Count > 0 {
			out = append(out, bucket)
		}
	}
	if len(out) == 0 {
		out = nil
	}
	return out, j == len(prev)
}

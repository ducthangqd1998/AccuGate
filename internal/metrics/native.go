package metrics

import (
	"errors"
	"math"

	dto "github.com/prometheus/client_model/go"
)

// Native histogram schemas with exponential buckets. Custom-bucket schemas
// (-53) are rejected.
const (
	minNativeSchema = -4
	maxNativeSchema = 8
)

func isNative(h *dto.Histogram) bool {
	return h.Schema != nil || h.ZeroThreshold != nil || h.ZeroCount != nil ||
		len(h.PositiveSpan) > 0 || len(h.NegativeSpan) > 0
}

// parseNative decodes span and delta encoded buckets into absolute counts.
func parseNative(h *dto.Histogram, limits Limits) (*Native, error) {
	if h.ZeroCountFloat != nil || len(h.PositiveCount) > 0 || len(h.NegativeCount) > 0 {
		return nil, errors.New("float histograms are unsupported")
	}
	schema := h.GetSchema()
	if schema < minNativeSchema || schema > maxNativeSchema {
		return nil, errors.New("native histogram schema must be between -4 and 8")
	}
	threshold := h.GetZeroThreshold()
	if !(threshold >= 0) || math.IsInf(threshold, 0) {
		return nil, errors.New("native histogram zero threshold must be finite and non-negative")
	}
	positive, err := decodeSpans(h.PositiveSpan, h.PositiveDelta)
	if err != nil {
		return nil, err
	}
	negative, err := decodeSpans(h.NegativeSpan, h.NegativeDelta)
	if err != nil {
		return nil, err
	}
	if len(positive)+len(negative) > limits.MaxBuckets {
		return nil, errors.New("histogram exceeds the bucket limit")
	}
	native := &Native{Schema: schema, ZeroThreshold: threshold, ZeroCount: h.GetZeroCount(), Positive: positive, Negative: negative}
	total := native.ZeroCount
	for _, buckets := range [][]NativeBucket{positive, negative} {
		for _, bucket := range buckets {
			total += bucket.Count
			if total > MaxHistogramCount {
				return nil, errors.New("histogram counts must be non-negative integers in the exact float64 range")
			}
		}
	}
	// The count may exceed the buckets by NaN observations, never fall short.
	if h.GetSampleCount() < total {
		return nil, errors.New("native histogram count is less than its buckets")
	}
	return native, nil
}

func decodeSpans(spans []*dto.BucketSpan, deltas []int64) ([]NativeBucket, error) {
	var buckets []NativeBucket
	var index int64
	var count int64
	next := 0
	for i, span := range spans {
		if i > 0 && span.GetOffset() < 0 {
			return nil, errors.New("native histogram spans must not overlap")
		}
		index += int64(span.GetOffset())
		for range span.GetLength() {
			if next == len(deltas) {
				return nil, errors.New("native histogram spans and deltas disagree")
			}
			count += deltas[next]
			next++
			if count < 0 {
				return nil, errors.New("native histogram bucket counts must be non-negative")
			}
			if index < math.MinInt32 || index > math.MaxInt32 {
				return nil, errors.New("native histogram bucket index out of range")
			}
			if count > 0 {
				buckets = append(buckets, NativeBucket{Index: int32(index), Count: uint64(count)})
			}
			index++
		}
	}
	if next != len(deltas) {
		return nil, errors.New("native histogram spans and deltas disagree")
	}
	return buckets, nil
}

// encodeSpans converts absolute buckets back to spans and deltas.
func encodeSpans(buckets []NativeBucket) ([]*dto.BucketSpan, []int64) {
	if len(buckets) == 0 {
		return nil, nil
	}
	var spans []*dto.BucketSpan
	deltas := make([]int64, 0, len(buckets))
	var previous int64
	for i, bucket := range buckets {
		switch {
		case i == 0:
			spans = append(spans, &dto.BucketSpan{Offset: new(bucket.Index), Length: new(uint32(1))})
		case bucket.Index == buckets[i-1].Index+1:
			*spans[len(spans)-1].Length++
		default:
			spans = append(spans, &dto.BucketSpan{Offset: new(bucket.Index - buckets[i-1].Index - 1), Length: new(uint32(1))})
		}
		// Bucket counts are at most MaxHistogramCount (2^53-1), so they fit.
		count := int64(bucket.Count) //nolint:gosec // bounded by MaxHistogramCount, see above
		deltas = append(deltas, count-previous)
		previous = count
	}
	return spans, deltas
}

// nativeDTO fills the native fields of an exposed histogram.
func nativeDTO(out *dto.Histogram, native *Native) {
	out.Schema = new(native.Schema)
	out.ZeroThreshold = new(native.ZeroThreshold)
	out.ZeroCount = new(native.ZeroCount)
	out.PositiveSpan, out.PositiveDelta = encodeSpans(native.Positive)
	out.NegativeSpan, out.NegativeDelta = encodeSpans(native.Negative)
	if len(out.PositiveSpan) == 0 && len(out.NegativeSpan) == 0 && native.ZeroThreshold == 0 && native.ZeroCount == 0 {
		// An empty no-op span marks the histogram as native for scrapers.
		out.PositiveSpan = []*dto.BucketSpan{{Offset: new(int32(0)), Length: new(uint32(0))}}
	}
}

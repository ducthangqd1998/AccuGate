package store

import (
	"errors"
	"fmt"
)

// QuotaCode names the limit a rejected push or reload would exceed. Codes are
// checked in the order they are declared, so a batch over several limits
// reports the first.
type QuotaCode string

// Quota codes.
const (
	MetricSeriesLimit QuotaCode = "metric_series_limit"
	GroupSeriesLimit  QuotaCode = "group_series_limit"
	GroupBytesLimit   QuotaCode = "group_state_bytes_limit"
	GlobalSeriesLimit QuotaCode = "global_series_limit"
	GlobalBytesLimit  QuotaCode = "global_state_bytes_limit"
	KeysLimit         QuotaCode = "idempotency_keys_limit"
)

// QuotaError reports which limit was reached. errors.Is(err, ErrQuota) holds
// for every QuotaError.
type QuotaError struct {
	Code   QuotaCode
	Group  string // empty for global limits
	Metric string // set for MetricSeriesLimit
	Limit  int64
	// Projected is the usage the push or reload would leave.
	Projected int64
}

// Global reports whether the limit is shared by every group. Its usage
// describes other groups too, so callers should show it only to operators.
func (e *QuotaError) Global() bool {
	switch e.Code {
	case GlobalSeriesLimit, GlobalBytesLimit, KeysLimit:
		return true
	}
	return false
}

func (e *QuotaError) Error() string {
	switch e.Code {
	case MetricSeriesLimit:
		return fmt.Sprintf("group %q metric %q would hold %d series, above its max_series of %d",
			e.Group, e.Metric, e.Projected, e.Limit)
	case GroupSeriesLimit:
		return fmt.Sprintf("group %q would hold %d series, above its max_series of %d", e.Group, e.Projected, e.Limit)
	case GroupBytesLimit:
		return fmt.Sprintf("group %q would hold %d bytes, above its max_state_bytes of %d", e.Group, e.Projected, e.Limit)
	case GlobalSeriesLimit:
		return fmt.Sprintf("store would hold %d series, above limits.max_series of %d", e.Projected, e.Limit)
	case GlobalBytesLimit:
		return fmt.Sprintf("store would hold %d bytes, above limits.max_state_bytes of %d", e.Projected, e.Limit)
	case KeysLimit:
		return fmt.Sprintf("%d idempotency keys exceed server.max_idempotency_keys of %d", e.Projected, e.Limit)
	}
	return ErrQuota.Error()
}

// Unwrap makes errors.Is(err, ErrQuota) true.
func (e *QuotaError) Unwrap() error { return ErrQuota }

// QuotaCodeOf returns the code of a quota error, or "" for other errors.
func QuotaCodeOf(err error) QuotaCode {
	if q, ok := errors.AsType[*QuotaError](err); ok {
		return q.Code
	}
	return ""
}

type usage struct {
	series int
	bytes  int64
}

func (u *usage) add(added usage) {
	u.series += added.series
	u.bytes += added.bytes
}

func (u *usage) sub(removed usage) {
	u.series -= removed.series
	u.bytes -= removed.bytes
}

// check returns the first limit that used plus added would exceed. Group codes
// apply when group is true.
func (u usage) check(limits Limits, added usage, group bool, name string) error {
	seriesCode, bytesCode := GlobalSeriesLimit, GlobalBytesLimit
	if group {
		seriesCode, bytesCode = GroupSeriesLimit, GroupBytesLimit
	} else {
		name = ""
	}
	if added.series > limits.MaxSeries-u.series {
		return &QuotaError{Code: seriesCode, Group: name, Limit: int64(limits.MaxSeries), Projected: int64(u.series + added.series)}
	}
	if added.bytes > limits.MaxBytes-u.bytes {
		return &QuotaError{Code: bytesCode, Group: name, Limit: limits.MaxBytes, Projected: u.bytes + added.bytes}
	}
	return nil
}

// reserve atomically checks and adds global usage and, for a new key, one
// unit of key capacity.
func (s *Store) reserve(added usage, newKey bool, maxKeys int) error {
	s.quota.Lock()
	defer s.quota.Unlock()
	if err := s.used.check(s.limits, added, false, ""); err != nil {
		return err
	}
	if newKey && s.keyCount >= maxKeys {
		return &QuotaError{Code: KeysLimit, Limit: int64(maxKeys), Projected: int64(s.keyCount + 1)}
	}
	s.used.add(added)
	if newKey {
		s.keyCount++
	}
	return nil
}

// release returns global usage and key capacity freed by a group.
func (s *Store) release(removed usage, keys, expired int) {
	s.quota.Lock()
	defer s.quota.Unlock()
	s.used.sub(removed)
	s.keyCount -= keys
	s.expired += expired
}

// globalUsage returns the store's usage under the quota lock.
func (s *Store) globalUsage() usage {
	s.quota.Lock()
	defer s.quota.Unlock()
	return s.used
}

package server

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// pushTimeMetric mirrors the Pushgateway's per-grouping-key push time.
const pushTimeMetric = "push_time_seconds"

// groupingPath returns the escaped grouping key of a Pushgateway route. It
// reads the escaped path so that an escaped "/" stays inside its value.
func groupingPath(r *http.Request) string {
	path := r.URL.EscapedPath()
	// A group segment cannot contain an unescaped "/", so the first
	// "/metrics/" after the prefix ends it.
	_, grouping, _ := strings.Cut(strings.TrimPrefix(path, "/pushgateway/"), "/metrics/")
	return grouping
}

// groupingKey parses an escaped Pushgateway path suffix
// "job/<job>{/<label>/<value>}". A name ending in "@base64" carries a
// URL-safe base64 value, which clients use for values containing "/" and for
// empty values.
func groupingKey(path string, limits metrics.Limits) ([]metrics.Label, error) {
	parts := strings.Split(path, "/")
	if len(parts)%2 != 0 || len(parts) < 2 {
		return nil, errors.New("grouping key must be job/<job> followed by label/value pairs")
	}
	labels := make([]metrics.Label, 0, len(parts)/2)
	for i := 0; i < len(parts); i += 2 {
		name, err := url.PathUnescape(parts[i])
		if err != nil {
			return nil, errors.New("grouping key has an invalid escape")
		}
		value, err := url.PathUnescape(parts[i+1])
		if err != nil {
			return nil, errors.New("grouping key has an invalid escape")
		}
		if encoded, ok := strings.CutSuffix(name, "@base64"); ok {
			name = encoded
			decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(value, "="))
			if err != nil {
				return nil, fmt.Errorf("grouping label %q has invalid base64", name)
			}
			value = string(decoded)
		}
		if i == 0 && name != "job" {
			return nil, errors.New("grouping key must start with job")
		}
		if !metrics.LabelNameValid(name) || len(name) > limits.MaxNameBytes ||
			len(value) > limits.MaxLabelValueBytes || !utf8.ValidString(value) {
			return nil, fmt.Errorf("invalid grouping label %q", name)
		}
		for _, existing := range labels {
			if existing.Name == name {
				return nil, fmt.Errorf("duplicate grouping label %q", name)
			}
		}
		labels = append(labels, metrics.Label{Name: name, Value: value})
	}
	if labels[0].Value == "" {
		return nil, errors.New("job must not be empty")
	}
	return labels, nil
}

// pushgatewayPush handles PUT and POST like a push, with the grouping key set
// on every sample. Both methods aggregate according to the group's policies;
// neither deletes other metrics of the grouping key. It answers 200, which
// Pushgateway clients expect.
func (s *Server) pushgatewayPush(w http.ResponseWriter, r *http.Request) {
	s.handlePush(w, r, r.PathValue("group"), groupingPath(r), http.StatusOK)
}

// pushgatewayDelete removes every series of the group that carries the
// grouping key's labels, including its push_time_seconds series. It answers
// 202, which Pushgateway clients expect.
func (s *Server) pushgatewayDelete(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	name := r.PathValue("group")
	group, ok := cfg.Groups[name]
	if !ok {
		unauthorized(w)
		return
	}
	if !authorize(w, r, deleteTokens(cfg, group)...) {
		return
	}
	grouping, err := groupingKey(groupingPath(r), cfg.ParserLimits)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if _, ok := s.deleteSeries(w, r, cfg, name, grouping); !ok {
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// deleteMatching removes the group's series that carry every label given as
// a query parameter, such as ?job=nightly&shard=1. An empty value matches
// series without that label. At least one matcher is required; resetting a
// whole group is an admin operation.
func (s *Server) deleteMatching(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	name := r.PathValue("group")
	group, ok := cfg.Groups[name]
	if !ok {
		unauthorized(w)
		return
	}
	if !authorize(w, r, deleteTokens(cfg, group)...) {
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query) == 0 || len(query) > cfg.ParserLimits.MaxLabelsPerSeries {
		http.Error(w, "give one to max_labels_per_series label matchers as query parameters", http.StatusBadRequest)
		return
	}
	matchers := make([]metrics.Label, 0, len(query))
	for labelName, values := range query {
		value := values[0]
		if len(values) != 1 || !metrics.LabelNameValid(labelName) || len(labelName) > cfg.ParserLimits.MaxNameBytes ||
			len(value) > cfg.ParserLimits.MaxLabelValueBytes || !utf8.ValidString(value) {
			http.Error(w, fmt.Sprintf("invalid matcher for label %q", labelName), http.StatusBadRequest)
			return
		}
		matchers = append(matchers, metrics.Label{Name: labelName, Value: value})
	}
	deleted, ok := s.deleteSeries(w, r, cfg, name, matchers)
	if !ok {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, "{\"deleted\":%d}\n", deleted)
}

// deleteSeries removes matching series under the generation lock.
func (s *Server) deleteSeries(w http.ResponseWriter, r *http.Request, cfg *runtimeConfig, name string, matchers []metrics.Label) (int, bool) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load() != cfg || !s.ready.Load() {
		http.Error(w, "delete unavailable", http.StatusServiceUnavailable)
		return 0, false
	}
	deleted, err := s.store.Delete(name, matchers)
	if err != nil {
		http.NotFound(w, r)
		return 0, false
	}
	s.logger.Info("series deleted", "group", name, "series", deleted)
	return deleted, true
}

// deleteTokens returns the credentials allowed to delete a group's series:
// its push token and, when enabled, the admin token.
func deleteTokens(cfg *runtimeConfig, group config.Group) [][sha256.Size]byte {
	tokens := [][sha256.Size]byte{group.PushToken}
	if cfg.Server.AdminEnabled {
		tokens = append(tokens, cfg.Server.AdminToken)
	}
	return tokens
}

// withPushTime appends the grouping key's push_time_seconds series. A body
// must not set that metric itself.
func withPushTime(batch []metrics.Family, group config.Group, grouping []metrics.Label, now time.Time) ([]metrics.Family, error) {
	for _, family := range batch {
		for _, wire := range family.WireNames() {
			if wire == pushTimeMetric {
				return nil, fmt.Errorf("metric %q is reserved for the push time", pushTimeMetric)
			}
		}
	}
	return append(batch, pushTimeFamily(group, grouping, now)), nil
}

// pushTimeFamily records when a grouping key last pushed, labeled with the
// grouping key minus the group's dropped labels.
func pushTimeFamily(group config.Group, grouping []metrics.Label, now time.Time) metrics.Family {
	policy := group.Policies.For(pushTimeMetric)
	labels := make([]metrics.Label, 0, len(grouping))
	for _, label := range grouping {
		if !containsString(policy.DropLabels, label.Name) {
			labels = append(labels, label)
		}
	}
	series := metrics.NewSeries(labels)
	series.Value = float64(now.UnixNano()) / 1e9
	return metrics.Family{
		Name: pushTimeMetric, Help: "Last Unix time when a push for this grouping key succeeded.",
		Kind: metrics.Gauge, Mode: metrics.Latest, TTL: policy.TTL, Series: []metrics.Series{series},
	}
}

func containsString(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}

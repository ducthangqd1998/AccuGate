package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	"go.yaml.in/yaml/v4"
)

const (
	defaultMaxSeries     = 10000
	defaultMaxStateBytes = 16 << 20
	defaultMaxInflight   = 4
	// MinTokenBytes rejects trivially guessable credentials. Generate tokens
	// with at least 32 random bytes in production.
	MinTokenBytes = 16
)

var (
	groupNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	envNamePattern   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	bearerPattern    = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)
	targetHost       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.-]*$`)
)

type Server struct {
	Listen               string
	ScrapeToken          [sha256.Size]byte
	AdminToken           [sha256.Size]byte
	AdminEnabled         bool
	DiscoveryAddress     string
	IdempotencyTTL       time.Duration
	MaxIdempotencyKeys   int
	MaxRequestBytes      int64
	MaxInflightPushes    int // admitted pushes, including reading the body
	MaxConcurrentPushes  int // pushes parsing and committing at once
	MaxConcurrentScrapes int
	RequestTimeout       time.Duration
}

type Group struct {
	PushToken [sha256.Size]byte
	Policies  metrics.Policies
	Limits    store.Limits
	Rate      Rate
	// MaxInflightPushes caps the group's admitted pushes so one slow or busy
	// producer cannot take every server slot. Zero means no group cap.
	MaxInflightPushes int
}

type Rate struct {
	PerSecond int `yaml:"requests_per_second"`
	Burst     int `yaml:"burst"`
}

type Config struct {
	Server       Server
	GlobalLimits store.Limits
	ParserLimits metrics.Limits
	Groups       map[string]Group
}

type serverYAML struct {
	Listen               string        `yaml:"listen"`
	ScrapeTokenEnv       string        `yaml:"scrape_token_env"`
	AdminTokenEnv        string        `yaml:"admin_token_env"`
	DiscoveryAddress     string        `yaml:"discovery_address"`
	IdempotencyTTL       time.Duration `yaml:"idempotency_ttl"`
	MaxIdempotencyKeys   int           `yaml:"max_idempotency_keys"`
	MaxRequestBytes      int64         `yaml:"max_request_bytes"`
	MaxSamplesPerPush    int           `yaml:"max_samples_per_push"`
	MaxInflightPushes    int           `yaml:"max_inflight_pushes"`
	MaxConcurrentPushes  int           `yaml:"max_concurrent_pushes"`
	MaxConcurrentScrapes int           `yaml:"max_concurrent_scrapes"`
	RequestTimeout       time.Duration `yaml:"request_timeout"`
}

type limitsYAML struct {
	MaxSeries           int   `yaml:"max_series"`
	MaxStateBytes       int64 `yaml:"max_state_bytes"`
	MaxGroups           int   `yaml:"max_groups"`
	MaxLabelsPerSeries  int   `yaml:"max_labels_per_series"`
	MaxLabelValueBytes  int   `yaml:"max_label_value_bytes"`
	MaxNameBytes        int   `yaml:"max_name_bytes"`
	MaxHelpBytes        int   `yaml:"max_help_bytes"`
	MaxHistogramBuckets int   `yaml:"max_histogram_buckets"`
}

type policyYAML struct {
	MaxSeries         *int   `yaml:"max_series"`
	MaxStateBytes     *int64 `yaml:"max_state_bytes"`
	MaxInflightPushes *int   `yaml:"max_inflight_pushes"`
	aggregationYAML   `yaml:",inline"`
}

type aggregationYAML struct {
	CounterMode   *string        `yaml:"counter_mode"`
	HistogramMode *string        `yaml:"histogram_mode"`
	GaugeMode     *string        `yaml:"gauge_mode"`
	SummaryMode   *string        `yaml:"summary_mode"`
	UntypedMode   *string        `yaml:"untyped_mode"`
	TTL           *time.Duration `yaml:"ttl"`
	DropLabels    *[]string      `yaml:"drop_labels"`
}

type groupYAML struct {
	TokenEnv   string                     `yaml:"token_env"`
	Rules      map[string]aggregationYAML `yaml:"rules"`
	Rate       Rate                       `yaml:"rate_limit"`
	policyYAML `yaml:",inline"`
}

type fileYAML struct {
	Server   serverYAML           `yaml:"server"`
	Limits   limitsYAML           `yaml:"limits"`
	Defaults policyYAML           `yaml:"defaults"`
	Groups   map[string]groupYAML `yaml:"groups"`
}

func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read configuration: %w", err)
	}
	return LoadBytes(data)
}

// LoadBytes parses configuration that was already read from disk and
// resolves credentials from the process environment.
func LoadBytes(data []byte) (Config, error) {
	return parse(data, os.LookupEnv)
}

func parse(data []byte, lookupEnv func(string) (string, bool)) (Config, error) {
	raw := fileYAML{
		Server: serverYAML{
			Listen: "127.0.0.1:9091", MaxRequestBytes: 256 << 10, MaxSamplesPerPush: 1000,
			MaxInflightPushes: 32, MaxConcurrentPushes: 8, MaxConcurrentScrapes: 2, RequestTimeout: 10 * time.Second,
			MaxIdempotencyKeys: 4096,
		},
		Limits: limitsYAML{
			MaxSeries: 50000, MaxStateBytes: 64 << 20, MaxGroups: 128, MaxLabelsPerSeries: 20,
			MaxLabelValueBytes: 1024, MaxNameBytes: 256, MaxHelpBytes: 4096,
			MaxHistogramBuckets: 100,
		},
	}
	if err := yaml.Load(data, &raw, yaml.WithKnownFields()); err != nil {
		return Config{}, fmt.Errorf("decode configuration: %w", err)
	}

	srv := raw.Server
	lim := raw.Limits
	if srv.Listen == "" || srv.MaxRequestBytes <= 0 || srv.MaxSamplesPerPush <= 0 ||
		srv.MaxInflightPushes <= 0 || srv.MaxConcurrentPushes <= 0 || srv.MaxConcurrentScrapes <= 0 || srv.RequestTimeout <= 0 {
		return Config{}, errors.New("server requires a listen address and positive request limits and timeout")
	}
	_, port, err := net.SplitHostPort(srv.Listen)
	if err != nil {
		return Config{}, fmt.Errorf("server.listen: %w", err)
	}
	if _, err := net.LookupPort("tcp", port); err != nil {
		return Config{}, fmt.Errorf("server.listen: %w", err)
	}
	if lim.MaxSeries <= 0 || lim.MaxStateBytes <= 0 || lim.MaxGroups <= 0 ||
		lim.MaxLabelsPerSeries <= 0 || lim.MaxLabelValueBytes <= 0 || lim.MaxNameBytes <= 0 ||
		lim.MaxHelpBytes <= 0 || lim.MaxHistogramBuckets <= 0 {
		return Config{}, errors.New("global limits must be positive")
	}
	if len(raw.Groups) == 0 || len(raw.Groups) > lim.MaxGroups {
		return Config{}, fmt.Errorf("configure between 1 and %d groups", lim.MaxGroups)
	}
	if srv.IdempotencyTTL < 0 || srv.MaxIdempotencyKeys <= 0 {
		return Config{}, errors.New("idempotency TTL must be non-negative and key capacity must be positive")
	}
	if srv.DiscoveryAddress != "" && !validTarget(srv.DiscoveryAddress) {
		return Config{}, errors.New("discovery_address must be a host:port scrape target")
	}

	scrapeToken, err := tokenDigest(srv.ScrapeTokenEnv, lookupEnv)
	if err != nil {
		return Config{}, fmt.Errorf("scrape credential: %w", err)
	}
	var adminToken [sha256.Size]byte
	if srv.AdminTokenEnv != "" {
		adminToken, err = tokenDigest(srv.AdminTokenEnv, lookupEnv)
		if err != nil {
			return Config{}, fmt.Errorf("admin credential: %w", err)
		}
		if adminToken == scrapeToken {
			return Config{}, errors.New("admin token reuses the scrape token")
		}
	}
	global := store.Limits{MaxSeries: lim.MaxSeries, MaxBytes: lim.MaxStateBytes}
	base := Group{Limits: store.Limits{
		MaxSeries: min(defaultMaxSeries, global.MaxSeries),
		MaxBytes:  min(defaultMaxStateBytes, global.MaxBytes),
	}, MaxInflightPushes: min(defaultMaxInflight, srv.MaxInflightPushes)}
	defaults, err := resolvePolicy(base, raw.Defaults, global, srv.MaxInflightPushes)
	if err != nil {
		return Config{}, fmt.Errorf("group defaults: %w", err)
	}

	groups := make(map[string]Group, len(raw.Groups))
	usedTokens := map[[sha256.Size]byte]struct{}{scrapeToken: {}}
	if srv.AdminTokenEnv != "" {
		usedTokens[adminToken] = struct{}{}
	}
	for name, overrides := range raw.Groups {
		if !groupNamePattern.MatchString(name) {
			return Config{}, fmt.Errorf("invalid group name %q", name)
		}
		group, err := resolvePolicy(defaults, overrides.policyYAML, global, srv.MaxInflightPushes)
		if err != nil {
			return Config{}, fmt.Errorf("group %q: %w", name, err)
		}
		if (overrides.Rate.PerSecond != 0 || overrides.Rate.Burst != 0) &&
			(overrides.Rate.PerSecond <= 0 || overrides.Rate.Burst <= 0) {
			return Config{}, fmt.Errorf("group %q: rate_limit requires a positive rate and burst", name)
		}
		group.Rate = overrides.Rate
		if len(overrides.Rules) > 0 {
			group.Policies.Rules = make(map[string]metrics.Policy, len(overrides.Rules))
		}
		for metricName, rule := range overrides.Rules {
			if !metrics.MetricNameValid(metricName) || len(metricName) > lim.MaxNameBytes {
				return Config{}, fmt.Errorf("group %q: invalid exact metric rule %q", name, metricName)
			}
			policy, err := resolveAggregation(group.Policies.Default, rule)
			if err != nil {
				return Config{}, fmt.Errorf("group %q metric %q: %w", name, metricName, err)
			}
			group.Policies.Rules[metricName] = policy
		}
		group.PushToken, err = tokenDigest(overrides.TokenEnv, lookupEnv)
		if err != nil {
			return Config{}, fmt.Errorf("group %q: %w", name, err)
		}
		if _, duplicate := usedTokens[group.PushToken]; duplicate {
			return Config{}, fmt.Errorf("group %q reuses a token from another group or role", name)
		}
		usedTokens[group.PushToken] = struct{}{}
		groups[name] = group
	}
	return Config{
		Server: Server{
			Listen: srv.Listen, ScrapeToken: scrapeToken, MaxRequestBytes: srv.MaxRequestBytes,
			MaxInflightPushes:   srv.MaxInflightPushes,
			MaxConcurrentPushes: srv.MaxConcurrentPushes, MaxConcurrentScrapes: srv.MaxConcurrentScrapes,
			RequestTimeout: srv.RequestTimeout,
			AdminEnabled:   srv.AdminTokenEnv != "", AdminToken: adminToken,
			DiscoveryAddress: srv.DiscoveryAddress, IdempotencyTTL: srv.IdempotencyTTL,
			MaxIdempotencyKeys: srv.MaxIdempotencyKeys,
		},
		GlobalLimits: global,
		ParserLimits: metrics.Limits{
			MaxSamples: srv.MaxSamplesPerPush, MaxLabelsPerSeries: lim.MaxLabelsPerSeries,
			MaxLabelValueBytes: lim.MaxLabelValueBytes, MaxNameBytes: lim.MaxNameBytes, MaxHelpBytes: lim.MaxHelpBytes,
			MaxBuckets: lim.MaxHistogramBuckets,
		},
		Groups: groups,
	}, nil
}

func resolvePolicy(base Group, overrides policyYAML, global store.Limits, maxInflight int) (Group, error) {
	if overrides.MaxInflightPushes != nil {
		base.MaxInflightPushes = *overrides.MaxInflightPushes
	}
	if base.MaxInflightPushes <= 0 || base.MaxInflightPushes > maxInflight {
		return Group{}, errors.New("max_inflight_pushes must be positive and within server.max_inflight_pushes")
	}
	if overrides.MaxSeries != nil {
		base.Limits.MaxSeries = *overrides.MaxSeries
	}
	if overrides.MaxStateBytes != nil {
		base.Limits.MaxBytes = *overrides.MaxStateBytes
	}
	if base.Limits.MaxSeries <= 0 || base.Limits.MaxSeries > global.MaxSeries ||
		base.Limits.MaxBytes <= 0 || base.Limits.MaxBytes > global.MaxBytes {
		return Group{}, errors.New("series and byte limits must be positive and within the global limits")
	}
	policy, err := resolveAggregation(base.Policies.Default, overrides.aggregationYAML)
	base.Policies.Default = policy
	return base, err
}

func resolveAggregation(base metrics.Policy, overrides aggregationYAML) (metrics.Policy, error) {
	for _, field := range []struct {
		value   *string
		target  *metrics.Mode
		key     string
		allowed []metrics.Mode
	}{
		{overrides.CounterMode, &base.Counter, "counter_mode", accumulatingModes},
		{overrides.HistogramMode, &base.Histogram, "histogram_mode", accumulatingModes},
		{overrides.GaugeMode, &base.Gauge, "gauge_mode", gaugeModes},
		{overrides.SummaryMode, &base.Summary, "summary_mode", summaryModes},
		{overrides.UntypedMode, &base.Untyped, "untyped_mode", untypedModes},
	} {
		if field.value == nil {
			continue
		}
		mode := metrics.Mode(*field.value)
		if !slices.Contains(field.allowed, mode) {
			return metrics.Policy{}, fmt.Errorf("%s must be one of %s", field.key, joinModes(field.allowed))
		}
		*field.target = mode
	}
	if overrides.TTL != nil {
		if *overrides.TTL < 0 {
			return metrics.Policy{}, errors.New("ttl must be non-negative")
		}
		base.TTL = *overrides.TTL
	}
	if overrides.DropLabels != nil {
		base.DropLabels = slices.Clone(*overrides.DropLabels)
		slices.Sort(base.DropLabels)
		for i, label := range base.DropLabels {
			if !metrics.LabelNameValid(label) || label == "le" || (i > 0 && base.DropLabels[i-1] == label) {
				return metrics.Policy{}, fmt.Errorf("invalid or duplicate drop_labels entry %q", label)
			}
		}
	}
	return base, nil
}

var (
	accumulatingModes = []metrics.Mode{metrics.Reject, metrics.Delta, metrics.Latest, metrics.Cumulative}
	gaugeModes        = []metrics.Mode{metrics.Latest, metrics.Sum, metrics.Min, metrics.Max}
	summaryModes      = []metrics.Mode{metrics.Reject, metrics.Latest}
	untypedModes      = []metrics.Mode{metrics.Reject, metrics.Latest, metrics.Sum, metrics.Min, metrics.Max}
)

func joinModes(modes []metrics.Mode) string {
	names := make([]string, len(modes))
	for i, mode := range modes {
		names[i] = string(mode)
	}
	return strings.Join(names, ", ")
}

func validTarget(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || (net.ParseIP(host) == nil && !targetHost.MatchString(host)) {
		return false
	}
	number, err := strconv.Atoi(port)
	return err == nil && number > 0 && number <= 65535
}

func tokenDigest(name string, lookupEnv func(string) (string, bool)) ([sha256.Size]byte, error) {
	if !envNamePattern.MatchString(name) {
		return [sha256.Size]byte{}, errors.New("a valid token environment variable name is required")
	}
	token, ok := lookupEnv(name)
	if !ok || !bearerPattern.MatchString(token) {
		return [sha256.Size]byte{}, fmt.Errorf("environment variable %s must contain a valid bearer token", name)
	}
	if len(token) < MinTokenBytes {
		return [sha256.Size]byte{}, fmt.Errorf("environment variable %s must contain a token of at least %d characters", name, MinTokenBytes)
	}
	return sha256.Sum256([]byte(token)), nil
}

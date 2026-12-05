// Package config loads and validates the YAML configuration and the
// credentials and certificates it names.
package config

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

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
	// MaxTokens bounds the tokens one credential accepts at once, which is
	// enough to rotate several producers without a restart.
	MaxTokens         = 16
	maxSecretFileSize = 1 << 20
)

var (
	groupNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	envNamePattern   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	bearerPattern    = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)
	targetHost       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.-]*$`)
)

// Tokens are the SHA-256 digests of the tokens one credential accepts.
// Several tokens let a credential rotate without a gap.
type Tokens [][sha256.Size]byte

// TLS is the listener's certificate and optional client verification.
type TLS struct {
	Certificate tls.Certificate
	ClientCAs   *x509.CertPool // nil unless client certificates are verified
	ClientAuth  tls.ClientAuthType
}

// Server holds listener, credential and request limit settings.
type Server struct {
	Listen               string
	TLS                  *TLS // nil serves plain HTTP
	ScrapeTokens         Tokens
	AdminTokens          Tokens // empty disables admin operations
	DiscoveryAddress     string
	IdempotencyTTL       time.Duration
	MaxIdempotencyKeys   int
	MaxRequestBytes      int64
	MaxInflightPushes    int // admitted pushes, including reading the body
	MaxConcurrentPushes  int // pushes parsing and committing at once
	MaxConcurrentScrapes int
	RequestTimeout       time.Duration
	AccessLog            bool // log each request except probes
}

// Group holds one group's credentials, aggregation policies and limits.
type Group struct {
	PushTokens Tokens
	// ScrapeTokens may read only this group, in addition to the server's
	// scrape tokens. Empty means only the server's scrape tokens.
	ScrapeTokens Tokens
	Policies     metrics.Policies
	Limits       store.Limits
	Rate         Rate
	// MaxInflightPushes caps the group's admitted pushes so one slow or busy
	// producer cannot take every server slot. Zero means no group cap.
	MaxInflightPushes int
}

// Rate is a group's token-bucket push rate limit.
type Rate struct {
	PerSecond int `yaml:"requests_per_second"`
	Burst     int `yaml:"burst"`
}

// Config is a validated configuration.
type Config struct {
	Server       Server
	GlobalLimits store.Limits
	ParserLimits metrics.Limits
	Groups       map[string]Group
	// Digest covers the configuration file and every token file it names,
	// so a reload can detect a rotated token file.
	Digest [sha256.Size]byte
}

type serverYAML struct {
	Listen               string        `yaml:"listen"`
	ScrapeTokenEnv       string        `yaml:"scrape_token_env"`
	ScrapeTokenFile      string        `yaml:"scrape_token_file"`
	AdminTokenEnv        string        `yaml:"admin_token_env"`
	AdminTokenFile       string        `yaml:"admin_token_file"`
	TLS                  *tlsYAML      `yaml:"tls"`
	DiscoveryAddress     string        `yaml:"discovery_address"`
	IdempotencyTTL       time.Duration `yaml:"idempotency_ttl"`
	MaxIdempotencyKeys   int           `yaml:"max_idempotency_keys"`
	MaxRequestBytes      int64         `yaml:"max_request_bytes"`
	MaxSamplesPerPush    int           `yaml:"max_samples_per_push"`
	MaxInflightPushes    int           `yaml:"max_inflight_pushes"`
	MaxConcurrentPushes  int           `yaml:"max_concurrent_pushes"`
	MaxConcurrentScrapes int           `yaml:"max_concurrent_scrapes"`
	RequestTimeout       time.Duration `yaml:"request_timeout"`
	AccessLog            bool          `yaml:"access_log"`
}

type tlsYAML struct {
	CertFile     string `yaml:"cert_file"`
	KeyFile      string `yaml:"key_file"`
	ClientCAFile string `yaml:"client_ca_file"`
	ClientAuth   string `yaml:"client_auth"`
}

type limitsYAML struct {
	MaxSeries           int    `yaml:"max_series"`
	MaxStateBytes       int64  `yaml:"max_state_bytes"`
	MaxGroups           int    `yaml:"max_groups"`
	MaxLabelsPerSeries  int    `yaml:"max_labels_per_series"`
	MaxLabelValueBytes  int    `yaml:"max_label_value_bytes"`
	MaxNameBytes        int    `yaml:"max_name_bytes"`
	MaxHelpBytes        int    `yaml:"max_help_bytes"`
	MaxHistogramBuckets int    `yaml:"max_histogram_buckets"`
	NameValidation      string `yaml:"name_validation"`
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

// ruleYAML is a metric rule: aggregation overrides plus a series cap for
// that metric alone.
type ruleYAML struct {
	aggregationYAML `yaml:",inline"`
	MaxSeries       *int `yaml:"max_series"`
}

type groupYAML struct {
	TokenEnv        string              `yaml:"token_env"`
	TokenFile       string              `yaml:"token_file"`
	ScrapeTokenEnv  string              `yaml:"scrape_token_env"`
	ScrapeTokenFile string              `yaml:"scrape_token_file"`
	Rules           map[string]ruleYAML `yaml:"rules"`
	Rate            Rate                `yaml:"rate_limit"`
	policyYAML      `yaml:",inline"`
}

type fileYAML struct {
	Server   serverYAML           `yaml:"server"`
	Limits   limitsYAML           `yaml:"limits"`
	Defaults policyYAML           `yaml:"defaults"`
	Groups   map[string]groupYAML `yaml:"groups"`
}

// Load reads the configuration file and resolves credentials from the
// process environment and token files. Relative token file paths are
// resolved against the configuration file's directory.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the operator chooses the configuration path
	if err != nil {
		return Config{}, fmt.Errorf("read configuration: %w", err)
	}
	return parse(data, secretSource{lookupEnv: os.LookupEnv, readFile: readSecretFile, dir: filepath.Dir(path)})
}

// secretSource resolves credentials. Tests replace the environment and files.
type secretSource struct {
	lookupEnv func(string) (string, bool)
	readFile  func(string) ([]byte, error)
	dir       string
}

func readSecretFile(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // token and TLS paths come from the operator's configuration
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSecretFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxSecretFileSize {
		return nil, fmt.Errorf("file exceeds %d bytes", maxSecretFileSize)
	}
	return data, nil
}

func parse(data []byte, secrets secretSource) (Config, error) {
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

	digest := sha256.New()
	writeDigestPart(digest, data)
	creds := credentials{source: secrets, digest: digest, used: make(map[[sha256.Size]byte]string)}
	scrapeTokens, err := creds.resolve("scrape credential", "scrape_token", srv.ScrapeTokenEnv, srv.ScrapeTokenFile, true)
	if err != nil {
		return Config{}, err
	}
	adminTokens, err := creds.resolve("admin credential", "admin_token", srv.AdminTokenEnv, srv.AdminTokenFile, false)
	if err != nil {
		return Config{}, err
	}
	var tlsConfig *TLS
	if srv.TLS != nil {
		if tlsConfig, err = creds.loadTLS(*srv.TLS); err != nil {
			return Config{}, fmt.Errorf("server.tls: %w", err)
		}
	}
	parserLimits := metrics.Limits{
		MaxSamples: srv.MaxSamplesPerPush, MaxLabelsPerSeries: lim.MaxLabelsPerSeries,
		MaxLabelValueBytes: lim.MaxLabelValueBytes, MaxNameBytes: lim.MaxNameBytes, MaxHelpBytes: lim.MaxHelpBytes,
		MaxBuckets: lim.MaxHistogramBuckets,
	}
	switch lim.NameValidation {
	case "", "legacy":
	case "utf8":
		parserLimits.UTF8Names = true
	default:
		return Config{}, errors.New("limits.name_validation must be legacy or utf8")
	}
	global := store.Limits{MaxSeries: lim.MaxSeries, MaxBytes: lim.MaxStateBytes}
	base := Group{Limits: store.Limits{
		MaxSeries: min(defaultMaxSeries, global.MaxSeries),
		MaxBytes:  min(defaultMaxStateBytes, global.MaxBytes),
	}, MaxInflightPushes: min(defaultMaxInflight, srv.MaxInflightPushes)}
	defaults, err := resolvePolicy(base, raw.Defaults, global, srv.MaxInflightPushes, parserLimits)
	if err != nil {
		return Config{}, fmt.Errorf("group defaults: %w", err)
	}

	groups := make(map[string]Group, len(raw.Groups))
	// Resolve groups in a stable order so the digest and errors are stable.
	for _, name := range slices.Sorted(maps.Keys(raw.Groups)) {
		overrides := raw.Groups[name]
		if !groupNamePattern.MatchString(name) {
			return Config{}, fmt.Errorf("invalid group name %q", name)
		}
		group, err := resolvePolicy(defaults, overrides.policyYAML, global, srv.MaxInflightPushes, parserLimits)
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
			if !parserLimits.MetricNameValid(metricName) || len(metricName) > lim.MaxNameBytes {
				return Config{}, fmt.Errorf("group %q: invalid exact metric rule %q", name, metricName)
			}
			policy, err := resolveAggregation(group.Policies.Default, rule.aggregationYAML, parserLimits)
			if err != nil {
				return Config{}, fmt.Errorf("group %q metric %q: %w", name, metricName, err)
			}
			if rule.MaxSeries != nil {
				if *rule.MaxSeries <= 0 || *rule.MaxSeries > group.Limits.MaxSeries {
					return Config{}, fmt.Errorf("group %q metric %q: max_series must be positive and within the group's max_series", name, metricName)
				}
				policy.MaxSeries = *rule.MaxSeries
			}
			group.Policies.Rules[metricName] = policy
		}
		group.PushTokens, err = creds.resolve(fmt.Sprintf("group %q", name), "token", overrides.TokenEnv, overrides.TokenFile, true)
		if err != nil {
			return Config{}, err
		}
		group.ScrapeTokens, err = creds.resolve(fmt.Sprintf("group %q scrape credential", name), "scrape_token",
			overrides.ScrapeTokenEnv, overrides.ScrapeTokenFile, false)
		if err != nil {
			return Config{}, err
		}
		groups[name] = group
	}
	return Config{
		Server: Server{
			Listen: srv.Listen, TLS: tlsConfig, ScrapeTokens: scrapeTokens, MaxRequestBytes: srv.MaxRequestBytes,
			MaxInflightPushes:   srv.MaxInflightPushes,
			MaxConcurrentPushes: srv.MaxConcurrentPushes, MaxConcurrentScrapes: srv.MaxConcurrentScrapes,
			RequestTimeout:   srv.RequestTimeout,
			AdminTokens:      adminTokens,
			DiscoveryAddress: srv.DiscoveryAddress, IdempotencyTTL: srv.IdempotencyTTL,
			MaxIdempotencyKeys: srv.MaxIdempotencyKeys, AccessLog: srv.AccessLog,
		},
		GlobalLimits: global,
		ParserLimits: parserLimits,
		Groups:       groups,
		Digest:       [sha256.Size]byte(digest.Sum(nil)),
	}, nil
}

func resolvePolicy(base Group, overrides policyYAML, global store.Limits, maxInflight int, names metrics.Limits) (Group, error) {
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
	policy, err := resolveAggregation(base.Policies.Default, overrides.aggregationYAML, names)
	base.Policies.Default = policy
	return base, err
}

// resolveAggregation applies overrides to base. names validates drop_labels
// entries under the configured name scheme.
func resolveAggregation(base metrics.Policy, overrides aggregationYAML, names metrics.Limits) (metrics.Policy, error) {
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
			if !names.LabelNameValid(label) || label == "le" || (i > 0 && base.DropLabels[i-1] == label) {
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

// credentials resolves token sets and rejects a token shared by two roles.
type credentials struct {
	source secretSource
	digest hash.Hash
	used   map[[sha256.Size]byte]string
}

// resolve reads one credential from <key>_env or <key>_file. The value holds
// one or more tokens separated by commas, spaces or newlines.
func (c credentials) resolve(role, key, envName, file string, required bool) (Tokens, error) {
	var value, from string
	switch {
	case envName != "" && file != "":
		return nil, fmt.Errorf("%s: set only one of %s_env and %s_file", role, key, key)
	case envName != "":
		if !envNamePattern.MatchString(envName) {
			return nil, fmt.Errorf("%s: invalid environment variable name %q", role, envName)
		}
		from = "environment variable " + envName
		value, _ = c.source.lookupEnv(envName)
	case file != "":
		path, data, err := c.readFile(file)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", role, err)
		}
		from = "token file " + path
		value = string(data)
	case required:
		return nil, fmt.Errorf("%s: set %s_env or %s_file", role, key, key)
	default:
		return nil, nil
	}
	fields := strings.FieldsFunc(value, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
	if len(fields) == 0 || len(fields) > MaxTokens {
		return nil, fmt.Errorf("%s: %s must contain 1 to %d tokens", role, from, MaxTokens)
	}
	tokens := make(Tokens, 0, len(fields))
	for _, token := range fields {
		if !bearerPattern.MatchString(token) {
			return nil, fmt.Errorf("%s: %s must contain valid bearer tokens", role, from)
		}
		if len(token) < MinTokenBytes {
			return nil, fmt.Errorf("%s: %s must contain tokens of at least %d characters", role, from, MinTokenBytes)
		}
		sum := sha256.Sum256([]byte(token))
		if owner, duplicate := c.used[sum]; duplicate {
			if owner == role {
				return nil, fmt.Errorf("%s: %s repeats a token", role, from)
			}
			return nil, fmt.Errorf("%s reuses a token from %s", role, owner)
		}
		c.used[sum] = role
		tokens = append(tokens, sum)
	}
	return tokens, nil
}

// readFile reads a file named by the configuration, relative to its
// directory, and adds it to the digest.
func (c credentials) readFile(file string) (string, []byte, error) {
	if !filepath.IsAbs(file) {
		file = filepath.Join(c.source.dir, file)
	}
	data, err := c.source.readFile(file)
	if err != nil {
		return file, nil, fmt.Errorf("read %s: %w", file, err)
	}
	writeDigestPart(c.digest, []byte(file))
	writeDigestPart(c.digest, data)
	return file, data, nil
}

var clientAuthModes = map[string]tls.ClientAuthType{
	"none":            tls.NoClientCert,
	"verify_if_given": tls.VerifyClientCertIfGiven,
	"require":         tls.RequireAndVerifyClientCert,
}

// loadTLS reads the certificate, key and client CAs, so a configuration
// check or reload fails before a broken certificate is served.
func (c credentials) loadTLS(raw tlsYAML) (*TLS, error) {
	if raw.CertFile == "" || raw.KeyFile == "" {
		return nil, errors.New("cert_file and key_file are required")
	}
	_, certPEM, err := c.readFile(raw.CertFile)
	if err != nil {
		return nil, err
	}
	_, keyPEM, err := c.readFile(raw.KeyFile)
	if err != nil {
		return nil, err
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("certificate and key: %w", err)
	}
	result := &TLS{Certificate: cert}
	mode := raw.ClientAuth
	if mode == "" {
		mode = "none"
		if raw.ClientCAFile != "" {
			mode = "require"
		}
	}
	auth, ok := clientAuthModes[mode]
	if !ok {
		return nil, errors.New("client_auth must be one of none, verify_if_given, require")
	}
	result.ClientAuth = auth
	switch {
	case auth == tls.NoClientCert && raw.ClientCAFile != "":
		return nil, errors.New("client_ca_file requires client_auth verify_if_given or require")
	case auth == tls.NoClientCert:
		return result, nil
	case raw.ClientCAFile == "":
		return nil, fmt.Errorf("client_auth %s requires client_ca_file", mode)
	}
	file, caPEM, err := c.readFile(raw.ClientCAFile)
	if err != nil {
		return nil, err
	}
	result.ClientCAs = x509.NewCertPool()
	if !result.ClientCAs.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("%s contains no PEM certificates", file)
	}
	return result, nil
}

// writeDigestPart adds a length-prefixed part, so parts cannot run together.
func writeDigestPart(h hash.Hash, part []byte) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(part)))
	h.Write(size[:])
	h.Write(part)
}

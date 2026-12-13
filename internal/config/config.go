// Package config loads and validates the YAML configuration and the
// credentials and certificates it names.
package config

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"regexp"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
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
	OTLPEnabled          bool // accept OTLP/HTTP metric exports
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
	// Freshness lists the Pushgateway jobs whose pushes are tracked, by job
	// name. Empty disables job tracking.
	Freshness map[string]Freshness
}

// Freshness is how often a tracked job is expected to commit a push.
type Freshness struct {
	ExpectedInterval time.Duration `yaml:"expected_interval"`
	GracePeriod      time.Duration `yaml:"grace_period"`
}

type relabelYAML struct {
	Action       string   `yaml:"action"`
	SourceLabels []string `yaml:"source_labels"`
	Separator    string   `yaml:"separator"`
	Regex        string   `yaml:"regex"`
	TargetLabel  string   `yaml:"target_label"`
	Replacement  string   `yaml:"replacement"`
}

// MaxRelabelRules bounds the relabel rules of one group.
const MaxRelabelRules = 32

// MaxTrackedJobs bounds the jobs one group tracks, and so the series of the
// per-job self-metrics.
const MaxTrackedJobs = 256

// Rate is a group's token-bucket push rate limit.
type Rate struct {
	PerSecond int `yaml:"requests_per_second"`
	Burst     int `yaml:"burst"`
}

// Storage holds the optional state snapshot settings. They apply at startup.
type Storage struct {
	SnapshotPath       string // empty disables snapshots
	SnapshotInterval   time.Duration
	SnapshotOnShutdown bool
}

// Config is a validated configuration.
type Config struct {
	Server       Server
	Storage      Storage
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
	OTLPEnabled          bool          `yaml:"otlp_enabled"`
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
	TokenEnv        string               `yaml:"token_env"`
	TokenFile       string               `yaml:"token_file"`
	ScrapeTokenEnv  string               `yaml:"scrape_token_env"`
	ScrapeTokenFile string               `yaml:"scrape_token_file"`
	Rules           map[string]ruleYAML  `yaml:"rules"`
	Rate            Rate                 `yaml:"rate_limit"`
	Freshness       map[string]Freshness `yaml:"freshness"`
	Relabel         []relabelYAML        `yaml:"relabel"`
	policyYAML      `yaml:",inline"`
}

type snapshotYAML struct {
	Path       string        `yaml:"path"`
	Interval   time.Duration `yaml:"interval"`
	OnShutdown *bool         `yaml:"on_shutdown"`
}

type storageYAML struct {
	Snapshot snapshotYAML `yaml:"snapshot"`
}

type fileYAML struct {
	Storage  storageYAML          `yaml:"storage"`
	Server   serverYAML           `yaml:"server"`
	Limits   limitsYAML           `yaml:"limits"`
	Defaults policyYAML           `yaml:"defaults"`
	Groups   map[string]groupYAML `yaml:"groups"`
}

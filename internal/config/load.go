package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	"go.yaml.in/yaml/v4"
)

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
	if err := validateServer(srv); err != nil {
		return Config{}, err
	}
	if err := validateLimits(lim, len(raw.Groups)); err != nil {
		return Config{}, err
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
		if group.Policies.Relabel, err = resolveRelabel(overrides.Relabel, parserLimits); err != nil {
			return Config{}, fmt.Errorf("group %q %w", name, err)
		}
		if group.Freshness, err = resolveFreshness(overrides.Freshness, parserLimits); err != nil {
			return Config{}, fmt.Errorf("group %q freshness: %w", name, err)
		}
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
	storage, err := resolveStorage(raw.Storage.Snapshot, secrets.dir)
	if err != nil {
		return Config{}, err
	}
	return Config{
		Storage: storage,
		Server: Server{
			Listen: srv.Listen, TLS: tlsConfig, ScrapeTokens: scrapeTokens, MaxRequestBytes: srv.MaxRequestBytes,
			MaxInflightPushes:   srv.MaxInflightPushes,
			MaxConcurrentPushes: srv.MaxConcurrentPushes, MaxConcurrentScrapes: srv.MaxConcurrentScrapes,
			RequestTimeout:   srv.RequestTimeout,
			AdminTokens:      adminTokens,
			DiscoveryAddress: srv.DiscoveryAddress, IdempotencyTTL: srv.IdempotencyTTL,
			MaxIdempotencyKeys: srv.MaxIdempotencyKeys, AccessLog: srv.AccessLog, OTLPEnabled: srv.OTLPEnabled,
		},
		GlobalLimits: global,
		ParserLimits: parserLimits,
		Groups:       groups,
		Digest:       [sha256.Size]byte(digest.Sum(nil)),
	}, nil
}

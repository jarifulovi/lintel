package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds the full Lintel gateway configuration loaded from YAML.
type Config struct {
	Server      ServerConfig              `yaml:"server"`
	Tiers       map[string]TierConfig     `yaml:"tiers"`
	RateLimiter RateLimiterConfig         `yaml:"rate_limiter"`
	Tenants     []TenantConfig            `yaml:"tenants"`
	Upstreams   map[string]UpstreamConfig `yaml:"upstreams"`
	Aggregator  AggregatorConfig          `yaml:"aggregator"`
	Metrics     MetricsConfig             `yaml:"metrics"`
}

// MetricsConfig controls optional Prometheus label cardinality settings.
type MetricsConfig struct {
	IncludeTenantLabel bool `yaml:"include_tenant_label"`
}

// ServerConfig defines HTTP server listener and timeout bounds.
type ServerConfig struct {
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	WriteTimeout      time.Duration `yaml:"write_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	MaxBodyBytes      int64         `yaml:"max_body_bytes"`
}

// TierConfig defines token-bucket parameters for a tenant plan tier.
type TierConfig struct {
	RatePerSec float64 `yaml:"rate_per_sec"`
	Burst      int     `yaml:"burst"`
}

// RateLimiterConfig defines background cleanup intervals for in-memory rate limiters.
type RateLimiterConfig struct {
	EvictionInterval time.Duration `yaml:"eviction_interval"`
	IdleTTL          time.Duration `yaml:"idle_ttl"`
}

// TenantConfig defines an API consumer identity, tier assignment, and hashed API key.
type TenantConfig struct {
	ID           string `yaml:"id"`
	Tier         string `yaml:"tier"`
	APIKeySHA256 string `yaml:"api_key_sha256"`
}

// UpstreamConfig defines routing, prefix rewriting, timeouts, and breaker settings for an upstream.
type UpstreamConfig struct {
	Prefix                string               `yaml:"prefix"`
	StripPrefix           string               `yaml:"strip_prefix"`
	Target                string               `yaml:"target"`
	ResponseHeaderTimeout time.Duration        `yaml:"response_header_timeout"`
	CircuitBreaker        CircuitBreakerConfig `yaml:"circuit_breaker"`
}

// CircuitBreakerConfig defines per-upstream state-machine thresholds.
type CircuitBreakerConfig struct {
	FailureThreshold  int           `yaml:"failure_threshold"`
	Cooldown          time.Duration `yaml:"cooldown"`
	HalfOpenMaxProbes int           `yaml:"half_open_max_probes"`
}

// AggregatorConfig defines timeout bounds for concurrent fan-out aggregation routes.
type AggregatorConfig struct {
	DashboardTimeout time.Duration `yaml:"dashboard_timeout"`
}

// Load reads, strictly decodes, and validates a YAML configuration file at path.
func Load(path string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("config path must not be empty")
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config %q: %w", path, err)
	}
	defer f.Close()

	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("config %q is empty", path)
		}
		return nil, fmt.Errorf("decode config %q: %w", path, err)
	}

	// Reject multi-document YAML files so extra documents are never silently ignored.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("config %q must contain a single YAML document", path)
		}
		return nil, fmt.Errorf("decode trailing content in config %q: %w", path, err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config %q: %w", path, err)
	}

	return &cfg, nil
}

// Validate checks that required gateway configuration fields are well-formed.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config must not be nil")
	}

	if err := c.Server.validate(); err != nil {
		return err
	}

	if err := validateTiers(c.Tiers); err != nil {
		return err
	}

	if err := c.RateLimiter.validate(); err != nil {
		return err
	}

	if err := validateTenants(c.Tenants, c.Tiers); err != nil {
		return err
	}

	if err := validateUpstreams(c.Upstreams); err != nil {
		return err
	}

	if err := c.Aggregator.validate(); err != nil {
		return err
	}

	return nil
}

func (s ServerConfig) validate() error {
	if strings.TrimSpace(s.Addr) == "" {
		return errors.New("server.addr must not be empty")
	}
	if s.ReadHeaderTimeout <= 0 {
		return errors.New("server.read_header_timeout must be positive")
	}
	if s.WriteTimeout <= 0 {
		return errors.New("server.write_timeout must be positive")
	}
	if s.IdleTimeout <= 0 {
		return errors.New("server.idle_timeout must be positive")
	}
	if s.ShutdownTimeout <= 0 {
		return errors.New("server.shutdown_timeout must be positive")
	}
	if s.MaxBodyBytes <= 0 {
		return errors.New("server.max_body_bytes must be positive")
	}
	return nil
}

func validateTiers(tiers map[string]TierConfig) error {
	if len(tiers) == 0 {
		return errors.New("tiers must define at least one tier")
	}

	names := make([]string, 0, len(tiers))
	for name := range tiers {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			return errors.New("tiers name must not be empty")
		}
		t := tiers[name]
		if math.IsNaN(t.RatePerSec) || math.IsInf(t.RatePerSec, 0) || t.RatePerSec <= 0 {
			return fmt.Errorf("tiers.%s.rate_per_sec must be a finite positive number", name)
		}
		if t.Burst <= 0 {
			return fmt.Errorf("tiers.%s.burst must be positive", name)
		}
	}

	return nil
}

func (r RateLimiterConfig) validate() error {
	if r.EvictionInterval <= 0 {
		return errors.New("rate_limiter.eviction_interval must be positive")
	}
	if r.IdleTTL <= 0 {
		return errors.New("rate_limiter.idle_ttl must be positive")
	}
	return nil
}

func validateTenants(tenants []TenantConfig, tiers map[string]TierConfig) error {
	if len(tenants) == 0 {
		return errors.New("tenants must define at least one tenant")
	}

	seenIDs := make(map[string]int, len(tenants))
	seenDigests := make(map[string]string, len(tenants))

	for i, t := range tenants {
		id := strings.TrimSpace(t.ID)
		if id == "" {
			return fmt.Errorf("tenants[%d].id must not be empty", i)
		}
		if prevIdx, exists := seenIDs[id]; exists {
			return fmt.Errorf("tenants[%d].id %q duplicates tenants[%d].id", i, id, prevIdx)
		}
		seenIDs[id] = i

		if _, exists := tiers[t.Tier]; !exists {
			return fmt.Errorf("tenants[%d].tier %q is not defined in tiers", i, t.Tier)
		}

		rawHex := strings.TrimSpace(t.APIKeySHA256)
		decoded, err := hex.DecodeString(rawHex)
		if err != nil || len(decoded) != 32 {
			return fmt.Errorf("tenants[%d].api_key_sha256 must be a valid 64-character SHA-256 hex digest", i)
		}

		normalized := strings.ToLower(rawHex)
		if prevTenant, exists := seenDigests[normalized]; exists {
			return fmt.Errorf("tenants[%d].api_key_sha256 duplicates key assigned to tenant %q", i, prevTenant)
		}
		seenDigests[normalized] = id
	}

	return nil
}

func validateUpstreams(upstreams map[string]UpstreamConfig) error {
	if len(upstreams) == 0 {
		return errors.New("upstreams must define at least one upstream")
	}

	names := make([]string, 0, len(upstreams))
	for name := range upstreams {
		names = append(names, name)
	}
	slices.Sort(names)

	seenPrefixes := make(map[string]string, len(upstreams))
	for _, name := range names {
		u := upstreams[name]
		if err := validateUpstream(name, u); err != nil {
			return err
		}
		if prev, exists := seenPrefixes[u.Prefix]; exists {
			return fmt.Errorf("upstreams.%s.prefix %q duplicates upstreams.%s.prefix", name, u.Prefix, prev)
		}
		seenPrefixes[u.Prefix] = name
	}

	return nil
}

func validateUpstream(name string, u UpstreamConfig) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("upstream name must not be empty")
	}

	if err := validateRoutePath(fmt.Sprintf("upstreams.%s.prefix", name), u.Prefix, true); err != nil {
		return err
	}

	if u.StripPrefix != "" {
		if err := validateRoutePath(fmt.Sprintf("upstreams.%s.strip_prefix", name), u.StripPrefix, false); err != nil {
			return err
		}
		if !isPathPrefix(u.Prefix, u.StripPrefix) {
			return fmt.Errorf("upstreams.%s.strip_prefix %q must match prefix %q on a path segment boundary", name, u.StripPrefix, u.Prefix)
		}
	}

	if err := validateTargetURL(name, u.Target); err != nil {
		return err
	}

	if u.ResponseHeaderTimeout <= 0 {
		return fmt.Errorf("upstreams.%s.response_header_timeout must be positive", name)
	}

	if err := u.CircuitBreaker.validate(name); err != nil {
		return err
	}

	return nil
}

func (cb CircuitBreakerConfig) validate(upstreamName string) error {
	if cb.FailureThreshold <= 0 {
		return fmt.Errorf("upstreams.%s.circuit_breaker.failure_threshold must be positive", upstreamName)
	}
	if cb.Cooldown <= 0 {
		return fmt.Errorf("upstreams.%s.circuit_breaker.cooldown must be positive", upstreamName)
	}
	if cb.HalfOpenMaxProbes <= 0 {
		return fmt.Errorf("upstreams.%s.circuit_breaker.half_open_max_probes must be positive", upstreamName)
	}
	return nil
}

func (a AggregatorConfig) validate() error {
	if a.DashboardTimeout <= 0 {
		return errors.New("aggregator.dashboard_timeout must be positive")
	}
	return nil
}

func validateRoutePath(field, path string, allowRoot bool) error {
	if path == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	if strings.ContainsAny(path, " \t\r\n\v\f") {
		return fmt.Errorf("%s %q must not contain whitespace", field, path)
	}
	if !strings.HasPrefix(path, "/") {
		return fmt.Errorf("%s %q must start with '/'", field, path)
	}
	if strings.Contains(path, "//") {
		return fmt.Errorf("%s %q must not contain '//'", field, path)
	}
	if !allowRoot && path == "/" {
		return fmt.Errorf("%s must not be '/'", field)
	}
	if len(path) > 1 && strings.HasSuffix(path, "/") {
		return fmt.Errorf("%s %q must not have a trailing '/'", field, path)
	}
	return nil
}

func isPathPrefix(prefix, strip string) bool {
	return prefix == strip || strings.HasPrefix(prefix, strip+"/")
}

func validateTargetURL(name, rawTarget string) error {
	if strings.TrimSpace(rawTarget) == "" {
		return fmt.Errorf("upstreams.%s.target must not be empty", name)
	}

	parsed, err := url.Parse(rawTarget)
	if err != nil {
		return fmt.Errorf("upstreams.%s.target %q is invalid: %w", name, rawTarget, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("upstreams.%s.target %q must use http or https scheme", name, rawTarget)
	}
	if parsed.Host == "" {
		return fmt.Errorf("upstreams.%s.target %q must include a host", name, rawTarget)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("upstreams.%s.target %q must not include a query or fragment", name, rawTarget)
	}
	return nil
}


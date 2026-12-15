package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	testFreeDigest = "febebc1a5231ad4ef499c130454eae792d647fb73f8430d0ca286ee813f66827"
	testProDigest  = "932c4d96fbf708dc20ff24470c3d1d144c63bf401bfcc38304de00e5c9cd7c09"
)

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}

func validBaseYAML() string {
	return `
server:
  addr: ":8080"
  read_header_timeout: 5s
  write_timeout: 15s
  idle_timeout: 60s
  shutdown_timeout: 10s
  max_body_bytes: 1048576

tiers:
  free:
    rate_per_sec: 2
    burst: 5

rate_limiter:
  eviction_interval: 1m
  idle_ttl: 5m

tenants:
  - id: "tenant-alpha"
    tier: "free"
    api_key_sha256: "febebc1a5231ad4ef499c130454eae792d647fb73f8430d0ca286ee813f66827"

upstreams:
  users:
    prefix: "/api/v1/users"
    strip_prefix: "/api/v1"
    target: "http://localhost:9001"
    response_header_timeout: 3s
    circuit_breaker:
      failure_threshold: 5
      cooldown: 15s
      half_open_max_probes: 2

aggregator:
  dashboard_timeout: 2s
`
}

func defaultTestBreaker() CircuitBreakerConfig {
	return CircuitBreakerConfig{
		FailureThreshold:  5,
		Cooldown:          15 * time.Second,
		HalfOpenMaxProbes: 2,
	}
}

func validTestConfig() Config {
	return Config{
		Server: ServerConfig{
			Addr:              ":8080",
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
			ShutdownTimeout:   10 * time.Second,
			MaxBodyBytes:      1024,
		},
		Tiers: map[string]TierConfig{
			"free": {RatePerSec: 2, Burst: 5},
			"pro":  {RatePerSec: 20, Burst: 50},
		},
		RateLimiter: RateLimiterConfig{
			EvictionInterval: 1 * time.Minute,
			IdleTTL:          5 * time.Minute,
		},
		Tenants: []TenantConfig{
			{ID: "tenant-alpha", Tier: "free", APIKeySHA256: testFreeDigest},
			{ID: "tenant-beta", Tier: "pro", APIKeySHA256: testProDigest},
		},
		Upstreams: map[string]UpstreamConfig{
			"users": {
				Prefix:                "/api/v1/users",
				StripPrefix:           "/api/v1",
				Target:                "http://localhost:9001",
				ResponseHeaderTimeout: 3 * time.Second,
				CircuitBreaker:        defaultTestBreaker(),
			},
		},
		Aggregator: AggregatorConfig{
			DashboardTimeout: 2 * time.Second,
		},
	}
}

func TestLoad_ExampleConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "configs", "config.example.yaml"))
	if err != nil {
		t.Fatalf("Load(configs/config.example.yaml) unexpected error: %v", err)
	}

	if cfg.Server.Addr != ":8080" {
		t.Fatalf("expected addr :8080, got %q", cfg.Server.Addr)
	}
	if cfg.Server.MaxBodyBytes != 1048576 {
		t.Fatalf("expected max_body_bytes 1048576, got %d", cfg.Server.MaxBodyBytes)
	}
	if cfg.Server.ReadHeaderTimeout != 5*time.Second {
		t.Fatalf("expected read_header_timeout 5s, got %v", cfg.Server.ReadHeaderTimeout)
	}

	users, ok := cfg.Upstreams["users"]
	if !ok {
		t.Fatal("expected users upstream to be present")
	}
	if users.Prefix != "/api/v1/users" || users.StripPrefix != "/api/v1" {
		t.Fatalf("unexpected users prefix config: %+v", users)
	}
	if users.Target != "http://localhost:9001" {
		t.Fatalf("expected users target http://localhost:9001, got %q", users.Target)
	}
	if users.ResponseHeaderTimeout != 3*time.Second {
		t.Fatalf("expected users response_header_timeout 3s, got %v", users.ResponseHeaderTimeout)
	}
	if users.CircuitBreaker.FailureThreshold != 5 || users.CircuitBreaker.Cooldown != 15*time.Second || users.CircuitBreaker.HalfOpenMaxProbes != 2 {
		t.Fatalf("unexpected users circuit_breaker config: %+v", users.CircuitBreaker)
	}

	if _, ok := cfg.Upstreams["orders"]; !ok {
		t.Fatal("expected orders upstream to be present")
	}
	if len(cfg.Tiers) != 2 {
		t.Fatalf("expected 2 tiers, got %d", len(cfg.Tiers))
	}
	if len(cfg.Tenants) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(cfg.Tenants))
	}
	if cfg.Tenants[0].APIKeySHA256 != testFreeDigest {
		t.Fatalf("expected tenant[0] digest %q, got %q", testFreeDigest, cfg.Tenants[0].APIKeySHA256)
	}
	if cfg.Tenants[1].APIKeySHA256 != testProDigest {
		t.Fatalf("expected tenant[1] digest %q, got %q", testProDigest, cfg.Tenants[1].APIKeySHA256)
	}
	if cfg.Aggregator.DashboardTimeout != 2*time.Second {
		t.Fatalf("expected dashboard_timeout 2s, got %v", cfg.Aggregator.DashboardTimeout)
	}
	if !cfg.Metrics.IncludeTenantLabel {
		t.Fatal("expected metrics.include_tenant_label true in config.example.yaml")
	}
}

func TestLoad_FileErrors(t *testing.T) {
	t.Run("empty path", func(t *testing.T) {
		if _, err := Load(""); err == nil {
			t.Fatal("expected error for empty path")
		}
	})

	t.Run("missing file", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
		if _, err := Load(missing); err == nil {
			t.Fatal("expected error for missing file")
		}
	})

	t.Run("empty file", func(t *testing.T) {
		path := writeTempConfig(t, "")
		if _, err := Load(path); err == nil {
			t.Fatal("expected error for empty YAML file")
		}
	})

	t.Run("multi document yaml", func(t *testing.T) {
		path := writeTempConfig(t, validBaseYAML()+"\n---\nserver:\n  addr: ':9090'\n")
		if _, err := Load(path); err == nil {
			t.Fatal("expected error for multi-document YAML file")
		}
	})
}

func TestLoad_UnknownFieldRejected(t *testing.T) {
	yamlWithTypo := strings.Replace(validBaseYAML(), "addr: \":8080\"", "adrr: \":8080\"", 1)
	path := writeTempConfig(t, yamlWithTypo)

	if _, err := Load(path); err == nil {
		t.Fatal("expected unknown field error, got nil")
	}
}

func TestValidate_ServerErrors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{
			name: "missing addr",
			mutate: func(c *Config) {
				c.Server.Addr = "   "
			},
		},
		{
			name: "non-positive read_header_timeout",
			mutate: func(c *Config) {
				c.Server.ReadHeaderTimeout = 0
			},
		},
		{
			name: "non-positive write_timeout",
			mutate: func(c *Config) {
				c.Server.WriteTimeout = -1 * time.Second
			},
		},
		{
			name: "non-positive idle_timeout",
			mutate: func(c *Config) {
				c.Server.IdleTimeout = 0
			},
		},
		{
			name: "non-positive shutdown_timeout",
			mutate: func(c *Config) {
				c.Server.ShutdownTimeout = 0
			},
		},
		{
			name: "non-positive max_body_bytes",
			mutate: func(c *Config) {
				c.Server.MaxBodyBytes = 0
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_UpstreamErrors(t *testing.T) {
	tests := []struct {
		name      string
		upstreams map[string]UpstreamConfig
	}{
		{
			name:      "no upstreams",
			upstreams: map[string]UpstreamConfig{},
		},
		{
			name: "prefix missing leading slash",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "api/v1/users",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "prefix with trailing slash",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users/",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "duplicate prefix across upstreams",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/shared",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
				"orders": {
					Prefix:                "/api/v1/shared",
					Target:                "http://localhost:9002",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "strip_prefix not matching prefix",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					StripPrefix:           "/api/v2",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "strip_prefix violates segment boundary",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/apiv2/users",
					StripPrefix:           "/api",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "strip_prefix equal to root slash",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					StripPrefix:           "/",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "strip_prefix with trailing slash",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					StripPrefix:           "/api/v1/",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "target missing host",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					Target:                "http://",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "target invalid scheme",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					Target:                "ftp://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "target contains query string",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					Target:                "http://localhost:9001?foo=bar",
					ResponseHeaderTimeout: 3 * time.Second,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
		{
			name: "non-positive response_header_timeout",
			upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 0,
					CircuitBreaker:        defaultTestBreaker(),
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Upstreams = tc.upstreams
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_OptionalStripPrefix(t *testing.T) {
	cfg := validTestConfig()
	cfg.Upstreams = map[string]UpstreamConfig{
		"users": {
			Prefix:                "/api/v1/users",
			StripPrefix:           "",
			Target:                "https://users.internal:9443",
			ResponseHeaderTimeout: 3 * time.Second,
			CircuitBreaker:        defaultTestBreaker(),
		},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config without strip_prefix, got: %v", err)
	}
}

func TestValidate_TierErrors(t *testing.T) {
	tests := []struct {
		name  string
		tiers map[string]TierConfig
	}{
		{
			name:  "empty tiers",
			tiers: map[string]TierConfig{},
		},
		{
			name: "blank tier name",
			tiers: map[string]TierConfig{
				"   ": {RatePerSec: 2, Burst: 5},
			},
		},
		{
			name: "zero rate_per_sec",
			tiers: map[string]TierConfig{
				"free": {RatePerSec: 0, Burst: 5},
			},
		},
		{
			name: "negative rate_per_sec",
			tiers: map[string]TierConfig{
				"free": {RatePerSec: -1, Burst: 5},
			},
		},
		{
			name: "inf rate_per_sec",
			tiers: map[string]TierConfig{
				"free": {RatePerSec: math.Inf(1), Burst: 5},
			},
		},
		{
			name: "nan rate_per_sec",
			tiers: map[string]TierConfig{
				"free": {RatePerSec: math.NaN(), Burst: 5},
			},
		},
		{
			name: "zero burst",
			tiers: map[string]TierConfig{
				"free": {RatePerSec: 2, Burst: 0},
			},
		},
		{
			name: "negative burst",
			tiers: map[string]TierConfig{
				"free": {RatePerSec: 2, Burst: -5},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Tiers = tc.tiers
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_RateLimiterErrors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{
			name: "non-positive eviction_interval",
			mutate: func(c *Config) {
				c.RateLimiter.EvictionInterval = 0
			},
		},
		{
			name: "non-positive idle_ttl",
			mutate: func(c *Config) {
				c.RateLimiter.IdleTTL = -time.Second
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_TenantErrors(t *testing.T) {
	tests := []struct {
		name    string
		tenants []TenantConfig
	}{
		{
			name:    "empty tenants",
			tenants: []TenantConfig{},
		},
		{
			name: "blank tenant id",
			tenants: []TenantConfig{
				{ID: "  ", Tier: "free", APIKeySHA256: testFreeDigest},
			},
		},
		{
			name: "duplicate tenant id",
			tenants: []TenantConfig{
				{ID: "tenant-alpha", Tier: "free", APIKeySHA256: testFreeDigest},
				{ID: "tenant-alpha", Tier: "pro", APIKeySHA256: testProDigest},
			},
		},
		{
			name: "undefined tier",
			tenants: []TenantConfig{
				{ID: "tenant-alpha", Tier: "enterprise", APIKeySHA256: testFreeDigest},
			},
		},
		{
			name: "empty api_key_sha256",
			tenants: []TenantConfig{
				{ID: "tenant-alpha", Tier: "free", APIKeySHA256: ""},
			},
		},
		{
			name: "non-hex api_key_sha256",
			tenants: []TenantConfig{
				{ID: "tenant-alpha", Tier: "free", APIKeySHA256: strings.Repeat("z", 64)},
			},
		},
		{
			name: "short api_key_sha256",
			tenants: []TenantConfig{
				{ID: "tenant-alpha", Tier: "free", APIKeySHA256: "abcd"},
			},
		},
		{
			name: "duplicate api_key_sha256 with mixed case",
			tenants: []TenantConfig{
				{ID: "tenant-alpha", Tier: "free", APIKeySHA256: testFreeDigest},
				{ID: "tenant-beta", Tier: "pro", APIKeySHA256: strings.ToUpper(testFreeDigest)},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Tenants = tc.tenants
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_CircuitBreakerErrors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*CircuitBreakerConfig)
	}{
		{
			name: "zero failure_threshold",
			mutate: func(cb *CircuitBreakerConfig) {
				cb.FailureThreshold = 0
			},
		},
		{
			name: "negative failure_threshold",
			mutate: func(cb *CircuitBreakerConfig) {
				cb.FailureThreshold = -1
			},
		},
		{
			name: "zero cooldown",
			mutate: func(cb *CircuitBreakerConfig) {
				cb.Cooldown = 0
			},
		},
		{
			name: "negative cooldown",
			mutate: func(cb *CircuitBreakerConfig) {
				cb.Cooldown = -time.Second
			},
		},
		{
			name: "zero half_open_max_probes",
			mutate: func(cb *CircuitBreakerConfig) {
				cb.HalfOpenMaxProbes = 0
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			u := cfg.Upstreams["users"]
			tc.mutate(&u.CircuitBreaker)
			cfg.Upstreams["users"] = u
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_AggregatorErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "zero dashboard_timeout", timeout: 0},
		{name: "negative dashboard_timeout", timeout: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Aggregator.DashboardTimeout = tc.timeout
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestLoad_MetricsConfig(t *testing.T) {
	t.Run("defaults include_tenant_label to false when omitted", func(t *testing.T) {
		path := writeTempConfig(t, validBaseYAML())
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cfg.Metrics.IncludeTenantLabel {
			t.Fatal("expected IncludeTenantLabel false by default")
		}
	})

	t.Run("parses include_tenant_label true", func(t *testing.T) {
		yamlWithMetrics := validBaseYAML() + "\nmetrics:\n  include_tenant_label: true\n"
		path := writeTempConfig(t, yamlWithMetrics)
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if !cfg.Metrics.IncludeTenantLabel {
			t.Fatal("expected IncludeTenantLabel true")
		}
	})
}


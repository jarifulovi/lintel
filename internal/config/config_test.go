package config

import (
	"path/filepath"
	"os"
	"strings"
	"testing"
	"time"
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

upstreams:
  users:
    prefix: "/api/v1/users"
    strip_prefix: "/api/v1"
    target: "http://localhost:9001"
    response_header_timeout: 3s
`
}

func TestLoad_ExampleConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatalf("Load(config.example.yaml) unexpected error: %v", err)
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

	if _, ok := cfg.Upstreams["orders"]; !ok {
		t.Fatal("expected orders upstream to be present")
	}
	if len(cfg.Tiers) != 2 {
		t.Fatalf("expected 2 tiers, got %d", len(cfg.Tiers))
	}
	if len(cfg.Tenants) != 2 {
		t.Fatalf("expected 2 tenants, got %d", len(cfg.Tenants))
	}
	if cfg.Aggregator.DashboardTimeout != 2*time.Second {
		t.Fatalf("expected dashboard_timeout 2s, got %v", cfg.Aggregator.DashboardTimeout)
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
	baseConfig := func() Config {
		return Config{
			Server: ServerConfig{
				Addr:              ":8080",
				ReadHeaderTimeout: 5 * time.Second,
				WriteTimeout:      15 * time.Second,
				IdleTimeout:       60 * time.Second,
				ShutdownTimeout:   10 * time.Second,
				MaxBodyBytes:      1024,
			},
			Upstreams: map[string]UpstreamConfig{
				"users": {
					Prefix:                "/api/v1/users",
					StripPrefix:           "/api/v1",
					Target:                "http://localhost:9001",
					ResponseHeaderTimeout: 3 * time.Second,
				},
			},
		}
	}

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
			cfg := baseConfig()
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_UpstreamErrors(t *testing.T) {
	validServer := ServerConfig{
		Addr:              ":8080",
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		ShutdownTimeout:   10 * time.Second,
		MaxBodyBytes:      1024,
	}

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
				},
				"orders": {
					Prefix:                "/api/v1/shared",
					Target:                "http://localhost:9002",
					ResponseHeaderTimeout: 3 * time.Second,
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
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				Server:    validServer,
				Upstreams: tc.upstreams,
			}
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidate_OptionalStripPrefix(t *testing.T) {
	cfg := Config{
		Server: ServerConfig{
			Addr:              ":8080",
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
			ShutdownTimeout:   10 * time.Second,
			MaxBodyBytes:      1024,
		},
		Upstreams: map[string]UpstreamConfig{
			"users": {
				Prefix:                "/api/v1/users",
				StripPrefix:           "",
				Target:                "https://users.internal:9443",
				ResponseHeaderTimeout: 3 * time.Second,
			},
		},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config without strip_prefix, got: %v", err)
	}
}


package auth

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"lintel/internal/config"
)

const (
	devFreeDigest = "febebc1a5231ad4ef499c130454eae792d647fb73f8430d0ca286ee813f66827"
	devProDigest  = "932c4d96fbf708dc20ff24470c3d1d144c63bf401bfcc38304de00e5c9cd7c09"
)

func TestHashAPIKey(t *testing.T) {
	if got := HashAPIKey("dev-free-key"); got != devFreeDigest {
		t.Fatalf("expected %q, got %q", devFreeDigest, got)
	}
	if got := HashAPIKey("dev-pro-key"); got != devProDigest {
		t.Fatalf("expected %q, got %q", devProDigest, got)
	}
}

func TestNewStaticStore_Errors(t *testing.T) {
	tests := []struct {
		name    string
		tenants []config.TenantConfig
	}{
		{
			name:    "empty tenants",
			tenants: nil,
		},
		{
			name: "blank id",
			tenants: []config.TenantConfig{
				{ID: "  ", Tier: "free", APIKeySHA256: devFreeDigest},
			},
		},
		{
			name: "duplicate id",
			tenants: []config.TenantConfig{
				{ID: "tenant-a", Tier: "free", APIKeySHA256: devFreeDigest},
				{ID: "tenant-a", Tier: "pro", APIKeySHA256: devProDigest},
			},
		},
		{
			name: "blank tier",
			tenants: []config.TenantConfig{
				{ID: "tenant-a", Tier: "", APIKeySHA256: devFreeDigest},
			},
		},
		{
			name: "malformed hex",
			tenants: []config.TenantConfig{
				{ID: "tenant-a", Tier: "free", APIKeySHA256: strings.Repeat("x", 64)},
			},
		},
		{
			name: "short digest",
			tenants: []config.TenantConfig{
				{ID: "tenant-a", Tier: "free", APIKeySHA256: "abcd"},
			},
		},
		{
			name: "duplicate digest with mixed case",
			tenants: []config.TenantConfig{
				{ID: "tenant-a", Tier: "free", APIKeySHA256: devFreeDigest},
				{ID: "tenant-b", Tier: "pro", APIKeySHA256: strings.ToUpper(devFreeDigest)},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewStaticStore(tc.tenants); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestStaticStore_Resolve(t *testing.T) {
	store, err := NewStaticStore([]config.TenantConfig{
		{ID: "tenant-alpha", Tier: "free", APIKeySHA256: devFreeDigest},
		{ID: "tenant-beta", Tier: "pro", APIKeySHA256: strings.ToUpper(devProDigest)},
	})
	if err != nil {
		t.Fatalf("NewStaticStore: %v", err)
	}

	t.Run("missing key", func(t *testing.T) {
		_, err := store.Resolve("")
		if !errors.Is(err, ErrMissingAPIKey) {
			t.Fatalf("expected ErrMissingAPIKey, got %v", err)
		}
	})

	t.Run("unknown key", func(t *testing.T) {
		_, err := store.Resolve("wrong-key")
		if !errors.Is(err, ErrInvalidAPIKey) {
			t.Fatalf("expected ErrInvalidAPIKey, got %v", err)
		}
	})

	t.Run("valid keys", func(t *testing.T) {
		alpha, err := store.Resolve("dev-free-key")
		if err != nil {
			t.Fatalf("unexpected error resolving free key: %v", err)
		}
		if alpha != (Tenant{ID: "tenant-alpha", Tier: "free"}) {
			t.Fatalf("unexpected tenant: %+v", alpha)
		}

		beta, err := store.Resolve("dev-pro-key")
		if err != nil {
			t.Fatalf("unexpected error resolving pro key: %v", err)
		}
		if beta != (Tenant{ID: "tenant-beta", Tier: "pro"}) {
			t.Fatalf("unexpected tenant: %+v", beta)
		}
	})

	t.Run("nil store fails explicitly", func(t *testing.T) {
		var nilStore *StaticStore
		if _, err := nilStore.Resolve("dev-free-key"); err == nil {
			t.Fatal("expected error for nil store")
		}
	})
}

func TestStaticStore_ConcurrentResolve(t *testing.T) {
	store, err := NewStaticStore([]config.TenantConfig{
		{ID: "tenant-alpha", Tier: "free", APIKeySHA256: devFreeDigest},
		{ID: "tenant-beta", Tier: "pro", APIKeySHA256: devProDigest},
	})
	if err != nil {
		t.Fatalf("NewStaticStore: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 200 {
				switch (id + j) % 4 {
				case 0:
					tenant, err := store.Resolve("dev-free-key")
					if err != nil || tenant.ID != "tenant-alpha" {
						t.Errorf("unexpected free resolution: %+v, %v", tenant, err)
					}
				case 1:
					tenant, err := store.Resolve("dev-pro-key")
					if err != nil || tenant.ID != "tenant-beta" {
						t.Errorf("unexpected pro resolution: %+v, %v", tenant, err)
					}
				case 2:
					if _, err := store.Resolve("bad-key"); !errors.Is(err, ErrInvalidAPIKey) {
						t.Errorf("expected ErrInvalidAPIKey, got %v", err)
					}
				default:
					if _, err := store.Resolve(""); !errors.Is(err, ErrMissingAPIKey) {
						t.Errorf("expected ErrMissingAPIKey, got %v", err)
					}
				}
			}
		}(i)
	}
	wg.Wait()
}


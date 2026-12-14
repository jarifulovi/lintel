package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"lintel/internal/config"
)

var (
	// ErrMissingAPIKey indicates that the caller did not provide an API key.
	ErrMissingAPIKey = errors.New("auth: missing api key")
	// ErrInvalidAPIKey indicates that the provided API key did not match any configured tenant.
	ErrInvalidAPIKey = errors.New("auth: invalid api key")
)

// Tenant represents an authenticated API consumer and its configured rate-limit tier.
type Tenant struct {
	ID   string
	Tier string
}

// Store resolves a raw API key into a verified Tenant identity.
type Store interface {
	Resolve(apiKey string) (Tenant, error)
}

type staticEntry struct {
	tenant Tenant
	digest [sha256.Size]byte
}

// StaticStore resolves tenant API keys against pre-decoded SHA-256 digests from config.
type StaticStore struct {
	entries []staticEntry
}

// HashAPIKey returns the lowercase SHA-256 hex digest of rawKey.
func HashAPIKey(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}

// NewStaticStore builds an immutable, constant-time API key store from tenant configurations.
func NewStaticStore(tenants []config.TenantConfig) (*StaticStore, error) {
	if len(tenants) == 0 {
		return nil, errors.New("auth: at least one tenant is required")
	}

	entries := make([]staticEntry, 0, len(tenants))
	seenIDs := make(map[string]int, len(tenants))
	seenDigests := make(map[[sha256.Size]byte]string, len(tenants))

	for i, tc := range tenants {
		id := strings.TrimSpace(tc.ID)
		if id == "" {
			return nil, fmt.Errorf("auth: tenants[%d].id must not be empty", i)
		}
		if prevIdx, exists := seenIDs[id]; exists {
			return nil, fmt.Errorf("auth: tenants[%d].id %q duplicates tenants[%d].id", i, id, prevIdx)
		}
		seenIDs[id] = i

		tier := strings.TrimSpace(tc.Tier)
		if tier == "" {
			return nil, fmt.Errorf("auth: tenants[%d].tier must not be empty", i)
		}

		decoded, err := hex.DecodeString(strings.TrimSpace(tc.APIKeySHA256))
		if err != nil || len(decoded) != sha256.Size {
			return nil, fmt.Errorf("auth: tenants[%d].api_key_sha256 must be a valid 64-character hex digest", i)
		}

		var digest [sha256.Size]byte
		copy(digest[:], decoded)

		if prevTenant, exists := seenDigests[digest]; exists {
			return nil, fmt.Errorf("auth: tenants[%d].api_key_sha256 duplicates key assigned to tenant %q", i, prevTenant)
		}
		seenDigests[digest] = id

		entries = append(entries, staticEntry{
			tenant: Tenant{ID: id, Tier: tier},
			digest: digest,
		})
	}

	return &StaticStore{entries: entries}, nil
}

// Resolve hashes apiKey and compares it in constant time against configured tenant digests.
func (s *StaticStore) Resolve(apiKey string) (Tenant, error) {
	if s == nil {
		return Tenant{}, errors.New("auth: store must not be nil")
	}
	if apiKey == "" {
		return Tenant{}, ErrMissingAPIKey
	}

	incoming := sha256.Sum256([]byte(apiKey))
	var matched Tenant
	found := 0

	// Scan every entry without early exit so invalid keys do not leak timing information.
	for _, entry := range s.entries {
		if subtle.ConstantTimeCompare(incoming[:], entry.digest[:]) == 1 {
			matched = entry.tenant
			found = 1
		}
	}

	if found == 1 {
		return matched, nil
	}
	return Tenant{}, ErrInvalidAPIKey
}

